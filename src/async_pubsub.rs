//! Async publisher / subscriber handles over `async_registry` (tokio broadcast).
//!
//! `await sub.recv()` and friends are native Python awaitables via
//! `pyo3-async-runtimes`; they need a running asyncio loop. Factories and
//! `publish_sync` do not.

use crate::async_registry::{ASlot, AREGISTRY, Closed, Msg};
use crate::sync_pubsub::{check_name, closed_err, OceanError, PublishersGoneError};
use pyo3::create_exception;
use pyo3::exceptions::{PyRuntimeError, PyStopAsyncIteration, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use pyo3_async_runtimes::tokio::future_into_py;
use std::sync::atomic::{AtomicBool, Ordering::*};
use std::sync::Arc;
use tokio::sync::{broadcast, broadcast::error::{RecvError, TryRecvError}, watch, Mutex};
use tracing::debug;

create_exception!(oceanliner, SubscriberLagError, OceanError);

fn lag_err(n: u64) -> PyErr {
    let e = SubscriberLagError::new_err(format!("subscriber lagged: missed {n} message(s); call resubscribe()"));
    Python::with_gil(|py| {
        let _ = e.value_bound(py).setattr("lagged_by", n);
    });
    e
}

fn bytes_obj(b: &[u8]) -> PyObject {
    Python::with_gil(|py| PyBytes::new_bound(py, b).into_any().unbind())
}

// ── Publisher ────────────────────────────────────────────────────────────────

#[pyclass(name = "AsyncPublisher", module = "oceanliner.oceanliner")]
pub struct AsyncPublisher {
    slot: Arc<ASlot>,
    detached: AtomicBool,
}

impl AsyncPublisher {
    fn detach_inner(&self) {
        if !self.detached.swap(true, AcqRel) {
            let remaining = self.slot.remove_publisher();
            debug!(name = %self.slot.name, remaining_publishers = remaining, "Async publisher dropped");
            AREGISTRY.gc(&self.slot);
        }
    }
    fn send(slot: &ASlot, detached: bool, msg: Msg) -> PyResult<usize> {
        if detached {
            return Err(closed_err("channel", &slot.name));
        }
        slot.publish(msg).map_err(|Closed| closed_err("channel", &slot.name))
    }
}

impl Drop for AsyncPublisher {
    fn drop(&mut self) {
        self.detach_inner();
    }
}

#[pymethods]
impl AsyncPublisher {
    /// Awaitable broadcast; resolves to the number of subscribers it reached.
    /// Never waits for slow subscribers: they get SubscriberLagError instead.
    /// The send happens when awaited. For tight loops use `publish_sync`.
    fn publish<'py>(&self, py: Python<'py>, data: &[u8]) -> PyResult<Bound<'py, PyAny>> {
        let msg: Msg = Arc::from(data);
        let slot = self.slot.clone();
        let detached = self.detached.load(Acquire);
        future_into_py(py, async move { Self::send(&slot, detached, msg) })
    }

    /// Same as `publish` but immediate and not awaitable; fine from sync code.
    fn publish_sync(&self, data: &[u8]) -> PyResult<usize> {
        Self::send(&self.slot, self.detached.load(Acquire), Arc::from(data))
    }

    #[getter]
    fn subscriber_count(&self) -> usize {
        self.slot.subscriber_count()
    }
    #[getter]
    fn name(&self) -> &str {
        &self.slot.name
    }

    /// Release this handle. The channel stays open (see `async_close`).
    fn detach(&self) {
        self.detach_inner();
    }

    fn __aenter__<'py>(slf: Py<Self>, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        future_into_py(py, async move { Ok(slf) })
    }
    fn __aexit__<'py>(
        &self,
        py: Python<'py>,
        _t: &Bound<'_, PyAny>,
        _v: &Bound<'_, PyAny>,
        _tb: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.detach_inner();
        future_into_py(py, async { Ok(false) })
    }
    fn __repr__(&self) -> String {
        format!("AsyncPublisher(name={:?})", self.slot.name)
    }
}

// ── Subscriber ───────────────────────────────────────────────────────────────

struct Inner {
    rx: Option<broadcast::Receiver<Msg>>,
    gone: Option<watch::Receiver<usize>>,
}

enum Pulled {
    Data(Msg),
    Closed,
    Lagged(u64),
    Gone,
}

fn map_recv(r: Result<Msg, RecvError>) -> Pulled {
    match r {
        Ok(m) => Pulled::Data(m),
        Err(RecvError::Closed) => Pulled::Closed,
        Err(RecvError::Lagged(n)) => Pulled::Lagged(n),
    }
}

/// Queued data always wins over the "publishers gone" signal (`biased`), so the
/// backlog is delivered before PublishersGoneError. The watch only fires on a
/// change, so a channel that never had a publisher never raises.
async fn pull(inner: &mut Inner) -> Pulled {
    let Inner { rx, gone } = inner;
    let Some(rx) = rx.as_mut() else { return Pulled::Closed };
    let Some(w) = gone.as_mut() else { return map_recv(rx.recv().await) };
    loop {
        tokio::select! {
            biased;
            r = rx.recv() => return map_recv(r),
            c = w.changed() => match c {
                Ok(()) if *w.borrow_and_update() == 0 => return Pulled::Gone,
                Ok(()) => {} // a publisher came back: keep waiting
                Err(_) => return Pulled::Closed,
            },
        }
    }
}

#[pyclass(name = "AsyncSubscriber", module = "oceanliner.oceanliner")]
pub struct AsyncSubscriber {
    slot: Arc<ASlot>,
    inner: Arc<Mutex<Inner>>,
}

impl AsyncSubscriber {
    fn into_result(slot: &ASlot, p: Pulled) -> PyResult<Msg> {
        match p {
            Pulled::Data(m) => Ok(m),
            Pulled::Closed => Err(closed_err("channel", &slot.name)),
            Pulled::Lagged(n) => {
                slot.note_lag(n);
                Err(lag_err(n))
            }
            Pulled::Gone => Err(PublishersGoneError::new_err(format!(
                "all publishers of '{}' have detached",
                slot.name
            ))),
        }
    }

    fn release(&self) {
        // shortcut: a recv still pending holds the lock; the receiver is then
        // released when that call finishes. Upgrade if prompt release matters.
        if let Ok(mut g) = self.inner.try_lock() {
            g.rx = None;
            g.gone = None;
        }
        AREGISTRY.gc(&self.slot);
    }
}

impl Drop for AsyncSubscriber {
    fn drop(&mut self) {
        self.release();
    }
}

#[pymethods]
impl AsyncSubscriber {
    /// Await the next message. Raises SubscriberLagError if this subscriber fell
    /// behind (it then continues from the oldest retained message, or call
    /// `resubscribe()` to jump to the head), ChannelClosedError once closed and drained.
    fn recv<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let (inner, slot) = (self.inner.clone(), self.slot.clone());
        future_into_py(py, async move {
            let p = pull(&mut *inner.lock().await).await;
            Self::into_result(&slot, p).map(|m| bytes_obj(&m))
        })
    }

    /// Everything currently queued, without awaiting. Lag is skipped silently.
    fn drain<'py>(&self, py: Python<'py>) -> Vec<Bound<'py, PyBytes>> {
        let mut out = Vec::new();
        // A recv in flight holds the lock only while the queue is empty.
        if let Ok(mut g) = self.inner.try_lock() {
            if let Some(rx) = g.rx.as_mut() {
                loop {
                    match rx.try_recv() {
                        Ok(m) => out.push(PyBytes::new_bound(py, &m)),
                        Err(TryRecvError::Lagged(_)) => continue,
                        Err(_) => break,
                    }
                }
            }
        }
        out
    }

    /// Jump to the current head after a SubscriberLagError. Messages in between
    /// are lost for this subscriber. Not allowed while a recv is in flight.
    fn resubscribe(&self) -> PyResult<()> {
        let mut g = self
            .inner
            .try_lock()
            .map_err(|_| PyRuntimeError::new_err("cannot resubscribe while a recv is pending"))?;
        match g.rx.as_ref() {
            Some(rx) => {
                g.rx = Some(rx.resubscribe());
                tracing::info!(name = %self.slot.name, "Async subscriber resubscribed");
                Ok(())
            }
            None => Err(closed_err("subscriber of", &self.slot.name)),
        }
    }

    #[getter]
    fn queue_depth(&self) -> usize {
        // Locked means a recv is waiting, i.e. the queue is empty.
        self.inner.try_lock().ok().and_then(|g| g.rx.as_ref().map(|r| r.len())).unwrap_or(0)
    }
    #[getter]
    fn name(&self) -> &str {
        &self.slot.name
    }

    fn detach(&self) {
        self.release();
    }

    fn __aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }
    /// Ends the `async for` cleanly on close; lag and PublishersGoneError propagate.
    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let (inner, slot) = (self.inner.clone(), self.slot.clone());
        future_into_py(py, async move {
            match pull(&mut *inner.lock().await).await {
                Pulled::Closed => Err(PyStopAsyncIteration::new_err(())),
                p => Self::into_result(&slot, p).map(|m| bytes_obj(&m)),
            }
        })
    }

    fn __aenter__<'py>(slf: Py<Self>, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        future_into_py(py, async move { Ok(slf) })
    }
    fn __aexit__<'py>(
        &self,
        py: Python<'py>,
        _t: &Bound<'_, PyAny>,
        _v: &Bound<'_, PyAny>,
        _tb: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.release();
        future_into_py(py, async { Ok(false) })
    }
    fn __repr__(&self) -> String {
        format!("AsyncSubscriber(name={:?})", self.slot.name)
    }
}

// ── free functions ───────────────────────────────────────────────────────────

fn check_capacity(capacity: usize) -> PyResult<()> {
    if capacity == 0 {
        return Err(PyValueError::new_err("capacity must be > 0"));
    }
    Ok(())
}

/// `capacity` is the ring size for the whole name, applied by whoever creates it first.
#[pyfunction]
#[pyo3(signature = (name, capacity = 1024))]
pub fn async_publisher(name: &str, capacity: usize) -> PyResult<AsyncPublisher> {
    check_name(name)?;
    check_capacity(capacity)?;
    let r = AREGISTRY.with_slot(name, |s| s.add_publisher(capacity).map(|n| (s.clone(), n)));
    let (slot, n) = r.map_err(|Closed| closed_err("channel", name))?;
    tracing::info!(name, publisher_count = n, "Async publisher attached");
    Ok(AsyncPublisher { slot, detached: AtomicBool::new(false) })
}

#[pyfunction]
#[pyo3(signature = (name, capacity = 1024, raise_on_publishers_gone = false))]
pub fn async_subscriber(name: &str, capacity: usize, raise_on_publishers_gone: bool) -> PyResult<AsyncSubscriber> {
    check_name(name)?;
    check_capacity(capacity)?;
    let r = AREGISTRY.with_slot(name, |s| {
        s.add_subscriber(capacity, raise_on_publishers_gone).map(|(rx, gone)| (s.clone(), rx, gone))
    });
    let (slot, rx, gone) = r.map_err(|Closed| closed_err("channel", name))?;
    Ok(AsyncSubscriber { slot, inner: Arc::new(Mutex::new(Inner { rx: Some(rx), gone })) })
}

/// Close the async channel `name` for good (see `close` for the sync side).
#[pyfunction]
pub fn async_close(name: &str) -> PyResult<()> {
    check_name(name)?;
    AREGISTRY.close(name);
    Ok(())
}

#[pyfunction]
pub fn async_reopen(name: &str) -> bool {
    AREGISTRY.reopen(name)
}

#[pyfunction]
#[pyo3(signature = (older_than = 0.0))]
pub fn async_sweep_closed(older_than: f64) -> PyResult<usize> {
    let age = crate::sync_pubsub::parse_age(older_than)?;
    Ok(AREGISTRY.sweep(age))
}

#[pyfunction]
pub fn async_list_channels() -> Vec<String> {
    AREGISTRY.list(false)
}

#[pyfunction]
pub fn async_list_closed() -> Vec<String> {
    AREGISTRY.list(true)
}
