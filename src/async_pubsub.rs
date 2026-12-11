//! Async publisher / subscriber handles over `async_registry` (tokio broadcast).
//!
//! `await sub.recv()` and friends are native Python awaitables via
//! `pyo3-async-runtimes`; they need a running asyncio loop. Factories and
//! `publish_sync` do not.

use crate::async_registry::{ASlot, Closed};
use crate::registry::{Bytes, Obj, Payload};
use crate::sync_pubsub::{check_name, closed_err, OceanError, PublishersGoneError};
use pyo3::create_exception;
use pyo3::exceptions::{PyRuntimeError, PyStopAsyncIteration, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyTuple;
use pyo3_async_runtimes::tokio::future_into_py;
use std::sync::atomic::{AtomicBool, Ordering::*};
use std::sync::Arc;
use tokio::sync::{
    broadcast,
    broadcast::error::{RecvError, TryRecvError},
    watch, Mutex,
};
use tracing::debug;

create_exception!(oceanliner, SubscriberLagError, OceanError);

fn lag_err(n: u64) -> PyErr {
    let e = SubscriberLagError::new_err(format!(
        "subscriber lagged: missed {n} message(s); call resubscribe()"
    ));
    Python::attach(|py| {
        let _ = e.value(py).setattr("lagged_by", n);
    });
    e
}

// ── Publisher ────────────────────────────────────────────────────────────────

/// Payload-generic publisher logic; the pyclasses below only convert arguments.
pub struct APubCore<P: Payload> {
    slot: Arc<ASlot<P>>,
    detached: AtomicBool,
}

impl<P: Payload> APubCore<P> {
    pub fn attach(name: &str, capacity: usize) -> PyResult<Self> {
        check_name(name)?;
        check_capacity(capacity)?;
        let r = P::async_registry()
            .with_slot(name, |s| s.add_publisher(capacity).map(|n| (s.clone(), n)));
        let (slot, n) = r.map_err(|Closed| closed_err("channel", name))?;
        tracing::info!(name, publisher_count = n, "Async publisher attached");
        Ok(APubCore {
            slot,
            detached: AtomicBool::new(false),
        })
    }

    fn detach(&self) {
        if !self.detached.swap(true, AcqRel) {
            let remaining = self.slot.remove_publisher();
            debug!(name = %self.slot.name, remaining_publishers = remaining, "Async publisher dropped");
            P::async_registry().gc(&self.slot);
        }
    }

    fn send(&self, msg: P, len: usize) -> PyResult<usize> {
        if self.detached.load(Acquire) {
            return Err(closed_err("channel", &self.slot.name));
        }
        self.slot
            .publish(msg, len)
            .map_err(|Closed| closed_err("channel", &self.slot.name))
    }
}

impl<P: Payload> Drop for APubCore<P> {
    fn drop(&mut self) {
        self.detach();
    }
}

macro_rules! async_publisher_class {
    ($S:ident, $py:literal, $P:ty, $arg:ident : $argty:ty, $make:expr, $len:expr) => {
        #[pyclass(name = $py, module = "oceanliner.oceanliner")]
        pub struct $S {
            c: APubCore<$P>,
        }

        #[pymethods]
        impl $S {
            /// Broadcast now. Returns the number of subscribers it reached; never waits for slow
            /// ones (they get SubscriberLagError). Fine from sync code and tight loops.
            fn publish_sync(&self, $arg: $argty) -> PyResult<usize> {
                let len = $len;
                self.c.send($make, len)
            }

            #[getter]
            fn subscriber_count(&self) -> usize {
                self.c.slot.subscriber_count()
            }
            #[getter]
            fn name(&self) -> &str {
                &self.c.slot.name
            }

            /// Release this handle. The channel stays open (see `async_close`).
            fn detach(&self) {
                self.c.detach();
            }

            fn __repr__(&self) -> String {
                format!("{}(name={:?})", $py, self.c.slot.name)
            }
        }
    };
}

// Wrapped by oceanliner._async.AsyncPublisher (awaitable `publish`, async context manager).
async_publisher_class!(AsyncPublisher, "_AsyncPublisher", Bytes, data: &[u8], Arc::from(data), data.len());
async_publisher_class!(AsyncObjPublisher, "_AsyncObjectPublisher", Obj, obj: Py<PyAny>, Arc::new(obj), 0);

// ── Subscriber ───────────────────────────────────────────────────────────────

struct Inner<P> {
    rx: Option<broadcast::Receiver<P>>,
    gone: Option<watch::Receiver<usize>>,
}

enum Pulled<P> {
    Data(P),
    Closed,
    Lagged(u64),
    Gone,
}

fn map_recv<P>(r: Result<P, RecvError>) -> Pulled<P> {
    match r {
        Ok(m) => Pulled::Data(m),
        Err(RecvError::Closed) => Pulled::Closed,
        Err(RecvError::Lagged(n)) => Pulled::Lagged(n),
    }
}

/// Queued data always wins over the "publishers gone" signal (`biased`), so the
/// backlog is delivered before PublishersGoneError. The watch only fires on a
/// change, so a channel that never had a publisher never raises.
async fn pull<P: Clone>(inner: &mut Inner<P>) -> Pulled<P> {
    let Inner { rx, gone } = inner;
    let Some(rx) = rx.as_mut() else {
        return Pulled::Closed;
    };
    let Some(w) = gone.as_mut() else {
        return map_recv(rx.recv().await);
    };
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

/// Payload-generic subscriber logic; the pyclasses below only convert results.
pub struct ASubCore<P: Payload> {
    slot: Arc<ASlot<P>>,
    inner: Arc<Mutex<Inner<P>>>,
}

impl<P: Payload> ASubCore<P> {
    pub fn attach(name: &str, capacity: usize, raise_on_publishers_gone: bool) -> PyResult<Self> {
        check_name(name)?;
        check_capacity(capacity)?;
        let r = P::async_registry().with_slot(name, |s| {
            s.add_subscriber(capacity, raise_on_publishers_gone)
                .map(|(rx, gone)| (s.clone(), rx, gone))
        });
        let (slot, rx, gone) = r.map_err(|Closed| closed_err("channel", name))?;
        Ok(ASubCore {
            slot,
            inner: Arc::new(Mutex::new(Inner { rx: Some(rx), gone })),
        })
    }

    fn into_result(slot: &ASlot<P>, p: Pulled<P>) -> PyResult<P> {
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
        P::async_registry().gc(&self.slot);
    }

    /// Next message as an awaitable resolving to a Python object. `end_on_close`
    /// turns a closed channel into StopAsyncIteration (for `async for`).
    fn next_future<'py>(&self, py: Python<'py>, end_on_close: bool) -> PyResult<Bound<'py, PyAny>> {
        let (inner, slot) = (self.inner.clone(), self.slot.clone());
        future_into_py(py, async move {
            match pull(&mut *inner.lock().await).await {
                Pulled::Closed if end_on_close => Err(PyStopAsyncIteration::new_err(())),
                p => Self::into_result(&slot, p).map(|m| Python::attach(|py| m.into_py_obj(py))),
            }
        })
    }

    /// `Ok(None)`: nothing ready (or the receiver is busy): take the slow path.
    fn try_take(&self) -> PyResult<Option<P>> {
        let Ok(mut g) = self.inner.try_lock() else {
            return Ok(None);
        };
        let Some(rx) = g.rx.as_mut() else {
            return Err(closed_err("channel", &self.slot.name));
        };
        match rx.try_recv() {
            Ok(m) => Ok(Some(m)),
            Err(TryRecvError::Empty) => Ok(None),
            Err(TryRecvError::Lagged(n)) => {
                self.slot.note_lag(n);
                Err(lag_err(n))
            }
            Err(TryRecvError::Closed) => Err(closed_err("channel", &self.slot.name)),
        }
    }

    /// Lag is skipped silently.
    fn drain(&self) -> Vec<P> {
        let mut out = Vec::new();
        // A recv in flight holds the lock only while the queue is empty.
        if let Ok(mut g) = self.inner.try_lock() {
            if let Some(rx) = g.rx.as_mut() {
                loop {
                    match rx.try_recv() {
                        Ok(m) => out.push(m),
                        Err(TryRecvError::Lagged(_)) => continue,
                        Err(_) => break,
                    }
                }
            }
        }
        out
    }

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

    fn queue_depth(&self) -> usize {
        // Locked means a recv is waiting, i.e. the queue is empty.
        self.inner
            .try_lock()
            .ok()
            .and_then(|g| g.rx.as_ref().map(|r| r.len()))
            .unwrap_or(0)
    }

    fn settle(&self, py: Python<'_>) {
        py.detach(|| {
            for _ in 0..2000 {
                if self.inner.try_lock().is_ok() {
                    return;
                }
                std::thread::sleep(std::time::Duration::from_micros(50));
            }
        });
    }
}

impl<P: Payload> Drop for ASubCore<P> {
    fn drop(&mut self) {
        self.release();
    }
}

/// `$wrap(py, obj)` shapes the `try_take` result: bytes return the object itself
/// (None = nothing ready); objects return a 1-tuple, since `None` is a valid object.
macro_rules! async_subscriber_class {
    ($S:ident, $py:literal, $wrap:expr) => {
        #[pymethods]
        impl $S {
            /// Await the next message. Raises SubscriberLagError if this subscriber fell
            /// behind (it then continues from the oldest retained message, or call
            /// `resubscribe()` to jump to the head), ChannelClosedError once closed and drained.
            fn recv<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
                self.c.next_future(py, false)
            }

            /// Fast path for `recv`: return a message that is already queued, without a
            /// task round-trip. None = nothing ready (or the receiver is busy): take the slow path.
            fn try_take(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
                Ok(self.c.try_take()?.map(|m| ($wrap)(py, m.into_py_obj(py))))
            }

            /// Everything currently queued, without awaiting.
            fn drain(&self, py: Python<'_>) -> Vec<Py<PyAny>> {
                self.c
                    .drain()
                    .into_iter()
                    .map(|m| m.into_py_obj(py))
                    .collect()
            }

            /// Jump to the current head after a SubscriberLagError. Messages in between
            /// are lost for this subscriber. Not allowed while a recv is in flight.
            fn resubscribe(&self) -> PyResult<()> {
                self.c.resubscribe()
            }

            #[getter]
            fn queue_depth(&self) -> usize {
                self.c.queue_depth()
            }
            #[getter]
            fn name(&self) -> &str {
                &self.c.slot.name
            }

            fn detach(&self) {
                self.c.release();
            }

            /// Cancellation barrier. Cancelling a Python `recv` aborts its Rust task
            /// asynchronously; until that task is dropped it still holds the receiver, so
            /// drain / queue_depth / detach would see it "busy". Called by the Python
            /// wrapper right after a cancel: waits (bounded, GIL released) for the lock.
            /// shortcut: gives up after ~100 ms, which only matters if another recv on
            /// the same subscriber is legitimately pending; upgrade by tracking recvs.
            fn settle(&self, py: Python<'_>) {
                self.c.settle(py);
            }

            /// Ends the `async for` cleanly on close; lag and PublishersGoneError propagate.
            fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
                self.c.next_future(py, true)
            }

            fn __repr__(&self) -> String {
                format!("{}(name={:?})", $py, self.c.slot.name)
            }
        }
    };
}

// Wrapped by oceanliner._async.AsyncSubscriber, which adds the cancellation barrier (`settle`).
#[pyclass(name = "_AsyncSubscriber", module = "oceanliner.oceanliner")]
pub struct AsyncSubscriber {
    c: ASubCore<Bytes>,
}
async_subscriber_class!(
    AsyncSubscriber,
    "_AsyncSubscriber",
    |_: Python<'_>, o: Py<PyAny>| o
);

// Wrapped by oceanliner._async.AsyncObjectSubscriber (adds the optional copier).
#[pyclass(name = "_AsyncObjectSubscriber", module = "oceanliner.oceanliner")]
pub struct AsyncObjSubscriber {
    c: ASubCore<Obj>,
}
async_subscriber_class!(
    AsyncObjSubscriber,
    "_AsyncObjectSubscriber",
    |py: Python<'_>, o: Py<PyAny>| { PyTuple::new(py, [o]).expect("1-tuple").into_any().unbind() }
);

// ── free functions ───────────────────────────────────────────────────────────

fn check_capacity(capacity: usize) -> PyResult<()> {
    if capacity == 0 {
        return Err(PyValueError::new_err("capacity must be > 0"));
    }
    Ok(())
}

/// `capacity` is the ring size for the whole name, applied by whoever creates it first.
#[pyfunction]
#[pyo3(name = "_async_publisher", signature = (name, capacity = 1024))]
pub fn async_publisher(name: &str, capacity: usize) -> PyResult<AsyncPublisher> {
    Ok(AsyncPublisher {
        c: APubCore::attach(name, capacity)?,
    })
}

#[pyfunction]
#[pyo3(name = "_async_object_publisher", signature = (name, capacity = 1024))]
pub fn async_object_publisher(name: &str, capacity: usize) -> PyResult<AsyncObjPublisher> {
    Ok(AsyncObjPublisher {
        c: APubCore::attach(name, capacity)?,
    })
}

#[pyfunction]
#[pyo3(name = "_async_subscriber", signature = (name, capacity = 1024, raise_on_publishers_gone = false))]
pub fn async_subscriber(
    name: &str,
    capacity: usize,
    raise_on_publishers_gone: bool,
) -> PyResult<AsyncSubscriber> {
    Ok(AsyncSubscriber {
        c: ASubCore::attach(name, capacity, raise_on_publishers_gone)?,
    })
}

#[pyfunction]
#[pyo3(name = "_async_object_subscriber", signature = (name, capacity = 1024, raise_on_publishers_gone = false))]
pub fn async_object_subscriber(
    name: &str,
    capacity: usize,
    raise_on_publishers_gone: bool,
) -> PyResult<AsyncObjSubscriber> {
    Ok(AsyncObjSubscriber {
        c: ASubCore::attach(name, capacity, raise_on_publishers_gone)?,
    })
}
