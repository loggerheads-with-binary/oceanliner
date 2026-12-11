//! Sync publisher / subscriber handles over `sync_registry`.
//!
//! Blocking calls release the GIL via `allow_threads`. `crossbeam_channel`'s
//! `Receiver` is `Sync`, so no mutex is needed and `queue_depth` never waits
//! behind a blocked `recv`.

use crate::sync_registry::{Closed, Item, REGISTRY, Slot};
use crossbeam_channel::{Receiver, RecvTimeoutError, SendTimeoutError, TryRecvError};
use pyo3::create_exception;
use pyo3::exceptions::{PyException, PyTimeoutError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::*};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::debug;

create_exception!(oceanliner, OceanError, PyException);
create_exception!(oceanliner, ChannelClosedError, OceanError);
create_exception!(oceanliner, PublishersGoneError, OceanError);

pub(crate) fn closed_err(what: &str, name: &str) -> PyErr {
    ChannelClosedError::new_err(format!("{what} '{name}' is closed"))
}

pub(crate) fn check_name(name: &str) -> PyResult<()> {
    if name.is_empty() {
        return Err(PyValueError::new_err("name must not be empty"));
    }
    Ok(())
}

// ── Publisher ────────────────────────────────────────────────────────────────

#[pyclass(name = "Publisher", module = "oceanliner.oceanliner")]
pub struct SyncPublisher {
    slot: Arc<Slot>,
    detached: AtomicBool,
}

impl SyncPublisher {
    fn detach_inner(&self) {
        if !self.detached.swap(true, AcqRel) {
            let remaining = self.slot.remove_publisher();
            debug!(name = %self.slot.name, remaining_publishers = remaining, "Publisher dropped");
            REGISTRY.gc(&self.slot);
        }
    }
    fn live(&self) -> PyResult<()> {
        if self.detached.load(Acquire) || self.slot.is_closed() {
            return Err(closed_err("channel", &self.slot.name));
        }
        Ok(())
    }
}

impl Drop for SyncPublisher {
    fn drop(&mut self) {
        self.detach_inner();
    }
}

#[pymethods]
impl SyncPublisher {
    /// Fan out to every subscriber with buffer space; never blocks. Returns
    /// how many received it. Full subscribers are skipped (see `Subscriber.dropped`).
    fn publish(&self, data: &[u8]) -> PyResult<usize> {
        self.live()?;
        self.slot
            .publish(data)
            .map(|(sent, _)| sent)
            .map_err(|Closed| closed_err("channel", &self.slot.name))
    }

    /// Lossless fan-out: waits until every subscriber has accepted (so don't call
    /// it from the thread that is supposed to drain them). Returns the
    /// number delivered (0 if nobody is subscribed). With `timeout_ms`, raises
    /// TimeoutError if some subscriber is still full at the deadline (others
    /// may already have the message).
    #[pyo3(signature = (data, timeout_ms = None))]
    fn publish_wait(&self, py: Python<'_>, data: &[u8], timeout_ms: Option<u64>) -> PyResult<usize> {
        self.live()?;
        let senders = self
            .slot
            .snapshot_senders()
            .map_err(|Closed| closed_err("channel", &self.slot.name))?;
        if senders.is_empty() {
            return Ok(0);
        }
        let msg: Arc<[u8]> = Arc::from(data);
        let deadline = timeout_ms.map(|ms| Instant::now() + Duration::from_millis(ms));
        let (sent, timed_out) = py.allow_threads(|| {
            let mut sent = 0;
            for tx in &senders {
                let item = Item::Data(msg.clone());
                let r = match deadline {
                    None => tx.send(item).map_err(|_| false),
                    Some(d) => tx.send_deadline(item, d).map_err(|e| matches!(e, SendTimeoutError::Timeout(_))),
                };
                match r {
                    Ok(()) => sent += 1,
                    Err(true) => return (sent, true),
                    Err(false) => {} // subscriber detached meanwhile
                }
            }
            (sent, false)
        });
        if timed_out {
            return Err(PyTimeoutError::new_err(format!(
                "publish_wait timed out after delivering to {sent} subscriber(s)"
            )));
        }
        Ok(sent)
    }

    #[getter]
    fn subscriber_count(&self) -> usize {
        self.slot.subscriber_count()
    }

    #[getter]
    fn name(&self) -> &str {
        &self.slot.name
    }

    /// Release this handle. The channel itself stays open (see `oceanliner.close`).
    fn detach(&self) {
        self.detach_inner();
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }
    fn __exit__(&self, _t: &Bound<'_, PyAny>, _v: &Bound<'_, PyAny>, _tb: &Bound<'_, PyAny>) -> bool {
        self.detach_inner();
        false
    }
    fn __repr__(&self) -> String {
        format!("Publisher(name={:?})", self.slot.name)
    }
}

// ── Subscriber ───────────────────────────────────────────────────────────────

enum PullErr {
    Closed,
    Gone,
}

#[pyclass(name = "Subscriber", module = "oceanliner.oceanliner")]
pub struct SyncSubscriber {
    slot: Arc<Slot>,
    id: u64,
    rx: Receiver<Item>,
    dropped: Arc<AtomicU64>,
    gone: Option<Arc<AtomicBool>>,
}

enum Mode {
    Block,
    Until(Instant),
    Try,
}

impl SyncSubscriber {
    /// Raise-once check for raise_on_publishers_gone. The flag is set before
    /// the wake-up sentinel is sent, and a failed sentinel send means the queue
    /// was full, so a later pop is guaranteed to reach this check with an empty
    /// queue — the notification cannot be lost.
    fn check_gone(&self) -> Result<(), PullErr> {
        if let Some(g) = &self.gone {
            if g.load(Acquire)
                && self.rx.is_empty()
                && self.slot.publisher_count() == 0
                && g.swap(false, AcqRel)
            {
                return Err(PullErr::Gone);
            }
        }
        Ok(())
    }

    fn pull(&self, py: Python<'_>, mode: Mode) -> Result<Option<Arc<[u8]>>, PullErr> {
        loop {
            self.check_gone()?;
            let item = match mode {
                Mode::Try => match self.rx.try_recv() {
                    Ok(i) => i,
                    Err(TryRecvError::Empty) => return Ok(None),
                    Err(TryRecvError::Disconnected) => return Err(PullErr::Closed),
                },
                Mode::Block => py.allow_threads(|| self.rx.recv()).map_err(|_| PullErr::Closed)?,
                Mode::Until(d) => match py.allow_threads(|| self.rx.recv_deadline(d)) {
                    Ok(i) => i,
                    Err(RecvTimeoutError::Timeout) => return Ok(None),
                    Err(RecvTimeoutError::Disconnected) => return Err(PullErr::Closed),
                },
            };
            match item {
                Item::Data(b) => return Ok(Some(b)),
                Item::Gone => self.check_gone()?, // stale if a publisher re-attached: keep waiting
            }
        }
    }

    fn to_py(&self, e: PullErr) -> PyErr {
        match e {
            PullErr::Closed => closed_err("channel", &self.slot.name),
            PullErr::Gone => PublishersGoneError::new_err(format!(
                "all publishers of '{}' have detached",
                self.slot.name
            )),
        }
    }
}

impl Drop for SyncSubscriber {
    fn drop(&mut self) {
        self.slot.remove_subscriber(self.id);
        REGISTRY.gc(&self.slot);
    }
}

#[pymethods]
impl SyncSubscriber {
    /// Block until a message arrives. Raises ChannelClosedError once the
    /// channel is closed and drained.
    fn recv<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        match self.pull(py, Mode::Block) {
            Ok(Some(b)) => Ok(PyBytes::new_bound(py, &b)),
            Ok(None) => unreachable!("Mode::Block never yields None"),
            Err(e) => Err(self.to_py(e)),
        }
    }

    fn recv_timeout<'py>(&self, py: Python<'py>, timeout_ms: u64) -> PyResult<Bound<'py, PyBytes>> {
        let d = Instant::now() + Duration::from_millis(timeout_ms);
        match self.pull(py, Mode::Until(d)) {
            Ok(Some(b)) => Ok(PyBytes::new_bound(py, &b)),
            Ok(None) => Err(PyTimeoutError::new_err("recv timed out")),
            Err(e) => Err(self.to_py(e)),
        }
    }

    fn try_recv<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyBytes>>> {
        match self.pull(py, Mode::Try) {
            Ok(b) => Ok(b.map(|b| PyBytes::new_bound(py, &b))),
            Err(e) => Err(self.to_py(e)),
        }
    }

    /// Everything currently queued, without blocking.
    fn drain<'py>(&self, py: Python<'py>) -> Vec<Bound<'py, PyBytes>> {
        let mut out = Vec::new();
        while let Ok(item) = self.rx.try_recv() {
            if let Item::Data(b) = item {
                out.push(PyBytes::new_bound(py, &b));
            }
        }
        out
    }

    #[getter]
    fn queue_depth(&self) -> usize {
        self.rx.len()
    }

    /// Messages skipped for this subscriber because its buffer was full.
    #[getter]
    fn dropped(&self) -> u64 {
        self.dropped.load(Relaxed)
    }

    #[getter]
    fn name(&self) -> &str {
        &self.slot.name
    }

    /// Release this handle; further recv raises ChannelClosedError once drained.
    fn detach(&self) {
        self.slot.remove_subscriber(self.id);
        REGISTRY.gc(&self.slot);
    }

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }
    /// Ends cleanly on close; PublishersGoneError still propagates.
    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyBytes>>> {
        match self.pull(py, Mode::Block) {
            Ok(b) => Ok(b.map(|b| PyBytes::new_bound(py, &b))),
            Err(PullErr::Closed) => Ok(None),
            Err(e) => Err(self.to_py(e)),
        }
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }
    fn __exit__(&self, _t: &Bound<'_, PyAny>, _v: &Bound<'_, PyAny>, _tb: &Bound<'_, PyAny>) -> bool {
        self.detach();
        false
    }
    fn __repr__(&self) -> String {
        format!("Subscriber(name={:?}, queue_depth={})", self.slot.name, self.rx.len())
    }
}

// ── free functions ───────────────────────────────────────────────────────────

#[pyfunction]
pub fn publisher(name: &str) -> PyResult<SyncPublisher> {
    check_name(name)?;
    let slot = REGISTRY.with_slot(name, |s| s.add_publisher().map(|n| (s.clone(), n)));
    let (slot, n) = slot.map_err(|Closed| closed_err("channel", name))?;
    tracing::info!(name, publisher_count = n, "Publisher attached");
    Ok(SyncPublisher { slot, detached: AtomicBool::new(false) })
}

#[pyfunction]
#[pyo3(signature = (name, capacity = 1024, raise_on_publishers_gone = false))]
pub fn subscriber(name: &str, capacity: usize, raise_on_publishers_gone: bool) -> PyResult<SyncSubscriber> {
    check_name(name)?;
    if capacity == 0 {
        return Err(PyValueError::new_err("capacity must be > 0"));
    }
    let r = REGISTRY.with_slot(name, |s| {
        s.add_subscriber(capacity, raise_on_publishers_gone).map(|p| (s.clone(), p))
    });
    let (slot, p) = r.map_err(|Closed| closed_err("channel", name))?;
    Ok(SyncSubscriber { slot, id: p.id, rx: p.rx, dropped: p.dropped, gone: p.gone })
}

/// Close `name` for good: existing subscribers drain then see the close, new
/// attaches raise ChannelClosedError, publishers raise on publish.
#[pyfunction]
#[pyo3(name = "close")]
pub fn close_channel(name: &str) -> PyResult<()> {
    check_name(name)?;
    REGISTRY.close(name);
    Ok(())
}

/// Un-close `name` so it can be attached to again. Handles from before the
/// close stay dead. Returns whether it was closed.
#[pyfunction]
pub fn reopen(name: &str) -> bool {
    REGISTRY.reopen(name)
}

/// Forget closed names closed at least `older_than` seconds ago (0 = all).
/// Returns how many were removed. Sweeping an old name is the same as reopening it.
#[pyfunction]
#[pyo3(signature = (older_than = 0.0))]
pub fn sweep_closed(older_than: f64) -> PyResult<usize> {
    Ok(REGISTRY.sweep(parse_age(older_than)?))
}

pub(crate) fn parse_age(older_than: f64) -> PyResult<Duration> {
    if !older_than.is_finite() || older_than < 0.0 {
        return Err(PyValueError::new_err("older_than must be a non-negative number of seconds"));
    }
    // try_from: a huge finite value (1e30) would panic in from_secs_f64.
    Duration::try_from_secs_f64(older_than).map_err(|_| PyValueError::new_err("older_than is too large"))
}

#[pyfunction]
pub fn list_channels() -> Vec<String> {
    REGISTRY.list(false)
}

#[pyfunction]
pub fn list_closed() -> Vec<String> {
    REGISTRY.list(true)
}
