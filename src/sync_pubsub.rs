//! Sync publisher / subscriber handles over `sync_registry`.
//!
//! Blocking calls release the GIL via `allow_threads`. `crossbeam_channel`'s
//! `Receiver` is `Sync`, so no mutex is needed and `queue_depth` never waits
//! behind a blocked `recv`.

use crate::sync_registry::{Closed, Gone, Item, REGISTRY, Slot};
use crossbeam_channel::{never, select, Receiver, SendTimeoutError, TryRecvError, TrySendError};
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

/// How often a blocked `publish_wait` re-checks that its subscriber is still attached.
const WAIT_SLICE: Duration = Duration::from_millis(20);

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
        // Fast path with the GIL held: deliver in attach order until a subscriber is full.
        let mut sent = 0;
        let mut first_full = senders.len();
        for (i, (tx, attached)) in senders.iter().enumerate() {
            if !attached.load(Acquire) {
                continue;
            }
            match tx.try_send(msg.clone()) {
                Ok(()) => sent += 1,
                Err(TrySendError::Disconnected(_)) => {}
                Err(TrySendError::Full(_)) => {
                    first_full = i;
                    break;
                }
            }
        }
        let mut timed_out = false;
        if first_full < senders.len() {
            let rest = &senders[first_full..];
            let (more, t) = py.allow_threads(|| {
                let mut sent = 0;
                for (tx, attached) in rest {
                    let mut item = msg.clone();
                    // Wait in short slices so a detach/close of this subscriber releases us.
                    while attached.load(Acquire) {
                        let slice = deadline.map_or(WAIT_SLICE, |d| d.saturating_duration_since(Instant::now()).min(WAIT_SLICE));
                        match tx.send_timeout(item, slice) {
                            Ok(()) => {
                                sent += 1;
                                break;
                            }
                            Err(SendTimeoutError::Timeout(it)) => {
                                if deadline.is_some_and(|d| Instant::now() >= d) {
                                    return (sent, true);
                                }
                                item = it;
                            }
                            Err(SendTimeoutError::Disconnected(_)) => break,
                        }
                    }
                }
                (sent, false)
            });
            sent += more;
            timed_out = t;
        }
        if timed_out {
            return Err(PyTimeoutError::new_err(format!(
                "publish_wait timed out after delivering to {sent} subscriber(s)"
            )));
        }
        if self.slot.is_closed() {
            return Err(closed_err("channel", &self.slot.name)); // closed while we waited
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
    gone: Option<Gone>,
    wake_rx: Option<Receiver<()>>,
}

enum Waited {
    Data(Item),
    Wake,
    Timeout,
    Closed,
}

enum Mode {
    Block,
    Until(Instant),
    Try,
}

impl SyncSubscriber {
    /// Raise-once check for raise_on_publishers_gone. Data always drains first
    /// (the check needs an empty queue); a blocked receiver is woken through
    /// `wake_rx`, a busy one reaches this check on its next pull.
    fn check_gone(&self) -> Result<(), PullErr> {
        if let Some(g) = &self.gone {
            if g.flag.load(Acquire)
                && self.rx.is_empty()
                && self.slot.publisher_count() == 0
                && g.flag.swap(false, AcqRel)
            {
                return Err(PullErr::Gone);
            }
        }
        Ok(())
    }

    /// Block (GIL released) until data, a gone wake-up, close, or the deadline.
    fn wait(&self, py: Python<'_>, deadline: Option<Instant>) -> Waited {
        let none = never::<()>();
        let wake = self.wake_rx.as_ref().unwrap_or(&none);
        py.allow_threads(|| match deadline {
            None => select! {
                recv(self.rx) -> m => m.map_or(Waited::Closed, Waited::Data),
                recv(wake) -> _ => Waited::Wake,
            },
            Some(d) => select! {
                recv(self.rx) -> m => m.map_or(Waited::Closed, Waited::Data),
                recv(wake) -> _ => Waited::Wake,
                default(d.saturating_duration_since(Instant::now())) => Waited::Timeout,
            },
        })
    }

    fn pull(&self, py: Python<'_>, mode: Mode) -> Result<Option<Item>, PullErr> {
        loop {
            self.check_gone()?;
            let waited = match mode {
                Mode::Try => match self.rx.try_recv() {
                    Ok(i) => Waited::Data(i),
                    Err(TryRecvError::Empty) => return Ok(None),
                    Err(TryRecvError::Disconnected) => return Err(PullErr::Closed),
                },
                // Data already queued: take it with the GIL held (releasing and re-taking it
                // is expensive under contention); only block when there is nothing.
                Mode::Block | Mode::Until(_) => match self.rx.try_recv() {
                    Ok(i) => Waited::Data(i),
                    Err(_) => self.wait(py, if let Mode::Until(d) = mode { Some(d) } else { None }),
                },
            };
            match waited {
                Waited::Data(b) => return Ok(Some(b)),
                Waited::Wake => {} // loop: re-check; stale if a publisher re-attached
                Waited::Timeout => return Ok(None),
                Waited::Closed => return Err(PullErr::Closed),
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
        while let Ok(b) = self.rx.try_recv() {
            out.push(PyBytes::new_bound(py, &b));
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
    Ok(SyncSubscriber { slot, id: p.id, rx: p.rx, dropped: p.dropped, gone: p.gone, wake_rx: p.wake_rx })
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
