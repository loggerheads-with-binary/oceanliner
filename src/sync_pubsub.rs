//! Sync publisher / subscriber handles over `sync_registry`.
//!
//! Blocking calls release the GIL via `detach`. `crossbeam_channel`'s
//! `Receiver` is `Sync`, so no mutex is needed and `queue_depth` never waits
//! behind a blocked `recv`.

use crate::registry::{Bytes, Obj, Payload};
use crate::sync_registry::{Closed, Gone, Slot, OBJ_REGISTRY, REGISTRY};
use crossbeam_channel::{never, select, Receiver, SendTimeoutError, TryRecvError, TrySendError};
use pyo3::create_exception;
use pyo3::exceptions::{PyException, PyTimeoutError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyType};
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

/// Payload-generic publisher logic; the pyclasses below only convert arguments.
pub struct PubCore<P: Payload> {
    slot: Arc<Slot<P>>,
    detached: AtomicBool,
}

impl<P: Payload> PubCore<P> {
    pub fn attach(name: &str) -> PyResult<Self> {
        check_name(name)?;
        let r = P::sync_registry().with_slot(name, |s| s.add_publisher().map(|n| (s.clone(), n)));
        let (slot, n) = r.map_err(|Closed| closed_err("channel", name))?;
        tracing::info!(name, publisher_count = n, "Publisher attached");
        Ok(PubCore {
            slot,
            detached: AtomicBool::new(false),
        })
    }

    fn detach(&self) {
        if !self.detached.swap(true, AcqRel) {
            let remaining = self.slot.remove_publisher();
            debug!(name = %self.slot.name, remaining_publishers = remaining, "Publisher dropped");
            P::sync_registry().gc(&self.slot);
        }
    }

    fn live(&self) -> PyResult<()> {
        if self.detached.load(Acquire) || self.slot.is_closed() {
            return Err(closed_err("channel", &self.slot.name));
        }
        Ok(())
    }

    fn publish(&self, make: impl FnOnce() -> P, len: usize) -> PyResult<usize> {
        self.live()?;
        self.slot
            .publish(make, len)
            .map(|(sent, _)| sent)
            .map_err(|Closed| closed_err("channel", &self.slot.name))
    }

    fn publish_wait(
        &self,
        py: Python<'_>,
        make: impl FnOnce() -> P,
        timeout_ms: Option<u64>,
    ) -> PyResult<usize> {
        self.live()?;
        let senders = self
            .slot
            .snapshot_senders()
            .map_err(|Closed| closed_err("channel", &self.slot.name))?;
        if senders.is_empty() {
            return Ok(0);
        }
        let msg = make();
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
            let (more, t) = py.detach(|| {
                let mut sent = 0;
                for (tx, attached) in rest {
                    let mut item = msg.clone();
                    // Wait in short slices so a detach/close of this subscriber releases us.
                    while attached.load(Acquire) {
                        let slice = deadline.map_or(WAIT_SLICE, |d| {
                            d.saturating_duration_since(Instant::now()).min(WAIT_SLICE)
                        });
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
}

impl<P: Payload> Drop for PubCore<P> {
    fn drop(&mut self) {
        self.detach();
    }
}

/// Stamp out a publisher pyclass. `$arg: $argty` is what Python passes to
/// `publish`; `$make` builds the shared payload from it and `$len` is for logs.
macro_rules! publisher_class {
    ($S:ident, $py:literal, $P:ty, $arg:ident : $argty:ty, $make:expr, $len:expr) => {
        #[pyclass(name = $py, module = "oceanliner.oceanliner")]
        pub struct $S {
            c: PubCore<$P>,
        }

        #[pymethods]
        impl $S {
            /// Fan out to every subscriber with buffer space; never blocks. Returns
            /// how many received it. Full subscribers are skipped (see `Subscriber.dropped`).
            fn publish(&self, $arg: $argty) -> PyResult<usize> {
                let len = $len;
                self.c.publish(|| $make, len)
            }

            /// Lossless fan-out: waits until every subscriber has accepted (so don't call
            /// it from the thread that is supposed to drain them). Returns the
            /// number delivered (0 if nobody is subscribed). With `timeout_ms`, raises
            /// TimeoutError if some subscriber is still full at the deadline (others
            /// may already have the message).
            #[pyo3(signature = ($arg, timeout_ms = None))]
            fn publish_wait(
                &self,
                py: Python<'_>,
                $arg: $argty,
                timeout_ms: Option<u64>,
            ) -> PyResult<usize> {
                self.c.publish_wait(py, || $make, timeout_ms)
            }

            #[getter]
            fn subscriber_count(&self) -> usize {
                self.c.slot.subscriber_count()
            }

            #[getter]
            fn name(&self) -> &str {
                &self.c.slot.name
            }

            /// Release this handle. The channel itself stays open (see `oceanliner.close`).
            fn detach(&self) {
                self.c.detach();
            }

            fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
                slf
            }
            fn __exit__(
                &self,
                _t: &Bound<'_, PyAny>,
                _v: &Bound<'_, PyAny>,
                _tb: &Bound<'_, PyAny>,
            ) -> bool {
                self.c.detach();
                false
            }
            fn __repr__(&self) -> String {
                format!("{}(name={:?})", $py, self.c.slot.name)
            }
        }
    };
}

publisher_class!(SyncPublisher, "Publisher", Bytes, data: &[u8], Arc::from(data), data.len());
publisher_class!(SyncObjPublisher, "ObjectPublisher", Obj, obj: Py<PyAny>, Arc::new(obj), 0);

// ── Subscriber ───────────────────────────────────────────────────────────────

enum PullErr {
    Closed,
    Gone,
}

/// Payload-generic subscriber logic; the pyclasses below only convert results.
pub struct SubCore<P: Payload> {
    slot: Arc<Slot<P>>,
    id: u64,
    rx: Receiver<P>,
    dropped: Arc<AtomicU64>,
    gone: Option<Gone>,
    wake_rx: Option<Receiver<()>>,
}

enum Waited<P> {
    Data(P),
    Wake,
    Timeout,
    Closed,
}

enum Mode {
    Block,
    Until(Instant),
    Try,
}

impl<P: Payload> SubCore<P> {
    pub fn attach(name: &str, capacity: usize, raise_on_publishers_gone: bool) -> PyResult<Self> {
        check_name(name)?;
        if capacity == 0 {
            return Err(PyValueError::new_err("capacity must be > 0"));
        }
        let r = P::sync_registry().with_slot(name, |s| {
            s.add_subscriber(capacity, raise_on_publishers_gone)
                .map(|p| (s.clone(), p))
        });
        let (slot, p) = r.map_err(|Closed| closed_err("channel", name))?;
        Ok(SubCore {
            slot,
            id: p.id,
            rx: p.rx,
            dropped: p.dropped,
            gone: p.gone,
            wake_rx: p.wake_rx,
        })
    }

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
    fn wait(&self, py: Python<'_>, deadline: Option<Instant>) -> Waited<P> {
        let none = never::<()>();
        let wake = self.wake_rx.as_ref().unwrap_or(&none);
        py.detach(|| match deadline {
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

    fn pull(&self, py: Python<'_>, mode: Mode) -> Result<Option<P>, PullErr> {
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
                    Err(_) => self.wait(
                        py,
                        if let Mode::Until(d) = mode {
                            Some(d)
                        } else {
                            None
                        },
                    ),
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

    fn recv(&self, py: Python<'_>) -> PyResult<P> {
        match self.pull(py, Mode::Block) {
            Ok(Some(b)) => Ok(b),
            Ok(None) => unreachable!("Mode::Block never yields None"),
            Err(e) => Err(self.to_py(e)),
        }
    }

    fn recv_timeout(&self, py: Python<'_>, timeout_ms: u64) -> PyResult<P> {
        let d = Instant::now() + Duration::from_millis(timeout_ms);
        match self.pull(py, Mode::Until(d)) {
            Ok(Some(b)) => Ok(b),
            Ok(None) => Err(PyTimeoutError::new_err("recv timed out")),
            Err(e) => Err(self.to_py(e)),
        }
    }

    fn try_recv(&self, py: Python<'_>) -> PyResult<Option<P>> {
        self.pull(py, Mode::Try).map_err(|e| self.to_py(e))
    }

    /// Ends cleanly (None) on close; PublishersGoneError still propagates.
    fn next(&self, py: Python<'_>) -> PyResult<Option<P>> {
        match self.pull(py, Mode::Block) {
            Ok(b) => Ok(b),
            Err(PullErr::Closed) => Ok(None),
            Err(e) => Err(self.to_py(e)),
        }
    }

    fn drain(&self) -> Vec<P> {
        let mut out = Vec::new();
        while let Ok(b) = self.rx.try_recv() {
            out.push(b);
        }
        out
    }

    fn detach(&self) {
        self.slot.remove_subscriber(self.id);
        P::sync_registry().gc(&self.slot);
    }
}

impl<P: Payload> Drop for SubCore<P> {
    fn drop(&mut self) {
        self.detach();
    }
}

/// `queue.Empty`, the Python convention for "nothing queued" when `None` is a valid message.
fn empty_error(py: Python<'_>) -> PyErr {
    let ty = py
        .import("queue")
        .and_then(|m| m.getattr("Empty"))
        .and_then(|t| t.cast_into::<PyType>().map_err(PyErr::from));
    match ty {
        Ok(t) => PyErr::from_type(t, "queue is empty"),
        Err(e) => e,
    }
}

/// Stamp out a subscriber pyclass. `$conv(&self, py, payload)` turns a queued
/// payload into the Python object handed to the caller; `$empty(py)` is what
/// `try_recv` yields when nothing is queued (`None`, or `queue.Empty` raised).
macro_rules! subscriber_class {
    ($S:ident, $py:literal, $conv:expr, $empty:expr) => {
        #[pymethods]
        impl $S {
            /// Block until a message arrives. Raises ChannelClosedError once the
            /// channel is closed and drained.
            fn recv(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
                ($conv)(self, py, self.c.recv(py)?)
            }

            fn recv_timeout(&self, py: Python<'_>, timeout_ms: u64) -> PyResult<Py<PyAny>> {
                ($conv)(self, py, self.c.recv_timeout(py, timeout_ms)?)
            }

            fn try_recv(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
                match self.c.try_recv(py)? {
                    Some(p) => ($conv)(self, py, p),
                    None => ($empty)(py),
                }
            }

            /// Everything currently queued, without blocking.
            fn drain(&self, py: Python<'_>) -> PyResult<Vec<Py<PyAny>>> {
                self.c
                    .drain()
                    .into_iter()
                    .map(|p| ($conv)(self, py, p))
                    .collect()
            }

            #[getter]
            fn queue_depth(&self) -> usize {
                self.c.rx.len()
            }

            /// Messages skipped for this subscriber because its buffer was full.
            #[getter]
            fn dropped(&self) -> u64 {
                self.c.dropped.load(Relaxed)
            }

            #[getter]
            fn name(&self) -> &str {
                &self.c.slot.name
            }

            /// Release this handle; further recv raises ChannelClosedError once drained.
            fn detach(&self) {
                self.c.detach();
            }

            fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
                slf
            }
            /// Ends cleanly on close; PublishersGoneError still propagates.
            fn __next__(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
                match self.c.next(py)? {
                    Some(p) => ($conv)(self, py, p).map(Some),
                    None => Ok(None),
                }
            }

            fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
                slf
            }
            fn __exit__(
                &self,
                _t: &Bound<'_, PyAny>,
                _v: &Bound<'_, PyAny>,
                _tb: &Bound<'_, PyAny>,
            ) -> bool {
                self.c.detach();
                false
            }
            fn __repr__(&self) -> String {
                format!(
                    "{}(name={:?}, queue_depth={})",
                    $py,
                    self.c.slot.name,
                    self.c.rx.len()
                )
            }
        }
    };
}

#[pyclass(name = "Subscriber", module = "oceanliner.oceanliner")]
pub struct SyncSubscriber {
    c: SubCore<Bytes>,
}

subscriber_class!(
    SyncSubscriber,
    "Subscriber",
    |_: &SyncSubscriber, py: Python<'_>, b: Bytes| -> PyResult<Py<PyAny>> {
        Ok(PyBytes::new(py, &b).into_any().unbind())
    },
    |py: Python<'_>| -> PyResult<Py<PyAny>> { Ok(py.None()) }
);

/// Receives the very object the publisher passed (`is` holds), or `copier(obj)`
/// when one was given. The copier runs in the receiving thread, per delivery;
/// if it raises, that message is consumed and the error propagates.
#[pyclass(name = "ObjectSubscriber", module = "oceanliner.oceanliner")]
pub struct SyncObjSubscriber {
    c: SubCore<Obj>,
    copier: Option<Py<PyAny>>,
}

subscriber_class!(
    SyncObjSubscriber,
    "ObjectSubscriber",
    |s: &SyncObjSubscriber, py: Python<'_>, o: Obj| -> PyResult<Py<PyAny>> {
        match &s.copier {
            None => Ok(o.clone_ref(py)),
            Some(c) => c.call1(py, (o.bind(py),)),
        }
    },
    |py: Python<'_>| -> PyResult<Py<PyAny>> { Err(empty_error(py)) }
);

// ── free functions ───────────────────────────────────────────────────────────

#[pyfunction]
pub fn publisher(name: &str) -> PyResult<SyncPublisher> {
    Ok(SyncPublisher {
        c: PubCore::attach(name)?,
    })
}

#[pyfunction]
pub fn object_publisher(name: &str) -> PyResult<SyncObjPublisher> {
    Ok(SyncObjPublisher {
        c: PubCore::attach(name)?,
    })
}

#[pyfunction]
#[pyo3(signature = (name, capacity = 1024, raise_on_publishers_gone = false))]
pub fn subscriber(
    name: &str,
    capacity: usize,
    raise_on_publishers_gone: bool,
) -> PyResult<SyncSubscriber> {
    Ok(SyncSubscriber {
        c: SubCore::attach(name, capacity, raise_on_publishers_gone)?,
    })
}

#[pyfunction]
#[pyo3(signature = (name, capacity = 1024, raise_on_publishers_gone = false, *, copier = None))]
pub fn object_subscriber(
    name: &str,
    capacity: usize,
    raise_on_publishers_gone: bool,
    copier: Option<Py<PyAny>>,
) -> PyResult<SyncObjSubscriber> {
    if let Some(c) = &copier {
        if !Python::attach(|py| c.bind(py).is_callable()) {
            return Err(pyo3::exceptions::PyTypeError::new_err(
                "copier must be callable or None",
            ));
        }
    }
    Ok(SyncObjSubscriber {
        c: SubCore::attach(name, capacity, raise_on_publishers_gone)?,
        copier,
    })
}

pub(crate) fn parse_age(older_than: f64) -> PyResult<Duration> {
    if !older_than.is_finite() || older_than < 0.0 {
        return Err(PyValueError::new_err(
            "older_than must be a non-negative number of seconds",
        ));
    }
    // try_from: a huge finite value (1e30) would panic in from_secs_f64.
    Duration::try_from_secs_f64(older_than)
        .map_err(|_| PyValueError::new_err("older_than is too large"))
}

/// The five registry-management functions for one registry. Close: existing
/// subscribers drain then see the close, new attaches raise ChannelClosedError,
/// publishers raise on publish. Reopen: un-close a name (handles from before the
/// close stay dead). Sweep: forget names closed at least `older_than` seconds ago
/// (0 = all); same as reopening them.
macro_rules! registry_fns {
    ($reg:expr, $close:ident, $reopen:ident, $sweep:ident, $list:ident, $list_closed:ident) => {
        #[pyfunction]
        pub fn $close(name: &str) -> PyResult<()> {
            check_name(name)?;
            $reg.close(name);
            Ok(())
        }

        #[pyfunction]
        pub fn $reopen(name: &str) -> bool {
            $reg.reopen(name)
        }

        #[pyfunction]
        #[pyo3(signature = (older_than = 0.0))]
        pub fn $sweep(older_than: f64) -> PyResult<usize> {
            Ok($reg.sweep(parse_age(older_than)?))
        }

        #[pyfunction]
        pub fn $list() -> Vec<String> {
            $reg.list(false)
        }

        #[pyfunction]
        pub fn $list_closed() -> Vec<String> {
            $reg.list(true)
        }
    };
}

registry_fns!(
    REGISTRY,
    close,
    reopen,
    sweep_closed,
    list_channels,
    list_closed
);
registry_fns!(
    OBJ_REGISTRY,
    object_close,
    object_reopen,
    object_sweep_closed,
    object_list_channels,
    object_list_closed
);
registry_fns!(
    crate::async_registry::AREGISTRY,
    async_close,
    async_reopen,
    async_sweep_closed,
    async_list_channels,
    async_list_closed
);
registry_fns!(
    crate::async_registry::OBJ_AREGISTRY,
    async_object_close,
    async_object_reopen,
    async_object_sweep_closed,
    async_object_list_channels,
    async_object_list_closed
);
