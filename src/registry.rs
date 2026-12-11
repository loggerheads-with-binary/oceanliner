//! Name → slot map shared by the sync and async sides (each side has its own
//! instance, so the two never see each other). Lock order: map → slot internals.

use pyo3::prelude::*;
use pyo3::types::PyBytes;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tracing::info;

/// Simulated time for deterministic tests: `now()` is real time plus an offset
/// that tests move forward with `advance_clock` (never backwards).
static CLOCK_OFFSET_NS: AtomicU64 = AtomicU64::new(0);

pub fn now() -> Instant {
    Instant::now() + Duration::from_nanos(CLOCK_OFFSET_NS.load(Relaxed))
}

pub fn advance_clock(d: Duration) {
    CLOCK_OFFSET_NS.fetch_add(d.as_nanos() as u64, Relaxed);
}

/// What a channel carries. Bytes channels move `Arc<[u8]>`; object channels move
/// `Arc<Py<PyAny>>` (shared by reference, never pickled). Each payload type has its
/// own sync and async registry, so the four kinds never see each other.
pub trait Payload: Clone + Send + Sync + 'static {
    /// The Python object a subscriber receives for this payload (before any copier).
    fn into_py_obj(self, py: Python<'_>) -> Py<PyAny>;
    fn sync_registry() -> &'static Registry<crate::sync_registry::Slot<Self>>;
    fn async_registry() -> &'static Registry<crate::async_registry::ASlot<Self>>;
}

pub type Bytes = Arc<[u8]>;
pub type Obj = Arc<pyo3::Py<PyAny>>;

impl Payload for Bytes {
    fn into_py_obj(self, py: Python<'_>) -> Py<PyAny> {
        PyBytes::new(py, &self).into_any().unbind()
    }
    fn sync_registry() -> &'static Registry<crate::sync_registry::Slot<Self>> {
        &crate::sync_registry::REGISTRY
    }
    fn async_registry() -> &'static Registry<crate::async_registry::ASlot<Self>> {
        &crate::async_registry::AREGISTRY
    }
}

impl Payload for Obj {
    fn into_py_obj(self, py: Python<'_>) -> Py<PyAny> {
        self.clone_ref(py)
    }
    fn sync_registry() -> &'static Registry<crate::sync_registry::Slot<Self>> {
        &crate::sync_registry::OBJ_REGISTRY
    }
    fn async_registry() -> &'static Registry<crate::async_registry::ASlot<Self>> {
        &crate::async_registry::OBJ_AREGISTRY
    }
}

pub trait SlotOps: Send + Sync + 'static {
    fn create(name: &str) -> Self;
    fn name(&self) -> &str;
    fn is_closed(&self) -> bool;
    /// Open and no handles attached: safe to forget.
    fn is_idle(&self) -> bool;
    /// False if it was already closed.
    fn close(&self) -> bool;
    fn closed_for(&self) -> Option<Duration>;
}

pub struct Registry<S> {
    map: RwLock<HashMap<String, Arc<S>>>,
}

impl<S: SlotOps> Registry<S> {
    pub fn new() -> Self {
        Registry {
            map: RwLock::new(HashMap::new()),
        }
    }

    /// Run `f` (which should attach a handle) with the slot, creating it if
    /// needed. Runs under the map lock so `gc` cannot remove the slot between
    /// lookup and attach.
    pub fn with_slot<R>(&self, name: &str, f: impl FnOnce(&Arc<S>) -> R) -> R {
        if let Some(s) = self.map.read().unwrap().get(name) {
            return f(s);
        }
        let mut map = self.map.write().unwrap();
        let s = map.entry(name.to_string()).or_insert_with(|| {
            info!(name, "Channel slot created");
            Arc::new(S::create(name))
        });
        f(s)
    }

    /// Remove `slot` if it is open and has no handles left.
    pub fn gc(&self, slot: &Arc<S>) {
        let mut map = self.map.write().unwrap();
        if slot.is_idle() && map.get(slot.name()).is_some_and(|s| Arc::ptr_eq(s, slot)) {
            map.remove(slot.name());
            info!(name = slot.name(), "Channel slot GC'd");
        }
    }

    /// Close `name` (creating a tombstone if it never existed).
    pub fn close(&self, name: &str) {
        if self.with_slot(name, |s| s.close()) {
            info!(name, "Channel closed");
        }
    }

    /// Forget the tombstone so `name` can be attached to again. Handles from
    /// before the close stay dead. Returns whether `name` was closed.
    pub fn reopen(&self, name: &str) -> bool {
        let mut map = self.map.write().unwrap();
        let was_closed = map.get(name).is_some_and(|s| s.is_closed());
        if was_closed {
            map.remove(name);
            info!(name, "Channel reopened");
        }
        was_closed
    }

    /// Drop tombstones closed at least `older_than` ago. Returns how many.
    pub fn sweep(&self, older_than: Duration) -> usize {
        let mut map = self.map.write().unwrap();
        let before = map.len();
        map.retain(|_, s| !s.closed_for().is_some_and(|age| age >= older_than));
        let n = before - map.len();
        if n > 0 {
            info!(removed = n, "Swept closed channels");
        }
        n
    }

    pub fn list(&self, closed: bool) -> Vec<String> {
        let map = self.map.read().unwrap();
        let mut v: Vec<String> = map
            .iter()
            .filter(|(_, s)| s.is_closed() == closed)
            .map(|(k, _)| k.clone())
            .collect();
        v.sort(); // deterministic output (HashMap order is random)
        v
    }
}
