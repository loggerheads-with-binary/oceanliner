//! Process-global registry for the async side, over `tokio::sync::broadcast`.
//! Pure Rust, no PyO3.
//!
//! The slot owns the only `broadcast::Sender`: publishers go through the slot,
//! so `close` just takes the sender out. Receivers then drain what is buffered
//! and see `Closed`. Capacity is the ring size, fixed when the slot is created
//! (first creator wins).

use crate::registry::{Bytes, Obj, Registry, SlotOps};
use once_cell::sync::Lazy;
use std::sync::{Mutex, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, watch};
use tracing::{debug, info, warn};

pub use crate::sync_registry::Closed;

pub struct ASlot<P> {
    pub name: String,
    tx: RwLock<Option<broadcast::Sender<P>>>,
    closed_at: Mutex<Option<Instant>>,
    /// Publisher count; subscribers watching for "publishers gone" wait on it.
    pubs: watch::Sender<usize>,
}

impl<P: Clone + Send + 'static> ASlot<P> {
    fn make(name: &str) -> ASlot<P> {
        ASlot {
            name: name.to_string(),
            tx: RwLock::new(None),
            closed_at: Mutex::new(None),
            pubs: watch::channel(0).0,
        }
    }

    /// The broadcast sender is created lazily by the first attach so the
    /// requested capacity can be applied (`create` has no capacity argument).
    fn ensure_tx<'a>(
        &self,
        guard: &'a mut Option<broadcast::Sender<P>>,
        capacity: usize,
    ) -> &'a broadcast::Sender<P> {
        guard.get_or_insert_with(|| {
            info!(name = %self.name, capacity, "Async channel created");
            broadcast::channel(capacity).0
        })
    }

    pub fn publisher_count(&self) -> usize {
        *self.pubs.borrow()
    }

    pub fn subscriber_count(&self) -> usize {
        self.tx
            .read()
            .unwrap()
            .as_ref()
            .map_or(0, |t| t.receiver_count())
    }

    pub fn add_publisher(&self, capacity: usize) -> Result<usize, Closed> {
        let mut g = self.tx.write().unwrap();
        if self.closed_at.lock().unwrap().is_some() {
            return Err(Closed);
        }
        self.ensure_tx(&mut g, capacity);
        self.pubs.send_modify(|n| *n += 1);
        Ok(*self.pubs.borrow())
    }

    pub fn remove_publisher(&self) -> usize {
        self.pubs.send_modify(|n| *n -= 1);
        *self.pubs.borrow()
    }

    /// Returns a receiver positioned at the current head, plus a publisher-count
    /// watcher if `watch_gone`.
    pub fn add_subscriber(
        &self,
        capacity: usize,
        watch_gone: bool,
    ) -> Result<(broadcast::Receiver<P>, Option<watch::Receiver<usize>>), Closed> {
        let mut g = self.tx.write().unwrap();
        if self.closed_at.lock().unwrap().is_some() {
            return Err(Closed);
        }
        let tx = self.ensure_tx(&mut g, capacity);
        let rx = tx.subscribe();
        info!(name = %self.name, subscriber_count = tx.receiver_count(), "Async subscriber attached");
        Ok((rx, watch_gone.then(|| self.pubs.subscribe())))
    }

    /// Never blocks. Returns the number of subscribers it was queued for.
    /// `len` is for logging.
    pub fn publish(&self, msg: P, len: usize) -> Result<usize, Closed> {
        let g = self.tx.read().unwrap();
        match g.as_ref() {
            None => Err(Closed), // only a closed slot has no sender once a publisher is attached
            Some(tx) => {
                let sent = tx.send(msg).unwrap_or(0); // Err = no receivers
                debug!(name = %self.name, bytes = len, sent, "Async message published");
                Ok(sent)
            }
        }
    }

    /// A subscriber detected lag; log it (the WARN site from the spec).
    pub fn note_lag(&self, lagged_by: u64) {
        warn!(name = %self.name, lagged_by, "Async subscriber lagged");
    }
}

impl<P: Clone + Send + 'static> SlotOps for ASlot<P> {
    fn create(name: &str) -> Self {
        ASlot::make(name)
    }
    fn name(&self) -> &str {
        &self.name
    }
    fn is_closed(&self) -> bool {
        self.closed_at.lock().unwrap().is_some()
    }
    fn is_idle(&self) -> bool {
        !self.is_closed() && self.publisher_count() == 0 && self.subscriber_count() == 0
    }
    fn close(&self) -> bool {
        let mut g = self.tx.write().unwrap();
        let mut at = self.closed_at.lock().unwrap();
        if at.is_some() {
            return false;
        }
        *at = Some(crate::registry::now());
        *g = None; // drops the only sender: receivers drain, then see Closed
        true
    }
    fn closed_for(&self) -> Option<Duration> {
        (*self.closed_at.lock().unwrap())
            .map(|t| crate::registry::now().saturating_duration_since(t))
    }
}

impl<P: Clone + Send + 'static> ASlot<P> {
    pub fn is_closed(&self) -> bool {
        SlotOps::is_closed(self)
    }
}

pub static AREGISTRY: Lazy<Registry<ASlot<Bytes>>> = Lazy::new(Registry::new);
pub static OBJ_AREGISTRY: Lazy<Registry<ASlot<Obj>>> = Lazy::new(Registry::new);
