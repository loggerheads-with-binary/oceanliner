//! Process-global registries for the sync side (bytes and object payloads).
//! `Slot<P>` is generic over the payload and knows nothing about Python.
//!
//! Hot-path cost of the close feature: handles hold an `Arc<Slot>`, so
//! `publish` never touches the registry map; it takes the slot's read lock
//! (needed for fan-out anyway) and does one atomic load of `closed`.
//! Receivers pay nothing: closing drops the fan-out senders, so crossbeam
//! reports "disconnected" once the queued messages are drained.
//!
//! Lock order is always registry map → slot.subs.

use crate::registry::{Bytes, Obj, Registry, SlotOps};
use crossbeam_channel::{bounded, Receiver, Sender, TrySendError};
use once_cell::sync::Lazy;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::*};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tracing::{debug, info, warn};

pub struct Closed;

/// Cloned fan-out senders with their `attached` flags.
pub type SenderSnapshot<P> = Vec<(Sender<P>, Arc<AtomicBool>)>;

struct SubEntry<P> {
    id: u64,
    tx: Sender<P>,
    /// Cleared on detach/close so a blocked `publish_wait` stops waiting for it.
    attached: Arc<AtomicBool>,
    dropped: Arc<AtomicU64>,
    /// Some only for subscribers created with raise_on_publishers_gone.
    gone: Option<Gone>,
}

/// "All publishers left" signal. Kept out of the data queue so it can never
/// take a buffer slot or show up in queue_depth.
#[derive(Clone)]
pub struct Gone {
    pub flag: Arc<AtomicBool>,
    pub wake: Sender<()>,
}

pub struct SubParts<P> {
    pub id: u64,
    pub rx: Receiver<P>,
    pub dropped: Arc<AtomicU64>,
    pub gone: Option<Gone>,
    /// Receiving end of `Gone::wake`, for blocking waits.
    pub wake_rx: Option<Receiver<()>>,
}

pub struct Slot<P> {
    pub name: String,
    closed: AtomicBool,
    closed_at: Mutex<Option<Instant>>,
    publishers: AtomicUsize,
    subs: RwLock<Vec<SubEntry<P>>>,
    next_id: AtomicU64,
}

impl<P> Slot<P> {
    fn new(name: &str) -> Slot<P> {
        Slot {
            name: name.to_string(),
            closed: AtomicBool::new(false),
            closed_at: Mutex::new(None),
            publishers: AtomicUsize::new(0),
            subs: RwLock::new(Vec::new()),
            next_id: AtomicU64::new(0),
        }
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Acquire)
    }
    pub fn publisher_count(&self) -> usize {
        self.publishers.load(Acquire)
    }
    pub fn subscriber_count(&self) -> usize {
        self.subs.read().unwrap().len()
    }

    // Attach/close are serialised through the subs lock, so a handle can never
    // attach to a slot that is concurrently being closed.
    pub fn add_publisher(&self) -> Result<usize, Closed> {
        let _g = self.subs.read().unwrap();
        if self.is_closed() {
            return Err(Closed);
        }
        Ok(self.publishers.fetch_add(1, AcqRel) + 1)
    }

    /// Returns remaining publishers. Wakes gone-watching subscribers on 1 -> 0.
    pub fn remove_publisher(&self) -> usize {
        let prev = self.publishers.fetch_sub(1, AcqRel);
        if prev == 1 && !self.is_closed() {
            for e in self.subs.read().unwrap().iter() {
                if let Some(g) = &e.gone {
                    g.flag.store(true, Release); // flag first: see Subscriber::check_gone
                    let _ = g.wake.try_send(()); // full = a wake-up is already pending
                }
            }
        }
        prev - 1
    }

    pub fn add_subscriber(&self, capacity: usize, watch_gone: bool) -> Result<SubParts<P>, Closed> {
        let mut subs = self.subs.write().unwrap();
        if self.is_closed() {
            return Err(Closed);
        }
        let (tx, rx) = bounded(capacity);
        let id = self.next_id.fetch_add(1, Relaxed);
        let dropped = Arc::new(AtomicU64::new(0));
        let (gone, wake_rx) = if watch_gone {
            let (wake, wake_rx) = bounded(1);
            (
                Some(Gone {
                    flag: Arc::new(AtomicBool::new(false)),
                    wake,
                }),
                Some(wake_rx),
            )
        } else {
            (None, None)
        };
        subs.push(SubEntry {
            id,
            tx,
            attached: Arc::new(AtomicBool::new(true)),
            dropped: dropped.clone(),
            gone: gone.clone(),
        });
        info!(name = %self.name, subscriber_count = subs.len(), capacity, "Subscriber attached");
        Ok(SubParts {
            id,
            rx,
            dropped,
            gone,
            wake_rx,
        })
    }

    pub fn remove_subscriber(&self, id: u64) {
        let mut subs = self.subs.write().unwrap();
        subs.iter()
            .filter(|e| e.id == id)
            .for_each(|e| e.attached.store(false, Release));
        subs.retain(|e| e.id != id);
        debug!(name = %self.name, remaining_subscribers = subs.len(), "Subscriber dropped");
    }

    /// Non-blocking fan-out. Returns (sent, skipped). `make` builds the shared
    /// payload and only runs if someone is subscribed; `len` is for logging.
    pub fn publish(&self, make: impl FnOnce() -> P, len: usize) -> Result<(usize, usize), Closed>
    where
        P: Clone,
    {
        let subs = self.subs.read().unwrap();
        if self.is_closed() {
            return Err(Closed);
        }
        if subs.is_empty() {
            return Ok((0, 0));
        }
        let msg = make();
        let (mut sent, mut skipped) = (0, 0);
        for e in subs.iter() {
            match e.tx.try_send(msg.clone()) {
                Ok(()) => sent += 1,
                Err(TrySendError::Full(_)) => {
                    skipped += 1;
                    let n = e.dropped.fetch_add(1, Relaxed) + 1;
                    // Log on 1st, 2nd, 4th, 8th... drop: a stuck subscriber must not flood logs.
                    if n.is_power_of_two() {
                        warn!(name = %self.name, queue_depth = e.tx.len(), capacity = ?e.tx.capacity(), dropped = n, "Subscriber buffer full — message skipped");
                    }
                }
                Err(TrySendError::Disconnected(_)) => {} // detaching; entry removed shortly
            }
        }
        debug!(name = %self.name, bytes = len, sent, skipped, "Message published");
        Ok((sent, skipped))
    }

    /// Cloned senders, for blocking fan-out outside any lock.
    pub fn snapshot_senders(&self) -> Result<SenderSnapshot<P>, Closed> {
        let subs = self.subs.read().unwrap();
        if self.is_closed() {
            return Err(Closed);
        }
        Ok(subs
            .iter()
            .map(|e| (e.tx.clone(), e.attached.clone()))
            .collect())
    }
}

impl<P: Send + Sync + 'static> SlotOps for Slot<P> {
    fn create(name: &str) -> Self {
        Slot::new(name)
    }
    fn name(&self) -> &str {
        &self.name
    }
    fn is_closed(&self) -> bool {
        self.closed.load(Acquire)
    }
    fn is_idle(&self) -> bool {
        !self.is_closed() && self.publisher_count() == 0 && self.subscriber_count() == 0
    }
    fn close(&self) -> bool {
        let mut subs = self.subs.write().unwrap();
        if self.closed.swap(true, AcqRel) {
            return false;
        }
        *self.closed_at.lock().unwrap() = Some(crate::registry::now());
        subs.iter().for_each(|e| e.attached.store(false, Release));
        subs.clear(); // drops senders: receivers drain, then see Disconnected
        true
    }
    fn closed_for(&self) -> Option<Duration> {
        (*self.closed_at.lock().unwrap())
            .map(|t| crate::registry::now().saturating_duration_since(t))
    }
}

pub static REGISTRY: Lazy<Registry<Slot<Bytes>>> = Lazy::new(Registry::new);
pub static OBJ_REGISTRY: Lazy<Registry<Slot<Obj>>> = Lazy::new(Registry::new);
