//! Process-global registry for the sync side. Pure Rust, no PyO3.
//!
//! Hot-path cost of the close feature: handles hold an `Arc<Slot>`, so
//! `publish` never touches the registry map; it takes the slot's read lock
//! (needed for fan-out anyway) and does one atomic load of `closed`.
//! Receivers pay nothing: closing drops the fan-out senders, so crossbeam
//! reports "disconnected" once the queued messages are drained.
//!
//! Lock order is always registry map → slot.subs.

use crossbeam_channel::{Receiver, Sender, TrySendError, bounded};
use once_cell::sync::Lazy;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::*};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tracing::{debug, info, warn};

pub enum Item {
    Data(Arc<[u8]>),
    /// Wake-up: publishers went from >0 to 0. Receivers re-check the count.
    Gone,
}

pub struct Closed;

struct SubEntry {
    id: u64,
    tx: Sender<Item>,
    dropped: Arc<AtomicU64>,
    /// Some(flag) only for subscribers created with raise_on_publishers_gone.
    gone: Option<Arc<AtomicBool>>,
}

pub struct SubParts {
    pub id: u64,
    pub rx: Receiver<Item>,
    pub dropped: Arc<AtomicU64>,
    pub gone: Option<Arc<AtomicBool>>,
}

pub struct Slot {
    pub name: String,
    closed: AtomicBool,
    closed_at: Mutex<Option<Instant>>,
    publishers: AtomicUsize,
    subs: RwLock<Vec<SubEntry>>,
    next_id: AtomicU64,
}

impl Slot {
    fn new(name: &str) -> Slot {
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
                    g.store(true, Release); // flag first: see Subscriber::check_gone
                    // Only an idle (empty-queue) subscriber can be blocked and need
                    // waking; a busy one hits the flag on its next pull. This also
                    // stops publisher churn from filling buffers with sentinels.
                    // shortcut: one unconsumed sentinel can still hold 1 buffer slot of
                    // an idle gone-watching subscriber; upgrade to a separate wake channel if that matters.
                    if e.tx.is_empty() {
                        let _ = e.tx.try_send(Item::Gone);
                    }
                }
            }
        }
        prev - 1
    }

    pub fn add_subscriber(&self, capacity: usize, watch_gone: bool) -> Result<SubParts, Closed> {
        let mut subs = self.subs.write().unwrap();
        if self.is_closed() {
            return Err(Closed);
        }
        let (tx, rx) = bounded(capacity);
        let id = self.next_id.fetch_add(1, Relaxed);
        let dropped = Arc::new(AtomicU64::new(0));
        let gone = watch_gone.then(|| Arc::new(AtomicBool::new(false)));
        subs.push(SubEntry { id, tx, dropped: dropped.clone(), gone: gone.clone() });
        info!(name = %self.name, subscriber_count = subs.len(), capacity, "Subscriber attached");
        Ok(SubParts { id, rx, dropped, gone })
    }

    pub fn remove_subscriber(&self, id: u64) {
        let mut subs = self.subs.write().unwrap();
        subs.retain(|e| e.id != id);
        debug!(name = %self.name, remaining_subscribers = subs.len(), "Subscriber dropped");
    }

    /// Non-blocking fan-out. Returns (sent, skipped).
    pub fn publish(&self, data: &[u8]) -> Result<(usize, usize), Closed> {
        let subs = self.subs.read().unwrap();
        if self.is_closed() {
            return Err(Closed);
        }
        if subs.is_empty() {
            return Ok((0, 0));
        }
        let msg: Arc<[u8]> = Arc::from(data);
        let (mut sent, mut skipped) = (0, 0);
        for e in subs.iter() {
            match e.tx.try_send(Item::Data(msg.clone())) {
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
        debug!(name = %self.name, bytes = data.len(), sent, skipped, "Message published");
        Ok((sent, skipped))
    }

    /// Cloned senders, for blocking fan-out outside any lock.
    pub fn snapshot_senders(&self) -> Result<Vec<Sender<Item>>, Closed> {
        let subs = self.subs.read().unwrap();
        if self.is_closed() {
            return Err(Closed);
        }
        Ok(subs.iter().map(|e| e.tx.clone()).collect())
    }

    /// False if already closed.
    fn close(&self) -> bool {
        let mut subs = self.subs.write().unwrap();
        if self.closed.swap(true, AcqRel) {
            return false;
        }
        *self.closed_at.lock().unwrap() = Some(Instant::now());
        subs.clear(); // drops senders: receivers drain, then see Disconnected
        true
    }

    fn closed_for(&self) -> Option<Duration> {
        (*self.closed_at.lock().unwrap()).map(|t| t.elapsed())
    }
}

pub struct Registry {
    map: RwLock<HashMap<String, Arc<Slot>>>,
}

impl Registry {
    /// Run `f` (which should attach a handle) with the slot, creating it if
    /// needed. Runs under the map lock so `gc` cannot remove the slot between
    /// lookup and attach.
    pub fn with_slot<R>(&self, name: &str, f: impl FnOnce(&Arc<Slot>) -> R) -> R {
        if let Some(s) = self.map.read().unwrap().get(name) {
            return f(s);
        }
        let mut map = self.map.write().unwrap();
        let s = map.entry(name.to_string()).or_insert_with(|| {
            info!(name, "Channel slot created");
            Arc::new(Slot::new(name))
        });
        f(s)
    }

    /// Remove `slot` if it is open and has no handles left.
    pub fn gc(&self, slot: &Arc<Slot>) {
        let mut map = self.map.write().unwrap();
        let dead = !slot.is_closed() && slot.publisher_count() == 0 && slot.subscriber_count() == 0;
        if dead && map.get(&slot.name).is_some_and(|s| Arc::ptr_eq(s, slot)) {
            map.remove(&slot.name);
            info!(name = %slot.name, "Channel slot GC'd");
        }
    }

    /// Close `name` (creating a tombstone if it never existed).
    pub fn close(&self, name: &str) {
        let closed = self.with_slot(name, |s| s.close());
        if closed {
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
        map.iter().filter(|(_, s)| s.is_closed() == closed).map(|(k, _)| k.clone()).collect()
    }
}

pub static REGISTRY: Lazy<Registry> = Lazy::new(|| Registry { map: RwLock::new(HashMap::new()) });
