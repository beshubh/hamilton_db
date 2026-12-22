//! The transaction watermark: the oldest point in time any running
//! transaction can still read.
//!
//! Under MVTO a transaction's commit timestamp is its Tid, so a version
//! written by transaction X has `ts = X`, and only readers with `tid < X` ever
//! look past it into the undo record holding the version X replaced. The
//! watermark is the smallest active Tid, or the Tid the next transaction will
//! get when none is active. No active or future reader is older than it, so
//! every undo record written by a committed transaction below the watermark
//! is dead and can be freed.
//!
//! The watermark owns the Tid counter, and [`Watermark::begin`] holds its
//! shard lock while advancing the counter and registering the Tid as active.
//! If they were separate steps a transaction could hold a Tid that the
//! watermark doesn't count yet, and GC could free records that transaction
//! still needs.
//!
//! The watermark never decreases: every new Tid is larger than all active
//! ones, so beginning a transaction cannot lower the minimum, and ending one
//! only removes a candidate. GC relies on this, since a record judged dead
//! stays dead.
//!
//! Tids start at 1, because 0 is `INVALID_TXN_ID` and every tuple written
//! before transactions existed carries `ts = 0`, which must read as committed
//! before every transaction. They stay below `TXN_UNCOMMITTED_BIT`, because
//! a tuple marks an uncommitted version by storing its writer's Tid with
//! that bit set.
//!
//! A restarted counter must not start below any `ts` on disk: the new
//! transactions would not see the committed versions, and would take the
//! locked ones for their own. The log keeps the next Tid for that
//! (`Log::next_tid`), and [`Watermark::new`] takes it.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering, fence};
use std::time::Instant;

use common::{INVALID_TXN_ID, TXN_UNCOMMITTED_BIT, TxnId};
use parking_lot::{Condvar, Mutex};

const SHARDS: usize = 64;
const WAITER_SHARDS: usize = 64;

#[repr(align(128))]
struct CachePadded<T>(T);

struct ActiveShard {
    len: AtomicUsize,
    tids: Mutex<Vec<TxnId>>,
}

impl ActiveShard {
    fn new() -> Self {
        Self {
            len: AtomicUsize::new(0),
            tids: Mutex::new(Vec::new()),
        }
    }
}

struct WaitState {
    ended: AtomicBool,
    cv: Condvar,
}

impl WaitState {
    fn new() -> Self {
        Self {
            ended: AtomicBool::new(false),
            cv: Condvar::new(),
        }
    }
}

struct WaiterShard {
    count: AtomicUsize,
    map: Mutex<HashMap<TxnId, Arc<WaitState>>>,
}

impl WaiterShard {
    fn new() -> Self {
        Self {
            count: AtomicUsize::new(0),
            map: Mutex::new(HashMap::new()),
        }
    }
}

static NEXT_SHARD: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static SHARD: usize = NEXT_SHARD.fetch_add(1, Ordering::Relaxed) % SHARDS;
}

#[inline]
fn my_shard() -> usize {
    SHARD.with(|&s| s)
}

#[inline]
fn waiter_shard(tid: TxnId) -> usize {
    (tid as usize) % WAITER_SHARDS
}

fn remove_from_shard(shard: &ActiveShard, tid: TxnId) -> bool {
    if shard.len.load(Ordering::Acquire) == 0 {
        return false;
    }
    let mut active = shard.tids.lock();
    if let Some(pos) = active.iter().position(|&t| t == tid) {
        active.swap_remove(pos);
        shard.len.store(active.len(), Ordering::Release);
        true
    } else {
        false
    }
}

struct WaiterGuard<'a>(&'a AtomicUsize);

impl<'a> WaiterGuard<'a> {
    fn new(count: &'a AtomicUsize) -> Self {
        count.fetch_add(1, Ordering::SeqCst);
        Self(count)
    }
}

impl Drop for WaiterGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

/// Allocates Tids and tracks which are active, to give the watermark.
///
/// Lock order: a waiter shard before any active shard; at most one of each is held at a time.
pub struct Watermark {
    next: AtomicU64,
    shards: Box<[CachePadded<ActiveShard>]>,
    waiters: Box<[CachePadded<WaiterShard>]>,
}

impl Watermark {
    /// Creates a watermark that hands out Tids starting from `next`.
    ///
    /// Panics if `next` is `INVALID_TXN_ID` or has the top bit set.
    pub fn new(next: TxnId) -> Self {
        assert!(next != INVALID_TXN_ID, "the first Tid must be at least 1");
        assert!(
            next < TXN_UNCOMMITTED_BIT,
            "the first Tid {next} has the top bit set"
        );
        let shards = std::iter::repeat_with(|| CachePadded(ActiveShard::new()))
            .take(SHARDS)
            .collect();
        let waiters = std::iter::repeat_with(|| CachePadded(WaiterShard::new()))
            .take(WAITER_SHARDS)
            .collect();
        Self {
            next: AtomicU64::new(next),
            shards,
            waiters,
        }
    }

    /// Allocates the next Tid and registers it as active.
    ///
    /// Panics if the counter would reach the top bit.
    pub fn begin(&self) -> TxnId {
        // Holding the shard lock across `fetch_add` ensures any `get` that sees
        // `next > tid` cannot scan this shard before `tid` is pushed.
        let shard = &self.shards[my_shard()].0;
        let mut active = shard.tids.lock();
        let tid = self.next.fetch_add(1, Ordering::AcqRel);
        assert!(
            tid < TXN_UNCOMMITTED_BIT - 1,
            "transaction ids are exhausted"
        );
        active.push(tid);
        shard.len.store(active.len(), Ordering::Release);
        tid
    }

    /// Removes `tid` from the active transactions, when it commits or aborts.
    ///
    /// Panics if `tid` is not active.
    pub fn end(&self, tid: TxnId) {
        let home = my_shard();
        let mut removed = remove_from_shard(&self.shards[home].0, tid);
        if !removed {
            for (i, shard) in self.shards.iter().enumerate() {
                if i != home && remove_from_shard(&shard.0, tid) {
                    removed = true;
                    break;
                }
            }
        }
        assert!(removed, "transaction {tid} is not active");

        // Pairs with the SeqCst fence in `wait_for_end` so a concurrent waiter
        // cannot see `tid` active while we observe `ws.count == 0`.
        fence(Ordering::SeqCst);
        let ws = &self.waiters[waiter_shard(tid)].0;
        if ws.count.load(Ordering::Relaxed) > 0 {
            let state = {
                let mut map = ws.map.lock();
                let state = map.remove(&tid);
                if let Some(ref state) = state {
                    // Store `ended` under `ws.map` so no waiter can miss it before parking.
                    state.ended.store(true, Ordering::Release);
                }
                state
            };
            if let Some(state) = state {
                state.cv.notify_all();
            }
        }
    }

    fn is_active(&self, tid: TxnId) -> bool {
        self.shards.iter().any(|shard| {
            if shard.0.len.load(Ordering::Acquire) == 0 {
                return false;
            }
            shard.0.tids.lock().contains(&tid)
        })
    }

    /// Blocks until `tid` is not active, or until `deadline`. Returns
    /// whether it has ended. A Tid never handed out counts as ended.
    pub fn wait_for_end(&self, tid: TxnId, deadline: Instant) -> bool {
        if tid == INVALID_TXN_ID || tid >= self.next.load(Ordering::Acquire) {
            return true;
        }
        let ws = &self.waiters[waiter_shard(tid)].0;
        let mut map = ws.map.lock();
        let _guard = WaiterGuard::new(&ws.count);
        fence(Ordering::SeqCst);
        if !self.is_active(tid) {
            return true;
        }
        let state = Arc::clone(map.entry(tid).or_insert_with(|| Arc::new(WaitState::new())));
        while !state.ended.load(Ordering::Acquire) {
            if state.cv.wait_until(&mut map, deadline).timed_out() {
                let done = state.ended.load(Ordering::Acquire);
                drop(state);
                if let Entry::Occupied(entry) = map.entry(tid)
                    && Arc::strong_count(entry.get()) == 1
                {
                    entry.remove();
                }
                return done;
            }
        }
        true
    }

    /// The Tid the next transaction will get.
    pub fn next(&self) -> TxnId {
        self.next.load(Ordering::Acquire)
    }

    /// The smallest active Tid, or the next Tid to hand out if none is active.
    pub fn get(&self) -> TxnId {
        let mut min = self.next.load(Ordering::Acquire);
        for shard in &self.shards {
            // Must lock every shard to wait for any `begin` that already advanced `next`.
            let active = shard.0.tids.lock();
            if let Some(&m) = active.iter().min() {
                min = min.min(m);
            }
        }
        min
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::thread;
    use std::time::Duration;

    use super::*;

    fn assert_clean_state(wm: &Watermark) {
        for shard in &wm.waiters {
            assert!(shard.0.map.lock().is_empty());
            assert_eq!(shard.0.count.load(Ordering::Relaxed), 0);
        }
        for shard in &wm.shards {
            let tids = shard.0.tids.lock();
            assert_eq!(shard.0.len.load(Ordering::Relaxed), tids.len());
            assert!(tids.is_empty());
        }
    }

    #[test]
    fn cross_thread_end_removes_active_tid() {
        let wm = Arc::new(Watermark::new(1));
        let t1 = wm.begin();
        let t2 = wm.begin();
        assert_eq!(wm.get(), t1);

        let wm_clone = Arc::clone(&wm);
        thread::spawn(move || wm_clone.end(t1)).join().unwrap();
        assert_eq!(wm.get(), t2);

        let wm_clone = Arc::clone(&wm);
        thread::spawn(move || wm_clone.end(t2)).join().unwrap();
        assert_eq!(wm.get(), 3);
        assert_eq!(wm.next(), 3);
        assert_clean_state(&wm);
    }

    #[test]
    fn wait_for_end_timeout_cleans_up_waiters() {
        let wm = Watermark::new(1);
        let tid = wm.begin();
        assert!(!wm.wait_for_end(tid, Instant::now() + Duration::from_millis(5)));
        let ws = &wm.waiters[waiter_shard(tid)].0;
        assert!(ws.map.lock().is_empty());
        assert_eq!(ws.count.load(Ordering::Relaxed), 0);
        wm.end(tid);
        assert_clean_state(&wm);
    }

    #[test]
    fn timeout_of_one_waiter_preserves_wakeup_for_remaining_waiter() {
        let wm = Arc::new(Watermark::new(1));
        let tid = wm.begin();
        let ws_idx = waiter_shard(tid);

        let wm_clone = Arc::clone(&wm);
        let long_waiter = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(5);
            assert!(
                wm_clone.wait_for_end(tid, deadline),
                "lost wakeup for {tid}"
            );
        });

        while wm.waiters[ws_idx].0.count.load(Ordering::Acquire) == 0 {
            thread::yield_now();
        }
        assert!(!wm.wait_for_end(tid, Instant::now() + Duration::from_millis(10)));
        assert!(wm.waiters[ws_idx].0.map.lock().contains_key(&tid));

        wm.end(tid);
        long_waiter.join().unwrap();
        assert_clean_state(&wm);
    }

    #[test]
    fn concurrent_wait_for_end_has_no_lost_wakeups() {
        const ROUNDS: usize = 500;
        const WAITERS: usize = 4;

        let wm = Arc::new(Watermark::new(1));
        for _ in 0..ROUNDS {
            let tid = wm.begin();
            let barrier = Arc::new(Barrier::new(WAITERS + 1));
            thread::scope(|s| {
                for _ in 0..WAITERS {
                    let wm = Arc::clone(&wm);
                    let barrier = Arc::clone(&barrier);
                    s.spawn(move || {
                        barrier.wait();
                        let deadline = Instant::now() + Duration::from_secs(5);
                        assert!(wm.wait_for_end(tid, deadline), "lost wakeup for {tid}");
                    });
                }
                barrier.wait();
                wm.end(tid);
            });
        }
        assert_clean_state(&wm);
    }

    #[test]
    fn stress_concurrent_wait_for_end_across_shards_with_timeouts_and_completions() {
        const TXNS: usize = 160;
        const WAITERS_PER_GROUP: usize = 6;

        let wm = Arc::new(Watermark::new(1));
        let tids: Vec<TxnId> = (0..TXNS).map(|_| wm.begin()).collect();
        let tids = Arc::new(tids);
        let start = Arc::new(Barrier::new(WAITERS_PER_GROUP * 2 + 2));

        thread::scope(|s| {
            // Waiters with long deadlines must observe every transaction ending.
            for w in 0..WAITERS_PER_GROUP {
                let wm = Arc::clone(&wm);
                let tids = Arc::clone(&tids);
                let start = Arc::clone(&start);
                s.spawn(move || {
                    start.wait();
                    let deadline = Instant::now() + Duration::from_secs(10);
                    for i in 0..TXNS {
                        let tid = tids[(i + w * 13) % TXNS];
                        assert!(wm.wait_for_end(tid, deadline), "lost wakeup for {tid}");
                    }
                });
            }

            // Waiters with short deadlines exercise concurrent timeouts and map cleanup.
            for w in 0..WAITERS_PER_GROUP {
                let wm = Arc::clone(&wm);
                let tids = Arc::clone(&tids);
                let start = Arc::clone(&start);
                s.spawn(move || {
                    start.wait();
                    for i in 0..TXNS {
                        let tid = tids[(i * 7 + w * 5) % TXNS];
                        let _ = wm.wait_for_end(tid, Instant::now() + Duration::from_micros(50));
                    }
                });
            }

            // Two ender threads complete interleaved subsets across shards.
            for parity in 0..2 {
                let wm = Arc::clone(&wm);
                let tids = Arc::clone(&tids);
                let start = Arc::clone(&start);
                s.spawn(move || {
                    start.wait();
                    for &tid in tids.iter().skip(parity).step_by(2) {
                        if tid % 17 == 0 {
                            thread::sleep(Duration::from_micros(200));
                        }
                        wm.end(tid);
                    }
                });
            }
        });

        assert_eq!(wm.get(), wm.next());
        assert_eq!(wm.get(), 1 + TXNS as u64);
        assert_clean_state(&wm);
    }
}
