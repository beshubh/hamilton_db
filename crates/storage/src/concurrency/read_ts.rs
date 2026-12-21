//! Read timestamps: the last MVTO rule. A write by T fails with `Conflict`
//! if a transaction newer than T already read the tuple, since in Tid order
//! that reader should have seen T's write.
//!
//! Each tuple's read-ts is the largest Tid that read it, kept in memory by
//! `Rid` rather than in the tuple header, so reads never dirty pages. Only a
//! tuple's head can be written, so one entry per tuple is enough.
//!
//! **Record every read**, whichever version the reader R sees, or none:
//! - R saw a version older than the head, committed after R: any writer is
//!   newer than the head, so newer than R, and never blocked.
//! - R read past a newer writer W's locked head: if W aborts, an older
//!   writer must not replace the version R read. If W commits, later
//!   writers are newer than W, so newer than R.
//! - R read its own locked write: after R ends, writers are newer than R.
//!
//! A read is recorded while the reader still holds the page latch it copied
//! the head under; a writer checks under the page's write latch. Otherwise a
//! writer could slip in between the copy and the record. Lock order: page
//! latch, then this map's mutex. A read that fails with `Conflict` is not
//! recorded: it aborts, and its entry would block the lock holder's own
//! later writes.
//!
//! A writer at T passes when `read_ts <= T`, so a transaction can read a
//! tuple and then write it. Entries below the watermark can never fail a
//! check, since no running or future writer is older; `collect` frees them.
//! For the same reason the oldest running transaction records nothing.
//!
//! **Known gap: phantoms.** A read-ts guards tuples that exist. A row
//! inserted by an older transaction after a newer one scanned the table is
//! not caught.

use std::collections::{BTreeMap, HashMap};

use common::hash::IntKeys;
use common::{Rid, TxnId};
use parking_lot::Mutex;

use crate::error::{Result, StorageError};

const SHARDS: usize = 128;

#[repr(align(128))]
struct CachePadded<T>(T);

/// The read-ts of every tuple read since the watermark.
pub struct ReadTimestamps {
    shards: Box<[CachePadded<Mutex<Inner>>]>,
}

impl Default for ReadTimestamps {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Default)]
struct Inner {
    read_ts: HashMap<Rid, TxnId, IntKeys>,
    /// The tuples whose read-ts each reader raised, so that `collect` visits
    /// only the entries it frees. A `Rid` stays under an older reader after a
    /// newer one raises it again, or after `remove`; `collect` skips those.
    by_reader: BTreeMap<TxnId, Vec<Rid>>,
}

impl Inner {
    fn record(&mut self, rid: Rid, reader: TxnId) {
        let read_ts = self.read_ts.entry(rid).or_default();
        if *read_ts < reader {
            *read_ts = reader;
            self.by_reader.entry(reader).or_default().push(rid);
        }
    }
}

impl ReadTimestamps {
    pub fn new() -> Self {
        const { assert!(SHARDS.is_power_of_two()) };
        let shards = std::iter::repeat_with(|| CachePadded(Mutex::new(Inner::default())))
            .take(SHARDS)
            .collect();
        Self { shards }
    }

    #[inline]
    fn shard(&self, rid: Rid) -> &Mutex<Inner> {
        let key = ((rid.page_id as u32 as u64) << 16) | u64::from(rid.slot);
        let h = (key ^ (key >> 16)).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let idx = ((h >> (u64::BITS - SHARDS.trailing_zeros())) as usize) & (SHARDS - 1);
        &self.shards[idx].0
    }

    /// Records that `reader` read the tuple at `rid`.
    pub fn record(&self, rid: Rid, reader: TxnId) {
        self.shard(rid).lock().record(rid, reader);
    }

    /// Records that `reader` read every tuple in `rids`.
    pub fn record_page(&self, rids: impl IntoIterator<Item = Rid>, reader: TxnId) {
        for rid in rids {
            self.shard(rid).lock().record(rid, reader);
        }
    }

    /// Fails with `Conflict` if a transaction newer than `writer` read the
    /// tuple at `rid`.
    pub fn check(&self, rid: Rid, writer: TxnId) -> Result<()> {
        match self.shard(rid).lock().read_ts.get(&rid) {
            Some(&other) if other > writer => Err(StorageError::Conflict { rid, other }),
            _ => Ok(()),
        }
    }

    /// Drops the read-ts of the tuple at `rid`, once garbage collection has
    /// reclaimed it.
    pub fn remove(&self, rid: Rid) {
        self.shard(rid).lock().read_ts.remove(&rid);
    }

    /// The read-ts of the tuple at `rid`, if it has one.
    pub fn get(&self, rid: Rid) -> Option<TxnId> {
        self.shard(rid).lock().read_ts.get(&rid).copied()
    }

    /// Frees every entry below `watermark`, and returns how many it freed.
    pub fn collect(&self, watermark: TxnId) -> usize {
        let mut freed = 0;
        for shard in &self.shards {
            let mut inner = shard.0.lock();
            if !inner
                .by_reader
                .first_key_value()
                .is_some_and(|(&ts, _)| ts < watermark)
            {
                continue;
            }
            let kept = inner.by_reader.split_off(&watermark);
            let dead = std::mem::replace(&mut inner.by_reader, kept);
            for rid in dead.into_values().flatten() {
                if inner.read_ts.get(&rid).is_some_and(|&ts| ts < watermark) {
                    inner.read_ts.remove(&rid);
                    freed += 1;
                }
            }
        }
        freed
    }

    /// Number of tuples with a read-ts.
    pub fn len(&self) -> usize {
        self.shards.iter().map(|s| s.0.lock().read_ts.len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.shards.iter().all(|s| s.0.lock().read_ts.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::thread;

    use super::*;
    use crate::concurrency::watermark::Watermark;

    #[test]
    fn basic_operations_across_shards() {
        let rts = ReadTimestamps::new();
        assert!(rts.is_empty());

        let rids: Vec<Rid> = (0..16)
            .flat_map(|page| (0..16).map(move |slot| Rid::new(page, slot)))
            .collect();

        rts.record_page(rids[..128].iter().copied(), 10);
        for &rid in &rids[128..] {
            rts.record(rid, 20);
        }
        // Recording an older reader does not lower an existing read-ts.
        rts.record(rids[200], 5);
        assert_eq!(rts.get(rids[200]), Some(20));
        assert_eq!(rts.len(), 256);
        assert!(!rts.is_empty());

        assert!(matches!(
            rts.check(rids[0], 9),
            Err(StorageError::Conflict { rid, other: 10 }) if rid == rids[0]
        ));
        assert!(rts.check(rids[0], 10).is_ok());

        rts.remove(rids[0]);
        assert_eq!(rts.get(rids[0]), None);
        assert_eq!(rts.len(), 255);

        // Collecting below 15 frees the remaining 127 entries from reader 10.
        assert_eq!(rts.collect(15), 127);
        assert_eq!(rts.len(), 128);
        assert_eq!(rts.collect(21), 128);
        assert!(rts.is_empty());
    }

    #[test]
    fn concurrent_record_check_collect() {
        const THREADS: usize = 8;
        const ITERS: usize = 2_000;

        let rts = Arc::new(ReadTimestamps::new());
        let wm = Arc::new(Watermark::new(1));
        let done = Arc::new(AtomicBool::new(false));
        let freed = Arc::new(AtomicUsize::new(0));

        let rids: Arc<[Rid]> = (0..16)
            .flat_map(|page| (0..16).map(move |slot| Rid::new(page, slot)))
            .collect();

        let gc = {
            let rts = Arc::clone(&rts);
            let wm = Arc::clone(&wm);
            let done = Arc::clone(&done);
            let freed = Arc::clone(&freed);
            thread::spawn(move || {
                while !done.load(Ordering::Relaxed) {
                    freed.fetch_add(rts.collect(wm.get()), Ordering::Relaxed);
                    thread::yield_now();
                }
            })
        };

        thread::scope(|s| {
            for t in 0..THREADS {
                let rts = Arc::clone(&rts);
                let wm = Arc::clone(&wm);
                let rids = Arc::clone(&rids);
                s.spawn(move || {
                    let mut state = (t as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
                    for i in 0..ITERS {
                        let tid = wm.begin();
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;
                        let idx = (state as usize) % rids.len();
                        let rid = rids[idx];

                        if i % 16 == 0 {
                            let end = (idx + 4).min(rids.len());
                            rts.record_page(rids[idx..end].iter().copied(), tid);
                        } else {
                            rts.record(rid, tid);
                        }

                        // `tid` is still active so `watermark <= tid`; GC must not free `rid`.
                        let seen = rts.get(rid).expect("active reader's entry was collected");
                        assert!(seen >= tid, "read_ts {seen} < active reader {tid}");

                        if tid > 1 {
                            match rts.check(rid, tid - 1) {
                                Err(StorageError::Conflict { rid: r, other }) => {
                                    assert_eq!(r, rid);
                                    assert!(other >= tid);
                                }
                                Ok(()) => panic!("missed conflict for {rid} at writer {}", tid - 1),
                                Err(e) => panic!("unexpected error: {e}"),
                            }
                        }
                        assert!(rts.check(rid, u64::MAX).is_ok());

                        wm.end(tid);
                    }
                });
            }
        });

        done.store(true, Ordering::Relaxed);
        gc.join().unwrap();

        let remaining = rts.collect(wm.get());
        assert!(freed.load(Ordering::Relaxed) + remaining > 0);
        assert!(rts.is_empty());
        assert_eq!(rts.len(), 0);
        for &rid in rids.iter() {
            assert_eq!(rts.get(rid), None);
        }
    }
}
