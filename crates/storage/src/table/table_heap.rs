use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use common::{
    INVALID_PAGE_ID, PageId, Rid, Schema, SlotId, TXN_UNCOMMITTED_BIT, Tuple, TxnId, Value,
};
use parking_lot::{Mutex, MutexGuard};
use smallvec::SmallVec;

use crate::buffer::arc_replacer::AccessType;
use crate::buffer::buffer_pool_manager::BufferPoolManager;
use crate::concurrency::read_ts::ReadTimestamps;
use crate::error::{Result, StorageError};
use crate::page::PAGE_SIZE;
use crate::table::table_iterator::{TableIterator, TableRow};
use crate::table::table_page::{TablePage, TupleMeta};
use crate::table::undo_log::{self, UndoLog, UndoRecord};
use crate::wal::mtr::{Logged, Mtr};
use crate::wal::op::PageOp;

/// A table stored as a linked list of table pages, reached through the
/// buffer pool.
///
/// The heap holds the newest version of each tuple. The `_versioned` writes
/// and `get_at` keep older versions in an `UndoLog`, as `undo_log`
/// describes; the other methods read and write the newest version alone.
///
/// A versioned write whose `ts` has `TXN_UNCOMMITTED_BIT` set write-locks
/// the tuple for its transaction until the transaction commits or aborts.
/// A shrinking locked update keeps the tuple's old length, padding the new
/// payload with zeros, so that undoing it always fits back in place; the
/// commit's stamp releases the padding. Reads at a timestamp cut it off;
/// `get` and `iter` return it. Writes logged as a transaction's (see
/// `Logged`) are undone from the log if it aborts.
///
/// Once no reader can see a deleted tuple, `reclaim` frees its bytes and
/// leaves its slot dead (see `table_page`). Transactional reads see a dead
/// slot as no tuple and writes as a deleted one; `get` fails on it with
/// `InvalidSlot`.
///
/// Each operation latches only the pages it touches, and changes them
/// through one mini-transaction. Inserts fill up to `INSERT_SLOTS` pages at
/// once, so concurrent inserts don't queue on one page: each takes an insert
/// slot's mutex and writes into that slot's page. A slot whose page is full
/// appends a new page under `last_page_id`'s mutex. That mutex is never
/// waited for while holding a page latch, since its holder latches the last
/// page, which may be another slot's.
pub struct TableHeap {
    bpm: Arc<BufferPoolManager>,
    first_page_id: PageId,
    last_page_id: Mutex<PageId>,
    /// The page each insert slot fills. A slot only moves on to a page it
    /// appends.
    insert_pages: [Mutex<PageId>; INSERT_SLOTS],
}

const INSERT_SLOTS: usize = 16;

static NEXT_HOME_SLOT: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    /// The insert slot this thread tries first, so threads spread over the
    /// slots and a lone thread fills one page at a time.
    static HOME_SLOT: usize = NEXT_HOME_SLOT.fetch_add(1, Ordering::Relaxed) % INSERT_SLOTS;
}

/// Where a scan of a heap stops: after `last_page_id`, and on each page an
/// insert slot was filling, before the slots filled after the scan started.
pub(crate) struct ScanEnd {
    last_page_id: PageId,
    filling: SmallVec<[(PageId, SlotId); INSERT_SLOTS]>,
}

impl ScanEnd {
    pub(crate) fn is_last(&self, page_id: PageId) -> bool {
        page_id == self.last_page_id
    }

    /// The first slot of `page_id` the scan must not read.
    pub(crate) fn end_slot(&self, page_id: PageId) -> SlotId {
        (self.filling.iter())
            .find(|&&(filling, _)| filling == page_id)
            .map_or(SlotId::MAX, |&(_, slot_count)| slot_count)
    }
}

impl TableHeap {
    /// Creates an empty table with one empty page.
    pub fn create(bpm: Arc<BufferPoolManager>) -> Result<Self> {
        let page_id = {
            let mtr = bpm.mtr(Logged::System);
            let mut page = mtr.new_page()?;
            page.apply(PageOp::HeapInit)?;
            page.page_id()
        };
        Ok(Self::with_last_page(bpm, page_id, page_id))
    }

    /// Opens an existing table, walking its page list to find the last page.
    pub fn open(bpm: Arc<BufferPoolManager>, first_page_id: PageId) -> Result<Self> {
        let mut last = first_page_id;
        loop {
            let guard = bpm.checked_read_page(last, AccessType::Scan)?;
            let next = TablePage::new(guard.get_data())?.next_page_id();
            if next == INVALID_PAGE_ID {
                break;
            }
            last = next;
        }
        Ok(Self::with_last_page(bpm, first_page_id, last))
    }

    fn with_last_page(bpm: Arc<BufferPoolManager>, first_page_id: PageId, last: PageId) -> Self {
        Self {
            bpm,
            first_page_id,
            last_page_id: Mutex::new(last),
            insert_pages: std::array::from_fn(|_| Mutex::new(last)),
        }
    }

    pub fn first_page_id(&self) -> PageId {
        self.first_page_id
    }

    /// Every page of the heap, in list order.
    pub fn page_ids(&self) -> Result<Vec<PageId>> {
        page_ids(&self.bpm, self.first_page_id)
    }

    /// Adds a tuple to an insert slot's page, appending a new page for the
    /// slot when that one is full, and returns where it went. The insert is
    /// logged as `by`'s.
    pub fn insert(&self, by: Logged<'_>, meta: &TupleMeta, tuple: &Tuple) -> Result<Rid> {
        let mut page_id = self.insert_slot();
        let mtr = self.bpm.mtr(by);
        let insert = |slot| PageOp::HeapInsert {
            slot,
            meta: *meta,
            payload: tuple.data(),
        };
        {
            let mut guard = mtr.write_page(*page_id)?;
            let slot = TablePage::new(guard.data())?.insert_slot();
            match guard.apply(insert(slot)) {
                Ok(()) => return Ok(Rid::new(*page_id, slot)),
                Err(StorageError::PageFull) => {}
                Err(e) => return Err(e),
            }
        }

        let mut last_page_id = self.last_page_id.lock();
        let mut last = mtr.write_page(*last_page_id)?;
        // The new page is unreachable until it is linked in, so latching it
        // while holding the last page cannot deadlock.
        let mut new_guard = mtr.new_page()?;
        let new_page_id = new_guard.page_id();
        new_guard.apply(PageOp::HeapInit)?;
        new_guard.apply(insert(0))?;
        last.apply(PageOp::HeapSetNext { next: new_page_id })?;
        *last_page_id = new_page_id;
        *page_id = new_page_id;
        Ok(Rid::new(new_page_id, 0))
    }

    /// Locks this thread's home insert slot, or the first free one after it,
    /// waiting for the home slot only if all are taken.
    fn insert_slot(&self) -> MutexGuard<'_, PageId> {
        let home = HOME_SLOT.with(|&home| home);
        (0..INSERT_SLOTS)
            .find_map(|i| self.insert_pages[(home + i) % INSERT_SLOTS].try_lock())
            .unwrap_or_else(|| self.insert_pages[home].lock())
    }

    /// The tuple at `rid`, copied out of the page and carrying `rid`. Deleted
    /// tuples are still returned; their meta says so.
    pub fn get(&self, rid: Rid) -> Result<(TupleMeta, Tuple)> {
        let guard = self
            .bpm
            .checked_read_page(rid.page_id, AccessType::Lookup)?;
        let page = TablePage::new(guard.get_data())?;
        let (meta, payload) = page.get(rid.slot)?;
        Ok((meta, Tuple::from_bytes(payload.to_vec()).with_rid(rid)))
    }

    /// Replaces the meta of the tuple at `rid`, such as stamping the commit
    /// timestamp once its transaction commits.
    pub fn update_meta(&self, rid: Rid, meta: &TupleMeta) -> Result<()> {
        let mtr = self.mtr();
        let mut guard = mtr.write_page(rid.page_id)?;
        guard.apply(PageOp::HeapSetMeta {
            slot: rid.slot,
            meta: *meta,
        })
    }

    /// Marks the tuple at `rid` deleted as of `ts`, with `undo_ptr` pointing
    /// at the undo entry that restores it. The tuple stays on the page:
    /// garbage collection reclaims only tuples that transactions deleted.
    pub fn mark_delete(&self, rid: Rid, ts: u64, undo_ptr: u64) -> Result<()> {
        let mtr = self.mtr();
        let mut guard = mtr.write_page(rid.page_id)?;
        let (old, _) = TablePage::new(guard.data())?.get(rid.slot)?;
        let meta = TupleMeta {
            ts,
            undo_ptr,
            is_deleted: true,
            ..old
        };
        guard.apply(PageOp::HeapSetMeta {
            slot: rid.slot,
            meta,
        })
    }

    /// Replaces the tuple at `rid`, keeping its `Rid`, logged as `by`'s
    /// change. Fails with `PageFull` if the new version does not fit on the
    /// tuple's page; the caller then deletes it and inserts the new version
    /// elsewhere.
    pub fn update_in_place(
        &self,
        by: Logged<'_>,
        rid: Rid,
        meta: &TupleMeta,
        tuple: &Tuple,
    ) -> Result<()> {
        let mtr = self.bpm.mtr(by);
        let mut guard = mtr.write_page(rid.page_id)?;
        guard.apply(PageOp::HeapSetTuple {
            slot: rid.slot,
            meta: *meta,
            payload: tuple.data(),
            padded_to: tuple.len(),
        })
    }

    /// Replaces the tuple at `rid` with `new`, written at `ts`, keeping its
    /// `Rid`, logged as `by`'s write. The version it replaces stays readable
    /// through a record pushed to `undo`, which holds the old values of the
    /// columns that changed.
    ///
    /// Fails with `PageFull` if `new` does not fit on the tuple's page,
    /// leaving the heap and `undo` unchanged. The caller then deletes the
    /// tuple with `delete_versioned` and inserts `new` at a new `Rid`:
    /// version chains never cross `Rid`s. Fails with `Conflict` if the tuple
    /// is locked by another transaction, was committed after `ts`, or was
    /// read by a transaction newer than `ts` (see `check_write`), and with
    /// `TupleDeleted` if it is deleted or reclaimed.
    #[allow(clippy::too_many_arguments)]
    pub fn update_versioned(
        &self,
        by: Logged<'_>,
        rid: Rid,
        new: &Tuple,
        ts: u64,
        schema: &Schema,
        undo: &UndoLog,
        read_ts: &ReadTimestamps,
    ) -> Result<()> {
        let mtr = self.bpm.mtr(by);
        let mut guard = mtr.write_page(rid.page_id)?;
        let page = TablePage::new(guard.data())?;
        let (head, payload) = head_to_write(&page, rid)?;
        check_write(rid, &head, ts, read_ts)?;
        if head.is_deleted {
            return Err(StorageError::TupleDeleted(rid));
        }
        let old = Tuple::from_bytes(payload.to_vec());
        let padded_to = if ts & TXN_UNCOMMITTED_BIT != 0 {
            new.len().max(old.len())
        } else {
            new.len()
        };
        page.check_update(rid.slot, padded_to)?;

        let old_values = old.decode(schema)?;
        let new_values = new.decode(schema)?;
        let record = UndoRecord {
            rid,
            writer_ts: ts & !TXN_UNCOMMITTED_BIT,
            meta: head,
            delta: undo_log::diff(old_values, &new_values),
        };
        // The record is in the log before the heap points at it. `update`
        // cannot fail after `check_update`; if it did, the record would be
        // orphaned until garbage collection passes `ts`.
        let undo_ptr = undo.push(record);
        let meta = TupleMeta {
            ts,
            undo_ptr,
            is_deleted: false,
            has_nulls: new_values.iter().any(|value| matches!(value, Value::Null)),
        };
        // A same-length version logs, and keeps for undo, only the bytes
        // that changed, not two whole tuples.
        let changed = (old.data().iter().zip(new.data()))
            .position(|(a, b)| a != b)
            .map(|first| {
                let last = (old.data().iter().zip(new.data()))
                    .rposition(|(a, b)| a != b)
                    .expect("a first difference has a last");
                first..last + 1
            })
            .unwrap_or(0..0);
        let op = if old.len() == new.len() && padded_to == new.len() {
            PageOp::HeapPatch {
                slot: rid.slot,
                meta,
                at: changed.start,
                bytes: &new.data()[changed],
            }
        } else {
            PageOp::HeapSetTuple {
                slot: rid.slot,
                meta,
                payload: new.data(),
                padded_to,
            }
        };
        guard.apply(op)
    }

    /// Marks the tuple at `rid` deleted as of `ts`, logged as `by`'s write.
    /// The version before the delete stays readable through a record pushed
    /// to `undo`, with no changed columns: the tuple's bytes stay on the
    /// page. Fails with `Conflict` as `update_versioned` does, and with
    /// `TupleDeleted` if the tuple is already deleted or reclaimed.
    pub fn delete_versioned(
        &self,
        by: Logged<'_>,
        rid: Rid,
        ts: u64,
        undo: &UndoLog,
        read_ts: &ReadTimestamps,
    ) -> Result<()> {
        let mtr = self.bpm.mtr(by);
        let mut guard = mtr.write_page(rid.page_id)?;
        let (head, _) = head_to_write(&TablePage::new(guard.data())?, rid)?;
        check_write(rid, &head, ts, read_ts)?;
        if head.is_deleted {
            return Err(StorageError::TupleDeleted(rid));
        }
        let undo_ptr = undo.push(UndoRecord {
            rid,
            writer_ts: ts & !TXN_UNCOMMITTED_BIT,
            meta: head,
            delta: Vec::new(),
        });
        let meta = TupleMeta {
            ts,
            undo_ptr,
            is_deleted: true,
            ..head
        };
        guard.apply(PageOp::HeapSetMeta {
            slot: rid.slot,
            meta,
        })
    }

    /// The version of the tuple at `rid` visible at `ts`, with its meta, or
    /// `None` if the tuple does not exist at `ts`. See `undo_log` for the
    /// rule. A reclaimed tuple exists at no `ts` that is still read.
    ///
    /// The head is copied out under the page's read guard, and older
    /// versions are rebuilt after the guard is released. A head visible at
    /// `ts` is returned without decoding it or reading `undo`. Fails with
    /// `Conflict` if an older transaction holds the tuple's lock, and with
    /// `MissingUndoRecord` if a record on the way was freed, which happens
    /// only if garbage collection ran past a reader still at `ts`.
    ///
    /// Unless the read fails with `Conflict`, it is recorded in `read_ts`
    /// under the guard, as transaction `ts`'s read. Pass `None` for a read
    /// that no write needs to know about: one outside a transaction, or by
    /// the oldest running transaction. Reads of a reclaimed tuple are not
    /// recorded, since no write can succeed on it.
    pub fn get_at(
        &self,
        rid: Rid,
        ts: u64,
        schema: &Schema,
        undo: &UndoLog,
        read_ts: Option<&ReadTimestamps>,
    ) -> Result<Option<TableRow>> {
        let guard = self
            .bpm
            .checked_read_page(rid.page_id, AccessType::Lookup)?;
        let page = TablePage::new(guard.get_data())?;
        if page.is_dead(rid.slot) {
            return Ok(None);
        }
        let (meta, payload) = page.get(rid.slot)?;
        undo_log::check_read(rid, &meta, ts)?;
        if let Some(read_ts) = read_ts {
            read_ts.record(rid, ts);
        }
        let head = (meta, Tuple::from_bytes(payload.to_vec()).with_rid(rid));
        drop(guard);
        undo_log::version_at(rid, head, ts, schema, undo)
    }

    /// Every version of the tuple at `rid` that a reader at or above `ts`
    /// might see, newest first, as `undo_log::versions_since` describes.
    /// None for a reclaimed tuple. Nothing is checked or recorded: this is
    /// for deciding which index entries are still needed, not for reading
    /// rows.
    pub fn versions_since(
        &self,
        rid: Rid,
        ts: u64,
        schema: &Schema,
        undo: &UndoLog,
    ) -> Result<Vec<TableRow>> {
        let guard = self
            .bpm
            .checked_read_page(rid.page_id, AccessType::Lookup)?;
        let page = TablePage::new(guard.get_data())?;
        if page.is_dead(rid.slot) {
            return Ok(Vec::new());
        }
        let (meta, payload) = page.get(rid.slot)?;
        let head = (meta, Tuple::from_bytes(payload.to_vec()).with_rid(rid));
        drop(guard);
        undo_log::versions_since(rid, head, ts, schema, undo)
    }

    /// The meta of the newest version of the tuple at `rid`, or `None` for a
    /// reclaimed tuple.
    pub fn head_meta(&self, rid: Rid) -> Result<Option<TupleMeta>> {
        let guard = self
            .bpm
            .checked_read_page(rid.page_id, AccessType::Lookup)?;
        let page = TablePage::new(guard.get_data())?;
        if page.is_dead(rid.slot) {
            return Ok(None);
        }
        Ok(Some(page.get(rid.slot)?.0))
    }

    /// Frees the bytes of the tuple at `rid` if no reader at or above
    /// `watermark` can see it: its head is a delete committed below
    /// `watermark`, or an undone insert, which undo leaves deleted at `ts`
    /// 0. Its slot is left dead, never reused. Returns whether it reclaimed
    /// the tuple; a tuple that is already reclaimed, or not dead, is left
    /// alone.
    pub fn reclaim(&self, rid: Rid, watermark: TxnId) -> Result<bool> {
        reclaim_at(&self.bpm, rid, watermark)
    }

    /// The tuples `reclaim` would reclaim at `watermark`, a page's at a
    /// time, in rid order. No page stays latched between items.
    pub fn reclaimable(&self, watermark: TxnId) -> impl Iterator<Item = Result<Vec<Rid>>> + '_ {
        let read = move |page_id| -> Result<(Vec<Rid>, PageId)> {
            let guard = self.bpm.checked_read_page(page_id, AccessType::Scan)?;
            let page = TablePage::new(guard.get_data())?;
            let rids = (page.iter())
                .filter(|(_, head, _)| is_reclaimable(head, watermark))
                .map(|(slot, _, _)| Rid::new(page_id, slot))
                .collect();
            Ok((rids, page.next_page_id()))
        };
        let mut next = self.first_page_id;
        std::iter::from_fn(move || {
            if next == INVALID_PAGE_ID {
                return None;
            }
            let page = read(next);
            next = page.as_ref().map_or(INVALID_PAGE_ID, |&(_, next)| next);
            Some(page.map(|(rids, _)| rids))
        })
    }

    /// Iterates over the live rows of the table. See `TableIterator`.
    pub fn iter(&self) -> Result<TableIterator> {
        TableIterator::new(self)
    }

    /// Where a scan starting now stops, so that it sees no row inserted
    /// after this returns.
    ///
    /// The last page is read first: a slot moves on only to a page appended
    /// after it, beyond the scan. Any other page that takes inserts later is
    /// held by a slot now, and is cut off at its slot count.
    pub(crate) fn end(&self) -> Result<ScanEnd> {
        let last_page_id = *self.last_page_id.lock();
        let mut filling = SmallVec::new();
        for slot in &self.insert_pages {
            let page_id = *slot.lock();
            if filling.iter().any(|&(filling, _)| filling == page_id) {
                continue;
            }
            let guard = self.bpm.checked_read_page(page_id, AccessType::Scan)?;
            filling.push((page_id, TablePage::new(guard.get_data())?.slot_count()));
        }
        Ok(ScanEnd {
            last_page_id,
            filling,
        })
    }

    pub(crate) fn bpm(&self) -> &Arc<BufferPoolManager> {
        &self.bpm
    }

    fn mtr(&self) -> Mtr<'_> {
        self.bpm.mtr(Logged::System)
    }
}

/// `TableHeap::reclaim` on the page at `rid`, without the heap it belongs
/// to: the slot and the page are all a reclaim needs. For the startup
/// sweep, which finds its pages flagged (see `crate::sweep`) rather than by
/// walking a heap.
pub fn reclaim_at(bpm: &Arc<BufferPoolManager>, rid: Rid, watermark: TxnId) -> Result<bool> {
    let mtr = bpm.mtr(Logged::System);
    let mut guard = mtr.write_page(rid.page_id)?;
    let page = TablePage::new(guard.data())?;
    if page.is_dead(rid.slot) || !is_reclaimable(&page.get(rid.slot)?.0, watermark) {
        return Ok(false);
    }
    guard.apply(PageOp::HeapMarkDead { slot: rid.slot })?;
    let emptied = !crate::wal::mtr::holds_a_deleted_tuple(guard.data());
    drop(guard);
    mtr.commit();
    // Only once the reclaim is logged: a checkpoint that saves the cleared
    // flag then also makes the reclaim durable. The latch keeps out writers
    // that would flag the page again; a page we cannot read keeps its flag.
    if emptied
        && let Ok(guard) = bpm.checked_read_page(rid.page_id, AccessType::Lookup)
        && !crate::wal::mtr::holds_a_deleted_tuple(guard.get_data())
    {
        bpm.sweep().unflag(rid.page_id);
    }
    Ok(true)
}

/// The tuples `reclaim_at` would reclaim on the page at `page_id`, in slot
/// order, and whether the page may still hold others afterwards. An empty
/// list and `false` for a page that is not a table page: the sweep's flag
/// may name a page that was freed and made something else since.
pub fn reclaimable_on(
    bpm: &Arc<BufferPoolManager>,
    page_id: PageId,
    watermark: TxnId,
) -> Result<Vec<Rid>> {
    let guard = bpm.checked_read_page(page_id, AccessType::Scan)?;
    let Ok(page) = TablePage::new(guard.get_data()) else {
        return Ok(Vec::new());
    };
    Ok((page.iter())
        .filter(|(_, head, _)| is_reclaimable(head, watermark))
        .map(|(slot, _, _)| Rid::new(page_id, slot))
        .collect())
}

/// Every page of the heap whose first page is `first`, in list order.
pub(crate) fn page_ids(bpm: &BufferPoolManager, first: PageId) -> Result<Vec<PageId>> {
    let mut pages = Vec::new();
    let mut page_id = first;
    while page_id != INVALID_PAGE_ID {
        pages.push(page_id);
        let guard = bpm.checked_read_page(page_id, AccessType::Scan)?;
        page_id = TablePage::new(guard.get_data())?.next_page_id();
    }
    Ok(pages)
}

fn is_reclaimable(head: &TupleMeta, watermark: TxnId) -> bool {
    head.is_deleted && head.ts & TXN_UNCOMMITTED_BIT == 0 && head.ts < watermark
}

/// The head of the tuple at `rid`, for a versioned write. A reclaimed tuple
/// was deleted, so it fails with `TupleDeleted`.
fn head_to_write<B: Deref<Target = [u8; PAGE_SIZE]>>(
    page: &TablePage<B>,
    rid: Rid,
) -> Result<(TupleMeta, &[u8])> {
    if page.is_dead(rid.slot) {
        return Err(StorageError::TupleDeleted(rid));
    }
    page.get(rid.slot)
}

/// Checks that a versioned write at `ts` may replace `head`, the newest
/// version of the tuple at `rid`, made under the page's write guard. A head
/// locked by another transaction, or committed after the writer's Tid, fails
/// with `Conflict`, as does a tuple a newer transaction has read. A
/// transaction may write its own locked head again.
fn check_write(rid: Rid, head: &TupleMeta, ts: u64, read_ts: &ReadTimestamps) -> Result<()> {
    if head.ts & TXN_UNCOMMITTED_BIT != 0 {
        if head.ts != ts {
            return Err(StorageError::Conflict {
                rid,
                other: head.ts & !TXN_UNCOMMITTED_BIT,
            });
        }
    } else if head.ts > ts & !TXN_UNCOMMITTED_BIT {
        return Err(StorageError::Conflict {
            rid,
            other: head.ts,
        });
    }
    read_ts.check(rid, ts & !TXN_UNCOMMITTED_BIT)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::table::table_page::MAX_PAYLOAD_SIZE;
    use std::collections::HashSet;
    use std::thread;
    use tempfile::TempDir;

    fn setup(num_frames: usize) -> (TempDir, Arc<BufferPoolManager>) {
        let dir = TempDir::new().unwrap();
        let bpm = crate::open(dir.path().join("test.db"), num_frames)
            .unwrap()
            .bpm;
        (dir, bpm)
    }

    fn tuple(bytes: impl AsRef<[u8]>) -> Tuple {
        Tuple::from_bytes(bytes.as_ref().to_vec())
    }

    /// The meta and bytes at `rid`, checking the tuple says where it is.
    fn get(heap: &TableHeap, rid: Rid) -> (TupleMeta, Vec<u8>) {
        let (meta, tuple) = heap.get(rid).unwrap();
        assert_eq!(tuple.rid(), Some(rid));
        (meta, tuple.into_data())
    }

    #[test]
    fn insert_and_get() {
        let (_dir, bpm) = setup(4);
        let heap = TableHeap::create(bpm).unwrap();
        let a = heap
            .insert(Logged::System, &TupleMeta::new(1), &tuple(b"alpha"))
            .unwrap();
        let b = heap
            .insert(Logged::System, &TupleMeta::new(2), &tuple(b"beta"))
            .unwrap();
        assert_eq!(a, Rid::new(heap.first_page_id(), 0));
        assert_eq!(b, Rid::new(heap.first_page_id(), 1));
        assert_eq!(get(&heap, a), (TupleMeta::new(1), b"alpha".to_vec()));
        assert_eq!(get(&heap, b), (TupleMeta::new(2), b"beta".to_vec()));
    }

    #[test]
    fn insert_spills_onto_new_pages() {
        let (_dir, bpm) = setup(3);
        let heap = TableHeap::create(Arc::clone(&bpm)).unwrap();
        let rids: Vec<Rid> = (0..200u32)
            .map(|i| {
                heap.insert(
                    Logged::System,
                    &TupleMeta::new(i as u64),
                    &tuple([i as u8; 100]),
                )
                .unwrap()
            })
            .collect();

        let pages: HashSet<PageId> = rids.iter().map(|r| r.page_id).collect();
        assert!(
            pages.len() > 3,
            "more pages than frames, so some were evicted"
        );
        for (i, &rid) in rids.iter().enumerate() {
            assert_eq!(
                get(&heap, rid),
                (TupleMeta::new(i as u64), vec![i as u8; 100])
            );
        }

        // Reopening walks the chain to the same last page.
        let reopened = TableHeap::open(bpm, heap.first_page_id()).unwrap();
        assert_eq!(*reopened.last_page_id.lock(), *heap.last_page_id.lock());
        let next = reopened
            .insert(Logged::System, &TupleMeta::new(0), &tuple(b"tail"))
            .unwrap();
        assert_eq!(next.page_id, rids.last().unwrap().page_id);
    }

    #[test]
    fn oversized_tuple_does_not_allocate() {
        let (_dir, bpm) = setup(4);
        let heap = TableHeap::create(bpm).unwrap();
        let first = heap.first_page_id();
        assert!(matches!(
            heap.insert(
                Logged::System,
                &TupleMeta::new(1),
                &tuple(vec![0u8; MAX_PAYLOAD_SIZE + 1])
            ),
            Err(StorageError::TupleTooLarge { .. })
        ));
        assert_eq!(*heap.last_page_id.lock(), first);
    }

    #[test]
    fn mark_delete() {
        let (_dir, bpm) = setup(4);
        let heap = TableHeap::create(bpm).unwrap();
        let meta = TupleMeta {
            has_nulls: true,
            ..TupleMeta::new(1)
        };
        let rid = heap.insert(Logged::System, &meta, &tuple(b"row")).unwrap();
        heap.mark_delete(rid, 7, 42).unwrap();

        let expected = TupleMeta {
            ts: 7,
            undo_ptr: 42,
            is_deleted: true,
            has_nulls: true,
        };
        assert_eq!(get(&heap, rid), (expected, b"row".to_vec()));
    }

    #[test]
    fn update_meta() {
        let (_dir, bpm) = setup(4);
        let heap = TableHeap::create(bpm).unwrap();
        let rid = heap
            .insert(Logged::System, &TupleMeta::new(1 << 63 | 5), &tuple(b"row"))
            .unwrap();
        heap.update_meta(rid, &TupleMeta::new(10)).unwrap();
        assert_eq!(get(&heap, rid).0, TupleMeta::new(10));
    }

    #[test]
    fn update_in_place() {
        let (_dir, bpm) = setup(4);
        let heap = TableHeap::create(bpm).unwrap();
        let rid = heap
            .insert(Logged::System, &TupleMeta::new(1), &tuple(b"short"))
            .unwrap();
        heap.update_in_place(
            Logged::System,
            rid,
            &TupleMeta::new(2),
            &tuple(b"a much longer row"),
        )
        .unwrap();
        assert_eq!(
            get(&heap, rid),
            (TupleMeta::new(2), b"a much longer row".to_vec())
        );
    }

    #[test]
    fn update_in_place_on_full_page() {
        let (_dir, bpm) = setup(4);
        let heap = TableHeap::create(bpm).unwrap();
        let rid = heap
            .insert(Logged::System, &TupleMeta::new(1), &tuple([1u8; 1500]))
            .unwrap();
        heap.insert(Logged::System, &TupleMeta::new(1), &tuple([2u8; 1500]))
            .unwrap();
        assert!(matches!(
            heap.update_in_place(Logged::System, rid, &TupleMeta::new(2), &tuple([3u8; 3000])),
            Err(StorageError::PageFull)
        ));
        assert_eq!(get(&heap, rid).1, vec![1u8; 1500]);
    }

    #[test]
    fn invalid_rid() {
        let (_dir, bpm) = setup(4);
        let heap = TableHeap::create(bpm).unwrap();
        let rid = Rid::new(heap.first_page_id(), 3);
        assert!(matches!(heap.get(rid), Err(StorageError::InvalidSlot(3))));
        assert!(matches!(
            heap.mark_delete(rid, 1, 0),
            Err(StorageError::InvalidSlot(3))
        ));
    }

    #[test]
    fn concurrent_inserts() {
        let (_dir, bpm) = setup(8);
        let heap = Arc::new(TableHeap::create(bpm).unwrap());
        let handles: Vec<_> = (0..4u8)
            .map(|t| {
                let heap = Arc::clone(&heap);
                thread::spawn(move || {
                    (0..100u8)
                        .map(|i| {
                            (
                                heap.insert(
                                    Logged::System,
                                    &TupleMeta::new(t as u64),
                                    &tuple([t, i]),
                                )
                                .unwrap(),
                                t,
                                i,
                            )
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        let inserted: Vec<_> = handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect();

        let rids: HashSet<Rid> = inserted.iter().map(|&(rid, _, _)| rid).collect();
        assert_eq!(rids.len(), 400);
        for (rid, t, i) in inserted {
            assert_eq!(get(&heap, rid), (TupleMeta::new(t as u64), vec![t, i]));
        }
    }
}
