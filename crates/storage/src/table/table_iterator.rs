use std::collections::VecDeque;

use std::sync::Arc;

use common::{INVALID_PAGE_ID, PageId, Rid, Schema, TXN_UNCOMMITTED_BIT, Tuple};

use crate::buffer::arc_replacer::AccessType;
use crate::buffer::buffer_pool_manager::BufferPoolManager;
use crate::concurrency::read_ts::ReadTimestamps;
use crate::error::Result;
use crate::table::table_heap::{ScanEnd, TableHeap};
use crate::table::table_page::{TablePage, TupleMeta};
use crate::table::undo_log::{self, UndoLog};

/// A row copied out of a table page. The tuple carries its `Rid`.
pub type TableRow = (TupleMeta, Tuple);

/// Iterates over the live rows of a table heap, page by page. Deleted rows
/// are skipped.
///
/// Each page's rows are copied out under one `ReadPageGuard`, which is
/// released before the rows are handed out, so a scan takes one latch per
/// page rather than per row. `next_batch` returns those page-sized batches
/// directly.
///
/// `next_batch_at` reads the rows as they were at a timestamp instead, by
/// walking each tuple's version chain in the undo log. It keeps deleted rows
/// while copying a page, because a timestamp before the delete still sees
/// the version from before it, and resolves versions after releasing the
/// page's guard.
///
/// The scan ends at the last row that existed when the iterator was created.
/// Rows inserted later are not seen, so a statement that inserts into the
/// table it is scanning cannot keep feeding itself. Rows changed on a page
/// the scan has not reached yet are seen as they are when it gets there.
///
/// The iterator holds the buffer pool rather than borrowing the heap, so it
/// can be kept next to the `Arc` that owns the heap, as a scan executor does.
pub struct TableIterator {
    bpm: Arc<BufferPoolManager>,
    /// The next page to read, or `INVALID_PAGE_ID` once the scan is done.
    next_page_id: PageId,
    end: ScanEnd,
    rows: VecDeque<TableRow>,
}

impl TableIterator {
    pub(crate) fn new(heap: &TableHeap) -> Result<Self> {
        let end = heap.end()?;
        Ok(Self {
            bpm: Arc::clone(heap.bpm()),
            next_page_id: heap.first_page_id(),
            end,
            rows: VecDeque::new(),
        })
    }

    /// The live rows of the next page that has any, or `None` once the scan
    /// is done. Does not return rows already buffered for `next`.
    pub fn next_batch(&mut self) -> Result<Option<Vec<TableRow>>> {
        while let Some(rows) = self.next_page(|meta| !meta.is_deleted, |_| Ok(()))? {
            if !rows.is_empty() {
                return Ok(Some(rows));
            }
        }
        Ok(None)
    }

    /// The rows of the next page that has any, deleted ones too, as their
    /// newest versions, or `None` once the scan is done. Nothing is checked
    /// or recorded: this is for finding every row an old reader might still
    /// see, not for reading rows.
    pub fn next_batch_with_deleted(&mut self) -> Result<Option<Vec<TableRow>>> {
        while let Some(rows) = self.next_page(|_| true, |_| Ok(()))? {
            if !rows.is_empty() {
                return Ok(Some(rows));
            }
        }
        Ok(None)
    }

    /// The rows of the next page that has any rows visible at `ts`, each the
    /// version visible at `ts` with its meta, or `None` once the scan is
    /// done. Pass the same arguments on every call. Fails as
    /// `TableHeap::get_at` does.
    ///
    /// Every row of each page read is recorded in `read_ts`, as
    /// `TableHeap::get_at` records one, under the page's guard: deleted
    /// rows too, and rows with no version at `ts`.
    pub fn next_batch_at(
        &mut self,
        ts: u64,
        schema: &Schema,
        undo: &UndoLog,
        read_ts: Option<&ReadTimestamps>,
    ) -> Result<Option<Vec<TableRow>>> {
        let mut rows = Vec::new();
        Ok(self
            .next_batch_at_into(ts, schema, undo, read_ts, &mut rows)?
            .then_some(rows))
    }

    /// [`next_batch_at`](Self::next_batch_at) into `rows`, replacing what it
    /// holds and writing over its tuples' buffers rather than allocating new
    /// ones. Returns `false`, leaving it empty, once the scan is done.
    pub fn next_batch_at_into(
        &mut self,
        ts: u64,
        schema: &Schema,
        undo: &UndoLog,
        read_ts: Option<&ReadTimestamps>,
        rows: &mut Vec<TableRow>,
    ) -> Result<bool> {
        while self.next_page_id != INVALID_PAGE_ID {
            let page_id = self.next_page_id;
            let (heads, resolve) = self.copy_page_at(page_id, ts, read_ts, rows)?;
            if !resolve {
                rows.truncate(heads);
                if heads > 0 {
                    return Ok(true);
                }
                continue;
            }
            // Resolve the versions with the page released, moving the rows
            // visible at `ts` to the front.
            let mut visible = 0;
            for i in 0..heads {
                let (meta, tuple) = &rows[i];
                let row = if meta.ts & TXN_UNCOMMITTED_BIT == 0 && meta.ts <= ts {
                    // Committed by `ts`: the head is the version, as
                    // `version_at` would find.
                    if meta.is_deleted {
                        continue;
                    }
                    None
                } else {
                    let rid = row_rid(tuple);
                    let head = std::mem::take(&mut rows[i]);
                    match undo_log::version_at(rid, head, ts, schema, undo)? {
                        Some(row) => Some(row),
                        None => continue,
                    }
                };
                if let Some(row) = row {
                    rows[i] = row;
                }
                rows.swap(visible, i);
                visible += 1;
            }
            rows.truncate(visible);
            if visible > 0 {
                return Ok(true);
            }
        }
        rows.clear();
        Ok(false)
    }

    /// Copies the rows of page `page_id` before the scan's end into the
    /// front of `rows`, reusing its tuples' buffers, and returns how many,
    /// and whether any needs its version at `ts` found: one not committed by
    /// then. Rows a commit by then deleted have no version at `ts`, and are
    /// left out. Under the page's guard, checks each head can be read at
    /// `ts` and records the reads in `read_ts`, as `TableHeap::get_at` does,
    /// then moves the scan on to the next page.
    fn copy_page_at(
        &mut self,
        page_id: PageId,
        ts: u64,
        read_ts: Option<&ReadTimestamps>,
        rows: &mut Vec<TableRow>,
    ) -> Result<(usize, bool)> {
        let guard = self.bpm.checked_read_page(page_id, AccessType::Scan)?;
        let page = TablePage::new(guard.get_data())?;
        let is_last = self.end.is_last(page_id);
        let end = self.end.end_slot(page_id);
        let mut heads = 0;
        let mut resolve = false;
        for (slot, meta, payload) in page.iter().take_while(|&(slot, _, _)| slot < end) {
            let rid = Rid::new(page_id, slot);
            undo_log::check_read(rid, &meta, ts)?;
            let committed = meta.ts & TXN_UNCOMMITTED_BIT == 0 && meta.ts <= ts;
            if committed && meta.is_deleted {
                continue;
            }
            resolve |= !committed;
            if heads == rows.len() {
                rows.push(TableRow::default());
            }
            let (row_meta, tuple) = &mut rows[heads];
            *row_meta = meta;
            tuple.set_bytes(payload);
            tuple.set_rid(rid);
            heads += 1;
        }
        if let Some(read_ts) = read_ts {
            let rids = page
                .iter()
                .take_while(|&(slot, _, _)| slot < end)
                .map(|(slot, _, _)| Rid::new(page_id, slot));
            read_ts.record_page(rids, ts);
        }
        self.next_page_id = if is_last {
            INVALID_PAGE_ID
        } else {
            page.next_page_id()
        };
        Ok((heads, resolve))
    }

    /// Copies the rows of the next page that `keep` accepts, and passes them
    /// to `under_latch`, under one read guard. Returns them, or `None` once
    /// the scan is done.
    fn next_page(
        &mut self,
        keep: impl Fn(&TupleMeta) -> bool,
        under_latch: impl FnOnce(&[TableRow]) -> Result<()>,
    ) -> Result<Option<Vec<TableRow>>> {
        if self.next_page_id == INVALID_PAGE_ID {
            return Ok(None);
        }
        let page_id = self.next_page_id;
        let guard = self.bpm.checked_read_page(page_id, AccessType::Scan)?;
        let page = TablePage::new(guard.get_data())?;
        let is_last = self.end.is_last(page_id);
        let end = self.end.end_slot(page_id);
        let rows: Vec<TableRow> = page
            .iter()
            .take_while(|&(slot, _, _)| slot < end)
            .filter(|(_, meta, _)| keep(meta))
            .map(|(slot, meta, payload)| {
                let tuple = Tuple::from_bytes(payload.to_vec());
                (meta, tuple.with_rid(Rid::new(page_id, slot)))
            })
            .collect();
        under_latch(&rows)?;
        self.next_page_id = if is_last {
            INVALID_PAGE_ID
        } else {
            page.next_page_id()
        };
        Ok(Some(rows))
    }
}

fn row_rid(tuple: &Tuple) -> Rid {
    tuple.rid().expect("rows read from a page carry their rid")
}

impl Iterator for TableIterator {
    type Item = Result<TableRow>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.rows.is_empty() {
            match self.next_batch() {
                Ok(Some(rows)) => self.rows = rows.into(),
                Ok(None) => return None,
                Err(e) => {
                    self.next_page_id = INVALID_PAGE_ID;
                    return Some(Err(e));
                }
            }
        }
        self.rows.pop_front().map(Ok)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::Logged;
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

    fn payloads(heap: &TableHeap) -> Vec<Vec<u8>> {
        heap.iter()
            .unwrap()
            .map(|row| row.unwrap().1.into_data())
            .collect()
    }

    #[test]
    fn empty_table() {
        let (_dir, bpm) = setup(4);
        let heap = TableHeap::create(bpm).unwrap();
        assert_eq!(heap.iter().unwrap().count(), 0);
        assert!(heap.iter().unwrap().next_batch().unwrap().is_none());
    }

    #[test]
    fn yields_rows_in_order_across_pages() {
        let (_dir, bpm) = setup(3);
        let heap = TableHeap::create(bpm).unwrap();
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

        let rows: Vec<TableRow> = heap.iter().unwrap().map(Result::unwrap).collect();
        assert_eq!(rows.len(), 200);
        for (i, (meta, tuple)) in rows.into_iter().enumerate() {
            assert_eq!(tuple.rid(), Some(rids[i]));
            assert_eq!(meta, TupleMeta::new(i as u64));
            assert_eq!(tuple.into_data(), vec![i as u8; 100]);
        }
    }

    #[test]
    fn batches_are_one_page_each() {
        let (_dir, bpm) = setup(3);
        let heap = TableHeap::create(bpm).unwrap();
        for i in 0..100u8 {
            heap.insert(Logged::System, &TupleMeta::new(1), &tuple([i; 100]))
                .unwrap();
        }
        let mut iter = heap.iter().unwrap();
        let mut total = 0;
        while let Some(batch) = iter.next_batch().unwrap() {
            let page_id = batch[0].1.rid().unwrap().page_id;
            assert!(
                batch
                    .iter()
                    .all(|(_, tuple)| tuple.rid().unwrap().page_id == page_id)
            );
            total += batch.len();
        }
        assert_eq!(total, 100);
    }

    #[test]
    fn skips_deleted_rows_and_empty_pages() {
        let (_dir, bpm) = setup(4);
        let heap = TableHeap::create(bpm).unwrap();
        let rids: Vec<Rid> = (0..90u8)
            .map(|i| {
                heap.insert(Logged::System, &TupleMeta::new(1), &tuple([i; 100]))
                    .unwrap()
            })
            .collect();
        // Delete every row on the first page, and every other row after.
        let first = heap.first_page_id();
        for (i, &rid) in rids.iter().enumerate() {
            if rid.page_id == first || i % 2 == 0 {
                heap.mark_delete(rid, 2, 0).unwrap();
            }
        }
        let expected: Vec<Vec<u8>> = rids
            .iter()
            .enumerate()
            .filter(|&(i, rid)| rid.page_id != first && i % 2 == 1)
            .map(|(i, _)| vec![i as u8; 100])
            .collect();
        assert!(!expected.is_empty());
        assert_eq!(payloads(&heap), expected);
    }

    #[test]
    fn rows_inserted_after_creation_are_not_seen() {
        let (_dir, bpm) = setup(4);
        let heap = TableHeap::create(bpm).unwrap();
        for i in 0..40u8 {
            heap.insert(Logged::System, &TupleMeta::new(1), &tuple([i; 100]))
                .unwrap();
        }
        let mut seen = 0;
        // Insert a copy of every row while scanning, as `INSERT INTO t SELECT
        // * FROM t` would. Spills onto new pages and fills the old last page.
        for row in heap.iter().unwrap() {
            let (meta, tuple) = row.unwrap();
            heap.insert(Logged::System, &meta, &tuple).unwrap();
            seen += 1;
        }
        assert_eq!(seen, 40);
        assert_eq!(heap.iter().unwrap().count(), 80);
    }

    #[test]
    fn rows_inserted_into_any_slot_after_creation_are_not_seen() {
        let (_dir, bpm) = setup(64);
        let heap = TableHeap::create(bpm).unwrap();
        let insert_from_threads = |threads: u8| {
            std::thread::scope(|s| {
                for t in 0..threads {
                    let heap = &heap;
                    s.spawn(move || {
                        for i in 0..100u8 {
                            heap.insert(Logged::System, &TupleMeta::new(1), &tuple([t, i]))
                                .unwrap();
                        }
                    });
                }
            })
        };
        // Enough rows that the slots move on to pages of their own.
        for _ in 0..20 {
            insert_from_threads(8);
        }
        let iter = heap.iter().unwrap();
        insert_from_threads(8);
        assert_eq!(iter.count(), 20 * 8 * 100);
        assert_eq!(heap.iter().unwrap().count(), 21 * 8 * 100);
    }
}
