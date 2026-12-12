//! Transactions under multi-version timestamp ordering (MVTO).
//!
//! A transaction's Tid is its timestamp: the result must equal running the
//! transactions one after another in Tid order. A transaction reads each
//! tuple as of its Tid, by the rule in `undo_log`, recording the read in
//! `read_ts`, and writes versions stamped `tid | TXN_UNCOMMITTED_BIT`, which
//! write-lock their tuples until it ends. Storage reports a read or write
//! that would break Tid order as `Conflict`; the caller then aborts the
//! transaction.
//!
//! Every write is logged as the transaction's (`wal::TxnLog`), and goes
//! into the write set, by table. Commit logs `Commit` and waits for it to
//! be durable, then clears the bit on each written tuple in page order.
//! Abort takes the writes back from the log (`wal::undo`). Either way, the
//! tuples it leaves deleted go to the `TransactionManager`, which ends the
//! Tid in the watermark. Its background collector reclaims them once the
//! watermark passes the Tid, with the undo records below it. Once `Commit`
//! or `Abort` is logged, a failure stops the process, and recovery
//! finishes the transaction from the log.
//!
//! A truncate gives a table new storage in the transaction (`truncate`),
//! and CREATE TABLE and CREATE INDEX make theirs in it (`create_table`,
//! `create_index`). An abort frees the new storage; a truncate's commit
//! frees the old once no reader needs it, and logs `End` only then. A drop
//! gives up storage (`drop_storage`), which its commit frees the same way
//! and an abort keeps.
//!
//! Index entries are added at once and never removed by a write: the
//! entries a transaction's writes leave behind are retired, and garbage
//! collection removes them. See `index_versions`.
//!
//! **Known gaps.** Phantoms: read timestamps guard the tuples a transaction
//! read, not rows inserted later that it should have seen, so schedules
//! with inserts are not serializable. Reclaimed tuples keep their slots
//! (see `table_page`).

use std::collections::{HashMap, HashSet};
use std::mem;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use common::hash::IntKeys;
use common::{PageId, Rid, Schema, TXN_UNCOMMITTED_BIT, Tuple, TxnId};
use parking_lot::{MappedRwLockReadGuard, Mutex, RwLock, RwLockReadGuard};

use crate::buffer::buffer_pool_manager::BufferPoolManager;
use crate::concurrency::index_versions::{self, IndexedTable, TableEntry};
use crate::concurrency::read_ts::ReadTimestamps;
use crate::concurrency::watermark::Watermark;
use crate::error::{Result, StorageError};
use crate::index::btree_index::BtreeIndex;
use crate::index::{Index, IndexMetadata, IndexTrait, LocatorKind, RowLocator};
use crate::sweep::Candidate;
use crate::table::table_heap::TableHeap;
use crate::table::table_iterator::{TableIterator, TableRow};
use crate::table::table_page::TupleMeta;
use crate::table::undo_log::UndoLog;
use crate::wal::txn_log::{self, Released, TxnLog};
use crate::wal::{Logged, Mtr, MtrPage, NoUnwind, PageOp, fatal, undo};

/// Bytes of retired entries a transaction holds before it logs them. Small
/// enough that one record is nothing beside the writes that retired them,
/// large enough that a row change with a few indexes logs one record.
const RETIRED_RECORD_BYTES: usize = 8 << 10;

/// The retired entries a transaction has not logged yet, with the bytes
/// their record will take.
#[derive(Default)]
struct Noted {
    entries: Vec<Candidate>,
    bytes: usize,
}

/// What an ended transaction leaves for garbage collection: the tuples it
/// left deleted and the index entries it retired. `built` holds the entries
/// it added building an index, and `deferred` the freeing of the storage
/// its truncates replaced and its drops gave up; both wait for every
/// transaction running when it ended rather than for its Tid (see
/// `index_versions`), and `deferred` runs after the garbage those
/// transactions left.
#[derive(Default)]
pub(crate) struct Garbage {
    pub tuples: Vec<(Arc<TableHeap>, Rid)>,
    pub entries: Vec<TableEntry>,
    pub built: Vec<TableEntry>,
    pub deferred: Vec<Box<dyn FnOnce() + Send>>,
}

impl Garbage {
    pub fn is_empty(&self) -> bool {
        self.tuples.is_empty()
            && self.entries.is_empty()
            && self.built.is_empty()
            && self.deferred.is_empty()
    }

    /// Moves everything in `other` into this.
    pub fn append(&mut self, mut other: Garbage) {
        self.tuples.append(&mut other.tuples);
        self.entries.append(&mut other.entries);
        self.built.append(&mut other.built);
        self.deferred.append(&mut other.deferred);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionState {
    Running,
    Committed,
    Aborted,
}

/// How a transaction ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Committed,
    Aborted,
}

/// A transaction's `TransactionState`, holding its log while it runs: only
/// a running transaction logs its changes.
enum State {
    Running(TxnLog<txn_log::Running>),
    Ended(Outcome),
}

/// A running or finished transaction, begun by a `TransactionManager`.
///
/// Its methods read and write tables at its Tid and record every write.
/// They take `&self`, so the executors of one statement can share it. Each
/// fails with `TransactionNotRunning` once the transaction has ended.
///
/// A transaction must be committed or aborted: one dropped while running
/// would keep its Tid in the watermark forever and stall garbage collection.
/// Debug builds panic if that happens.
pub struct Transaction {
    tid: TxnId,
    /// Reads and writes hold this shared for their whole call, and commit
    /// and abort exclusively, so a transaction never ends halfway through a
    /// write and misses it.
    state: RwLock<State>,
    undo: Arc<UndoLog>,
    read_ts: Arc<ReadTimestamps>,
    watermark: Arc<Watermark>,
    /// Set once this is the oldest running transaction, which it then stays.
    oldest: AtomicBool,
    write_set: Mutex<HashMap<PageId, TableWrites, IntKeys>>,
    /// The manager's entry lock; see `index_versions`.
    entry_lock: Arc<RwLock<()>>,
    /// The index entries this transaction needed and found already there.
    /// The ones it added are in the log, which an abort undoes.
    found: Mutex<Vec<TableEntry>>,
    /// The index entries this transaction's writes left behind.
    retired: Mutex<Vec<TableEntry>>,
    /// Those of them not yet logged; see `note_retired`.
    noted: Mutex<Noted>,
    /// The index entries `build_index` added.
    built: Mutex<Vec<TableEntry>>,
    /// See `on_end`.
    on_end: Mutex<Vec<EndHook>>,
    /// The storage each truncate replaced and each drop gave up, which the
    /// commit frees.
    released: Mutex<Vec<Released>>,
    /// The first page of each heap and the header page of each tree this
    /// transaction made, which an abort frees.
    made: Mutex<Vec<PageId>>,
}

type EndHook = Box<dyn FnOnce(Outcome) + Send>;

/// The tuples a transaction wrote in one table, keyed by the table's first
/// page, each with the payload length its commit keeps: the length of the
/// newest payload it wrote there, or `None` if it only deleted the tuple.
struct TableWrites {
    heap: Arc<TableHeap>,
    rids: HashMap<Rid, Option<usize>, IntKeys>,
}

impl Transaction {
    pub(crate) fn new(
        tid: TxnId,
        bpm: Arc<BufferPoolManager>,
        undo: Arc<UndoLog>,
        read_ts: Arc<ReadTimestamps>,
        watermark: Arc<Watermark>,
        entry_lock: Arc<RwLock<()>>,
    ) -> Self {
        Self {
            tid,
            state: RwLock::new(State::Running(TxnLog::new(tid, bpm))),
            undo,
            read_ts,
            watermark,
            oldest: AtomicBool::new(false),
            write_set: Mutex::new(HashMap::default()),
            entry_lock,
            found: Mutex::new(Vec::new()),
            retired: Mutex::new(Vec::new()),
            noted: Mutex::new(Noted::default()),
            built: Mutex::new(Vec::new()),
            on_end: Mutex::new(Vec::new()),
            released: Mutex::new(Vec::new()),
            made: Mutex::new(Vec::new()),
        }
    }

    pub fn tid(&self) -> TxnId {
        self.tid
    }

    pub fn state(&self) -> TransactionState {
        match *self.state.read() {
            State::Running(_) => TransactionState::Running,
            State::Ended(Outcome::Committed) => TransactionState::Committed,
            State::Ended(Outcome::Aborted) => TransactionState::Aborted,
        }
    }

    /// Runs `hook` with the outcome once the transaction's writes are
    /// committed or rolled back, newest hook first, for state kept outside
    /// the log, such as the catalog's tables in memory. A hook runs with
    /// the state locked and must not use the transaction.
    pub fn on_end(&self, hook: impl FnOnce(Outcome) + Send + 'static) -> Result<()> {
        let _state = self.running()?;
        self.on_end.lock().push(Box::new(hook));
        Ok(())
    }

    /// Runs `change`, logged as this transaction's, for a change outside its
    /// versioned writes that an abort must take back, such as a catalog row.
    /// The caller must keep others off the same tuples until this ends, as a
    /// table lock does, or undo would overwrite their changes.
    pub fn undoable<T, E: From<StorageError>>(
        &self,
        change: impl FnOnce(Logged<'_>) -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E> {
        let log = self.running()?;
        change(Logged::Txn(&log))
    }

    /// Gives a table new, empty storage in this transaction: a heap for
    /// `heap` and a tree like each of `indexes`, made in one record so none
    /// is left without a transaction to free it. An abort frees the new
    /// storage; a commit frees the old once its readers end, then logs `End`.
    pub fn truncate(
        &self,
        heap: &TableHeap,
        indexes: &[Arc<Index>],
    ) -> Result<(TableHeap, Vec<Index>)> {
        let log = self.running()?;
        let old: Vec<PageId> = std::iter::once(heap.first_page_id())
            .chain(indexes.iter().map(|index| header_page_id(index)))
            .collect();
        let metadata: Vec<&IndexMetadata> = indexes.iter().map(|index| index.metadata()).collect();
        let (heap, trees) = self.make(&log, true, &metadata, |mtr, new| {
            mtr.undo_truncate(&old, new);
        })?;
        self.released.lock().push(Released {
            heaps: old[..1].to_vec(),
            trees: old[1..].to_vec(),
        });
        Ok((heap.expect("made with a heap"), trees))
    }

    /// Gives up, in this transaction, the heaps starting at `heaps` and the
    /// trees whose header pages are `trees`. The commit frees them once no
    /// reader needs them, then logs `End`; an abort keeps them.
    pub fn drop_storage(&self, heaps: &[PageId], trees: &[PageId]) -> Result<()> {
        let log = self.running()?;
        let mtr = log.bpm().mtr(Logged::Txn(&log));
        mtr.undo_drop(heaps, trees);
        mtr.commit_always();
        let (heaps, trees) = (heaps.to_vec(), trees.to_vec());
        self.released.lock().push(Released { heaps, trees });
        Ok(())
    }

    /// Makes the storage of a new table in this transaction: an empty heap
    /// and an empty tree for each of `indexes`, in one record so none is
    /// left without a transaction to free it. An abort, or a crash before
    /// the commit, frees all of it.
    pub fn create_table(&self, indexes: &[&IndexMetadata]) -> Result<(TableHeap, Vec<Index>)> {
        let log = self.running()?;
        let (heap, trees) = self.make(&log, true, indexes, |mtr, new| {
            mtr.undo_create(&new[..1], &new[1..]);
        })?;
        Ok((heap.expect("made with a heap"), trees))
    }

    /// Makes an empty tree for a new index in this transaction, which an
    /// abort, or a crash before the commit, frees with every page it grew.
    pub fn create_index(&self, metadata: &IndexMetadata) -> Result<Index> {
        let log = self.running()?;
        let (_, mut trees) = self.make(&log, false, &[metadata], |mtr, new| {
            mtr.undo_create(&[], new);
        })?;
        Ok(trees.remove(0))
    }

    /// Makes an empty heap, if `heap`, and an empty tree for each of
    /// `indexes`, in one mtr logged as `log`'s whose undo `undo` logs, given
    /// the new roots, the heap's first page first.
    fn make(
        &self,
        log: &TxnLog<txn_log::Running>,
        heap: bool,
        indexes: &[&IndexMetadata],
        undo: impl FnOnce(&Mtr<'_>, &[PageId]),
    ) -> Result<(Option<TableHeap>, Vec<Index>)> {
        let bpm = log.bpm();
        let heaps = usize::from(heap);
        let new = {
            let mtr = bpm.mtr(Logged::Txn(log));
            // Latched before any change: the record has all of the new
            // storage or none.
            let mut pages = (0..heaps + indexes.len())
                .map(|_| mtr.new_page())
                .collect::<Result<Vec<_>>>()?;
            let new: Vec<PageId> = pages.iter().map(MtrPage::page_id).collect();
            undo(&mtr, &new);
            let (heap_pages, headers) = pages.split_at_mut(heaps);
            for page in heap_pages {
                page.apply(PageOp::HeapInit)?;
            }
            for (page, metadata) in headers.iter_mut().zip(indexes) {
                BtreeIndex::format_header(page.raw_mut(), metadata);
            }
            new
        };
        self.made.lock().extend_from_slice(&new);
        let heap = heap
            .then(|| TableHeap::open(Arc::clone(bpm), new[0]))
            .transpose()?;
        let trees = indexes
            .iter()
            .zip(&new[heaps..])
            .map(|(metadata, &header)| {
                BtreeIndex::new((*metadata).clone(), header, Arc::clone(bpm)).map(Index::from)
            });
        Ok((heap, trees.collect::<Result<_>>()?))
    }

    /// Inserts `tuple`, locked until the transaction ends, and returns its
    /// `Rid`.
    pub fn insert(&self, heap: &Arc<TableHeap>, schema: &Schema, tuple: &Tuple) -> Result<Rid> {
        let log = self.running()?;
        self.insert_locked(&log, heap, schema, tuple)
    }

    /// Replaces the tuple at `rid` with `new` and returns where `new` is. If
    /// `new` does not fit on the tuple's page, the tuple is deleted and `new`
    /// inserted at a new `Rid`. Fails with `Conflict` if another transaction
    /// holds the tuple's lock, or committed or read it after this one's Tid,
    /// and with `TupleDeleted` if it is deleted.
    pub fn update(
        &self,
        heap: &Arc<TableHeap>,
        schema: &Schema,
        rid: Rid,
        new: &Tuple,
    ) -> Result<Rid> {
        let log = self.running()?;
        let (ts, undo, read_ts) = (self.write_ts(), &*self.undo, &*self.read_ts);
        match heap.update_versioned(Logged::Txn(&log), rid, new, ts, schema, undo, read_ts) {
            Ok(()) => {
                self.record_write(heap, rid, Some(new.len()));
                Ok(rid)
            }
            Err(StorageError::PageFull) => {
                heap.delete_versioned(Logged::Txn(&log), rid, ts, undo, read_ts)?;
                self.record_write(heap, rid, None);
                self.insert_locked(&log, heap, schema, new)
            }
            Err(e) => Err(e),
        }
    }

    /// Deletes the tuple at `rid`. Fails as `update` does.
    pub fn delete(&self, heap: &Arc<TableHeap>, rid: Rid) -> Result<()> {
        let log = self.running()?;
        let ts = self.write_ts();
        heap.delete_versioned(Logged::Txn(&log), rid, ts, &self.undo, &self.read_ts)?;
        self.record_write(heap, rid, None);
        Ok(())
    }

    /// Makes sure `index`, one of `table`'s, holds `key` for the row at
    /// `locator`, which this transaction has just written at `rid`. An
    /// abort removes the entry if this added it.
    ///
    /// In a unique index the key must also be free, as `index_versions`
    /// describes: returns `false`, adding nothing, if the row this
    /// transaction sees at another rid has it, and fails with `Conflict` if
    /// another transaction's newer or uncommitted version does. Add a row's
    /// primary key entry before its other entries.
    pub fn insert_entry(
        &self,
        table: &Arc<IndexedTable>,
        index: &Arc<Index>,
        key: &Tuple,
        locator: &RowLocator,
        rid: Rid,
    ) -> Result<bool> {
        let log = self.running()?;
        let added = {
            let _entries = self.entry_lock.read();
            index.insert_entry(key, locator, Logged::Txn(&log))?
        };
        let free = match index_versions::must_be_free(index, key) {
            Ok(true) => self.key_is_free(table, index, key, rid),
            Ok(false) => Ok(true),
            Err(e) => Err(e),
        };
        if matches!(free, Ok(false)) {
            // Redo-only: undoing the insert finds the entry gone.
            if added {
                index.delete_entry(key, locator)?;
            }
            return Ok(false);
        }
        // Recorded on `Conflict` too, for an abort to retire.
        if !added {
            self.found.lock().push(TableEntry {
                table: Arc::clone(table),
                index: Arc::clone(index),
                key: key.clone(),
                locator: locator.clone(),
            });
        }
        free
    }

    /// Retires the entry `key` for the row at `locator` in `index`, one of
    /// `table`'s, which this transaction's write to the row left behind. It
    /// stays in the index; once this transaction has committed and no
    /// reader needs it, garbage collection removes it.
    pub fn retire_entry(
        &self,
        table: &Arc<IndexedTable>,
        index: &Arc<Index>,
        key: &Tuple,
        locator: &RowLocator,
    ) -> Result<()> {
        let running = self.running()?;
        self.note_retired(&running, index, key, locator);
        self.retired.lock().push(TableEntry {
            table: Arc::clone(table),
            index: Arc::clone(index),
            key: key.clone(),
            locator: locator.clone(),
        });
        Ok(())
    }

    /// Records that `key` for `locator` in `index` is retired, for the
    /// sweep that follows a crash: in memory now, not when this transaction
    /// ends, so that a checkpoint while it runs saves it too, and in the
    /// log, which is what the sweep reads when no checkpoint followed. The
    /// log takes them in batches, so that a transaction that retires
    /// millions does not build one record out of them all.
    fn note_retired(
        &self,
        log: &TxnLog<txn_log::Running>,
        index: &Arc<Index>,
        key: &Tuple,
        locator: &RowLocator,
    ) {
        index.note_retired(key, locator);
        let candidate = Candidate::new(index.header_page_id(), key.data(), locator);
        let mut noted = self.noted.lock();
        noted.bytes += candidate.saved_len();
        noted.entries.push(candidate);
        if noted.bytes >= RETIRED_RECORD_BYTES {
            log.retired(&noted.entries);
            *noted = Noted::default();
        }
    }

    /// Fills `index`, a new index of `table` that no write has seen yet, with
    /// the entries of every row: one for each version a reader at or above
    /// the watermark might see. Writes to the table must wait until the index
    /// is in the catalog. Each entry is retired as it is added; see
    /// `index_versions` for why. The fill doesn't read rows as this
    /// transaction sees them, so it records no reads and fails with no
    /// `Conflict`.
    ///
    /// A unique index is checked too: returns a key that two rows have, if
    /// there is one, and the index must not be recorded. It fails with
    /// `Conflict` before adding anything if another transaction has written
    /// a row of the table and not committed, or committed after this one:
    /// whether that row keeps its key isn't known yet.
    pub fn build_index(
        &self,
        table: &Arc<IndexedTable>,
        index: &Arc<Index>,
    ) -> Result<Option<Tuple>> {
        let running = self.running()?;
        let unique = index.metadata().kind().is_unique();
        if unique {
            self.check_heads_committed(table)?;
        }
        let watermark = self.watermark.get();
        let mut rows = table.heap.iter()?;
        while let Some(heads) = rows.next_batch_with_deleted()? {
            for (meta, head) in heads {
                let rid = head.rid().expect("rows read from a page carry their rid");
                let entries =
                    index_versions::row_entries(table, index, rid, watermark, &self.undo)?;
                // The one entry of a row whose newest version is committed
                // and live is that version's, and a later write retires it.
                // Every other entry here is one of a version a crash loses,
                // so the sweep that follows one must check it.
                let committed = !meta.is_deleted && meta.ts & TXN_UNCOMMITTED_BIT == 0;
                let lost = !committed || entries.len() > 1;
                for (key, locator) in entries {
                    // Redo-only: an index that is never recorded is never read.
                    {
                        let _entries = self.entry_lock.read();
                        index.insert_entry(&key, &locator, Logged::System)?;
                    }
                    if lost {
                        self.note_retired(&running, index, &key, &locator);
                    }
                    self.built.lock().push(TableEntry {
                        table: Arc::clone(table),
                        index: Arc::clone(index),
                        key,
                        locator,
                    });
                }
            }
        }
        if unique {
            return self.duplicate_key(table, index);
        }
        Ok(None)
    }

    /// The version of the tuple at `rid` this transaction sees, or `None` if
    /// there is none at its Tid. Fails with `Conflict` if an older
    /// transaction holds the tuple's lock.
    pub fn get(&self, heap: &TableHeap, schema: &Schema, rid: Rid) -> Result<Option<TableRow>> {
        let _running = self.running()?;
        heap.get_at(rid, self.tid, schema, &self.undo, self.reads())
    }

    /// The row this transaction sees that `locator`, from an entry of one of
    /// `table`'s indexes, leads to, with its rid: the row at the rid, or the
    /// one with the primary key. `None` if there is none. The row's key in
    /// the index is not checked; it may have changed since the entry was
    /// added. Fails as `get` does.
    pub fn row_at(
        &self,
        table: &IndexedTable,
        locator: &RowLocator,
    ) -> Result<Option<(Rid, Tuple)>> {
        let _running = self.running()?;
        let schema = &table.schema;
        let mut found = None;
        for rid in table.rids(locator)? {
            let row = table
                .heap
                .get_at(rid, self.tid, schema, &self.undo, self.reads())?;
            let Some((_, tuple)) = row else {
                continue;
            };
            // The primary key index holds old versions' rids too.
            if let RowLocator::PrimaryKey(pk) = locator {
                let primary_key = table.primary_key.as_ref().expect("checked by `rids`");
                if !index_versions::has_key(primary_key, schema, &tuple, pk)? {
                    continue;
                }
            }
            debug_assert!(found.is_none(), "two rows {locator:?} are visible");
            found = Some((rid, tuple));
        }
        Ok(found)
    }

    /// Scans `heap` as this transaction sees it. See `TableIterator`.
    pub fn scan(self: &Arc<Self>, heap: &TableHeap, schema: &Schema) -> Result<TransactionScan> {
        let _running = self.running()?;
        Ok(TransactionScan {
            txn: Arc::clone(self),
            iter: heap.iter()?,
            schema: schema.clone(),
        })
    }

    /// Commits or rolls back every write, runs the `on_end` hooks, and sets
    /// the state to `outcome`. Returns the garbage: the tuples left deleted
    /// (those deleted by a commit, and those inserted by an abort), the
    /// entries retired by a commit or found already there by an abort, and
    /// either way the entries an index build added. The manager calls this
    /// before ending the Tid. Fails only if the transaction has ended.
    pub(crate) fn finish(&self, outcome: Outcome) -> Result<Garbage> {
        let mut state = self.state.write();
        let log = match mem::replace(&mut *state, State::Ended(outcome)) {
            State::Running(log) => log,
            ended => {
                *state = ended;
                return Err(StorageError::TransactionNotRunning(self.tid));
            }
        };
        // Past `Commit` or `Abort`, unwinding would leave the transaction
        // half ended, its tuples still locked.
        let _ending = NoUnwind("ending a transaction");
        let mut garbage = Garbage::default();
        let write_set = mem::take(&mut *self.write_set.lock());
        let released = mem::take(&mut *self.released.lock());
        let committed = match outcome {
            Outcome::Committed => self.commit_writes(log, write_set, &mut garbage),
            Outcome::Aborted => {
                self.roll_back_writes(log, write_set, &mut garbage);
                None
            }
        };
        let hooks = mem::take(&mut *self.on_end.lock());
        hooks.into_iter().rev().for_each(|hook| hook(outcome));
        if let Some(log) = committed {
            match released.is_empty() {
                true => log.end(),
                false => garbage.deferred.push(free_released(log, released)),
            }
        }
        Ok(garbage)
    }

    /// Logs `Commit`, then stamps the tuples in `write_set`, in page order.
    /// Returns the committed log, or `None` for a transaction without
    /// records, which logs no `Commit` and no `End` either.
    fn commit_writes(
        &self,
        log: TxnLog<txn_log::Running>,
        write_set: HashMap<PageId, TableWrites, IntKeys>,
        garbage: &mut Garbage,
    ) -> Option<TxnLog<txn_log::Committed>> {
        self.found.lock().clear();
        // Before the `Commit`, which makes them durable.
        log.retired(&mem::take(&mut *self.noted.lock()).entries);
        garbage.entries.append(&mut self.retired.lock());
        garbage.built.append(&mut self.built.lock());
        let Some(log) = log.commit() else {
            debug_assert!(write_set.is_empty(), "writes that logged nothing");
            return None;
        };
        for table in write_set.into_values() {
            let mut writes: Vec<_> = table.rids.into_iter().collect();
            writes.sort_unstable_by_key(|&(rid, _)| rid);
            let deleted = |rid| garbage.tuples.push((Arc::clone(&table.heap), rid));
            if let Err(e) = txn_log::stamp(&log, &writes, deleted) {
                fatal(format_args!(
                    "cannot stamp the commit of transaction {}: {e}",
                    self.tid
                ));
            }
        }
        Some(log)
    }

    /// Takes back every write the log holds, including the index entries
    /// added. The ones found already there may still be needed by others,
    /// so they become garbage, as do an index build's, unless they are in
    /// storage this transaction made, which undo frees whole.
    fn roll_back_writes(
        &self,
        log: TxnLog<txn_log::Running>,
        write_set: HashMap<PageId, TableWrites, IntKeys>,
        garbage: &mut Garbage,
    ) {
        let made = mem::take(&mut *self.made.lock());
        let freed = |heap: &TableHeap| made.contains(&heap.first_page_id());
        let found = mem::take(&mut *self.found.lock());
        garbage
            .entries
            .extend(found.into_iter().filter(|entry| !freed(&entry.table.heap)));
        let built = mem::take(&mut *self.built.lock());
        garbage.built.extend(
            built
                .into_iter()
                .filter(|entry| !made.contains(&header_page_id(&entry.index))),
        );
        self.retired.lock().clear();
        // Nothing this transaction retired is garbage: the rollback below
        // puts back the versions that needed those entries. The ones
        // already logged cost the next sweep after a crash a lookup each.
        *self.noted.lock() = Noted::default();
        let inserted: HashSet<Rid, IntKeys> = match undo::rollback(log) {
            Ok(inserted) => inserted.into_iter().collect(),
            Err(e) => fatal(format_args!(
                "cannot roll back transaction {}: {e}",
                self.tid
            )),
        };
        for table in write_set.into_values().filter(|table| !freed(&table.heap)) {
            let tuples = table.rids.into_keys().filter(|rid| inserted.contains(rid));
            garbage
                .tuples
                .extend(tuples.map(|rid| (Arc::clone(&table.heap), rid)));
        }
    }

    pub(crate) fn undo_log(&self) -> &Arc<UndoLog> {
        &self.undo
    }

    /// The transaction's log, holding the state shared, failing if the
    /// transaction has ended.
    fn running(&self) -> Result<MappedRwLockReadGuard<'_, TxnLog<txn_log::Running>>> {
        let running = RwLockReadGuard::try_map(self.state.read(), |state| match state {
            State::Running(log) => Some(log),
            State::Ended(_) => None,
        });
        running.map_err(|_| StorageError::TransactionNotRunning(self.tid))
    }

    /// Where this transaction's reads are recorded: nowhere once it is the
    /// oldest running transaction. Only an older writer could conflict with
    /// its reads, and Tids only grow, so none is running or will begin.
    fn reads(&self) -> Option<&ReadTimestamps> {
        if !self.oldest.load(Ordering::Relaxed) {
            if self.watermark.get() != self.tid {
                return Some(&self.read_ts);
            }
            self.oldest.store(true, Ordering::Relaxed);
        }
        None
    }

    /// The `ts` this transaction writes versions at: its Tid, locked.
    fn write_ts(&self) -> u64 {
        self.tid | TXN_UNCOMMITTED_BIT
    }

    /// Inserts `tuple` locked, logged as `log`'s, and records it.
    fn insert_locked(
        &self,
        log: &TxnLog<txn_log::Running>,
        heap: &Arc<TableHeap>,
        schema: &Schema,
        tuple: &Tuple,
    ) -> Result<Rid> {
        let mut has_nulls = false;
        for idx in 0..schema.len() {
            has_nulls |= tuple.is_null(schema, idx)?;
        }
        let meta = TupleMeta {
            has_nulls,
            ..TupleMeta::new(self.write_ts())
        };
        let rid = heap.insert(Logged::Txn(log), &meta, tuple)?;
        self.record_write(heap, rid, Some(tuple.len()));
        Ok(rid)
    }

    /// Fails with `Conflict` if the head of any row of `table` was written
    /// by a transaction that hasn't committed, or committed after this one.
    /// The caller holds `running`.
    fn check_heads_committed(&self, table: &IndexedTable) -> Result<()> {
        let mut rows = table.heap.iter()?;
        while let Some(heads) = rows.next_batch_with_deleted()? {
            for (meta, head) in heads {
                // Locked heads have the uncommitted bit set, so are above too.
                if meta.ts > self.tid {
                    return Err(StorageError::Conflict {
                        rid: head.rid().expect("rows read from a page carry their rid"),
                        other: meta.ts & !TXN_UNCOMMITTED_BIT,
                    });
                }
            }
        }
        Ok(())
    }

    /// A key that two rows have in `index`, a unique index of `table` that
    /// `build_index` has just filled. Every head is committed before this
    /// transaction (`check_heads_committed`), and writes wait for the build,
    /// so each row's head is the version that counts. The caller holds
    /// `running`.
    fn duplicate_key(&self, table: &IndexedTable, index: &Index) -> Result<Option<Tuple>> {
        let metadata = index.metadata();
        let mut rows = table.heap.iter()?;
        while let Some(heads) = rows.next_batch_with_deleted()? {
            for (meta, head) in heads {
                let rid = head.rid().expect("rows read from a page carry their rid");
                debug_assert!(meta.ts <= self.tid, "a write landed during the build");
                if meta.is_deleted {
                    continue;
                }
                let key =
                    head.to_key(&table.schema, metadata.key_schema(), metadata.key_attrs())?;
                if index_versions::must_be_free(index, &key)?
                    && !self.key_is_free(table, index, &key, rid)?
                {
                    return Ok(Some(key));
                }
            }
        }
        Ok(None)
    }

    /// Whether `key`, which this transaction has just added to the unique
    /// `index` for its row at `rid`, is free: no other row the key leads to
    /// has it. See `index_versions` for the rule. The caller holds
    /// `running`.
    fn key_is_free(
        &self,
        table: &IndexedTable,
        index: &Index,
        key: &Tuple,
        rid: Rid,
    ) -> Result<bool> {
        let mut holders = Vec::new();
        index.scan_key(key, &mut holders)?;
        if index.metadata().locator() == LocatorKind::Rid {
            for locator in &holders {
                let other = locator.as_rid().expect("checked the locator kind");
                if other != rid && self.has_key_at(table, index, key, other)? {
                    return Ok(false);
                }
            }
            return Ok(true);
        }
        // The rows behind each primary key, all in one buffer: a row found
        // twice, after its primary key changed, is only checked twice.
        let primary_key = table.primary_key_index();
        let mut found = Vec::new();
        for locator in &holders {
            let RowLocator::PrimaryKey(pk) = locator else {
                unreachable!("checked the locator kind");
            };
            primary_key.scan_key(pk, &mut found)?;
        }
        for locator in &found {
            let other = locator.as_rid().expect("the primary key index stores rids");
            // By rid: a holder storing another primary key can lead back to
            // `rid`, when this transaction changed the row's primary key.
            if other != rid && self.has_key_at(table, index, key, other)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Whether the row at `other` has `key` in `index` as this transaction
    /// sees it, for `key_is_free`. Fails with `Conflict` if another
    /// transaction's newer or uncommitted version there has it.
    fn has_key_at(
        &self,
        table: &IndexedTable,
        index: &Index,
        key: &Tuple,
        other: Rid,
    ) -> Result<bool> {
        let schema = &table.schema;
        let versions = table
            .heap
            .versions_since(other, self.tid, schema, &self.undo)?;
        for (meta, version) in versions {
            let by_another = meta.ts > self.tid && meta.ts != self.write_ts();
            if by_another
                && !meta.is_deleted
                && index_versions::has_key(index, schema, &version, key)?
            {
                return Err(StorageError::Conflict {
                    rid: other,
                    other: meta.ts & !TXN_UNCOMMITTED_BIT,
                });
            }
        }
        let visible = table
            .heap
            .get_at(other, self.tid, schema, &self.undo, self.reads())?;
        Ok(match visible {
            Some((_, version)) => index_versions::has_key(index, schema, &version, key)?,
            None => false,
        })
    }

    /// Records a write to the tuple at `rid`, which gave it a payload of
    /// `keep_len` bytes unpadded, or left its payload alone.
    fn record_write(&self, heap: &Arc<TableHeap>, rid: Rid, keep_len: Option<usize>) {
        let mut write_set = self.write_set.lock();
        let table = write_set
            .entry(heap.first_page_id())
            .or_insert_with(|| TableWrites {
                heap: Arc::clone(heap),
                rids: HashMap::default(),
            });
        let kept = table.rids.entry(rid).or_insert(keep_len);
        *kept = keep_len.or(*kept);
    }
}

/// The end of a commit that truncated or dropped, for once no reader needs
/// the storage it released: frees that storage, then logs `End`. If freeing
/// fails, the pages stay until recovery frees them.
fn free_released(
    log: TxnLog<txn_log::Committed>,
    released: Vec<Released>,
) -> Box<dyn FnOnce() + Send> {
    Box::new(move || {
        for storage in &released {
            // Recovery frees it instead. Returning would leave the frees
            // out of commit order, which recovery's stamping relies on.
            if let Err(e) = storage.free(&log) {
                fatal(format_args!(
                    "cannot free the storage transaction {} released: {e}",
                    log.tid()
                ));
            }
        }
        log.end();
    })
}

fn header_page_id(index: &Index) -> PageId {
    let Index::BtreeIndex(btree) = index;
    btree.tree().header_page_id()
}

impl Drop for Transaction {
    fn drop(&mut self) {
        if cfg!(debug_assertions)
            && !thread::panicking()
            && matches!(self.state.get_mut(), State::Running(_))
        {
            panic!(
                "transaction {} was dropped while running; commit or abort it",
                self.tid
            );
        }
    }
}

/// A scan of a table as a transaction sees it, page by page.
pub struct TransactionScan {
    txn: Arc<Transaction>,
    iter: TableIterator,
    schema: Schema,
}

impl TransactionScan {
    /// The rows of the next page that has any visible to the transaction,
    /// or `None` once the scan is done. Fails with `Conflict` as
    /// `Transaction::get` does.
    pub fn next_batch(&mut self) -> Result<Option<Vec<TableRow>>> {
        let _running = self.txn.running()?;
        self.iter
            .next_batch_at(self.txn.tid, &self.schema, &self.txn.undo, self.txn.reads())
    }

    /// [`next_batch`](Self::next_batch) into `rows`, reusing its tuples'
    /// buffers. Returns `false`, leaving it empty, once the scan is done.
    pub fn next_batch_into(&mut self, rows: &mut Vec<TableRow>) -> Result<bool> {
        let _running = self.txn.running()?;
        self.iter.next_batch_at_into(
            self.txn.tid,
            &self.schema,
            &self.txn.undo,
            self.txn.reads(),
            rows,
        )
    }
}
