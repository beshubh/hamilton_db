//! The state that tells the startup sweep where to look (`storage::sweep`),
//! rule by rule: a write that leaves a deleted tuple flags its page, only
//! the reclaim of the last deleted tuple on a page takes the flag off, a
//! checkpoint saves the state, a flag cleared after the last checkpoint
//! reads as set again after a crash that lost the reclaim, redo flags what
//! the log holds past the checkpoint and keeps the versions its writes
//! replaced, and a retired index entry stays recorded until it leaves its
//! tree.

#[path = "util/crash_fs.rs"]
mod crash_fs;

use std::sync::Arc;

use common::{Column, DataType, IndexKind, PageId, Rid, Schema, Tuple, Value};
use crash_fs::{CrashFs, Lost};
use storage::Storage;
use storage::buffer::buffer_pool_manager::BufferPoolManager;
use storage::buffer::traced_buffer_pool_manager::PageAccess;
use storage::concurrency::index_versions::IndexedTable;
use storage::concurrency::transaction_manager::TransactionManager;
use storage::index::btree_index::BtreeIndex;
use storage::index::{Index, IndexMetadata, IndexTrait, LocatorKind, RowLocator};
use storage::sweep::{Candidate, SweepScope};
use storage::table::table_heap::{self, TableHeap};
use storage::table::table_page::TupleMeta;
use storage::wal::{Logged, SEGMENT_SIZE};
use tempfile::TempDir;

const DB: &str = "/db/test.db";

fn schema() -> Schema {
    Schema::new(vec![
        Column::new("id", DataType::Int, false),
        Column::new("name", DataType::Varchar(32), true),
    ])
}

fn row(id: i32, name: &str) -> Tuple {
    Tuple::encode(&schema(), &[Value::Int(id), Value::from(name)]).unwrap()
}

fn name_key(name: &str) -> Tuple {
    let keys = Schema::new(vec![schema().columns()[1].clone()]);
    Tuple::encode(&keys, &[Value::from(name)]).unwrap()
}

fn open(fs: &CrashFs) -> Storage {
    storage::open_with(Arc::new(fs.clone()), DB, 16, None, SEGMENT_SIZE)
        .unwrap_or_else(|e| panic!("recovery failed: {e}"))
}

fn scope(storage: &Storage) -> SweepScope {
    storage.bpm.sweep().scope()
}

/// The pages the state flags.
fn flagged(storage: &Storage) -> Vec<PageId> {
    storage.bpm.sweep().work().pages
}

/// Writes a row and leaves it deleted at `ts`, as a committed delete does,
/// without any transaction.
fn insert_deleted(heap: &TableHeap, id: i32, deleted: bool) -> Rid {
    let mut meta = TupleMeta::new(1);
    let rid = heap
        .insert(Logged::System, &meta, &row(id, "a row"))
        .unwrap();
    if deleted {
        meta.is_deleted = true;
        heap.update_meta(rid, &meta).unwrap();
    }
    rid
}

/// A page keeps its flag while it holds a deleted tuple that nothing has
/// reclaimed, and loses it with the last of them.
#[test]
fn only_the_reclaim_of_the_last_deleted_tuple_unflags_a_page() {
    let dir = TempDir::new().unwrap();
    let bpm = storage::open(dir.path().join("test.db"), 8).unwrap().bpm;
    let heap = TableHeap::create(Arc::clone(&bpm)).unwrap();
    let live = insert_deleted(&heap, 1, false);
    assert!(
        bpm.sweep().work().pages.is_empty(),
        "an insert flagged a page"
    );

    let first = insert_deleted(&heap, 2, true);
    let second = insert_deleted(&heap, 3, true);
    assert_eq!(first.page_id, live.page_id, "the rows share a page");
    assert_eq!(bpm.sweep().work().pages, [live.page_id]);

    assert!(table_heap::reclaim_at(&bpm, first, 2).unwrap());
    assert_eq!(
        bpm.sweep().work().pages,
        [live.page_id],
        "unflagged with a deleted tuple left"
    );
    assert!(table_heap::reclaim_at(&bpm, second, 2).unwrap());
    assert!(bpm.sweep().work().pages.is_empty(), "still flagged");
}

/// A checkpoint saves the flags, and the open after a crash takes them back.
#[test]
fn a_checkpoint_saves_the_flagged_pages() {
    let fs = CrashFs::new();
    let storage = open(&fs);
    let heap = TableHeap::create(Arc::clone(&storage.bpm)).unwrap();
    let rid = insert_deleted(&heap, 1, true);
    storage.bpm.checkpoint().unwrap();
    let image = fs.crash_after(fs.num_events(), Lost::Everything);
    drop((heap, storage));

    let storage = open(&image);
    assert_eq!(flagged(&storage), [rid.page_id]);
    assert!(!scope(&storage).full);
}

/// A flag the last checkpoint saved stays set after a crash that lost the
/// reclaim that cleared it, because only a checkpoint saves it cleared.
#[test]
fn a_flag_cleared_after_the_last_checkpoint_reads_as_set_again() {
    let fs = CrashFs::new();
    let storage = open(&fs);
    let heap = TableHeap::create(Arc::clone(&storage.bpm)).unwrap();
    let rid = insert_deleted(&heap, 1, true);
    storage.bpm.checkpoint().unwrap();
    // Logged, not synced: the crash below loses it, so the tuple is still
    // there to reclaim and the page must still read as flagged.
    assert!(table_heap::reclaim_at(&storage.bpm, rid, 2).unwrap());
    assert!(flagged(&storage).is_empty(), "the reclaim left the flag on");
    let image = fs.crash_after(fs.num_events(), Lost::Everything);
    let first = heap.first_page_id();
    drop((heap, storage));

    let storage = open(&image);
    let heap = TableHeap::open(Arc::clone(&storage.bpm), first).unwrap();
    assert!(heap.get(rid).unwrap().0.is_deleted, "the reclaim survived");
    assert_eq!(flagged(&storage), [rid.page_id]);
}

/// A delete logged after the last checkpoint is flagged by redo, which
/// applies it to the page anyway.
#[test]
fn redo_flags_the_pages_of_the_deletes_it_replays() {
    let fs = CrashFs::new();
    let storage = open(&fs);
    let heap = TableHeap::create(Arc::clone(&storage.bpm)).unwrap();
    let rid = insert_deleted(&heap, 1, false);
    storage.bpm.checkpoint().unwrap();
    assert!(flagged(&storage).is_empty(), "nothing to sweep yet");

    let mut meta = TupleMeta::new(1);
    meta.is_deleted = true;
    heap.update_meta(rid, &meta).unwrap();
    storage.bpm.log().flush_all().unwrap();
    let image = fs.crash_after(fs.num_events(), Lost::Everything);
    drop((heap, storage));

    let storage = open(&image);
    assert_eq!(flagged(&storage), [rid.page_id]);
}

/// A table with a primary key index on `id` and a secondary one on `name`
/// that stores primary keys.
struct Indexed {
    storage: Storage,
    tm: TransactionManager,
    table: Arc<IndexedTable>,
    pkey: Arc<Index>,
    by_name: Arc<Index>,
}

fn indexed(fs: &CrashFs) -> Indexed {
    let storage = open(fs);
    let bpm = &storage.bpm;
    let pkey = new_index(bpm, "t_pkey", 0, IndexKind::PrimaryKey, LocatorKind::Rid);
    let by_name = new_index(bpm, "t_name", 1, IndexKind::Plain, LocatorKind::PrimaryKey);
    let heap = Arc::new(TableHeap::create(Arc::clone(bpm)).unwrap());
    let table = Arc::new(IndexedTable::new(heap, schema(), Some(Arc::clone(&pkey))));
    let tm = TransactionManager::new(Arc::clone(bpm));
    Indexed {
        storage,
        tm,
        table,
        pkey,
        by_name,
    }
}

fn new_index(
    bpm: &Arc<BufferPoolManager>,
    name: &str,
    column: usize,
    kind: IndexKind,
    locator: LocatorKind,
) -> Arc<Index> {
    let keys = Schema::new(vec![schema().columns()[column].clone()]);
    let metadata = IndexMetadata::new(name, "t", vec![column], Arc::new(keys), kind, locator);
    let index = BtreeIndex::new(metadata, bpm.new_page(), Arc::clone(bpm)).unwrap();
    Arc::new(Index::from(index))
}

/// A retired entry is recorded for the next sweep from the moment its
/// writer retires it until it really leaves the tree. Garbage collection
/// deciding to keep it does not take it off the list: what keeps it is an
/// older version, which a crash loses.
#[test]
fn a_retired_entry_stays_recorded_until_it_leaves_its_tree() {
    let db = indexed(&CrashFs::new());
    let (key, pk) = (
        name_key("a row"),
        Tuple::encode(&id_schema(), &[Value::Int(1)]).unwrap(),
    );
    let locator = RowLocator::PrimaryKey(pk.clone());
    let txn = db.tm.begin();
    let rid = txn
        .insert(&db.table.heap, &schema(), &row(1, "a row"))
        .unwrap();
    txn.insert_entry(&db.table, &db.pkey, &pk, &RowLocator::Rid(rid), rid)
        .unwrap();
    txn.insert_entry(&db.table, &db.by_name, &key, &locator, rid)
        .unwrap();
    db.tm.commit(&txn).unwrap();
    assert_eq!(scope(&db.storage).entries, 0);

    let txn = db.tm.begin();
    txn.retire_entry(&db.table, &db.by_name, &key, &locator)
        .unwrap();
    db.tm.commit(&txn).unwrap();
    assert_eq!(scope(&db.storage).entries, 1, "retiring recorded nothing");

    // The row still has the key, so a pass keeps the entry, and a crash
    // from here would still need it checked.
    let kept = db
        .tm
        .sweep_entry(&db.table, &db.by_name, &key, &locator)
        .unwrap();
    assert!(!kept, "removed an entry a live row needs");
    assert_eq!(scope(&db.storage).entries, 1, "keeping it lost it");

    assert!(db.by_name.delete_entry(&key, &locator).unwrap());
    assert_eq!(scope(&db.storage).entries, 0, "the entry is gone");
}

fn id_schema() -> Schema {
    Schema::new(vec![schema().columns()[0].clone()])
}

/// A checkpoint saves the retired entries, and the open after a crash takes
/// them back, so the entries retired before it are swept without reading
/// the index.
#[test]
fn a_checkpoint_saves_the_retired_entries() {
    let fs = CrashFs::new();
    let db = indexed(&fs);
    let (key, pk) = (
        name_key("a row"),
        Tuple::encode(&id_schema(), &[Value::Int(1)]).unwrap(),
    );
    let locator = RowLocator::PrimaryKey(pk.clone());
    let txn = db.tm.begin();
    let rid = txn
        .insert(&db.table.heap, &schema(), &row(1, "a row"))
        .unwrap();
    txn.insert_entry(&db.table, &db.pkey, &pk, &RowLocator::Rid(rid), rid)
        .unwrap();
    txn.insert_entry(&db.table, &db.by_name, &key, &locator, rid)
        .unwrap();
    txn.retire_entry(&db.table, &db.by_name, &key, &locator)
        .unwrap();
    db.tm.commit(&txn).unwrap();
    db.storage.bpm.checkpoint().unwrap();
    let image = fs.crash_after(fs.num_events(), Lost::Everything);
    drop(db);

    let storage = open(&image);
    let scope = scope(&storage);
    assert_eq!(scope.entries, 1, "{scope:?}");
    assert!(!scope.full, "{scope:?}");
}

/// An entry retired after the last checkpoint is in the log, so the open
/// after a crash finds it without reading the index: nothing else holds the
/// old key once the undo log is gone. A commit makes the record durable.
#[test]
fn the_log_names_the_entries_retired_since_the_last_checkpoint() {
    let fs = CrashFs::new();
    let db = indexed(&fs);
    let (key, pk) = (
        name_key("a row"),
        Tuple::encode(&id_schema(), &[Value::Int(1)]).unwrap(),
    );
    let locator = RowLocator::PrimaryKey(pk.clone());
    let txn = db.tm.begin();
    let rid = txn
        .insert(&db.table.heap, &schema(), &row(1, "a row"))
        .unwrap();
    txn.insert_entry(&db.table, &db.pkey, &pk, &RowLocator::Rid(rid), rid)
        .unwrap();
    txn.insert_entry(&db.table, &db.by_name, &key, &locator, rid)
        .unwrap();
    db.tm.commit(&txn).unwrap();
    // Everything up to here is in the saved state; what follows is only in
    // the log.
    db.storage.bpm.checkpoint().unwrap();
    let txn = db.tm.begin();
    txn.retire_entry(&db.table, &db.by_name, &key, &locator)
        .unwrap();
    db.tm.commit(&txn).unwrap();
    let image = fs.crash_after(fs.num_events(), Lost::Nothing);
    drop(db);

    let storage = open(&image);
    let work = storage.bpm.sweep().work();
    assert!(!work.full, "{work:?}");
    let named: Vec<&Candidate> = (work.entries.iter())
        .filter(|entry| entry.key == key.data())
        .collect();
    assert_eq!(named.len(), 1, "{work:?}");
    assert_eq!(named[0].locator.as_row_locator(), locator, "{work:?}");
}

/// The entries a transaction retires and then rolls back are no garbage, so
/// nothing has to be logged for them. Those already logged cost the sweep a
/// lookup each and nothing else.
#[test]
fn a_rollback_logs_none_of_the_entries_it_retired() {
    let fs = CrashFs::new();
    let db = indexed(&fs);
    let (key, pk) = (
        name_key("a row"),
        Tuple::encode(&id_schema(), &[Value::Int(1)]).unwrap(),
    );
    let locator = RowLocator::PrimaryKey(pk.clone());
    let txn = db.tm.begin();
    let rid = txn
        .insert(&db.table.heap, &schema(), &row(1, "a row"))
        .unwrap();
    txn.insert_entry(&db.table, &db.pkey, &pk, &RowLocator::Rid(rid), rid)
        .unwrap();
    txn.insert_entry(&db.table, &db.by_name, &key, &locator, rid)
        .unwrap();
    db.tm.commit(&txn).unwrap();
    db.storage.bpm.checkpoint().unwrap();
    let txn = db.tm.begin();
    txn.retire_entry(&db.table, &db.by_name, &key, &locator)
        .unwrap();
    db.tm.abort(&txn).unwrap();
    let image = fs.crash_after(fs.num_events(), Lost::Nothing);
    drop(db);

    let storage = open(&image);
    let work = storage.bpm.sweep().work();
    assert!(
        !work.entries.iter().any(|entry| entry.key == key.data()),
        "{work:?}"
    );
}

#[test]
fn when_full_is_set_flag_and_note_do_not_accumulate() {
    let fs = CrashFs::new();
    let db = indexed(&fs);
    let (key, pk) = (
        name_key("a row"),
        Tuple::encode(&id_schema(), &[Value::Int(1)]).unwrap(),
    );
    let locator = RowLocator::PrimaryKey(pk.clone());
    let txn = db.tm.begin();
    let rid = txn
        .insert(&db.table.heap, &schema(), &row(1, "a row"))
        .unwrap();
    txn.insert_entry(&db.table, &db.pkey, &pk, &RowLocator::Rid(rid), rid)
        .unwrap();
    txn.insert_entry(&db.table, &db.by_name, &key, &locator, rid)
        .unwrap();
    db.tm.commit(&txn).unwrap();

    db.storage.bpm.sweep().require_full();

    let txn = db.tm.begin();
    txn.delete(&db.table.heap, rid).unwrap();
    txn.retire_entry(&db.table, &db.by_name, &key, &locator)
        .unwrap();
    db.tm.commit(&txn).unwrap();

    let got = scope(&db.storage);
    assert!(got.full, "{got:?}");
    assert_eq!(
        got.pages, 0,
        "flagged pages accumulated while full: {got:?}"
    );
    assert_eq!(
        got.entries, 0,
        "retired entries accumulated while full: {got:?}"
    );
}

#[test]
fn sweep_entry_does_a_point_lookup_not_a_key_scan() {
    let fs = CrashFs::new();
    let db = indexed(&fs);
    let key = name_key("same");
    let txn = db.tm.begin();
    for id in 0..1500 {
        let pk = Tuple::encode(&id_schema(), &[Value::Int(id)]).unwrap();
        let rid = txn
            .insert(&db.table.heap, &schema(), &row(id, "same"))
            .unwrap();
        txn.insert_entry(&db.table, &db.pkey, &pk, &RowLocator::Rid(rid), rid)
            .unwrap();
        txn.insert_entry(
            &db.table,
            &db.by_name,
            &key,
            &RowLocator::PrimaryKey(pk),
            rid,
        )
        .unwrap();
    }
    db.tm.commit(&txn).unwrap();

    let Index::BtreeIndex(btree) = &*db.by_name;
    let total_pages = btree.tree().page_ids().unwrap().len();
    assert!(
        total_pages >= 10,
        "need a multi-leaf tree to distinguish point lookup from key scan, got {total_pages} pages"
    );

    let missing_pk = Tuple::encode(&id_schema(), &[Value::Int(999_999)]).unwrap();
    let missing_locator = RowLocator::PrimaryKey(missing_pk);
    let traced = btree.tree().bpm();
    traced.start_tracing();
    let removed = db
        .tm
        .sweep_entry(&db.table, &db.by_name, &key, &missing_locator)
        .unwrap();
    traced.stop_tracing();
    assert!(!removed);

    let reads = traced
        .take_trace()
        .into_iter()
        .filter(|access| matches!(access, PageAccess::Read(_)))
        .count();
    assert!(
        reads <= 5,
        "sweep_entry read {reads} of {total_pages} B+ tree pages for one lookup"
    );
}
