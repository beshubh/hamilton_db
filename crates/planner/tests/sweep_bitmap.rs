//! The startup sweep that looks only where the saved sweep state says
//! garbage can be (`Catalog::sweep`, `storage::sweep`), against the one that
//! reads every page and every index entry (`Catalog::sweep_all`).
//!
//! The first test is the proof: random workloads of inserts, deletes,
//! updates that change indexed keys and primary keys, rollbacks, DDL
//! including an aborted create and an index build, and transactions left
//! open, crashed at many points on `CrashFs`. After each crash the targeted
//! sweep must leave the database in the state the full sweep leaves it in,
//! and leave nothing a full sweep run after it would still find. The rest
//! check one rule each.

#[path = "../../storage/tests/util/crash_fs.rs"]
mod crash_fs;

use std::collections::BTreeMap;
use std::sync::Arc;

use catalog::header_page::{CATALOG_PAGE_ID, SystemTableRoots};
use catalog::{Catalog, SWEEP_BATCH, Swept};
use common::{Column, DataType, Rid, Schema, Value};
use crash_fs::{CrashFs, Lost, next};
use planner::{ExecutionEngine, Output};
use storage::Storage;
use storage::buffer::arc_replacer::AccessType;
use storage::index::Index;
use storage::sweep::SweepScope;
use storage::table::table_heap::TableHeap;
use storage::table::table_page::TablePage;
use storage::wal::SEGMENT_SIZE;
use storage::wal::checkpoint;

const DB: &str = "/db/test.db";

/// Few, so that pages reach the disk while the workload runs and the first
/// change to each after a checkpoint is logged whole.
const FRAMES: usize = 24;

struct Db {
    storage: Storage,
    engine: ExecutionEngine,
}

impl Db {
    fn open(fs: &CrashFs) -> Self {
        let storage = storage::open_with(Arc::new(fs.clone()), DB, FRAMES, None, SEGMENT_SIZE)
            .unwrap_or_else(|e| panic!("recovery failed: {e}"));
        let catalog = Arc::new(Catalog::open(Arc::clone(&storage.bpm)).unwrap());
        Self {
            storage,
            engine: ExecutionEngine::new(catalog),
        }
    }

    /// What the sweep is about to look at.
    fn scope(&self) -> SweepScope {
        self.storage.bpm.sweep().scope()
    }

    /// Sweeps as opening the database for the server does: only where the
    /// saved state says garbage is.
    fn sweep(&self) -> Swept {
        let catalog = self.engine.catalog();
        catalog
            .sweep(self.engine.transaction_manager(), SWEEP_BATCH)
            .unwrap()
    }

    /// Sweeps every page and every entry.
    fn sweep_all(&self) -> Swept {
        let catalog = self.engine.catalog();
        catalog
            .sweep_all(self.engine.transaction_manager(), SWEEP_BATCH)
            .unwrap()
    }

    fn ok(&mut self, sql: &str) -> Output {
        run(&mut self.engine, sql)
    }

    /// Runs `sql`, which may fail: a random workload collides with itself.
    fn try_ok(&mut self, sql: &str) {
        let _ = self.engine.execute_sql(sql);
    }

    fn close(self) {
        let catalog = Arc::clone(self.engine.catalog());
        let tm = self.engine.transaction_manager();
        let drained = tm.drain_garbage().unwrap();
        catalog.sweep_system(tm).unwrap();
        drop(self.engine);
        catalog.save_sequences().unwrap();
        match drained {
            true => self.storage.close_drained().unwrap(),
            false => self.storage.close().unwrap(),
        }
    }
}

fn run(session: &mut ExecutionEngine, sql: &str) -> Output {
    let mut outputs = session
        .execute_sql(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    outputs.pop().unwrap()
}

/// Everything about a database that a sweep can change: the rows each table
/// shows, the tuples every heap page holds, deleted ones included, and the
/// entries of every index.
#[derive(Debug, PartialEq, Eq)]
struct State {
    rows: BTreeMap<String, Vec<(Rid, Vec<u8>)>>,
    tuples: BTreeMap<String, Vec<(bool, usize)>>,
    entries: BTreeMap<String, Vec<String>>,
}

fn state(db: &Db) -> State {
    let catalog = db.engine.catalog();
    let mut rows = BTreeMap::new();
    let mut entries = BTreeMap::new();
    for table in catalog.tables() {
        rows.insert(table.name.clone(), visible(db, &table.name));
        for index in catalog.table_indexes(&table.name) {
            let Index::BtreeIndex(btree) = &*index.index;
            let held = btree.tree().begin().unwrap();
            let listed = held.map(|entry| format!("{:?}", entry.unwrap())).collect();
            entries.insert(index.name.clone(), listed);
        }
    }
    State {
        rows,
        tuples: heaps(db)
            .into_iter()
            .map(|(name, heap)| (name, tuples(db, &heap)))
            .collect(),
        entries,
    }
}

/// Checks that `got` is the state `want`, naming what differs rather than
/// printing both whole.
fn assert_same(got: &State, want: &State, at: &str) {
    let tables: Vec<&String> = got.rows.keys().collect();
    assert_eq!(tables, want.rows.keys().collect::<Vec<_>>(), "{at}: tables");
    for (name, want_rows) in &want.rows {
        let rows = &got.rows[name];
        let missing = want_rows.iter().filter(|row| !rows.contains(row)).count();
        let extra = rows.iter().filter(|row| !want_rows.contains(row)).count();
        assert_eq!(
            (missing, extra),
            (0, 0),
            "{at}: {name} shows {} rows, not {}",
            rows.len(),
            want_rows.len()
        );
    }
    for (name, want_tuples) in &want.tuples {
        let tuples = &got.tuples[name];
        assert_eq!(
            tuples.len(),
            want_tuples.len(),
            "{at}: {name} holds {} tuples, not {}",
            tuples.len(),
            want_tuples.len()
        );
        assert_eq!(tuples, want_tuples, "{at}: the tuples of {name}");
    }
    for (name, want_entries) in &want.entries {
        let entries = &got.entries[name];
        let extra: Vec<&String> = (entries.iter())
            .filter(|entry| !want_entries.contains(entry))
            .collect();
        let missing: Vec<&String> = (want_entries.iter())
            .filter(|entry| !entries.contains(entry))
            .collect();
        assert!(
            extra.is_empty() && missing.is_empty(),
            "{at}: {name} holds {} entries, not {}: {} too many, {} too few\nkept {extra:?}\nremoved {missing:?}",
            entries.len(),
            want_entries.len(),
            extra.len(),
            missing.len(),
        );
    }
}

/// The rows of `table` a new transaction sees, with their rids.
fn visible(db: &Db, table: &str) -> Vec<(Rid, Vec<u8>)> {
    let catalog = db.engine.catalog();
    let table = catalog.get_table(table).unwrap();
    let tm = db.engine.transaction_manager();
    let txn = tm.begin();
    let mut scan = txn.scan(&table.heap, &table.schema).unwrap();
    let mut rows = Vec::new();
    while let Some(batch) = scan.next_batch().unwrap() {
        let read = batch.into_iter();
        rows.extend(read.map(|(_, row)| (row.rid().unwrap(), row.data().to_vec())));
    }
    tm.commit(&txn).unwrap();
    rows.sort();
    rows
}

/// Every heap of the database, by name: the system tables and the tables.
fn heaps(db: &Db) -> Vec<(String, Arc<TableHeap>)> {
    let bpm = &db.storage.bpm;
    let roots = {
        let guard = bpm.checked_read_page(CATALOG_PAGE_ID, AccessType::Unknown);
        SystemTableRoots::read_from(guard.unwrap().get_data()).unwrap()
    };
    let system = [
        ("tables", roots.tables),
        ("columns", roots.columns),
        ("indexes", roots.indexes),
        ("index_columns", roots.index_columns),
    ];
    let mut heaps: Vec<_> = system
        .into_iter()
        .map(|(name, first)| {
            let heap = TableHeap::open(Arc::clone(bpm), first).unwrap();
            (name.to_owned(), Arc::new(heap))
        })
        .collect();
    let tables = db.engine.catalog().tables().into_iter();
    heaps.extend(tables.map(|table| (table.name.clone(), Arc::clone(&table.heap))));
    heaps
}

/// The tuples on the pages of `heap`, deleted ones too, as their meta and
/// payload length. A reclaimed tuple is not one of them.
fn tuples(db: &Db, heap: &TableHeap) -> Vec<(bool, usize)> {
    let mut tuples = Vec::new();
    for page_id in heap.page_ids().unwrap() {
        let guard = db
            .storage
            .bpm
            .checked_read_page(page_id, AccessType::Unknown);
        let guard = guard.unwrap();
        let page = TablePage::new(guard.get_data()).unwrap();
        let read = page.iter();
        tuples.extend(read.map(|(_, meta, payload)| (meta.is_deleted, payload.len())));
    }
    tuples
}

/// A database with three tables of different index shapes: `t`, whose
/// secondary index stores primary keys, `log`, which has no primary key so
/// its index stores rids, and `m`, which has a unique index and a composite
/// one.
fn with_tables(fs: &CrashFs) -> Db {
    let mut db = Db::open(fs);
    db.ok("CREATE TABLE t (id INT PRIMARY KEY, k INT, pad VARCHAR(200))");
    db.ok("CREATE INDEX t_k ON t (k)");
    db.ok("CREATE TABLE log (n INT, note VARCHAR(32))");
    db.ok("CREATE INDEX log_n ON log (n)");
    db.ok("CREATE TABLE m (id INT PRIMARY KEY, a INT, b INT)");
    db.ok("CREATE UNIQUE INDEX m_a ON m (a)");
    db.ok("CREATE INDEX m_ab ON m (a, b)");
    for id in 0..40 {
        db.ok(&format!(
            "INSERT INTO t VALUES ({id}, {}, 'row {id}')",
            id % 7
        ));
        db.ok(&format!(
            "INSERT INTO log VALUES ({}, 'note {id}')",
            id % 11
        ));
        db.ok(&format!("INSERT INTO m VALUES ({id}, {id}, {})", id % 5));
    }
    db
}

/// Runs statements the seed picks: every kind of change that leaves garbage.
/// Returns the database with an older transaction and a loser still open, so
/// that the crash leaves garbage no queue holds.
fn workload(db: &mut Db, seed: u64) -> (ExecutionEngine, ExecutionEngine) {
    let mut state = seed;
    let mut older = db.engine.session();
    // Holds the watermark back, so nothing below it is collected.
    run(&mut older, "BEGIN");
    for round in 0..24 {
        let pick = next(&mut state) % 11;
        let n = (next(&mut state) % 40) as i32;
        match pick {
            0 => db.try_ok(&format!("DELETE FROM t WHERE id = {n}")),
            1 => db.try_ok(&format!("DELETE FROM log WHERE n = {}", n % 11)),
            2 => db.try_ok(&format!("UPDATE t SET k = k + 100 WHERE id = {n}")),
            3 => db.try_ok(&format!("UPDATE t SET pad = 'again {n}' WHERE id = {n}")),
            4 => db.try_ok(&format!("UPDATE t SET id = id + 1000 WHERE id = {n}")),
            5 => db.try_ok(&format!("UPDATE m SET a = a + 1000 WHERE id = {n}")),
            6 => db.try_ok(&format!("UPDATE m SET b = b + 1 WHERE id = {n}")),
            7 => db.try_ok(&format!("DELETE FROM m WHERE id = {n}")),
            8 => {
                db.try_ok("BEGIN");
                db.try_ok(&format!(
                    "INSERT INTO t VALUES ({}, {n}, 'rolled back')",
                    2000 + round
                ));
                db.try_ok(&format!("DELETE FROM log WHERE n = {}", n % 11));
                db.try_ok("ROLLBACK");
            }
            9 => {
                db.try_ok(&format!(
                    "INSERT INTO log VALUES ({}, 'added {round}')",
                    n % 11
                ));
                db.try_ok(&format!(
                    "INSERT INTO t VALUES ({}, {n}, 'x')",
                    3000 + round
                ));
            }
            _ => abort_a_create(db),
        }
        // Checkpoints save the state, so the crash below finds some of its
        // garbage saved and the rest only in the log past the checkpoint.
        match round {
            8 => checkpoint::fuzzy(&db.storage.bpm).unwrap(),
            16 => db.storage.bpm.checkpoint().unwrap(),
            _ => {}
        }
    }
    // An index built while an older transaction runs retires every entry of
    // a version that transaction may still see.
    db.try_ok("CREATE INDEX t_pad ON t (pad)");
    db.try_ok("DROP INDEX t_pad");
    db.try_ok("CREATE INDEX log_note ON log (note)");
    let mut loser = db.engine.session();
    run(&mut loser, "BEGIN");
    run(&mut loser, "INSERT INTO t VALUES (9001, 1, 'loser')");
    run(&mut loser, "DELETE FROM log WHERE n = 3");
    run(&mut loser, "UPDATE m SET a = a + 5000 WHERE id = 7");
    db.storage.bpm.log().flush_all().unwrap();
    (older, loser)
}

/// Rolls back a create, which leaves its catalog rows deleted where no
/// queue ever holds them.
fn abort_a_create(db: &Db) {
    let (catalog, tm) = (db.engine.catalog(), db.engine.transaction_manager());
    let schema = Schema::new(vec![Column::new("id", DataType::Int, false)]);
    let txn = tm.begin();
    let made = catalog.create_table_with_constraints(&txn, "gone", schema, &["id"], &["id"], &[]);
    if made.is_ok() {
        tm.abort(&txn).unwrap();
    } else {
        let _ = tm.abort(&txn);
    }
}

/// The targeted sweep collects exactly what the full one does, after a
/// crash at any point of a random workload, and leaves nothing a full sweep
/// after it still finds.
#[test]
fn the_targeted_sweep_collects_what_a_full_sweep_does() {
    let (mut targeted, mut crashes, mut saved) = (0, 0, 0);
    for seed in 1..=12u64 {
        let fs = CrashFs::new();
        let mut db = with_tables(&fs);
        let start = fs.num_events();
        let (older, loser) = workload(&mut db, seed);
        let end = fs.num_events();
        assert!(end - start > 20, "the workload wrote {} times", end - start);
        drop((loser, older, db));

        let step = ((end - start) / 7).max(1);
        let mut cuts: Vec<usize> = (start..=end).step_by(step).collect();
        cuts.push(end);
        for cut in cuts {
            for lost in [Lost::Nothing, Lost::Everything, Lost::Some(seed)] {
                let at = format!("seed {seed}, crash after event {cut}, losing {lost:?}");
                let image = fs.crash_after(cut, lost);

                let full = Db::open(&image.crash_now());
                let swept_all = full.sweep_all();
                let want = state(&full);
                drop(full);

                let db = Db::open(&image.crash_now());
                let scope = db.scope();
                let swept = db.sweep();
                assert_same(&state(&db), &want, at.as_str());
                assert_eq!(swept, swept_all, "{at}: what each sweep collected");
                assert_eq!(
                    db.sweep_all(),
                    Swept::default(),
                    "{at}: left for a full sweep"
                );
                assert_same(&state(&db), &want, &format!("{at}: after a full sweep too"));
                crashes += 1;
                if !scope.full {
                    targeted += 1;
                }
                if scope.entries > 0 {
                    saved += 1;
                }
            }
        }
    }
    assert!(crashes >= 250, "only {crashes} crash points");
    assert_eq!(targeted, crashes, "sweeps that read the whole database");
    assert!(saved > 50, "only {saved} sweeps read a saved entry");
}

/// A sweep that reads the pages its state names must read fewer than all of
/// them, or none of this is worth having.
#[test]
fn the_sweep_reads_few_of_the_databases_pages() {
    let fs = CrashFs::new();
    let mut db = with_tables(&fs);
    let (older, loser) = workload(&mut db, 42);
    let image = fs.crash_now();
    drop((loser, older, db));

    let db = Db::open(&image);
    // Recovery's checkpoint has written every page, so this counts them all.
    let pages = db.storage.bpm.disk_manager().next_page_id();
    let scope = db.scope();
    assert!(!scope.full, "{scope:?}");
    assert!(scope.pages > 0, "{scope:?}");
    assert!(
        (scope.pages as i32) * 3 < pages,
        "{} of {pages} pages flagged",
        scope.pages
    );
    assert_ne!(db.sweep(), Swept::default());
    assert_eq!(db.sweep_all(), Swept::default(), "left for a full sweep");
}

/// A database whose last checkpoint saved no sweep state, as one written
/// before any of this was kept, is swept whole instead of not at all.
#[test]
fn a_database_with_no_saved_state_is_swept_whole() {
    let fs = CrashFs::new();
    let mut db = with_tables(&fs);
    let (older, loser) = workload(&mut db, 11);
    let image = fs.crash_now();
    drop((loser, older, db));

    let full = Db::open(&image.crash_now());
    full.sweep_all();
    let want = state(&full);
    drop(full);

    let db = Db::open(&image);
    db.storage.bpm.sweep().require_full();
    assert!(db.scope().full);
    db.sweep();
    assert_eq!(state(&db), want);
    assert_eq!(db.sweep_all(), Swept::default(), "left for a full sweep");
    // The sweep that honoured it leaves nothing that needs another.
    assert!(!db.scope().full);
}

/// A clean shutdown collects the garbage itself and the next open finds
/// nothing to sweep, with or without the state.
#[test]
fn a_clean_shutdown_leaves_an_empty_state() {
    let fs = CrashFs::new();
    let mut db = with_tables(&fs);
    let (older, loser) = workload(&mut db, 7);
    // Dropping a session rolls back the block it has open.
    drop((loser, older));
    db.close();

    let db = Db::open(&fs);
    assert!(db.storage.shutdown_was_clean());
    let scope = db.scope();
    assert_eq!(scope, SweepScope::default(), "{scope:?}");
    assert_eq!(db.sweep(), Swept::default());
    assert_eq!(db.sweep_all(), Swept::default());
}

/// A row the sweep gave back takes a new row's bytes, so the space really
/// is free.
#[test]
fn the_space_a_targeted_sweep_frees_takes_new_rows() {
    let fs = CrashFs::new();
    let mut db = with_tables(&fs);
    let mut older = db.engine.session();
    run(&mut older, "BEGIN");
    db.ok("DELETE FROM t WHERE id < 30");
    let image = fs.crash_now();
    drop((older, db));

    let mut db = Db::open(&image);
    let heap = Arc::clone(&db.engine.catalog().get_table("t").unwrap().heap);
    let pages = heap.page_ids().unwrap().len();
    assert_eq!(db.sweep().tuples, 30);
    for id in 100..130 {
        db.ok(&format!("INSERT INTO t VALUES ({id}, 1, 'new')"));
    }
    assert_eq!(heap.page_ids().unwrap().len(), pages, "the heap grew");
    assert_eq!(
        rows(&mut db, "SELECT count(*) FROM t"),
        [[Value::BigInt(40)]]
    );
}

#[test]
fn a_targeted_sweep_clears_the_sweep_state() {
    let fs = CrashFs::new();
    let mut db = with_tables(&fs);
    let (older, loser) = workload(&mut db, 7);
    let image = fs.crash_now();
    drop((loser, older, db));

    let db = Db::open(&image);
    assert!(!db.scope().full);
    assert!(db.scope().entries > 0);
    db.sweep();
    assert_eq!(
        db.scope(),
        SweepScope::default(),
        "targeted sweep left stale state behind"
    );
}

#[test]
fn a_full_sweep_clears_stale_pages_and_entries() {
    let fs = CrashFs::new();
    let mut db = with_tables(&fs);
    let (older, loser) = workload(&mut db, 11);
    let image = fs.crash_now();
    drop((loser, older, db));

    let db = Db::open(&image);
    db.storage.bpm.sweep().require_full();
    db.sweep();
    assert_eq!(
        db.scope(),
        SweepScope::default(),
        "full sweep left stale pages or entries behind"
    );
}

#[test]
fn dropping_an_index_prunes_its_retired_entries() {
    let fs = CrashFs::new();
    let mut db = with_tables(&fs);
    db.ok("CREATE INDEX t_pad ON t (pad)");
    db.ok("BEGIN");
    db.ok("UPDATE t SET pad = 'rolled back' WHERE id < 20");
    db.ok("ROLLBACK");
    assert!(
        db.scope().entries > 0,
        "rollback should have recorded entries"
    );

    db.ok("DROP INDEX t_pad");
    db.engine.transaction_manager().drain_garbage().unwrap();
    assert_eq!(
        db.scope().entries,
        0,
        "dropped index left retired entries in SweepState"
    );
}

fn rows(db: &mut Db, sql: &str) -> Vec<Vec<Value>> {
    match db.ok(sql) {
        Output::Rows { rows, .. } => rows,
        output => panic!("{sql}: {output:?}"),
    }
}
