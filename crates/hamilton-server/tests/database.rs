use std::sync::Arc;

use catalog::Catalog;
use common::{Column, DataType, Value};
use hamilton_server::{Database, Session};
use planner::{Output, TransactionStatus};
use storage::buffer::arc_replacer::AccessType;
use storage::table::table_page::TablePage;
use tempfile::TempDir;

fn run(session: &mut Session, sql: &str) -> Result<Vec<Output>, String> {
    let mut outputs = Vec::new();
    session
        .execute(sql, |output| outputs.push(output))
        .map_err(|e| e.to_string())?;
    Ok(outputs)
}

fn one(session: &mut Session, sql: &str) -> Output {
    let mut outputs = run(session, sql).unwrap();
    assert_eq!(outputs.len(), 1, "{sql}");
    outputs.remove(0)
}

fn rows(session: &mut Session, sql: &str) -> Vec<Vec<Value>> {
    match one(session, sql) {
        Output::Rows { rows, .. } => rows,
        output => panic!("{output:?}"),
    }
}

fn open(dir: &TempDir) -> Database {
    Database::open(dir.path().join("test.db")).unwrap()
}

/// The files as a crash of the process now would leave them: a copy of
/// what the open database has written.
fn crash_copy(dir: &TempDir) -> TempDir {
    let copy = TempDir::new().unwrap();
    for file in std::fs::read_dir(dir.path()).unwrap() {
        let path = file.unwrap().path();
        std::fs::copy(&path, copy.path().join(path.file_name().unwrap())).unwrap();
    }
    copy
}

/// The deleted tuples that still hold space in table `name`'s heap.
fn deleted_tuples(catalog: &Catalog, name: &str) -> usize {
    let heap = Arc::clone(&catalog.get_table(name).unwrap().heap);
    let pages = heap.page_ids().unwrap().into_iter();
    pages
        .map(|page_id| {
            let guard = catalog
                .bpm()
                .checked_read_page(page_id, AccessType::Unknown);
            let guard = guard.unwrap();
            let page = TablePage::new(guard.get_data()).unwrap();
            page.iter().filter(|(_, meta, _)| meta.is_deleted).count()
        })
        .sum()
}

#[test]
fn runs_statements() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    let s = &mut db.session();
    assert_eq!(
        one(s, "CREATE TABLE t (id INT NOT NULL, name VARCHAR(8))"),
        Output::Done("CREATE TABLE")
    );
    assert_eq!(
        one(s, "INSERT INTO t VALUES (1, 'a'), (2, NULL), (3, 'c')"),
        Output::Count {
            command: "INSERT",
            count: 3
        }
    );
    let output = one(s, "SELECT name, id * 10 AS ten FROM t WHERE id > 1");
    assert_eq!(
        output,
        Output::Rows {
            command: "SELECT",
            columns: vec![
                Column::new("name", DataType::Varchar(8), true),
                Column::new("ten", DataType::Int, false),
            ],
            rows: vec![
                vec![Value::Null, Value::Int(20)],
                vec![Value::from("c"), Value::Int(30)],
            ],
        }
    );
    assert_eq!(
        one(s, "DELETE FROM t WHERE id >= 2"),
        Output::Count {
            command: "DELETE",
            count: 2
        }
    );
}

#[test]
fn stops_at_the_first_failing_statement() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    let s = &mut db.session();
    let mut outputs = Vec::new();
    let err = s
        .execute(
            "CREATE TABLE t (id INT NOT NULL); SELECT 1 / 0; INSERT INTO t VALUES (1)",
            |output| outputs.push(output),
        )
        .unwrap_err();
    assert_eq!(outputs, [Output::Done("CREATE TABLE")]);
    assert!(err.to_string().contains("division by zero"), "{err}");
    assert!(rows(s, "SELECT * FROM t").is_empty());
}

#[test]
fn errors_leave_the_session_usable() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    let s = &mut db.session();
    run(s, "CREATE TABLE t (id INT NOT NULL)").unwrap();
    for bad in [
        "SELEC 1",
        "SELECT * FROM missing",
        "INSERT INTO t VALUES (1), (NULL)",
        "SELECT 1 / 0",
    ] {
        assert!(run(s, bad).is_err(), "{bad}");
    }
    assert!(rows(s, "SELECT * FROM t").is_empty());
    run(s, "INSERT INTO t VALUES (1)").unwrap();
    assert_eq!(rows(s, "SELECT * FROM t"), [vec![Value::Int(1)]]);
}

#[test]
fn a_failed_block_reports_rollback() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    let s = &mut db.session();
    run(s, "CREATE TABLE t (id INT NOT NULL)").unwrap();
    run(s, "BEGIN; INSERT INTO t VALUES (1)").unwrap();
    assert_eq!(s.status(), TransactionStatus::InBlock);
    assert!(run(s, "SELECT 1 / 0").is_err());
    assert_eq!(s.status(), TransactionStatus::Failed);
    let err = run(s, "SELECT * FROM t").unwrap_err();
    assert!(err.contains("current transaction is aborted"), "{err}");
    assert_eq!(one(s, "COMMIT"), Output::Done("ROLLBACK"));
    assert_eq!(s.status(), TransactionStatus::Idle);
    assert!(rows(s, "SELECT * FROM t").is_empty());
}

#[test]
fn sessions_run_their_own_transactions() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    let (a, b) = (&mut db.session(), &mut db.session());
    run(a, "CREATE TABLE t (id INT NOT NULL)").unwrap();
    // b begins first: a reader newer than a's insert would conflict.
    run(b, "BEGIN").unwrap();
    run(a, "BEGIN; INSERT INTO t VALUES (1)").unwrap();
    assert!(rows(b, "SELECT * FROM t").is_empty());
    assert_eq!(one(a, "COMMIT"), Output::Done("COMMIT"));
    assert!(rows(b, "SELECT * FROM t").is_empty());
    run(b, "COMMIT").unwrap();
    assert_eq!(rows(b, "SELECT * FROM t"), [vec![Value::Int(1)]]);
}

#[test]
fn dropping_a_session_rolls_back_its_block() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    let s = &mut db.session();
    run(
        s,
        "CREATE TABLE t (id INT NOT NULL); INSERT INTO t VALUES (1)",
    )
    .unwrap();
    let mut other = db.session();
    run(&mut other, "BEGIN; INSERT INTO t VALUES (2)").unwrap();
    drop(other);
    assert_eq!(rows(s, "SELECT * FROM t"), [vec![Value::Int(1)]]);
}

#[test]
fn data_and_indexes_survive_reopening() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    let mut session = db.session();
    let s = &mut session;
    run(s, "CREATE TABLE t (id INT PRIMARY KEY, name VARCHAR(8))").unwrap();
    run(s, "CREATE INDEX t_name ON t (name)").unwrap();
    run(
        s,
        "INSERT INTO t VALUES (1, 'a'), (2, 'b'); DELETE FROM t WHERE id = 1",
    )
    .unwrap();
    drop(session);
    db.close().unwrap();

    let db = open(&dir);
    let indexes = db.catalog().table_indexes("t");
    let names: Vec<_> = indexes.iter().map(|i| i.name.as_str()).collect();
    assert_eq!(names, ["t_pkey", "t_name"]);
    assert_eq!(
        rows(&mut db.session(), "SELECT * FROM t"),
        [vec![Value::Int(2), Value::from("b")]]
    );
}

/// Committed rows carry their transaction's id, so a reopened database
/// must hand out ids above them to see them.
#[test]
fn transaction_ids_continue_after_reopening() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    let mut session = db.session();
    let s = &mut session;
    run(s, "CREATE TABLE t (id INT NOT NULL)").unwrap();
    for id in 1..=5 {
        run(s, &format!("INSERT INTO t VALUES ({id})")).unwrap();
    }
    let next_tid = db.catalog().bpm().log().next_tid();
    assert!(next_tid > 6);
    drop(session);
    db.close().unwrap();

    let db = open(&dir);
    assert_eq!(db.catalog().bpm().log().next_tid(), next_tid);
    let s = &mut db.session();
    assert_eq!(rows(s, "SELECT * FROM t").len(), 5);
    run(s, "UPDATE t SET id = id * 10 WHERE id = 5").unwrap();
    assert_eq!(rows(s, "SELECT * FROM t WHERE id = 50").len(), 1);
}

#[test]
fn a_second_open_is_refused() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    let err = Database::open(dir.path().join("test.db")).err().unwrap();
    assert!(err.to_string().contains("already open"), "{err}");
    drop(db);
    open(&dir);
}

/// Garbage collection waits for the older block to reclaim the rows the
/// DELETE left, and the crash loses that work. Opening the files collects
/// it before any session runs.
#[test]
fn opening_collects_the_garbage_a_crash_left() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    let (s, older) = (&mut db.session(), &mut db.session());
    run(s, "CREATE TABLE t (id INT PRIMARY KEY, name VARCHAR(8))").unwrap();
    run(
        s,
        "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')",
    )
    .unwrap();
    run(older, "BEGIN").unwrap();
    run(s, "DELETE FROM t WHERE id > 2").unwrap();
    let copy = crash_copy(&dir);
    let path = copy.path().join("test.db");
    {
        let storage = storage::open(&path, 64).unwrap();
        let catalog = Catalog::open(Arc::clone(&storage.bpm)).unwrap();
        assert_eq!(deleted_tuples(&catalog, "t"), 2, "recovered, not swept");
        storage.close().unwrap();
    }

    let db = Database::open(&path).unwrap();
    assert_eq!(db.swept().map(|swept| swept.tuples), Some(2));
    assert_eq!(deleted_tuples(db.catalog(), "t"), 0);
    assert_eq!(
        rows(&mut db.session(), "SELECT id FROM t ORDER BY id"),
        [[Value::Int(1)], [Value::Int(2)]]
    );
}

/// A table of four rows, two of them deleted while an older block kept
/// garbage collection off them, which a clean close must collect itself.
fn with_garbage(db: &Database) {
    let (s, older) = (&mut db.session(), &mut db.session());
    run(s, "CREATE TABLE t (id INT PRIMARY KEY, name VARCHAR(8))").unwrap();
    run(
        s,
        "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')",
    )
    .unwrap();
    run(older, "BEGIN").unwrap();
    run(s, "DELETE FROM t WHERE id > 2").unwrap();
    assert_eq!(
        deleted_tuples(db.catalog(), "t"),
        2,
        "the older block holds the rows"
    );
}

/// The rows a DELETE left are collected by the close that follows it, so
/// the next open has nothing to sweep and skips the sweep.
#[test]
fn a_clean_close_leaves_the_next_open_nothing_to_sweep() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    with_garbage(&db);
    db.close().unwrap();

    let db = open(&dir);
    assert_eq!(db.swept(), None, "swept after a clean close");
    assert_eq!(deleted_tuples(db.catalog(), "t"), 0, "the close left rows");
    assert_eq!(
        rows(&mut db.session(), "SELECT id FROM t ORDER BY id"),
        [[Value::Int(1)], [Value::Int(2)]]
    );
}

/// The open after a clean close takes the marker, so the crash that
/// follows that open leaves none: the sweep is back.
#[test]
fn a_crash_after_a_clean_close_sweeps_again() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    db.session()
        .execute("CREATE TABLE t (id INT PRIMARY KEY, name VARCHAR(8))", drop)
        .unwrap();
    db.close().unwrap();

    let db = open(&dir);
    assert_eq!(db.swept(), None, "swept after a clean close");
    let (s, older) = (&mut db.session(), &mut db.session());
    run(s, "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')").unwrap();
    run(older, "BEGIN").unwrap();
    run(s, "DELETE FROM t WHERE id > 1").unwrap();
    let copy = crash_copy(&dir);

    let db = Database::open(copy.path().join("test.db")).unwrap();
    assert_eq!(
        db.swept().map(|swept| swept.tuples),
        Some(2),
        "did not sweep"
    );
    assert_eq!(deleted_tuples(db.catalog(), "t"), 0);
    assert_eq!(
        rows(&mut db.session(), "SELECT id FROM t ORDER BY id"),
        [[Value::Int(1)]]
    );
}

/// Opening takes the marker before anything can be written, so a crash at
/// any point of a run sweeps at the next open, even one that wrote nothing
/// and had nothing to sweep itself.
#[test]
fn a_crash_right_after_opening_sweeps_at_the_next_open() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    with_garbage(&db);
    db.close().unwrap();

    let db = open(&dir);
    assert_eq!(db.swept(), None, "swept after a clean close");
    let copy = crash_copy(&dir);
    drop(db);

    let db = Database::open(copy.path().join("test.db")).unwrap();
    assert!(db.swept().is_some(), "skipped the sweep after a crash");
}

/// Dropping the database writes nothing, as a crash would not.
#[test]
fn a_database_dropped_without_closing_leaves_the_sweep_to_the_next_open() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    with_garbage(&db);
    drop(db);

    let db = open(&dir);
    assert_eq!(
        db.swept().map(|swept| swept.tuples),
        Some(2),
        "did not sweep"
    );
    assert_eq!(deleted_tuples(db.catalog(), "t"), 0);
}
