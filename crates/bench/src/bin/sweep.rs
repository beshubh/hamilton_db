//! Measures the startup sweep: the one that reads the sweep state the
//! checkpoints saved (`Catalog::sweep`) against the one that reads every
//! page and every index entry (`Catalog::sweep_all`), on a database far
//! bigger than the buffer pool.
//!
//! ```sh
//! # a database of `rows` rows with `garbage` rows of garbage, left as a
//! # crash leaves it: the process exits without closing it
//! cargo run --release -p bench --bin sweep -- make --path /tmp/big/app.db \
//!     --rows 1400000 --garbage 200 --frames 32768
//! # the open after that crash, with or without the state
//! cargo run --release -p bench --bin sweep -- open --path /tmp/big/app.db \
//!     --frames 32768 [--full]
//! # the cost on the write path and on checkpoints
//! cargo run --release -p bench --bin sweep -- writes --rows 20000
//! ```

use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, bail};
use catalog::{Catalog, SWEEP_BATCH};
use planner::{ExecutionEngine, Output};
use storage::Storage;
use storage::disk::fs::OsFs;
use storage::wal::SEGMENT_SIZE;
use tempfile::TempDir;

/// Bytes of padding in each row, so that two rows fill a page.
const PAD: usize = 1850;

/// Rows per INSERT statement.
const BATCH: usize = 200;

struct Db {
    storage: Storage,
    engine: ExecutionEngine,
}

fn open(path: &str, frames: usize) -> Result<Db> {
    let storage = storage::open_with(Arc::new(OsFs), path, frames, None, SEGMENT_SIZE)?;
    let catalog = Arc::new(Catalog::open(Arc::clone(&storage.bpm))?);
    let engine = ExecutionEngine::new(catalog);
    Ok(Db { storage, engine })
}

impl Db {
    fn run(&mut self, sql: &str) -> Result<Output> {
        let mut outputs = self
            .engine
            .execute_sql(sql)
            .with_context(|| format!("running {sql}"))?;
        Ok(outputs.pop().expect("a statement has an output"))
    }
}

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let phase = args.next().unwrap_or_default();
    let (mut path, mut rows, mut garbage, mut frames, mut full) =
        (String::new(), 100_000, 200, 32_768, false);
    while let Some(flag) = args.next() {
        if flag == "--full" {
            full = true;
            continue;
        }
        let value = args.next().with_context(|| format!("{flag} needs a value"));
        match flag.as_str() {
            "--path" => path = value?,
            "--rows" => rows = value?.parse()?,
            "--garbage" => garbage = value?.parse()?,
            "--frames" => frames = value?.parse()?,
            _ => bail!("unknown flag {flag}; see the top of crates/bench/src/bin/sweep.rs"),
        }
    }
    match phase.as_str() {
        "make" => make(&path, rows, garbage, frames),
        "open" => sweep(&path, frames, full),
        "writes" => writes(rows, frames),
        _ => bail!("the phase is make, open or writes; see the top of the file"),
    }
}

/// Fills a new database with `rows` rows and two indexes, leaves `garbage`
/// rows' worth of garbage behind an open transaction, and exits without
/// closing it, as a crash would.
fn make(path: &str, rows: usize, garbage: usize, frames: usize) -> Result<()> {
    let started = Instant::now();
    let mut db = open(path, frames)?;
    db.run("CREATE TABLE t (id INT PRIMARY KEY, k INT NOT NULL, pad VARCHAR(2000) NOT NULL)")?;
    db.run("CREATE INDEX t_k ON t (k)")?;
    let pad = "x".repeat(PAD);
    let mut id = 0;
    while id < rows {
        let values: Vec<String> = (id..(id + BATCH).min(rows))
            .map(|id| format!("({id}, {}, '{pad}')", id % 1000))
            .collect();
        db.run(&format!("INSERT INTO t VALUES {}", values.join(",")))?;
        id += BATCH;
        if id % 100_000 == 0 {
            println!("{id} rows in {:?}", started.elapsed());
        }
    }
    println!("{rows} rows in {:?}", started.elapsed());

    // Holds the watermark back, so garbage collection reclaims none of what
    // follows and the crash finds it all still there.
    let older = db.engine.transaction_manager().begin();
    let half = garbage / 2;
    db.run(&format!("DELETE FROM t WHERE id < {half}"))?;
    // So that the saved state holds the first half's retirements and only
    // the log holds the second half's.
    db.storage.bpm.checkpoint()?;
    db.run(&format!(
        "UPDATE t SET k = k + 1000000 WHERE id >= {half} AND id < {garbage}"
    ))?;
    let pages = db.storage.bpm.disk_manager().next_page_id();
    let scope = db.storage.bpm.sweep().scope();
    println!("{garbage} rows of garbage, {pages} pages written, {scope:?}");
    // No close, no drop: a crash runs neither.
    drop(older);
    std::process::exit(0);
}

/// Opens the database at `path` and sweeps it, timing each step. With
/// `full`, sweeps every page and every index entry instead of what the
/// saved state names.
fn sweep(path: &str, frames: usize, full: bool) -> Result<()> {
    let started = Instant::now();
    let db = open(path, frames)?;
    let recovered = started.elapsed();
    let state = db.storage.bpm.sweep();
    if full {
        state.require_full();
    }
    let scope = state.scope();
    let started = Instant::now();
    let tm = db.engine.transaction_manager();
    let swept = db.engine.catalog().sweep(tm, SWEEP_BATCH)?;
    let took = started.elapsed();
    println!(
        "recovered in {recovered:?}, swept in {took:?}: {swept:?} of {} pages, {scope:?}",
        db.storage.bpm.disk_manager().next_page_id(),
    );
    std::process::exit(0);
}

/// Times the statements that keep the sweep state up to date: updates that
/// change an indexed key, updates that do not, and deletes, each its own
/// transaction, and the checkpoint after them.
fn writes(rows: usize, frames: usize) -> Result<()> {
    let dir = TempDir::new()?;
    let mut db = open(dir.path().join("writes.db").to_str().unwrap(), frames)?;
    db.run("CREATE TABLE t (id INT PRIMARY KEY, k INT NOT NULL, pad VARCHAR(2000) NOT NULL)")?;
    db.run("CREATE INDEX t_k ON t (k)")?;
    let pad = "x".repeat(100);
    let mut id = 0;
    while id < rows {
        let values: Vec<String> = (id..(id + BATCH).min(rows))
            .map(|id| format!("({id}, {id}, '{pad}')",))
            .collect();
        db.run(&format!("INSERT INTO t VALUES {}", values.join(",")))?;
        id += BATCH;
    }
    println!("{rows} rows, {frames} frames");
    // Holds the watermark back, so the writes below leave their garbage for
    // the checkpoint at the end to save.
    let older = db.engine.transaction_manager().begin();
    for name in ["update key", "update pad", "delete"] {
        let started = Instant::now();
        for id in 0..rows {
            let sql = match name {
                "update key" => format!("UPDATE t SET k = k + {rows} WHERE id = {id}"),
                "update pad" => format!("UPDATE t SET pad = 'again' WHERE id = {id}"),
                _ => format!("DELETE FROM t WHERE id = {id}"),
            };
            db.run(&sql)?;
        }
        let took = started.elapsed();
        let each = took.as_nanos() as f64 / rows as f64 / 1000.0;
        println!(
            "{name:<12}{:>10.3} ms total{each:>10.1} us each",
            took.as_secs_f64() * 1000.0
        );
    }
    let scope = db.storage.bpm.sweep().scope();
    let started = Instant::now();
    db.storage.bpm.checkpoint()?;
    println!("checkpoint in {:?} with {scope:?}", started.elapsed());
    drop(older);
    std::process::exit(0);
}
