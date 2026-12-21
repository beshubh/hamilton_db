//! Sessions: statements run one at a time, each in a transaction.
//!
//! An [`ExecutionEngine`] is one session on a database. It binds, plans and
//! executes each statement it is given, and keeps the session's
//! transaction state, which only BEGIN, COMMIT and ROLLBACK change. Those
//! are run here, not by executors: an executor runs inside a transaction,
//! so it can't begin or end one.
//!
//! The rules follow Postgres:
//!
//! - Outside a transaction block, a statement runs in a transaction of its
//!   own, committed if it succeeds and aborted if it fails.
//! - BEGIN opens a block, and the statements after it run in its
//!   transaction until COMMIT or ROLLBACK ends it. They see its writes.
//! - Any statement that fails in a block, from a syntax error to a storage
//!   `Conflict`, aborts the block's transaction at once. The block is then
//!   failed: every statement but COMMIT and ROLLBACK is rejected, and
//!   either one ends the block, reporting ROLLBACK.
//! - BEGIN in a block, and COMMIT or ROLLBACK outside one, are errors that
//!   change nothing. (Postgres only warns.)
//! - CREATE TABLE, CREATE INDEX and DROP TABLE are rejected in a block,
//!   failing it. Outside a block each runs in a transaction of its own, as
//!   other statements do, and takes all of its changes back if it fails.
//!   Other sessions see its change as soon as the statement ends, so it
//!   must commit then (MySQL 8's atomic DDL).
//! - Dropping the engine with a block open rolls it back.
//! - A statement outside a block that fails with a storage `Conflict` is
//!   run again in a new transaction, until it gets past the conflict or the
//!   conflict timeout runs out (see `wait_to_retry`). Nothing it did is
//!   visible yet, so no one can tell. In a block that can't be done: the
//!   failed statement may have written rows, which only aborting the whole
//!   transaction undoes, so the block fails and the client retries it.
//!   A statement that can't get a table lock (`LockConflict`) is retried
//!   the same way, once the holder ends. CREATE INDEX is retried like any
//!   other: it waits out writers that haven't committed.
//!
//! [`ExecutionEngine::session`] opens another session on the same database.
//! Sessions share one `TransactionManager`, so their transactions are
//! ordered against each other by Tid as MVTO requires.
//!
//! A commit that wrote rows returns once its `Commit` record is durable.

use std::collections::{HashMap, VecDeque};
use std::mem;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use catalog::{Catalog, CatalogError};
use common::hash::IntKeys;
use common::{Column, DataType, Rid, TxnId, Value};
use execution::ExecutionError;
use execution::execution_context::{ExecutionContext, ExecutionSettings};
use execution::executors::{Executor, create_executor, lock_tables};
use execution::plans::AbstractPlanNode;
use parking_lot::{Condvar, Mutex};
use parser::{ParseError, Statement};
use storage::StorageError;
use storage::concurrency::transaction::{Transaction, TransactionState};
use storage::concurrency::transaction_manager::TransactionManager;
use thiserror::Error;

use crate::binder::{Binder, Described};
use crate::bound::{BoundStatement, TransactionCommand};
use crate::error::PlannerError;
use crate::planner::Planner;

/// Rows pulled from the root executor at a time, unless set otherwise.
pub const DEFAULT_BATCH_SIZE: usize = 128;

/// How long a statement outside a transaction block keeps retrying after
/// conflicts, unless set otherwise: long enough for a short transaction
/// holding its rows to finish, short enough that a block left open doesn't
/// hang it for good.
pub const DEFAULT_CONFLICT_TIMEOUT: Duration = Duration::from_secs(2);

/// What a statement produced.
#[derive(Debug, PartialEq)]
pub enum Output {
    /// The rows of a SELECT or EXPLAIN, whose `command` is `SELECT`, or of
    /// an INSERT ... RETURNING, whose `command` is `INSERT`.
    Rows {
        command: &'static str,
        columns: Vec<Column>,
        rows: Vec<Vec<Value>>,
    },
    /// How many rows an INSERT, UPDATE or DELETE changed.
    Count { command: &'static str, count: i64 },
    /// A statement that reports only that it ran: its command tag.
    Done(&'static str),
}

/// Where the session is: outside a transaction block, in one, or in one
/// whose transaction a failed statement aborted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionStatus {
    Idle,
    InBlock,
    Failed,
}

#[derive(Debug, Error)]
pub enum EngineError {
    #[error(transparent)]
    Parse(#[from] ParseError),

    #[error(transparent)]
    Planner(#[from] PlannerError),

    #[error(transparent)]
    Execution(#[from] ExecutionError),

    #[error("current transaction is aborted, commands ignored until end of transaction block")]
    InFailedTransaction,

    /// BEGIN in a transaction block.
    #[error("there is already a transaction in progress")]
    AlreadyInTransaction,

    /// COMMIT or ROLLBACK outside a transaction block.
    #[error("there is no transaction in progress")]
    NoTransaction,

    /// A statement that runs only outside a transaction block, such as
    /// CREATE TABLE.
    #[error("{0} cannot run inside a transaction block")]
    NotInTransactionBlock(&'static str),

    #[error("cannot insert multiple commands into a prepared statement")]
    MultipleStatements,
}

pub type Result<T, E = EngineError> = std::result::Result<T, E>;

/// One session on a database. See the module docs.
pub struct ExecutionEngine {
    catalog: Arc<Catalog>,
    txn_manager: Arc<TransactionManager>,
    row_queue: Arc<RowQueue>,
    settings: ExecutionSettings,
    batch_size: usize,
    conflict_timeout: Duration,
    state: State,
}

enum State {
    Idle,
    InBlock(Arc<Transaction>),
    /// The block's transaction has been aborted.
    Failed,
}

impl ExecutionEngine {
    /// A session on the database `catalog` describes, with a transaction
    /// manager of its own.
    pub fn new(catalog: Arc<Catalog>) -> Self {
        let txn_manager = TransactionManager::new(Arc::clone(catalog.bpm()));
        Self {
            catalog,
            txn_manager: Arc::new(txn_manager),
            row_queue: Arc::new(RowQueue::new()),
            settings: ExecutionSettings::default(),
            batch_size: DEFAULT_BATCH_SIZE,
            conflict_timeout: DEFAULT_CONFLICT_TIMEOUT,
            state: State::Idle,
        }
    }

    /// Another session on the same database, sharing this one's
    /// transaction manager and settings. It starts outside a transaction
    /// block.
    pub fn session(&self) -> Self {
        Self {
            catalog: Arc::clone(&self.catalog),
            txn_manager: Arc::clone(&self.txn_manager),
            row_queue: Arc::clone(&self.row_queue),
            settings: self.settings,
            batch_size: self.batch_size,
            conflict_timeout: self.conflict_timeout,
            state: State::Idle,
        }
    }

    /// Gives the executors of later statements `settings`.
    pub fn with_settings(mut self, settings: ExecutionSettings) -> Self {
        self.settings = settings;
        self
    }

    /// Pulls `batch_size` rows at a time from the root executor instead of
    /// [`DEFAULT_BATCH_SIZE`].
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        assert!(batch_size > 0, "a batch holds at least one row");
        self.batch_size = batch_size;
        self
    }

    /// Retries statements outside a block that conflict for up to
    /// `timeout` instead of [`DEFAULT_CONFLICT_TIMEOUT`]. Zero turns retrying
    /// off.
    pub fn with_conflict_timeout(mut self, timeout: Duration) -> Self {
        self.conflict_timeout = timeout;
        self
    }

    pub fn catalog(&self) -> &Arc<Catalog> {
        &self.catalog
    }

    pub fn transaction_manager(&self) -> &TransactionManager {
        &self.txn_manager
    }

    pub fn status(&self) -> TransactionStatus {
        match self.state {
            State::Idle => TransactionStatus::Idle,
            State::InBlock(_) => TransactionStatus::InBlock,
            State::Failed => TransactionStatus::Failed,
        }
    }

    /// Parses `sql` into statements. A syntax error fails an open block, as
    /// any failed statement does.
    pub fn parse(&mut self, sql: &str) -> Result<Vec<Statement>> {
        parser::parse(sql).map_err(|e| self.fail(e.into()))
    }

    /// Parses and runs the statements in `sql` in order, stopping at the
    /// first that fails.
    pub fn execute_sql(&mut self, sql: &str) -> Result<Vec<Output>> {
        let stmts = self.parse(sql)?;
        stmts.iter().map(|stmt| self.execute(stmt)).collect()
    }

    /// Parses `sql`, at most one statement, and describes it, its
    /// parameters having the types in `given` where those are `Some`.
    /// `None` for an empty query. In a failed block only COMMIT and
    /// ROLLBACK can be prepared.
    pub fn prepare(
        &mut self,
        sql: &str,
        given: &[Option<DataType>],
    ) -> Result<Option<(Statement, Described)>> {
        let mut stmts = self.parse(sql)?;
        let stmt = match stmts.len() {
            0 => return Ok(None),
            1 => stmts.remove(0),
            _ => return Err(self.fail(EngineError::MultipleStatements)),
        };
        if matches!(self.state, State::Failed)
            && !matches!(stmt, Statement::Commit | Statement::Rollback)
        {
            return Err(EngineError::InFailedTransaction);
        }
        match Binder::new(&self.catalog).describe(&stmt, given) {
            Ok(described) => Ok(Some((stmt, described))),
            Err(e) => Err(self.fail(e.into())),
        }
    }

    /// Runs one statement, in the block's transaction or in one of its own.
    pub fn execute(&mut self, stmt: &Statement) -> Result<Output> {
        self.execute_with(stmt, &[])
    }

    /// Runs one statement, as `execute` does, with `$n` bound to
    /// `parameters[n - 1]`.
    pub fn execute_with(&mut self, stmt: &Statement, parameters: &[Value]) -> Result<Output> {
        let bound = Binder::new(&self.catalog)
            .with_parameters(parameters)
            .bind(stmt);
        if matches!(self.state, State::Failed)
            && !matches!(
                bound,
                Ok(BoundStatement::Transaction(
                    TransactionCommand::Commit | TransactionCommand::Rollback
                ))
            )
        {
            return Err(EngineError::InFailedTransaction);
        }
        let result = match bound {
            Ok(BoundStatement::Transaction(command)) => self.transaction_command(command),
            Ok(bound) => self.run(&bound),
            Err(e) => Err(e.into()),
        };
        result.map_err(|e| self.fail(e))
    }

    /// Rolls back the open block, if there is one, leaving the session idle.
    pub fn close(&mut self) -> Result<()> {
        if let State::InBlock(txn) = mem::replace(&mut self.state, State::Idle) {
            self.txn_manager.abort(&txn).map_err(ExecutionError::from)?;
        }
        Ok(())
    }

    fn transaction_command(&mut self, command: TransactionCommand) -> Result<Output> {
        match (command, mem::replace(&mut self.state, State::Idle)) {
            (TransactionCommand::Begin, State::Idle) => {
                self.state = State::InBlock(self.txn_manager.begin());
                Ok(Output::Done("BEGIN"))
            }
            (TransactionCommand::Begin, state) => {
                self.state = state;
                Err(EngineError::AlreadyInTransaction)
            }
            (_, State::Idle) => Err(EngineError::NoTransaction),
            (TransactionCommand::Commit, State::InBlock(txn)) => {
                self.commit(&txn)?;
                Ok(Output::Done("COMMIT"))
            }
            (TransactionCommand::Rollback, State::InBlock(txn)) => {
                self.txn_manager.abort(&txn).map_err(ExecutionError::from)?;
                Ok(Output::Done("ROLLBACK"))
            }
            (_, State::Failed) => Ok(Output::Done("ROLLBACK")),
        }
    }

    /// Plans and runs a statement other than a transaction command.
    fn run(&mut self, bound: &BoundStatement) -> Result<Output> {
        let ddl = match bound {
            BoundStatement::CreateTable(_) => Some("CREATE TABLE"),
            BoundStatement::CreateIndex(_) => Some("CREATE INDEX"),
            BoundStatement::DropTable(_) => Some("DROP TABLE"),
            _ => None,
        };
        if let (Some(ddl), State::InBlock(_)) = (ddl, &self.state) {
            return Err(EngineError::NotInTransactionBlock(ddl));
        }
        let planner = Planner::new(&self.catalog);
        if let State::InBlock(txn) = &self.state {
            let plan = planner.plan(bound)?;
            return self.run_plan(txn, &plan, bound);
        }
        let mut plan = planner.plan(bound)?;
        let deadline = Instant::now() + self.conflict_timeout;
        let mut attempt = 0;
        let mut row_guard: Option<RowGuard<'_>> = None;
        loop {
            let txn = self.txn_manager.begin();
            let result = self
                .run_plan(&txn, &plan, bound)
                .and_then(|output| self.commit(&txn).map(|()| output));
            if txn.state() == TransactionState::Running && self.txn_manager.abort(&txn).is_err() {
                // The statement failed, and its error is the one to report.
                // Its writes are still locked, so a retry would only
                // conflict with them.
                return result;
            }
            let Some(conflict) = result.as_ref().err().and_then(conflict) else {
                return result;
            };
            if self.conflict_timeout.is_zero() || Instant::now() >= deadline {
                return result;
            }
            if let Conflict::Row { rid, .. } = conflict {
                if row_guard.as_ref().is_some_and(|g| g.rid != rid) {
                    row_guard = None;
                }
                if row_guard.is_none() {
                    row_guard = self.row_queue.acquire(rid, deadline);
                    if row_guard.is_none() {
                        return result;
                    }
                }
            } else {
                row_guard = None;
            }
            if !self.wait_to_retry(txn.tid(), conflict, attempt, deadline, row_guard.is_some()) {
                return result;
            }
            if matches!(conflict, Conflict::StalePlan | Conflict::ChangedSince(_)) {
                plan = planner.plan(bound)?;
            }
            attempt += 1;
        }
    }

    /// Waits until a statement whose transaction `tid` hit `conflict` is
    /// worth running again in a new one. Returns `false` once `deadline` has
    /// passed.
    fn wait_to_retry(
        &self,
        tid: TxnId,
        conflict: Conflict,
        attempt: u32,
        deadline: Instant,
        has_row_guard: bool,
    ) -> bool {
        // An older transaction holds a row the statement needs, or wrote one
        // it must see, and only its end changes that. A newer one is still
        // older than the retry's Tid, which gets past it at once. A table
        // lock is held until its holder ends, however new.
        let wait_for = match conflict {
            Conflict::Row { other, .. } | Conflict::ChangedSince(other) => {
                Some(other).filter(|&other| other < tid)
            }
            Conflict::Lock(other) => Some(other),
            Conflict::StalePlan => None,
        };
        if let Some(other) = wait_for
            && !self.txn_manager.wait_for_end(other, deadline)
        {
            return false;
        }
        if has_row_guard {
            if wait_for.is_none() && attempt > 0 {
                let max: u64 = 25 << (attempt - 1).min(4);
                let backoff = Duration::from_micros(max / 2 + tid % (max / 2));
                thread::sleep(backoff.min(deadline.saturating_duration_since(Instant::now())));
            }
        } else if attempt > 0 {
            let max: u64 = 50 << attempt.min(6);
            let backoff = Duration::from_micros(max / 2 + tid % (max / 2));
            thread::sleep(backoff.min(deadline.saturating_duration_since(Instant::now())));
        }
        Instant::now() < deadline
    }

    /// Commits `txn`, which survives a crash once this returns. Fails only
    /// if `txn` has ended.
    fn commit(&self, txn: &Transaction) -> Result<()> {
        self.txn_manager.commit(txn).map_err(ExecutionError::from)?;
        Ok(())
    }

    /// Runs `plan`, the plan of `bound`, to the end in `txn`.
    fn run_plan(
        &self,
        txn: &Arc<Transaction>,
        plan: &AbstractPlanNode,
        bound: &BoundStatement,
    ) -> Result<Output> {
        let ctx = Arc::new(ExecutionContext::new(
            Arc::clone(&self.catalog),
            Arc::clone(txn),
            self.settings,
        ));
        lock_tables(&self.catalog, txn, plan)?;
        let mut executor = create_executor(&ctx, plan)?;
        executor.init()?;
        let (mut tuples, mut rids) = (Vec::new(), Vec::new());
        let mut rows = Vec::new();
        while executor.next(&mut tuples, &mut rids, self.batch_size)? {
            for tuple in &tuples {
                rows.push(
                    tuple
                        .decode(executor.get_output_schema())
                        .map_err(ExecutionError::from)?,
                );
            }
        }
        let (command, returns_rows) = match bound {
            BoundStatement::CreateTable(_) => return Ok(Output::Done("CREATE TABLE")),
            BoundStatement::CreateIndex(_) => return Ok(Output::Done("CREATE INDEX")),
            BoundStatement::Select(_) | BoundStatement::Explain(_) => ("SELECT", true),
            BoundStatement::Insert(insert) => ("INSERT", !insert.returning.is_empty()),
            BoundStatement::Update(_) => ("UPDATE", false),
            BoundStatement::Delete(_) => ("DELETE", false),
            // Postgres reports no count.
            BoundStatement::Truncate(_) => return Ok(Output::Done("TRUNCATE TABLE")),
            BoundStatement::DropTable(_) => return Ok(Output::Done("DROP TABLE")),
            BoundStatement::DropIndex(_) => return Ok(Output::Done("DROP INDEX")),
            BoundStatement::Transaction(_) => unreachable!("transaction commands are not planned"),
        };
        if returns_rows {
            let columns = executor.get_output_schema().columns().to_vec();
            return Ok(Output::Rows {
                command,
                columns,
                rows,
            });
        }
        match rows.as_slice() {
            [row] => match row.as_slice() {
                [Value::BigInt(count)] => Ok(Output::Count {
                    command,
                    count: *count,
                }),
                _ => unreachable!("{command} returns one BIGINT, not {row:?}"),
            },
            _ => unreachable!("{command} returns one row, not {}", rows.len()),
        }
    }

    /// Handles a statement's error: one in a block aborts its transaction
    /// and fails it, except BEGIN in a block and COMMIT or ROLLBACK outside
    /// one, which change nothing. Returns `err`.
    fn fail(&mut self, err: EngineError) -> EngineError {
        if matches!(
            err,
            EngineError::AlreadyInTransaction | EngineError::NoTransaction
        ) {
            return err;
        }
        self.state = match mem::replace(&mut self.state, State::Idle) {
            State::InBlock(txn) => {
                // The statement's error is the one to report.
                let _ = self.txn_manager.abort(&txn);
                State::Failed
            }
            state => state,
        };
        err
    }
}

impl Drop for ExecutionEngine {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

/// What a statement that failed with `err` should wait out before running
/// again, if anything.
#[derive(Clone, Copy)]
enum Conflict {
    /// A transaction holding or having written a row.
    Row { rid: Rid, other: TxnId },
    /// A transaction holding a table lock.
    Lock(TxnId),
    /// A DDL change committed since the statement was planned.
    ChangedSince(TxnId),
    /// A plan naming an index dropped since it was made.
    StalePlan,
}

fn conflict(err: &EngineError) -> Option<Conflict> {
    match err {
        EngineError::Execution(ExecutionError::Storage(StorageError::Conflict { rid, other })) => {
            Some(Conflict::Row {
                rid: *rid,
                other: *other,
            })
        }
        EngineError::Execution(ExecutionError::Catalog(CatalogError::LockConflict {
            other,
            ..
        })) => Some(Conflict::Lock(*other)),
        EngineError::Execution(ExecutionError::Catalog(CatalogError::ChangedSince {
            other,
            ..
        })) => Some(Conflict::ChangedSince(*other)),
        EngineError::Execution(ExecutionError::IndexNotFound(_)) => Some(Conflict::StalePlan),
        _ => None,
    }
}

const ROW_QUEUE_SHARDS: usize = 128;

#[repr(align(128))]
struct CachePadded<T>(T);

type RowWaiter = Arc<(Mutex<bool>, Condvar)>;
type RowShardMap = HashMap<Rid, VecDeque<RowWaiter>, IntKeys>;

struct RowQueue {
    shards: Box<[CachePadded<Mutex<RowShardMap>>]>,
}

struct RowGuard<'a> {
    queue: &'a RowQueue,
    rid: Rid,
}

impl RowQueue {
    fn new() -> Self {
        let shards = (0..ROW_QUEUE_SHARDS)
            .map(|_| CachePadded(Mutex::new(HashMap::with_hasher(IntKeys))))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self { shards }
    }

    fn shard(&self, rid: Rid) -> &Mutex<RowShardMap> {
        let key = ((rid.page_id as u32 as u64) << 16) | u64::from(rid.slot);
        let h = (key ^ (key >> 16)).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let idx = ((h >> (u64::BITS - ROW_QUEUE_SHARDS.trailing_zeros())) as usize)
            & (ROW_QUEUE_SHARDS - 1);
        &self.shards[idx].0
    }

    fn acquire(&self, rid: Rid, deadline: Instant) -> Option<RowGuard<'_>> {
        let mut shard = self.shard(rid).lock();
        if let Some(queue) = shard.get_mut(&rid) {
            let waiter = Arc::new((Mutex::new(false), Condvar::new()));
            queue.push_back(Arc::clone(&waiter));
            drop(shard);

            let mut granted = waiter.0.lock();
            while !*granted {
                if waiter.1.wait_until(&mut granted, deadline).timed_out() {
                    // Preserve lock order: always shard -> waiter.0.
                    drop(granted);
                    let mut shard = self.shard(rid).lock();
                    let was_granted = *waiter.0.lock();
                    if was_granted {
                        Self::release_locked(&mut shard, rid);
                    } else if let Some(queue) = shard.get_mut(&rid)
                        && let Some(pos) = queue.iter().position(|w| Arc::ptr_eq(w, &waiter))
                    {
                        queue.remove(pos);
                    }
                    return None;
                }
            }
            return Some(RowGuard { queue: self, rid });
        }
        shard.insert(rid, VecDeque::new());
        drop(shard);
        Some(RowGuard { queue: self, rid })
    }

    fn release_locked(shard: &mut RowShardMap, rid: Rid) {
        if let Some(queue) = shard.get_mut(&rid) {
            if let Some(next) = queue.pop_front() {
                *next.0.lock() = true;
                next.1.notify_one();
            } else {
                shard.remove(&rid);
            }
        }
    }

    #[cfg(test)]
    fn waiter_count(&self, rid: Rid) -> usize {
        self.shard(rid).lock().get(&rid).map_or(0, VecDeque::len)
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.shards.iter().all(|s| s.0.lock().is_empty())
    }
}

impl Drop for RowGuard<'_> {
    fn drop(&mut self) {
        let mut shard = self.queue.shard(self.rid).lock();
        RowQueue::release_locked(&mut shard, self.rid);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;

    use tempfile::TempDir;

    use super::*;

    fn wait_for_waiters(queue: &RowQueue, rid: Rid, expected: usize) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while queue.waiter_count(rid) != expected {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {expected} waiters (got {})",
                queue.waiter_count(rid)
            );
            thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn row_queue_is_fifo_and_cleans_up_on_timeout() {
        let queue = Arc::new(RowQueue::new());
        let rid = Rid::new(7, 3);
        let order = Arc::new(Mutex::new(Vec::new()));

        let guard0 = queue
            .acquire(rid, Instant::now() + Duration::from_secs(5))
            .expect("uncontended acquire succeeds");

        let spawn_waiter = |id: usize, timeout: Duration| {
            let queue = Arc::clone(&queue);
            let order = Arc::clone(&order);
            thread::spawn(move || {
                let guard = queue.acquire(rid, Instant::now() + timeout);
                if let Some(_guard) = guard {
                    order.lock().push(id);
                    true
                } else {
                    false
                }
            })
        };

        let t1 = spawn_waiter(1, Duration::from_secs(5));
        wait_for_waiters(&queue, rid, 1);

        let t2 = spawn_waiter(2, Duration::from_secs(5));
        wait_for_waiters(&queue, rid, 2);

        let t3 = spawn_waiter(3, Duration::from_millis(50));
        wait_for_waiters(&queue, rid, 3);
        assert!(!t3.join().unwrap(), "waiter 3 should time out");
        assert_eq!(queue.waiter_count(rid), 2);

        let t4 = spawn_waiter(4, Duration::from_secs(5));
        wait_for_waiters(&queue, rid, 3);

        drop(guard0);

        assert!(t1.join().unwrap());
        assert!(t2.join().unwrap());
        assert!(t4.join().unwrap());

        assert_eq!(*order.lock(), vec![1, 2, 4]);
        assert!(queue.is_empty());
    }

    #[test]
    fn hot_row_autocommit_updates_all_succeed_without_starvation() {
        const THREADS: usize = 16;
        const UPDATES_PER_THREAD: usize = 20;

        let dir = TempDir::new().unwrap();
        let bpm = storage::open(dir.path().join("test.db"), 64).unwrap().bpm;
        let catalog = Arc::new(Catalog::open(bpm).unwrap());
        let mut engine = ExecutionEngine::new(catalog);

        engine
            .execute_sql("CREATE TABLE counter (id INT PRIMARY KEY, n INT)")
            .unwrap();
        engine
            .execute_sql("INSERT INTO counter VALUES (1, 0)")
            .unwrap();

        let sessions: Vec<_> = (0..THREADS).map(|_| engine.session()).collect();
        let start = Barrier::new(THREADS);
        thread::scope(|s| {
            for mut session in sessions {
                let start = &start;
                s.spawn(move || {
                    let stmt = session
                        .parse("UPDATE counter SET n = n + 1 WHERE id = 1")
                        .unwrap()
                        .remove(0);
                    start.wait();
                    for _ in 0..UPDATES_PER_THREAD {
                        let out = session.execute(&stmt).unwrap();
                        assert_eq!(
                            out,
                            Output::Count {
                                command: "UPDATE",
                                count: 1,
                            }
                        );
                    }
                });
            }
        });

        let out = engine
            .execute_sql("SELECT n FROM counter WHERE id = 1")
            .unwrap();
        match out.as_slice() {
            [Output::Rows { rows, .. }] => {
                assert_eq!(
                    rows,
                    &[vec![Value::Int((THREADS * UPDATES_PER_THREAD) as i32)]]
                );
            }
            other => panic!("unexpected output: {other:?}"),
        }
        assert!(engine.row_queue.is_empty());
    }
}
