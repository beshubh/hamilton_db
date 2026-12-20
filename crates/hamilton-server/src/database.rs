//! The database the server runs: its files, buffer pool and catalog, and
//! the sessions that run statements on them, one per connection.

use std::fmt;
use std::marker::PhantomData;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use catalog::{Catalog, SWEEP_BATCH, Swept};
use common::{DataType, Value};
use parser::Statement;
use planner::{Described, EngineError, ExecutionEngine, Output, TransactionStatus};
use storage::Storage;
use storage::buffer::buffer_pool_manager::DEFAULT_POOL_SIZE;
use storage::concurrency::transaction_manager::TransactionManager;
use storage::disk::fs::{Fs, OsFs, RecyclingFs};
use storage::wal::{
    CHECKPOINT_INTERVAL, MAX_SPARES, MAX_WAL_SIZE, MIN_WAL_SIZE, SEGMENT_SIZE, WalOptions,
};

/// How `Database::open_with` opens a database.
#[derive(Clone, Debug)]
pub struct Options {
    /// Frames in the buffer pool.
    pub pool_size: usize,
    /// Log growth that starts a new log segment.
    pub log_segment_size: u64,
    /// Writes new log segments over old ones instead of removing those.
    pub recycle_log: bool,
    /// Retired log segments are kept to be written over up to this many
    /// bytes, however little the log needed lately.
    pub wal_min_size: u64,
    /// The live log stays under this: a checkpoint is taken when it grows by
    /// half of it. Spare segments hold at most this much more.
    pub wal_max_size: u64,
    /// Most retired segments kept to be written over.
    pub wal_max_spares: usize,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            pool_size: DEFAULT_POOL_SIZE,
            log_segment_size: SEGMENT_SIZE,
            recycle_log: true,
            wal_min_size: MIN_WAL_SIZE,
            wal_max_size: MAX_WAL_SIZE,
            wal_max_spares: MAX_SPARES,
        }
    }
}

pub struct Database {
    storage: Storage,
    catalog: Arc<Catalog>,
    /// Never runs a statement. Sessions are made from it so that they share
    /// its transaction manager.
    root: ExecutionEngine,
    swept: Option<Swept>,
}

impl Database {
    /// Opens the database stored at `path`, creating it if there is none,
    /// recovers what a crash left behind, and collects the garbage that
    /// garbage collection lost with the restart (`Catalog::sweep`), unless
    /// the last shutdown left none. Its `.meta` file, log segments and, after
    /// a clean shutdown, its `.clean` marker sit next to it. Fails if
    /// another process has it open.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with(path, &Options::default())
    }

    /// `open` as `options` say.
    pub fn open_with(path: impl AsRef<Path>, options: &Options) -> Result<Self> {
        let started = Instant::now();
        let fs: Arc<dyn Fs> = if options.recycle_log {
            Arc::new(RecyclingFs(Arc::new(OsFs)))
        } else {
            Arc::new(OsFs)
        };
        let storage = storage::wal::open_with_options(
            fs,
            path,
            options.pool_size,
            Some(CHECKPOINT_INTERVAL),
            WalOptions {
                segment_size: options.log_segment_size,
                min_size: options.wal_min_size,
                max_size: options.wal_max_size,
                max_spares: options.wal_max_spares,
            },
        )?;
        log::info!("recovered in {} ms", started.elapsed().as_millis());
        let catalog = Arc::new(Catalog::open(Arc::clone(&storage.bpm))?);
        let root = ExecutionEngine::new(Arc::clone(&catalog));
        let swept = match storage.shutdown_was_clean() {
            true => {
                log::info!("skipped the sweep: the last shutdown was clean");
                None
            }
            false => {
                let started = Instant::now();
                let scope = storage.bpm.sweep().scope();
                let swept = catalog.sweep(root.transaction_manager(), SWEEP_BATCH)?;
                match scope.full {
                    true => log::info!(
                        "swept every page of the database: the saved sweep state was missing or past its cap"
                    ),
                    false => log::info!(
                        "swept {} of the database's {} pages and {} retired index entries",
                        scope.pages,
                        storage.bpm.disk_manager().next_page_id(),
                        scope.entries,
                    ),
                }
                log::info!(
                    "swept {} dead tuples and {} index entries in {} ms",
                    swept.tuples,
                    swept.entries,
                    started.elapsed().as_millis()
                );
                Some(swept)
            }
        };
        Ok(Self {
            storage,
            catalog,
            root,
            swept,
        })
    }

    /// See [`ExecutionEngine::with_conflict_timeout`]. Zero turns retrying
    /// off.
    pub fn with_conflict_timeout(self, timeout: Duration) -> Self {
        Self {
            root: self.root.with_conflict_timeout(timeout),
            ..self
        }
    }

    pub fn catalog(&self) -> &Arc<Catalog> {
        &self.catalog
    }

    /// What the startup sweep collected when this database was opened, or
    /// `None` if the last shutdown left no garbage and it was skipped.
    pub fn swept(&self) -> Option<Swept> {
        self.swept
    }

    /// A new session, outside a transaction block.
    pub fn session(&self) -> Session<'_> {
        Session {
            db: PhantomData,
            engine: self.root.session(),
        }
    }

    /// Collects every piece of garbage left, saves the sequences, takes a
    /// checkpoint and closes the files, so the next open has nothing to
    /// recover, skips no identity value and, once the garbage really is all
    /// in, skips its sweep. Every session has been dropped by now, rolling
    /// back the blocks they had open, so no transaction is running.
    ///
    /// Collecting means draining the queue and sweeping the system tables,
    /// whose dead rows never join it. Both are cheap: the queue is in
    /// memory and the system tables hold the schema, not the data.
    pub fn close(self) -> Result<()> {
        let started = Instant::now();
        let collected = collect_garbage(self.root.transaction_manager(), &self.catalog);
        let ms = started.elapsed().as_millis();
        // Dropping the last engine stops the garbage collector, which
        // writes pages.
        drop(self.root);
        self.catalog.save_sequences()?;
        match collected {
            Ok(true) => {
                log::info!("collected the garbage left in {ms} ms");
                self.storage.close_drained()?;
            }
            Ok(false) => {
                log::warn!("kept some garbage after {ms} ms, so the next open sweeps");
                self.storage.close()?;
            }
            Err(e) => {
                log::warn!("collecting the garbage left failed, so the next open sweeps: {e}");
                self.storage.close()?;
            }
        }
        Ok(())
    }
}

/// Collects all the garbage a shutdown can, and returns whether that was
/// all there is, so the next open may skip its sweep. See
/// [`TransactionManager::drain_garbage`] and [`Catalog::sweep_system`] for
/// what each half leaves behind.
fn collect_garbage(tm: &TransactionManager, catalog: &Catalog) -> Result<bool> {
    let drained = tm.drain_garbage()?;
    log::info!("swept {} dead catalog rows", catalog.sweep_system(tm)?);
    Ok(drained)
}

/// One connection's statements and transaction state. Dropping it rolls
/// back the block it has open.
pub struct Session<'db> {
    db: PhantomData<&'db Database>,
    engine: ExecutionEngine,
}

impl Session<'_> {
    pub fn status(&self) -> TransactionStatus {
        self.engine.status()
    }

    /// Runs the statements in `sql` in order, handing each one's output to
    /// `each`, and stops at the first that fails.
    pub fn execute(&mut self, sql: &str, mut each: impl FnMut(Output)) -> Result<(), Error> {
        let stmts = self.engine.parse(sql)?;
        for stmt in &stmts {
            each(self.engine.execute(stmt)?);
        }
        Ok(())
    }

    /// See [`ExecutionEngine::prepare`].
    pub fn prepare(
        &mut self,
        sql: &str,
        given: &[Option<DataType>],
    ) -> Result<Option<(Statement, Described)>, Error> {
        Ok(self.engine.prepare(sql, given)?)
    }

    /// Runs a prepared statement with `$n` bound to `parameters[n - 1]`.
    pub fn execute_prepared(
        &mut self,
        stmt: &Statement,
        parameters: &[Value],
    ) -> Result<Output, Error> {
        Ok(self.engine.execute_with(stmt, parameters)?)
    }
}

/// Also keeps the database borrowed until the session is gone, so `close`
/// can't run while its engine still holds the transaction manager.
impl Drop for Session<'_> {
    fn drop(&mut self) {
        // The block's own error is the one that mattered; this is cleanup.
        let _ = self.engine.close();
    }
}

/// Why a statement failed.
#[derive(Debug)]
pub enum Error {
    Engine(EngineError),
}

impl From<EngineError> for Error {
    fn from(err: EngineError) -> Self {
        Error::Engine(err)
    }
}

impl fmt::Display for Error {
    /// The error and every error behind it, as `a: b: c`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let err: &dyn std::error::Error = match self {
            Error::Engine(err) => err,
        };
        write!(f, "{err}")?;
        let mut source = err.source();
        while let Some(err) = source {
            write!(f, ": {err}")?;
            source = err.source();
        }
        Ok(())
    }
}
