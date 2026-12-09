//! The write-ahead log, checkpoints and restart recovery.
//!
//! See docs/internals/recovery.md.

pub mod checkpoint;
pub mod log;
pub mod mtr;
pub mod op;
pub mod record;
mod recovery;
pub mod txn_log;
pub(crate) mod undo;

use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

pub use mtr::{Logged, Mtr, MtrPage};
pub use op::PageOp;
pub use txn_log::TxnLog;

use crate::buffer::buffer_pool_manager::BufferPoolManager;
use crate::buffer::flusher::Flusher;
use crate::disk::disk_manager::DiskManager;
use crate::disk::fs::{Fs, OsFs};
use crate::error::{Result, StorageError};
use checkpoint::Checkpointer;
use log::Log;

/// How often `open` has a fuzzy checkpoint taken.
pub const CHECKPOINT_INTERVAL: Duration = Duration::from_secs(300);

/// The size `open` lets a log segment grow to before starting the next.
/// Starting a segment costs two syncs on the flush that needs it, and
/// removing one costs a directory sync.
pub const SEGMENT_SIZE: u64 = 64 << 20;

/// `WalOptions`' defaults for the rest.
pub const MIN_WAL_SIZE: u64 = 250 << 20;
pub const MAX_WAL_SIZE: u64 = 1 << 30;
pub const MAX_SPARES: usize = 16;

/// How large the log's files grow, and how many retired segments it keeps
/// to write over (see `Log::keeps`). Sizes count the live and spare
/// segments together, a segment as `segment_size` bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WalOptions {
    /// A batch starts a new segment once the last holds this many bytes.
    pub segment_size: u64,
    /// Retired segments are kept as spares while the log stays at most this
    /// large, however little it needed lately.
    pub min_size: u64,
    /// A checkpoint is taken once the log grows by this much, and spares
    /// never make the log larger. Each checkpoint writes every dirty page,
    /// and the first change to each page after it logs a full page image,
    /// so taking them often floods the disk and the log under random writes.
    pub max_size: u64,
    /// Most spares kept; 0 keeps none.
    pub max_spares: usize,
}

impl Default for WalOptions {
    fn default() -> Self {
        Self {
            segment_size: SEGMENT_SIZE,
            min_size: MIN_WAL_SIZE,
            max_size: MAX_WAL_SIZE,
            max_spares: MAX_SPARES,
        }
    }
}

impl WalOptions {
    pub(crate) fn checkpoint_growth(&self) -> u64 {
        (self.max_size / 2).max(self.segment_size)
    }

    /// The defaults with segments of `segment_size`, each size bound raised
    /// to one segment if it is smaller.
    pub fn with_segment_size(segment_size: u64) -> Self {
        Self {
            segment_size,
            min_size: MIN_WAL_SIZE.max(segment_size),
            max_size: MAX_WAL_SIZE.max(segment_size),
            max_spares: MAX_SPARES,
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        let Self {
            segment_size,
            min_size,
            max_size,
            ..
        } = *self;
        let invalid = |msg: String| Err(StorageError::InvalidWalOptions(msg));
        if min_size > max_size {
            return invalid(format!(
                "the minimum size {min_size} is above the maximum size {max_size}"
            ));
        }
        if min_size < segment_size {
            return invalid(format!(
                "the minimum size {min_size} is below the segment size {segment_size}"
            ));
        }
        Ok(())
    }
}

/// An open database: its buffer pool, and the threads that take its
/// checkpoints and flush its pages. Dropping it stops the threads and writes
/// nothing more, as a crash would; `close` takes a sharp checkpoint first.
pub struct Storage {
    pub bpm: Arc<BufferPoolManager>,
    checkpointer: Option<Checkpointer>,
    flusher: Option<Flusher>,
}

impl Storage {
    /// Starts a thread that writes back the pages the buffer pool will evict
    /// next, so that misses find clean frames (`buffer::flusher`).
    pub fn start_flusher(&mut self) {
        if self.flusher.is_none() {
            self.flusher = Some(Flusher::start(Arc::clone(&self.bpm)));
        }
    }

    /// Stops the checkpoints and takes a sharp one, so the next open has
    /// nothing to redo. Nothing else may still be changing pages.
    pub fn close(mut self) -> Result<()> {
        drop(self.flusher.take());
        drop(self.checkpointer.take());
        self.bpm.checkpoint()
    }
}

/// Opens the database stored at `path`, creating it if there is none, with
/// `pool_size` frames. Its `.meta` file and its log's segments, from
/// `.log.00000001` on, sit next to it. Recovers whatever a crash left behind
/// first: every change the log holds is back in the pages when this
/// returns. Fails with `DatabaseLocked` if another process has it open.
pub fn open(path: impl AsRef<Path>, pool_size: usize) -> Result<Storage> {
    open_with_options(
        Arc::new(OsFs),
        path,
        pool_size,
        Some(CHECKPOINT_INTERVAL),
        WalOptions::default(),
    )
}

/// `open_with_options` with `WalOptions::with_segment_size(segment_size)`.
pub fn open_with(
    fs: Arc<dyn Fs>,
    path: impl AsRef<Path>,
    pool_size: usize,
    checkpoint_interval: Option<Duration>,
    segment_size: u64,
) -> Result<Storage> {
    open_with_options(
        fs,
        path,
        pool_size,
        checkpoint_interval,
        WalOptions::with_segment_size(segment_size),
    )
}

/// `open` on the files of `fs`, with the log sized by `wal`, taking a fuzzy
/// checkpoint every `checkpoint_interval`, or sooner once the log grows by
/// half of `wal.max_size`: a checkpoint keeps the log back to the one before,
/// so the live log then stays under `max_size`, with room for spares. With no
/// interval it takes none. Fails with
/// `InvalidWalOptions`, before it touches a file, if `wal` is invalid.
pub fn open_with_options(
    fs: Arc<dyn Fs>,
    path: impl AsRef<Path>,
    pool_size: usize,
    checkpoint_interval: Option<Duration>,
    wal: WalOptions,
) -> Result<Storage> {
    wal.validate()?;
    let path = path.as_ref();
    // Opening the log writes to it, so it waits for the disk manager to
    // lock the database.
    let disk = Arc::new(DiskManager::open(Arc::clone(&fs), path)?);
    let log = Log::open_with(fs, path.with_extension("log"), wal)?;
    let bpm = Arc::new(BufferPoolManager::new(pool_size, disk, log));
    recovery::recover(&bpm)?;
    let checkpointer = checkpoint_interval
        .map(|interval| Checkpointer::start(Arc::clone(&bpm), interval, wal.checkpoint_growth()));
    Ok(Storage {
        bpm,
        checkpointer,
        flusher: None,
    })
}

/// Stops the process on a failure that leaves a change in memory the log
/// cannot account for. Unwinding would let the change reach disk, or let a
/// caller take back a commit that a crash keeps; recovery finishes the work
/// from the log instead.
pub(crate) fn fatal(why: fmt::Arguments<'_>) -> ! {
    eprintln!("hamilton: {why}");
    std::process::abort()
}

/// Runs `f` until it gets a frame. Work that must finish once begun, such
/// as stamping a durable commit or undoing a write, would otherwise stop
/// the process when other transactions briefly pin every frame.
pub(crate) fn when_a_frame_is_free<T>(mut f: impl FnMut() -> Result<T>) -> Result<T> {
    loop {
        match f() {
            Err(crate::error::StorageError::NoFreeFrame) => std::thread::yield_now(),
            result => return result,
        }
    }
}

/// Stops the process if dropped while unwinding, for work that must not
/// stop halfway once it began, such as stamping a commit that is durable.
pub(crate) struct NoUnwind(pub(crate) &'static str);

impl Drop for NoUnwind {
    fn drop(&mut self) {
        if std::thread::panicking() {
            fatal(format_args!("panicked while {}", self.0));
        }
    }
}
