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
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

pub use mtr::{Logged, Mtr, MtrPage};
pub use op::PageOp;
pub use txn_log::TxnLog;

use crate::buffer::buffer_pool_manager::BufferPoolManager;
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
pub const MAX_SPARES: usize = 32;

/// How large the log's files grow, and how many retired segments it keeps
/// to write over (see `Log::keeps`). A segment counts as `segment_size`
/// bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WalOptions {
    /// A batch starts a new segment once the last holds this many bytes.
    pub segment_size: u64,
    /// Spares are kept up to this many bytes, however little the log needed
    /// lately.
    pub min_size: u64,
    /// The live log stays under this: a checkpoint is taken once it grows by
    /// half of it. Spares hold at most this much more. Each checkpoint
    /// writes every dirty page, and the first change to each page after it
    /// logs a full page image, so taking them often floods the disk and the
    /// log under random writes.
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

/// An open database: its buffer pool, and the thread that takes its
/// checkpoints. Dropping it stops the thread and writes nothing, as a crash
/// would; `close` takes a sharp checkpoint first.
pub struct Storage {
    pub bpm: Arc<BufferPoolManager>,
    checkpointer: Option<Checkpointer>,
    clean: CleanMarker,
    shutdown_was_clean: bool,
}

impl Storage {
    /// Stops the checkpoints and takes a sharp one, so the next open has
    /// nothing to redo. Nothing else may still be changing pages.
    pub fn close(mut self) -> Result<()> {
        drop(self.checkpointer.take());
        self.bpm.checkpoint()
    }

    /// `close`, and then the record that this shutdown left no garbage
    /// behind, which lets the next open skip the startup sweep (see
    /// `docs/internals/recovery.md`).
    ///
    /// Only for a caller that has collected everything garbage collection
    /// was given, with `TransactionManager::drain_garbage`. The record goes
    /// in last, so it is there only once every page this run wrote is.
    pub fn close_drained(self) -> Result<()> {
        let clean = self.clean.clone();
        // The checkpoint then saves a sweep state with nothing in it, which
        // is what the marker promises; see `crate::sweep`.
        self.bpm.sweep().collected();
        self.close()?;
        clean.record()
    }

    /// Whether the last shutdown recorded that it left no garbage, in which
    /// case this open may skip the startup sweep. False after a crash, and
    /// false again at the next open, because opening takes the record.
    pub fn shutdown_was_clean(&self) -> bool {
        self.shutdown_was_clean
    }
}

/// The `app.clean` file beside the database. It is there only while the
/// last shutdown's promise that it left no garbage for the startup sweep
/// still holds: the open that reads it removes it.
#[derive(Clone)]
struct CleanMarker {
    fs: Arc<dyn Fs>,
    path: PathBuf,
}

impl CleanMarker {
    /// Whether the last shutdown left the marker, having durably removed it
    /// first. So a crash from here on leaves no marker, and the open it
    /// follows sweeps.
    fn take(&self) -> Result<bool> {
        if self.fs.read(&self.path)?.is_none() {
            return Ok(false);
        }
        self.fs.remove(&self.path)?;
        Ok(true)
    }

    /// Leaves the marker, durably. Its contents say nothing; being there is
    /// the whole message.
    fn record(&self) -> Result<()> {
        Ok(self.fs.replace(&self.path, &[])?)
    }
}

/// Opens the database stored at `path`, creating it if there is none, with
/// `pool_size` frames. Its `.meta` file and its log's segments, from
/// `.log.00000001` on, sit next to it. Recovers whatever a crash left behind
/// first: every change the log holds is back in the pages when this
/// returns, and `shutdown_was_clean` says whether a crash is what it
/// followed. Fails with `DatabaseLocked` if another process has it open.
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
/// interval it takes none. Fails with `InvalidWalOptions`, before it touches a
/// file, if `wal` is invalid.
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
    let clean = CleanMarker {
        fs: Arc::clone(&fs),
        path: path.with_extension("clean"),
    };
    // Taken under the database's lock and before anything here writes, so
    // every crash past this point sweeps.
    let shutdown_was_clean = clean.take()?;
    let log = Log::open_with(fs, path.with_extension("log"), wal)?;
    let bpm = Arc::new(BufferPoolManager::new(pool_size, disk, log));
    recovery::recover(&bpm)?;
    let checkpointer = checkpoint_interval
        .map(|interval| Checkpointer::start(Arc::clone(&bpm), interval, wal.checkpoint_growth()));
    Ok(Storage {
        bpm,
        checkpointer,
        clean,
        shutdown_was_clean,
    })
}

/// Stops the process on a failure that leaves a change in memory the log
/// cannot account for. Unwinding would let the change reach disk, or let a
/// caller take back a commit that a crash keeps; recovery finishes the work
/// from the log instead.
pub(crate) fn fatal_at(target: &str, why: fmt::Arguments<'_>) -> ! {
    if ::log::log_enabled!(target: target, ::log::Level::Error) {
        ::log::error!(target: target, "FATAL: {why}");
        ::log::logger().flush();
    } else {
        let _ = writeln!(std::io::stderr(), "hamilton: FATAL: {why}");
    }
    std::process::abort()
}

macro_rules! fatal {
    ($($arg:tt)*) => {
        $crate::wal::fatal_at(module_path!(), format_args!($($arg)*))
    };
}
pub(crate) use fatal;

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
            fatal!("panicked while {}", self.0);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    #[test]
    fn fatal_says_why_without_a_logger() {
        const CHILD: &str = "HAMILTON_TEST_FATAL";
        if std::env::var_os(CHILD).is_some() {
            super::fatal!("the reason");
        }
        let out = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "wal::tests::fatal_says_why_without_a_logger"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(!out.status.success());
        assert_eq!(
            String::from_utf8_lossy(&out.stderr),
            "hamilton: FATAL: the reason\n"
        );
    }
}
