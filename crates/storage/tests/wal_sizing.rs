//! The log's size bounds: the retired segments it keeps to write over, and
//! the growth that has a checkpoint taken.

use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::PageId;
use storage::buffer::arc_replacer::AccessType;
use storage::buffer::buffer_pool_manager::BufferPoolManager;
use storage::disk::fs::{Fs, OsFs, RecyclingFs};
use storage::page::page_header::PageHeader;
use storage::wal::log::Log;
use storage::wal::record::{Kind, RecordBuf};
use storage::wal::{Logged, WalOptions};
use storage::{Storage, StorageError};
use tempfile::TempDir;

/// Small enough that a few records fill a segment.
const SEGMENT: u64 = 1000;

fn recycling() -> Arc<dyn Fs> {
    Arc::new(RecyclingFs(Arc::new(OsFs)))
}

fn sizes(min_size: u64, max_size: u64, max_spares: usize) -> WalOptions {
    WalOptions {
        segment_size: SEGMENT,
        min_size,
        max_size,
        max_spares,
    }
}

fn open_log(dir: &TempDir, sizes: WalOptions) -> Log {
    Log::open_with(recycling(), dir.path().join("t.log"), sizes).unwrap()
}

/// The numbers of live segment files and of spare files of the log named
/// `name` in `dir`.
fn files(dir: &Path, name: &str) -> (usize, usize) {
    let (mut live, mut spares) = (0, 0);
    for entry in fs::read_dir(dir).unwrap() {
        let file = entry.unwrap().file_name().into_string().unwrap();
        let Some(rest) = file.strip_prefix(name).and_then(|r| r.strip_prefix('.')) else {
            continue;
        };
        if rest.starts_with("spare.") {
            spares += 1;
        } else if rest.bytes().all(|b| b.is_ascii_digit()) {
            live += 1;
        }
    }
    (live, spares)
}

/// Appends records, each flushed alone, until the log has `n` segments.
fn grow_to(dir: &TempDir, log: &Log, n: usize) {
    let mut buf = RecordBuf::new();
    while files(dir.path(), "t.log").0 < n {
        buf.begin(Kind::System, 0);
        buf.body().extend_from_slice(&[7; 200]);
        buf.finish();
        let lsn = log.append(&buf, |_| {}).unwrap();
        log.flush_to(lsn).unwrap();
    }
}

/// What a checkpoint does to the log once it needs only the last segment.
fn checkpoint(log: &Log) {
    log.remove_segments_before(log.end()).unwrap();
}

#[test]
fn spares_never_exceed_max_spares() {
    let dir = TempDir::new().unwrap();
    let log = open_log(&dir, sizes(SEGMENT, 100 * SEGMENT, 3));
    for _ in 0..3 {
        grow_to(&dir, &log, 12);
        checkpoint(&log);
        assert_eq!(files(dir.path(), "t.log"), (1, 3));
    }
    drop(log);

    let log = open_log(&dir, sizes(SEGMENT, 100 * SEGMENT, 1));
    assert_eq!(files(dir.path(), "t.log"), (1, 1), "reopened with fewer");
    drop(log);

    let log = open_log(&dir, sizes(SEGMENT, 100 * SEGMENT, 0));
    assert_eq!(files(dir.path(), "t.log"), (1, 0), "reopened with none");
    grow_to(&dir, &log, 6);
    checkpoint(&log);
    assert_eq!(files(dir.path(), "t.log"), (1, 0));
}

#[test]
fn spares_never_make_the_log_larger_than_max_size() {
    let dir = TempDir::new().unwrap();
    let log = open_log(&dir, sizes(2 * SEGMENT, 5 * SEGMENT, 16));
    for _ in 0..3 {
        grow_to(&dir, &log, 12);
        checkpoint(&log);
        // The live segment and four spares make five segments, `max_size`.
        assert_eq!(files(dir.path(), "t.log"), (1, 4));
    }
    drop(log);

    open_log(&dir, sizes(2 * SEGMENT, 3 * SEGMENT, 16));
    assert_eq!(files(dir.path(), "t.log"), (1, 2), "reopened smaller");
}

/// Grows the log to twelve segments, then runs `quiet` checkpoints that each
/// find the log one segment longer than the last left it.
fn burst_then_quiet(min_size: u64, quiet: usize) -> (usize, usize) {
    let dir = TempDir::new().unwrap();
    let log = open_log(&dir, sizes(min_size, 100 * SEGMENT, 16));
    grow_to(&dir, &log, 12);
    checkpoint(&log);
    assert_eq!(files(dir.path(), "t.log"), (1, 11), "after the burst");
    for _ in 0..quiet {
        grow_to(&dir, &log, 2);
        checkpoint(&log);
    }
    files(dir.path(), "t.log")
}

#[test]
fn spares_shrink_toward_what_the_log_needs_but_not_below_min_size() {
    assert_eq!(burst_then_quiet(SEGMENT, 40), (1, 1));
    assert_eq!(burst_then_quiet(6 * SEGMENT, 40), (1, 5));
}

#[test]
fn sizes_that_contradict_each_other_are_rejected_before_any_file_is_made() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("test.db");
    let mb = 1 << 20;
    let wal = |segment_size, min_size, max_size| WalOptions {
        segment_size,
        min_size,
        max_size,
        max_spares: 16,
    };
    for wal in [
        wal(mb, 4 * mb, 2 * mb),
        wal(mb, mb / 2, 4 * mb),
        wal(mb, mb / 2, mb / 2),
    ] {
        match storage::wal::open_with_options(recycling(), &db, 16, None, wal) {
            Err(StorageError::InvalidWalOptions(_)) => {}
            Err(e) => panic!("{wal:?}: {e}"),
            Ok(_) => panic!("{wal:?} accepted"),
        }
        let log = Log::open_with(recycling(), dir.path().join("t.log"), wal);
        assert!(
            matches!(log, Err(StorageError::InvalidWalOptions(_))),
            "{wal:?}"
        );
    }
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0, "files made");

    let wal = WalOptions {
        max_spares: 0,
        ..wal(mb, mb, mb)
    };
    storage::wal::open_with_options(recycling(), &db, 16, None, wal).unwrap();
}

const AT: usize = PageHeader::SIZE;

/// Logs a whole page image of `page_id`, holding `value`.
fn write(bpm: &BufferPoolManager, page_id: PageId, value: u64) {
    let mtr = bpm.mtr(Logged::System);
    mtr.write_page(page_id).unwrap().raw_mut()[AT..][..8].copy_from_slice(&value.to_le_bytes());
    mtr.commit().unwrap();
}

fn value(bpm: &BufferPoolManager, page_id: PageId) -> u64 {
    let page = bpm.read_page(page_id, AccessType::Unknown);
    u64::from_le_bytes(page.get_data()[AT..][..8].try_into().unwrap())
}

/// Identifies the `.meta` file, which every checkpoint replaces.
fn meta_file(storage: &Path) -> (u64, i64) {
    let meta = fs::metadata(storage.with_extension("meta")).unwrap();
    (meta.ino(), meta.mtime_nsec())
}

/// Writes page images until the log has grown by `bytes` since `start`.
fn grow_log_by(storage: &Storage, page: PageId, start: u64, bytes: u64) {
    let log = storage.bpm.log();
    while log.end() - start < bytes {
        write(&storage.bpm, page, log.end());
    }
}

#[test]
fn a_checkpoint_is_taken_once_the_log_grows_by_max_size() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("test.db");
    // A checkpoint every 16 segments would be one every 4 MiB.
    let wal = WalOptions {
        segment_size: 256 << 10,
        min_size: 256 << 10,
        max_size: 2 << 20,
        max_spares: 16,
    };
    let hour = Some(Duration::from_secs(3600));
    let storage = storage::wal::open_with_options(recycling(), &db, 64, hour, wal).unwrap();
    let page = storage.bpm.new_page();
    let opened = meta_file(&db);
    let start = storage.bpm.log().end();

    grow_log_by(&storage, page, start, wal.max_size / 2);
    // The checkpoint thread looks at the log every second.
    std::thread::sleep(Duration::from_millis(2500));
    assert_eq!(meta_file(&db), opened, "a checkpoint before max_size");

    // Past it by a little: the thread reads where the log ends once it runs.
    grow_log_by(&storage, page, start, wal.max_size + (64 << 10));
    let waited = Instant::now();
    while meta_file(&db) == opened {
        assert!(waited.elapsed() < Duration::from_secs(5), "no checkpoint");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn recovery_reads_segments_written_over_spares() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("test.db");
    let wal = WalOptions {
        segment_size: 16 << 10,
        min_size: 16 << 10,
        max_size: 1 << 20,
        max_spares: 16,
    };
    let open = || storage::wal::open_with_options(recycling(), &db, 16, None, wal).unwrap();
    let storage = open();
    let pages: Vec<PageId> = (0..8).map(|_| storage.bpm.new_page()).collect();
    let mut expected = vec![0; pages.len()];
    let mut written = 0;
    // Only a batch starts a segment, so a segment holds whole batches.
    let mut write_batches = |storage: &Storage, batches: usize, per_batch: usize| {
        for _ in 0..batches * per_batch {
            let i = written % pages.len();
            written += 1;
            expected[i] = written as u64;
            write(&storage.bpm, pages[i], expected[i]);
            if written % per_batch == 0 {
                storage.bpm.log().flush_all().unwrap();
            }
        }
    };
    write_batches(&storage, 16, 3);
    storage.bpm.checkpoint().unwrap();
    let (_, spares) = files(dir.path(), "test.log");
    assert!(spares >= 5, "{spares} spares");

    // Smaller batches end each segment written over a spare before the
    // spare's file did, and the last segment in the middle of one.
    write_batches(&storage, 13, 1);
    let (_, left) = files(dir.path(), "test.log");
    assert!(left > 0 && left < spares, "{left} of {spares} spares left");
    drop(storage);

    let storage = open();
    for (&page, &value_written) in pages.iter().zip(&expected) {
        assert_eq!(value(&storage.bpm, page), value_written, "page {page}");
    }
}
