//! A log that starts new segments over old ones, under power loss: whatever
//! write, sync, size change, rename or directory sync a crash comes after,
//! and whatever unsynced writes and renames it loses or tears, the reopened
//! log holds exactly the records that were durable, maybe with some written
//! but not yet synced, in order, none of them from a recycled segment's
//! earlier life. And it goes on over the spares it finds.

#[path = "util/crash_fs.rs"]
mod crash_fs;

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io;
use std::ops::RangeInclusive;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use common::Lsn;
use crash_fs::{CrashFs, Lost, next};
use storage::StorageError;
use storage::disk::fs::{Fs, FsFile};
use storage::wal::log::{FIRST_LSN, Log};
use storage::wal::record::{Kind, RecordBuf};

const DIR: &str = "/db";
const LOG: &str = "/db/test.log";

/// Workloads short enough to check a crash after every event of.
const SHORT_SEEDS: RangeInclusive<u64> = 1..=24;
const SHORT_STEPS: usize = 150;

/// Workloads checked at a seeded sample of their events.
const LONG_SEEDS: [u64; 3] = [0x1009, 0x2bad, 0x3c0de];
const LONG_STEPS: usize = 1500;
const SAMPLED: usize = 800;

type Records = Vec<(Lsn, Vec<u8>)>;

fn open(fs: Arc<dyn Fs>, segment: u64) -> Result<Log, StorageError> {
    Log::open(fs, LOG, segment)
}

fn append(log: &Log, body: &[u8]) -> Lsn {
    let mut buf = RecordBuf::new();
    buf.begin(Kind::System, 0);
    buf.body().extend_from_slice(body);
    buf.finish();
    log.append(&buf, |_| {}).unwrap()
}

/// Every durable record, in order.
fn scan(log: &Log) -> Result<Records, StorageError> {
    let mut scan = log.scan(log.first_lsn());
    let mut records = Vec::new();
    while let Some(record) = scan.next_record()? {
        records.push((record.lsn, record.body.to_vec()));
    }
    Ok(records)
}

fn is_spare(path: &Path) -> bool {
    path.to_str()
        .is_some_and(|path| path.starts_with(&format!("{LOG}.spare.")))
}

fn num_spares(fs: &CrashFs) -> usize {
    let files = fs.files_in(DIR.as_ref());
    files.iter().filter(|path| is_spare(path)).count()
}

/// A step that ran from event `began` to event `done` and left the log at
/// `lsn`.
struct Span {
    began: usize,
    done: usize,
    lsn: Lsn,
}

/// The furthest the spans done by moment `n` left the log.
fn done_by(spans: &[Span], n: usize) -> Lsn {
    let done = spans.iter().filter(|span| span.done <= n);
    done.map(|span| span.lsn).fold(FIRST_LSN, Lsn::max)
}

/// The furthest the spans begun by moment `n` may have left the log.
fn begun_by(spans: &[Span], n: usize) -> Lsn {
    let begun = spans.iter().filter(|span| span.began < n);
    begun.map(|span| span.lsn).fold(FIRST_LSN, Lsn::max)
}

/// What a seeded workload did to a log, to judge the files a crash at any
/// moment of it leaves.
struct History {
    seed: u64,
    segment: u64,
    /// Every record appended, by LSN.
    written: BTreeMap<Lsn, Vec<u8>>,
    /// Each flush, leaving the log durable to its LSN.
    flushes: Vec<Span>,
    /// Each checkpoint's removal of segments, leaving the log's first
    /// record at its LSN.
    checkpoints: Vec<Span>,
    /// Most spares the log had at once.
    most_spares: usize,
    /// Segments started over a spare, counted where the spares went down.
    reused: usize,
}

/// Runs `steps` seeded appends, flushes and checkpoints on a log in `fs`,
/// whose events `events` records.
fn run(fs: Arc<dyn Fs>, events: &CrashFs, seed: u64, steps: usize) -> History {
    let mut rng = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    let segment = 100 + next(&mut rng) % 500;
    let log = open(fs, segment).unwrap();
    let mut history = History {
        seed,
        segment,
        written: BTreeMap::new(),
        flushes: Vec::new(),
        checkpoints: Vec::new(),
        most_spares: 0,
        reused: 0,
    };
    for serial in 0..steps as u64 {
        let spares = num_spares(events);
        match next(&mut rng) % 10 {
            0..=5 => {
                let mut body = vec![serial as u8; 8 + (next(&mut rng) % 150) as usize];
                // Equal sizes now and then, so stale records line up with
                // new ones.
                if next(&mut rng).is_multiple_of(2) {
                    body.resize(40, 0);
                }
                body[..8].copy_from_slice(&serial.to_le_bytes());
                history.written.insert(append(&log, &body), body);
            }
            6..=8 => flush(&log, events, &mut history),
            _ => {
                // What a checkpoint does to the log once it is saved. Often
                // every segment but the last goes, several spares at once.
                flush(&log, events, &mut history);
                let (first, durable) = (log.first_lsn(), log.durable_end());
                let lsn = match next(&mut rng) % 2 {
                    0 => durable,
                    _ => first + next(&mut rng) % (durable - first + 1),
                };
                let began = events.num_events();
                log.remove_segments_before(lsn).unwrap();
                history.checkpoints.push(Span {
                    began,
                    done: events.num_events(),
                    lsn: log.first_lsn(),
                });
            }
        }
        let now = num_spares(events);
        history.most_spares = history.most_spares.max(now);
        history.reused += spares.saturating_sub(now);
    }
    history
}

fn flush(log: &Log, events: &CrashFs, history: &mut History) {
    let began = events.num_events();
    log.flush_all().unwrap();
    history.flushes.push(Span {
        began,
        done: events.num_events(),
        lsn: log.durable_end(),
    });
}

/// Which moments of a run to crash at.
enum Moments {
    Every,
    Sample(usize),
}

/// Checks the files a crash at each of `moments` in the run `fs` recorded
/// would leave, losing all, none or some of what was not synced. Returns
/// the number of crash states checked, or the first violation with its seed
/// and crash point.
fn check(history: &History, fs: &CrashFs, moments: Moments) -> Result<usize, String> {
    let events = fs.num_events();
    let chosen = match moments {
        Moments::Every => vec![true; events + 1],
        Moments::Sample(k) => {
            let mut rng = history.seed | 1;
            let mut chosen = vec![false; events + 1];
            for _ in 0..k {
                chosen[next(&mut rng) as usize % (events + 1)] = true;
            }
            chosen
        }
    };
    let mut checked = 0;
    let mut violation = None;
    fs.for_each_moment(|n, moment| {
        if violation.is_some() || !chosen[n] {
            return;
        }
        let seed = history.seed;
        for lost in [
            Lost::Nothing,
            Lost::Everything,
            Lost::Some(seed ^ n as u64),
            Lost::Some(seed.wrapping_add(31 * n as u64)),
        ] {
            if let Err(what) = check_crash(history, n, lost, &moment.crash(lost)) {
                violation = Some(format!(
                    "seed {seed}, crash after event {n} of {events}, losing {lost:?}: {what}"
                ));
                return;
            }
            checked += 1;
        }
    });
    violation.map_or(Ok(checked), Err)
}

/// Checks the log in `image`, which a crash at moment `n` of the run left:
/// it opens with exactly the records `history` says were durable then, maybe
/// with some written but not yet synced, and goes on over the spares.
fn check_crash(history: &History, n: usize, lost: Lost, image: &CrashFs) -> Result<(), String> {
    let log = open(Arc::new(image.clone()), history.segment)
        .map_err(|e| format!("the log does not open: {e}"))?;
    let records = scan(&log).map_err(|e| format!("the log does not scan: {e}"))?;
    let (first, end) = (log.first_lsn(), log.end());

    let removed = done_by(&history.checkpoints, n)..=begun_by(&history.checkpoints, n);
    if !removed.contains(&first) {
        return Err(format!(
            "the log starts at {first}, but checkpoints left its start in {removed:?}"
        ));
    }
    let durable = done_by(&history.flushes, n);
    let written = begun_by(&history.flushes, n);
    if !(durable..=written).contains(&end) {
        return Err(format!(
            "the log ends at {end}, but was durable to {durable} and written to {written}"
        ));
    }
    if matches!(lost, Lost::Everything) && end != durable {
        return Err(format!(
            "the log ends at {end}, but every write past {durable} was lost"
        ));
    }
    let expected: Records = history
        .written
        .range(first..end)
        .map(|(&lsn, body)| (lsn, body.clone()))
        .collect();
    if records != expected {
        return Err(format!(
            "the log holds other records than those written from {first} to {end}"
        ));
    }

    let more = go_on(&log, history.segment).map_err(|e| format!("the log does not go on: {e}"))?;
    drop(log);
    let synced = image.crash_after(image.num_events(), Lost::Everything);
    let after = open(Arc::new(synced), history.segment)
        .and_then(|log| scan(&log))
        .map_err(|e| format!("the log that went on does not open: {e}"))?;
    if after != [records, more].concat() {
        return Err("the log that went on lost records or found old ones".into());
    }
    Ok(())
}

/// Appends and flushes three segments' worth of records, so the log starts
/// segments over the spares the crash left, and returns them.
fn go_on(log: &Log, segment: u64) -> Result<Records, StorageError> {
    let (body, until) = ([0x5a; 100], log.end() + 3 * segment);
    let mut more = Records::new();
    while log.end() < until {
        let lsn = append(log, &body);
        log.flush_to(lsn)?;
        more.push((lsn, body.to_vec()));
    }
    Ok(more)
}

#[test]
fn every_crash_point_of_short_workloads_leaves_exactly_the_durable_records() {
    let (mut crashes, mut most_spares, mut reused) = (0, 0, 0);
    for seed in SHORT_SEEDS {
        let fs = CrashFs::recycling();
        let history = run(Arc::new(fs.clone()), &fs, seed, SHORT_STEPS);
        crashes += check(&history, &fs, Moments::Every).unwrap_or_else(|v| panic!("{v}"));
        most_spares = most_spares.max(history.most_spares);
        reused += history.reused;
    }
    assert!(crashes > 12_000, "only {crashes} crash states");
    assert!(most_spares >= 6, "at most {most_spares} spares at once");
    assert!(reused > 150, "only {reused} segments started over spares");
}

#[test]
fn sampled_crash_points_of_long_workloads_leave_exactly_the_durable_records() {
    let (mut crashes, mut most_spares, mut reused) = (0, 0, 0);
    for seed in LONG_SEEDS {
        let fs = CrashFs::recycling();
        let history = run(Arc::new(fs.clone()), &fs, seed, LONG_STEPS);
        let sample = Moments::Sample(SAMPLED);
        crashes += check(&history, &fs, sample).unwrap_or_else(|v| panic!("{v}"));
        most_spares = most_spares.max(history.most_spares);
        reused += history.reused;
    }
    assert!(crashes > 6000, "only {crashes} crash states");
    assert!(most_spares >= 8, "at most {most_spares} spares at once");
    assert!(reused > 250, "only {reused} segments started over spares");
}

/// A bug in how the log starts a segment over a spare, planted by dropping
/// or moving one of its file operations. In a workload's run the log opens
/// a spare only to start a segment over it, and changes a file's size only
/// to trim the segment before.
#[derive(Clone, Copy, PartialEq)]
enum Bug {
    /// The spare is renamed into place before its new header is synced.
    HeaderSyncedAfterRename,
    /// The segment before keeps a recycled file's old bytes past its end.
    NoTrim,
    /// That trim is not synced.
    TrimNotSynced,
}

struct BuggyFs(CrashFs, Bug);

impl Fs for BuggyFs {
    fn open(&self, path: &Path) -> io::Result<Box<dyn FsFile>> {
        Ok(Box::new(BuggyFile {
            file: self.0.open(path)?,
            bug: self.1,
            spare: is_spare(path),
            trimmed: AtomicBool::new(false),
        }))
    }

    fn read(&self, path: &Path) -> io::Result<Option<Vec<u8>>> {
        self.0.read(path)
    }

    fn replace(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        self.0.replace(path, bytes)
    }

    fn remove(&self, path: &Path) -> io::Result<()> {
        self.0.remove(path)
    }

    fn list(&self, dir: &Path) -> io::Result<Vec<OsString>> {
        self.0.list(dir)
    }

    fn recycles(&self) -> bool {
        true
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.0.rename(from, to)?;
        if self.1 == Bug::HeaderSyncedAfterRename && is_spare(from) {
            self.0.open(to)?.sync()?;
        }
        Ok(())
    }
}

struct BuggyFile {
    file: Box<dyn FsFile>,
    bug: Bug,
    spare: bool,
    trimmed: AtomicBool,
}

impl FsFile for BuggyFile {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        self.file.read_at(buf, offset)
    }

    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        self.file.write_at(buf, offset)
    }

    fn size(&self) -> io::Result<u64> {
        self.file.size()
    }

    fn set_size(&self, size: u64) -> io::Result<()> {
        if self.bug == Bug::NoTrim {
            return Ok(());
        }
        self.trimmed.store(true, Ordering::Relaxed);
        self.file.set_size(size)
    }

    fn sync(&self) -> io::Result<()> {
        let dropped = match self.bug {
            Bug::HeaderSyncedAfterRename => self.spare,
            Bug::NoTrim => false,
            Bug::TrimNotSynced => self.trimmed.swap(false, Ordering::Relaxed),
        };
        if dropped { Ok(()) } else { self.file.sync() }
    }

    fn try_lock(&self) -> io::Result<bool> {
        self.file.try_lock()
    }
}

/// Asserts that a crash in the short workloads, which show no violation on
/// a sound fs, shows one on an fs with `bug`.
fn assert_caught(bug: Bug) {
    let caught = SHORT_SEEDS.into_iter().any(|seed| {
        let fs = CrashFs::recycling();
        let history = run(Arc::new(BuggyFs(fs.clone(), bug)), &fs, seed, SHORT_STEPS);
        check(&history, &fs, Moments::Every).is_err()
    });
    assert!(caught, "no crash showed the bug");
}

#[test]
fn a_spare_renamed_into_place_before_its_header_is_synced_is_caught() {
    assert_caught(Bug::HeaderSyncedAfterRename);
}

#[test]
fn a_segment_not_trimmed_before_the_next_starts_is_caught() {
    assert_caught(Bug::NoTrim);
}

#[test]
fn a_trim_not_synced_before_the_next_segment_starts_is_caught() {
    assert_caught(Bug::TrimNotSynced);
}
