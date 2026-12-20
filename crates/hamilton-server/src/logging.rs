//! Non-blocking stderr logging with per-target level filtering.

use std::fmt;
use std::io::Write;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use common::timestamp::Millis;

const QUEUE_CAPACITY: usize = 1024;
const FLUSH_TIMEOUT: Duration = Duration::from_millis(500);

/// Which records are logged: a default level plus optional `target=level`
/// overrides (longest matching module prefix wins).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Filter {
    default: log::LevelFilter,
    targets: Vec<(String, log::LevelFilter)>,
}

impl Default for Filter {
    fn default() -> Self {
        Self {
            default: log::LevelFilter::Warn,
            targets: Vec::new(),
        }
    }
}

impl Filter {
    pub fn max_level(&self) -> log::LevelFilter {
        self.targets
            .iter()
            .map(|&(_, level)| level)
            .fold(self.default, std::cmp::max)
    }

    pub fn enabled(&self, target: &str, level: log::Level) -> bool {
        let matched = self
            .targets
            .iter()
            .filter(|(prefix, _)| target_matches(target, prefix))
            .max_by_key(|(prefix, _)| prefix.len())
            .map_or(self.default, |&(_, level)| level);
        level <= matched
    }
}

fn target_matches(target: &str, prefix: &str) -> bool {
    target
        .strip_prefix(prefix)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with("::"))
}

impl FromStr for Filter {
    type Err = String;

    fn from_str(spec: &str) -> Result<Self, Self::Err> {
        let trimmed = spec.trim();
        if trimmed.is_empty() {
            return Err(
                "must be off, error, warn, info, debug, trace, or target=level directives"
                    .to_owned(),
            );
        }
        let mut default = log::LevelFilter::Warn;
        let mut targets: Vec<(String, log::LevelFilter)> = Vec::new();
        for entry in trimmed.split(',') {
            let entry = entry.trim();
            if entry.is_empty() {
                return Err(format!("empty directive in {spec:?}"));
            }
            if let Some((target, level)) = entry.split_once('=') {
                let target = target.trim();
                let level = parse_level(level.trim(), spec)?;
                if target.is_empty() || target.chars().any(char::is_whitespace) {
                    return Err(format!("invalid log target {target:?} in {spec:?}"));
                }
                if let Some(existing) = targets.iter_mut().find(|(t, _)| t == target) {
                    existing.1 = level;
                } else {
                    targets.push((target.to_owned(), level));
                }
            } else {
                default = parse_level(entry, spec)?;
            }
        }
        Ok(Self { default, targets })
    }
}

fn parse_level(text: &str, spec: &str) -> Result<log::LevelFilter, String> {
    text.parse().map_err(|_| {
        format!(
            "log level must be off, error, warn, info, debug or trace, not {text:?} (in {spec:?})"
        )
    })
}

enum Msg {
    Line(String),
    Flush(mpsc::SyncSender<()>),
}

/// Writes formatted `log` records to stderr on a dedicated thread over a
/// bounded queue, so a slow or full stderr pipe never stalls a query or
/// checkpoint thread.
struct StderrLogger {
    filter: Filter,
    tx: Mutex<mpsc::SyncSender<Msg>>,
    dropped: Arc<AtomicU64>,
}

impl StderrLogger {
    fn start(filter: Filter, writer: Box<dyn Write + Send>) -> Self {
        let (tx, rx) = mpsc::sync_channel(QUEUE_CAPACITY);
        let dropped = Arc::new(AtomicU64::new(0));
        let writer_dropped = Arc::clone(&dropped);
        thread::Builder::new()
            .name("logger".into())
            .spawn(move || run_writer(rx, writer, writer_dropped))
            .expect("failed to start the logger thread");
        Self {
            filter,
            tx: Mutex::new(tx),
            dropped,
        }
    }
}

impl log::Log for StderrLogger {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        self.filter.enabled(metadata.target(), metadata.level())
    }

    fn log(&self, record: &log::Record) {
        if !self.enabled(record.metadata()) {
            return;
        }
        let thread = thread::current();
        let line = format_line(
            record.level(),
            record.target(),
            thread.name().unwrap_or("?"),
            *record.args(),
        );
        let sent = self
            .tx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .try_send(Msg::Line(line));
        if matches!(sent, Err(mpsc::TrySendError::Full(_))) {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn flush(&self) {
        let (done_tx, done_rx) = mpsc::sync_channel(1);
        let deadline = Instant::now() + FLUSH_TIMEOUT;
        let mut msg = Msg::Flush(done_tx);
        loop {
            match self
                .tx
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .try_send(msg)
            {
                Ok(()) => break,
                Err(mpsc::TrySendError::Full(returned)) => {
                    if Instant::now() >= deadline {
                        return;
                    }
                    msg = returned;
                    thread::sleep(Duration::from_millis(2));
                }
                Err(mpsc::TrySendError::Disconnected(_)) => return,
            }
        }
        if let Some(remaining) = deadline.checked_duration_since(Instant::now()) {
            let _ = done_rx.recv_timeout(remaining);
        }
    }
}

fn format_line(level: log::Level, target: &str, thread: &str, args: fmt::Arguments<'_>) -> String {
    let now = SystemTime::UNIX_EPOCH.elapsed().unwrap_or_default();
    format!(
        "{} [{}] {} {}: {}\n",
        Millis::from_micros(now.as_micros() as i64),
        thread,
        level,
        target,
        args
    )
}

fn run_writer(rx: mpsc::Receiver<Msg>, mut out: Box<dyn Write + Send>, dropped: Arc<AtomicU64>) {
    for msg in rx {
        let lost = dropped.swap(0, Ordering::Relaxed);
        if lost > 0 {
            let note = format_line(
                log::Level::Warn,
                module_path!(),
                "logger",
                format_args!("dropped {lost} log messages because stderr could not keep up"),
            );
            let _ = out.write_all(note.as_bytes());
        }
        match msg {
            Msg::Line(line) => {
                // Ignore broken-pipe errors rather than panicking the writer thread.
                let _ = out.write_all(line.as_bytes());
            }
            Msg::Flush(done) => {
                let _ = out.flush();
                let _ = done.send(());
            }
        }
    }
}

/// Installs the global stderr logger for `filter`.
pub fn init(filter: Filter) -> anyhow::Result<()> {
    let max = filter.max_level();
    if max == log::LevelFilter::Off {
        log::set_max_level(log::LevelFilter::Off);
        return Ok(());
    }
    let logger = Box::leak(Box::new(StderrLogger::start(
        filter,
        Box::new(std::io::stderr()),
    )));
    log::set_logger(logger).map_err(|err| anyhow::anyhow!("{err}"))?;
    log::set_max_level(max);
    Ok(())
}

/// Writes a plain server status line to stderr without panicking on a broken
/// pipe (e.g. startup `listening on` and shutdown `shut down`).
pub fn status(args: fmt::Arguments<'_>) {
    let _ = writeln!(std::io::stderr(), "hamilton-server: {args}");
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::{Arc, Condvar, Mutex};

    use log::{Level, LevelFilter, Log};

    use super::*;

    #[test]
    fn parses_plain_and_targeted_filters() {
        let f: Filter = "warn,storage::wal=debug,storage::wal::recovery=trace"
            .parse()
            .unwrap();
        assert_eq!(f.max_level(), LevelFilter::Trace);
        assert!(f.enabled("hamilton_server::server", Level::Warn));
        assert!(!f.enabled("hamilton_server::server", Level::Info));
        assert!(f.enabled("storage::wal::checkpoint", Level::Debug));
        assert!(!f.enabled("storage::wal::checkpoint", Level::Trace));
        assert!(f.enabled("storage::wal::recovery", Level::Trace));
        // Prefix boundary: `storage::wal_extra` must not match `storage::wal`.
        assert!(!f.enabled("storage::wal_extra", Level::Debug));
    }

    #[test]
    fn rejects_invalid_filters() {
        for bad in ["", "   ", "verbose", "storage=", "=info", "warn,,info"] {
            assert!(bad.parse::<Filter>().is_err(), "{bad:?}");
        }
    }

    struct BlockingWriter {
        gate: Arc<(Mutex<bool>, Condvar)>,
        buf: Arc<Mutex<Vec<u8>>>,
    }

    impl Write for BlockingWriter {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            let (lock, cv) = &*self.gate;
            let mut blocked = lock.lock().unwrap();
            while *blocked {
                blocked = cv.wait(blocked).unwrap();
            }
            self.buf.lock().unwrap().extend_from_slice(data);
            Ok(data.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn drops_overflow_without_blocking_callers_and_reports_the_drop() {
        let gate = Arc::new((Mutex::new(true), Condvar::new()));
        let buf = Arc::new(Mutex::new(Vec::new()));
        let logger = StderrLogger::start(
            "info".parse().unwrap(),
            Box::new(BlockingWriter {
                gate: Arc::clone(&gate),
                buf: Arc::clone(&buf),
            }),
        );

        for i in 0..(QUEUE_CAPACITY + 50) {
            logger.log(
                &log::Record::builder()
                    .level(Level::Info)
                    .target("test")
                    .args(format_args!("msg {i}"))
                    .build(),
            );
        }
        assert!(logger.dropped.load(Ordering::Relaxed) > 0);

        *gate.0.lock().unwrap() = false;
        gate.1.notify_all();
        logger.flush();

        let output = String::from_utf8(buf.lock().unwrap().clone()).unwrap();
        assert!(
            output.contains("dropped ") && output.contains("stderr could not keep up"),
            "{output}"
        );
    }
}
