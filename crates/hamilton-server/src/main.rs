use anyhow::{Context, bail};

use std::sync::Arc;
use std::time::Duration;

use hamilton_server::{DEFAULT_PORT, Database, Options, Server};
use storage::buffer::buffer_pool_manager::{BufferPoolManager, PoolStats};

// glibc's malloc spends a fifth of a busy server's CPU on its arena locks
// with a thread per connection.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const USAGE: &str = "\
usage: hamilton-server [--host HOST] [--port PORT] [--pool-size FRAMES]
                       [--log-segment-size BYTES] [--direct-io] [--flusher]
                       [--io-uring] [--recycle-log] [FILE]

Serves the database in FILE (default hamilton.db, created if missing) over
the Postgres wire protocol until Ctrl-C or SIGTERM.

  --host HOST                address to listen on (default 127.0.0.1)
  --port PORT                port to listen on (default 6942; 0 picks a free one)
  --pool-size FRAMES         4 KiB pages the buffer pool holds (default 16384,
                             at least 64)
  --log-segment-size BYTES   log growth that starts a new log segment
                             (default 64 MiB, at least 65536); a checkpoint
                             follows every 16 segments
  --direct-io                read and write the database file around the OS
                             page cache
  --flusher                  write back pages about to be evicted on a
                             background thread
  --io-uring                 write database pages through an io_uring (Linux)
  --recycle-log              write new log segments over old ones, which makes
                             commits cheaper once the first have been replaced

Set HAMILTON_LOG to error, warn, info, debug or trace to log to stderr; at
info and above the buffer pool's I/O is logged every 10 seconds.";

/// Writes `log` records to stderr. Off unless HAMILTON_LOG is set, not
/// RUST_LOG: a test runner that reads only the startup line would inherit a
/// RUST_LOG exported for other tools, fill its stderr pipe and block us.
struct StderrLogger;

impl log::Log for StderrLogger {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        metadata.level() <= log::max_level()
    }

    fn log(&self, record: &log::Record) {
        if self.enabled(record.metadata()) {
            eprintln!(
                "hamilton-server: {} {}: {}",
                record.level(),
                record.target(),
                record.args()
            );
        }
    }

    fn flush(&self) {}
}

fn init_logging() -> anyhow::Result<()> {
    let Ok(level) = std::env::var("HAMILTON_LOG") else {
        return Ok(());
    };
    let level: log::LevelFilter = level.parse().map_err(|_| {
        anyhow::anyhow!(
            "HAMILTON_LOG must be off, error, warn, info, debug or trace, not {level:?}"
        )
    })?;
    log::set_logger(&StderrLogger).map_err(|err| anyhow::anyhow!("{err}"))?;
    log::set_max_level(level);
    Ok(())
}

struct Args {
    host: String,
    port: u16,
    options: Options,
    file: String,
}

fn parse_args() -> anyhow::Result<Args> {
    let mut args = Args {
        host: "127.0.0.1".to_owned(),
        port: DEFAULT_PORT,
        options: Options::default(),
        file: "hamilton.db".to_owned(),
    };
    let mut file = None;
    let mut iter = std::env::args().skip(1);
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                println!("{USAGE}");
                std::process::exit(0);
            }
            "--host" => args.host = iter.next().context("--host needs a value")?,
            "--port" => {
                let port = iter.next().context("--port needs a value")?;
                args.port = port.parse().with_context(|| format!("bad port {port:?}"))?;
            }
            "--pool-size" => {
                args.options.pool_size = at_least(iter.next(), "--pool-size", MIN_POOL_SIZE)?
            }
            "--log-segment-size" => {
                args.options.log_segment_size =
                    at_least(iter.next(), "--log-segment-size", MIN_LOG_SEGMENT_SIZE)?
            }
            "--direct-io" => args.options.direct_io = true,
            "--flusher" => args.options.flusher = true,
            "--io-uring" => args.options.io_uring = true,
            "--recycle-log" => args.options.recycle_log = true,
            flag if flag.starts_with('-') => bail!("unknown option {flag}\n\n{USAGE}"),
            _ if file.is_some() => bail!("more than one database file given\n\n{USAGE}"),
            _ => file = Some(arg),
        }
    }
    if let Some(file) = file {
        args.file = file;
    }
    Ok(args)
}

/// Below these, the pool runs out of frames under a few connections, or the
/// log starts a segment and a checkpoint on almost every flush.
const MIN_POOL_SIZE: usize = 64;
const MIN_LOG_SEGMENT_SIZE: u64 = 64 << 10;

fn at_least<T: std::str::FromStr + PartialOrd + std::fmt::Display>(
    value: Option<String>,
    flag: &str,
    min: T,
) -> anyhow::Result<T> {
    let value = value.with_context(|| format!("{flag} needs a value"))?;
    match value.parse() {
        Ok(n) if n >= min => Ok(n),
        _ => bail!("{flag} must be a number of at least {min}, not {value:?}"),
    }
}

fn log_pool_stats(bpm: &BufferPoolManager) {
    const EVERY: Duration = Duration::from_secs(10);
    let mut last = bpm.stats();
    loop {
        std::thread::sleep(EVERY);
        let now = bpm.stats();
        let rate = |f: fn(&PoolStats) -> u64| (f(&now) - f(&last)) / EVERY.as_secs();
        log::info!(
            "pool/s: {} evictions, {} victims written by misses, {} pages by the flusher; \
             disk {} reads, {} writes",
            rate(|s| s.evictions),
            rate(|s| s.victim_writes),
            rate(|s| s.flusher_writes),
            rate(|s| s.disk_reads),
            rate(|s| s.disk_writes),
        );
        last = now;
    }
}

fn main() -> anyhow::Result<()> {
    let args = parse_args()?;
    init_logging()?;
    let db = Database::open_with(&args.file, &args.options)
        .with_context(|| format!("opening {}", args.file))?;
    if log::log_enabled!(log::Level::Info) {
        let bpm = Arc::clone(db.buffer_pool());
        std::thread::Builder::new()
            .name("pool-stats".into())
            .spawn(move || log_pool_stats(&bpm))?;
    }
    let server = Server::bind(db, (args.host.as_str(), args.port))
        .with_context(|| format!("listening on {}:{}", args.host, args.port))?;
    let handle = server.shutdown_handle();
    ctrlc::set_handler(move || handle.shutdown())?;
    // sqltest reads the port from this line.
    eprintln!(
        "hamilton-server: listening on {}, database {}",
        server.local_addr(),
        args.file
    );
    let db = server.run();
    db.close()?;
    eprintln!("hamilton-server: shut down");
    Ok(())
}
