use anyhow::Context;

use std::sync::Arc;
use std::time::Duration;

use hamilton_server::config::{Flags, USAGE};
use hamilton_server::{Database, Server};
use storage::buffer::buffer_pool_manager::{BufferPoolManager, PoolStats};

// glibc's malloc spends a fifth of a busy server's CPU on its arena locks
// with a thread per connection.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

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
    let Some(flags) = Flags::parse(std::env::args().skip(1))? else {
        println!("{USAGE}");
        return Ok(());
    };
    let config_file = flags.read_config_file()?;
    if let Some((path, _)) = &config_file {
        eprintln!("hamilton-server: settings from {}", path.display());
    }
    let config = flags.resolve(config_file.as_ref().map(|(_, text)| text.as_str()))?;
    init_logging()?;
    let db = Database::open_with(&config.database, &config.options)
        .with_context(|| format!("opening {}", config.database.display()))?;
    if log::log_enabled!(log::Level::Info) {
        let bpm = Arc::clone(db.buffer_pool());
        std::thread::Builder::new()
            .name("pool-stats".into())
            .spawn(move || log_pool_stats(&bpm))?;
    }
    let server = Server::bind(db, (config.host.as_str(), config.port))
        .with_context(|| format!("listening on {}:{}", config.host, config.port))?;
    let handle = server.shutdown_handle();
    ctrlc::set_handler(move || handle.shutdown())?;
    // sqltest reads the port from this line.
    eprintln!(
        "hamilton-server: listening on {}, database {}",
        server.local_addr(),
        config.database.display()
    );
    let db = server.run();
    db.close()?;
    eprintln!("hamilton-server: shut down");
    Ok(())
}
