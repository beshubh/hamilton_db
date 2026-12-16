use std::io::Write;
use std::time::SystemTime;

use anyhow::Context;

use common::timestamp::Millis;
use hamilton_server::config::{Flags, USAGE};
use hamilton_server::{Database, Server};

// glibc's malloc spends a fifth of a busy server's CPU on its arena locks
// with a thread per connection.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Writes `log` records to stderr: warnings and errors, unless HAMILTON_LOG
/// says otherwise. No more than that by default, and RUST_LOG is ignored: a
/// parent that stops reading our stderr after the startup line would let the
/// pipe fill and block us.
struct StderrLogger;

impl log::Log for StderrLogger {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        metadata.level() <= log::max_level()
    }

    fn log(&self, record: &log::Record) {
        if self.enabled(record.metadata()) {
            let now = SystemTime::UNIX_EPOCH.elapsed().unwrap_or_default();
            let line = format!(
                "{} [{}] {} {}: {}\n",
                Millis(now.as_micros() as i64),
                std::thread::current().name().unwrap_or("?"),
                record.level(),
                record.target(),
                record.args()
            );
            // `eprintln!` would panic, and end a background thread, once
            // whoever reads stderr is gone.
            let _ = std::io::stderr().write_all(line.as_bytes());
        }
    }

    fn flush(&self) {}
}

fn init_logging() -> anyhow::Result<()> {
    let level = match std::env::var("HAMILTON_LOG") {
        Ok(level) => level.parse().map_err(|_| {
            anyhow::anyhow!(
                "HAMILTON_LOG must be off, error, warn, info, debug or trace, not {level:?}"
            )
        })?,
        Err(_) => log::LevelFilter::Warn,
    };
    log::set_logger(&StderrLogger).map_err(|err| anyhow::anyhow!("{err}"))?;
    log::set_max_level(level);
    Ok(())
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
