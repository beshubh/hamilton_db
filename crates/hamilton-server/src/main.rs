use std::env::VarError;

use anyhow::Context;

use hamilton_server::config::{Flags, USAGE};
use hamilton_server::{Database, Server, logging};

// glibc's malloc spends a fifth of a busy server's CPU on its arena locks
// with a thread per connection.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn env_log() -> anyhow::Result<Option<String>> {
    match std::env::var("HAMILTON_LOG") {
        Ok(value) => Ok(Some(value)),
        Err(VarError::NotPresent) => Ok(None),
        Err(VarError::NotUnicode(_)) => anyhow::bail!("HAMILTON_LOG must be valid UTF-8"),
    }
}

fn main() -> anyhow::Result<()> {
    let Some(flags) = Flags::parse(std::env::args().skip(1))? else {
        println!("{USAGE}");
        return Ok(());
    };
    let config_file = flags.read_config_file()?;
    if let Some((path, _)) = &config_file {
        logging::status(format_args!("settings from {}", path.display()));
    }
    let env_log = env_log()?;
    let config = flags.resolve_with_env(
        config_file.as_ref().map(|(_, text)| text.as_str()),
        env_log.as_deref(),
    )?;
    logging::init(config.log_level)?;
    let db = Database::open_with(&config.database, &config.options)
        .with_context(|| format!("opening {}", config.database.display()))?;
    let server = Server::bind(db, (config.host.as_str(), config.port))
        .with_context(|| format!("listening on {}:{}", config.host, config.port))?;
    let handle = server.shutdown_handle();
    ctrlc::set_handler(move || handle.shutdown())?;
    log::logger().flush();
    // sqltest reads the port from this line.
    logging::status(format_args!(
        "listening on {}, database {}",
        server.local_addr(),
        config.database.display()
    ));
    let db = server.run();
    db.close()?;
    log::logger().flush();
    logging::status(format_args!("shut down"));
    Ok(())
}
