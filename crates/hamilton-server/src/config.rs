//! The server's settings: command-line flags over a TOML config file over
//! the built-in defaults.

use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use anyhow::{Context, anyhow, bail};
use serde::Deserialize;
use serde::de::{self, Unexpected};

use crate::logging::Filter;
use crate::{DEFAULT_PORT, Options};

pub const USAGE: &str = "\
usage: hamilton-server [--config FILE] [--host HOST] [--port PORT]
                       [--pool-size FRAMES] [--log-level FILTER]
                       [--log-segment-size SIZE] [--wal-min-size SIZE]
                       [--wal-max-size SIZE] [--wal-max-spares N]
                       [--no-recycle-log] [DATABASE]

Serves the database in DATABASE (default hamilton.db, created if missing)
over the Postgres wire protocol until Ctrl-C or SIGTERM.

  --config FILE              read settings from the TOML file FILE (default
                             hamilton.toml beside the database, if it exists);
                             each flag below is a key there, spelled with _
                             for -, and flags override the file
  --host HOST                address to listen on (default 127.0.0.1)
  --port PORT                port to listen on (default 6942; 0 picks a free one)
  --pool-size FRAMES         4 KiB pages the buffer pool holds (default 16384,
                             at least 64)
  --log-level FILTER         stderr log filter: off, error, warn (default),
                             info, debug, trace, or target=level directives
                             (overrides HAMILTON_LOG and hamilton.toml)
  --log-segment-size SIZE    log growth that starts a new log segment
                             (default 64MiB, at least 64KiB)
  --wal-min-size SIZE        retired segments are kept to be written over up
                             to this much, however little the log needed
                             lately (default 250MiB, at least a segment)
  --wal-max-size SIZE        the live log stays under this: a checkpoint is
                             taken at half of it; spares hold at most this
                             much more (default 1GiB, at least
                             --wal-min-size)
  --wal-max-spares N         most retired segments kept to be written over
                             (default 32; 0 keeps none)
  --no-recycle-log           remove old log segments instead of writing new
                             ones over them (--recycle-log, the default, keeps
                             commits cheaper once the first have been replaced)

A SIZE is a number of bytes or one with a binary unit: 512KiB, 64MiB, 1GiB.
K, M and G work too, and KB, MB and GB mean KiB, MiB and GiB.

HAMILTON_LOG accepts the same FILTER syntax as --log-level and overrides
hamilton.toml (RUST_LOG is ignored).";

const DEFAULT_DATABASE: &str = "hamilton.db";

/// Below these, the pool runs out of frames under a few connections, or the
/// log starts a segment and a checkpoint on almost every flush.
const MIN_POOL_SIZE: usize = 64;
const MIN_LOG_SEGMENT_SIZE: u64 = 64 << 10;

#[derive(Debug)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub database: PathBuf,
    pub log_level: Filter,
    pub options: Options,
}

/// The settings one source gives; `None` leaves a setting to the sources
/// under it.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Layer {
    host: Option<String>,
    port: Option<u16>,
    database: Option<PathBuf>,
    log_level: Option<String>,
    pool_size: Option<usize>,
    log_segment_size: Option<Size>,
    wal_min_size: Option<Size>,
    wal_max_size: Option<Size>,
    wal_max_spares: Option<usize>,
    recycle_log: Option<bool>,
}

/// The command line, before the config file is read.
pub struct Flags {
    config: Option<PathBuf>,
    layer: Layer,
}

impl Flags {
    /// `None` when the command line asks for help.
    pub fn parse(args: impl IntoIterator<Item = String>) -> anyhow::Result<Option<Self>> {
        let mut config = None;
        let mut l = Layer::default();
        let mut args = args.into_iter();
        while let Some(arg) = args.next() {
            let flag = arg.as_str();
            let args = &mut args;
            match flag {
                "--help" | "-h" => return Ok(None),
                "--config" => config = Some(value(args, flag)?),
                "--host" => l.host = Some(value(args, flag)?),
                "--port" => l.port = Some(value(args, flag)?),
                "--pool-size" => l.pool_size = Some(value(args, flag)?),
                "--log-level" => l.log_level = Some(value(args, flag)?),
                "--log-segment-size" => l.log_segment_size = Some(value(args, flag)?),
                "--wal-min-size" => l.wal_min_size = Some(value(args, flag)?),
                "--wal-max-size" => l.wal_max_size = Some(value(args, flag)?),
                "--wal-max-spares" => l.wal_max_spares = Some(value(args, flag)?),
                "--recycle-log" => l.recycle_log = Some(true),
                "--no-recycle-log" => l.recycle_log = Some(false),
                _ if flag.starts_with('-') => bail!("unknown option {flag}\n\n{USAGE}"),
                _ if l.database.is_some() => bail!("more than one database file given\n\n{USAGE}"),
                _ => l.database = Some(arg.into()),
            }
        }
        Ok(Some(Self { config, layer: l }))
    }

    /// Reads `--config`, or else `hamilton.toml` beside the database if it
    /// exists, and returns its path and text.
    pub fn read_config_file(&self) -> anyhow::Result<Option<(PathBuf, String)>> {
        let (path, required) = match &self.config {
            Some(path) => (path.clone(), true),
            None => {
                let database = self.layer.database.as_deref();
                let database = database.unwrap_or(Path::new(DEFAULT_DATABASE));
                (database.with_file_name("hamilton.toml"), false)
            }
        };
        match std::fs::read_to_string(&path) {
            Ok(text) => Ok(Some((path, text))),
            Err(err) if !required && err.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(err).with_context(|| format!("reading {}", path.display())),
        }
    }

    /// Lays these flags over the config file's text and the defaults, and
    /// checks the result.
    pub fn resolve(self, config_file: Option<&str>) -> anyhow::Result<Config> {
        self.resolve_with_env(config_file, None)
    }

    /// Like [`resolve`](Self::resolve), laying `env_log` (`HAMILTON_LOG`)
    /// between the config file and `--log-level`.
    pub fn resolve_with_env(
        self,
        config_file: Option<&str>,
        env_log: Option<&str>,
    ) -> anyhow::Result<Config> {
        let file: Layer = match config_file {
            Some(text) => toml::from_str(text)?,
            None => Layer::default(),
        };
        let flags = self.layer;
        let d = Options::default();
        let size = |flag: Option<Size>, file: Option<Size>, default| {
            flag.or(file).map_or(default, |s| s.0)
        };
        let log_level = match flags
            .log_level
            .as_deref()
            .or(env_log)
            .or(file.log_level.as_deref())
        {
            Some(spec) => spec.parse().map_err(|err| anyhow!("{err}"))?,
            None => Filter::default(),
        };
        let config = Config {
            host: flags
                .host
                .or(file.host)
                .unwrap_or_else(|| "127.0.0.1".to_owned()),
            port: flags.port.or(file.port).unwrap_or(DEFAULT_PORT),
            database: flags
                .database
                .or(file.database)
                .unwrap_or_else(|| DEFAULT_DATABASE.into()),
            log_level,
            options: Options {
                pool_size: flags.pool_size.or(file.pool_size).unwrap_or(d.pool_size),
                log_segment_size: size(
                    flags.log_segment_size,
                    file.log_segment_size,
                    d.log_segment_size,
                ),
                wal_min_size: size(flags.wal_min_size, file.wal_min_size, d.wal_min_size),
                wal_max_size: size(flags.wal_max_size, file.wal_max_size, d.wal_max_size),
                wal_max_spares: flags
                    .wal_max_spares
                    .or(file.wal_max_spares)
                    .unwrap_or(d.wal_max_spares),
                recycle_log: flags
                    .recycle_log
                    .or(file.recycle_log)
                    .unwrap_or(d.recycle_log),
            },
        };
        let o = &config.options;
        if o.pool_size < MIN_POOL_SIZE {
            bail!(
                "pool_size must be at least {MIN_POOL_SIZE}, not {}",
                o.pool_size
            );
        }
        if o.log_segment_size < MIN_LOG_SEGMENT_SIZE {
            bail!(
                "log_segment_size must be at least {}, not {}",
                Size(MIN_LOG_SEGMENT_SIZE),
                Size(o.log_segment_size)
            );
        }
        if o.wal_min_size < o.log_segment_size {
            bail!(
                "wal_min_size ({}) must be at least log_segment_size ({})",
                Size(o.wal_min_size),
                Size(o.log_segment_size)
            );
        }
        if o.wal_max_size < o.wal_min_size {
            bail!(
                "wal_max_size ({}) must be at least wal_min_size ({})",
                Size(o.wal_max_size),
                Size(o.wal_min_size)
            );
        }
        Ok(config)
    }
}

fn value<T: FromStr>(args: &mut impl Iterator<Item = String>, flag: &str) -> anyhow::Result<T>
where
    T::Err: fmt::Display,
{
    let value = args
        .next()
        .with_context(|| format!("{flag} needs a value"))?;
    value
        .parse()
        .map_err(|err| anyhow!("bad {flag} {value:?}: {err}"))
}

/// A number of bytes.
#[derive(Clone, Copy)]
struct Size(u64);

const UNITS: [(&str, u32); 11] = [
    ("", 0),
    ("B", 0),
    ("K", 10),
    ("KB", 10),
    ("KiB", 10),
    ("M", 20),
    ("MB", 20),
    ("MiB", 20),
    ("G", 30),
    ("GB", 30),
    ("GiB", 30),
];

const SIZE_EXPECTED: &str = "a number of bytes or a size like \"64MiB\"";

impl FromStr for Size {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let s = s.trim();
        let (number, unit) = s.split_at(s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len()));
        let unit = unit.trim_start();
        let shift = UNITS
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(unit))
            .map(|&(_, shift)| shift);
        shift
            .zip(number.parse::<u64>().ok())
            .and_then(|(shift, n)| n.checked_mul(1 << shift))
            .map(Size)
            .ok_or(SIZE_EXPECTED)
    }
}

impl fmt::Display for Size {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let unit = [(30, "GiB"), (20, "MiB"), (10, "KiB")]
            .into_iter()
            .find(|&(shift, _)| self.0 != 0 && self.0.is_multiple_of(1 << shift));
        match unit {
            Some((shift, unit)) => write!(f, "{}{unit}", self.0 >> shift),
            None => write!(f, "{} bytes", self.0),
        }
    }
}

impl<'de> Deserialize<'de> for Size {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;

        impl de::Visitor<'_> for Visitor {
            type Value = Size;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(SIZE_EXPECTED)
            }

            fn visit_u64<E: de::Error>(self, n: u64) -> Result<Size, E> {
                Ok(Size(n))
            }

            fn visit_i64<E: de::Error>(self, n: i64) -> Result<Size, E> {
                u64::try_from(n)
                    .map(Size)
                    .map_err(|_| E::invalid_value(Unexpected::Signed(n), &self))
            }

            fn visit_str<E: de::Error>(self, s: &str) -> Result<Size, E> {
                s.parse()
                    .map_err(|_| E::invalid_value(Unexpected::Str(s), &self))
            }
        }

        deserializer.deserialize_any(Visitor)
    }
}
