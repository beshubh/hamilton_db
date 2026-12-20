use std::path::Path;

use hamilton_server::config::{Config, Flags};
use hamilton_server::logging::Filter;
use tempfile::TempDir;

const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;

fn flags(args: &[&str]) -> Flags {
    Flags::parse(args.iter().map(|arg| arg.to_string()))
        .unwrap()
        .expect("not a request for help")
}

fn resolve(toml: Option<&str>, args: &[&str]) -> anyhow::Result<Config> {
    Flags::parse(args.iter().map(|arg| arg.to_string()))?
        .expect("not a request for help")
        .resolve(toml)
}

fn error(toml: Option<&str>, args: &[&str]) -> String {
    match resolve(toml, args) {
        Ok(config) => panic!("accepted {toml:?} {args:?} as {config:?}"),
        Err(err) => format!("{err:#}"),
    }
}

fn assert_defaults(config: &Config) {
    assert_eq!(config.host, "127.0.0.1");
    assert_eq!(config.port, 6942);
    assert_eq!(config.database, Path::new("hamilton.db"));
    assert_eq!(config.log_level, Filter::default());
    let o = &config.options;
    assert_eq!(o.pool_size, 16384);
    assert_eq!(o.log_segment_size, 64 * MIB);
    assert_eq!(o.wal_min_size, 250 * MIB);
    assert_eq!(o.wal_max_size, GIB);
    assert_eq!(o.wal_max_spares, 32);
    assert!(o.recycle_log);
}

#[test]
fn no_file_and_no_flags_give_the_defaults() {
    assert_defaults(&resolve(None, &[]).unwrap());
    assert_defaults(&resolve(Some(""), &[]).unwrap());
}

#[test]
fn the_example_config_spells_out_the_defaults() {
    let example = include_str!("../../../examples/hamilton.toml");
    assert_defaults(&resolve(Some(example), &[]).unwrap());
}

#[test]
fn the_file_sets_every_key() {
    let toml = r#"
        host = "0.0.0.0"
        port = 7000
        database = "/data/app.db"
        log_level = "info,storage::wal=debug"
        pool_size = 128
        log_segment_size = "1MiB"
        wal_min_size = "2MiB"
        wal_max_size = "3MiB"
        wal_max_spares = 0
        recycle_log = false
    "#;
    let config = resolve(Some(toml), &[]).unwrap();
    assert_eq!(config.host, "0.0.0.0");
    assert_eq!(config.port, 7000);
    assert_eq!(config.database, Path::new("/data/app.db"));
    assert_eq!(config.log_level, "info,storage::wal=debug".parse().unwrap());
    let o = &config.options;
    assert_eq!(o.pool_size, 128);
    assert_eq!(o.log_segment_size, MIB);
    assert_eq!(o.wal_min_size, 2 * MIB);
    assert_eq!(o.wal_max_size, 3 * MIB);
    assert_eq!(o.wal_max_spares, 0);
    assert!(!o.recycle_log);
}

#[test]
fn flags_override_the_file_and_the_file_overrides_defaults() {
    let toml = r#"
        port = 7000
        pool_size = 128
        database = "from-file.db"
        wal_max_size = "2GiB"
        recycle_log = true
    "#;
    let args = [
        "--port",
        "7001",
        "--wal-max-size",
        "4GiB",
        "--no-recycle-log",
        "from-flags.db",
    ];
    let config = resolve(Some(toml), &args).unwrap();
    assert_eq!(config.port, 7001);
    assert_eq!(config.database, Path::new("from-flags.db"));
    assert_eq!(config.options.wal_max_size, 4 * GIB);
    assert!(!config.options.recycle_log);
    assert_eq!(config.options.pool_size, 128);
    assert_eq!(config.host, "127.0.0.1");
    assert_eq!(config.options.wal_min_size, 250 * MIB);
}

#[test]
fn a_flag_fixes_a_bad_combination_in_the_file() {
    let toml = r#"wal_min_size = "2GiB""#;
    assert!(resolve(Some(toml), &[]).is_err());
    let config = resolve(Some(toml), &["--wal-max-size", "2GiB"]).unwrap();
    assert_eq!(config.options.wal_min_size, 2 * GIB);
    assert_eq!(config.options.wal_max_size, 2 * GIB);
}

#[test]
fn recycle_log_flag_turns_recycling_back_on() {
    let config = resolve(Some("recycle_log = false"), &["--recycle-log"]).unwrap();
    assert!(config.options.recycle_log);
}

#[test]
fn log_level_precedence_is_flag_over_env_over_file() {
    let toml = Some(r#"log_level = "error""#);
    assert_eq!(
        flags(&[]).resolve_with_env(toml, None).unwrap().log_level,
        "error".parse().unwrap()
    );
    assert_eq!(
        flags(&[])
            .resolve_with_env(toml, Some("info"))
            .unwrap()
            .log_level,
        "info".parse().unwrap()
    );
    assert_eq!(
        flags(&["--log-level", "debug"])
            .resolve_with_env(toml, Some("info"))
            .unwrap()
            .log_level,
        "debug".parse().unwrap()
    );
    assert!(
        flags(&[])
            .resolve_with_env(toml, Some("not-a-level"))
            .is_err()
    );
}

#[test]
fn sizes_take_bytes_or_binary_units() {
    for (value, bytes) in [
        ("1048576", MIB),
        ("\"1048576\"", MIB),
        ("\"1048576B\"", MIB),
        ("\"1024K\"", MIB),
        ("\"1024KB\"", MIB),
        ("\"1024KiB\"", MIB),
        ("\"1M\"", MIB),
        ("\"1MB\"", MIB),
        ("\"1MiB\"", MIB),
        ("\"1mib\"", MIB),
        ("\"64 MiB\"", 64 * MIB),
        ("\"250MiB\"", 250 * MIB),
        ("\"1G\"", GIB),
        ("\"1GB\"", GIB),
        ("\"1GiB\"", GIB),
        ("\"3GiB\"", 3 * GIB),
    ] {
        let toml =
            format!("log_segment_size = {value}\nwal_min_size = {value}\nwal_max_size = {value}");
        let o = resolve(Some(&toml), &[])
            .unwrap_or_else(|err| panic!("{value}: {err:#}"))
            .options;
        assert_eq!(
            (o.log_segment_size, o.wal_min_size, o.wal_max_size),
            (bytes, bytes, bytes),
            "{value}"
        );
    }
}

#[test]
fn size_flags_take_units_too() {
    let args = [
        "--log-segment-size",
        "512KiB",
        "--wal-min-size",
        "100MB",
        "--wal-max-size",
        "2G",
    ];
    let o = resolve(None, &args).unwrap().options;
    assert_eq!(o.log_segment_size, 512 << 10);
    assert_eq!(o.wal_min_size, 100 * MIB);
    assert_eq!(o.wal_max_size, 2 * GIB);
}

#[test]
fn bad_sizes_are_rejected() {
    for value in [
        "\"\"",
        "\"MiB\"",
        "\"1.5GiB\"",
        "\"1 parsec\"",
        "\"-1MiB\"",
        "\"99999999999GiB\"",
        "-1",
        "1.5",
    ] {
        let err = error(Some(&format!("wal_max_size = {value}")), &[]);
        assert!(err.contains("wal_max_size"), "{value}: {err}");
    }
    let err = error(None, &["--wal-max-size", "1 parsec"]);
    assert!(err.contains("--wal-max-size"), "{err}");
}

#[test]
fn unknown_keys_are_rejected() {
    let err = error(Some("pool_size = 128\nbuffer_size = 128"), &[]);
    assert!(err.contains("buffer_size"), "{err}");
}

#[test]
fn bad_values_name_their_key() {
    for (toml, key) in [
        ("port = \"high\"", "port"),
        ("port = 70000", "port"),
        ("pool_size = 10", "pool_size"),
        ("pool_size = \"lots\"", "pool_size"),
        ("log_segment_size = 1000", "log_segment_size"),
        ("wal_max_spares = -1", "wal_max_spares"),
        ("recycle_log = \"yes\"", "recycle_log"),
    ] {
        let err = error(Some(toml), &[]);
        assert!(err.contains(key), "{toml}: {err}");
    }
}

#[test]
fn bad_flag_values_name_the_setting() {
    for (args, flag) in [
        (&["--port", "high"][..], "--port"),
        (&["--pool-size", "10"], "pool_size"),
        (&["--wal-max-spares", "-1"], "--wal-max-spares"),
        (&["--port"], "--port"),
    ] {
        let err = error(None, args);
        assert!(err.contains(flag), "{args:?}: {err}");
    }
}

#[test]
fn wal_min_size_may_not_exceed_wal_max_size() {
    let err = error(
        Some("wal_min_size = \"2GiB\"\nwal_max_size = \"1GiB\""),
        &[],
    );
    assert!(
        err.contains("wal_min_size") && err.contains("wal_max_size"),
        "{err}"
    );
    let err = error(
        None,
        &["--wal-min-size", "512MiB", "--wal-max-size", "256MiB"],
    );
    assert!(
        err.contains("wal_min_size") && err.contains("wal_max_size"),
        "{err}"
    );
    let config = resolve(None, &["--wal-min-size", "1GiB", "--wal-max-size", "1GiB"]).unwrap();
    assert_eq!(config.options.wal_min_size, config.options.wal_max_size);
}

#[test]
fn wal_sizes_must_hold_a_log_segment() {
    let err = error(Some("log_segment_size = \"512MiB\""), &[]);
    assert!(
        err.contains("wal_min_size") && err.contains("log_segment_size"),
        "{err}"
    );
    let toml = "log_segment_size = \"8MiB\"\nwal_min_size = \"4MiB\"\nwal_max_size = \"16MiB\"";
    let err = error(Some(toml), &[]);
    assert!(
        err.contains("wal_min_size") && err.contains("log_segment_size"),
        "{err}"
    );
}

#[test]
fn bad_command_lines_are_rejected() {
    error(None, &["--bogus"]);
    error(None, &["a.db", "b.db"]);
    error(Some("port = "), &[]);
}

#[test]
fn help_is_not_a_config() {
    let parsed = Flags::parse(["--port", "1", "--help"].map(String::from)).unwrap();
    assert!(parsed.is_none());
}

#[test]
fn the_config_file_is_read_from_beside_the_database() {
    let dir = TempDir::new().unwrap();
    let database = dir.path().join("app.db");
    let database = database.to_str().unwrap();
    assert!(flags(&[database]).read_config_file().unwrap().is_none());

    std::fs::write(dir.path().join("hamilton.toml"), "port = 7000").unwrap();
    let (path, text) = flags(&[database]).read_config_file().unwrap().unwrap();
    assert_eq!(path, dir.path().join("hamilton.toml"));
    assert_eq!(flags(&[database]).resolve(Some(&text)).unwrap().port, 7000);
}

#[test]
fn an_explicit_config_file_must_exist() {
    let dir = TempDir::new().unwrap();
    let missing = dir.path().join("missing.toml");
    let missing = missing.to_str().unwrap();
    assert!(flags(&["--config", missing]).read_config_file().is_err());

    let other = dir.path().join("other.toml");
    std::fs::write(&other, "port = 7000").unwrap();
    std::fs::write(dir.path().join("hamilton.toml"), "port = 8000").unwrap();
    let database = dir.path().join("app.db");
    let args = [
        "--config",
        other.to_str().unwrap(),
        database.to_str().unwrap(),
    ];
    let (path, _) = flags(&args).read_config_file().unwrap().unwrap();
    assert_eq!(path, other);
}
