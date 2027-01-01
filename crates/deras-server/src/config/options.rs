// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Every node option, defined once. The parser, `config show`, the usage
//! text, and the configuration reference on the site all read this table, so
//! documentation cannot drift from the code.

use std::fmt;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::time::Duration;

use deras_io::compio::Driver;

use super::{CacheSize, Config, Shards, Source};

/// Most shards a node runs, whatever the machine or the configuration says.
pub(crate) const MAX_SHARDS: usize = 1024;
/// Most CPUs `runtime.control_plane_cores` may keep away from the shards.
pub(crate) const MAX_CONTROL_PLANE_CORES: usize = 64;
/// Longest drain a SIGTERM may wait for.
pub(crate) const MAX_DRAIN_TIMEOUT_MS: u64 = 600_000;
/// Up to this many CPUs, shards and the control plane share every core (PLAN 5.20).
pub(crate) const SHARED_CORES_UP_TO: usize = 4;

/// The key of `runtime.shards`, which `config show --effective` explains.
pub(crate) const SHARDS: &str = "runtime.shards";
/// The keys of the free-space settings, which the storage layer checks.
pub(crate) const DISK_RESERVE_PERCENT: &str = "storage.disk_reserve_percent";
pub(crate) const SCRUB_BYTES_PER_SEC: &str = "storage.scrub_bytes_per_sec";
pub(crate) const CACHE_BYTES: &str = "storage.cache_bytes";
pub(crate) const DISK_CHECK_INTERVAL: &str = "storage.disk_check_interval_ms";
/// Longest time between two readings of free space.
pub(crate) const MAX_DISK_CHECK_INTERVAL_MS: u64 = 3_600_000;
/// The most `storage.scrub_bytes_per_sec` accepts: 10 GiB, more than a disk
/// reads.
pub(crate) const MAX_SCRUB_BYTES_PER_SEC: u64 = 10 << 30;

/// The TOML type an option takes in the configuration file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    String,
    Integer,
    /// A whole number, or the string `"auto"`.
    IntegerOrAuto,
}

impl Kind {
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::String => "string",
            Self::Integer => "integer",
            Self::IntegerOrAuto => "integer or \"auto\"",
        }
    }
}

/// The value of an option, typed, so `config show` writes it as TOML and
/// `--output json` as JSON without parsing text back.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Value {
    String(String),
    Integer(u64),
}

impl fmt::Display for Value {
    /// The value as a TOML literal.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::String(text) => f.write_str(&quote(text)),
            Self::Integer(n) => write!(f, "{n}"),
        }
    }
}

/// A value that an option does not accept. What it does accept is in
/// [`Spec::expected`].
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Rejected;

/// One option of the node configuration.
#[derive(Debug)]
pub(crate) struct Spec {
    /// Dotted path in the TOML file, for example `runtime.shards`.
    pub(crate) key: &'static str,
    /// The environment variable that sets it: `DERAS_` and the key in upper
    /// case, with `_` for `.`.
    pub(crate) env: &'static str,
    /// The command-line flag that sets it, if it has one.
    pub(crate) flag: Option<&'static str>,
    /// Placeholder for the flag's value in the usage text.
    pub(crate) metavar: &'static str,
    /// What it does, in a few words, for the usage text.
    pub(crate) help: &'static str,
    pub(crate) kind: Kind,
    /// The default, written as a TOML value.
    pub(crate) default: &'static str,
    /// The values it accepts, completing "set it to ...".
    pub(crate) expected: &'static str,
    /// What it does, in Markdown, for the reference page.
    pub(crate) doc: &'static str,
    /// Parses a value given as text and stores it with its source.
    pub(crate) set: fn(&mut Config, &str, Source) -> Result<(), Rejected>,
    /// The current value and where it came from.
    pub(crate) get: fn(&Config) -> (Value, &Source),
}

impl Spec {
    /// The table the key sits in, or `None` for a top-level key.
    pub(crate) fn section(&self) -> Option<&'static str> {
        self.key.rsplit_once('.').map(|(section, _)| section)
    }

    /// The key inside its table.
    pub(crate) fn name(&self) -> &'static str {
        self.key.rsplit_once('.').map_or(self.key, |(_, name)| name)
    }
}

/// Every option, top-level keys first, then each table's keys together, in the
/// order the reference and `config show` list them.
pub(crate) static OPTIONS: [Spec; 10] = [
    Spec {
        key: "data_dir",
        env: "DERAS_DATA_DIR",
        flag: Some("--data-dir"),
        metavar: "PATH",
        help: "directory for the node's data",
        kind: Kind::String,
        default: "\"deras-data\"",
        expected: "the path of a directory",
        doc: "Directory that holds the node's data and its crash records. The node \
              creates it at start if it does not exist, after the whole configuration \
              has been checked. A relative path is resolved against the working \
              directory of the process.",
        set: |config, text, source| {
            // No path can hold a NUL byte; catch it here rather than at start.
            if text.is_empty() || text.contains('\0') {
                return Err(Rejected);
            }
            config.data_dir.set(PathBuf::from(text), source);
            Ok(())
        },
        get: |config| {
            let path = config.data_dir.value.to_string_lossy();
            (Value::String(path.into_owned()), &config.data_dir.source)
        },
    },
    Spec {
        key: "listen.native",
        env: "DERAS_LISTEN_NATIVE",
        flag: Some("--listen"),
        metavar: "ADDR",
        help: "native protocol address every shard shares",
        kind: Kind::String,
        default: "\"127.0.0.1:7400\"",
        expected: "an IP address and port, such as \"0.0.0.0:7400\" or \"[::]:7400\"",
        doc: "Address where clients reach the native protocol. Every shard accepts \
              on this port, and the operating system spreads new connections across \
              them. Shard *i* also listens on this port plus one plus *i*, which \
              Metadata gives to clients that route each partition to its shard, so \
              this port plus the shard count must fit in 65535. Port 0 picks a free \
              shared port and a free port for each shard. The default keeps the node \
              reachable from this machine only.",
        set: |config, text, source| {
            let addr: SocketAddr = text.parse().map_err(|_| Rejected)?;
            config.listen.set(addr, source);
            Ok(())
        },
        get: |config| {
            (
                Value::String(config.listen.value.to_string()),
                &config.listen.source,
            )
        },
    },
    Spec {
        key: SHARDS,
        env: "DERAS_RUNTIME_SHARDS",
        flag: Some("--shards"),
        metavar: "N",
        help: "number of shards, or auto",
        kind: Kind::IntegerOrAuto,
        default: "\"auto\"",
        expected: "\"auto\" or a whole number from 1 to 1024",
        doc: "Number of shards: data-plane threads, each pinned to one CPU core. \
              `\"auto\"` counts the CPUs the process may use, which respects cgroup \
              quotas and cpusets, and keeps `runtime.control_plane_cores` of them for \
              the control plane; on machines with 4 CPUs or fewer, shards and the \
              control plane share every core instead. The count is read once, before \
              any thread is pinned, and is never more than 1024.",
        set: |config, text, source| {
            let shards = if text == "auto" {
                Shards::Auto
            } else {
                let count: NonZeroUsize = text.parse().map_err(|_| Rejected)?;
                if count.get() > MAX_SHARDS {
                    return Err(Rejected);
                }
                Shards::Count(count)
            };
            config.shards.set(shards, source);
            Ok(())
        },
        get: |config| {
            let value = match config.shards.value {
                Shards::Auto => Value::String("auto".into()),
                Shards::Count(count) => {
                    Value::Integer(u64::try_from(count.get()).unwrap_or(u64::MAX))
                }
            };
            (value, &config.shards.source)
        },
    },
    Spec {
        key: "runtime.control_plane_cores",
        env: "DERAS_RUNTIME_CONTROL_PLANE_CORES",
        flag: None,
        metavar: "N",
        help: "CPUs kept for the control plane",
        kind: Kind::Integer,
        default: "2",
        expected: "a whole number from 0 to 64",
        doc: "CPUs kept for the control plane (HTTP, console, background jobs) when \
              `runtime.shards` is `\"auto\"` on a machine with more than 4 CPUs. The \
              node always runs at least one shard. Has no effect when \
              `runtime.shards` is a number.",
        set: |config, text, source| {
            let cores: usize = text.parse().map_err(|_| Rejected)?;
            if cores > MAX_CONTROL_PLANE_CORES {
                return Err(Rejected);
            }
            config.control_plane_cores.set(cores, source);
            Ok(())
        },
        get: |config| {
            let cores = &config.control_plane_cores;
            (
                Value::Integer(u64::try_from(cores.value).unwrap_or(u64::MAX)),
                &cores.source,
            )
        },
    },
    Spec {
        key: "runtime.driver",
        env: "DERAS_RUNTIME_DRIVER",
        flag: Some("--driver"),
        metavar: "NAME",
        help: "I/O driver: auto, io_uring, or polling",
        kind: Kind::String,
        default: "\"auto\"",
        expected: "\"auto\", \"io_uring\", or \"polling\"",
        doc: "I/O driver of the shards. `\"auto\"` uses io_uring where the kernel and \
              the seccomp profile allow it and the polling driver otherwise, and logs \
              which one it picked. `\"io_uring\"` refuses to start without io_uring. \
              `\"polling\"` always uses the polling driver.",
        set: |config, text, source| {
            let driver = match text {
                "auto" => Driver::Auto,
                "io_uring" => Driver::IoUring,
                "polling" => Driver::Polling,
                _ => return Err(Rejected),
            };
            config.driver.set(driver, source);
            Ok(())
        },
        get: |config| {
            let name = match config.driver.value {
                Driver::Auto => "auto",
                Driver::IoUring => "io_uring",
                Driver::Polling => "polling",
            };
            (Value::String(name.into()), &config.driver.source)
        },
    },
    Spec {
        key: "runtime.drain_timeout_ms",
        env: "DERAS_RUNTIME_DRAIN_TIMEOUT_MS",
        flag: Some("--drain-timeout"),
        metavar: "MS",
        help: "SIGTERM drain time",
        kind: Kind::Integer,
        default: "5000",
        expected: "a whole number of milliseconds from 0 to 600000",
        doc: "How long SIGTERM waits for open connections to finish before the node \
              exits anyway. Correctness never depends on the drain finishing: the next \
              start recovers from disk either way.",
        set: |config, text, source| {
            let ms: u64 = text.parse().map_err(|_| Rejected)?;
            if ms > MAX_DRAIN_TIMEOUT_MS {
                return Err(Rejected);
            }
            config.drain_timeout.set(Duration::from_millis(ms), source);
            Ok(())
        },
        get: |config| {
            let timeout = &config.drain_timeout;
            let ms = u64::try_from(timeout.value.as_millis()).unwrap_or(u64::MAX);
            (Value::Integer(ms), &timeout.source)
        },
    },
    Spec {
        key: DISK_RESERVE_PERCENT,
        env: "DERAS_STORAGE_DISK_RESERVE_PERCENT",
        flag: None,
        metavar: "PERCENT",
        help: "share of the data disk kept free",
        kind: Kind::Integer,
        default: "5",
        expected: "a whole number of percent from 0 to 50",
        doc: "Share of the data disk, in percent, kept free. When free space falls \
              under it, the node refuses produces with the throttled error \
              `storage_full`, which names the disk and the free space needed to \
              resume, and goes on serving reads. Writes resume once free space is \
              one percent above the reserve, so a disk at the line does not flap. \
              Only retention frees space. `0` keeps no reserve: writes stop only \
              when the file system refuses one.",
        set: |config, text, source| {
            // Values past 50 parse, so that the check names the limit.
            let percent: u8 = text.parse().map_err(|_| Rejected)?;
            config.disk_reserve_percent.set(percent, source);
            Ok(())
        },
        get: |config| {
            let percent = &config.disk_reserve_percent;
            (Value::Integer(u64::from(percent.value)), &percent.source)
        },
    },
    Spec {
        key: DISK_CHECK_INTERVAL,
        env: "DERAS_STORAGE_DISK_CHECK_INTERVAL_MS",
        flag: None,
        metavar: "MS",
        help: "time between readings of free space",
        kind: Kind::Integer,
        default: "1000",
        expected: "a whole number of milliseconds from 1 to 3600000",
        doc: "Longest time between two readings of the data disk's free space. Each \
              shard also reads it sooner when the bytes it wrote since the last \
              reading may have used a share of the room above the reserve, and on \
              every produce while the disk is full, so a fast writer cannot run past \
              the reserve between readings.",
        set: |config, text, source| {
            let ms: u64 = text.parse().map_err(|_| Rejected)?;
            if ms > MAX_DISK_CHECK_INTERVAL_MS {
                return Err(Rejected);
            }
            config
                .disk_check_interval
                .set(Duration::from_millis(ms), source);
            Ok(())
        },
        get: |config| {
            let interval = &config.disk_check_interval;
            let ms = u64::try_from(interval.value.as_millis()).unwrap_or(u64::MAX);
            (Value::Integer(ms), &interval.source)
        },
    },
    Spec {
        key: CACHE_BYTES,
        env: "DERAS_STORAGE_CACHE_BYTES",
        flag: None,
        metavar: "BYTES",
        help: "memory for caches, or auto",
        kind: Kind::IntegerOrAuto,
        default: "\"auto\"",
        expected: "\"auto\" or a whole number of bytes, at least 16 MiB for each shard",
        doc: "Memory that holds messages for consumers, for all shards together. \
              Three quarters of it hold the newest messages, so consumers that are \
              close to the end of a stream read nothing from the disk, and a \
              quarter holds what was read of older ones. `\"auto\"` takes a \
              quarter of the memory the process may use, which respects cgroup \
              limits, or 128 MiB for each shard where the system does not say how \
              much that is. Give a machine that runs nothing else more, such as \
              half of its memory. It is the most they take: each shard keeps its newest \
              64 MiB, and beyond that only what a consumer has yet to read. \
              The node writes and reads past the page cache of the system, so this \
              is all the memory its messages take once they are on the disk.",
        set: |config, text, source| {
            let size = if text == "auto" {
                CacheSize::Auto
            } else {
                CacheSize::Bytes(text.parse().map_err(|_| Rejected)?)
            };
            config.cache.set(size, source);
            Ok(())
        },
        get: |config| {
            let value = match config.cache.value {
                CacheSize::Auto => Value::String("auto".into()),
                CacheSize::Bytes(bytes) => Value::Integer(bytes),
            };
            (value, &config.cache.source)
        },
    },
    Spec {
        key: SCRUB_BYTES_PER_SEC,
        env: "DERAS_STORAGE_SCRUB_BYTES_PER_SEC",
        flag: None,
        metavar: "BYTES",
        help: "disk reads a second to check stored data",
        kind: Kind::Integer,
        default: "8388608",
        expected: "a whole number of bytes from 0 to 10737418240",
        doc: "How much the node reads each second to check the data on its disk \
              against its checksums, 8 MiB by default. A pass reads every segment \
              once, 1 TiB in about 36 hours, and the next begins a day after the \
              last one did at the earliest. The reads come after client requests \
              and wait while the disk is busy or full. Damage found is logged, and \
              reads of the damaged records fail with `data_damaged`. `0` turns the \
              checks off; damage is then found when a client reads the records.",
        set: |config, text, source| {
            let bytes: u64 = text.parse().map_err(|_| Rejected)?;
            if bytes > MAX_SCRUB_BYTES_PER_SEC {
                return Err(Rejected);
            }
            config.scrub_bytes_per_sec.set(bytes, source);
            Ok(())
        },
        get: |config| {
            let bytes = &config.scrub_bytes_per_sec;
            (Value::Integer(bytes.value), &bytes.source)
        },
    },
];

/// The option with this key.
pub(crate) fn by_key(key: &str) -> Option<&'static Spec> {
    OPTIONS.iter().find(|spec| spec.key == key)
}

/// The option set by this environment variable.
pub(crate) fn by_env(name: &str) -> Option<&'static Spec> {
    OPTIONS.iter().find(|spec| spec.env == name)
}

/// The option set by this command-line flag.
pub(crate) fn by_flag(flag: &str) -> Option<&'static Spec> {
    OPTIONS.iter().find(|spec| spec.flag == Some(flag))
}

/// Writes `text` as a TOML basic string.
pub(crate) fn quote(text: &str) -> String {
    use std::fmt::Write as _;
    let mut quoted = String::with_capacity(text.len() + 2);
    quoted.push('"');
    for c in text.chars() {
        match c {
            '"' => quoted.push_str("\\\""),
            '\\' => quoted.push_str("\\\\"),
            '\n' => quoted.push_str("\\n"),
            '\t' => quoted.push_str("\\t"),
            '\r' => quoted.push_str("\\r"),
            // Direction overrides are escaped too, so the file reads in the
            // order it is stored.
            c if c.is_control()
                || matches!(c, '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}') =>
            {
                let _ = write!(quoted, "\\u{:04X}", u32::from(c));
            }
            c => quoted.push(c),
        }
    }
    quoted.push('"');
    quoted
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The text an option's TOML default stands for, as the parser sees it.
    fn unquote(literal: &str) -> &str {
        literal.trim_matches('"')
    }

    #[test]
    fn documented_defaults_are_the_real_defaults() {
        let defaults = Config::default();
        for spec in &OPTIONS {
            let (value, source) = (spec.get)(&defaults);
            assert_eq!(value.to_string(), spec.default, "{}", spec.key);
            assert_eq!(*source, Source::Default, "{}", spec.key);

            let mut parsed = Config::default();
            (spec.set)(&mut parsed, unquote(spec.default), Source::Env(spec.env)).unwrap();
            let (value, source) = (spec.get)(&parsed);
            assert_eq!(value.to_string(), spec.default, "{}", spec.key);
            assert_eq!(*source, Source::Env(spec.env), "{}", spec.key);
        }
    }

    #[test]
    fn names_follow_the_key() {
        for spec in &OPTIONS {
            let env = format!("DERAS_{}", spec.key.replace('.', "_").to_uppercase());
            assert_eq!(spec.env, env);
            if let Some(flag) = spec.flag {
                assert!(flag.starts_with("--"), "{flag}");
            }
            assert!(
                !spec.doc.contains("  "),
                "{} doc has a double space",
                spec.key
            );
            assert_eq!(by_key(spec.key).map(|s| s.env), Some(spec.env));
            assert_eq!(by_env(spec.env).map(|s| s.key), Some(spec.key));
            if let Some(flag) = spec.flag {
                assert_eq!(by_flag(flag).map(|s| s.key), Some(spec.key));
            }
        }
        assert!(by_key("runtime").is_none());
        assert!(by_env("DERAS_CONFIG").is_none());
        assert!(by_flag("--config").is_none());
    }

    #[test]
    fn top_level_keys_come_before_tables_and_tables_stay_together() {
        let mut seen: Vec<Option<&str>> = Vec::new();
        for spec in &OPTIONS {
            let section = spec.section();
            if seen.last() != Some(&section) {
                assert!(
                    !seen.contains(&section),
                    "{} is apart from its table",
                    spec.key
                );
                seen.push(section);
            }
        }
        assert_eq!(seen.first(), Some(&None));
    }

    #[test]
    fn sections_and_names() {
        let shards = by_key(SHARDS).unwrap();
        assert_eq!(shards.section(), Some("runtime"));
        assert_eq!(shards.name(), "shards");
        let data_dir = by_key("data_dir").unwrap();
        assert_eq!(data_dir.section(), None);
        assert_eq!(data_dir.name(), "data_dir");
    }

    fn accepts(key: &str, text: &str) -> Result<String, Rejected> {
        let spec = by_key(key).unwrap();
        let mut config = Config::default();
        (spec.set)(&mut config, text, Source::Flag("--x"))?;
        let (value, source) = (spec.get)(&config);
        assert_eq!(*source, Source::Flag("--x"));
        Ok(value.to_string())
    }

    #[test]
    fn each_option_checks_its_values() {
        assert_eq!(
            accepts("data_dir", "/var/lib/deras"),
            Ok("\"/var/lib/deras\"".into())
        );
        assert_eq!(accepts("data_dir", ""), Err(Rejected));
        assert_eq!(accepts("data_dir", "data\0"), Err(Rejected));

        assert_eq!(
            accepts("listen.native", "[::1]:9"),
            Ok("\"[::1]:9\"".into())
        );
        assert_eq!(accepts("listen.native", "localhost:7400"), Err(Rejected));
        assert_eq!(accepts("listen.native", "127.0.0.1"), Err(Rejected));

        assert_eq!(accepts(SHARDS, "auto"), Ok("\"auto\"".into()));
        assert_eq!(accepts(SHARDS, "1"), Ok("1".into()));
        assert_eq!(accepts(SHARDS, "1024"), Ok("1024".into()));
        assert_eq!(accepts(SHARDS, "1025"), Err(Rejected));
        assert_eq!(accepts(SHARDS, "0"), Err(Rejected));
        assert_eq!(accepts(SHARDS, "-1"), Err(Rejected));
        assert_eq!(accepts(SHARDS, "Auto"), Err(Rejected));

        let cores = "runtime.control_plane_cores";
        assert_eq!(accepts(cores, "0"), Ok("0".into()));
        assert_eq!(accepts(cores, "64"), Ok("64".into()));
        assert_eq!(accepts(cores, "65"), Err(Rejected));
        assert_eq!(accepts(cores, "two"), Err(Rejected));

        let driver = "runtime.driver";
        assert_eq!(accepts(driver, "auto"), Ok("\"auto\"".into()));
        assert_eq!(accepts(driver, "io_uring"), Ok("\"io_uring\"".into()));
        assert_eq!(accepts(driver, "polling"), Ok("\"polling\"".into()));
        assert_eq!(accepts(driver, "epoll"), Err(Rejected));

        let drain = "runtime.drain_timeout_ms";
        assert_eq!(accepts(drain, "0"), Ok("0".into()));
        assert_eq!(accepts(drain, "600000"), Ok("600000".into()));
        assert_eq!(accepts(drain, "600001"), Err(Rejected));
        assert_eq!(accepts(drain, "1.5"), Err(Rejected));

        // Up to 255 parses, so that the storage check can name the limit.
        assert_eq!(accepts(DISK_RESERVE_PERCENT, "0"), Ok("0".into()));
        assert_eq!(accepts(DISK_RESERVE_PERCENT, "50"), Ok("50".into()));
        assert_eq!(accepts(DISK_RESERVE_PERCENT, "60"), Ok("60".into()));
        assert_eq!(accepts(DISK_RESERVE_PERCENT, "256"), Err(Rejected));
        assert_eq!(accepts(DISK_RESERVE_PERCENT, "5%"), Err(Rejected));

        assert_eq!(accepts(DISK_CHECK_INTERVAL, "1"), Ok("1".into()));
        assert_eq!(
            accepts(DISK_CHECK_INTERVAL, "3600000"),
            Ok("3600000".into())
        );
        assert_eq!(accepts(DISK_CHECK_INTERVAL, "3600001"), Err(Rejected));
        assert_eq!(accepts(DISK_CHECK_INTERVAL, "1s"), Err(Rejected));

        assert_eq!(accepts(SCRUB_BYTES_PER_SEC, "0"), Ok("0".into()));
        let most = MAX_SCRUB_BYTES_PER_SEC.to_string();
        assert_eq!(accepts(SCRUB_BYTES_PER_SEC, &most), Ok(most.clone()));
        assert_eq!(accepts(SCRUB_BYTES_PER_SEC, "10737418241"), Err(Rejected));
        assert_eq!(accepts(SCRUB_BYTES_PER_SEC, "8MiB"), Err(Rejected));
    }

    #[test]
    fn rejected_values_leave_the_previous_value() {
        let spec = by_key(SHARDS).unwrap();
        let mut config = Config::default();
        (spec.set)(&mut config, "3", Source::Env(spec.env)).unwrap();
        assert_eq!(
            (spec.set)(&mut config, "0", Source::Flag("--shards")),
            Err(Rejected)
        );
        assert_eq!(
            (spec.get)(&config),
            (Value::Integer(3), &Source::Env(spec.env))
        );
    }

    #[test]
    fn quote_escapes_what_toml_needs() {
        assert_eq!(quote("plain"), "\"plain\"");
        assert_eq!(quote("a\"b\\c"), "\"a\\\"b\\\\c\"");
        assert_eq!(quote("\n\t\r"), "\"\\n\\t\\r\"");
        assert_eq!(quote("\u{1}\u{7f}"), "\"\\u0001\\u007F\"");
        assert_eq!(quote("café"), "\"café\"");
        assert_eq!(quote("a\u{202e}b"), "\"a\\u202Eb\"");
    }

    #[test]
    fn kind_names() {
        assert_eq!(Kind::String.name(), "string");
        assert_eq!(Kind::Integer.name(), "integer");
        assert_eq!(Kind::IntegerOrAuto.name(), "integer or \"auto\"");
    }
}
