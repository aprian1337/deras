// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Static node configuration (PLAN 5.15).
//!
//! Each option starts at its default and can be set, in rising precedence, by
//! the TOML file, by its `DERAS_*` environment variable, and by its flag.
//! Every value keeps where it came from, for `config show --effective`.
//! Loading only reads: it checks everything, reports every problem at once with
//! the option, the source of the bad value, and the fix, and touches nothing,
//! so an invalid configuration fails before the data directory is created or
//! written (issue #89).

mod file;
mod options;
mod render;

use std::ffi::OsString;
use std::fmt;
use std::io::Read as _;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::engine::DataConfig;
use deras_io::compio::Driver;
use deras_storage::SpaceConfig;
use deras_term::Diagnostic;

pub(crate) use options::{OPTIONS, Spec, by_flag};

pub(crate) use options::quote;
#[cfg(any(test, feature = "fuzzing"))]
pub(crate) use options::{CACHE_BYTES, MAX_SHARDS, SHARDS, Value};
pub(crate) use render::{cache_reason, reference, shards_reason, show, show_json, validation_json};

#[cfg(not(any(test, feature = "fuzzing")))]
use options::MAX_SHARDS;
use options::SHARED_CORES_UP_TO;

/// Largest configuration file the node reads. A node file is a few hundred
/// bytes; anything near this is a mistake, such as pointing at a data file.
pub(crate) const MAX_FILE_BYTES: u64 = 1024 * 1024;

/// Environment variables with the `DERAS_` prefix that are not options: the
/// node's own, and those of the program it is part of.
const NOT_OPTIONS: [&str; 7] = [
    "DERAS_CONFIG",
    "DERAS_CONTAINER",
    "DERAS_FAULT",
    "DERAS_NO_UPDATE_CHECK",
    "DERAS_SERVERS",
    "DERAS_TEST_RELEASE_KEYS",
    "DERAS_UPDATE_URL",
];

/// Longest piece of a rejected value or an unknown name quoted back in a
/// message.
const MAX_QUOTED: usize = 80;

/// Longest piece of a path quoted back in a message. Longer than a value,
/// so that the paths people use are shown whole.
const MAX_QUOTED_PATH: usize = 200;

/// Where a value came from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Source {
    Default,
    File { path: PathBuf, line: usize },
    Env(&'static str),
    Flag(&'static str),
}

impl fmt::Display for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Default => f.write_str("default"),
            Self::File { path, line } => write!(f, "{}:{line}", shorten_path(path)),
            Self::Env(name) => write!(f, "environment variable {name}"),
            Self::Flag(flag) => write!(f, "flag {flag}"),
        }
    }
}

/// A value and where it came from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Setting<T> {
    pub(crate) value: T,
    pub(crate) source: Source,
}

impl<T> Setting<T> {
    const fn default(value: T) -> Self {
        Self {
            value,
            source: Source::Default,
        }
    }

    fn set(&mut self, value: T, source: Source) {
        self.value = value;
        self.source = source;
    }
}

/// How many shards to run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Shards {
    /// Size from the CPUs available to the process (PLAN 5.20).
    Auto,
    Count(NonZeroUsize),
}

/// How much memory the caches of all shards take.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CacheSize {
    /// Size from the memory the process may use.
    Auto,
    Bytes(u64),
}

/// The least a shard's caches take. With less, reads of older messages would
/// drop blocks before they are used.
pub(crate) const MIN_SHARD_CACHE_BYTES: u64 = 16 << 20;
/// What they take where the system does not say how much memory there is.
const USUAL_SHARD_CACHE_BYTES: u64 = 128 << 20;

/// The merged configuration, each value with its source.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Config {
    pub(crate) data_dir: Setting<PathBuf>,
    pub(crate) listen: Setting<SocketAddr>,
    pub(crate) shards: Setting<Shards>,
    pub(crate) control_plane_cores: Setting<usize>,
    pub(crate) driver: Setting<Driver>,
    pub(crate) drain_timeout: Setting<Duration>,
    pub(crate) disk_reserve_percent: Setting<u8>,
    pub(crate) disk_check_interval: Setting<Duration>,
    pub(crate) cache: Setting<CacheSize>,
    pub(crate) scrub_bytes_per_sec: Setting<u64>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            data_dir: Setting::default(PathBuf::from("deras-data")),
            listen: Setting::default(SocketAddr::from(([127, 0, 0, 1], 7400))),
            shards: Setting::default(Shards::Auto),
            control_plane_cores: Setting::default(2),
            driver: Setting::default(Driver::Auto),
            drain_timeout: Setting::default(Duration::from_millis(5000)),
            disk_reserve_percent: Setting::default(SpaceConfig::DEFAULT.reserve_percent),
            disk_check_interval: Setting::default(SpaceConfig::DEFAULT.check_interval),
            cache: Setting::default(CacheSize::Auto),
            scrub_bytes_per_sec: Setting::default(DataConfig::DEFAULT.scrub_bytes_per_sec),
        }
    }
}

impl Config {
    /// The shard count for a machine whose process may use `cores` CPUs.
    pub(crate) fn shard_count(&self, cores: NonZeroUsize) -> usize {
        match self.shards.value {
            Shards::Count(count) => count.get(),
            Shards::Auto if cores.get() <= SHARED_CORES_UP_TO => cores.get(),
            Shards::Auto => cores
                .get()
                .saturating_sub(self.control_plane_cores.value)
                .clamp(1, MAX_SHARDS),
        }
    }

    /// Bytes for the caches of all `shards`, where the process may use
    /// `memory` bytes.
    pub(crate) fn cache_bytes(&self, shards: usize, memory: Option<u64>) -> u64 {
        let shards = shards as u64;
        match (self.cache.value, memory) {
            (CacheSize::Bytes(bytes), _) => bytes,
            (CacheSize::Auto, Some(memory)) => (memory / 4).max(MIN_SHARD_CACHE_BYTES * shards),
            (CacheSize::Auto, None) => USUAL_SHARD_CACHE_BYTES * shards,
        }
    }
}

/// What the node runs with: the configuration resolved for this machine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Node {
    pub(crate) data_dir: PathBuf,
    pub(crate) listen: SocketAddr,
    pub(crate) shards: usize,
    /// CPUs the process may use, read once before any shard is pinned.
    pub(crate) cores: NonZeroUsize,
    pub(crate) driver: Driver,
    pub(crate) drain_timeout: Duration,
    /// Free space kept on the data disk, and how often it is read.
    pub(crate) space: SpaceConfig,
    /// Memory the process may use, if the system says.
    pub(crate) memory: Option<u64>,
    /// Bytes the caches of all shards take together.
    pub(crate) cache_bytes: u64,
    /// Bytes a second all shards together read to check the data at rest.
    pub(crate) scrub_bytes_per_sec: u64,
}

impl Node {
    /// What each shard keeps its data with: its part of what the node has.
    pub(crate) fn data(&self) -> DataConfig {
        let shards = self.shards.max(1) as u64;
        let caches = usize::try_from(self.cache_bytes / shards).unwrap_or(usize::MAX);
        let mut data = DataConfig::DEFAULT.with_cache(caches);
        data.space = self.space;
        // The rate is the node's, for its one disk.
        data.scrub_bytes_per_sec = self.scrub_bytes_per_sec.div_ceil(shards);
        data
    }
}

/// A configuration file read from disk.
#[derive(Clone, Debug)]
pub(crate) struct ConfigFile {
    pub(crate) path: PathBuf,
    pub(crate) text: String,
}

/// Everything a configuration is built from.
pub(crate) struct Inputs<'a> {
    pub(crate) file: Option<&'a ConfigFile>,
    /// The process environment; only `DERAS_*` variables are read.
    pub(crate) env: &'a [(OsString, OsString)],
    /// Flags from the command line, in order.
    pub(crate) flags: &'a [(&'static Spec, String)],
    /// CPUs the process may use.
    pub(crate) cores: NonZeroUsize,
    /// Memory the process may use, if the system says.
    pub(crate) memory: Option<u64>,
}

/// A valid configuration.
#[derive(Debug)]
pub(crate) struct Loaded {
    pub(crate) config: Config,
    pub(crate) node: Node,
    /// The file it was read from, if any.
    pub(crate) file: Option<PathBuf>,
    /// Things worth fixing that do not stop the node, such as an unknown
    /// `DERAS_*` variable.
    pub(crate) warnings: Vec<Problem>,
}

/// Why a configuration cannot be used, with the warnings found on the way,
/// which are worth showing too.
#[derive(Debug)]
pub(crate) struct Invalid {
    pub(crate) problems: Vec<Problem>,
    pub(crate) warnings: Vec<Problem>,
}

/// One reason a configuration is invalid.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Problem {
    /// The option at fault, when there is one. An unknown key is kept as
    /// written, cut to [`MAX_QUOTED`] characters.
    pub(crate) option: Option<String>,
    /// Where the bad value came from.
    pub(crate) source: Option<Source>,
    pub(crate) what: String,
    pub(crate) fix: String,
}

impl Problem {
    /// What happened, led by the option and the source of its value:
    /// "runtime.shards (flag --shards): `0` is not accepted".
    ///
    /// The option is escaped, since an unknown key is the user's text; the
    /// headline is always one line.
    pub(crate) fn headline(&self) -> String {
        let option = self.option.as_deref().map(shorten);
        match (option, &self.source) {
            (Some(option), Some(source)) => format!("{option} ({source}): {}", self.what),
            (Some(option), None) => format!("{option}: {}", self.what),
            (None, Some(source)) => format!("{source}: {}", self.what),
            (None, None) => self.what.clone(),
        }
    }

    /// The problem as an error.
    pub(crate) fn error(&self) -> Diagnostic {
        Diagnostic::error(self.headline(), self.fix.clone())
    }

    /// The problem as a warning.
    pub(crate) fn warning(&self) -> Diagnostic {
        Diagnostic::warning(self.headline(), self.fix.clone())
    }
}

/// Reads a configuration file, refusing anything over [`MAX_FILE_BYTES`].
pub(crate) fn read_file(path: &Path) -> Result<ConfigFile, Problem> {
    let problem = |what: String, fix: &str| Problem {
        option: None,
        source: None,
        what: format!("{}: {what}", shorten_path(path)),
        fix: fix.to_owned(),
    };
    let file = std::fs::File::open(path).map_err(|e| {
        problem(
            format!("cannot open the configuration file: {e}"),
            "check the path given with --config or DERAS_CONFIG",
        )
    })?;
    let mut bytes = Vec::new();
    file.take(MAX_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| {
            problem(
                format!("cannot read the configuration file: {e}"),
                "check that it is a readable file",
            )
        })?;
    if bytes.len() as u64 > MAX_FILE_BYTES {
        return Err(problem(
            format!("the configuration file is larger than {MAX_FILE_BYTES} bytes"),
            "check that --config or DERAS_CONFIG points at the node's TOML file",
        ));
    }
    let text = String::from_utf8(bytes).map_err(|e| {
        problem(
            format!(
                "the configuration file is not UTF-8 (at byte {})",
                e.utf8_error().valid_up_to()
            ),
            "save it as UTF-8, as TOML requires",
        )
    })?;
    Ok(ConfigFile {
        path: path.to_owned(),
        text,
    })
}

/// Builds and checks the configuration. Reads nothing but the metadata of the
/// data directory, and writes nothing.
pub(crate) fn load(inputs: &Inputs<'_>) -> Result<Loaded, Invalid> {
    let mut config = Config::default();
    let mut problems = Vec::new();
    let mut warnings = Vec::new();
    if let Some(file) = inputs.file {
        file::apply_file(&mut config, file, &mut problems);
    }
    apply_env(&mut config, inputs.env, &mut problems, &mut warnings);
    for (spec, text) in inputs.flags {
        // Every option reachable by a flag has one.
        let flag = spec.flag.unwrap_or("--");
        if let Err(problem) = apply(&mut config, spec, text, Source::Flag(flag)) {
            problems.push(problem);
        }
    }
    if !problems.is_empty() {
        // Checks across options would compare against values that failed.
        return Err(Invalid { problems, warnings });
    }

    let shards = config.shard_count(inputs.cores);
    problems.extend(check_ports(&config, shards));
    problems.extend(check_cache(&config, shards, inputs.memory));
    problems.extend(check_data_dir(&config));
    let space = match space_config(&config) {
        Ok(space) => space,
        Err(problem) => {
            problems.push(problem);
            SpaceConfig::DEFAULT
        }
    };
    if !problems.is_empty() {
        return Err(Invalid { problems, warnings });
    }
    let node = Node {
        data_dir: config.data_dir.value.clone(),
        listen: config.listen.value,
        shards,
        cores: inputs.cores,
        driver: config.driver.value,
        drain_timeout: config.drain_timeout.value,
        space,
        memory: inputs.memory,
        cache_bytes: config.cache_bytes(shards, inputs.memory),
        scrub_bytes_per_sec: config.scrub_bytes_per_sec.value,
    };
    Ok(Loaded {
        config,
        node,
        file: inputs.file.map(|f| f.path.clone()),
        warnings,
    })
}

/// Sets one option from text, or describes why the text is not accepted.
fn apply(config: &mut Config, spec: &Spec, text: &str, source: Source) -> Result<(), Problem> {
    (spec.set)(config, text, source.clone()).map_err(|options::Rejected| Problem {
        option: Some(spec.key.to_owned()),
        source: Some(source),
        what: format!("`{}` is not accepted", shorten(text)),
        fix: format!("set it to {}", spec.expected),
    })
}

fn apply_env(
    config: &mut Config,
    env: &[(OsString, OsString)],
    problems: &mut Vec<Problem>,
    warnings: &mut Vec<Problem>,
) {
    let mut ours: Vec<(&str, &OsString)> = env
        .iter()
        .filter_map(|(name, value)| Some((name.to_str()?, value)))
        .filter(|(name, _)| name.starts_with("DERAS_") && !NOT_OPTIONS.contains(name))
        .collect();
    // Sorted, so messages come in the same order on every run.
    ours.sort_unstable_by_key(|(name, _)| *name);
    for (name, value) in ours {
        let Some(spec) = options::by_env(name) else {
            let fix = match suggest(name, OPTIONS.iter().map(|s| s.env)) {
                Some(known) => format!("rename it to {known}, or unset it"),
                None => String::from("unset it; `deras config reference` lists every option"),
            };
            warnings.push(Problem {
                option: None,
                source: None,
                what: format!(
                    "{} is not a configuration option, so it is ignored",
                    shorten(name)
                ),
                fix,
            });
            continue;
        };
        let source = Source::Env(spec.env);
        let result = match value.to_str() {
            Some(text) => apply(config, spec, text, source),
            None => Err(Problem {
                option: Some(spec.key.to_owned()),
                source: Some(source),
                what: String::from("the value is not valid UTF-8"),
                fix: format!("set it to {}", spec.expected),
            }),
        };
        if let Err(problem) = result {
            problems.push(problem);
        }
    }
}

/// Shard *i* listens on the configured port plus *i*, so the last port must
/// exist. Port 0 picks a free port per shard.
fn check_ports(config: &Config, shards: usize) -> Option<Problem> {
    let port = config.listen.value.port();
    // The shared port, then one port per shard after it.
    let last = usize::from(port) + shards;
    if port == 0 || u16::try_from(last).is_ok() {
        return None;
    }
    Some(Problem {
        option: Some(String::from("listen.native")),
        source: Some(config.listen.source.clone()),
        what: format!(
            "port {port} and a port for each of {shards} shards need ports up to {last}, \
             past the last port, 65535"
        ),
        fix: format!(
            "use a port of at most {}, fewer shards, or port 0 for any free ports",
            usize::from(u16::MAX) - shards
        ),
    })
}

/// Caches that take all memory would end the node once they are full, and
/// shards need a little each.
fn check_cache(config: &Config, shards: usize, memory: Option<u64>) -> Option<Problem> {
    let CacheSize::Bytes(bytes) = config.cache.value else {
        return None;
    };
    let least = MIN_SHARD_CACHE_BYTES * shards as u64;
    let (what, fix) = if bytes < least {
        (
            format!("{bytes} bytes are too few for the caches of {shards} shards"),
            format!("use at least {least}, 16 MiB for each shard, or fewer shards"),
        )
    } else {
        let memory = memory.filter(|&memory| bytes >= memory)?;
        (
            format!("{bytes} bytes are all of the {memory} bytes of memory the node may use"),
            format!("use {} or less, half of it, or \"auto\"", memory / 2),
        )
    };
    Some(Problem {
        option: Some(options::CACHE_BYTES.to_owned()),
        source: Some(config.cache.source.clone()),
        what,
        fix,
    })
}

/// The free-space settings, checked by the storage layer that runs them, so
/// that the message is the one it would give.
fn space_config(config: &Config) -> Result<SpaceConfig, Problem> {
    let mut space = SpaceConfig::DEFAULT;
    space.reserve_percent = config.disk_reserve_percent.value;
    space.check_interval = config.disk_check_interval.value;
    space.validate().map_err(|error| {
        let (key, source) = match error {
            deras_storage::ConfigError::CheckInterval => (
                options::DISK_CHECK_INTERVAL,
                &config.disk_check_interval.source,
            ),
            _ => (
                options::DISK_RESERVE_PERCENT,
                &config.disk_reserve_percent.source,
            ),
        };
        let fix = options::by_key(key)
            .map_or_else(String::new, |spec| format!("set it to {}", spec.expected));
        Problem {
            option: Some(key.to_owned()),
            source: Some(source.clone()),
            what: error.to_string(),
            fix,
        }
    })?;
    Ok(space)
}

/// The data directory may be missing, since the node creates it, but if the
/// path exists it must be a directory, and a path that cannot even be checked,
/// such as one under a file, would fail at start.
fn check_data_dir(config: &Config) -> Option<Problem> {
    let path = &config.data_dir.value;
    let (what, fix) = match std::fs::metadata(path) {
        Ok(meta) if meta.is_dir() => return None,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
        Ok(_) => (
            format!("{} exists and is not a directory", shorten_path(path)),
            "point it at a directory, or at a path that does not exist yet",
        ),
        Err(e) => (
            format!("{} cannot be checked: {e}", shorten_path(path)),
            "point it at a directory the node can reach",
        ),
    };
    Some(Problem {
        option: Some(String::from("data_dir")),
        source: Some(config.data_dir.source.clone()),
        what,
        fix: fix.to_owned(),
    })
}

/// The candidate `name` most likely meant: the only one it is the start of,
/// such as `runtime.drain` for `runtime.drain_timeout_ms`, or else the
/// closest one, if it is close enough to be a typo.
pub(crate) fn suggest<'a>(
    name: &str,
    candidates: impl Iterator<Item = &'a str> + Clone,
) -> Option<&'a str> {
    let mut extending = candidates.clone().filter(|c| c.starts_with(name));
    if let (Some(only), None) = (extending.next(), extending.next()) {
        return Some(only);
    }
    candidates
        .map(|candidate| (distance(name, candidate), candidate))
        .filter(|(d, candidate)| *d <= candidate.len() / 3)
        .min_by_key(|(d, _)| *d)
        .map(|(_, candidate)| candidate)
}

/// Edit distance, case-insensitive: insertions, deletions, substitutions,
/// and swaps of two neighbouring characters each count one, so `shwo` is
/// one edit from `show` (optimal string alignment). Inputs longer than 64
/// bytes are not compared, which keeps the work bounded.
fn distance(a: &str, b: &str) -> usize {
    const LIMIT: usize = 64;
    if a.len() > LIMIT || b.len() > LIMIT {
        return usize::MAX;
    }
    let a: Vec<char> = a.to_lowercase().chars().collect();
    let b: Vec<char> = b.to_lowercase().chars().collect();
    // Three rows of the table: two back, one back, and the current one.
    let mut before: Vec<usize> = vec![0; b.len() + 1];
    let mut previous: Vec<usize> = (0..=b.len()).collect();
    let mut current: Vec<usize> = vec![0; b.len() + 1];
    for (i, ca) in a.iter().enumerate() {
        current[0] = i + 1;
        for (j, cb) in b.iter().enumerate() {
            let replace = previous[j] + usize::from(ca != cb);
            let mut best = replace.min(previous[j + 1] + 1).min(current[j] + 1);
            if i > 0 && j > 0 && a[i - 1] == *cb && b[j - 1] == *ca {
                best = best.min(before[j - 1] + 1);
            }
            current[j + 1] = best;
        }
        std::mem::swap(&mut before, &mut previous);
        std::mem::swap(&mut previous, &mut current);
    }
    previous[b.len()]
}

/// `text` as it is quoted back in a message: control characters and
/// direction overrides escaped, so a value cannot break up, reorder, or
/// recolour the output, and cut to [`MAX_QUOTED`] characters, so one long
/// value cannot flood the log.
fn shorten(text: &str) -> String {
    quote_back(text, MAX_QUOTED)
}

/// `path` as it is quoted back in a message, as [`shorten`] does for values
/// but cut to [`MAX_QUOTED_PATH`] characters.
fn shorten_path(path: &Path) -> String {
    quote_back(&path.to_string_lossy(), MAX_QUOTED_PATH)
}

/// `text` with its control characters and direction overrides escaped, cut
/// so that what is shown, escapes included, is at most `max` characters,
/// with `...` when something was cut. An escape is never cut in half.
pub(crate) fn quote_back(text: &str, max: usize) -> String {
    let mut quoted = String::new();
    let mut shown = 0;
    for c in text.chars() {
        let mut buf = [0; 4];
        let piece = deras_term::sanitize(c.encode_utf8(&mut buf));
        let len = piece.chars().count();
        if shown + len > max {
            quoted.push_str("...");
            break;
        }
        shown += len;
        quoted.push_str(&piece);
    }
    quoted
}

/// `text` cut to `max` characters, with `...` when something was cut.
fn cut(text: &str, max: usize) -> String {
    match text.char_indices().nth(max) {
        Some((end, _)) => format!("{}...", &text[..end]),
        None => text.to_owned(),
    }
}

#[cfg(test)]
mod tests;
