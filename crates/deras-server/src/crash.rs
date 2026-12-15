// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Crash records (PLAN 16.2): a panic is a detected bug, so the process
//! records what it knows and stops instead of continuing in an unknown state.
//! The next start reports every record it has not reported yet.
//!
//! A record is `key: value` lines, then the backtrace. Records live in
//! `crashes/` inside the data directory, named
//! `crash-<unix ms>-<pid>-<n>.txt`; once reported, `.txt` becomes
//! `.reported.txt`, and only the newest [`KEPT`] records stay.

use std::fmt::Write as _;
use std::io::{Read as _, Write as _};
use std::panic::PanicHookInfo;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// Directory inside the data directory that holds crash records.
pub(crate) const DIR: &str = "crashes";
/// Version of the record layout, the first line of every record.
const FORMAT: u32 = 1;
/// Records kept on disk; a crash loop must not fill the disk.
const KEPT: usize = 32;
/// New records described one by one at start; the rest are counted.
const DESCRIBED: usize = 8;
/// Entries of the directory looked at; beyond this the directory is not ours.
const MAX_ENTRIES: usize = 4096;
/// Bytes of a record read back at start; the fields come before the backtrace.
const MAX_READ: u64 = 64 * 1024;
const REPORTED: &str = ".reported.txt";
/// Panics of this process so far, which tells their records apart.
static SEQUENCE: AtomicU32 = AtomicU32::new(0);

/// Installs a panic hook that writes a record into `dir` and to stderr
/// before the process aborts (release builds use `panic = "abort"`).
pub(crate) fn install_hook(dir: PathBuf) {
    std::panic::set_hook(Box::new(move |info| {
        let millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis());
        let record = render(info, millis);
        let _ = std::io::stderr().lock().write_all(record.as_bytes());
        // Two shards can panic in the same millisecond; each gets its own file.
        let n = SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let _ = write_record(&dir.join(file_name(millis, std::process::id(), n)), &record);
    }));
}

fn render(info: &PanicHookInfo<'_>, millis: u128) -> String {
    let thread = std::thread::current();
    let name = thread.name().unwrap_or("unnamed");
    let mut record = String::new();
    let _ = writeln!(record, "deras-server crash record");
    let _ = writeln!(record, "format: {FORMAT}");
    let _ = writeln!(record, "version: {}", env!("CARGO_PKG_VERSION"));
    let _ = writeln!(record, "time_unix_ms: {millis}");
    let _ = writeln!(record, "pid: {}", std::process::id());
    let _ = writeln!(record, "thread: {name}");
    if let Some(shard) = shard_of(name) {
        let _ = writeln!(record, "shard: {shard}");
    }
    if let Some(location) = info.location() {
        let _ = writeln!(
            record,
            "location: {}:{}:{}",
            location.file(),
            location.line(),
            location.column()
        );
    }
    let message = info.payload_as_str().unwrap_or("non-string panic payload");
    // One line per field: a multi-line message would read as more fields.
    let _ = writeln!(record, "message: {}", message.replace('\n', " "));
    let _ = writeln!(
        record,
        "backtrace:\n{}",
        std::backtrace::Backtrace::force_capture()
    );
    record
}

/// The shard a thread serves, from its name (`shard-3`).
fn shard_of(thread: &str) -> Option<usize> {
    thread.strip_prefix("shard-")?.parse().ok()
}

/// The time is zero-padded, so names sort by time. `n` counts the panics of
/// this process, so no record overwrites another.
fn file_name(millis: u128, pid: u32, n: u32) -> String {
    format!("crash-{millis:020}-{pid}-{n}.txt")
}

fn write_record(path: &Path, record: &str) -> std::io::Result<()> {
    let mut file = std::fs::File::create_new(path)?;
    file.write_all(record.as_bytes())?;
    file.sync_all()
}

/// Describes the records in `dir` that no start has reported yet, marks them
/// reported, and deletes the oldest reported ones beyond [`KEPT`]. Returns
/// the lines to log. Never fails the start: a problem becomes a line too.
pub(crate) fn report_previous(dir: &Path) -> Vec<String> {
    let mut lines = Vec::new();
    let names = match records(dir) {
        Ok(names) => names,
        Err(e) => {
            return vec![format!(
                "cannot read crash records in {}: {e}",
                dir.display()
            )];
        }
    };
    let (mut reported, fresh): (Vec<String>, Vec<String>) =
        names.into_iter().partition(|name| name.ends_with(REPORTED));
    for (index, name) in fresh.iter().enumerate() {
        let path = dir.join(name);
        if index < DESCRIBED {
            lines.push(describe(&path));
        }
        let marked = format!("{}{REPORTED}", name.trim_end_matches(".txt"));
        match std::fs::rename(&path, dir.join(&marked)) {
            Ok(()) => reported.push(marked),
            Err(e) => lines.push(format!("cannot mark {} as reported: {e}", path.display())),
        }
    }
    if let Some(more) = fresh.len().checked_sub(DESCRIBED).filter(|&n| n > 0) {
        lines.push(format!("{more} more crash records in {}", dir.display()));
    }
    reported.sort_unstable();
    let excess = reported.len().saturating_sub(KEPT);
    for name in reported.iter().take(excess) {
        if let Err(e) = std::fs::remove_file(dir.join(name)) {
            lines.push(format!("cannot delete old crash record {name}: {e}"));
        }
    }
    lines
}

/// Names of the crash records in `dir`, oldest first.
fn records(dir: &Path) -> std::io::Result<Vec<String>> {
    let mut names = Vec::new();
    for entry in std::fs::read_dir(dir)?.take(MAX_ENTRIES) {
        let name = entry?.file_name();
        let Some(name) = name.to_str() else { continue };
        // Only names this module wrote, which are always lower case.
        if name.starts_with("crash-") && Path::new(name).extension().is_some_and(|ext| ext == "txt")
        {
            names.push(name.to_owned());
        }
    }
    names.sort_unstable();
    Ok(names)
}

/// One log line for a record: what crashed, where, and in which version.
fn describe(path: &Path) -> String {
    let mut bytes = Vec::new();
    let read =
        std::fs::File::open(path).and_then(|file| file.take(MAX_READ).read_to_end(&mut bytes));
    if let Err(e) = read {
        return format!(
            "previous run crashed; cannot read its record {}: {e}",
            path.display()
        );
    }
    let text = String::from_utf8_lossy(&bytes);
    let field = |key: &str| {
        text.lines()
            .take_while(|line| *line != "backtrace:")
            .find_map(|line| line.strip_prefix(key)?.strip_prefix(": "))
            .unwrap_or("unknown")
    };
    format!(
        "previous run crashed: {} (at {}, thread {}, version {}); record {}",
        field("message"),
        field("location"),
        field("thread"),
        field("version"),
        path.display()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(name: &str) -> Self {
            let dir =
                std::env::temp_dir().join(format!("deras-crash-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        fn names(&self) -> Vec<String> {
            let mut names: Vec<String> = std::fs::read_dir(&self.0)
                .unwrap()
                .map(|e| e.unwrap().file_name().into_string().unwrap())
                .collect();
            names.sort();
            names
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn record(message: &str) -> String {
        format!(
            "deras-server crash record\nformat: 1\nversion: 9.9.9\nthread: shard-2\nshard: 2\n\
             location: src/x.rs:1:2\nmessage: {message}\nbacktrace:\nmessage: not this one\n"
        )
    }

    #[test]
    fn names_sort_by_time() {
        assert_eq!(
            file_name(1_700_000_000_000, 42, 0),
            "crash-00000001700000000000-42-0.txt"
        );
        assert!(file_name(999, 1, 0) < file_name(1000, 1, 0));
        assert_ne!(file_name(1, 1, 0), file_name(1, 1, 1));
    }

    #[test]
    fn shard_comes_from_the_thread_name() {
        assert_eq!(shard_of("shard-0"), Some(0));
        assert_eq!(shard_of("shard-17"), Some(17));
        assert_eq!(shard_of("main"), None);
        assert_eq!(shard_of("shard-x"), None);
        assert_eq!(shard_of("myshard-1"), None);
    }

    #[test]
    fn new_records_are_reported_once() {
        let dir = TempDir::new("once");
        std::fs::write(
            dir.0.join(file_name(1, 7, 0)),
            record("index out of bounds"),
        )
        .unwrap();
        std::fs::write(dir.0.join("unrelated.txt"), "keep").unwrap();

        let lines = report_previous(&dir.0);
        assert_eq!(
            lines,
            [format!(
                "previous run crashed: index out of bounds (at src/x.rs:1:2, thread shard-2, \
                 version 9.9.9); record {}",
                dir.0.join(file_name(1, 7, 0)).display()
            )]
        );
        assert_eq!(
            dir.names(),
            [
                "crash-00000000000000000001-7-0.reported.txt",
                "unrelated.txt"
            ]
        );
        assert_eq!(report_previous(&dir.0), Vec::<String>::new());
    }

    #[test]
    fn a_damaged_record_is_still_reported() {
        let dir = TempDir::new("damaged");
        std::fs::write(
            dir.0.join(file_name(1, 1, 0)),
            b"deras-server crash record\nmess\xffage",
        )
        .unwrap();
        let lines = report_previous(&dir.0);
        assert!(
            lines[0].starts_with(
                "previous run crashed: unknown (at unknown, thread unknown, version unknown)"
            ),
            "{lines:?}"
        );
    }

    #[test]
    fn many_records_are_counted_and_old_ones_deleted() {
        let dir = TempDir::new("many");
        for millis in 0..40 {
            let name = file_name(millis, 1, 0).replace(".txt", REPORTED);
            std::fs::write(dir.0.join(name), record("old")).unwrap();
        }
        for millis in 100..(100 + DESCRIBED as u128 + 3) {
            std::fs::write(dir.0.join(file_name(millis, 1, 0)), record("new")).unwrap();
        }
        let lines = report_previous(&dir.0);
        assert_eq!(lines.len(), DESCRIBED + 1, "{lines:#?}");
        assert!(
            lines[..DESCRIBED]
                .iter()
                .all(|l| l.starts_with("previous run crashed: new"))
        );
        assert_eq!(
            lines[DESCRIBED],
            format!("3 more crash records in {}", dir.0.display())
        );

        let names = dir.names();
        assert_eq!(names.len(), KEPT);
        assert!(names.iter().all(|n| n.ends_with(REPORTED)));
        // The newest survive: all the new ones and the newest old ones.
        assert_eq!(
            names[0],
            file_name(40 + DESCRIBED as u128 + 3 - KEPT as u128, 1, 0).replace(".txt", REPORTED)
        );
        assert_eq!(
            names[KEPT - 1],
            file_name(100 + DESCRIBED as u128 + 2, 1, 0).replace(".txt", REPORTED)
        );
    }

    #[test]
    fn exactly_the_described_count_needs_no_summary() {
        let dir = TempDir::new("exact");
        for millis in 0..DESCRIBED as u128 {
            std::fs::write(dir.0.join(file_name(millis, 1, 0)), record("x")).unwrap();
        }
        assert_eq!(report_previous(&dir.0).len(), DESCRIBED);
        assert_eq!(dir.names().len(), DESCRIBED);
    }

    #[test]
    fn exactly_kept_records_are_all_kept() {
        let dir = TempDir::new("kept");
        for millis in 0..KEPT as u128 {
            std::fs::write(
                dir.0
                    .join(file_name(millis, 1, 0).replace(".txt", REPORTED)),
                "x",
            )
            .unwrap();
        }
        assert_eq!(report_previous(&dir.0), Vec::<String>::new());
        assert_eq!(dir.names().len(), KEPT);
    }

    #[test]
    fn problems_become_lines() {
        let dir = TempDir::new("problems");
        let missing = dir.0.join("missing");
        let lines = report_previous(&missing);
        assert_eq!(lines.len(), 1);
        assert!(
            lines[0].starts_with("cannot read crash records in "),
            "{lines:?}"
        );

        // A directory named like a record can be neither read nor deleted.
        std::fs::create_dir(dir.0.join(file_name(1, 1, 0))).unwrap();
        let lines = report_previous(&dir.0);
        assert!(
            lines[0].starts_with("previous run crashed; cannot read its record "),
            "{lines:?}"
        );
    }

    #[test]
    fn only_the_start_of_a_record_is_read() {
        let dir = TempDir::new("bounded");
        let padded = |filler: usize| {
            format!(
                "deras-server crash record\nfiller: {}\nmessage: late\n",
                "x".repeat(filler)
            )
        };
        let near = dir.0.join(file_name(1, 1, 0));
        std::fs::write(&near, padded(4096)).unwrap();
        assert!(describe(&near).contains("crashed: late ("));
        let far = dir.0.join(file_name(2, 1, 0));
        std::fs::write(&far, padded(usize::try_from(MAX_READ).unwrap())).unwrap();
        assert!(describe(&far).contains("crashed: unknown ("));
    }

    #[test]
    fn records_skip_other_files() {
        let dir = TempDir::new("skip");
        for name in ["crash-1.txt", "crash-2.log", "notes.txt", "xcrash-3.txt"] {
            std::fs::write(dir.0.join(name), "").unwrap();
        }
        assert_eq!(records(&dir.0).unwrap(), ["crash-1.txt"]);
    }
}
