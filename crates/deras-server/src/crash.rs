// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Crash records (PLAN 16.2): a panic is a detected bug, so the process
//! records what it knows and stops instead of continuing in an unknown state.

use std::fmt::Write as _;
use std::io::Write as _;
use std::panic::PanicHookInfo;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

/// Installs a panic hook that writes `crash-<unix-ms>-<pid>.txt` into `dir`
/// and to stderr before the process aborts (release builds use `panic = "abort"`).
pub(crate) fn install_hook(dir: PathBuf) {
    std::panic::set_hook(Box::new(move |info| {
        let record = render(info);
        let _ = std::io::stderr().lock().write_all(record.as_bytes());
        let _ = write_record(&dir, &record);
    }));
}

fn render(info: &PanicHookInfo<'_>) -> String {
    let thread = std::thread::current();
    let mut record = String::new();
    let _ = writeln!(record, "deras-server crash record");
    let _ = writeln!(record, "version: {}", env!("CARGO_PKG_VERSION"));
    let _ = writeln!(record, "pid: {}", std::process::id());
    let _ = writeln!(record, "thread: {}", thread.name().unwrap_or("unnamed"));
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
    let _ = writeln!(record, "message: {message}");
    let _ = writeln!(
        record,
        "backtrace:\n{}",
        std::backtrace::Backtrace::force_capture()
    );
    record
}

fn write_record(dir: &Path, record: &str) -> std::io::Result<PathBuf> {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis());
    let path = dir.join(format!("crash-{millis}-{}.txt", std::process::id()));
    let mut file = std::fs::File::create(&path)?;
    file.write_all(record.as_bytes())?;
    file.sync_all()?;
    Ok(path)
}
