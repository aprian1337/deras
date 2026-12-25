// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The machine a run was made on, as a report has to tell.

use std::fs;
use std::path::Path;
use std::process::Command;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// What a reader needs to judge a number, or to get it again.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Machine {
    pub(crate) cpu: String,
    pub(crate) cpus: usize,
    pub(crate) memory_mib: u64,
    pub(crate) kernel: String,
    /// The file system of the data directory and its options.
    pub(crate) filesystem: String,
    /// What `deras tune` finds.
    pub(crate) tune: Value,
    /// What `deras tune --disk` measured before the runs, if it was asked.
    pub(crate) disk: Option<Disk>,
}

/// What the disk can do, by itself.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct Disk {
    pub(crate) name: String,
    pub(crate) write_bytes_per_second: u64,
    pub(crate) read_bytes_per_second: u64,
    /// The time a write of 4 KiB and its sync take, at the median.
    pub(crate) sync_us: u64,
}

impl Machine {
    /// Reads this machine. `deras` measures the disk that `data` is on, unless
    /// `skip_disk`.
    pub(crate) fn read(deras: &Path, data: &Path, skip_disk: bool) -> Result<Self, String> {
        let read = |path: &str| fs::read_to_string(path).unwrap_or_default();
        let memory = read("/proc/meminfo");
        Ok(Self {
            cpu: after(&read("/proc/cpuinfo"), "model name").unwrap_or("unknown".into()),
            cpus: std::thread::available_parallelism().map_or(1, usize::from),
            memory_mib: after(&memory, "MemTotal")
                .and_then(|kib| kib.split(' ').next()?.parse::<u64>().ok())
                .map_or(0, |kib| kib / 1024),
            kernel: read("/proc/sys/kernel/osrelease").trim().to_owned(),
            filesystem: filesystem(&read("/proc/self/mounts"), data),
            tune: json(deras, &["tune", "--output", "json"], data)?,
            disk: (!skip_disk).then(|| measure(deras, data)).transpose()?,
        })
    }
}

/// The value of the first line `name : value`.
fn after(text: &str, name: &str) -> Option<String> {
    text.lines().find_map(|line| {
        let (key, value) = line.split_once(':')?;
        (key.trim() == name).then(|| value.trim().to_owned())
    })
}

/// The type and the options of the file system `path` is on.
fn filesystem(mounts: &str, path: &Path) -> String {
    let path = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    let mounts = mounts.lines().filter_map(|line| {
        let mut fields = line.split(' ').skip(1);
        let point = fields.next()?;
        path.starts_with(point).then(|| {
            (
                point.len(),
                format!(
                    "{} ({})",
                    fields.next().unwrap_or_default(),
                    fields.next().unwrap_or_default()
                ),
            )
        })
    });
    let deepest = mounts.max_by_key(|(depth, _)| *depth);
    deepest.map_or_else(|| "unknown".into(), |(_, filesystem)| filesystem)
}

/// Runs `deras` and reads the document it prints.
pub(crate) fn json(deras: &Path, args: &[&str], data: &Path) -> Result<Value, String> {
    let failed = |e: &dyn std::fmt::Display| format!("`deras {}`: {e}", args.join(" "));
    let mut command = Command::new(deras);
    let output = command.args(args).arg("--data-dir").arg(data).output();
    let output = output.map_err(|e| failed(&e))?;
    if !output.status.success() {
        return Err(failed(&String::from_utf8_lossy(&output.stderr)));
    }
    serde_json::from_slice(&output.stdout).map_err(|e| failed(&e))
}

fn measure(deras: &Path, data: &Path) -> Result<Disk, String> {
    let measured = json(deras, &["tune", "--disk", "--output", "json"], data)?;
    let number = |path: &str| measured.pointer(path).and_then(Value::as_u64).unwrap_or(0);
    Ok(Disk {
        name: measured["disk"].as_str().unwrap_or("unknown").to_owned(),
        write_bytes_per_second: number("/write/bytes_per_second"),
        read_bytes_per_second: number("/read/bytes_per_second"),
        sync_us: number("/sync_us"),
    })
}
