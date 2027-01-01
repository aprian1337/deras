// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What the data disk can do: `io-profile.toml` in the data directory,
//! which `deras tune --disk` writes and the node reads (PLAN 5.16).
//!
//! The node logs the profile it found. Background work takes its share of
//! the disk from it once there is an I/O scheduler; until then the numbers
//! are for the person who runs the node.

use std::fmt::Write as _;
use std::io;
use std::path::Path;

use toml::Table;

use crate::config::quote;
use crate::log;

/// The name of the file in the data directory.
pub const FILE: &str = "io-profile.toml";
/// The version of its format.
const FORMAT: i64 = 1;
/// The largest file that is read: a real one is under 1 KiB.
const MAX_LEN: u64 = 64 * 1024;

/// What a disk did under one kind of load.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Rate {
    /// Bytes per second, with large requests one after the other.
    pub bytes_per_second: u64,
    /// Requests of 4 KiB per second, at random places.
    pub iops: u64,
}

/// The measurements of one disk.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IoProfile {
    /// The disk, as the kernel names it.
    pub disk: String,
    /// The day it was measured, such as `2027-01-31`.
    pub measured: String,
    /// The best reads.
    pub read: Rate,
    /// The best writes.
    pub write: Rate,
    /// The middle time of one 4 KiB write and its sync, in microseconds.
    pub sync_us: u64,
    /// Requests of 4 KiB per second at each number of requests at a time:
    /// queue depth, reads, writes.
    pub depths: Vec<(u64, u64, u64)>,
}

impl IoProfile {
    /// The file's text.
    #[must_use]
    pub fn to_toml(&self) -> String {
        let mut text = format!(
            "# What the disk of this data directory can do, measured by `deras tune --disk`.\n\
             # Nodes on identical hardware can use a copy.\n\
             format = {FORMAT}\n\
             disk = {}\n\
             measured = {}\n\
             sync_us = {}\n",
            quote(&self.disk),
            quote(&self.measured),
            self.sync_us
        );
        for (name, rate) in [("read", self.read), ("write", self.write)] {
            let _ = write!(
                text,
                "\n[{name}]\nbytes_per_second = {}\niops = {}\n",
                rate.bytes_per_second, rate.iops
            );
        }
        for (depth, read, write) in &self.depths {
            let _ = write!(
                text,
                "\n[[depth]]\nrequests = {depth}\nread_iops = {read}\nwrite_iops = {write}\n"
            );
        }
        text
    }

    /// Reads the file's text.
    ///
    /// # Errors
    ///
    /// What is wrong with it, as text.
    pub fn parse(text: &str) -> Result<Self, String> {
        let table: Table = text
            .parse()
            .map_err(|e: toml::de::Error| e.message().to_owned())?;
        match table.get("format").and_then(toml::Value::as_integer) {
            Some(FORMAT) => {}
            Some(other) => {
                return Err(format!(
                    "its format is {other}, and this version reads {FORMAT}"
                ));
            }
            None => return Err("it has no `format`".into()),
        }
        let text = |key: &str| {
            let value = table.get(key).and_then(toml::Value::as_str);
            value
                .map(str::to_owned)
                .ok_or_else(|| format!("it has no `{key}`"))
        };
        let rate = |section: &str| {
            let table = table
                .get(section)
                .and_then(toml::Value::as_table)
                .ok_or_else(|| format!("it has no `[{section}]`"))?;
            Ok::<_, String>(Rate {
                bytes_per_second: number(table, "bytes_per_second")?,
                iops: number(table, "iops")?,
            })
        };
        let depths = table.get("depth").and_then(toml::Value::as_array);
        let depths = depths
            .into_iter()
            .flatten()
            .filter_map(toml::Value::as_table);
        Ok(Self {
            disk: text("disk")?,
            measured: text("measured")?,
            read: rate("read")?,
            write: rate("write")?,
            sync_us: number(&table, "sync_us")?,
            depths: depths
                .map(|table| {
                    let number = |key| number(table, key);
                    Ok::<_, String>((
                        number("requests")?,
                        number("read_iops")?,
                        number("write_iops")?,
                    ))
                })
                .collect::<Result<_, _>>()?,
        })
    }

    /// One line on what the disk does, for a log or a person.
    #[must_use]
    pub fn summary(&self) -> String {
        let mb = |bytes: u64| bytes / 1_000_000;
        format!(
            "{}, measured {}: reads {} MB/s and {} IOPS, writes {} MB/s and {} IOPS, sync {} us",
            self.disk,
            self.measured,
            mb(self.read.bytes_per_second),
            self.read.iops,
            mb(self.write.bytes_per_second),
            self.write.iops,
            self.sync_us
        )
    }
}

fn number(table: &Table, key: &str) -> Result<u64, String> {
    table
        .get(key)
        .and_then(toml::Value::as_integer)
        .and_then(|n| u64::try_from(n).ok())
        .ok_or_else(|| format!("`{key}` is not a whole number"))
}

/// Reads the profile in `data_dir`: `None` if there is none.
fn load(data_dir: &Path) -> Result<Option<IoProfile>, String> {
    let path = data_dir.join(FILE);
    let len = match std::fs::metadata(&path) {
        Ok(found) => found.len(),
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.to_string()),
    };
    if len > MAX_LEN {
        return Err(format!("it is over {MAX_LEN} bytes"));
    }
    let text = std::fs::read_to_string(&path).map_err(|e| e.to_string())?;
    IoProfile::parse(&text).map(Some)
}

/// Logs the profile the node runs with, if there is one. A profile that
/// cannot be read is no reason not to start.
pub(crate) fn report(data_dir: &Path) {
    match load(data_dir) {
        Ok(None) => {}
        Ok(Some(profile)) => log::line(&format!("I/O profile {}", profile.summary())),
        Err(reason) => log::warn(&format!(
            "{} is not used: {reason}; `deras tune --disk` writes a new one",
            data_dir.join(FILE).display()
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn profile() -> IoProfile {
        IoProfile {
            disk: "nvme0n1 (Fast \"Disk\" 1TB)".into(),
            measured: "2027-01-31".into(),
            read: Rate {
                bytes_per_second: 3_100_999_999,
                iops: 512_000,
            },
            write: Rate {
                bytes_per_second: 2_000_000_000,
                iops: 300_000,
            },
            sync_us: 38,
            depths: vec![(1, 11_000, 25_000), (32, 512_000, 300_000)],
        }
    }

    #[test]
    fn a_profile_is_read_as_it_was_written() {
        let text = profile().to_toml();
        assert_eq!(IoProfile::parse(&text), Ok(profile()));
        insta::assert_snapshot!(text, @r#"
        # What the disk of this data directory can do, measured by `deras tune --disk`.
        # Nodes on identical hardware can use a copy.
        format = 1
        disk = "nvme0n1 (Fast \"Disk\" 1TB)"
        measured = "2027-01-31"
        sync_us = 38

        [read]
        bytes_per_second = 3100999999
        iops = 512000

        [write]
        bytes_per_second = 2000000000
        iops = 300000

        [[depth]]
        requests = 1
        read_iops = 11000
        write_iops = 25000

        [[depth]]
        requests = 32
        read_iops = 512000
        write_iops = 300000
        "#);
        insta::assert_snapshot!(profile().summary(), @r#"nvme0n1 (Fast "Disk" 1TB), measured 2027-01-31: reads 3100 MB/s and 512000 IOPS, writes 2000 MB/s and 300000 IOPS, sync 38 us"#);
    }

    #[test]
    fn a_wrong_profile_says_what_is_wrong() {
        let good = profile().to_toml();
        let wrong = |from: &str, to: &str| {
            let text = good.replacen(from, to, 1);
            assert_ne!(text, good, "{from}");
            IoProfile::parse(&text).unwrap_err()
        };
        assert_eq!(
            wrong("format = 1", "format = 2"),
            "its format is 2, and this version reads 1"
        );
        assert_eq!(wrong("format = 1", ""), "it has no `format`");
        assert_eq!(wrong("disk = ", "disc = "), "it has no `disk`");
        assert_eq!(wrong("[read]", "[reed]"), "it has no `[read]`");
        assert_eq!(wrong("= 38", "= -38"), "`sync_us` is not a whole number");
        assert_eq!(
            wrong("= 11000", "= 1.5"),
            "`read_iops` is not a whole number"
        );
        assert!(IoProfile::parse("= nonsense").is_err());
    }

    #[test]
    fn a_missing_profile_is_none_and_a_huge_one_refused() {
        let dir = std::env::temp_dir().join(format!("deras-io-profile-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        assert_eq!(load(&dir), Ok(None));
        std::fs::write(dir.join(FILE), profile().to_toml()).unwrap();
        assert_eq!(load(&dir), Ok(Some(profile())));
        let padded = profile().to_toml() + &" ".repeat(64 * 1024);
        std::fs::write(dir.join(FILE), padded).unwrap();
        assert_eq!(load(&dir), Err("it is over 65536 bytes".into()));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
