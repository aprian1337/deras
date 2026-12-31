// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The commands of the site's tutorials and guides, run against a node that `deras dev`
//! starts: each has to print what its page says.
//!
//! `DERAS_UPDATE_REFERENCE=1 cargo test -p deras-cli --test tutorials` writes
//! what they print now into the pages.

#![cfg(unix)]
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "a test fails by panicking"
)]

use std::fs;
use std::io::{BufRead as _, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

/// The page's code blocks are at the odd places when it is split here.
const FENCE: &str = "\n```";
/// How long what happens in the background may take.
const PATIENCE: Duration = Duration::from_secs(10);

/// A node started as the quickstart says, on a port of its own.
struct Dev {
    child: Child,
    url: String,
    /// Where the commands run, with `deras` first in the search path.
    dir: tempfile::TempDir,
}

impl Dev {
    fn start() -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_deras"))
            .args(["dev", "--listen", "127.0.0.1:0", "--output", "json"])
            .env_clear()
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let ready: serde_json::Value = serde_json::from_str(&line).unwrap();
        Self {
            child,
            url: ready["url"].as_str().unwrap().to_owned(),
            dir: tempfile::tempdir().unwrap(),
        }
    }

    /// Runs the lines of a block as a reader would, and returns what the
    /// terminal shows.
    fn run(&self, script: &str) -> String {
        let bin = Path::new(env!("CARGO_BIN_EXE_deras")).parent().unwrap();
        let path = std::env::var("PATH").unwrap();
        let output = Command::new("sh")
            .args(["-e", "-c", &format!("exec 2>&1\n{script}")])
            .env_clear()
            .env("PATH", format!("{}:{path}", bin.display()))
            .env("DERAS_SERVERS", &self.url)
            .current_dir(self.dir.path())
            .stdin(Stdio::null())
            .output()
            .unwrap();
        let text = String::from_utf8(output.stdout).unwrap();
        assert!(output.status.success(), "{script}\n{text}");
        text.trim_end().to_owned()
    }
}

impl Drop for Dev {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// `text` as lines to compare: without times, ages, ids and column widths, which
/// differ between runs, and sorted, because partitions are read side by side.
fn steady(text: &str) -> Vec<String> {
    let mut lines: Vec<_> = text
        .lines()
        .map(|line| {
            let words = line.split_whitespace().map(|word| {
                // The strings of a JSON answer are apart from each other.
                let parts = word.split('"').map(|part| {
                    let digits = part.bytes().filter(u8::is_ascii_digit).count();
                    if part.ends_with('Z') && digits >= 14 {
                        "TIME"
                    } else if digits > 0 && digits + 1 == part.len() && part.ends_with('s') {
                        // How many seconds ago something was.
                        "AGE"
                    } else if matches!(part.len(), 8 | 32)
                        && digits > 0
                        && part.bytes().all(|b| b.is_ascii_hexdigit())
                    {
                        "ID"
                    } else {
                        part
                    }
                });
                parts.collect::<Vec<_>>().join("\"")
            });
            words.collect::<Vec<_>>().join(" ")
        })
        .collect();
    lines.sort();
    lines
}

/// Runs a page's commands from top to bottom.
fn follow(page: &str) {
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!("../../site/content/docs/{page}"));
    let text = fs::read_to_string(&path).unwrap();
    let mut parts: Vec<_> = text.split(FENCE).map(str::to_owned).collect();
    let update = std::env::var_os("DERAS_UPDATE_REFERENCE").is_some();
    let dev = Dev::start();
    let mut ran = 0;
    for at in (1..parts.len()).step_by(2) {
        // The node itself runs already.
        let script = match parts[at].strip_prefix("sh\n") {
            Some(script) if script != "deras dev" => script.to_owned(),
            _ => continue,
        };
        let mut printed = dev.run(&script);
        ran += 1;
        // The next block is what it prints, if only the fence is between
        // them.
        let output = parts
            .get(at + 2)
            .filter(|_| parts[at + 1].trim().is_empty());
        let shown = output.and_then(|output| output.strip_prefix("text"));
        let Some(shown) = shown.map(str::trim_start) else {
            continue;
        };
        // A rejected message reaches the dead letters a moment after the
        // worker's word, which is sooner than a reader's next command.
        let late = script.starts_with("deras queue dead-letters");
        let started = Instant::now();
        while late && steady(&printed) != steady(shown) && started.elapsed() < PATIENCE {
            thread::sleep(Duration::from_millis(50));
            printed = dev.run(&script);
        }
        if update {
            if steady(shown) != steady(&printed) {
                parts[at + 2] = format!("text\n{printed}");
            }
        } else {
            assert_eq!(steady(&printed), steady(shown), "{page}: {script}");
        }
    }
    assert!(ran >= 4, "{page}: only {ran} blocks were run");
    if update {
        fs::write(&path, parts.join(FENCE)).unwrap();
    }
}

#[test]
fn the_quickstart_works() {
    follow("get-started/quickstart.md");
}

#[test]
fn the_first_stream_works() {
    follow("get-started/first-stream.md");
}

#[test]
fn the_first_queue_works() {
    follow("get-started/first-queue.md");
}

#[test]
fn the_guide_to_retries_works() {
    follow("guides/retries.md");
}

#[test]
fn the_guide_to_dead_letters_works() {
    follow("guides/dead-letters.md");
}

#[test]
fn the_guide_to_conditional_publishes_works() {
    follow("guides/conditional-publish.md");
}
