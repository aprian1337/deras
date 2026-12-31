// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Upgrades: this program starts on what each release before it wrote, and
//! serves all of it.
//!
//! `tests/data/VERSION.pack` is the data directory of a node of that version,
//! which [`write`] filled and which was then stopped. To add one, build the
//! program at its tag and run
//!
//! ```sh
//! DERAS_WRITE_DATA_OF=0.0.2 DERAS_PROGRAM=/path/to/deras cargo test -p deras-cli --test upgrade
//! ```

#![cfg(unix)]
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "a test fails by panicking"
)]

use std::fs::{self, File};
use std::io::{BufRead as _, BufReader, Seek as _, SeekFrom, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

/// A node of `program` on the data in a directory.
struct Node {
    program: PathBuf,
    child: Child,
    url: String,
}

impl Node {
    fn start(program: &Path, data: &Path) -> Self {
        let mut child = Command::new(program)
            .args(["start", "--listen", "127.0.0.1:0", "--shards", "1"])
            .arg("--data-dir")
            .arg(data)
            .env_clear()
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let log = BufReader::new(child.stderr.take().unwrap());
        let (sender, lines) = mpsc::channel();
        thread::spawn(move || {
            for line in log.lines().map_while(Result::ok) {
                let _ = sender.send(line);
            }
        });
        let mut seen = Vec::new();
        let mut url = None;
        while !seen
            .last()
            .is_some_and(|line: &String| line.ends_with("ready"))
        {
            let line = lines.recv_timeout(Duration::from_secs(30));
            let line = line.unwrap_or_else(|_| panic!("it did not start: {seen:#?}"));
            if let Some((_, address)) = line.split_once("native protocol on ") {
                let address = address.split([' ', ',']).next().unwrap_or(address);
                url = Some(format!("deras://{address}"));
            }
            seen.push(line);
        }
        Self {
            program: program.to_owned(),
            child,
            url: url.unwrap_or_else(|| panic!("where does it listen? {seen:#?}")),
        }
    }

    /// Runs a command that has to succeed, and returns the lines it printed.
    fn run(&self, args: &[&str]) -> Vec<String> {
        let mut command = Command::new(&self.program);
        command
            .args(args)
            .env_clear()
            .env("DERAS_SERVERS", &self.url);
        let ran = command.stdin(Stdio::null()).output().unwrap();
        let problem = String::from_utf8_lossy(&ran.stderr);
        assert!(ran.status.success(), "{args:?}: {problem}");
        let printed = String::from_utf8(ran.stdout).unwrap();
        printed.lines().map(str::to_owned).collect()
    }

    /// Stops it as an operator does, so that its files are whole.
    fn stop(mut self) {
        let pid = self.child.id().to_string();
        assert!(Command::new("kill").arg(&pid).status().unwrap().success());
        assert!(self.child.wait().unwrap().success());
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Fills a node with something of everything that it keeps.
fn write(node: &Node) {
    // Kept forever, or a test in a year finds nothing.
    let forever = "retention_ms=-1";
    node.run(&[
        "stream",
        "create",
        "orders",
        "--partitions",
        "2",
        "--set",
        forever,
    ]);
    node.run(&[
        "produce",
        "orders",
        "one",
        "two",
        "three",
        "--partition",
        "0",
    ]);
    node.run(&["produce", "orders", "four", "--partition", "1"]);
    // A group that is halfway through.
    node.run(&["stream", "create", "bills", "--set", forever]);
    node.run(&["produce", "bills", "first", "second", "third"]);
    node.run(&["consume", "bills", "--group", "billing", "-n", "2"]);
    // A queue with a message that is done, one that is rejected, and two
    // that wait.
    node.run(&["queue", "create", "jobs"]);
    node.run(&["produce", "jobs", "done", "broken", "next", "last"]);
    node.run(&["queue", "consume", "jobs", "-n", "1"]);
    node.run(&["queue", "consume", "jobs", "-n", "1", "--reject", "no good"]);
    // One message for each subject, and a purge.
    let one_each = "subject_limits=state.> messages=1";
    let create = ["stream", "create", "state", "--subjects", "state.>"];
    node.run(&[&create[..], &["--set", forever, "--set", one_each]].concat());
    for (subject, value) in [("state.a", "old"), ("state.b", "gone"), ("state.a", "new")] {
        node.run(&["produce", "state", "--subject", subject, value]);
    }
    node.run(&["stream", "purge", "state", "--subject", "state.b", "--yes"]);
}

/// Checks that everything [`write`] left is there, and that it goes on.
fn check(node: &Node) {
    let of = |partition| node.run(&["consume", "orders", "--partition", partition]);
    assert_eq!(of("0"), ["one", "two", "three"]);
    assert_eq!(of("1"), ["four"]);
    assert_eq!(node.run(&["consume", "state"]), ["new"]);
    let rest = node.run(&["consume", "bills", "--group", "billing", "-n", "1"]);
    assert_eq!(rest, ["third"], "the group goes on where it was");
    let next = node.run(&["queue", "consume", "jobs", "-n", "1"]);
    assert_eq!(
        next,
        ["next"],
        "what was done or rejected does not come again"
    );
    let dead = node.run(&["queue", "dead-letters", "jobs", "--output", "json"]);
    assert_eq!(dead.len(), 1);
    assert!(dead[0].contains("no good"), "{dead:?}");
    node.run(&["produce", "orders", "five", "--partition", "1"]);
    node.run(&["produce", "state", "--subject", "state.a", "newest"]);
}

/// Files are packed without their blocks of zeros, of which a log that was
/// made longer ahead of time has many.
const BLOCK: usize = 4096;

/// The files below `dir`, each with its path from `root`.
fn files(root: &Path, dir: &Path, found: &mut Vec<PathBuf>) {
    let mut entries: Vec<_> = fs::read_dir(dir).unwrap().map(Result::unwrap).collect();
    entries.sort_by_key(fs::DirEntry::file_name);
    for entry in entries {
        if entry.file_type().unwrap().is_dir() {
            files(root, &entry.path(), found);
        } else {
            found.push(entry.path().strip_prefix(root).unwrap().to_owned());
        }
    }
}

/// Everything below `dir`: for each file the length of its path, the path,
/// its size, how many blocks follow, and each with its place.
fn pack(dir: &Path) -> Vec<u8> {
    let mut found = Vec::new();
    files(dir, dir, &mut found);
    let mut out = Vec::new();
    let number = |out: &mut Vec<u8>, n: usize| {
        out.extend_from_slice(&u32::try_from(n).unwrap().to_le_bytes());
    };
    for path in found {
        let bytes = fs::read(dir.join(&path)).unwrap();
        let blocks = bytes.chunks(BLOCK).enumerate();
        let blocks: Vec<_> = blocks
            .filter(|(_, block)| block.iter().any(|byte| *byte != 0))
            .collect();
        let path = path.to_str().unwrap();
        number(&mut out, path.len());
        out.extend_from_slice(path.as_bytes());
        number(&mut out, bytes.len());
        number(&mut out, blocks.len());
        for (at, block) in blocks {
            number(&mut out, at);
            number(&mut out, block.len());
            out.extend_from_slice(block);
        }
    }
    out
}

fn unpack(mut packed: &[u8], dir: &Path) {
    fn number(from: &mut &[u8]) -> usize {
        let (number, rest) = from.split_first_chunk().unwrap();
        *from = rest;
        u32::from_le_bytes(*number).try_into().unwrap()
    }
    fn bytes<'a>(from: &mut &'a [u8]) -> &'a [u8] {
        let length = number(from);
        let (bytes, rest) = from.split_at(length);
        *from = rest;
        bytes
    }
    while !packed.is_empty() {
        let path = dir.join(str::from_utf8(bytes(&mut packed)).unwrap());
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut file = File::create(path).unwrap();
        file.set_len(number(&mut packed).try_into().unwrap())
            .unwrap();
        for _ in 0..number(&mut packed) {
            let at = u64::try_from(number(&mut packed) * BLOCK).unwrap();
            file.seek(SeekFrom::Start(at)).unwrap();
            file.write_all(bytes(&mut packed)).unwrap();
        }
    }
}

#[test]
fn it_serves_what_each_release_wrote() {
    let all = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data");
    let program = Path::new(env!("CARGO_BIN_EXE_deras"));
    if let Ok(version) = std::env::var("DERAS_WRITE_DATA_OF") {
        let old = std::env::var("DERAS_PROGRAM").unwrap();
        let data = tempfile::tempdir().unwrap();
        let node = Node::start(Path::new(&old), data.path());
        write(&node);
        node.stop();
        fs::write(all.join(version + ".pack"), pack(data.path())).unwrap();
    }
    let mut versions = 0;
    for version in fs::read_dir(&all).unwrap() {
        let version = version.unwrap();
        let data = tempfile::tempdir().unwrap();
        unpack(&fs::read(version.path()).unwrap(), data.path());
        let node = Node::start(program, data.path());
        check(&node);
        node.stop();
        // What it wrote after the upgrade is there too.
        let node = Node::start(program, data.path());
        let of = node.run(&["consume", "orders", "--partition", "1"]);
        assert_eq!(of, ["four", "five"]);
        assert_eq!(node.run(&["consume", "state"]), ["newest"]);
        assert_eq!(node.run(&["queue", "consume", "jobs"]), ["last"]);
        node.stop();
        versions += 1;
    }
    assert!(versions > 0, "there is no data in {}", all.display());
}
