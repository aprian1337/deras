// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Servers in containers, all with the same CPUs, memory, disk and network,
//! and what the system says they use.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

/// How long a server may take until it answers.
const START: Duration = Duration::from_secs(120);

/// Where servers run.
#[derive(Clone, Debug)]
pub struct Place {
    /// Their data goes below this directory: the disk to measure.
    pub root: PathBuf,
    /// The CPUs they may use, as Docker takes them.
    pub cpus: String,
    /// The memory each may use, page cache included, as Docker takes it.
    pub memory: String,
}

/// What a server is started with.
#[derive(Clone, Debug)]
pub struct Spec {
    pub image: &'static str,
    /// The directory in the container that its data goes to.
    pub data: &'static str,
    pub env: Vec<(&'static str, String)>,
    /// Files it needs: where in the container, and what they say.
    pub files: Vec<(&'static str, String)>,
    /// Programs of this machine it needs: where from, and where to.
    pub programs: Vec<(PathBuf, &'static str)>,
    pub entrypoint: Option<&'static str>,
    pub args: Vec<String>,
    /// The port on this machine that it answers on once it is up.
    pub port: u16,
}

/// A running server. It is stopped, and its data removed, when this drops.
#[derive(Debug)]
pub struct Server {
    id: String,
    directory: PathBuf,
    port: u16,
}

impl Server {
    pub fn start(name: &str, spec: &Spec, place: &Place) -> Result<Self, String> {
        let directory = place.root.join(format!("deras-compare-{name}"));
        let failed = |e: std::io::Error| format!("cannot use {}: {e}", directory.display());
        remove(&directory)?;
        let data = directory.join("data");
        fs::create_dir_all(&data).map_err(failed)?;
        everyone_writes(&data).map_err(failed)?;
        let mut run = Command::new("docker");
        run.args(["run", "--detach", "--network", "host"])
            // The profile of older versions of Docker refuses io_uring.
            .args(["--security-opt", "seccomp=unconfined"])
            .args(["--cpuset-cpus", &place.cpus, "--memory", &place.memory])
            .arg("--volume")
            .arg(format!("{}:{}", data.display(), spec.data));
        for (number, (to, text)) in spec.files.iter().enumerate() {
            let from = directory.join(format!("file-{number}"));
            fs::write(&from, text).map_err(failed)?;
            run.arg("--volume")
                .arg(format!("{}:{to}:ro", from.display()));
        }
        for (from, to) in &spec.programs {
            let from = from.canonicalize().map_err(failed)?;
            run.arg("--volume")
                .arg(format!("{}:{to}:ro", from.display()));
        }
        for (key, value) in &spec.env {
            run.arg("--env").arg(format!("{key}={value}"));
        }
        if let Some(entrypoint) = spec.entrypoint {
            run.args(["--entrypoint", entrypoint]);
        }
        run.arg(spec.image).args(&spec.args);
        let id = output(&mut run)?;
        let server = Self {
            id,
            directory,
            port: spec.port,
        };
        server.wait()?;
        Ok(server)
    }

    /// Waits until its port is open. A client may have to try again still.
    fn wait(&self) -> Result<(), String> {
        let started = Instant::now();
        while started.elapsed() < START {
            if std::net::TcpStream::connect(("127.0.0.1", self.port)).is_ok() {
                return Ok(());
            }
            if processes(&self.id).is_empty() && started.elapsed() > START / 10 {
                break;
            }
            thread::sleep(Duration::from_millis(100));
        }
        Err(format!("it did not start:\n{}", self.log()))
    }

    /// The end of what it logged.
    pub fn log(&self) -> String {
        let logs = Command::new("docker")
            .args(["logs", "--tail", "40", &self.id])
            .output();
        logs.map_or_else(
            |e| e.to_string(),
            |logs| {
                let (out, err) = (&logs.stdout, &logs.stderr);
                String::from_utf8_lossy(out).into_owned() + &String::from_utf8_lossy(err)
            },
        )
    }

    pub fn container(&self) -> Container {
        Container(self.id.clone())
    }
}

/// The container of a server, for whoever only watches or restarts it.
#[derive(Clone, Debug)]
pub struct Container(String);

impl Container {
    pub fn usage(&self) -> Usage {
        let processes = processes(&self.0);
        let mut usage = Usage::of_processes(&processes);
        usage.cache_kib = processes.first().map_or(0, |pid| page_cache_kib(pid));
        usage
    }

    /// Ends every process of it at once, as `kill -9` does, and starts it
    /// again on the data it left. Returns when it was started, not when it
    /// is ready.
    pub fn kill_and_start(&self) -> Result<(), String> {
        output(Command::new("docker").args(["kill", "--signal", "KILL", &self.0]))?;
        output(Command::new("docker").args(["start", &self.0]))?;
        Ok(())
    }
}

/// The page cache that the container of a process is charged for.
fn page_cache_kib(pid: &str) -> u64 {
    let groups = fs::read_to_string(format!("/proc/{pid}/cgroup")).unwrap_or_default();
    let read = |path: String| fs::read_to_string(path).unwrap_or_default();
    // Version 1 has a line for the memory, and version 2 one for everything.
    let bytes = groups.lines().find_map(|line| {
        let (kinds, path) = line.split_once(':')?.1.split_once(':')?;
        match kinds {
            "memory" => {
                let text = read(format!("/sys/fs/cgroup/memory{path}/memory.stat"));
                Some(word(&text, "total_cache"))
            }
            "" => Some(word(
                &read(format!("/sys/fs/cgroup{path}/memory.stat")),
                "file",
            )),
            _ => None,
        }
    });
    bytes.unwrap_or_default() / 1024
}

/// The number after `name` and a space in a file with a field on each line.
fn word(text: &str, name: &str) -> u64 {
    let value = text
        .lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' '));
    value
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or_default()
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = output(Command::new("docker").args(["rm", "--force", "--volumes", &self.id]));
        if let Err(problem) = remove(&self.directory) {
            eprintln!("{problem}");
        }
    }
}

/// Removes a directory that servers with users of their own wrote into.
fn remove(directory: &Path) -> Result<(), String> {
    match fs::remove_dir_all(directory) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            Err(format!("cannot remove {}: {e}", directory.display()))
        }
        _ => Ok(()),
    }
}

fn everyone_writes(directory: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt as _;
    fs::set_permissions(directory, fs::Permissions::from_mode(0o777))
}

/// Runs a command and returns what it printed.
pub fn output(command: &mut Command) -> Result<String, String> {
    let program = command.get_program().to_string_lossy().into_owned();
    let output = command
        .output()
        .map_err(|e| format!("cannot run {program}: {e}"))?;
    if !output.status.success() {
        let error = String::from_utf8_lossy(&output.stderr);
        return Err(format!("{program}: {}", error.trim()));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

/// The processes of a container.
fn processes(id: &str) -> Vec<String> {
    let entries = fs::read_dir("/proc").into_iter().flatten().flatten();
    entries
        .filter_map(|entry| entry.file_name().into_string().ok())
        .filter(|name| name.bytes().all(|b| b.is_ascii_digit()))
        .filter(|pid| {
            fs::read_to_string(format!("/proc/{pid}/cgroup")).is_ok_and(|text| text.contains(id))
        })
        .collect()
}

/// What processes have used since they started, and what they hold.
#[derive(Clone, Copy, Debug, Default)]
pub struct Usage {
    /// CPU time in milliseconds.
    pub cpu_ms: u64,
    /// Bytes they had the system write to disk.
    pub written_bytes: u64,
    /// Memory of their own in KiB, without what the system can drop.
    pub memory_kib: u64,
    /// Page cache in KiB, which the system can drop, if somebody asked.
    pub cache_kib: u64,
}

impl Usage {
    /// Sums up the processes with these numbers below `/proc`.
    pub fn of_processes(processes: &[String]) -> Self {
        let mut sum = Self::default();
        for pid in processes {
            let read =
                |file: &str| fs::read_to_string(format!("/proc/{pid}/{file}")).unwrap_or_default();
            let status = read("status");
            sum.cpu_ms += cpu_ms(&read("stat"), rustix::param::clock_ticks_per_second());
            sum.written_bytes += field(&read("io"), "write_bytes");
            sum.memory_kib += field(&status, "RssAnon") + field(&status, "RssShmem");
        }
        sum
    }
}

/// The number after `name:` in a file with a field on each line.
fn field(text: &str, name: &str) -> u64 {
    let value = text
        .lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(':'));
    let number = value.and_then(|value| value.split_whitespace().next()?.parse().ok());
    number.unwrap_or_default()
}

/// The user and system time in `/proc/PID/stat`.
fn cpu_ms(stat: &str, ticks: u64) -> u64 {
    // The program's name, in brackets, may hold anything.
    let fields = stat.rsplit_once(')').map_or("", |(_, fields)| fields);
    let time = fields.split_whitespace().skip(11).take(2);
    let spent: u64 = time.filter_map(|t| t.parse::<u64>().ok()).sum();
    spent * 1000 / ticks.max(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn usage_is_read_as_linux_writes_it() {
        let stat = "42 (a (b) c) S 1 42 42 0 -1 4194304 99 0 0 0 250 50 0 0 20 0 9 0 1 2 3";
        assert_eq!(cpu_ms(stat, 100), 3000);
        assert_eq!(word("cache 1\ntotal_cache 8192\n", "total_cache"), 8192);
        assert_eq!(field("RssAnon:\t  3404 kB\n", "RssAnon"), 3404);
        assert!(Usage::of_processes(&["self".to_owned()]).memory_kib > 0);
    }
}
