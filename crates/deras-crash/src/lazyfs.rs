// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! [LazyFS](https://github.com/dsrhaslab/lazyfs) (VLDB 2024), a FUSE file
//! system with its own page cache that writes data to the file system under
//! it only on `fsync`. Dropping that cache after a process is killed leaves
//! what a power loss would: synced data only. Its torn-write fault writes
//! some parts of one write and then stops the file system, as a power loss
//! in the middle of a write would.
//!
//! LazyFS is a test tool: it is built from source where the runs need it and
//! never shipped (PLAN 6.3). It keeps file data only; creating, renaming and
//! removing files reach the file system under it at once, so directory
//! syncs are not checked here. The simulator's in-memory file system checks
//! those (#79, #80).

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

/// How long LazyFS has to mount, or to answer a command.
const TIMEOUT: Duration = Duration::from_secs(30);
/// How often a wait looks again.
const POLL: Duration = Duration::from_millis(2);

/// A mounted LazyFS.
pub(crate) struct LazyFs {
    binary: PathBuf,
    /// Where it is mounted: what the writer sees.
    mount: PathBuf,
    /// The directory under it, where synced data lands.
    root: PathBuf,
    config: PathBuf,
    fifo: PathBuf,
    done: PathBuf,
    log: PathBuf,
    child: Option<Child>,
    /// The end of `done` LazyFS writes command completions to.
    completions: Option<File>,
}

impl LazyFs {
    /// Mounts LazyFS at `work/mnt` over `work/root`.
    pub(crate) fn start(binary: &Path, work: &Path) -> Result<Self, String> {
        let mount = work.join("mnt");
        let root = work.join("root");
        for dir in [&mount, &root] {
            fs::create_dir_all(dir)
                .map_err(|e| format!("{} cannot be made: {e}", dir.display()))?;
        }
        let mut lazy = Self {
            binary: binary.to_owned(),
            mount,
            root,
            config: work.join("lazyfs.toml"),
            fifo: work.join("faults.fifo"),
            done: work.join("faults-done.fifo"),
            log: work.join("lazyfs.log"),
            child: None,
            completions: None,
        };
        let config = format!(
            "[faults]\nfifo_path=\"{}\"\nfifo_path_completed=\"{}\"\n\n\
             [cache]\napply_eviction=false\n\n\
             [cache.simple]\ncustom_size=\"1gb\"\nblocks_per_page=1\n\n\
             [filesystem]\nlog_all_operations=false\nlogfile=\"{}\"\n",
            lazy.fifo.display(),
            lazy.done.display(),
            lazy.log.display(),
        );
        fs::write(&lazy.config, config)
            .map_err(|e| format!("the LazyFS config cannot be written: {e}"))?;
        lazy.mount()?;
        Ok(lazy)
    }

    /// The directory the writer writes in.
    pub(crate) fn mount_point(&self) -> &Path {
        &self.mount
    }

    /// The directory under the mount, as LazyFS names the files in it.
    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    fn mount(&mut self) -> Result<(), String> {
        for fifo in [&self.fifo, &self.done] {
            match fs::remove_file(fifo) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(format!("{} cannot be removed: {e}", fifo.display())),
            }
        }
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log)
            .map_err(|e| format!("the LazyFS log cannot be opened: {e}"))?;
        let err = log
            .try_clone()
            .map_err(|e| format!("the LazyFS log cannot be opened: {e}"))?;
        let child = Command::new(&self.binary)
            .arg(&self.mount)
            .arg("--config-path")
            .arg(&self.config)
            .args(["-o", "modules=subdir", "-o"])
            .arg(format!("subdir={}", self.root.display()))
            .args(["-f", "-s"])
            .stdin(Stdio::null())
            .stdout(log)
            .stderr(err)
            .spawn()
            .map_err(|e| format!("LazyFS at {} does not start: {e}", self.binary.display()))?;
        self.child = Some(child);
        let started = Instant::now();
        loop {
            if is_mounted(&self.mount)? && self.done.exists() {
                break;
            }
            if let Some(status) = self.exited()? {
                return Err(format!(
                    "LazyFS stopped while mounting ({status}); see {}",
                    self.log.display()
                ));
            }
            if started.elapsed() > TIMEOUT {
                return Err(format!(
                    "LazyFS did not mount in {TIMEOUT:?}; see {}",
                    self.log.display()
                ));
            }
            thread::sleep(POLL);
        }
        // Not blocking: LazyFS opens its end once it is ready, and a read
        // that finds nothing yet is retried.
        let completions = OpenOptions::new()
            .read(true)
            .custom_flags(rustix::fs::OFlags::NONBLOCK.bits().cast_signed())
            .open(&self.done)
            .map_err(|e| format!("the LazyFS completion pipe does not open: {e}"))?;
        self.completions = Some(completions);
        Ok(())
    }

    /// The exit status, once LazyFS has stopped.
    fn exited(&mut self) -> Result<Option<std::process::ExitStatus>, String> {
        match &mut self.child {
            Some(child) => child
                .try_wait()
                .map_err(|e| format!("LazyFS cannot be waited on: {e}")),
            None => Ok(None),
        }
    }

    /// Whether LazyFS stopped itself, as it does after a torn write.
    pub(crate) fn crashed(&mut self) -> Result<bool, String> {
        Ok(self.exited()?.is_some())
    }

    fn command(&self, command: &str) -> Result<(), String> {
        let mut fifo = OpenOptions::new()
            .write(true)
            .open(&self.fifo)
            .map_err(|e| format!("the LazyFS command pipe does not open: {e}"))?;
        fifo.write_all(format!("{command}\n").as_bytes())
            .map_err(|e| format!("LazyFS did not take `{command}`: {e}"))
    }

    /// Drops every write not yet synced, and waits until LazyFS has.
    pub(crate) fn clear_cache(&mut self) -> Result<(), String> {
        self.command("lazyfs::clear-cache")?;
        let Some(completions) = &mut self.completions else {
            return Err("LazyFS is not mounted".to_owned());
        };
        let started = Instant::now();
        let mut line = Vec::new();
        let mut byte = [0_u8; 1];
        loop {
            match completions.read(&mut byte) {
                Ok(1) if byte[0] == b'\n' => {
                    if line == b"finished::clear-cache" {
                        return Ok(());
                    }
                    line.clear();
                }
                Ok(1) => line.push(byte[0]),
                Ok(_) => thread::sleep(POLL),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => thread::sleep(POLL),
                Err(e) => return Err(format!("the LazyFS completion pipe failed: {e}")),
            }
            if started.elapsed() > TIMEOUT {
                return Err(format!("LazyFS did not clear its cache in {TIMEOUT:?}"));
            }
        }
    }

    /// Tears the `occurrence`th write to `file` from now: it is cut into
    /// three parts, the parts in `persist` reach the disk, and LazyFS stops,
    /// with every other write it held lost.
    pub(crate) fn torn_write(
        &self,
        file: &Path,
        occurrence: u64,
        persist: &str,
    ) -> Result<(), String> {
        self.command(&format!(
            "lazyfs::torn-op::file={}::parts=3::persist={persist}::occurrence={occurrence}",
            file.display()
        ))
    }

    /// Unmounts and stops LazyFS.
    fn stop(&mut self) {
        self.completions = None;
        // The mount may already be gone; the result says nothing either way.
        let _unmounted = Command::new("fusermount3")
            .args(["-u", "-z"])
            .arg(&self.mount)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        if let Some(mut child) = self.child.take() {
            let started = Instant::now();
            while matches!(child.try_wait(), Ok(None)) && started.elapsed() < Duration::from_secs(5)
            {
                thread::sleep(POLL);
            }
            let _killed = child.kill();
            let _reaped = child.wait();
        }
    }

    /// Mounts LazyFS again after it stopped, with an empty cache.
    pub(crate) fn restart(&mut self) -> Result<(), String> {
        self.stop();
        self.mount()
    }
}

impl Drop for LazyFs {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Whether something is mounted at `path`.
fn is_mounted(path: &Path) -> Result<bool, String> {
    let path = fs::canonicalize(path).map_err(|e| format!("{} is gone: {e}", path.display()))?;
    let mounts = fs::read_to_string("/proc/self/mounts")
        .map_err(|e| format!("mounts cannot be read: {e}"))?;
    Ok(mounts
        .lines()
        .filter_map(|line| line.split(' ').nth(1))
        .any(|at| Path::new(at) == path))
}
