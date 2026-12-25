// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `--apply` and `--revert`: at most three files under `/etc`, which the
//! system reads when it starts. A file somebody else wrote is left alone.

use std::fmt::Write as _;
use std::fs;
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};

use super::checks::{OPEN_FILES, best_scheduler};
use super::machine::Machine;

/// The first line of every file, by which `--revert` knows it.
const MARK: &str = "# Written by `deras tune --apply`; `deras tune --revert` removes it.";

const SYSCTL: &str = "etc/sysctl.d/90-deras.conf";
const UDEV: &str = "etc/udev/rules.d/90-deras.rules";
const LIMITS: &str = "etc/security/limits.d/90-deras.conf";

/// The files for this machine, whether or not it needs them now: what a
/// file set before must not make the next `--apply` drop it.
pub(super) fn files(machine: &Machine, user: &str) -> Vec<(&'static str, String)> {
    let mut files = vec![(
        SYSCTL,
        format!("{MARK}\n# Keep the memory a node uses out of swap.\nvm.swappiness = 1\n"),
    )];
    let mut rules = String::new();
    if let Some(disk) = &machine.disk
        && disk.scheduler.is_some()
    {
        let _ = write!(
            rules,
            "# The disk of the data directory.\nACTION==\"add|change\", SUBSYSTEM==\"block\", \
             KERNEL==\"{}\", ATTR{{queue/scheduler}}=\"{}\"\n",
            disk.name,
            best_scheduler(disk)
        );
    }
    if !machine.governors.is_empty() {
        rules.push_str(
            "# Every core at full speed.\nACTION==\"add\", SUBSYSTEM==\"cpu\", \
             ATTR{cpufreq/scaling_governor}=\"performance\"\n",
        );
    }
    if !rules.is_empty() {
        files.push((UDEV, format!("{MARK}\n{rules}")));
    }
    files.push((
        LIMITS,
        format!(
            "{MARK}\n# For a node that {user} starts without the systemd unit.\n\
             {user} - nofile {OPEN_FILES}\n{user} - memlock unlimited\n"
        ),
    ));
    files
}

/// Why nothing, or not everything, was done.
#[derive(Debug)]
pub(super) enum Stopped {
    /// Somebody else wrote this file.
    Foreign(PathBuf),
    Io(PathBuf, io::Error),
}

/// Whether the file at `path` is one of ours; `None` if there is none.
fn is_ours(path: &Path) -> Result<Option<bool>, Stopped> {
    match fs::read(path) {
        Ok(text) => Ok(Some(text.starts_with(MARK.as_bytes()))),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(Stopped::Io(path.to_owned(), e)),
    }
}

/// Writes `files` under `root`, and returns those that changed. Nothing is
/// written if one of them is not ours.
pub(super) fn apply(
    root: &Path,
    files: &[(&'static str, String)],
) -> Result<Vec<PathBuf>, Stopped> {
    for (name, _) in files {
        let path = root.join(name);
        if is_ours(&path)? == Some(false) {
            return Err(Stopped::Foreign(path));
        }
    }
    let mut written = Vec::new();
    for (name, text) in files {
        let path = root.join(name);
        // `/etc/udev` or `/etc/security`: without it, as in a container,
        // nothing here would read the file.
        let read_here = path.parent().and_then(Path::parent);
        if !read_here.is_some_and(Path::is_dir) {
            continue;
        }
        if fs::read(&path).is_ok_and(|old| old == text.as_bytes()) {
            continue;
        }
        write(&path, text).map_err(|e| Stopped::Io(path.clone(), e))?;
        written.push(path);
    }
    Ok(written)
}

/// Writes a file that is either the old one or the new one at any time.
fn write(path: &Path, text: &str) -> io::Result<()> {
    let directory = path.parent().unwrap_or(path);
    fs::create_dir_all(directory)?;
    let mut file = tempfile::Builder::new()
        .prefix(".deras-tune-")
        .tempfile_in(directory)
        // Without the made-up name it would add.
        .map_err(|e| io::Error::from(e.kind()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        file.as_file()
            .set_permissions(fs::Permissions::from_mode(0o644))?;
    }
    file.write_all(text.as_bytes())?;
    file.as_file().sync_all()?;
    file.persist(path)?;
    Ok(())
}

/// Removes the files `--apply` wrote, and returns them.
pub(super) fn revert(root: &Path) -> Result<Vec<PathBuf>, Stopped> {
    let mut removed = Vec::new();
    for name in [SYSCTL, UDEV, LIMITS] {
        let path = root.join(name);
        match is_ours(&path)? {
            None => {}
            Some(false) => return Err(Stopped::Foreign(path)),
            Some(true) => {
                fs::remove_file(&path).map_err(|e| Stopped::Io(path.clone(), e))?;
                removed.push(path);
            }
        }
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use super::super::machine::Disk;
    use super::*;

    fn machine() -> Machine {
        Machine {
            disk: Some(Disk {
                name: "nvme0n1".into(),
                model: None,
                scheduler: Some("mq-deadline".into()),
                rotational: false,
            }),
            governors: ["powersave".to_owned()].into(),
            ..Machine::default()
        }
    }

    /// Every file under `root`, by its path there.
    fn tree(root: &Path) -> Vec<String> {
        let mut found = Vec::new();
        let mut left = vec![root.to_owned()];
        while let Some(directory) = left.pop() {
            for entry in fs::read_dir(directory).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    left.push(path);
                } else {
                    let name = path.strip_prefix(root).unwrap();
                    found.push(name.to_str().unwrap().to_owned());
                }
            }
        }
        found.sort();
        found
    }

    /// Issue #185: `--apply` and `--revert` leave no other file behind.
    #[test]
    fn what_is_applied_is_reverted_and_nothing_else() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        fs::create_dir_all(root.join("etc/sysctl.d")).unwrap();
        fs::write(root.join("etc/sysctl.d/10-other.conf"), "a = 1\n").unwrap();

        let files = files(&machine(), "deras");
        let written = apply(root, &files).unwrap();
        assert_eq!(written, [root.join(SYSCTL)], "nothing reads the others");
        fs::create_dir(root.join("etc/udev")).unwrap();
        fs::create_dir(root.join("etc/security")).unwrap();
        assert_eq!(apply(root, &files).unwrap().len(), 2);
        assert_eq!(
            tree(root),
            [LIMITS, "etc/sysctl.d/10-other.conf", SYSCTL, UDEV]
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = fs::metadata(root.join(SYSCTL))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o644, "every service can read it");
        }
        assert!(
            apply(root, &files).unwrap().is_empty(),
            "it is there already"
        );
        assert_eq!(revert(root).unwrap().len(), 3);
        assert_eq!(tree(root), ["etc/sysctl.d/10-other.conf"]);
        assert_eq!(revert(root).unwrap(), [] as [PathBuf; 0]);
    }

    #[test]
    fn a_file_somebody_else_wrote_stays() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let own = root.join(UDEV);
        fs::create_dir_all(own.parent().unwrap()).unwrap();
        fs::write(&own, "# mine\n").unwrap();
        let files = files(&machine(), "deras");
        for stopped in [apply(root, &files), revert(root)] {
            assert!(matches!(stopped, Err(Stopped::Foreign(path)) if path == own));
        }
        assert_eq!(tree(root), [UDEV], "and nothing was written beside it");
        assert_eq!(fs::read_to_string(own).unwrap(), "# mine\n");
    }

    #[test]
    fn a_file_that_cannot_be_read_stops_it() {
        let root = tempfile::tempdir().unwrap();
        let place = root.path().join(UDEV);
        fs::create_dir_all(&place).unwrap();
        assert!(matches!(revert(root.path()), Err(Stopped::Io(path, _)) if path == place));
    }

    #[test]
    fn the_files_say_what_they_are_for() {
        let all = files(&machine(), "broker");
        let text: Vec<_> = all.iter().map(|(n, t)| format!("--- {n}\n{t}")).collect();
        let text = text.concat();
        insta::assert_snapshot!(text, @r#"
        --- etc/sysctl.d/90-deras.conf
        # Written by `deras tune --apply`; `deras tune --revert` removes it.
        # Keep the memory a node uses out of swap.
        vm.swappiness = 1
        --- etc/udev/rules.d/90-deras.rules
        # Written by `deras tune --apply`; `deras tune --revert` removes it.
        # The disk of the data directory.
        ACTION=="add|change", SUBSYSTEM=="block", KERNEL=="nvme0n1", ATTR{queue/scheduler}="none"
        # Every core at full speed.
        ACTION=="add", SUBSYSTEM=="cpu", ATTR{cpufreq/scaling_governor}="performance"
        --- etc/security/limits.d/90-deras.conf
        # Written by `deras tune --apply`; `deras tune --revert` removes it.
        # For a node that broker starts without the systemd unit.
        broker - nofile 1048576
        broker - memlock unlimited
        "#);
        let names: Vec<_> = files(&Machine::default(), "deras")
            .into_iter()
            .map(|(name, _)| name)
            .collect();
        assert_eq!(
            names,
            [SYSCTL, LIMITS],
            "a machine without either needs no rules"
        );
    }
}
