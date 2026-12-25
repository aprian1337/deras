// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What Linux says about a machine, read from the files under `/proc`,
//! `/sys` and `/run`. Nothing here needs root or changes anything, and a
//! file that is not there is an answer too: the machine is a container, or
//! has no such thing.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Component, Path, PathBuf};

/// The facts the checks go by. `None` is "it does not say".
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Machine {
    /// Major and minor version of the kernel, and its full name.
    pub(super) kernel: Option<((u32, u32), String)>,
    /// `kernel.io_uring_disabled`: 0 is on, 1 is on for some, 2 is off.
    pub(super) io_uring_disabled: Option<u32>,
    pub(super) filesystem: Option<String>,
    pub(super) disk: Option<Disk>,
    /// The CPU frequency governors in use.
    pub(super) governors: BTreeSet<String>,
    /// `always`, `madvise` or `never`.
    pub(super) huge_pages: Option<String>,
    pub(super) swappiness: Option<u32>,
    /// Whether there is swap at all.
    pub(super) swap: Option<bool>,
    /// The soft limits of this process: files, and bytes locked in memory.
    /// `u64::MAX` is no limit.
    pub(super) open_files: Option<u64>,
    pub(super) locked_memory: Option<u64>,
    pub(super) numa_nodes: usize,
    pub(super) clock_synced: Option<bool>,
}

/// The disk the data directory is on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Disk {
    /// Such as `nvme0n1`.
    pub(super) name: String,
    /// What the maker calls it.
    pub(super) model: Option<String>,
    pub(super) scheduler: Option<String>,
    /// Whether it is a spinning disk.
    pub(super) rotational: bool,
}

impl Machine {
    /// Reads the machine whose files are under `root`, for a data directory
    /// at `data_dir`.
    pub(super) fn read(root: &Path, data_dir: &Path) -> Self {
        let text = |path: &str| {
            let text = fs::read_to_string(root.join(path)).ok()?;
            Some(text.trim().to_owned())
        };
        let number = |path: &str| text(path)?.parse().ok();
        let mount = text("proc/self/mountinfo").and_then(|mounts| mount(&mounts, data_dir));
        let limits = text("proc/self/limits").unwrap_or_default();
        Self {
            kernel: text("proc/sys/kernel/osrelease")
                .and_then(|name| Some((version(&name)?, name))),
            io_uring_disabled: number("proc/sys/kernel/io_uring_disabled"),
            disk: mount.as_ref().and_then(|mount| disk(root, &mount.device)),
            filesystem: mount.map(|mount| mount.filesystem),
            governors: governors(root),
            huge_pages: text("sys/kernel/mm/transparent_hugepage/enabled")
                .and_then(|choices| chosen(&choices)),
            swappiness: number("proc/sys/vm/swappiness"),
            swap: text("proc/swaps").map(|swaps| swaps.lines().count() > 1),
            open_files: limit(&limits, "Max open files"),
            locked_memory: limit(&limits, "Max locked memory"),
            numa_nodes: numbered(&root.join("sys/devices/system/node"), "node"),
            clock_synced: clock(root),
        }
    }
}

/// `6.12.3-amd64` as 6 and 12.
fn version(name: &str) -> Option<(u32, u32)> {
    let mut parts = name.split(|c: char| !c.is_ascii_digit());
    Some((parts.next()?.parse().ok()?, parts.next()?.parse().ok()?))
}

/// `[always] madvise never` as `always`.
fn chosen(choices: &str) -> Option<String> {
    choices
        .split_whitespace()
        .find_map(|choice| choice.strip_prefix('[')?.strip_suffix(']'))
        .map(str::to_owned)
}

/// The soft limit in the line of `/proc/self/limits` that starts with
/// `name`.
fn limit(limits: &str, name: &str) -> Option<u64> {
    let line = limits.lines().find_map(|line| line.strip_prefix(name))?;
    match line.split_whitespace().next()? {
        "unlimited" => Some(u64::MAX),
        soft => soft.parse().ok(),
    }
}

/// How many entries of `directory` are `prefix` and a number.
fn numbered(directory: &Path, prefix: &str) -> usize {
    entries(directory)
        .filter(|name| is_numbered(name, prefix))
        .count()
}

fn is_numbered(name: &str, prefix: &str) -> bool {
    name.strip_prefix(prefix)
        .is_some_and(|rest| !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()))
}

fn entries(directory: &Path) -> impl Iterator<Item = String> {
    let entries = fs::read_dir(directory).into_iter().flatten().flatten();
    entries.filter_map(|entry| entry.file_name().into_string().ok())
}

fn governors(root: &Path) -> BTreeSet<String> {
    let cpus = root.join("sys/devices/system/cpu");
    entries(&cpus)
        .filter(|name| is_numbered(name, "cpu"))
        .filter_map(|cpu| fs::read_to_string(cpus.join(cpu).join("cpufreq/scaling_governor")).ok())
        .map(|governor| governor.trim().to_owned())
        .collect()
}

/// The files that systemd-timesyncd, chrony and ntpd keep while they run.
const CLOCKS: [&str; 4] = [
    "run/systemd/timesync/synchronized",
    "run/chrony/chronyd.pid",
    "run/chronyd.pid",
    "run/ntpd.pid",
];

/// Whether something keeps the clock right.
fn clock(root: &Path) -> Option<bool> {
    let exists = |path: &str| root.join(path).exists();
    if CLOCKS.into_iter().any(exists) {
        return Some(true);
    }
    // Only a machine that runs systemd is expected to say.
    exists("run/systemd/system").then_some(false)
}

/// What is mounted where the data directory is.
#[derive(Debug, PartialEq, Eq)]
struct Mount {
    /// Major and minor number, as `259:2`.
    device: String,
    filesystem: String,
}

/// Finds the mount that holds `path`: the longest mount point above it.
fn mount(mounts: &str, path: &Path) -> Option<Mount> {
    let path = plain(path);
    mounts
        .lines()
        .filter_map(|line| {
            // `36 35 98:0 /root /mount/point opts shared:1 - ext4 /dev/sda1 rw`
            let (left, right) = line.split_once(" - ")?;
            let mut left = left.split(' ').skip(2);
            let device = left.next()?.to_owned();
            let point = PathBuf::from(unescape(left.nth(1)?));
            let filesystem = right.split(' ').next()?.to_owned();
            path.starts_with(&point).then(|| {
                let depth = point.components().count();
                (depth, Mount { device, filesystem })
            })
        })
        // Of two mounts at one point, the later one hides the earlier.
        .max_by_key(|(depth, _)| *depth)
        .map(|(_, mount)| mount)
}

/// `path` without `.` and `..`, for a directory that may not exist yet.
fn plain(path: &Path) -> PathBuf {
    let mut plain = PathBuf::from("/");
    for part in path.components() {
        match part {
            Component::Normal(name) => plain.push(name),
            Component::ParentDir => {
                plain.pop();
            }
            Component::RootDir | Component::CurDir | Component::Prefix(_) => {}
        }
    }
    plain
}

/// Mount points write a space as `\040`.
fn unescape(point: &str) -> String {
    point
        .replace("\\040", " ")
        .replace("\\011", "\t")
        .replace("\\012", "\n")
        .replace("\\134", "\\")
}

/// The disk with this device number, or the one a partition is part of.
fn disk(root: &Path, device: &str) -> Option<Disk> {
    let link = root.join("sys/dev/block").join(device);
    let place = fs::canonicalize(link).ok()?;
    let whole = if place.join("queue").is_dir() {
        place
    } else {
        place.parent()?.to_owned()
    };
    let queue = whole.join("queue");
    let read = |path: PathBuf| Some(fs::read_to_string(path).ok()?.trim().to_owned());
    Some(Disk {
        name: queue
            .is_dir()
            .then(|| whole.file_name()?.to_str().map(str::to_owned))??,
        model: read(whole.join("device/model")).filter(|model| !model.is_empty()),
        scheduler: read(queue.join("scheduler")).and_then(|choices| chosen(&choices)),
        rotational: read(queue.join("rotational")).as_deref() == Some("1"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_mount_of_a_path_is_the_deepest_one() {
        let mounts = "\
22 1 259:2 / / rw,relatime shared:1 - ext4 /dev/nvme0n1p2 rw
30 22 0:26 / /run rw,nosuid shared:5 - tmpfs tmpfs rw
41 22 259:5 / /var/lib rw,noatime shared:9 - xfs /dev/nvme1n1 rw,attr2
42 22 8:1 / /mnt/two\\040words rw - btrfs /dev/sda1 rw
nonsense";
        let at = |path: &str| {
            let mount = mount(mounts, Path::new(path)).unwrap();
            format!("{} {}", mount.device, mount.filesystem)
        };
        assert_eq!(at("/var/lib/deras"), "259:5 xfs");
        assert_eq!(at("/var/library"), "259:2 ext4");
        assert_eq!(at("/var/lib/../deras/."), "259:2 ext4");
        assert_eq!(at("/mnt/two words/deras"), "8:1 btrfs");
        assert_eq!(mount("", Path::new("/var")), None);
    }

    #[test]
    fn small_files_are_read_as_linux_writes_them() {
        assert_eq!(version("6.12.3-amd64"), Some((6, 12)));
        assert_eq!(version("5.10"), Some((5, 10)));
        assert_eq!(version("next"), None);
        assert_eq!(chosen("always [madvise] never").as_deref(), Some("madvise"));
        assert_eq!(chosen("none"), None);
        let limits = "Limit                     Soft Limit           Hard Limit           Units     \n\
                      Max locked memory         unlimited            unlimited            bytes     \n\
                      Max open files            1024                 1048576              files     ";
        assert_eq!(limit(limits, "Max open files"), Some(1024));
        assert_eq!(limit(limits, "Max locked memory"), Some(u64::MAX));
        assert_eq!(limit(limits, "Max pending signals"), None);
        assert!(is_numbered("cpu12", "cpu") && !is_numbered("cpufreq", "cpu"));
        assert!(!is_numbered("cpu", "cpu"));
    }

    #[test]
    #[cfg(unix)]
    fn a_machine_is_read_from_its_files() {
        let root = tempfile::tempdir().unwrap();
        let write = |path: &str, text: &str| {
            let path = root.path().join(path);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, text).unwrap();
        };
        let read = || Machine::read(root.path(), Path::new("/var/lib/deras"));
        assert_eq!(read().disk, None);
        let cpus = "sys/devices/system/cpu";
        for (name, governor) in [("cpu0", "powersave\n"), ("cpu1", "performance\n")] {
            write(&format!("{cpus}/{name}/cpufreq/scaling_governor"), governor);
        }
        write(&format!("{cpus}/cpufreq/cpufreq/scaling_governor"), "other");
        for node in ["node0", "node1", "power"] {
            write(&format!("sys/devices/system/node/{node}/cpulist"), "0");
        }
        write("proc/swaps", "Filename Type Size Used Priority\n");
        write(
            "proc/self/mountinfo",
            "41 22 259:5 / /var/lib rw shared:9 - xfs /dev/nvme1n1p1 rw\n",
        );
        // A partition, whose disk is the directory above it.
        let disk = "sys/devices/nvme1n1";
        write(&format!("{disk}/nvme1n1p1/partition"), "1");
        write(&format!("{disk}/device/model"), "Fast One  \n");
        write(&format!("{disk}/queue/scheduler"), "[none] mq-deadline\n");
        write(&format!("{disk}/queue/rotational"), "0\n");
        fs::create_dir_all(root.path().join("sys/dev/block")).unwrap();
        std::os::unix::fs::symlink(
            root.path().join(disk).join("nvme1n1p1"),
            root.path().join("sys/dev/block/259:5"),
        )
        .unwrap();
        let fast = Disk {
            name: "nvme1n1".into(),
            model: Some("Fast One".into()),
            scheduler: Some("none".into()),
            rotational: false,
        };
        let expected = Machine {
            filesystem: Some("xfs".into()),
            disk: Some(fast.clone()),
            governors: ["performance".into(), "powersave".into()].into(),
            swap: Some(false),
            numa_nodes: 2,
            ..Machine::default()
        };
        assert_eq!(read(), expected);

        write(&format!("{disk}/device/model"), " \n");
        write(&format!("{disk}/queue/rotational"), "1\n");
        write("proc/swaps", "Filename\n/dev/sda2 partition 8 0 -2\n");
        let disk = Disk {
            model: None,
            rotational: true,
            ..fast
        };
        assert_eq!((read().disk, read().swap), (Some(disk), Some(true)));
    }

    #[test]
    fn a_clock_is_kept_by_any_of_the_usual_services() {
        for service in CLOCKS {
            let root = tempfile::tempdir().unwrap();
            assert_eq!(clock(root.path()), None);
            fs::create_dir_all(root.path().join("run/systemd/system")).unwrap();
            assert_eq!(clock(root.path()), Some(false));
            let file = root.path().join(service);
            fs::create_dir_all(file.parent().unwrap()).unwrap();
            fs::write(file, "").unwrap();
            assert_eq!(clock(root.path()), Some(true), "{service}");
        }
    }

    /// The machine this runs on: nothing fails, whatever it is.
    #[test]
    #[cfg(target_os = "linux")]
    fn this_machine_can_be_read() {
        let machine = Machine::read(Path::new("/"), &std::env::temp_dir());
        assert!(machine.kernel.is_some_and(|(version, _)| version > (3, 0)));
        assert!(machine.filesystem.is_some());
        assert!(machine.open_files.is_some_and(|files| files > 0));
    }
}
