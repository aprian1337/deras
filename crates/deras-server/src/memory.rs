// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! How much memory the process may use, which is what the caches are sized by.

/// The machine's memory, or what the control groups of the process leave it
/// if that is less. `None` where the system does not say.
#[cfg(target_os = "linux")]
pub(crate) fn available() -> Option<u64> {
    let read = |path: &str| std::fs::read_to_string(path).ok();
    least(
        read("/proc/meminfo").as_deref(),
        read("/proc/self/cgroup").as_deref(),
        read,
    )
}

#[cfg(not(target_os = "linux"))]
pub(crate) const fn available() -> Option<u64> {
    None
}

/// The least of the machine's memory and every limit that `read` finds for
/// the groups in `cgroup`, or for a group above them.
#[cfg(any(target_os = "linux", test))]
fn least(
    meminfo: Option<&str>,
    cgroup: Option<&str>,
    read: impl Fn(&str) -> Option<String>,
) -> Option<u64> {
    let machine = meminfo.and_then(total);
    let limits = cgroup
        .unwrap_or_default()
        .lines()
        .flat_map(places)
        // No limit is the word "max", which is no number.
        .filter_map(|path| read(&path)?.trim().parse().ok());
    machine.into_iter().chain(limits).min()
}

/// The machine's memory in bytes, from `/proc/meminfo`.
#[cfg(any(target_os = "linux", test))]
fn total(meminfo: &str) -> Option<u64> {
    let line = meminfo.lines().find_map(|l| l.strip_prefix("MemTotal:"))?;
    let kib: u64 = line.trim().strip_suffix("kB")?.trim().parse().ok()?;
    kib.checked_mul(1024)
}

/// Where the limits of one line of `/proc/self/cgroup` are: those of the
/// group and of each above it. In a container the line can name a group that
/// only the host sees, and then the top one is the container's.
#[cfg(any(target_os = "linux", test))]
fn places(line: &str) -> Vec<String> {
    let mut parts = line.splitn(3, ':').skip(1);
    let (Some(controllers), Some(path)) = (parts.next(), parts.next()) else {
        return Vec::new();
    };
    let (root, files): (_, &[_]) = if controllers.is_empty() {
        ("/sys/fs/cgroup", &["memory.max", "memory.high"])
    } else if controllers.split(',').any(|c| c == "memory") {
        ("/sys/fs/cgroup/memory", &["memory.limit_in_bytes"])
    } else {
        return Vec::new();
    };
    let groups = path
        .match_indices('/')
        .map(|(at, _)| &path[..at])
        .chain([path.trim_end_matches('/')]);
    groups
        .flat_map(|group| {
            files
                .iter()
                .map(move |file| format!("{root}{group}/{file}"))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const MEMINFO: &str = "MemTotal:       16384000 kB\nMemFree:         1000 kB\n";

    fn with(cgroup: &str, files: &[(&str, &str)]) -> Option<u64> {
        least(Some(MEMINFO), Some(cgroup), |path| {
            let file = files.iter().find(|(name, _)| *name == path)?;
            Some(file.1.to_owned())
        })
    }

    #[test]
    fn a_machine_without_limits_has_its_memory() {
        assert_eq!(total(MEMINFO), Some(16_384_000 * 1024));
        assert_eq!(
            with("0::/\n", &[("/sys/fs/cgroup/memory.max", "max\n")]),
            Some(16_384_000 * 1024)
        );
        assert_eq!(least(None, None, |_| None), None);
        assert_eq!(total("MemFree: 1 kB"), None);
    }

    #[test]
    fn the_strictest_group_counts() {
        let files = [
            ("/sys/fs/cgroup/system.slice/memory.max", "4000000000\n"),
            (
                "/sys/fs/cgroup/system.slice/deras.service/memory.max",
                "max\n",
            ),
            (
                "/sys/fs/cgroup/system.slice/deras.service/memory.high",
                "3000000000\n",
            ),
        ];
        let line = "0::/system.slice/deras.service\n";
        assert_eq!(with(line, &files), Some(3_000_000_000));
        assert_eq!(with(line, &files[..2]), Some(4_000_000_000));
    }

    #[test]
    fn a_container_that_sees_the_path_of_the_host_has_its_own_limit() {
        let files = [("/sys/fs/cgroup/memory.max", "2000000000")];
        assert_eq!(with("0::/docker/0123", &files), Some(2_000_000_000));
    }

    #[test]
    fn the_first_version_of_control_groups_counts_too() {
        let files = [
            (
                "/sys/fs/cgroup/memory/a/memory.limit_in_bytes",
                "1000000000",
            ),
            (
                "/sys/fs/cgroup/memory/memory.limit_in_bytes",
                "9223372036854771712",
            ),
            ("/sys/fs/cgroup/cpu/a/memory.limit_in_bytes", "1"),
        ];
        let lines = "5:cpu,cpuacct:/a\n4:memory:/a\nnonsense\n";
        assert_eq!(with(lines, &files), Some(1_000_000_000));
        // The groups of other controllers say nothing about memory.
        assert_eq!(with("5:cpu:/a\n", &files), total(MEMINFO));
    }

    #[test]
    fn this_machine_says_how_much_it_has() {
        if cfg!(target_os = "linux") {
            assert!(available().is_some_and(|bytes| bytes > 64 << 20));
        }
    }
}
