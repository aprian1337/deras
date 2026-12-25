// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What is good and what is not about a machine, for a node with data that
//! matters. Every reason is about what the node does: it writes and syncs
//! all day, keeps its own cache, and runs one busy thread per core.

use super::machine::{Disk, Machine};

/// Files a node may have open: a socket per client and a file per segment.
pub(super) const OPEN_FILES: u64 = 1_048_576;
/// Memory for the rings and buffers of `io_uring` on kernels that still
/// count them against the limit.
const LOCKED_MEMORY: u64 = 64 * 1024 * 1024;
/// The oldest kernel the project tests on.
const KERNEL: (u32, u32) = (6, 1);

/// How a check went.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Status {
    Ok,
    /// It costs speed or safety, and there is a fix.
    Improve,
    /// The machine does not say, or a container hides it.
    Unknown,
}

impl Status {
    pub(super) const fn name(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Improve => "improve",
            Self::Unknown => "unknown",
        }
    }
}

/// What one check found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Finding {
    /// Its name in JSON output.
    pub(super) check: &'static str,
    pub(super) status: Status,
    pub(super) found: String,
    pub(super) fix: Option<String>,
    /// Whether `--apply` does that.
    pub(super) applies: bool,
}

fn ok(check: &'static str, found: impl Into<String>) -> Finding {
    Finding {
        check,
        status: Status::Ok,
        found: found.into(),
        fix: None,
        applies: false,
    }
}

fn unknown(check: &'static str, found: &str) -> Finding {
    Finding {
        status: Status::Unknown,
        ..ok(check, found)
    }
}

fn improve(check: &'static str, found: impl Into<String>, fix: impl Into<String>) -> Finding {
    Finding {
        status: Status::Improve,
        fix: Some(fix.into()),
        ..ok(check, found)
    }
}

impl Finding {
    /// `--apply` writes this fix.
    fn applied(self) -> Self {
        Self {
            applies: self.status == Status::Improve,
            ..self
        }
    }
}

/// Every check, in the order they are shown.
pub(super) fn findings(machine: &Machine) -> Vec<Finding> {
    vec![
        kernel(machine),
        io_uring(machine),
        filesystem(machine),
        scheduler(machine),
        governor(machine),
        huge_pages(machine),
        swappiness(machine).applied(),
        open_files(machine).applied(),
        locked_memory(machine).applied(),
        numa(machine),
        clock(machine),
    ]
}

fn kernel(machine: &Machine) -> Finding {
    match &machine.kernel {
        None => unknown("kernel", "the machine does not say which kernel it runs"),
        Some((version, name)) if *version < KERNEL => improve(
            "kernel",
            format!("Linux {name}; nodes are tested on 6.1 and later"),
            "upgrade to a distribution release with Linux 6.1 or later",
        ),
        Some((_, name)) => ok("kernel", format!("Linux {name}")),
    }
}

fn io_uring(machine: &Machine) -> Finding {
    let on = "set the sysctl kernel.io_uring_disabled to 0 if your security rules allow it; the \
              node polls until then, which costs CPU time";
    match (machine.io_uring_disabled, &machine.kernel) {
        (Some(1), _) => improve("io_uring", "only for privileged processes", on),
        (Some(2..), _) => improve("io_uring", "turned off", on),
        // Before Linux 6.6 there is no switch.
        (Some(0), _) | (None, Some(((5.., _), _))) => ok("io_uring", "on"),
        (None, _) => unknown("io_uring", "the machine does not say whether it is on"),
    }
}

fn filesystem(machine: &Machine) -> Finding {
    match machine.filesystem.as_deref() {
        None => unknown(
            "filesystem",
            "the machine does not say what the data directory is on",
        ),
        Some("xfs") => ok("filesystem", "XFS"),
        Some("ext4") => ok("filesystem", "ext4; XFS stays faster with many partitions"),
        Some(other) => improve(
            "filesystem",
            format!("{other}, which nodes are not tested on"),
            "put the data directory on XFS, or on ext4",
        ),
    }
}

/// The scheduler that suits a disk: none for one that has queues of its
/// own.
pub(super) const fn best_scheduler(disk: &Disk) -> &'static str {
    if disk.rotational {
        "mq-deadline"
    } else {
        "none"
    }
}

fn scheduler(machine: &Machine) -> Finding {
    let Some((disk, scheduler)) = machine
        .disk
        .as_ref()
        .and_then(|disk| Some((disk, disk.scheduler.as_ref()?)))
    else {
        return unknown(
            "disk_scheduler",
            "the data directory is on no disk this machine can see",
        );
    };
    let best = best_scheduler(disk);
    if scheduler == best {
        return ok("disk_scheduler", format!("{scheduler} on {}", disk.name));
    }
    improve(
        "disk_scheduler",
        format!(
            "{scheduler} on {}, which reorders what the node has ordered",
            disk.name
        ),
        format!("use {best}"),
    )
    .applied()
}

fn governor(machine: &Machine) -> Finding {
    let governors: Vec<_> = machine.governors.iter().map(String::as_str).collect();
    match governors.as_slice() {
        [] => ok("cpu_governor", "the frequency is not set from here"),
        ["performance"] => ok("cpu_governor", "performance"),
        others => improve(
            "cpu_governor",
            format!(
                "{}, which makes the first request after a pause slow",
                others.join(", ")
            ),
            "use performance",
        )
        .applied(),
    }
}

fn huge_pages(machine: &Machine) -> Finding {
    match machine.huge_pages.as_deref() {
        None => unknown("huge_pages", "the machine does not say how it uses them"),
        Some("always") => improve(
            "huge_pages",
            "always, so the kernel stops the node now and then to make some",
            "start Linux with transparent_hugepage=madvise on its command line",
        ),
        Some(other) => ok("huge_pages", other),
    }
}

fn swappiness(machine: &Machine) -> Finding {
    match (machine.swap, machine.swappiness) {
        (_, None) => unknown("swappiness", "the machine does not say"),
        (Some(false), Some(_)) => ok("swappiness", "there is no swap"),
        (_, Some(0..=1)) => ok("swappiness", "1 or less"),
        (_, Some(value)) => improve(
            "swappiness",
            format!("{value}, so memory the node uses can be swapped out"),
            "set the sysctl vm.swappiness to 1",
        ),
    }
}

fn open_files(machine: &Machine) -> Finding {
    match machine.open_files {
        None => unknown("open_files", "the machine does not say"),
        Some(files) if files >= OPEN_FILES => ok("open_files", "enough for what starts from here"),
        Some(files) => improve(
            "open_files",
            format!("{files} for what starts from here; a node takes one per client and segment"),
            format!("allow {OPEN_FILES}; the systemd unit does that by itself"),
        ),
    }
}

fn locked_memory(machine: &Machine) -> Finding {
    match (machine.locked_memory, &machine.kernel) {
        (_, Some((version, _))) if *version >= (5, 12) => {
            ok("locked_memory", "this kernel does not count io_uring")
        }
        (None, _) => unknown("locked_memory", "the machine does not say"),
        (Some(bytes), _) if bytes >= LOCKED_MEMORY => ok("locked_memory", "enough"),
        (Some(bytes), _) => improve(
            "locked_memory",
            format!("{bytes} bytes, too few for io_uring on this kernel"),
            "allow the node to lock as much as it needs",
        ),
    }
}

fn numa(machine: &Machine) -> Finding {
    match machine.numa_nodes {
        0 => unknown("numa", "the machine does not say"),
        1 => ok("numa", "one memory node"),
        nodes => improve(
            "numa",
            format!("{nodes} memory nodes, and memory of another one is slower"),
            "run one Deras node on each, bound with numactl --cpunodebind and --membind",
        ),
    }
}

fn clock(machine: &Machine) -> Finding {
    match machine.clock_synced {
        None => unknown(
            "clock",
            "the machine does not say whether it is synchronized",
        ),
        Some(true) => ok("clock", "synchronized"),
        Some(false) => improve(
            "clock",
            "nothing keeps it right, and record times and retention go by it",
            "install chrony, or run `sudo timedatectl set-ntp true`",
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn good() -> Machine {
        Machine {
            kernel: Some(((6, 12), "6.12.3".into())),
            io_uring_disabled: Some(0),
            filesystem: Some("xfs".into()),
            disk: Some(Disk {
                name: "nvme0n1".into(),
                model: None,
                scheduler: Some("none".into()),
                rotational: false,
            }),
            governors: ["performance".to_owned()].into(),
            huge_pages: Some("madvise".into()),
            swappiness: Some(1),
            swap: Some(true),
            open_files: Some(OPEN_FILES),
            locked_memory: Some(8 * 1024 * 1024),
            numa_nodes: 1,
            clock_synced: Some(true),
        }
    }

    /// The checks that are not `ok`, with whether `--apply` fixes them.
    fn wrong(change: impl FnOnce(&mut Machine)) -> Vec<(&'static str, Status, bool)> {
        let mut machine = good();
        change(&mut machine);
        findings(&machine)
            .into_iter()
            .inspect(|finding| {
                assert_eq!(finding.fix.is_some(), finding.status == Status::Improve);
            })
            .filter(|finding| finding.status != Status::Ok)
            .map(|finding| (finding.check, finding.status, finding.applies))
            .collect()
    }

    #[test]
    fn each_check_finds_what_is_wrong_and_nothing_else() {
        assert_eq!(wrong(|_| {}), []);
        let improve = |check, applies| vec![(check, Status::Improve, applies)];
        assert_eq!(
            wrong(|m| m.kernel = Some(((6, 0), "6.0.9".into()))),
            improve("kernel", false)
        );
        assert_eq!(wrong(|m| m.kernel = Some(((6, 1), "6.1.0".into()))), []);
        for off in [1, 2, 3] {
            assert_eq!(
                wrong(|m| m.io_uring_disabled = Some(off)),
                improve("io_uring", false)
            );
        }
        assert_eq!(wrong(|m| m.io_uring_disabled = None), []);
        assert_eq!(wrong(|m| m.filesystem = Some("ext4".into())), []);
        assert_eq!(
            wrong(|m| m.filesystem = Some("btrfs".into())),
            improve("filesystem", false)
        );
        let disk = |scheduler: &str, rotational| Disk {
            name: "sda".into(),
            model: None,
            scheduler: Some(scheduler.into()),
            rotational,
        };
        assert_eq!(
            wrong(|m| m.disk = Some(disk("mq-deadline", false))),
            improve("disk_scheduler", true)
        );
        assert_eq!(wrong(|m| m.disk = Some(disk("mq-deadline", true))), []);
        assert_eq!(
            wrong(|m| m.disk = Some(disk("none", true))),
            improve("disk_scheduler", true)
        );
        assert_eq!(
            wrong(|m| {
                m.governors.insert("powersave".into());
            }),
            improve("cpu_governor", true)
        );
        assert_eq!(wrong(|m| m.governors.clear()), []);
        assert_eq!(
            wrong(|m| m.huge_pages = Some("always".into())),
            improve("huge_pages", false)
        );
        assert_eq!(
            wrong(|m| m.swappiness = Some(2)),
            improve("swappiness", true)
        );
        assert_eq!(
            wrong(|m| {
                m.swappiness = Some(60);
                m.swap = Some(false);
            }),
            []
        );
        assert_eq!(
            wrong(|m| m.open_files = Some(OPEN_FILES - 1)),
            improve("open_files", true)
        );
        let old = |bytes| {
            wrong(|m| {
                m.kernel = Some(((5, 11), "5.11.0".into()));
                m.locked_memory = Some(bytes);
            })
        };
        assert_eq!(old(LOCKED_MEMORY), improve("kernel", false));
        assert_eq!(
            old(LOCKED_MEMORY - 1),
            [
                ("kernel", Status::Improve, false),
                ("locked_memory", Status::Improve, true)
            ]
        );
        assert_eq!(wrong(|m| m.numa_nodes = 2), improve("numa", false));
        assert_eq!(
            wrong(|m| m.clock_synced = Some(false)),
            improve("clock", false)
        );
    }

    #[test]
    fn a_machine_that_says_nothing_has_no_problem_found() {
        let found = findings(&Machine::default());
        for finding in found {
            let expected = if finding.check == "cpu_governor" {
                Status::Ok
            } else {
                Status::Unknown
            };
            assert_eq!(finding.status, expected, "{}", finding.check);
        }
    }
}
