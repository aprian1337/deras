// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Which CPU each shard is pinned to.

/// The CPU of shard `index`, of the `count` the node uses. The CPUs this
/// process may run on need not start at 0: a cpuset or `taskset` can leave it
/// 2 and 3 only.
pub(crate) fn of_shard(index: usize, count: usize) -> usize {
    pick(&allowed(), index, count)
}

fn pick(allowed: &[usize], index: usize, count: usize) -> usize {
    let place = index % count.max(1);
    let cpu = allowed.iter().cycle().nth(place);
    cpu.copied().unwrap_or(place)
}

/// The CPUs that the calling thread, and so those it starts, may run on.
/// Empty if the system does not say.
#[cfg(target_os = "linux")]
fn allowed() -> Vec<usize> {
    use rustix::thread::{CpuSet, sched_getaffinity};

    let set = sched_getaffinity(None).unwrap_or_else(|_| CpuSet::new());
    (0..CpuSet::MAX_CPU)
        .filter(|cpu| set.is_set(*cpu))
        .collect()
}

#[cfg(not(target_os = "linux"))]
fn allowed() -> Vec<usize> {
    Vec::new()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shards_go_to_the_cpus_the_process_has() {
        let cpus = |allowed: &[usize], count| [0, 1, 2].map(|index| pick(allowed, index, count));
        assert_eq!(cpus(&[2, 3], 2), [2, 3, 2]);
        // A quota leaves fewer CPUs' worth of time than there are CPUs.
        assert_eq!(cpus(&[4, 5, 6, 7], 2), [4, 5, 4]);
        assert_eq!(cpus(&[], 2), [0, 1, 0]);
        assert_eq!(cpus(&[9], 4), [9, 9, 9]);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_thread_that_was_pinned_has_that_cpu_only() {
        use rustix::thread::{CpuSet, sched_getaffinity, sched_setaffinity};

        // The last, which on most machines is neither CPU 0 nor 1.
        let all = sched_getaffinity(None).unwrap();
        let last = (0..CpuSet::MAX_CPU).rfind(|cpu| all.is_set(*cpu)).unwrap();
        let mut one = CpuSet::new();
        one.set(last);
        sched_setaffinity(None, &one).unwrap();
        assert_eq!(allowed(), [last]);
        assert_eq!(of_shard(1, 4), last);
    }
}
