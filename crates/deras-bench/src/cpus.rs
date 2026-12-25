// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Which CPUs the node and the load use. When both run on one machine they
//! get CPUs of their own, so that neither slows the other down more than it
//! would from another machine.

use std::fmt;

/// Some of the machine's CPUs, by number.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Cpus(Vec<usize>);

impl fmt::Display for Cpus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, cpu) in self.0.iter().enumerate() {
            write!(f, "{}{cpu}", if index == 0 { "" } else { "," })?;
        }
        Ok(())
    }
}

impl Cpus {
    /// Reads a list such as `0-3,8`.
    pub(crate) fn parse(text: &str) -> Result<Self, String> {
        let wrong = || format!("`{text}` is not a list of CPUs such as 0-3,8");
        let mut cpus = Vec::new();
        for part in text.split(',') {
            let (first, last) = part.split_once('-').unwrap_or((part, part));
            let number = |text: &str| text.trim().parse::<usize>().map_err(|_| wrong());
            cpus.extend(number(first)?..=number(last)?);
        }
        cpus.sort_unstable();
        cpus.dedup();
        if cpus.is_empty() {
            return Err(wrong());
        }
        Ok(Self(cpus))
    }

    pub(crate) fn count(&self) -> usize {
        self.0.len()
    }

    /// Splits these CPUs in half between the node and the load. One CPU is
    /// shared by both.
    pub(crate) fn split(&self) -> (Self, Self) {
        let (node, load) = self.0.split_at(self.0.len() / 2);
        if node.is_empty() {
            return (self.clone(), self.clone());
        }
        (Self(node.to_vec()), Self(load.to_vec()))
    }
}

#[cfg(target_os = "linux")]
mod affinity {
    use rustix::thread::{CpuSet, sched_getaffinity, sched_setaffinity};

    use super::Cpus;

    impl Cpus {
        /// The CPUs this thread may use.
        pub(crate) fn available() -> Self {
            let set = sched_getaffinity(None).unwrap_or_else(|_| CpuSet::new());
            Self(
                (0..CpuSet::MAX_CPU)
                    .filter(|cpu| set.is_set(*cpu))
                    .collect(),
            )
        }

        /// Keeps this thread, and those it starts, to these CPUs.
        pub(crate) fn confine(&self) -> Result<(), String> {
            let mut set = CpuSet::new();
            for cpu in self.0.iter().filter(|cpu| **cpu < CpuSet::MAX_CPU) {
                set.set(*cpu);
            }
            sched_setaffinity(None, &set).map_err(|e| format!("cannot use CPUs {self}: {e}"))
        }

        /// Runs `f` on these CPUs, and gives back the ones there were.
        pub(crate) fn with<T>(&self, f: impl FnOnce() -> T) -> Result<T, String> {
            let before = Self::available();
            self.confine()?;
            let result = f();
            before.confine()?;
            Ok(result)
        }
    }
}

/// Elsewhere the system decides what runs where.
#[cfg(not(target_os = "linux"))]
mod affinity {
    use super::Cpus;

    impl Cpus {
        pub(crate) fn available() -> Self {
            let count = std::thread::available_parallelism().map_or(1, usize::from);
            Self((0..count).collect())
        }

        #[expect(clippy::unnecessary_wraps, reason = "it can fail on Linux")]
        pub(crate) fn confine(&self) -> Result<(), String> {
            let _ = self;
            Ok(())
        }

        #[expect(clippy::unnecessary_wraps, reason = "it can fail on Linux")]
        pub(crate) fn with<T>(&self, f: impl FnOnce() -> T) -> Result<T, String> {
            let _ = self;
            Ok(f())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lists_are_read_and_split() {
        let cpus = Cpus::parse("8,0-3").unwrap();
        assert_eq!((cpus.to_string().as_str(), cpus.count()), ("0,1,2,3,8", 5));
        let (node, load) = cpus.split();
        assert_eq!(
            (node.to_string(), load.to_string()),
            ("0,1".into(), "2,3,8".into())
        );
        let one = Cpus::parse("5").unwrap();
        assert_eq!(one.split(), (one.clone(), one));
        for wrong in ["", "a", "3-1", "1,,2"] {
            assert!(Cpus::parse(wrong).is_err(), "{wrong}");
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn work_runs_on_the_cpus_it_is_given() {
        let before = Cpus::available();
        let (first, _) = before.split();
        assert_eq!(first.with(Cpus::available), Ok(first.clone()));
        assert_eq!(Cpus::available(), before);
    }
}
