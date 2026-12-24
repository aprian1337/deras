// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `--name value` and `--flag` arguments, for a test tool that needs no
//! more.

use std::collections::BTreeMap;
use std::path::PathBuf;

use deras_io::compio::Driver;

/// Arguments not yet taken.
pub(crate) struct Args(BTreeMap<String, Option<String>>);

impl Args {
    /// Reads `--name value` pairs and bare `--flag`s.
    pub(crate) fn parse(args: &[String]) -> Result<Self, String> {
        let mut map = BTreeMap::new();
        let mut iter = args.iter().peekable();
        while let Some(arg) = iter.next() {
            let Some(name) = arg.strip_prefix("--") else {
                return Err(format!("unexpected argument `{arg}`"));
            };
            let value = iter.next_if(|next| !next.starts_with("--")).cloned();
            if map.insert(name.to_owned(), value).is_some() {
                return Err(format!("`--{name}` is given twice"));
            }
        }
        Ok(Self(map))
    }

    /// The value of `--name`, if given.
    pub(crate) fn text(&mut self, name: &str) -> Result<Option<String>, String> {
        match self.0.remove(name) {
            None => Ok(None),
            Some(Some(value)) => Ok(Some(value)),
            Some(None) => Err(format!("`--{name}` needs a value")),
        }
    }

    /// The path `--name`, which must be given.
    pub(crate) fn path(&mut self, name: &str) -> Result<PathBuf, String> {
        self.text(name)?
            .map(PathBuf::from)
            .ok_or_else(|| format!("`--{name}` is missing"))
    }

    /// The whole number `--name`, if given.
    pub(crate) fn number(&mut self, name: &str) -> Result<Option<u64>, String> {
        self.text(name)?
            .map(|v| {
                v.parse()
                    .map_err(|_| format!("`--{name}` takes a whole number, not `{v}`"))
            })
            .transpose()
    }

    /// Whether the bare flag `--name` was given.
    pub(crate) fn flag(&mut self, name: &str) -> bool {
        self.0.remove(name).is_some()
    }

    /// `--driver io_uring` or `--driver polling`; `auto` if not given.
    pub(crate) fn driver(&mut self) -> Result<Driver, String> {
        match self.text("driver")?.as_deref() {
            None | Some("auto") => Ok(Driver::Auto),
            Some("io_uring") => Ok(Driver::IoUring),
            Some("polling") => Ok(Driver::Polling),
            Some(other) => Err(format!(
                "`--driver` is `io_uring`, `polling` or `auto`, not `{other}`"
            )),
        }
    }

    /// Fails on any argument not taken.
    pub(crate) fn finish(self) -> Result<(), String> {
        match self.0.keys().next() {
            Some(name) => Err(format!("unknown argument `--{name}`")),
            None => Ok(()),
        }
    }
}

/// The name `--driver` takes for `driver`.
pub(crate) const fn driver_name(driver: Driver) -> &'static str {
    match driver {
        Driver::Auto => "auto",
        Driver::IoUring => "io_uring",
        Driver::Polling => "polling",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn values_and_flags_are_read() {
        let mut a = Args::parse(&args(&[
            "--cycles",
            "5",
            "--drop-data-sync",
            "--driver",
            "polling",
        ]))
        .unwrap();
        assert_eq!(a.number("cycles").unwrap(), Some(5));
        assert!(a.flag("drop-data-sync"));
        assert_eq!(a.driver().unwrap(), Driver::Polling);
        a.finish().unwrap();
    }

    #[test]
    fn mistakes_are_named() {
        assert!(Args::parse(&args(&["cycles"])).is_err());
        assert!(Args::parse(&args(&["--a", "1", "--a", "2"])).is_err());
        let mut a = Args::parse(&args(&["--cycles", "x"])).unwrap();
        assert!(a.number("cycles").is_err());
        assert!(Args::parse(&args(&["--what"])).unwrap().finish().is_err());
    }
}
