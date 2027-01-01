// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What the two kinds of run share: their settings, where each cycle kills,
//! the loop over the cycles, and what is printed when one fails.

use std::fmt::Write as _;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use deras_io::compio::Driver;
use deras_io::{Rng, SeededRng};

use crate::args::{Args, driver_name};

/// Longest a cycle waits for what it writes to reach the kill point, or for
/// a recovered node to answer.
pub(crate) const CYCLE_TIMEOUT: Duration = Duration::from_secs(60);
/// Most acknowledgements a cycle waits for before its kill.
const MAX_KILL_ACKS: u64 = 48;
/// Longest extra wait after them, in microseconds.
const MAX_KILL_DELAY_US: u64 = 3_000;

/// Why a run stopped.
#[derive(Debug)]
pub(crate) enum Failure {
    /// Acknowledged data was lost, something invalid was returned, or
    /// recovery failed: what the run exists to find.
    Check(String),
    /// The run itself could not go on: a missing tool, a full disk.
    Harness(String),
}

impl From<String> for Failure {
    fn from(message: String) -> Self {
        Self::Harness(message)
    }
}

/// What a run crashes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Target {
    /// The partition log, in a process that writes it directly.
    Log,
    /// A whole `deras-server`, with clients that publish and read.
    Server,
}

impl Target {
    /// The command that runs it.
    const fn command(self) -> &'static str {
        match self {
            Self::Log => "run",
            Self::Server => "server",
        }
    }

    /// The longest wait before a kill that hits while it starts, in
    /// microseconds. A node recovers in some ten milliseconds.
    const fn max_start_us(self) -> u64 {
        match self {
            Self::Log => MAX_KILL_DELAY_US,
            Self::Server => 20_000,
        }
    }
}

/// A run's settings, from its command line.
#[derive(Debug)]
pub(crate) struct Options {
    pub(crate) target: Target,
    pub(crate) work: PathBuf,
    pub(crate) driver: Driver,
    pub(crate) cycles: u64,
    pub(crate) seed: u64,
    pub(crate) lazyfs: Option<PathBuf>,
    /// The `deras-server` binary to crash; without one, this program is the
    /// node, on the file system the other settings ask for.
    pub(crate) server: Option<PathBuf>,
    pub(crate) drop_data_sync: bool,
    pub(crate) drop_dir_sync: bool,
    /// The run must find lost data: it passes on the first failed check,
    /// and fails if every cycle passes.
    pub(crate) expect_loss: bool,
}

impl Options {
    pub(crate) fn parse(target: Target, args: &[String]) -> Result<Self, String> {
        let mut args = Args::parse(args)?;
        let server = match target {
            Target::Log => None,
            Target::Server => args.text("server")?.map(PathBuf::from),
        };
        let options = Self {
            target,
            work: args.path("work")?,
            driver: args.driver()?,
            cycles: args.number("cycles")?.unwrap_or(200),
            seed: match args.number("seed")? {
                Some(seed) => seed,
                None => deras_io::compio::os_seeded_rng()
                    .map_err(|e| format!("no seed: {e}"))?
                    .next_u64(),
            },
            lazyfs: args.text("lazyfs")?.map(PathBuf::from),
            server,
            drop_data_sync: args.flag("drop-data-sync"),
            drop_dir_sync: args.flag("drop-dir-sync"),
            expect_loss: args.flag("expect-loss"),
        };
        args.finish()?;
        if options.server.is_some()
            && (options.lazyfs.is_some() || options.drop_data_sync || options.drop_dir_sync)
        {
            return Err(
                "`--server` runs a binary as it is; leave it out for `--lazyfs`, \
                 `--drop-data-sync` and `--drop-dir-sync`, which this program's own node has"
                    .to_owned(),
            );
        }
        if options.drop_dir_sync && options.lazyfs.is_none() {
            return Err(
                "`--drop-dir-sync` needs `--lazyfs`: only a power loss loses \
                        what a directory sync keeps"
                    .to_owned(),
            );
        }
        Ok(options)
    }

    /// Whether a kill is a power loss, and not only the end of a process.
    pub(crate) const fn power_loss(&self) -> bool {
        self.lazyfs.is_some()
    }

    /// The command that runs the same cycles again, up to `cycles`.
    pub(crate) fn replay(&self, cycles: u64) -> String {
        let mut line = format!(
            "deras-crash {} --work <empty dir> --driver {} --seed {} --cycles {cycles}",
            self.target.command(),
            driver_name(self.driver),
            self.seed
        );
        // Writing to a String does not fail.
        if let Some(server) = &self.server {
            let _written = write!(line, " --server {}", server.display());
        }
        if let Some(lazyfs) = &self.lazyfs {
            let _written = write!(line, " --lazyfs {}", lazyfs.display());
        }
        for (on, flag) in [
            (self.drop_data_sync, " --drop-data-sync"),
            (self.drop_dir_sync, " --drop-dir-sync"),
            (self.expect_loss, " --expect-loss"),
        ] {
            if on {
                line.push_str(flag);
            }
        }
        line
    }

    /// Where cycle `cycle` kills, and a seed for the rest of what it
    /// chooses. Each comes from the run's seed and the cycle alone, so a
    /// replay of the first cycles kills at the same points.
    pub(crate) fn kill_point(&self, cycle: u64) -> (KillPoint, u64) {
        let mut rng = SeededRng::new(self.seed ^ cycle.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        // One cycle in six kills while it starts and recovers, the rest
        // while it writes.
        let acks = if rng.chance(1, 6) {
            0
        } else {
            1 + rng.below(MAX_KILL_ACKS)
        };
        let max_delay = if acks == 0 {
            self.target.max_start_us()
        } else {
            MAX_KILL_DELAY_US
        };
        let kill = KillPoint {
            acks,
            delay_us: rng.below(max_delay),
            torn: (self.lazyfs.is_some() && rng.chance(1, 4)).then(|| {
                let persist = ["1", "2", "3", "1,3", "1,2"];
                let pick = usize::try_from(rng.below(5)).unwrap_or(0);
                (1 + rng.below(6), persist[pick])
            }),
        };
        (kill, rng.next_u64())
    }
}

/// Where a cycle kills.
#[derive(Clone, Copy, Debug)]
pub(crate) struct KillPoint {
    /// Acknowledgements before the kill; 0 kills while it starts.
    pub(crate) acks: u64,
    /// Then this many microseconds.
    pub(crate) delay_us: u64,
    /// In a power-loss run, a torn write instead: the write to tear,
    /// counted from the start of the cycle, and which of its three parts
    /// land.
    pub(crate) torn: Option<(u64, &'static str)>,
}

impl std::fmt::Display for KillPoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "after {} acknowledgements and {} µs",
            self.acks, self.delay_us
        )?;
        if let Some((occurrence, persist)) = self.torn {
            write!(
                f,
                ", or at write {occurrence}, torn with parts {persist} landing"
            )?;
        }
        Ok(())
    }
}

/// Counts for the summary line.
#[derive(Debug, Default)]
pub(crate) struct Totals {
    /// What was acknowledged: batches of a log, records of a server.
    pub(crate) acks: u64,
    /// The same, checked after a recovery.
    pub(crate) checked: u64,
    pub(crate) killed_opening: u64,
    pub(crate) torn: u64,
    /// Processes that stopped because the file system had.
    pub(crate) exited: u64,
}

/// Something that can be crashed and checked again and again.
pub(crate) trait Crash: Sized {
    fn options(&self) -> &Options;
    fn totals(&self) -> &Totals;

    /// One cycle: write, kill, lose what a power loss loses, recover, check.
    fn cycle(&mut self, kill: KillPoint, seed: u64) -> Result<(), Failure>;

    /// The checks after the last cycle, and what to add to the summary.
    fn end(&mut self) -> Result<String, Failure>;

    /// Runs every cycle, and prints a summary or how the run failed.
    fn run(mut self) -> Result<(), Failure> {
        let expect_loss = self.options().expect_loss;
        for cycle in 0..self.options().cycles {
            let (kill, seed) = self.options().kill_point(cycle);
            match self.cycle(kill, seed) {
                Ok(()) => {}
                Err(Failure::Check(message)) if expect_loss => {
                    say(&format!(
                        "deras-crash: cycle {cycle} found the loss it was expected to find: \
                         {message}"
                    ));
                    return Ok(());
                }
                Err(failure) => {
                    let kind = match failure {
                        Failure::Check(_) => "failed",
                        Failure::Harness(_) => "could not run",
                    };
                    let options = self.options();
                    say(&format!(
                        "deras-crash: cycle {cycle} {kind}; seed {}, kill point {kill}\n  \
                         the data and acks.log are kept in {}\n  replay: {}",
                        options.seed,
                        options.work.display(),
                        options.replay(cycle + 1)
                    ));
                    return Err(failure);
                }
            }
        }
        if expect_loss {
            return Err(Failure::Check(format!(
                "{} cycles passed, but this run was expected to lose acknowledged data: \
                 the checks no longer see a missing sync",
                self.options().cycles
            )));
        }
        // Torn writes come from a LazyFS command that its releases up to
        // 0.3.1 do not take; a LazyFS without it would quietly test less.
        if self.options().power_loss() && self.options().cycles >= 40 && self.totals().torn == 0 {
            return Err(Failure::Harness(format!(
                "LazyFS tore no write in {} cycles: it does not take `lazyfs::torn-op` commands; \
                 build it from the commit CI pins",
                self.options().cycles
            )));
        }
        let ending = self.end()?;
        let (options, totals) = (self.options(), self.totals());
        let what = match options.target {
            Target::Log => "batches",
            Target::Server => "records",
        };
        say(&format!(
            "deras-crash: {} cycles passed: {} {what} acknowledged, {} checked after recovery, \
             {} kills while opening, {} torn writes, {} processes stopped by the file system; \
             {ending}",
            options.cycles,
            totals.acks,
            totals.checked,
            totals.killed_opening,
            totals.torn,
            totals.exited,
        ));
        Ok(())
    }
}

/// Makes the run's directory, which must be empty if it exists, and says
/// what is about to run.
pub(crate) fn begin(options: &Options) -> Result<(), String> {
    prepare(&options.work)?;
    let mode = if options.power_loss() {
        "power-loss"
    } else {
        "kill"
    };
    say(&format!(
        "deras-crash: {} {mode} cycles on the {} driver, seed {}, in {}",
        options.cycles,
        driver_name(options.driver),
        options.seed,
        options.work.display()
    ));
    Ok(())
}

/// Makes `work`, which must be empty if it exists.
fn prepare(work: &Path) -> Result<(), String> {
    fs::create_dir_all(work).map_err(|e| format!("{} cannot be made: {e}", work.display()))?;
    let mut entries =
        fs::read_dir(work).map_err(|e| format!("{} cannot be read: {e}", work.display()))?;
    if entries.next().is_some() {
        return Err(format!(
            "{} is not empty; give an empty directory",
            work.display()
        ));
    }
    Ok(())
}

/// One line on standard error.
pub(crate) fn say(line: &str) {
    let mut err = io::stderr().lock();
    // Nothing better can be done if standard error is gone.
    let _written = writeln!(err, "{line}");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options(seed: u64) -> Options {
        Options {
            target: Target::Log,
            work: PathBuf::new(),
            driver: Driver::Polling,
            cycles: 9,
            seed,
            lazyfs: None,
            server: None,
            drop_data_sync: false,
            drop_dir_sync: false,
            expect_loss: false,
        }
    }

    #[test]
    fn kill_points_follow_the_seed_and_the_cycle() {
        let run = options(7);
        let point = |o: &Options, c| format!("{:?}", o.kill_point(c));
        assert_eq!(point(&run, 3), point(&options(7), 3));
        assert_ne!(point(&run, 3), point(&run, 4));
        // Without LazyFS there are no torn writes, and some cycles kill
        // while the log opens.
        let points: Vec<KillPoint> = (0..200).map(|c| run.kill_point(c).0).collect();
        assert!(points.iter().all(|k| k.torn.is_none()));
        assert!(points.iter().any(|k| k.acks == 0));
        assert!(points.iter().all(|k| k.acks <= MAX_KILL_ACKS));
        let lazy = Options {
            lazyfs: Some(PathBuf::from("lazyfs")),
            ..options(7)
        };
        assert!((0..200).any(|c| lazy.kill_point(c).0.torn.is_some()));
    }

    #[test]
    fn the_replay_names_every_setting() {
        let run = Options {
            lazyfs: Some(PathBuf::from("/opt/lazyfs")),
            drop_data_sync: true,
            expect_loss: true,
            ..options(42)
        };
        assert_eq!(
            run.replay(3),
            "deras-crash run --work <empty dir> --driver polling --seed 42 --cycles 3 \
             --lazyfs /opt/lazyfs --drop-data-sync --expect-loss"
        );
        let run = Options {
            target: Target::Server,
            server: Some(PathBuf::from("target/release/deras-server")),
            ..options(42)
        };
        assert_eq!(
            run.replay(3),
            "deras-crash server --work <empty dir> --driver polling --seed 42 --cycles 3 \
             --server target/release/deras-server"
        );
    }

    fn with<'a>(more: &[&'a str]) -> Vec<&'a str> {
        [&["--work", "w"], more].concat()
    }

    #[test]
    fn settings_that_cannot_work_together_are_refused() {
        let parse = |target, list: &[&str]| {
            let args: Vec<String> = list.iter().map(|s| (*s).to_owned()).collect();
            Options::parse(target, &args)
        };
        assert!(parse(Target::Server, &with(&["--server", "s"])).is_ok());
        let error = parse(
            Target::Server,
            &with(&["--server", "s", "--drop-data-sync"]),
        );
        assert!(error.unwrap_err().contains("as it is"));
        let error = parse(Target::Server, &with(&["--drop-dir-sync"]));
        assert!(error.unwrap_err().contains("needs `--lazyfs`"));
        let error = parse(Target::Log, &with(&["--server", "s"]));
        assert!(error.unwrap_err().contains("unknown argument"));
    }
}
