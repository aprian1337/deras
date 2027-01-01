// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The charts that the pages and the README show, from the results and the
//! seconds beside them.

use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};

use crate::chart::{
    self, Bar, Chart, Curve, Grid, Line, Measure, Panel, Strip, bars, curves, strips,
};
use crate::plan::{Id, Mode, QUEUES, SETUPS, STEPS};
use crate::report::{Spread, short};
use crate::results::{Results, Run, Which};
use crate::series::Second;

/// What a page shows: the streams or the queues, in one mode.
#[derive(Clone, Copy)]
pub struct Scene<'a> {
    pub results: &'a Results,
    /// Where the seconds of the runs are.
    pub from: &'a Path,
    pub queue: bool,
    pub mode: Mode,
}

/// Which seconds a strip shows of a run.
struct Column {
    measure: Measure,
    value: fn(&Second) -> f64,
}

/// Seconds of warm-up that are drawn before what is measured.
const LEAD: f64 = 4.0;

const COLUMNS: [Column; 5] = [
    Column {
        measure: Measure {
            title: "Messages read",
            unit: "thousand/s",
            most: None,
        },
        value: |second| second.read / 1e3,
    },
    Column {
        measure: Measure {
            title: "Server CPU",
            unit: "CPUs of 2",
            most: Some(2.0),
        },
        value: |second| second.server_cpus,
    },
    Column {
        measure: Measure {
            title: "Memory",
            unit: "MiB of its own",
            most: None,
        },
        value: |second| second.memory_mib,
    },
    Column {
        measure: Measure {
            title: "Disk writes",
            unit: "MB/s",
            most: None,
        },
        value: |second| second.written,
    },
    Column {
        measure: Measure {
            title: "Load CPU",
            unit: "CPUs of 2",
            most: Some(2.0),
        },
        value: |second| second.load_cpus,
    },
];

impl<'a> Scene<'a> {
    pub fn systems(self) -> impl Iterator<Item = Id> {
        let setups: &[_] = if self.queue { &QUEUES } else { &SETUPS };
        let of_mode = setups.iter().filter(move |setup| setup.mode == self.mode);
        of_mode.map(|setup| setup.id)
    }

    /// The workload called `name` for streams, for what this is about.
    fn workload(self, name: &str) -> String {
        match (self.queue, name) {
            (true, "throughput-1k") => "queue-1k".to_owned(),
            (true, name) => format!("queue-{name}"),
            (false, name) => name.to_owned(),
        }
    }

    fn is(self, which: &Which, id: Id, workload: &str) -> bool {
        (which.system, which.mode) == (id, self.mode) && which.workload == self.workload(workload)
    }

    pub fn runs(self, id: Id, workload: &str) -> Vec<&'a Run> {
        let runs = self.results.runs.iter();
        runs.filter(|run| self.is(&run.which, id, workload))
            .collect()
    }

    /// The first of `all` that is of this system and workload.
    pub fn first<'t, T>(
        self,
        all: &'t [T],
        which: fn(&T) -> &Which,
        id: Id,
        workload: &str,
    ) -> Option<&'t T> {
        all.iter().find(|one| self.is(which(one), id, workload))
    }

    /// Bars of one number of each system, the best first, and those without
    /// one last. `less` says whether less is better.
    pub fn compare(
        self,
        title: &str,
        less: bool,
        value: impl Fn(Self, Id) -> Option<Result<Bar, Bar>>,
        number: impl Fn(f64) -> String,
    ) -> Option<Chart> {
        let (mut good, mut none) = (Vec::new(), Vec::new());
        for bar in self.systems().filter_map(|id| value(self, id)) {
            match bar {
                Ok(bar) => good.push(bar),
                Err(bar) => none.push(bar),
            }
        }
        let middle = |bar: &Bar| bar.value.map_or(0.0, |spread| spread.middle);
        good.sort_by(|a, b| {
            let order = middle(b).total_cmp(&middle(a));
            if less { order.reverse() } else { order }
        });
        let shows = good.len() > 1;
        good.append(&mut none);
        shows.then(|| bars(title, &good, number))
    }

    /// A number of the runs at full speed.
    pub fn at_full_speed(
        self,
        title: &str,
        less: bool,
        value: fn(&Run) -> f64,
        number: impl Fn(f64) -> String,
        mark: impl Fn(&[&Run]) -> &'static str,
    ) -> Option<Chart> {
        let bar = |scene: Self, id: Id| {
            let runs = scene.runs(id, "throughput-1k");
            let spread = Spread::of(&runs, value)?;
            Some(Ok(own(id, Ok(spread), mark(&runs))))
        };
        self.compare(title, less, bar, number)
    }

    /// A number of the runs at the fixed rate. One that fell behind has none.
    pub fn at_the_rate(
        self,
        title: &str,
        value: fn(&Run) -> f64,
        number: impl Fn(f64) -> String,
    ) -> Option<Chart> {
        let bar = |scene: Self, id: Id| {
            let runs = scene.runs(id, "latency-1k");
            let spread = Spread::of(&runs, value)?;
            if runs.iter().all(|run| run.kept_up()) {
                Some(Ok(own(id, Ok(spread), "")))
            } else {
                Some(Err(own(id, Err("fell behind"), "")))
            }
        };
        self.compare(title, true, bar, number)
    }

    /// Every second of the runs at full speed, a row for each of `only`, or
    /// for all systems. The middle run is drawn strongly.
    pub fn seconds(
        self,
        title: &str,
        only: Option<&[Id]>,
        columns: usize,
        height: f64,
    ) -> Result<Option<Chart>, String> {
        let columns = &COLUMNS[..columns.min(COLUMNS.len())];
        let mut window = (0.0, 0.0);
        let mut rows = Vec::new();
        for id in self.systems() {
            if only.is_some_and(|only| !only.contains(&id)) {
                continue;
            }
            let mut runs = self.runs(id, "throughput-1k");
            if runs.is_empty() {
                continue;
            }
            let speed = |run: &&Run| run.consumed_rate;
            runs.sort_by(|a, b| speed(a).total_cmp(&speed(b)));
            let middle = runs[(runs.len() - 1) / 2].which.number;
            // The strong line goes on top.
            runs.sort_by_key(|run| (run.which.number == middle, run.which.number));
            let mut panels: Vec<_> = columns.iter().map(|_| Panel::default()).collect();
            for run in &runs {
                let seconds = run.which.read_seconds(self.from)?;
                // Most of the warm-up is the same slow second again and again.
                let begin = (run.from_s - LEAD).max(0.0);
                let end = run.to_s + 0.5;
                window = (run.from_s - begin, run.to_s - begin);
                for (column, panel) in columns.iter().zip(&mut panels) {
                    let points = seconds.iter().filter(|s| (begin..=end).contains(&s.at));
                    let points = points.map(|s| (s.at - begin, (column.value)(s)));
                    panel.lines.push(Line {
                        class: match (id == Id::Deras, run.which.number == middle) {
                            (true, true) => "line own",
                            (true, false) => "line own more",
                            (false, true) => "line",
                            (false, false) => "line more",
                        },
                        points: points.collect(),
                        title: format!(
                            "{}, round {}, from {} UTC",
                            id.name(),
                            run.which.number,
                            run.began.strftime("%H:%M:%S")
                        ),
                    });
                }
            }
            runs.sort_by_key(|run| run.which.number);
            let began = runs.iter().take(3);
            let began = began.map(|run| run.began.strftime("%H:%M").to_string());
            let speed = Spread::of(&runs, |run| run.consumed_rate);
            rows.push((
                speed.map_or(0.0, |speed| speed.middle),
                Strip {
                    name: id.name().to_owned(),
                    note: began.collect::<Vec<_>>().join(", "),
                    panels,
                },
            ));
        }
        if rows.is_empty() {
            return Ok(None);
        }
        rows.sort_by(|a, b| b.0.total_cmp(&a.0));
        let rows: Vec<_> = rows.into_iter().map(|(_, row)| row).collect();
        let measures: Vec<_> = columns
            .iter()
            .map(|column| column.measure.clone())
            .collect();
        let grid = Grid {
            names: 156.0,
            height,
            window,
        };
        Ok(Some(strips(title, &measures, &rows, grid)))
    }

    /// Latency over the rate: Deras beside each of the others.
    pub fn rising(self, title: &str, unit: &str, value: fn(&Run) -> f64) -> Option<Chart> {
        let points = |id: Id| -> (Vec<(f64, f64)>, Option<f64>) {
            let runs = self.runs(id, "curve-1k");
            let mut points = Vec::new();
            for &rate in &STEPS {
                let step = |run: &&&Run| run.rate == Some(rate);
                let at: Vec<&Run> = runs.iter().filter(step).copied().collect();
                let kept_up = !at.is_empty() && at.iter().all(|run| run.kept_up());
                if !kept_up {
                    return (points, Some(rate as f64));
                }
                let spread = Spread::of(&at, value);
                points.extend(spread.map(|spread| (rate as f64, spread.middle)));
            }
            (points, None)
        };
        let line = |id: Id, class: &'static str, points: Vec<(f64, f64)>| Line {
            class,
            points,
            title: id.name().to_owned(),
        };
        let own = points(Id::Deras).0;
        if own.is_empty() {
            return None;
        }
        let others = self.systems().filter(|&id| id != Id::Deras);
        let others = others.filter(|&id| !self.runs(id, "curve-1k").is_empty());
        let all: Vec<_> = others
            .map(|id| {
                let (rival, too_much) = points(id);
                Curve {
                    name: id.name(),
                    lines: vec![
                        line(id, "line rival", rival),
                        line(Id::Deras, "line own", own.clone()),
                    ],
                    too_much,
                }
            })
            .collect();
        (!all.is_empty()).then(|| curves(title, unit, &all, &STEPS))
    }

    /// How fast consumers read a backlog.
    pub fn backlogs(self, title: &str) -> Option<Chart> {
        let bar = |scene: Self, id: Id| {
            let backlogs = scene.results.backlogs.iter();
            let of_id = backlogs.filter(|b| scene.is(&b.which, id, "backlog-1k"));
            let rates: Vec<_> = of_id.clone().map(|b| b.read_rate / 1e3).collect();
            let spread = Spread::of_numbers(rates)?;
            if of_id.clone().all(|b| b.caught_up_s.is_some()) {
                Some(Ok(own(id, Ok(spread), "")))
            } else {
                Some(Err(own(id, Err("did not catch up in 2 minutes"), "")))
            }
        };
        self.compare(title, false, bar, |rate| {
            format!("{} thousand/s", short(rate))
        })
    }

    /// How soon a killed server acknowledges again.
    pub fn restarts(self, title: &str) -> Option<Chart> {
        let bar = |scene: Self, id: Id| {
            let restarts = scene.results.restarts.iter();
            let of_id = restarts.filter(|r| scene.is(&r.which, id, "restart-1k"));
            let times: Option<Vec<_>> = of_id.map(|r| r.to_ack_s).collect();
            match times {
                Some(times) => Some(Ok(own(id, Ok(Spread::of_numbers(times)?), ""))),
                None => Some(Err(own(id, Err("did not serve again in 90 s"), ""))),
            }
        };
        self.compare(title, true, bar, |s| format!("{s:.1} s"))
    }
}

fn own(id: Id, value: Result<Spread, &'static str>, mark: &'static str) -> Bar {
    Bar {
        name: id.name(),
        own: id == Id::Deras,
        value,
        mark,
    }
}

/// Messages a second for each CPU that the server used, in thousands.
pub fn per_cpu(run: &Run) -> f64 {
    run.consumed_rate / run.server_cpus.max(0.01) / 1e3
}

/// Shows a chart on a page.
pub fn show(out: &mut String, chart: Option<Chart>) {
    if let Some(chart) = chart {
        let _ = write!(
            out,
            "\n<figure class=\"bench-figure\">\n<div tabindex=\"0\" role=\"region\" aria-label=\"Chart\">\n{}</div>\n</figure>\n\n",
            chart.inline()
        );
    }
}

/// Writes a chart as two files into `files`, and returns what shows them in
/// the README.
pub fn picture(files: &Path, name: &str, chart: &Chart, alt: &str) -> Result<String, String> {
    let path = |look: &str| -> PathBuf { files.join(format!("{name}-{look}.svg")) };
    for (look, night) in [("light", false), ("dark", true)] {
        let path = path(look);
        fs::write(&path, chart.file(night))
            .map_err(|e| format!("cannot write {}: {e}", path.display()))?;
    }
    let shown = |look: &str| {
        let path = path(look).to_string_lossy().replace('\\', "/");
        let from = path.find("site/public").unwrap_or(0);
        path[from..].to_owned()
    };
    Ok(format!(
        "<picture>\n  <source media=\"(prefers-color-scheme: dark)\" srcset=\"{}\">\n  <img src=\"{}\" alt=\"{}\" width=\"820\">\n</picture>\n",
        shown("dark"),
        shown("light"),
        chart::escaped(alt),
    ))
}
