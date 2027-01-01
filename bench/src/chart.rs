// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Charts as SVG. A chart takes its colors from CSS variables, which the
//! site has for day and night. For the README, each is written as two files
//! that bring the variables along.

use std::fmt::Write as _;

use crate::report::{Spread, short};

/// How wide every chart is. Text keeps its size at this width.
const WIDTH: f64 = 820.0;
/// The ground around a chart in a file of its own.
const EDGE: f64 = 20.0;
/// The variables and rules of a chart that stands alone, by day and at
/// night, as `DESIGN.md` has them.
const DAY: &str = "--c-own:#1f5fa8;--c-other:#7c8fa1;--c-rival:#d9560f;--c-ink:#0d2236;--c-soft:#50677d;--c-line:#d5dde4;--c-window:#eaf4fa";
const NIGHT: &str = "--c-own:#4a86d8;--c-other:#7f93a8;--c-rival:#e0692c;--c-ink:#f1f5f9;--c-soft:#a3b4c6;--c-line:#2b3d50;--c-window:#14273a";
const RULES: &str = include_str!("../../site/src/styles/chart.css");

/// A chart, for a page and for files of its own.
#[derive(Clone, Debug)]
pub struct Chart {
    height: f64,
    body: String,
    /// What it shows, for whoever does not see it.
    label: String,
}

impl Chart {
    fn new(label: &str) -> Self {
        Self {
            height: 0.0,
            body: String::new(),
            label: label.to_owned(),
        }
    }

    /// As a part of a page.
    pub fn inline(&self) -> String {
        format!(
            "<svg class=\"chart\" viewBox=\"0 0 {WIDTH} {:.0}\" role=\"img\" aria-label=\"{}\">\n{}</svg>\n",
            self.height,
            escaped(&self.label),
            self.body
        )
    }

    /// As a file, by day or at night, on a ground of its own: a README shows
    /// it on a page of any color.
    pub fn file(&self, night: bool) -> String {
        let (colors, ground) = if night {
            (NIGHT, "#0b2036")
        } else {
            (DAY, "#ffffff")
        };
        let (width, height) = (WIDTH + 2.0 * EDGE, self.height + 2.0 * EDGE);
        format!(
            "<svg xmlns=\"http://www.w3.org/2000/svg\" class=\"chart\" width=\"{width}\" height=\"{height:.0}\" viewBox=\"-{EDGE} -{EDGE} {width} {height:.0}\" role=\"img\" aria-label=\"{}\">\n\
             <!-- SPDX-FileCopyrightText: 2026 The Deras Authors -->\n<!-- SPDX-License-Identifier: Apache-2.0 -->\n\
             <style>svg{{{colors};font-family:'IBM Plex Sans',system-ui,-apple-system,'Segoe UI',sans-serif}}\n{RULES}</style>\n\
             <rect x=\"-{EDGE}\" y=\"-{EDGE}\" width=\"{width}\" height=\"{height:.0}\" rx=\"16\" fill=\"{ground}\"/>\n{}</svg>\n",
            escaped(&self.label),
            self.body,
        )
    }

    fn text(&mut self, (x, y): (f64, f64), class: &str, text: &str) {
        let text = escaped(text);
        let _ = writeln!(
            self.body,
            "<text x=\"{x:.1}\" y=\"{y:.1}\" class=\"{class}\">{text}</text>"
        );
    }

    fn line(&mut self, from: (f64, f64), to: (f64, f64), class: &str) {
        let _ = writeln!(
            self.body,
            "<path d=\"M{:.1} {:.1}L{:.1} {:.1}\" class=\"{class}\"/>",
            from.0, from.1, to.0, to.1
        );
    }
}

pub fn escaped(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('"', "&quot;")
}

/// The round number at or above `most` that an axis ends with, and how many
/// parts it has.
fn nice(most: f64) -> (f64, u32) {
    if most <= 0.0 {
        return (1.0, 2);
    }
    let power = 10_f64.powf(most.log10().floor());
    let steps = [
        (1.0, 2),
        (1.5, 3),
        (2.0, 2),
        (3.0, 3),
        (4.0, 4),
        (5.0, 5),
        (6.0, 3),
        (8.0, 4),
    ];
    let step = steps.iter().find(|(step, _)| step * power >= most * 0.999);
    step.map_or((10.0 * power, 2), |&(step, parts)| (step * power, parts))
}

/// A number on an axis.
pub fn tick(number: f64) -> String {
    if number >= 1000.0 {
        let number = format!("{number:.0}");
        let (front, back) = number.split_at(number.len() - 3);
        format!("{front},{back}")
    } else if number == number.trunc() {
        format!("{number:.0}")
    } else {
        format!("{number}")
    }
}

/// One bar.
#[derive(Clone, Debug)]
pub struct Bar {
    pub name: &'static str,
    pub own: bool,
    /// The runs, or none if the system has no number, and why.
    pub value: Result<Spread, &'static str>,
    /// A mark behind the number, which the text explains.
    pub mark: &'static str,
}

/// Bars from zero, the lowest and highest run as a line across the end.
/// `number` writes a value.
pub fn bars(title: &str, bars: &[Bar], number: impl Fn(f64) -> String) -> Chart {
    const NAMES: f64 = 148.0;
    const ROW: f64 = 30.0;
    const BAR: f64 = 18.0;
    const NUMBERS: f64 = 190.0;
    let mut chart = Chart::new(title);
    chart.text((0.0, 16.0), "title", title);
    let top = 32.0;
    let highest = |bar: &Bar| bar.value.map_or(0.0, |value| value.high);
    let most = bars
        .iter()
        .map(highest)
        .fold(0.0, f64::max)
        .max(f64::MIN_POSITIVE);
    let scale = (WIDTH - NAMES - NUMBERS) / most;
    for (bar, row) in bars.iter().zip(0_u32..) {
        let y = top + f64::from(row) * ROW;
        let middle = y + ROW / 2.0;
        let class = if bar.own { "name own" } else { "name" };
        chart.text((NAMES - 12.0, middle + 5.0), class, bar.name);
        let value = match bar.value {
            Ok(value) => value,
            Err(why) => {
                chart.text((NAMES + 2.0, middle + 5.0), "none", why);
                continue;
            }
        };
        let length = value.middle * scale;
        // Square where it starts, round where it ends.
        let round = length.min(3.0);
        let class = if bar.own { "bar own" } else { "bar" };
        let shown = format!("{}{}", number(value.middle), bar.mark);
        let range = format!("{} to {}", number(value.low), number(value.high));
        let _ = writeln!(
            chart.body,
            "<path class=\"{class}\" d=\"M{NAMES} {:.1}h{:.1}a{round:.1} {round:.1} 0 0 1 {round:.1} {round:.1}v{:.1}a{round:.1} {round:.1} 0 0 1 -{round:.1} {round:.1}h-{:.1}z\"><title>{}: {shown} (runs from {range})</title></path>",
            middle - BAR / 2.0,
            length - round,
            BAR - 2.0 * round,
            length - round,
            bar.name,
        );
        let (low, high) = (NAMES + value.low * scale, NAMES + value.high * scale);
        if high - low > 1.0 {
            chart.line((low, middle), (high, middle), "range");
            chart.line((low, middle - 4.0), (low, middle + 4.0), "range");
            chart.line((high, middle - 4.0), (high, middle + 4.0), "range");
        }
        chart.text(
            (high.max(NAMES + length) + 10.0, middle + 5.0),
            "value",
            &shown,
        );
    }
    let bottom = top + bars.len() as f64 * ROW;
    chart.line((NAMES, top), (NAMES, bottom), "axis");
    chart.height = bottom + 8.0;
    chart
}

/// A line over time or over a rate: its points, and how it looks.
#[derive(Clone, Debug)]
pub struct Line {
    pub class: &'static str,
    pub points: Vec<(f64, f64)>,
    /// What a pointer on it says.
    pub title: String,
}

/// One field of a grid.
#[derive(Clone, Debug, Default)]
pub struct Panel {
    pub lines: Vec<Line>,
}

/// A measure that every row of a grid shows in the same column.
#[derive(Clone, Debug)]
pub struct Measure {
    pub title: &'static str,
    pub unit: &'static str,
    /// Where the scale ends, if not by the numbers.
    pub most: Option<f64>,
}

/// A row of a grid: its name, a line below it, and a panel for each measure.
#[derive(Clone, Debug)]
pub struct Strip {
    pub name: String,
    pub note: String,
    pub panels: Vec<Panel>,
}

/// How a grid is laid out.
#[derive(Clone, Copy, Debug)]
pub struct Grid {
    pub names: f64,
    pub height: f64,
    /// The time that is measured, in seconds.
    pub window: (f64, f64),
}

/// Rows of small line charts, a measure to a column. A column has one scale
/// that begins at zero, and all have the same time.
pub fn strips(title: &str, measures: &[Measure], rows: &[Strip], grid: Grid) -> Chart {
    const GAP: f64 = 42.0;
    const BETWEEN: f64 = 16.0;
    let mut chart = Chart::new(title);
    chart.text((0.0, 16.0), "title", title);
    let top = 66.0;
    let count = measures.len() as f64;
    let wide = (WIDTH - grid.names - GAP * (count - 1.0) - 6.0) / count;
    let points = || {
        let panels = rows.iter().flat_map(|row| &row.panels);
        panels
            .flat_map(|panel| &panel.lines)
            .flat_map(|line| &line.points)
    };
    let last = points().map(|&(x, _)| x).fold(grid.window.1, f64::max);
    for (at, measure) in measures.iter().enumerate() {
        let left = grid.names + at as f64 * (wide + GAP);
        let of_all = rows.iter().filter_map(|row| row.panels.get(at));
        let most = of_all
            .flat_map(|panel| &panel.lines)
            .flat_map(|line| &line.points);
        let most = most.map(|&(_, y)| y).fold(0.0, f64::max);
        let (most, parts) = nice(measure.most.unwrap_or(most));
        chart.text((left, 38.0), "measure", measure.title);
        chart.text((left, 53.0), "unit", measure.unit);
        for (row, strip) in rows.iter().enumerate() {
            let y = top + row as f64 * (grid.height + BETWEEN);
            let base = y + grid.height;
            let across = |x: f64| left + x / last * wide;
            // A second is not measured to the microsecond, so 2 CPUs can come out as 2.01.
            let up = |v: f64| base - v.min(most) / most * grid.height;
            let _ = writeln!(
                chart.body,
                "<path class=\"window\" d=\"M{:.1} {y:.1}H{:.1}V{base:.1}H{:.1}z\"/>",
                across(grid.window.0),
                across(grid.window.1),
                across(grid.window.0),
            );
            for part in 0..=parts {
                let value = most * f64::from(part) / f64::from(parts);
                let class = if part == 0 { "axis" } else { "grid" };
                chart.line((left, up(value)), (left + wide, up(value)), class);
                // A low panel has room for the ends only.
                if part == 0 || part == parts || grid.height > 60.0 {
                    chart.text((left - 5.0, up(value) + 4.0), "tick end", &tick(value));
                }
            }
            for line in strip
                .panels
                .get(at)
                .into_iter()
                .flat_map(|panel| &panel.lines)
            {
                let drawn = line.points.iter().map(|&(x, v)| (across(x), up(v)));
                chart.polyline(line, drawn);
            }
            if row + 1 == rows.len() {
                chart.text((left, base + 16.0), "tick", "0 s");
                chart.text(
                    (left + wide, base + 16.0),
                    "tick end",
                    &format!("{last:.0} s"),
                );
            }
        }
    }
    for (row, strip) in rows.iter().enumerate() {
        let y = top + row as f64 * (grid.height + BETWEEN);
        chart.text((0.0, y + 14.0), "strip", &strip.name);
        chart.text((0.0, y + 30.0), "unit", &strip.note);
    }
    chart.height = top + rows.len() as f64 * (grid.height + BETWEEN) + 12.0;
    chart
}

impl Chart {
    fn polyline(&mut self, line: &Line, points: impl Iterator<Item = (f64, f64)>) {
        let mut path = String::new();
        for (x, y) in points {
            let _ = write!(path, "{x:.1},{y:.1} ");
        }
        let _ = writeln!(
            self.body,
            "<polyline class=\"{}\" points=\"{}\"><title>{}</title></polyline>",
            line.class,
            path.trim_end(),
            escaped(&line.title)
        );
    }
}

/// One of several small charts of latency over the rate.
#[derive(Clone, Debug)]
pub struct Curve {
    pub name: &'static str,
    pub lines: Vec<Line>,
    /// The rate that was too much for it, if one was.
    pub too_much: Option<f64>,
}

/// Small charts side by side, both axes logarithmic and the same for all.
pub fn curves(title: &str, unit: &str, curves: &[Curve], rates: &[u64]) -> Chart {
    const ACROSS: usize = 3;
    const HEIGHT: f64 = 150.0;
    const GAP: f64 = 48.0;
    const LEFT: f64 = 46.0;
    let mut chart = Chart::new(title);
    chart.text((0.0, 16.0), "title", title);
    chart.text((0.0, 34.0), "unit", unit);
    let wide = (WIDTH - LEFT - GAP * (ACROSS as f64 - 1.0) - 6.0) / ACROSS as f64;
    let values = || {
        let lines = curves.iter().flat_map(|curve| &curve.lines);
        lines.flat_map(|line| &line.points).map(|&(_, y)| y)
    };
    let low = values()
        .fold(f64::INFINITY, f64::min)
        .max(0.01)
        .log10()
        .floor();
    let high = values().fold(0.1, f64::max).log10().ceil().max(low + 1.0);
    let (first, last) = (rates.first().copied(), rates.last().copied());
    let first = (first.unwrap_or(1) as f64).log10();
    let last = (last.unwrap_or(10) as f64).log10().max(first + 0.1);
    let top = 70.0;
    for (at, curve) in curves.iter().enumerate() {
        let left = LEFT + (at % ACROSS) as f64 * (wide + GAP);
        let y = top + (at / ACROSS) as f64 * (HEIGHT + 58.0);
        let base = y + HEIGHT;
        let across = |rate: f64| left + (rate.log10() - first) / (last - first) * wide;
        let up = |ms: f64| base - (ms.max(1e-3).log10() - low) / (high - low) * HEIGHT;
        chart.text((left, y - 8.0), "strip", curve.name);
        for power in 0..=(high - low) as i32 {
            let value = 10_f64.powi(low as i32 + power);
            let class = if power == 0 { "axis" } else { "grid" };
            chart.line((left, up(value)), (left + wide, up(value)), class);
            chart.text((left - 5.0, up(value) + 4.0), "tick end", &tick(value));
        }
        for &rate in rates.iter().step_by(3) {
            let is_last = Some(&rate) == rates.last();
            let class = if is_last { "tick end" } else { "tick center" };
            let thousands = format!("{}k", rate / 1000);
            chart.text((across(rate as f64), base + 16.0), class, &thousands);
        }
        if let Some(rate) = curve.too_much {
            chart.line((across(rate), y), (across(rate), base), "limit");
        }
        for line in &curve.lines {
            let drawn: Vec<_> = line
                .points
                .iter()
                .map(|&(r, ms)| (across(r), up(ms)))
                .collect();
            chart.polyline(line, drawn.iter().copied());
            for (x, y) in drawn {
                let _ = writeln!(
                    chart.body,
                    "<circle class=\"{}\" cx=\"{x:.1}\" cy=\"{y:.1}\" r=\"3\"/>",
                    line.class
                );
            }
        }
    }
    let rows = curves.len().div_ceil(ACROSS) as f64;
    chart.height = top + rows * (HEIGHT + 58.0) - 18.0;
    chart
}

/// Milliseconds for a bar.
pub fn ms(number: f64) -> String {
    if number < 0.995 {
        format!("{number:.2} ms")
    } else {
        format!("{} ms", short(number))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_axis_ends_with_a_round_number() {
        assert_eq!(nice(417.0), (500.0, 5));
        assert_eq!(nice(1.96), (2.0, 2));
        assert_eq!(nice(0.0), (1.0, 2));
        assert_eq!(nice(9.0), (10.0, 2));
        assert_eq!(nice(200.0), (200.0, 2));
        assert_eq!([1500.0, 200.0, 0.5].map(tick), ["1,500", "200", "0.5"]);
    }

    #[test]
    fn a_bar_is_as_long_as_its_number() {
        let spread = |low, middle, high| Ok(Spread { low, middle, high });
        let bar = |name, value| Bar {
            name,
            own: name == "Deras",
            value,
            mark: "",
        };
        let chart = bars(
            "Speed",
            &[
                bar("Deras", spread(80.0, 100.0, 100.0)),
                bar("Other", spread(50.0, 50.0, 50.0)),
                bar("Slow", Err("fell behind")),
            ],
            short,
        );
        let text = chart.inline();
        // 482 are the longest, and three of them are round.
        assert!(
            text.contains("h479.0a3.0") && text.contains("h238.0a3.0"),
            "{text}"
        );
        assert_eq!(
            text.matches("class=\"range\"").count(),
            3,
            "one has a range"
        );
        assert!(text.contains(">fell behind<"));
        assert!(chart.file(true).contains(NIGHT) && chart.file(false).contains(DAY));
    }

    #[test]
    fn a_grid_draws_every_line_on_the_scale_of_its_column() {
        let line = |points: &[(f64, f64)]| Line {
            class: "line own",
            points: points.to_vec(),
            title: "a & b".to_owned(),
        };
        let row = |points: &[(f64, f64)]| Strip {
            name: "Deras".to_owned(),
            note: String::new(),
            panels: vec![Panel {
                lines: vec![line(points)],
            }],
        };
        let measures = [Measure {
            title: "Messages",
            unit: "thousand/s",
            most: None,
        }];
        let grid = Grid {
            names: 100.0,
            height: 50.0,
            window: (5.0, 10.0),
        };
        let rows = [row(&[(0.0, 0.0), (10.0, 100.0)]), row(&[(0.0, 50.0)])];
        let text = strips("Runs", &measures, &rows, grid).inline();
        assert!(text.contains("points=\"100.0,116.0 814.0,66.0\""), "{text}");
        assert!(text.contains("points=\"100.0,157.0\""), "half as high");
        assert!(text.contains("a &amp; b"));
    }
}
