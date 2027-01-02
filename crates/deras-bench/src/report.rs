// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Turns results into a page of the documentation and a part of the README, so
//! that neither can say anything the results do not.

use std::fmt::Write as _;
use std::fs;
use std::path::Path;

use crate::results::{HandledOf, Results, Run, median};
use crate::workload::{self, MB, Workload};

/// Runs of one workload under the same conditions.
struct Group<'a> {
    median: &'a Run,
    runs: Vec<&'a Run>,
}

/// The results the site shows, under what it serves.
pub(crate) const PUBLISHED: &str = "benchmarks/0.0.2";
/// The page that shows them.
pub(crate) const PAGE: &str = "site/content/docs/how-it-works/benchmarks.md";

/// Where the README's part begins and ends.
const BEGIN: &str = "<!-- benchmarks: written by `cargo xtask bench publish` -->";
const END: &str = "<!-- benchmarks end -->";

/// Puts the results in `from` where the site of the repository at `root`
/// serves them, and writes its page and the README anew.
pub(crate) fn publish(from: &Path, root: &Path) -> Result<(), String> {
    let results = Results::read(from)?;
    let failed = |path: &Path, e: std::io::Error| format!("cannot use {}: {e}", path.display());
    // All of it first: `from` can be where it goes.
    let mut logs = Vec::new();
    for run in &results.runs {
        let name = format!("{}.hlog", run.name);
        let path = from.join(&name);
        let log = fs::read_to_string(&path).map_err(|e| failed(&path, e))?;
        logs.push((name, whole_window(&log)));
    }
    let to = root.join("site/public").join(PUBLISHED);
    if to.exists() {
        fs::remove_dir_all(&to).map_err(|e| failed(&to, e))?;
    }
    fs::create_dir_all(&to).map_err(|e| failed(&to, e))?;
    results.write(&to)?;
    for (name, log) in logs {
        let path = to.join(name);
        fs::write(&path, log).map_err(|e| failed(&path, e))?;
    }
    let path = root.join(PAGE);
    fs::write(&path, page(&results, &format!("/{PUBLISHED}"))).map_err(|e| failed(&path, e))?;
    let path = root.join("README.md");
    let text = fs::read_to_string(&path).map_err(|e| failed(&path, e))?;
    fs::write(&path, readme(&text, &results)?).map_err(|e| failed(&path, e))
}

/// A histogram log with only the histograms of the whole window. Those of
/// each second would take thirty times as much, and `results.json` has their
/// percentiles.
fn whole_window(log: &str) -> String {
    let second = |line: &&str| line.starts_with("Tag=ack,") || line.starts_with("Tag=end-to-end,");
    let kept = log.lines().filter(|line| !second(line));
    kept.flat_map(|line| [line, "\n"]).collect()
}

/// `readme` with its part on benchmarks written anew.
pub(crate) fn readme(readme: &str, results: &Results) -> Result<String, String> {
    let parts = readme.split_once(BEGIN);
    let parts = parts.and_then(|(before, rest)| Some((before, rest.split_once(END)?.1)));
    let (before, after) = parts.ok_or("the README has no part for benchmarks")?;
    let mut out = format!("{before}{BEGIN}\n\n");
    let _ = write!(
        out,
        "One node with {} CPUs, every message synced to disk before it is acknowledged:\n\n\
         | Workload | Load it kept up with | Ack p50 | Ack p99 | Produce to consume p99 | Node CPUs | Peak memory |\n\
         |---|---|---|---|---|---|---|\n",
        count(&results.node_cpus),
    );
    for (workload, group) in best(results) {
        let run = group.median;
        let _ = writeln!(
            out,
            "| {}: {} | {} | {} ms | {} ms | {} ms | {:.1} | {} MiB |",
            workload.id,
            subject(workload),
            speed(run),
            ms(run.ack.p50),
            ms(run.ack.p99),
            ms(run.end_to_end.p99),
            run.node_cpus_busy,
            run.peak_rss_kib / 1024,
        );
    }
    if let Some((run, handled)) = scheduled(results) {
        let _ = writeln!(
            out,
            "\n{} messages scheduled over {}: half came within {} ms of their time and 99% within {} ms, {}.",
            grouped(run.due),
            span(run),
            ms(run.end_to_end.p50),
            ms(run.end_to_end.p99),
            faults(handled),
        );
    }
    let machine = &results.machine;
    let _ = write!(
        out,
        "\nMeasured on {} at commit `{}`: {}, {} GiB of memory, Linux {}, with the load on {} more CPUs of the same machine.",
        day(results),
        short(&results.commit),
        machine.cpu,
        machine.memory_mib.div_ceil(1024),
        machine.kernel,
        count(&results.load_cpus),
    );
    if let Some(note) = &results.note {
        let _ = write!(out, " {note}");
    }
    let _ = write!(out, "\n\n{END}{after}");
    Ok(out)
}

/// What the records of a workload are.
fn subject(workload: Workload) -> String {
    let size = match workload.value_bytes {
        1024 => "1 KiB".to_owned(),
        bytes => format!("{bytes} byte"),
    };
    format!("{size} messages, {}", workload.title.to_lowercase())
}

/// How fast a run was, in the unit that says most.
fn speed(run: &Run) -> String {
    if run.handled.is_some() {
        return format!("{:.1} thousand/s", run.consumed_rate / 1e3);
    }
    let rate = run.target_rate.map_or_else(
        || run.megabytes(),
        |rate| bytes(rate * run.value_bytes as u64),
    );
    if run.value_bytes < 1000 {
        format!("{rate:.0} MB/s, {:.1} million/s", run.acked_rate / 1e6)
    } else {
        format!("{rate:.0} MB/s")
    }
}

/// The same in as few words as fit beside a line of the figure.
fn short_speed(run: &Run) -> String {
    let speed = speed(run);
    match speed.split_once(", ") {
        Some((_, records)) => records.to_owned(),
        None => speed,
    }
}

/// Bytes as megabytes.
#[expect(clippy::cast_precision_loss, reason = "a rate is far from 2^52")]
fn bytes(bytes: u64) -> f64 {
    bytes as f64 / MB as f64
}

/// The groups to show first: what each workload kept up with on the default
/// driver, without anything out of the ordinary.
fn best(results: &Results) -> Vec<(Workload, Group<'_>)> {
    let mut best = Vec::new();
    for workload in workload::ALL {
        let plain = shown(results, workload).into_iter().filter(|group| {
            let run = group.median;
            run.driver == "auto"
                && run.retention_bytes.is_none()
                && run.target_rate.is_some()
                && group.runs.iter().all(|run| run.kept_up)
        });
        match workload.rates {
            workload::Rates::Fixed(_) => best.extend(plain.map(|group| (workload, group))),
            workload::Rates::Highest => {
                let fastest = plain.max_by_key(|group| group.median.target_rate);
                best.extend(fastest.map(|group| (workload, group)));
            }
            // It has no rate to keep up with, and a line of its own.
            workload::Rates::Later(_) => {}
        }
    }
    best
}

fn day(results: &Results) -> &str {
    results.started.get(..10).unwrap_or(&results.started)
}

/// How many CPUs a list such as `0-1,4` names.
fn count(cpus: &str) -> usize {
    cpus.split(',')
        .filter_map(|part| {
            let (from, to) = part.split_once('-').unwrap_or((part, part));
            let (from, to): (usize, usize) = (from.trim().parse().ok()?, to.trim().parse().ok()?);
            Some(to.saturating_sub(from) + 1)
        })
        .sum()
}

/// The page, in Markdown. `files` is where the site serves the files that
/// `deras-bench run` wrote.
pub(crate) fn page(results: &Results, files: &str) -> String {
    let mut out = String::new();
    let _ = write!(
        out,
        "+++\n\
         title = \"Benchmark results\"\n\
         description = \"What one Deras node did under load, on which machine, and every number behind it.\"\n\
         weight = 13\n\
         +++\n\n\
         <!-- Written by `cargo xtask bench publish`. Run it again instead of editing. -->\n\n\
         Measured on {} with Deras {} at commit `{}`.",
        day(results),
        results.version,
        short(&results.commit),
    );
    if let Some(note) = &results.note {
        let _ = write!(out, " {note}");
    }
    out.push_str(
        "\n\nEach record is timed from the moment it was due to be sent, so a pause of the node \
         counts for every record it held up. Every acknowledged record was synced to the disk first. \
         MB/s counts the values of the records, and nothing is compressed. \
         Where a load goes as fast as it can, producers do not wait for consumers. Those fall behind, and \
         the node holds what they have yet to read, up to the limit of its caches.\n",
    );
    figure(&mut out, results);
    for workload in workload::ALL {
        section(&mut out, workload, results);
    }
    machine(&mut out, results);
    out.push_str(LIMITS);
    let _ = write!(
        out,
        "\n## Every number\n\n\
         - [results.json]({files}/results.json): each run second by second, the machine, and every option of the node.\n"
    );
    let histograms: Vec<String> = workload::ALL
        .into_iter()
        .flat_map(|workload| shown(results, workload))
        .flat_map(|group| group.runs)
        .map(|run| format!("[{0}]({files}/{0}.hlog)", run.name))
        .collect();
    let _ = writeln!(
        out,
        "- Latency histograms of each run in the tables, over the time it was measured: {}. Those of \
         the tries on the way to the highest rate are beside them, under their names in `results.json`.",
        histograms.join(", ")
    );
    out.push_str(
        "\nThe histograms are `HdrHistogram` interval logs, which its log analyzer and other tools read.\n\n\
         ## Run it yourself\n\n\
         ```sh\n\
         cargo xtask bench run --data-root /path/on/the/disk/to/measure\n\
         ```\n\n\
         This builds the node and the load, gives each half of the CPUs, and takes about an hour with the \
         default `laptop` profile. `cargo xtask bench run --help` lists the options.\n",
    );
    out
}

/// The run of scheduled messages, if there is one.
fn scheduled(results: &Results) -> Option<(&Run, &HandledOf)> {
    let later = |w: &Workload| matches!(w.rates, workload::Rates::Later(_));
    let workload = workload::ALL.into_iter().find(later)?;
    let mut runs = results
        .runs
        .iter()
        .filter(|run| run.workload == workload.id);
    let run = runs.next()?;
    Some((run, run.handled.as_ref()?))
}

/// The time the messages of `run` were spread over.
fn span(run: &Run) -> String {
    let seconds = run.due / run.target_rate.unwrap_or(1).max(1);
    match seconds.div_ceil(60) {
        58..=62 => "an hour".to_owned(),
        minutes => format!("{minutes} minutes"),
    }
}

/// `number` with a comma after each thousand.
fn grouped(number: u64) -> String {
    let digits = number.to_string();
    let mut out = String::new();
    for (at, digit) in digits.chars().enumerate() {
        if at > 0 && (digits.len() - at).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

/// What went wrong with the messages of a queue, which is nothing.
fn faults(handled: &HandledOf) -> String {
    if handled.is_right() {
        return "none came early, twice, or never".to_owned();
    }
    format!(
        "{} came early, {} twice, and {} never",
        grouped(handled.early),
        grouped(handled.twice),
        grouped(handled.lost + handled.handed_back.saturating_sub(handled.again)),
    )
}

/// The section of a workload with a queue.
fn queue_section(out: &mut String, workload: Workload, results: &Results) {
    if matches!(workload.rates, workload::Rates::Later(_)) {
        if let Some((run, handled)) = scheduled(results) {
            later_section(out, workload, run, handled);
        }
        return;
    }
    let groups = shown(results, workload);
    let Some(job) = workload.job.filter(|_| !groups.is_empty()) else {
        return;
    };
    let _ = write!(
        out,
        "\n## {}: {}\n\n\
         A queue of {} partitions, {} producers, and {} workers with a connection each. A worker takes {} ms \
         for a message of {} bytes and acknowledges it by itself; one message in {} it hands back the first \
         time, to come again after {} s. The rate is the highest the workers kept up with.\n\n\
         | Load | Published p50 | p99 | At a worker p50 | p99 | Settled p50 | p99 | Came again, late by p50 | p99 | Node CPUs | Peak memory |\n\
         | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n",
        workload.id,
        workload.title.to_lowercase(),
        workload.partitions,
        workload.producers,
        workload.consumers,
        job.takes.as_millis(),
        workload.value_bytes,
        job.hands_back,
        job.comes_again.as_secs(),
    );
    let mut verdicts: Vec<&HandledOf> = Vec::new();
    for Group { median: run, runs } in &groups {
        let Some(handled) = &run.handled else {
            continue;
        };
        let timed = run.target_rate.is_some() && runs.iter().all(|run| run.kept_up);
        let latency = |us: f64| if timed { ms(us) } else { String::new() };
        let _ = writeln!(
            out,
            "| {}{} | {} | {} | {} | {} | {} | {} | {} | {} | {:.2} | {} MiB |",
            speed(run),
            if timed { "" } else { ", as fast as it goes" },
            latency(run.ack.p50),
            latency(run.ack.p99),
            latency(run.end_to_end.p50),
            latency(run.end_to_end.p99),
            ms(handled.settled.p50),
            ms(handled.settled.p99),
            ms(handled.late.p50),
            ms(handled.late.p99),
            run.node_cpus_busy,
            run.peak_rss_kib / 1024,
        );
        verdicts.extend(runs.iter().filter_map(|run| run.handled.as_ref()));
    }
    let right = verdicts.iter().filter(|handled| handled.is_right()).count();
    let _ = write!(
        out,
        "\nMilliseconds, of the run with the middle p99. Settled is from the acknowledgement of a worker to \
         the word that the node has it on disk. "
    );
    if right == verdicts.len() {
        out.push_str(
            "In every run each message was delivered once, and those handed back once more, not before their time.\n",
        );
    } else {
        for handled in verdicts.iter().filter(|handled| !handled.is_right()) {
            let _ = write!(out, "In one run {}. ", faults(handled));
        }
        out.push('\n');
    }
}

fn later_section(out: &mut String, workload: Workload, run: &Run, handled: &HandledOf) {
    let _ = write!(
        out,
        "\n## {}: {}\n\n\
         {} messages of {} bytes, all published before the first is due, and each due at a time of its own \
         over {}. {} workers wait for them.\n\n\
         | How late p50 | p90 | p99 | p99.9 | Most | Node CPUs | Peak memory |\n\
         | --- | --- | --- | --- | --- | --- | --- |\n\
         | {} | {} | {} | {} | {} | {:.3} | {} MiB |\n\n\
         Milliseconds, from the time a message was due to when a worker had it: {}.\n",
        workload.id,
        workload.title.to_lowercase(),
        grouped(run.due),
        run.value_bytes,
        span(run),
        run.consumers,
        ms(run.end_to_end.p50),
        ms(run.end_to_end.p90),
        ms(run.end_to_end.p99),
        ms(run.end_to_end.p999),
        ms(run.end_to_end.max),
        run.node_cpus_busy,
        run.peak_rss_kib / 1024,
        faults(handled),
    );
}

fn section(out: &mut String, workload: Workload, results: &Results) {
    if workload.job.is_some() {
        queue_section(out, workload, results);
        return;
    }
    let groups = shown(results, workload);
    if groups.is_empty() {
        return;
    }
    let _ = write!(
        out,
        "\n## {}: {}\n\n\
         Records of {} bytes, {} partitions, {} producers and {} consumers",
        workload.id,
        workload.title.to_lowercase(),
        workload.value_bytes,
        workload.partitions,
        workload.producers,
        workload.consumers,
    );
    out.push_str(match workload.rates {
        workload::Rates::Highest => ". The rate is the highest the consumers kept up with.\n\n",
        workload::Rates::Fixed(_) | workload::Rates::Later(_) => ", at fixed rates.\n\n",
    });
    out.push_str(
        "| Load | Driver | Ack p50 | p99 | p99.9 | p99.99 | Consumed p99 | Node CPUs | Peak memory | Written per byte |\n\
         | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n",
    );
    for Group { median: run, runs } in &groups {
        let behind = runs.iter().filter(|run| !run.kept_up).count();
        let mut load = speed(run);
        if run.target_rate.is_none() {
            load.push_str(", as fast as it goes");
        }
        if let Some(bytes) = run.retention_bytes {
            let _ = write!(load, ", keeping {} MiB per partition", bytes >> 20);
        }
        if behind == runs.len() {
            load.push_str(", more than it takes");
        } else if behind > 0 {
            let _ = write!(load, ", where {behind} of {} runs fell behind", runs.len());
        }
        // Without a rate, records are due when the node has room for them,
        // and past what it takes they wait longer and longer: neither says
        // how long a record takes.
        let timed = run.target_rate.is_some() && behind < runs.len();
        let latency = |us: f64| if timed { ms(us) } else { String::new() };
        let p99 = runs.iter().map(|run| run.ack.p99);
        let (low, high) = (
            p99.clone().fold(f64::INFINITY, f64::min),
            p99.fold(0.0, f64::max),
        );
        let range = if runs.len() > 1 && timed {
            format!(" ({} to {})", ms(low), ms(high))
        } else {
            String::new()
        };
        let _ = writeln!(
            out,
            "| {load} | {} | {} | {}{range} | {} | {} | {} | {:.2} | {} MiB | {:.2} |",
            driver(&run.driver),
            latency(run.ack.p50),
            latency(run.ack.p99),
            latency(run.ack.p999),
            latency(run.ack.p9999),
            latency(run.end_to_end.p99),
            run.node_cpus_busy,
            run.peak_rss_kib / 1024,
            run.write_amplification,
        );
    }
    let most = groups.iter().map(|group| group.runs.len()).max();
    if let Some(most) = most.filter(|most| *most > 1) {
        let _ = write!(
            out,
            "\nMilliseconds, of the run with the middle p99 of {most}, with the lowest and highest p99.\n"
        );
    } else {
        out.push_str("\nLatencies in milliseconds.\n");
    }
}

/// The groups of `workload` that say something to a reader.
fn shown(results: &Results, workload: Workload) -> Vec<Group<'_>> {
    let mut groups = groups(results, workload);
    if matches!(workload.rates, workload::Rates::Highest) {
        // The tries on the way to the highest rate are in the results only.
        let holds = |group: &Group<'_>| group.runs.iter().all(|run| run.kept_up);
        if groups
            .iter()
            .any(|group| group.median.target_rate.is_some() && holds(group))
        {
            groups.retain(holds);
        }
    }
    groups
}

/// The runs of `workload` by what they were put under, in the order they
/// were made.
fn groups(results: &Results, workload: Workload) -> Vec<Group<'_>> {
    let mut groups: Vec<Vec<&Run>> = Vec::new();
    for run in results
        .runs
        .iter()
        .filter(|run| run.workload == workload.id)
    {
        let same = groups.iter_mut().find(|group| {
            let first = group[0];
            first.target_rate == run.target_rate
                && first.driver == run.driver
                && first.retention_bytes == run.retention_bytes
        });
        match same {
            Some(group) => group.push(run),
            None => groups.push(vec![run]),
        }
    }
    groups
        .into_iter()
        .filter_map(|runs| median(&runs).map(|median| Group { median, runs }))
        .collect()
}

/// What nobody should read into the numbers.
const LIMITS: &str = "\n## What these numbers do not say\n\n\
    - **The load runs on the same machine as the node,** on CPUs of its own but with one memory and \
    one kernel between them, and nothing crosses a network.\n\
    - **One node, one copy.** Replication, which arrives with M4, adds a round trip and a second sync.\n\
    - **No TLS and no compression.** The first arrives with M5; the second is the producer's work and makes \
    the disk's lighter.\n\
    - **Minutes, not days.** Every run starts on an empty node, so nothing here shows what a full disk or \
    a week of retention does.\n\
    - **Nothing about other brokers.** [Compared with other brokers](@/docs/how-it-works/comparison.md) has \
    those, on this machine and under a load of its own.\n";

/// One line of the figure: what each run is, and its latency at 50, 90, 99,
/// 99.9 and 99.99 percent, in milliseconds.
struct Line {
    workload: &'static str,
    name: String,
    points: [f64; 5],
}

/// The size of the figure, and the part of it the lines are in.
const SIZE: (f64, f64) = (760.0, 360.0);
const LEFT: f64 = 64.0;
const RIGHT: f64 = 588.0;
const TOP: f64 = 20.0;
const BOTTOM: f64 = 316.0;
/// How far apart the names at the ends of the lines have to be.
const APART: f64 = 20.0;
/// Where each percentile is: equal steps for equal factors of what is left.
const PERCENTILES: [(&str, f64); 5] = [
    ("50%", 0.301),
    ("90%", 1.0),
    ("99%", 2.0),
    ("99.9%", 3.0),
    ("99.99%", 4.0),
];

/// Draws how long acknowledgements took.
fn figure(out: &mut String, results: &Results) {
    let lines: Vec<Line> = best(results)
        .into_iter()
        .map(|(workload, group)| {
            let ack = &group.median.ack;
            Line {
                workload: workload.id,
                name: format!("{}, {}", workload.id, short_speed(group.median)),
                points: [ack.p50, ack.p90, ack.p99, ack.p999, ack.p9999].map(|us| us / 1000.0),
            }
        })
        .collect();
    let all = lines.iter().flat_map(|line| line.points);
    let (low, high) = all.fold((f64::INFINITY, 0.0_f64), |(low, high), ms| {
        (low.min(ms), high.max(ms))
    });
    if lines.is_empty() || low <= 0.0 {
        return;
    }
    let (floor, ceiling) = (low.log10().floor(), high.log10().ceil());
    let y = |ms: f64| BOTTOM - (ms.log10() - floor) / (ceiling - floor) * (BOTTOM - TOP);
    let x = |nines: f64| {
        let (first, last) = (PERCENTILES[0].1, PERCENTILES[4].1);
        LEFT + (nines - first) / (last - first) * (RIGHT - LEFT)
    };
    let _ = write!(
        out,
        "\n<figure class=\"bench-figure\">\n\
         <figcaption>How long until a message is acknowledged, by the share of messages that took no longer</figcaption>\n\
         <div tabindex=\"0\" role=\"region\" aria-label=\"Chart of acknowledgement latency\">\n\
         <svg viewBox=\"0 0 {} {}\" role=\"img\" aria-label=\"Acknowledgement latency by percentile; the tables below have the numbers\">\n",
        SIZE.0, SIZE.1,
    );
    let mut decade = floor;
    while decade <= ceiling {
        let ms = 10_f64.powf(decade);
        let at = y(ms);
        let _ = writeln!(
            out,
            "<line class=\"bench-grid\" x1=\"{LEFT}\" x2=\"{RIGHT}\" y1=\"{at:.1}\" y2=\"{at:.1}\"/>\
             <text class=\"bench-axis\" x=\"{}\" y=\"{:.1}\" text-anchor=\"end\">{}</text>",
            LEFT - 10.0,
            at + 4.0,
            if ms < 1000.0 {
                format!("{ms} ms")
            } else {
                format!("{} s", ms / 1000.0)
            },
        );
        decade += 1.0;
    }
    for (label, nines) in PERCENTILES {
        let _ = writeln!(
            out,
            "<text class=\"bench-axis\" x=\"{:.1}\" y=\"{}\" text-anchor=\"middle\">{label}</text>",
            x(nines),
            BOTTOM + 26.0,
        );
    }
    let ends: Vec<f64> = lines.iter().map(|line| y(line.points[4])).collect();
    let names = spread(&ends);
    let (mut before, mut rate) = ("", 1);
    for (line, name) in lines.iter().zip(names) {
        let points: Vec<String> = line
            .points
            .iter()
            .zip(PERCENTILES)
            .map(|(&ms, (_, nines))| format!("{:.1},{:.1}", x(nines), y(ms)))
            .collect();
        // The rates of a workload go up, each with a dash of its own.
        rate = if line.workload == before { rate + 1 } else { 1 };
        before = line.workload;
        let _ = writeln!(
            out,
            "<g class=\"bench-series bench-{} bench-rate-{rate}\"><polyline points=\"{}\"/>",
            line.workload.to_lowercase(),
            points.join(" ")
        );
        for (point, took) in points.iter().zip(line.points) {
            let (cx, cy) = point.split_once(',').unwrap_or_default();
            let _ = writeln!(
                out,
                "<circle cx=\"{cx}\" cy=\"{cy}\" r=\"4\"><title>{}: {} ms</title></circle>",
                line.name,
                ms(took * 1000.0),
            );
        }
        let _ = writeln!(
            out,
            "<text x=\"{}\" y=\"{:.1}\">{}</text></g>",
            RIGHT + 14.0,
            name + 4.0,
            line.name
        );
    }
    out.push_str("</svg>\n</div>\n</figure>\n");
}

/// Moves the names at `ends` apart until none covers another, without
/// changing their order.
fn spread(ends: &[f64]) -> Vec<f64> {
    let mut order: Vec<usize> = (0..ends.len()).collect();
    order.sort_by(|&a, &b| ends[a].total_cmp(&ends[b]));
    let mut at = ends.to_vec();
    // From the bottom up, then back down from the top edge.
    let mut below = BOTTOM + APART;
    for &index in order.iter().rev() {
        at[index] = at[index].min(below - APART);
        below = at[index];
    }
    let mut above = TOP - APART;
    for &index in &order {
        at[index] = at[index].max(above + APART);
        above = at[index];
    }
    at
}

fn machine(out: &mut String, results: &Results) {
    let machine = &results.machine;
    out.push_str("\n## Machine\n\n| | |\n| --- | --- |\n");
    let mut row = |what: &str, value: String| {
        let _ = writeln!(out, "| {what} | {value} |");
    };
    row("CPU", machine.cpu.clone());
    row(
        "CPUs",
        format!(
            "{} for the node, {} for the load",
            results.node_cpus, results.load_cpus
        ),
    );
    row("Memory", format!("{} MiB", machine.memory_mib));
    row("Kernel", format!("Linux {}", machine.kernel));
    row("File system", format!("`{}`", machine.filesystem));
    if let Some(disk) = &machine.disk {
        row(
            "Disk alone",
            format!(
                "{}: writes {} MB/s in sequence, and syncs a block in {} µs",
                disk.name,
                disk.write_bytes_per_second / MB,
                disk.sync_us
            ),
        );
    }
    if let Some(limit) = results.memory_limit_mib() {
        row(
            "Caches and buffers of the node",
            format!("up to {limit} MiB"),
        );
    }
    row(
        "Each run",
        format!(
            "{} s of load, then {} s measured, on a node with no data",
            results.warm_up_s, results.window_s
        ),
    );
}

/// Microseconds as milliseconds, to two digits that matter.
fn ms(us: f64) -> String {
    let ms = us / 1000.0;
    let digits = match ms {
        ..1.0 => 2,
        ..10.0 => 1,
        _ => 0,
    };
    format!("{ms:.digits$}")
}

fn driver(name: &str) -> &str {
    match name {
        "auto" => "io_uring",
        name => name,
    }
}

fn short(commit: &str) -> &str {
    commit.get(..12).unwrap_or(commit)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn milliseconds_keep_two_digits_that_matter() {
        assert_eq!(ms(420.0), "0.42");
        assert_eq!(ms(4_250.0), "4.2");
        assert_eq!(ms(51_250.0), "51");
    }

    #[test]
    fn names_at_the_ends_of_lines_keep_apart_and_in_order() {
        assert_eq!(spread(&[100.0, 200.0]), [100.0, 200.0]);
        let close = spread(&[210.0, 200.0, 205.0]);
        assert!(close[1] + APART <= close[2] && close[2] + APART <= close[0]);
        let low = spread(&[BOTTOM, BOTTOM - 1.0]);
        assert_eq!(low, [BOTTOM, BOTTOM - APART]);
        let high = spread(&[TOP, TOP + 1.0]);
        assert_eq!(high, [TOP, TOP + APART]);
    }

    #[test]
    fn only_the_histograms_of_the_window_are_published() {
        let log = "#comment\nTag=ack,0,1,2,X\nTag=end-to-end,0,1,2,X\nTag=ack-window,0,9,2,Y\n";
        assert_eq!(whole_window(log), "#comment\nTag=ack-window,0,9,2,Y\n");
    }

    #[test]
    fn a_list_of_cpus_is_counted() {
        assert_eq!(count("0-1"), 2);
        assert_eq!(count("3"), 1);
        assert_eq!(count("0-1,4, 6-9"), 7);
    }

    /// The page and the README say what the published results say.
    #[test]
    fn what_is_published_matches_its_results() -> Result<(), String> {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let results = Results::read(&root.join("site/public").join(PUBLISHED))?;
        let read = |path: &str| fs::read_to_string(root.join(path)).map_err(|e| e.to_string());
        let hint = "run `cargo xtask bench publish site/public/benchmarks/0.0.2`";
        assert_eq!(
            read(PAGE)?,
            page(&results, &format!("/{PUBLISHED}")),
            "{hint}"
        );
        let text = read("README.md")?;
        assert_eq!(text, readme(&text, &results)?, "{hint}");
        Ok(())
    }

    #[test]
    fn a_commit_is_shown_short() {
        assert_eq!(short("0123456789abcdef"), "0123456789ab");
        assert_eq!(short("unknown"), "unknown");
    }
}
