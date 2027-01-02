// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Turns results into a page of the documentation and a part of the README,
//! so that neither can say anything the results do not.

use std::fmt::Write as _;
use std::fs;
use std::path::Path;

use crate::chart::{self, Chart};
use crate::figures::{Scene, per_cpu, picture, show};
use crate::load::GENTLE_BYTES;
use crate::plan::{
    CONSUMERS, GENTLY, Id, Mode, PARTITIONS, PRODUCERS, SETTLE, SETUPS, SPRINT, Setup,
};
use crate::rest;
use crate::results::{Results, Run};

/// The page, and what the site serves beside it.
const PAGE: &str = "site/content/docs/how-it-works/comparison.md";
const PUBLISHED: &str = "benchmarks/comparison";
/// Where the README's part begins and ends.
const BEGIN: &str = "<!-- comparison: written by `cargo xtask compare publish` -->";
const END: &str = "<!-- comparison end -->";
const LINK: &str = "https://deras.aprian1337.dev/docs/how-it-works/comparison/";

/// The load that uses more than this share of its CPUs may be what limited a
/// run.
pub const BUSY: f64 = 0.9;
/// Marks throughput that the load may have limited.
const MARK: &str = " †";

pub fn publish(from: &Path, root: &Path) -> Result<(), String> {
    let results = Results::read(from)?;
    let failed = |path: &Path, e: std::io::Error| format!("cannot use {}: {e}", path.display());
    serve(&results, from, &root.join("site/public").join(PUBLISHED))?;
    let path = root.join(PAGE);
    let files = root.join("site/public").join(PUBLISHED);
    fs::write(&path, page(&results, &files)?).map_err(|e| failed(&path, e))?;
    let pictures = pictures(&results, &files)?;
    let path = root.join("README.md");
    let text = fs::read_to_string(&path).map_err(|e| failed(&path, e))?;
    fs::write(&path, readme(&text, &results, &pictures)?).map_err(|e| failed(&path, e))
}

/// Puts `results`, which are in `from`, and their histograms into `files`,
/// and nothing else.
pub fn serve(results: &Results, from: &Path, files: &Path) -> Result<(), String> {
    let failed = |path: &Path, e: std::io::Error| format!("cannot use {}: {e}", path.display());
    fs::create_dir_all(files).map_err(|e| failed(files, e))?;
    // All of it first: `from` can be where it goes.
    let mut logs = Vec::new();
    for run in &results.runs {
        let path = from.join(run.log());
        logs.push((run.log(), fs::read(&path).map_err(|e| failed(&path, e))?));
    }
    for which in results.all() {
        let path = from.join(which.seconds());
        let seconds = fs::read(&path).map_err(|e| failed(&path, e))?;
        logs.push((which.seconds(), seconds));
    }
    fs::remove_dir_all(files)
        .and_then(|()| fs::create_dir_all(files))
        .map_err(|e| failed(files, e))?;
    for (name, log) in logs {
        let path = files.join(name);
        fs::write(&path, log).map_err(|e| failed(&path, e))?;
    }
    results.write(files)
}

/// One number over the runs: the middle one, the lowest and the highest.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Spread {
    pub low: f64,
    pub middle: f64,
    pub high: f64,
}

impl Spread {
    pub fn of(runs: &[&Run], number: impl Fn(&Run) -> f64) -> Option<Self> {
        Self::of_numbers(runs.iter().map(|run| number(run)).collect())
    }

    pub fn of_numbers(mut numbers: Vec<f64>) -> Option<Self> {
        numbers.sort_by(f64::total_cmp);
        Some(Self {
            low: *numbers.first()?,
            middle: *numbers.get((numbers.len() - 1) / 2)?,
            high: *numbers.last()?,
        })
    }

    /// The middle one with its unit, and the others in brackets without.
    pub fn show(self, number: impl Fn(f64) -> String, unit: &str) -> String {
        let (low, middle, high) = (number(self.low), number(self.middle), number(self.high));
        if low == high {
            format!("{middle} {unit}")
        } else {
            format!("{middle} {unit} ({low} to {high})")
        }
    }
}

/// What the runs of one system in one mode say.
struct Row {
    id: Id,
    large: Option<Spread>,
    small: Option<Spread>,
    ack_p50: Option<Spread>,
    ack_p99: Option<Spread>,
    read_p50: Option<Spread>,
    read_p99: Option<Spread>,
    cpus: Option<Spread>,
    memory: Option<Spread>,
    /// Whether the load may have limited the throughput with large and with
    /// small messages.
    limited: [bool; 2],
    lost: [Option<Spread>; 3],
}

fn row(results: &Results, setup: &Setup) -> Row {
    let of = |workload: &str| -> Vec<&Run> {
        let same = |run: &&Run| {
            (run.which.system, run.which.mode) == (setup.id, setup.mode)
                && run.which.workload == workload
        };
        results.runs.iter().filter(same).collect()
    };
    let (large, small, paced) = (of("throughput-1k"), of("throughput-100b"), of("latency-1k"));
    // A run that fell behind has no latency to speak of.
    let kept_up = |run: &&&Run| run.kept_up();
    let timed: Vec<&Run> = paced.iter().filter(kept_up).copied().collect();
    let timed = if timed.len() == paced.len() {
        timed
    } else {
        Vec::new()
    };
    Row {
        id: setup.id,
        large: Spread::of(&large, Run::megabytes),
        small: Spread::of(&small, |run| run.consumed_rate),
        ack_p50: Spread::of(&timed, |run| run.ack.p50),
        ack_p99: Spread::of(&timed, |run| run.ack.p99),
        read_p50: Spread::of(&timed, |run| run.end_to_end.p50),
        read_p99: Spread::of(&timed, |run| run.end_to_end.p99),
        cpus: Spread::of(&paced, |run| run.server_cpus),
        memory: Spread::of(&large, |run| run.memory_mib as f64),
        limited: [&large, &small].map(|runs| {
            let busy = Spread::of(runs, |run| run.load_cpus);
            busy.is_some_and(|busy| busy.middle > cpus(&results.load_cpus) * BUSY)
        }),
        lost: [&large, &small, &paced].map(|runs| Spread::of(runs, |run| run.lost() * 100.0)),
    }
}

/// How many CPUs a list such as `2,3` names.
pub fn cpus(list: &str) -> f64 {
    list.split(',').count().max(1) as f64
}

/// The systems of a mode, the fastest with 1 KiB first.
fn rows(results: &Results, mode: Mode) -> Vec<Row> {
    let of_mode = SETUPS.iter().filter(|setup| setup.mode == mode);
    let mut rows: Vec<_> = of_mode.map(|setup| row(results, setup)).collect();
    rows.retain(|row| row.large.is_some());
    let speed = |row: &Row| row.large.map_or(0.0, |large| large.middle);
    rows.sort_by(|a, b| speed(b).total_cmp(&speed(a)));
    rows
}

/// A number with the digits that say something.
pub fn short(number: f64) -> String {
    if number < 9.95 {
        format!("{number:.1}")
    } else {
        format!("{number:.0}")
    }
}

fn thousands(records: f64) -> String {
    if records >= 999_500.0 {
        format!("{:.2} million", records / 1e6)
    } else {
        format!("{:.0} thousand", records / 1e3)
    }
}

pub fn shown(spread: Option<Spread>, unit: &str) -> String {
    spread.map_or_else(
        || "fell behind".to_owned(),
        |spread| spread.show(short, unit),
    )
}

/// Messages per second, in millions if the middle run had one.
fn rate(spread: Option<Spread>) -> String {
    let Some(spread) = spread else {
        return "fell behind".to_owned();
    };
    if spread.middle >= 999_500.0 {
        spread.show(|records| format!("{:.2}", records / 1e6), "million/s")
    } else {
        spread.show(|records| format!("{:.0}", records / 1e3), "thousand/s")
    }
}

pub fn middle(spread: Option<Spread>, number: impl Fn(f64) -> String) -> String {
    spread.map_or_else(|| "fell behind".to_owned(), |spread| number(spread.middle))
}

const SINGLE: &str = "Every system ran as a single node without replicas. Most of them are made to run as a \
    cluster that keeps three copies, and these numbers do not show how they do there.";

pub const DERAS_MEMORY: &str = "**Deras** writes past the page cache and holds the newest messages itself: what its \
    consumers [have yet to read](@/docs/how-it-works/storage.md), and 64 MiB for each shard in any case. So its memory \
    climbs while consumers fall behind, as they do when producers send all they can, and is flat while they keep up. \
    It is at most a quarter of what the server gets (`storage.cache_bytes`).";

const LIMITED: &str =
    "† The producers and consumers used all of their CPUs, so the server can do more than this.";

fn table(out: &mut String, results: &Results, rows: &[Row]) {
    out.push_str(
        "| System | 1 KiB messages | 100 byte messages | Measured |\n| --- | --- | --- | --- |\n",
    );
    for row in rows {
        let _ = writeln!(
            out,
            "| {} | {} | {} | {} |",
            row.id.name(),
            shown(row.large, "MB/s") + mark(row.limited[0]),
            rate(row.small) + mark(row.limited[1]),
            results.measured(row.id),
        );
    }
    if rows.iter().any(|row| row.limited.contains(&true)) {
        let _ = write!(out, "\n{LIMITED}\n");
    }
}

/// Latency and what the server took.
fn cost(out: &mut String, rows: &[Row]) {
    out.push_str(
        "\nAt 10,000 messages a second, and the memory after the throughput run:\n\n\
         | System | Ack p50 | Ack p99 | Read p50 | Read p99 | CPUs | Memory |\n\
         | --- | --- | --- | --- | --- | --- | --- |\n",
    );
    for row in rows {
        let _ = writeln!(
            out,
            "| {} | {} | {} | {} | {} | {} | {} MiB |",
            row.id.name(),
            middle(row.ack_p50, |ms| format!("{} ms", short(ms))),
            shown(row.ack_p99, "ms"),
            middle(row.read_p50, |ms| format!("{} ms", short(ms))),
            shown(row.read_p99, "ms"),
            middle(row.cpus, |cpus| format!("{cpus:.2}")),
            middle(row.memory, |mib| format!("{mib:.0}")),
        );
    }
}

pub fn mark(limited: bool) -> &'static str {
    if limited { MARK } else { "" }
}

/// Where another system did better than Deras, so that nobody has to look
/// for it.
fn behind(rows: &[Row]) -> Vec<String> {
    type Number = fn(&Row) -> Option<Spread>;
    let Some(own) = rows.iter().find(|row| row.id == Id::Deras) else {
        return Vec::new();
    };
    // What each is called, how to get it, and whether less is better.
    let numbers: [(&str, Number, bool); 8] = [
        ("Throughput with 1 KiB messages", |row| row.large, false),
        ("Throughput with 100 byte messages", |row| row.small, false),
        ("Ack p50", |row| row.ack_p50, true),
        ("Ack p99", |row| row.ack_p99, true),
        ("Read p50", |row| row.read_p50, true),
        ("Read p99", |row| row.read_p99, true),
        ("CPU at 10,000 messages a second", |row| row.cpus, true),
        ("Memory", |row| row.memory, true),
    ];
    let mut lines = Vec::new();
    for (what, number, less) in numbers {
        let value = |row: &Row| number(row).map(|spread| spread.middle);
        let Some(own) = value(own) else { continue };
        let better = rows.iter().filter(|row| {
            value(row).is_some_and(|other| if less { other < own } else { other > own })
        });
        let better: Vec<_> = better.map(|row| row.id.name()).collect();
        if !better.is_empty() {
            lines.push(format!("- **{what}:** {}.", list(&better)));
        }
    }
    lines
}

pub fn list(names: &[&str]) -> String {
    match names {
        [] => String::new(),
        [one] => (*one).to_owned(),
        [first @ .., last] => format!("{} and {last}", first.join(", ")),
    }
}

fn page(results: &Results, files: &Path) -> Result<String, String> {
    let about = &results.about;
    let mut out = String::new();
    let _ = write!(
        out,
        "+++\n\
         title = \"Compared with other brokers\"\n\
         description = \"Deras, Kafka, Redpanda, Iggy, NATS, Pulsar, RabbitMQ, RocketMQ and Redis under the same load on one machine, with every setting.\"\n\
         weight = 14\n\
         +++\n\n\
         <!-- Written by `cargo xtask compare publish`. Run it again instead of editing. -->\n\n\
         The same load on the same machine, one system at a time, measured on {}.{}",
        about.day,
        results.said_later(),
    );
    if let Some(note) = &results.note {
        let _ = write!(out, " {note}");
    }
    let _ = write!(
        out,
        "\n\n**One node each.** {SINGLE}\n\n\
         Throughput is what consumers read while producers send all they can and wait whenever consumers \
         fall behind. Latency, CPU use and memory answer other questions: the first two are at 10,000 \
         messages of 1 KiB a second, and memory is what the programs of the server hold after the throughput \
         run. The page cache, which the system drops when it needs the room, is apart. An ack is the answer to the producer, and a read is a message in the \
         hands of a consumer, both counted from when the message was due to be sent.\n\n\
         ## On the disk before the ack\n\n\
         A message that was acknowledged survives a power cut. This is what Deras does unless it is told \
         otherwise.\n",
    );
    let synced = rows(results, Mode::Synced);
    let scene = Scene {
        results,
        from: files,
        queue: false,
        mode: Mode::Synced,
    };
    show(&mut out, speeds(scene, "Throughput with 1 KiB messages"));
    table(&mut out, results, &synced);
    second_by_second(&mut out, scene)?;
    costs(&mut out, scene, "10,000");
    cost(&mut out, &synced);
    trials(&mut out, scene);
    let relaxed = rows(results, Mode::Relaxed);
    out.push_str(
        "\nRabbitMQ Streams is not in these tables, because it cannot sync before it acknowledges.\n\n\
         ## Acknowledged before it is on the disk\n\n\
         The server has the message, and a power cut loses the last ones. In a cluster the other copies make \
         up for that, which is why it is the default of several of these.\n\n",
    );
    let scene = Scene {
        mode: Mode::Relaxed,
        ..scene
    };
    show(&mut out, speeds(scene, "Throughput with 1 KiB messages"));
    table(&mut out, results, &relaxed);
    second_by_second(&mut out, scene)?;
    costs(&mut out, scene, "10,000");
    cost(&mut out, &relaxed);
    trials(&mut out, scene);
    unkept(&mut out, results);
    for (rows, title) in [
        (&synced, "On the disk before the ack"),
        (&relaxed, "Acknowledged before it is on the disk"),
    ] {
        let lines = behind(rows);
        if !lines.is_empty() {
            if std::ptr::eq(rows, &synced) {
                out.push_str("\n## What did better than Deras\n");
            }
            let _ = write!(out, "\n{title}:\n\n{}\n", lines.join("\n"));
        }
    }
    failures(&mut out, results);
    setups(&mut out);
    fairness(&mut out, results);
    Ok(out)
}

/// Throughput of 1 KiB messages as bars.
fn speeds(scene: Scene<'_>, title: &str) -> Option<Chart> {
    let limit = cpus(&scene.results.load_cpus) * BUSY;
    let busy = move |runs: &[&Run]| {
        let busy = Spread::of(runs, |run| run.load_cpus);
        mark(busy.is_some_and(|busy| busy.middle > limit))
    };
    let number = |mb: f64| format!("{} MB/s", short(mb));
    scene.at_full_speed(title, false, Run::megabytes, number, busy)
}

/// Every second of every run, and what it says.
pub fn second_by_second(out: &mut String, scene: Scene<'_>) -> Result<(), String> {
    let title = "Every second of every round, one system to a row";
    if let Some(chart) = scene.seconds(title, None, 5, 44.0)? {
        show(out, Some(chart));
        out.push_str(
            "Each line is a round, the middle one drawn strongly, and below each name is when its rounds began (UTC). \
             The shaded part is what the tables measure; before it are the last 4 seconds of the warm-up.\n",
        );
    }
    Ok(())
}

/// What the systems need, as bars.
pub fn costs(out: &mut String, scene: Scene<'_>, rate: &str) {
    let ms = chart::ms;
    let of_two = |cpus: f64| format!("{cpus:.2}");
    let mib = |mib: f64| format!("{} MiB", chart::tick(mib));
    let title = format!("Ack p99 at {rate} messages a second");
    show(out, scene.at_the_rate(&title, |run| run.ack.p99, ms));
    let title = format!("CPUs the server uses at {rate} messages a second");
    show(
        out,
        scene.at_the_rate(&title, |run| run.server_cpus, of_two),
    );
    let title = "Messages a second for each CPU the server used, at full speed";
    let thousands = |rate: f64| format!("{} thousand", short(rate));
    show(
        out,
        scene.at_full_speed(title, false, per_cpu, thousands, |_| ""),
    );
    let title = "Memory of the server at the end of a run at full speed";
    let memory = |run: &Run| run.memory_mib as f64;
    show(out, scene.at_full_speed(title, true, memory, mib, |_| ""));
}

/// Rising rates, a backlog, and a server that is killed.
pub fn trials(out: &mut String, scene: Scene<'_>) {
    let (title, latency): (_, fn(&Run) -> f64) = if scene.queue {
        let title = "At a worker p99 as the rate rises, each system beside Deras";
        (title, |run| run.end_to_end.p99)
    } else {
        let title = "Ack p99 as the rate rises, each system beside Deras";
        (title, |run| run.ack.p99)
    };
    let unit = "Milliseconds over messages of 1 KiB a second. Deras is blue and the other orange, whose first rate that was too much is dotted";
    if let Some(chart) = scene.rising(title, unit, latency) {
        out.push_str(
            "\n### When more and more comes in\n\n\
             One server after the other gets 10,000 messages a second, then more every 10 seconds, whether it keeps up \
             or not. Latency counts from when a message was due, so a server that stalls cannot hide it. A line ends \
             before the first rate that was too much: less than 99% acknowledged, or consumers more than a second \
             behind.\n",
        );
        show(out, Some(chart));
    }
    let results = scene.results;
    if let Some(chart) = scene.backlogs("Messages of a backlog read in a second") {
        out.push_str(
            "\n### Catching up with a backlog\n\n\
             Producers send up to 2 million messages of 1 KiB, or as many as they can in a minute, before the first consumer \
             connects. Then the consumers come, while producers go on at a steady pace. All of it fits into memory, so \
             this is not about reading from the disk.\n",
        );
        show(out, Some(chart));
        out.push_str(
            "| System | Waiting | Caught up after | Ack p99 before | Ack p99 meanwhile |\n| --- | --- | --- | --- | --- |\n",
        );
        for id in scene.systems() {
            if let Some(backlog) = scene.first(&results.backlogs, |b| &b.which, id, "backlog-1k") {
                let _ = writeln!(
                    out,
                    "| {} | {} | {} | {} | {} |",
                    id.name(),
                    thousands(backlog.waiting as f64),
                    seconds(backlog.caught_up_s),
                    chart::ms(backlog.ack_before.p99),
                    chart::ms(backlog.ack_during.p99),
                );
            }
        }
    }
    if let Some(chart) =
        scene.restarts("Seconds from the kill until a message is acknowledged again")
    {
        out.push_str(
            "\n### Killed and started again\n\n\
             The server is killed with `kill -9` under load and started again at once, on the data it left. The clock runs until \
             a new producer has a message acknowledged, so the start of the container and of its runtime counts. Then \
             every message that was acknowledged is looked for. The system keeps what a program wrote before it was \
             killed, so this says nothing about a power cut.\n\n\
             Most of the time of Kafka is a lease. After a kill, its controller takes the broker back once the session of \
             the killed one runs out, after 9 seconds by default (`broker.session.timeout.ms`). In a cluster, other brokers \
             can serve the partitions in that time.\n",
        );
        show(out, Some(chart));
        out.push_str(
            "| System | Acknowledges again after | Consumers read again after | Acknowledged | Lost | Came twice |\n\
             | --- | --- | --- | --- | --- | --- |\n",
        );
        for id in scene.systems() {
            if let Some(restart) = scene.first(&results.restarts, |r| &r.which, id, "restart-1k") {
                let _ = writeln!(
                    out,
                    "| {} | {} | {} | {} | {} | {} |",
                    id.name(),
                    seconds(restart.to_ack_s),
                    seconds(restart.to_read_s),
                    restart.acked,
                    restart.lost,
                    restart.again,
                );
            }
        }
    }
}

fn seconds(seconds: Option<f64>) -> String {
    seconds.map_or_else(|| "never".to_owned(), |s| format!("{s:.1} s"))
}

/// The pictures of the README.
fn pictures(results: &Results, files: &Path) -> Result<String, String> {
    let scene = Scene {
        results,
        from: files,
        queue: false,
        mode: Mode::Synced,
    };
    let mut out = String::new();
    if let Some(chart) = speeds(
        scene,
        "Throughput with 1 KiB messages, on the disk before the ack",
    ) {
        let alt =
            "Bars: throughput of each system with 1 KiB messages. The table below has the numbers.";
        out += &picture(files, "throughput", &chart, alt)?;
        out.push('\n');
    }
    let title = "The same runs second by second, Deras and Kafka";
    let only = [Id::Deras, Id::Kafka];
    if let Some(chart) = scene.seconds(title, Some(&only), 4, 92.0)? {
        let alt = "Lines: messages read, CPU, memory and disk writes of Deras and Kafka in each second of every round.";
        out += &picture(files, "seconds", &chart, alt)?;
    }
    Ok(out)
}

/// The publishes a server refused or did not answer, which are in no other
/// number.
fn failures(out: &mut String, results: &Results) {
    let mut lines = Vec::new();
    for setup in &SETUPS {
        for (workload, load) in [
            ("throughput-1k", "1 KiB messages, all it takes"),
            ("throughput-100b", "100 byte messages, all it takes"),
            ("latency-1k", "10,000 messages a second"),
        ] {
            let same = |run: &&Run| {
                (run.which.system, run.which.mode) == (setup.id, setup.mode)
                    && run.which.workload == workload
            };
            let mut failed: Vec<_> = results
                .runs
                .iter()
                .filter(same)
                .map(|run| run.failed)
                .collect();
            failed.sort_unstable();
            if let (Some(low), Some(high @ 1..)) = (failed.first(), failed.last()) {
                let when = match setup.mode {
                    Mode::Synced => "once it is on the disk",
                    Mode::Relaxed => "before it is on the disk",
                    Mode::Unkept => "and keeps nothing",
                };
                lines.push(format!(
                    "| {} | {when} | {load} | {low} to {high} |",
                    setup.id.name()
                ));
            }
        }
    }
    if lines.is_empty() {
        return;
    }
    let _ = write!(
        out,
        "\n## Publishes that failed\n\n\
         A producer that has too much under way can be refused, or wait for an ack until it gives up. Each run \
         counts those from its first message on, warm-up included. No other system had any.\n\n\
         | System | Acknowledges | Load | Failed in a run |\n| --- | --- | --- | --- |\n{}\n",
        lines.join("\n")
    );
}

fn unkept(out: &mut String, results: &Results) {
    let rows = rows(results, Mode::Unkept);
    let Some(row) = rows.first() else { return };
    let lost = |of: usize| {
        middle(row.lost[of], |percent| match percent {
            0.0 => "none".to_owned(),
            small if small < 0.01 => "under 0.01%".to_owned(),
            percent => format!("{percent:.2}%"),
        })
    };
    let _ = write!(
        out,
        "\n## Redis Pub/Sub, which keeps nothing\n\n\
         Pub/Sub passes a message to whoever listens at that moment and forgets it. Nobody can read it later, \
         and a consumer that is too slow is cut off and misses what came meanwhile. So it is not in the tables \
         above, and what got lost is part of its result. Its ack says that Redis has passed the message on.\n\n\
         | Load | Read by consumers | Lost | Ack p99 | Read p99 |\n\
         | --- | --- | --- | --- | --- |\n\
         | 1 KiB messages, all it takes | {} | {} | | |\n\
         | 100 byte messages, all it takes | {} | {} | | |\n\
         | 1 KiB messages, 10,000 a second | 10 MB/s | {} | {} | {} |\n",
        shown(row.large, "MB/s"),
        lost(0),
        rate(row.small),
        lost(1),
        lost(2),
        shown(row.ack_p99, "ms"),
        shown(row.read_p99, "ms"),
    );
}

/// How each system was set up.
fn setups(out: &mut String) {
    out.push_str(
        "\n## How each was set up\n\n\
         The newest stable version of each, from its official image. Whatever is not listed is as the image \
         has it, sizes of heaps and caches included.\n\n\
         | System | On the disk before the ack | Acknowledged before |\n\
         | --- | --- | --- |\n",
    );
    let mut ids: Vec<Id> = Vec::new();
    for setup in &SETUPS {
        if !ids.contains(&setup.id) {
            ids.push(setup.id);
        }
    }
    for &id in &ids {
        let setting = |mode| {
            let mut all = SETUPS.iter();
            let found = all.find(|setup| (setup.id, setup.mode) == (id, mode));
            found.map_or("cannot", |setup| setup.setting)
        };
        if id == Id::RedisPubSub {
            continue;
        }
        let _ = writeln!(
            out,
            "| {} | {} | {} |",
            id.name(),
            setting(Mode::Synced),
            setting(Mode::Relaxed),
        );
    }
    out.push_str("\n| System | Image | Client |\n| --- | --- | --- |\n");
    for id in ids {
        let image = match id {
            Id::Deras => "a release build in `debian:13`".to_owned(),
            _ => format!("`{}`", id.image()),
        };
        let _ = writeln!(out, "| {} | {image} | {} |", id.name(), id.client());
    }
    let _ = write!(
        out,
        "\nBeyond that:\n\n\
         - {DERAS_MEMORY}\n\
         - **Redpanda** gets 4 GiB of memory, takes all of it when it starts, and shares it out by itself. So \
         its memory in the tables is what it was given, not what it needed.\n\
         - **Iggy** starts a thread for each CPU it finds and would not go by the CPUs it was given, so it is told \
         to start two (`IGGY_SHARDING_CPU_ALLOCATION=2`).\n\
         - **NATS** has streams and no partitions, so each partition is a stream. Its server takes at most 10,000 \
         messages that wait for a stream, so its producers have 5,000 under way, the limit of its client.\n\
         - **Redis** keeps its streams in memory, so each is cut to about 32 MiB with `MAXLEN ~`.\n\
         - **RocketMQ** refuses what has waited in its queue for 200 ms, so its producers have 512 KiB under way. It \
         hands out 32 messages or 256 KiB at a time by default. Here it may hand out 1,024 or \
         1 MiB (`maxTransferCountOnMessageInMemory`, `maxTransferBytesOnMessageInMemory`).\n",
    );
}

fn fairness(out: &mut String, results: &Results) {
    let runs = results.runs.iter().map(|run| run.which.number).max();
    let _ = write!(
        out,
        "\n## What was the same for all\n\n\
         - **Load:** {PRODUCERS} producers and {CONSUMERS} consumers, each with a connection of its own, and \
         {PARTITIONS} partitions. Values are random bytes, and nothing is compressed.\n\
         - **Limits:** a producer has at most 8 MiB or 32,768 messages under way, and waits while consumers are \
         more than 128 MiB behind.\n\
         - **Server:** CPUs {} and {} of memory, page cache included, in a container on the network of the host.\n\
         - **What it uses:** read once a second from the control group of the container, the same for all, so every \
         process of a system counts and nothing else does. Memory is what those processes hold, and the page cache is \
         a column of its own. Disk writes are what reached the disk.\n\
         - **Runs:** {} of each, a full round of all systems before the next, each on an empty server. \
         Tables show the middle run, and the lowest and highest in brackets.\n\
         - **Warm-up:** at full speed, producers first send {} MB a second for {} s, which warms up servers that compile \
         their code as they run. Then they let go, and {} s are measured, {} s for 1 KiB messages. The fixed rate runs for {} s before {} s \
         are measured.\n\
         - **Rest:** another system goes first in each round, and before every run the disk has up to {} s to put away \
         what the run before wrote. The disk here, like many, takes some gigabytes at 1.4 GB a second and then no more than 445 MB a second. \
         Without a rest a system pays for the one before it, and in a longer run the fastest system would meet that limit first.\n",
        results.server_cpus,
        memory(&results.memory),
        runs.unwrap_or_default(),
        GENTLE_BYTES / 1_000_000,
        results.warm_up_s * u64::from(GENTLY),
        results.window_s,
        results.window_s.min(SPRINT.as_secs()),
        results.warm_up_s * u64::from(SETTLE),
        results.window_s,
        rest::MOST.as_secs(),
    );
    machine(out, results);
    let _ = write!(
        out,
        "\n## What these numbers do not say\n\n\
         - **Nothing about clusters.** {SINGLE} That comparison comes with replication, in M4.\n\
         - **Nothing about other machines.** Two CPUs are few. A system that uses many threads or a large heap \
         may gain more from a larger machine than another.\n\
         - **Nothing about hours of load.** The runs are short and end before the disk gets slower. Over hours, every \
         system that writes more than the disk can keep up with comes down to what it can.\n\
         - **The disk is unusually quick to sync.** On one that takes milliseconds, the first table would look \
         different, most of all for systems that sync more often.\n"
    );
    let _ = write!(
        out,
        "- **Clients differ.** Each has its own way to batch, and the one for RocketMQ was written for this. \
         Another client can give another result.\n\
         - **The makers of Deras ran this.** Every setting is above, and one command runs it again. If a system \
         is set up worse than it could be, [say so](https://github.com/deras-io/deras/issues).\n\n\
         ## Run it yourself\n\n\
         ```sh\n\
         cargo xtask compare run --data-root /path/on/the/disk/to/measure\n\
         ```\n\n\
         It needs Linux with four CPUs, Docker, 40 GB of disk, CMake and `protoc` to build the clients, and three \
         hours. If it stops, the same command goes on where it was. With `--trials` it raises the rate, lets consumers \
         catch up and kills the servers, in another two hours.\n\n\
         [results.json](/{PUBLISHED}/results.json) has the numbers of every run. Beside it are the latency \
         histogram of each, such as [deras-synced-latency-1k-1.hlog](/{PUBLISHED}/deras-synced-latency-1k-1.hlog), \
         and what happened in each second, with its time, such as \
         [deras-synced-throughput-1k-1.csv](/{PUBLISHED}/deras-synced-throughput-1k-1.csv).\n"
    );
}

/// The machine that everything ran on.
pub fn machine(out: &mut String, results: &Results) {
    let about = &results.about;
    let _ = write!(
        out,
        "\n## Machine\n\n| | |\n| --- | --- |\n\
         | CPU | {}, {} of them |\n\
         | CPUs of the load | {} |\n\
         | Memory | {} MiB |\n\
         | Kernel | Linux {}, Docker {} |\n\
         | Disk alone | writes {} MB/s in sequence, and syncs a block in {} µs |\n",
        about.cpu,
        about.cpus,
        results.load_cpus,
        about.memory_mib,
        about.kernel,
        about.docker,
        about.disk_bytes_per_second / 1_000_000,
        about.disk_sync_us,
    );
}

/// A size as Docker takes it.
pub fn memory(size: &str) -> String {
    match size.strip_suffix('g') {
        Some(gib) => format!("{gib} GiB"),
        None => size.to_owned(),
    }
}

/// `readme` with its part on the comparison written anew.
fn readme(readme: &str, results: &Results, pictures: &str) -> Result<String, String> {
    let parts = readme.split_once(BEGIN);
    let parts = parts.and_then(|(before, rest)| Some((before, rest.split_once(END)?.1)));
    let (before, after) = parts.ok_or("the README has no part for the comparison")?;
    let mut out = format!("{before}{BEGIN}\n\n");
    out.push_str(
        "The same load on the same machine with 2 CPUs for the server, every message on the disk before it is \
         acknowledged:\n\n",
    );
    out.push_str(pictures);
    out.push_str(
        "\n| System | 1 KiB messages | 100 byte messages | Ack p50 at 10,000/s | Ack p99 at 10,000/s | Measured |\n\
         |---|---|---|---|---|---|\n",
    );
    let rows = rows(results, Mode::Synced);
    for row in &rows {
        let _ = writeln!(
            out,
            "| {} | {} | {} | {} | {} | {} |",
            row.id.name(),
            middle(row.large, |mb| format!("{} MB/s", short(mb))) + mark(row.limited[0]),
            middle(row.small, |rate| format!("{}/s", thousands(rate))) + mark(row.limited[1]),
            middle(row.ack_p50, |ms| format!("{} ms", short(ms))),
            middle(row.ack_p99, |ms| format!("{} ms", short(ms))),
            results.measured(row.id),
        );
    }
    let limited = rows.iter().any(|row| row.limited.contains(&true));
    let note = if limited {
        format!("{LIMITED}\n\n")
    } else {
        String::new()
    };
    let relaxed = self::rows(results, Mode::Relaxed);
    let own = relaxed.iter().find(|row| row.id == Id::Deras);
    let speed = |row: &Row| row.large.map_or(0.0, |large| large.middle);
    let faster = relaxed
        .iter()
        .filter(|row| own.is_some_and(|own| speed(row) > speed(own)));
    let faster: Vec<_> = faster.map(|row| row.id.name()).collect();
    let faster = if faster.is_empty() {
        String::new()
    } else {
        format!(
            "Where a message may be acknowledged before it is on the disk, {} did more than Deras \
             with 1 KiB messages. ",
            list(&faster)
        )
    };
    let _ = write!(
        out,
        "\n{note}{faster}{SINGLE} Measured on {} on a small virtual machine.{} [Compared with other brokers]({LINK}) has the \
         versions and settings, the results without a sync before the ack, RabbitMQ Streams, Redis Pub/Sub, and \
         what did better than Deras.\n\n{END}{after}",
        results.about.day,
        results.said_later(),
    );
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::results::{Percentiles, Which};

    fn run(system: Id, workload: &str, number: usize, rate: f64) -> Run {
        Run {
            which: Which::of(system, Mode::Synced, workload, number),
            began: jiff::Timestamp::UNIX_EPOCH,
            from_s: 10.0,
            to_s: 25.0,
            cache_mib: 0,
            value_bytes: 1024,
            rate: None,
            due: 100,
            acked: 100,
            consumed: 100,
            failed: 0,
            first_failure: None,
            acked_rate: rate,
            consumed_rate: rate,
            ack: Percentiles {
                p50: 1.0,
                p99: 20.0,
                p999: 30.0,
                max: 40.0,
            },
            end_to_end: Percentiles::default(),
            server_cpus: 1.0,
            load_cpus: 1.0,
            memory_mib: 10,
            written: 1.0,
        }
    }

    fn results(runs: Vec<Run>) -> Results {
        Results {
            load_cpus: "2,3".to_owned(),
            runs,
            ..Results::default()
        }
    }

    #[test]
    fn the_middle_run_is_shown_with_its_spread() {
        let runs = [3.0, 1.0, 2.0].map(|rate| run(Id::Deras, "throughput-1k", 1, rate * 1e5));
        let runs: Vec<&Run> = runs.iter().collect();
        let spread = Spread::of(&runs, Run::megabytes).unwrap();
        assert_eq!(spread.show(short, "MB/s"), "205 MB/s (102 to 307)");
        assert_eq!(
            Spread::of(&runs[..1], |_| 5.0).unwrap().show(short, "ms"),
            "5.0 ms"
        );
        assert_eq!(Spread::of(&[], |_| 5.0), None);
    }

    #[test]
    fn whatever_is_faster_than_deras_is_named() {
        let results = results(vec![
            run(Id::Deras, "throughput-1k", 1, 1e5),
            run(Id::Kafka, "throughput-1k", 1, 2e5),
            run(Id::Nats, "throughput-1k", 1, 1e4),
        ]);
        let rows = rows(&results, Mode::Synced);
        assert_eq!(rows[0].id, Id::Kafka, "the fastest first");
        let lines = behind(&rows);
        assert_eq!(
            lines,
            ["- **Throughput with 1 KiB messages:** Apache Kafka."]
        );
    }

    #[test]
    fn a_run_that_fell_behind_has_no_latency() {
        let mut slow = run(Id::Kafka, "latency-1k", 1, 1e4);
        slow.acked = 50;
        let results = results(vec![
            run(Id::Kafka, "throughput-1k", 1, 1e5),
            run(Id::Kafka, "latency-1k", 2, 1e4),
            slow,
        ]);
        let mut out = String::new();
        cost(&mut out, &rows(&results, Mode::Synced));
        assert!(out.contains("fell behind"), "{out}");
    }

    #[test]
    fn only_its_part_of_the_readme_changes() {
        let results = results(vec![run(Id::Deras, "throughput-1k", 1, 1e5)]);
        let before = format!("a\n{BEGIN}old{END}\nb");
        let after = readme(&before, &results, "").unwrap();
        assert!(after.starts_with("a\n<!--") && after.ends_with("-->\nb"));
        assert!(after.contains("| Deras | 102 MB/s |") && !after.contains("old"));
        assert_eq!(readme(&after, &results, "").unwrap(), after);
        assert!(readme("nothing", &results, "").is_err());
    }
}
