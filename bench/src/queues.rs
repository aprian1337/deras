// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The page and the part of the README on work queues, from their results.

use std::fmt::Write as _;
use std::fs;
use std::path::Path;

use crate::chart::Chart;
use crate::figures::{Scene, picture, show};
use crate::load::GENTLE_BYTES;
use crate::plan::{GENTLY, Id, Mode, PARTITIONS, PRODUCERS, QUEUES, SETTLE, WORK, WORKERS};
use crate::report::{
    BUSY, DERAS_MEMORY, Spread, costs, cpus, list, machine, mark, memory, middle, second_by_second,
    serve, shown, trials,
};
use crate::results::{Results, Run};
use crate::systems::PREFETCH;
use crate::systems::rocketmq::POP_MOST;

const PAGE: &str = "site/content/docs/how-it-works/queue-comparison.md";
const PUBLISHED: &str = "benchmarks/queues";
const BEGIN: &str = "<!-- queues: written by `cargo xtask compare publish` -->";
const END: &str = "<!-- queues end -->";
const LINK: &str = "https://deras.aprian1337.dev/docs/how-it-works/queue-comparison/";

const SINGLE: &str = "Every system ran as a single node without replicas. Most of them are made to run as a \
    cluster that keeps three copies, and these numbers do not show how they do there.";

/// Whether these are results of work queues.
pub fn is(results: &Results) -> bool {
    results
        .runs
        .iter()
        .any(|run| run.which.workload.starts_with("queue"))
}

pub fn publish(results: &Results, from: &Path, root: &Path) -> Result<(), String> {
    let failed = |path: &Path, e: std::io::Error| format!("cannot use {}: {e}", path.display());
    serve(results, from, &root.join("site/public").join(PUBLISHED))?;
    let path = root.join(PAGE);
    let files = root.join("site/public").join(PUBLISHED);
    fs::write(&path, page(results, &files)?).map_err(|e| failed(&path, e))?;
    let pictures = pictures(results, &files)?;
    let path = root.join("README.md");
    let text = fs::read_to_string(&path).map_err(|e| failed(&path, e))?;
    fs::write(&path, readme(&text, results, &pictures)?).map_err(|e| failed(&path, e))
}

/// What the runs of one system in one mode say.
struct Row {
    id: Id,
    /// Messages the workers finished in a second, in thousands.
    speed: Option<Spread>,
    ack_p50: Option<Spread>,
    ack_p99: Option<Spread>,
    read_p50: Option<Spread>,
    read_p99: Option<Spread>,
    cpus: Option<Spread>,
    memory: Option<Spread>,
    limited: bool,
    again: bool,
}

impl Row {
    fn name(&self) -> String {
        let again = if self.again { " ‡" } else { "" };
        format!("{}{again}", self.id.name())
    }
}

/// Which rows were measured later than the others.
fn again(results: &Results) -> Option<String> {
    let again = results.again.as_ref()?;
    let systems: Vec<_> = again.systems.iter().map(|id| id.name()).collect();
    Some(format!(
        "\n‡ {} were measured again later on {}, by turns on the same machine and by the same rules, after \
         queues in Deras got faster: this is Deras at commit `{}`. {}\n",
        list(&systems),
        again.day,
        again.commit,
        again.before,
    ))
}

fn rows(results: &Results, mode: Mode) -> Vec<Row> {
    let mut rows = Vec::new();
    for setup in QUEUES.iter().filter(|setup| setup.mode == mode) {
        let of = |workload: &str| -> Vec<&Run> {
            let same = |run: &&Run| {
                (run.which.system, run.which.mode) == (setup.id, setup.mode)
                    && run.which.workload == workload
            };
            results.runs.iter().filter(same).collect()
        };
        let (free, paced) = (of("queue-1k"), of("queue-latency-1k"));
        if free.is_empty() {
            continue;
        }
        // A run that fell behind has no latency to speak of.
        let kept_up = paced.iter().all(|run| run.kept_up());
        let timed: &[&Run] = if kept_up { &paced } else { &[] };
        let busy = Spread::of(&free, |run| run.load_cpus);
        rows.push(Row {
            id: setup.id,
            speed: Spread::of(&free, |run| run.consumed_rate / 1e3),
            ack_p50: Spread::of(timed, |run| run.ack.p50),
            ack_p99: Spread::of(timed, |run| run.ack.p99),
            read_p50: Spread::of(timed, |run| run.end_to_end.p50),
            read_p99: Spread::of(timed, |run| run.end_to_end.p99),
            cpus: Spread::of(&paced, |run| run.server_cpus),
            memory: Spread::of(&free, |run| run.memory_mib as f64),
            again: (results.again.as_ref()).is_some_and(|again| again.systems.contains(&setup.id)),
            limited: busy.is_some_and(|busy| busy.middle > cpus(&results.load_cpus) * BUSY),
        });
    }
    rows.sort_by(|a, b| speed(b).total_cmp(&speed(a)));
    rows
}

fn speed(row: &Row) -> f64 {
    row.speed.map_or(0.0, |speed| speed.middle)
}

/// Milliseconds with the digits that say something.
fn ms(number: f64) -> String {
    if number < 0.995 {
        format!("{number:.2} ms")
    } else {
        format!("{} ms", crate::report::short(number))
    }
}

fn table(out: &mut String, rows: &[Row]) {
    out.push_str(
        "| System | Finished by the workers | Ack p50 | Ack p99 | At a worker p50 | At a worker p99 | CPUs | Memory |\n\
         | --- | --- | --- | --- | --- | --- | --- | --- |\n",
    );
    for row in rows {
        let _ = writeln!(
            out,
            "| {} | {} | {} | {} | {} | {} | {} | {} MiB |",
            row.name(),
            shown(row.speed, "thousand/s") + mark(row.limited),
            middle(row.ack_p50, ms),
            middle(row.ack_p99, ms),
            middle(row.read_p50, ms),
            middle(row.read_p99, ms),
            middle(row.cpus, |cpus| format!("{cpus:.2}")),
            middle(row.memory, |mib| format!("{mib:.0}")),
        );
    }
    out.push_str(&notes(rows));
}

/// What the marks and the gaps of a table mean.
fn notes(rows: &[Row]) -> String {
    let mut out = String::new();
    if rows.iter().any(|row| row.limited) {
        out.push_str(
            "\n† The producers and workers used all of their CPUs, so the server can do more than this.\n",
        );
    }
    let late = rows.iter().filter(|row| row.ack_p50.is_none());
    let late: Vec<_> = late.map(|row| row.id.name()).collect();
    if !late.is_empty() {
        let _ = writeln!(
            out,
            "\n{} did not keep up with 5,000 messages a second, and has no latency to speak of.",
            list(&late)
        );
    }
    out
}

/// Where another system did better than Deras.
fn behind(rows: &[Row]) -> Vec<String> {
    type Number = fn(&Row) -> Option<Spread>;
    let Some(own) = rows.iter().find(|row| row.id == Id::Deras) else {
        return Vec::new();
    };
    // What each is called, how to get it, and whether less is better.
    let numbers: [(&str, Number, bool); 7] = [
        ("Messages finished", |row| row.speed, false),
        ("Ack p50", |row| row.ack_p50, true),
        ("Ack p99", |row| row.ack_p99, true),
        ("At a worker p50", |row| row.read_p50, true),
        ("At a worker p99", |row| row.read_p99, true),
        ("CPUs", |row| row.cpus, true),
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

/// Messages that came more often than they were sent, or not at all, by
/// system.
fn miscounted(results: &Results) -> String {
    let mut lines = Vec::new();
    for setup in &QUEUES {
        let of_setup = results
            .runs
            .iter()
            .filter(|run| (run.which.system, run.which.mode) == (setup.id, setup.mode));
        let (mut again, mut never, mut refused) = (0, 0, 0);
        for run in of_setup {
            again += run.consumed.saturating_sub(run.acked);
            never += run.acked.saturating_sub(run.consumed);
            refused += run.failed;
        }
        if again + never + refused > 0 {
            let when = match setup.mode {
                Mode::Synced => "once it is on the disk",
                Mode::Relaxed | Mode::Unkept => "before it is on the disk",
            };
            lines.push(format!(
                "| {} | {when} | {again} | {never} | {refused} |\n",
                setup.id.name()
            ));
        }
    }
    if lines.is_empty() {
        return "\nEvery message came once, in every run of every system.\n".to_owned();
    }
    format!(
        "\n## Messages that came twice, or not at all\n\n\
         Over all runs of a system. Whatever is not listed delivered each message once.\n\n\
         | System | Acknowledges | Came again | Did not come in time | Refused or not answered |\n\
         | --- | --- | --- | --- | --- |\n{}",
        lines.concat()
    )
}

fn page(results: &Results, files: &Path) -> Result<String, String> {
    let about = &results.about;
    let mut out = String::new();
    let _ = write!(
        out,
        "+++\n\
         title = \"Work queues compared\"\n\
         description = \"Deras, Kafka share groups, RabbitMQ, NATS, Pulsar, RocketMQ and Redis as a work queue, under the same load on one machine.\"\n\
         weight = 15\n\
         +++\n\n\
         <!-- Written by `cargo xtask compare publish`. Run it again instead of editing. -->\n\n\
         {WORKERS} workers take messages of 1 KiB from one queue and acknowledge each by itself. The same load on the same machine, one system at a time, measured on {} with Deras at commit `{}`.",
        about.day, about.commit,
    );
    if let Some(note) = &results.note {
        let _ = write!(out, " {note}");
    }
    if results.again.is_some() {
        out.push_str(
            " Rows marked ‡ are from later runs; the ones with rising rates, a backlog and a killed server are not.",
        );
    }
    let _ = write!(
        out,
        "\n\n**One node each.** {SINGLE}\n\n\
         The first number is how many messages the workers finish in a second while producers keep the queue \
         filled, when a message is no work at all, so that it shows the queue and not the workers. The others are \
         at 5,000 messages a second and {} ms of work for each, but for memory, which is what the programs of the server \
         hold after the first run, without the page cache. An ack \
         is the answer to the producer, and both latencies count from when the message was due to be sent.\n\n\
         ## On the disk before the ack\n",
        WORK.as_millis(),
    );
    let synced = rows(results, Mode::Synced);
    let scene = Scene {
        results,
        from: files,
        queue: true,
        mode: Mode::Synced,
    };
    show(
        &mut out,
        speeds(scene, "Messages the workers finish in a second"),
    );
    table(&mut out, &synced);
    out.extend(again(results));
    second_by_second(&mut out, scene)?;
    costs(&mut out, scene, "5,000");
    trials(&mut out, scene);
    let relaxed = rows(results, Mode::Relaxed);
    out.push_str(
        "\n## Acknowledged before it is on the disk\n\n\
         A quorum queue of RabbitMQ always syncs first, so it is not in this table.\n\n",
    );
    let scene = Scene {
        mode: Mode::Relaxed,
        ..scene
    };
    show(
        &mut out,
        speeds(scene, "Messages the workers finish in a second"),
    );
    table(&mut out, &relaxed);
    out.extend(again(results));
    second_by_second(&mut out, scene)?;
    costs(&mut out, scene, "5,000");
    trials(&mut out, scene);
    for (rows, title) in [
        (&synced, "On the disk before the ack"),
        (&relaxed, "Acknowledged before it is on the disk"),
    ] {
        let lines = behind(rows);
        if !lines.is_empty() {
            if !out.contains("## What did better") {
                out.push_str("\n## What did better than Deras\n");
            }
            let _ = write!(out, "\n{title}:\n\n{}\n", lines.join("\n"));
        }
    }
    out.push_str(&miscounted(results));
    setups(&mut out);
    fairness(&mut out, results);
    machine(&mut out, results);
    let _ = write!(
        out,
        "\n## What these numbers do not say\n\n\
         - **Nothing about clusters.** {SINGLE} That comparison comes with replication, in M4.\n\
         - **Clients differ,** and with {WORKERS} workers on two CPUs they weigh much. Kafka's share consumer in \
         librdkafka is a preview, and the client for RocketMQ was written for this.\n\
         - {DERAS_MEMORY}\n\
         - **Nothing about failures.** Every worker finishes what it takes. What Deras does with messages that \
         are handed back is in its [own results](@/docs/how-it-works/benchmarks.md).\n\
         - **The makers of Deras ran this.** Every setting is above, and one command runs it again. If a system \
         is set up worse than it could be, [say so](https://github.com/deras-io/deras/issues).\n\n\
         ## Run it yourself\n\n\
         ```sh\n\
         cargo xtask compare run --queues --data-root /path/on/the/disk/to/measure\n\
         ```\n\n\
         It needs what [the comparison of streams](@/docs/how-it-works/comparison.md) needs, and two hours, or three \
         more with `--trials`. [results.json](/{PUBLISHED}/results.json) has the numbers of every run. Beside it are \
         the latency histogram of each, such as \
         [deras-synced-queue-latency-1k-1.hlog](/{PUBLISHED}/deras-synced-queue-latency-1k-1.hlog), and what happened \
         in each second, with its time, such as \
         [deras-synced-queue-1k-1.csv](/{PUBLISHED}/deras-synced-queue-1k-1.csv).\n"
    );
    Ok(out)
}

/// Messages finished as bars.
fn speeds(scene: Scene<'_>, title: &str) -> Option<Chart> {
    let limit = cpus(&scene.results.load_cpus) * BUSY;
    let busy = move |runs: &[&Run]| {
        let busy = Spread::of(runs, |run| run.load_cpus);
        mark(busy.is_some_and(|busy| busy.middle > limit))
    };
    let number = |rate: f64| format!("{} thousand/s", crate::report::short(rate));
    scene.at_full_speed(title, false, |run| run.consumed_rate / 1e3, number, busy)
}

/// The pictures of the README.
fn pictures(results: &Results, files: &Path) -> Result<String, String> {
    let scene = Scene {
        results,
        from: files,
        queue: true,
        mode: Mode::Synced,
    };
    let mut out = String::new();
    if let Some(chart) = speeds(
        scene,
        "Messages 64 workers finish in a second, on the disk before the ack",
    ) {
        let alt = "Bars: messages finished by the workers of each system. The table below has the numbers.";
        out += &picture(files, "throughput", &chart, alt)?;
        out.push('\n');
    }
    let title = "The same runs second by second, Deras and Kafka";
    let only = [Id::Deras, Id::Kafka];
    if let Some(chart) = scene.seconds(title, Some(&only), 4, 92.0)? {
        let alt = "Lines: messages finished, CPU, memory and disk writes of Deras and Kafka in each second of every round.";
        out += &picture(files, "seconds", &chart, alt)?;
    }
    Ok(out)
}

fn setups(out: &mut String) {
    out.push_str(
        "\n## How each was set up\n\n\
         The images, the settings and the producers are those of \
         [the comparison of streams](@/docs/how-it-works/comparison.md). What makes each a queue:\n\n\
         | System | Image | Queue | Partitions |\n| --- | --- | --- | --- |\n",
    );
    for setup in QUEUES.iter().filter(|setup| setup.mode == Mode::Synced) {
        let id = setup.id;
        let image = match id {
            Id::Deras => "a release build in `debian:13`".to_owned(),
            _ => format!("`{}`", id.image()),
        };
        let partitions = match id.queue_partitions() {
            1 => "one queue".to_owned(),
            partitions => partitions.to_string(),
        };
        let _ = writeln!(
            out,
            "| {} | {image} | {} | {partitions} |",
            id.name(),
            id.worker()
        );
    }
    let _ = write!(
        out,
        "\nRabbitMQ, over AMQP 0.9.1 with {}, is the only one with a server that is set up differently: a \
         [quorum queue](https://www.rabbitmq.com/docs/quorum-queues) in place of its streams.\n\n\
         Three systems of that comparison are missing here. Redpanda has no queues in the release measured. Apache \
         Iggy keeps one offset for each partition and consumer group, and Redis Pub/Sub keeps nothing, so neither can \
         acknowledge one message by itself.\n",
        Id::RabbitmqQuorum.client(),
    );
}

fn fairness(out: &mut String, results: &Results) {
    let runs = results.runs.iter().map(|run| run.which.number).max();
    let _ = write!(
        out,
        "\n## What was the same for all\n\n\
         - **Load:** {PRODUCERS} producers and {WORKERS} workers, each with a connection of its own. Systems with \
         partitions have {PARTITIONS}, and the others one queue, as an application would make it. Values are random \
         bytes, and nothing is compressed.\n\
         - **Work:** none where the queue is kept filled. At 5,000 messages a second, a worker waits {} ms for \
         each. It takes the next one without waiting for the answer to its acknowledgement, and may hold {PREFETCH} \
         messages, so that it does not wait for the network. The broker of Kafka hands out whole batches of a \
         producer, so its workers may hold more, and that of RocketMQ {POP_MOST} at a time.\n\
         - **Limits:** producers wait while 65,536 messages are in the queue.\n\
         - **Server:** CPUs {} and {} of memory, page cache included, in a container on the network of the host.\n\
         - **Runs:** {} of each, a full round of all systems before the next, each on an empty server. Producers \
         send {} MB a second for {} s, or the fixed rate for {} s, before {} s are measured. Tables show the middle run, and the \
         lowest and highest in brackets.\n\
         - **Rest:** another system goes first in each round, and the disk rests before every run, as \
         [in the comparison of streams](@/docs/how-it-works/comparison.md).\n",
        WORK.as_millis(),
        results.server_cpus,
        memory(&results.memory),
        runs.unwrap_or_default(),
        GENTLE_BYTES / 1_000_000,
        results.warm_up_s * u64::from(GENTLY),
        results.warm_up_s * u64::from(SETTLE),
        results.window_s,
    );
}

/// `readme` with its part on queues written anew.
fn readme(readme: &str, results: &Results, pictures: &str) -> Result<String, String> {
    let parts = readme.split_once(BEGIN);
    let parts = parts.and_then(|(before, rest)| Some((before, rest.split_once(END)?.1)));
    let (before, after) = parts.ok_or("the README has no part for work queues")?;
    let mut out = format!("{before}{BEGIN}\n\n");
    let _ = write!(
        out,
        "As a work queue, with {WORKERS} workers that acknowledge each message by itself:\n\n{pictures}\n\
         | System | Messages finished | At a worker p50 at 5,000/s | At a worker p99 at 5,000/s |\n\
         |---|---|---|---|\n",
    );
    let rows = rows(results, Mode::Synced);
    for row in &rows {
        let _ = writeln!(
            out,
            "| {} | {} | {} | {} |",
            row.name(),
            middle(row.speed, |speed| format!("{speed:.1} thousand/s")) + mark(row.limited),
            middle(row.read_p50, ms),
            middle(row.read_p99, ms),
        );
    }
    out.push_str(&notes(&rows));
    out.extend(again(results));
    let _ = write!(
        out,
        "\nMeasured on {} on the same machine, every message on the disk before it is acknowledged. \
         [Work queues compared]({LINK}) has the settings, the results without that sync, and what did better \
         than Deras.\n\n{END}{after}",
        results.about.day
    );
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::results::{Again, Percentiles, Which};
    use crate::series::{Second, csv};

    fn run(system: Id, workload: &str, rate: f64) -> Run {
        let latency = Percentiles {
            p50: 0.5,
            p99: 12.0,
            p999: 30.0,
            max: 40.0,
        };
        Run {
            which: Which::of(system, Mode::Synced, workload, 1),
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
            ack: latency,
            end_to_end: latency,
            server_cpus: 1.0,
            load_cpus: 1.0,
            memory_mib: 10,
            written: 1.0,
        }
    }

    fn results() -> Results {
        let of = |id, rate| [run(id, "queue-1k", rate), run(id, "queue-latency-1k", 5e3)];
        Results {
            load_cpus: "2,3".to_owned(),
            memory: "8g".to_owned(),
            runs: [of(Id::Nats, 2e4), of(Id::Deras, 4e4), of(Id::Kafka, 5e4)].concat(),
            ..Results::default()
        }
    }

    /// Seconds beside `results`, in a directory for `test`.
    fn seconds(results: &Results, test: &str) -> std::path::PathBuf {
        let of = |at| Second {
            at,
            read: 1e3 * at,
            ..Second::default()
        };
        let text = csv(jiff::Timestamp::UNIX_EPOCH, &[of(1.0), of(2.0), of(30.0)]);
        let directory = std::env::temp_dir().join(format!("deras-compare-{test}"));
        fs::create_dir_all(&directory).unwrap();
        for which in results.all() {
            fs::write(directory.join(which.seconds()), &text).unwrap();
        }
        directory
    }

    #[test]
    fn the_page_says_what_was_faster_and_what_came_twice() {
        let mut results = results();
        assert!(is(&results));
        assert!(page(&results, Path::new("nowhere")).is_err());
        let files = seconds(&results, "queues");
        let text = page(&results, &files).unwrap();
        assert!(text.contains("| Deras | 40 thousand/s | 0.50 ms | 12 ms |"));
        assert!(text.contains("- **Messages finished:** Apache Kafka."));
        assert!(text.contains("Every message came once"));
        results.runs[0].consumed += 7;
        results.runs[1].consumed -= 2;
        let text = page(&results, &files).unwrap();
        assert!(text.contains("| NATS JetStream | once it is on the disk | 7 | 2 | 0 |"));
    }

    #[test]
    fn the_page_shows_the_best_first_and_every_second() {
        let mut results = results();
        let slow = &mut results.runs[1];
        assert_eq!(slow.which.workload, "queue-latency-1k");
        slow.acked = 50;
        let files = seconds(&results, "figures");
        let text = page(&results, &files).unwrap();
        let chart = |title: &str| {
            let from = text.find(&format!("aria-label=\"{title}\"")).unwrap();
            let chart = &text[from..];
            &chart[..chart.find("</svg>").unwrap()]
        };
        let speeds = chart("Messages the workers finish in a second");
        let at = |name: &str| speeds.find(name).unwrap();
        assert!(at("Apache Kafka") < at("Deras") && at("Deras") < at("NATS JetStream"));
        // One that fell behind has words in place of a bar.
        assert!(chart("Ack p99 at 5,000 messages a second").contains("fell behind"));
        let every = chart("Every second of every round, one system to a row");
        assert_eq!(every.matches("<polyline").count(), 3 * 5);
        assert_eq!(every.matches("class=\"line own\"").count(), 5);
        // What came after the load ended is not shown.
        assert!(!every.contains("30 s"));
    }

    #[test]
    fn what_was_measured_again_is_marked() {
        let mut results = results();
        assert_eq!(again(&results), None);
        results.again = Some(Again {
            day: "2027-01-02".to_owned(),
            commit: "abc1234".to_owned(),
            systems: vec![Id::Deras, Id::Kafka],
            before: "Before, it was less.".to_owned(),
        });
        let readme = readme(&format!("{BEGIN}{END}"), &results, "").unwrap();
        for shown in ["| Apache Kafka ‡ |", "| Deras ‡ |", "| NATS JetStream |"] {
            assert!(readme.contains(shown), "{shown}: {readme}");
        }
        assert!(
            readme.contains("measured again later on 2027-01-02"),
            "{readme}"
        );
        assert!(
            readme.contains("`abc1234`. Before, it was less."),
            "{readme}"
        );
    }

    #[test]
    fn only_its_part_of_the_readme_changes() {
        let results = results();
        let before = format!("a\n{BEGIN}old{END}\nb");
        let after = readme(&before, &results, "").unwrap();
        assert!(after.starts_with("a\n<!--") && after.ends_with("-->\nb"));
        assert!(after.contains("| Apache Kafka | 50.0 thousand/s | 0.50 ms | 12 ms |"));
        assert_eq!(readme(&after, &results, "").unwrap(), after);
    }
}
