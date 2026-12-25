// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Turns results into a page of the documentation.

use std::fmt::Write as _;

use crate::results::{Results, Run, median};
use crate::workload::{self, MB, Workload};

/// Runs of one workload under the same conditions.
struct Group<'a> {
    median: &'a Run,
    runs: Vec<&'a Run>,
}

/// The page, in Markdown. `files` is where the site serves the files that
/// `deras-bench run` wrote.
pub(crate) fn page(results: &Results, files: &str) -> String {
    let mut out = String::new();
    let date = results.started.get(..10).unwrap_or(&results.started);
    let _ = write!(
        out,
        "+++\n\
         title = \"Benchmark results\"\n\
         description = \"What one Deras node did under load, on which machine, and every number behind it.\"\n\
         weight = 9\n\
         +++\n\n\
         <!-- Written by `cargo xtask bench report`. Run it again instead of editing. -->\n\n\
         Measured on {date} with Deras {} at commit `{}`.",
        results.version,
        short(&results.commit),
    );
    if let Some(note) = &results.note {
        let _ = write!(out, " {note}");
    }
    out.push_str(
        "\n\nEach record is timed from the moment it was due to be sent, so a pause of the node \
         counts for every record it held up. Every acknowledged record was synced to the disk first. \
         MB/s counts the values of the records, and nothing is compressed.\n",
    );
    for workload in workload::ALL {
        section(&mut out, workload, results);
    }
    machine(&mut out, results);
    let _ = write!(
        out,
        "\n## Every number\n\n\
         - [results.json]({files}/results.json): each run second by second, the machine, and every option of the node.\n"
    );
    let histograms: Vec<String> = results
        .runs
        .iter()
        .map(|run| format!("[{0}]({files}/{0}.hlog)", run.name))
        .collect();
    let _ = writeln!(
        out,
        "- Latency histograms of each run: {}.",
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

fn section(out: &mut String, workload: Workload, results: &Results) {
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
        workload::Rates::Fixed(_) => ", at fixed rates.\n\n",
    });
    out.push_str(
        "| Load | Driver | Ack p50 | p99 | p99.9 | p99.99 | Consumed p99 | Node CPUs | Peak memory | Written per byte |\n\
         | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n",
    );
    for Group { median: run, runs } in &groups {
        let load = match run.target_rate {
            None => format!("{:.0} MB/s, as fast as it goes", run.megabytes()),
            Some(rate) => {
                let rate = (rate * run.value_bytes as u64 + MB / 2) / MB;
                let behind = runs.iter().filter(|run| !run.kept_up).count();
                let kept = if behind == runs.len() {
                    ", more than it takes".to_owned()
                } else if behind > 0 {
                    format!(", where {behind} of {} runs fell behind", runs.len())
                } else {
                    String::new()
                };
                let retention = run.retention_bytes.map_or_else(String::new, |bytes| {
                    format!(", keeping {} MiB per partition", bytes >> 20)
                });
                format!("{rate} MB/s{retention}{kept}")
            }
        };
        // Without a rate, records are due when the node has room for them,
        // so their latency says nothing.
        let latency = |us: f64| run.target_rate.map_or_else(String::new, |_| ms(us));
        let p99 = runs.iter().map(|run| run.ack.p99);
        let (low, high) = (
            p99.clone().fold(f64::INFINITY, f64::min),
            p99.fold(0.0, f64::max),
        );
        let range = if runs.len() > 1 && run.target_rate.is_some() {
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
    fn a_commit_is_shown_short() {
        assert_eq!(short("0123456789abcdef"), "0123456789ab");
        assert_eq!(short("unknown"), "unknown");
    }
}
