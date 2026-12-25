// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Runs the workloads one after the other and keeps what they measured.

use std::fs;
use std::path::PathBuf;
use std::time::Duration;

use deras::Client;
use jiff::Timestamp;

use crate::load::{self, Load, Outcome};
use crate::machine::Machine;
use crate::node::{Node, Setup};
use crate::results::{Label, Results, Run, SCHEMA, write_histograms};
use crate::workload::{MB, Rates, Shape, Workload};

/// The share of the closed loop's throughput that the search for the highest
/// rate tries, one after the other. An open loop can take more than a closed
/// one, whose producers each wait for answers before they send more.
const TRIES: [u64; 14] = [
    200, 180, 160, 145, 130, 115, 100, 90, 80, 70, 60, 50, 40, 30,
];
/// How long a closed loop runs to see what the node takes at all.
const PROBE: (Duration, Duration) = (Duration::from_secs(5), Duration::from_secs(15));

/// What to run, and where.
#[derive(Debug)]
pub(crate) struct Plan {
    pub(crate) workloads: Vec<Workload>,
    /// These rates in MB/s, instead of the workloads' own.
    pub(crate) rates: Vec<u64>,
    pub(crate) shape: Shape,
    pub(crate) drivers: Vec<String>,
    pub(crate) setup: Setup,
    pub(crate) load_cpus: crate::cpus::Cpus,
    /// The most bytes a partition keeps. `None` keeps all.
    pub(crate) retention_bytes: Option<u64>,
    pub(crate) skip_disk: bool,
    /// Whether to keep the runs that are in `out` already.
    pub(crate) add: bool,
    pub(crate) note: Option<String>,
    pub(crate) out: PathBuf,
}

/// Runs `plan` and writes its results after each run, so that nothing is
/// lost when it is stopped.
pub(crate) async fn run(plan: Plan) -> Result<Results, String> {
    fs::create_dir_all(&plan.out)
        .map_err(|e| format!("cannot create {}: {e}", plan.out.display()))?;
    let mut earlier = plan.add.then(|| Results::read(&plan.out)).transpose()?;
    let known_disk = earlier
        .as_mut()
        .and_then(|earlier| earlier.machine.disk.take());
    if !plan.skip_disk {
        say("measuring the disk by itself, which takes a minute");
    }
    let scratch = tempfile::Builder::new()
        .prefix("deras-bench-")
        .tempdir_in(&plan.setup.root)
        .map_err(|e| format!("cannot use {}: {e}", plan.setup.root.display()))?;
    let machine = Machine::read(&plan.setup.program, scratch.path(), plan.skip_disk)?;
    drop(scratch);
    if let Some(disk) = &machine.disk {
        say(&format!(
            "{}: writes {} MB/s, a sync takes {} µs",
            disk.name,
            disk.write_bytes_per_second / MB,
            disk.sync_us
        ));
    }
    let mut runner = Runner {
        results: Results {
            schema: SCHEMA,
            started: Timestamp::now().strftime("%Y-%m-%dT%H:%M:%SZ").to_string(),
            note: plan.note.clone(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            commit: option_env!("DERAS_BENCH_COMMIT")
                .unwrap_or("unknown")
                .to_owned(),
            machine,
            node_cpus: plan.setup.cpus.to_string(),
            load_cpus: plan.load_cpus.to_string(),
            node_log: Vec::new(),
            node_config: serde_json::Value::Null,
            warm_up_s: plan.shape.warm_up.as_secs(),
            window_s: plan.shape.window.as_secs(),
            runs: earlier.map_or_else(Vec::new, |earlier| earlier.runs),
        },
        plan,
    };
    // One disk measurement holds for the runs added later.
    if let Some(disk) = known_disk
        && runner.results.machine.disk.is_none()
    {
        runner.results.machine.disk = Some(disk);
    }
    for driver in runner.plan.drivers.clone() {
        for workload in runner.plan.workloads.clone() {
            runner.workload(workload, &driver).await?;
        }
    }
    Ok(runner.results)
}

struct Runner {
    plan: Plan,
    results: Results,
}

impl Runner {
    async fn workload(&mut self, workload: Workload, driver: &str) -> Result<(), String> {
        let rates: Vec<u64> = match workload.rates {
            _ if !self.plan.rates.is_empty() => self.plan.rates.clone(),
            Rates::Fixed(rates) => rates.to_vec(),
            Rates::Highest => return self.highest(workload, driver).await,
        };
        for rate in rates {
            for number in 1..=self.plan.shape.runs {
                let name = format!("{}-{driver}-{rate}MBps-{number}", workload.id);
                let run = self
                    .once(workload, driver, name, Some(workload.records(rate)))
                    .await?;
                // What it cannot do once, it cannot do three times.
                if !run.kept_up {
                    say(&format!(
                        "{rate} MB/s is more than it takes; leaving out higher rates"
                    ));
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// Finds the highest rate the consumers keep up with: first how much the
    /// node takes at all, then open loops at less and less of it.
    async fn highest(&mut self, workload: Workload, driver: &str) -> Result<(), String> {
        let name = format!("{}-{driver}-closed", workload.id);
        let closed = self.once(workload, driver, name, None).await?;
        if closed.failed > 0 {
            return Err(format!(
                "the node refused records of {}, so this says nothing about how fast it is: {}",
                closed.name,
                closed.first_failure.as_deref().unwrap_or("no reason given"),
            ));
        }
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "a rate is a small positive number"
        )]
        let most = closed.acked_rate.min(closed.consumed_rate) as u64;
        for share in TRIES {
            let rate = Some(most * share / 100);
            let name = |number| format!("{}-{driver}-{share}pct-{number}", workload.id);
            let mut kept_up = true;
            for number in 1..=self.plan.shape.runs {
                kept_up = self
                    .once(workload, driver, name(number), rate)
                    .await?
                    .kept_up;
                if !kept_up {
                    break;
                }
            }
            if kept_up {
                return Ok(());
            }
        }
        Err(format!("{} kept up with no rate", workload.id))
    }

    /// One run on a node of its own.
    async fn once(
        &mut self,
        workload: Workload,
        driver: &str,
        name: String,
        rate: Option<u64>,
    ) -> Result<Run, String> {
        let name = match self.plan.retention_bytes {
            Some(bytes) => format!("{name}-keep{}MiB", bytes >> 20),
            None => name,
        };
        let setup = Setup {
            driver: driver.to_owned(),
            ..self.plan.setup.clone()
        };
        let node = Node::start(&setup)?;
        let (warm_up, window) = match rate {
            None if self.plan.shape.window > PROBE.1 => PROBE,
            _ => (self.plan.shape.warm_up, self.plan.shape.window),
        };
        let load = Load {
            url: node.url.clone(),
            stream: "bench".into(),
            value_bytes: workload.value_bytes,
            partitions: workload.partitions,
            producers: workload.producers,
            consumers: workload.consumers,
            preset: workload.preset,
            rate,
            warm_up,
            window,
        };
        create(&load, self.plan.retention_bytes).await?;
        let outcome = load::run(&load, node.usage()).await?;
        self.keep(&setup, &node)?;
        let label = Label {
            name,
            workload: workload.id.to_owned(),
            driver: driver.to_owned(),
            retention_bytes: self.plan.retention_bytes,
        };
        let run = Run::new(label, &load, &outcome);
        drop(node);
        say(&describe(&run));
        self.store(run, &outcome)
    }

    /// Notes how the first node was set up.
    fn keep(&mut self, setup: &Setup, node: &Node) -> Result<(), String> {
        if !self.results.node_log.is_empty() {
            return Ok(());
        }
        self.results.node_log.clone_from(&node.log);
        let args = ["config", "show", "--effective", "--output", "json"];
        self.results.node_config = crate::machine::json(&setup.program, &args, node.data_dir())?;
        Ok(())
    }

    fn store(&mut self, run: Run, outcome: &Outcome) -> Result<Run, String> {
        let path = self.plan.out.join(format!("{}.hlog", run.name));
        write_histograms(&path, outcome)?;
        self.results.runs.push(run.clone());
        self.results.write(&self.plan.out)?;
        Ok(run)
    }
}

async fn create(load: &Load, retention_bytes: Option<u64>) -> Result<(), String> {
    let failed = |e: deras::Error| format!("cannot create the stream: {e}");
    let client = Client::builder(&load.url)
        .environment(false)
        .connect()
        .await;
    let client = client.map_err(failed)?;
    let mut create = client
        .admin()
        .create_stream(&load.stream)
        .partitions(load.partitions);
    if let Some(bytes) = retention_bytes {
        create = create.setting("retention_bytes", bytes.to_string());
    }
    create.create().await.map_err(failed)?;
    client.close().await.map_err(failed)
}

/// One line on how a run went.
pub(crate) fn describe(run: &Run) -> String {
    let kept_up = if run.kept_up { "" } else { ", did not keep up" };
    let failed = match &run.first_failure {
        Some(first) => format!(", {} records failed, first: {first}", run.failed),
        None => String::new(),
    };
    format!(
        "{}: {:.0} MB/s, {:.0} records/s{kept_up}{failed}; ack p50 {:.2} p99 {:.2} p99.9 {:.2} ms, \
         end to end p99 {:.2} ms; node {:.2} CPUs, {} MiB at most, {:.2} bytes written per byte",
        run.name,
        run.megabytes(),
        run.acked_rate,
        run.ack.p50 / 1000.0,
        run.ack.p99 / 1000.0,
        run.ack.p999 / 1000.0,
        run.end_to_end.p99 / 1000.0,
        run.node_cpus_busy,
        run.peak_rss_kib / 1024,
        run.write_amplification,
    )
}

fn say(text: &str) {
    eprintln!("{text}");
}
