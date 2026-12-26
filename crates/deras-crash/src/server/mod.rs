// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Runs that crash a whole node while clients use it (issue #184).
//!
//! Each cycle kills `deras-server` at a seeded point, while it serves or
//! while it recovers, drops what a power loss would, and starts it again.
//! The clients live through the whole run. Their producers send again what
//! was not confirmed, with the sequence numbers it had, so every crash also
//! asks whether the node knows what it already wrote.
//!
//! After every restart, all partitions are read back. Every record the node
//! acknowledged must be at the offset it said, every record must be one
//! that was published, whole, in the order it was published and there once,
//! and every stream must be there or gone as the node said. At the end,
//! every record ever published must be there.
//!
//! Meanwhile consumers work through the stream that keeps everything, as a
//! queue ([`queue`]) and as a consumer group ([`group`]).

mod group;
mod load;
mod node;
mod queue;
pub(crate) mod serve;

use std::collections::BTreeMap;
use std::ops::Range;
use std::thread;
use std::time::{Duration, Instant};

use deras::{Error, Offset, Positions, StreamInfo};
use tokio::runtime::Runtime;

use self::group::Group;
use self::load::{Acked, Load, Presence, STREAMS, StreamPlan};
use self::node::{Node, Nodes};
use self::queue::Queue;
use crate::plan::{self, CYCLE_TIMEOUT, Crash, Failure, KillPoint, Options, Target, Totals};
use crate::power::Power;

/// How often a wait looks again.
const POLL: Duration = Duration::from_micros(200);

/// Runs the cycles with the arguments after `server`, and prints a summary.
pub(crate) fn main(args: &[String]) -> Result<(), Failure> {
    let options = Options::parse(Target::Server, args)?;
    plan::begin(&options)?;
    Run::start(options)?.run()
}

/// The state that lasts from cycle to cycle.
struct Run {
    options: Options,
    nodes: Nodes,
    node: Node,
    load: Load,
    queue: Queue,
    group: Group,
    /// The first offset of each partition at the last check.
    starts: BTreeMap<(usize, u32), Offset>,
    totals: Totals,
    runtime: Runtime,
    /// Unmounted last, once the node is gone.
    power: Option<Power>,
}

impl Crash for Run {
    fn options(&self) -> &Options {
        &self.options
    }

    fn totals(&self) -> &Totals {
        &self.totals
    }

    fn cycle(&mut self, kill: KillPoint, seed: u64) -> Result<(), Failure> {
        if let Some(power) = &mut self.power {
            power.arm(kill, seed)?;
        }
        self.load.go();
        if kill.acks == 0 {
            // It goes down while it serves, and again while it starts.
            self.crash(seed, false)?;
            self.node = self.nodes.start()?;
            thread::sleep(Duration::from_micros(kill.delay_us));
            if !self.node.is_ready() {
                self.totals.killed_opening += 1;
            }
            self.crash(!seed, false)?;
        } else {
            let reached = self.wait_for(kill)?;
            self.load.pause();
            self.crash(seed, !reached)?;
        }
        self.load.pause();
        self.node = self.nodes.start()?;
        self.node.wait_ready()?;
        self.check()
    }

    fn end(&mut self) -> Result<String, Failure> {
        let Self {
            runtime,
            load,
            queue,
            group,
            node,
            ..
        } = self;
        let finished = runtime
            .block_on(async { tokio::time::timeout(CYCLE_TIMEOUT, load.finish()).await })
            .map_err(|_| {
                Failure::Check(format!(
                    "the node did not take the last records in {CYCLE_TIMEOUT:?}"
                ))
            })?;
        finished?;
        let read = runtime.block_on(read_back(load))?;
        for (index, plan) in STREAMS.iter().enumerate() {
            if plan.retention.is_none() {
                every_record_is_there(plan, load.published(index), &read[index])?;
            }
        }
        let ends = read[0]
            .iter()
            .map(|(&index, found)| (index, found.range.end));
        let ends = ends.collect();
        let commits = runtime.block_on(async {
            queue.finish(&ends).await?;
            group.finish(&ends).await
        })?;
        node.stop()?;
        Ok(format!(
            "every record published is there once, was acked in every subscription ({} acks \
             counted), and was handled and committed by the consumer group ({commits} commits confirmed)",
            queue.acks()
        ))
    }
}

impl Run {
    fn start(options: Options) -> Result<Self, Failure> {
        let power = match &options.lazyfs {
            Some(binary) => Some(Power::start(binary, &options.work)?),
            None => None,
        };
        let nodes = Nodes::new(&options, power.as_ref())?;
        let mut node = nodes.start()?;
        node.wait_ready()?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|e| format!("no runtime: {e}"))?;
        let url = format!("deras://{}", nodes.address);
        let acks = options.work.join("acks.log");
        let load = runtime.block_on(Load::start(&url, &acks))?;
        let queue = runtime.block_on(Queue::start(nodes.address, STREAMS[0].name))?;
        let group = runtime.block_on(Group::start(&url, STREAMS[0].name))?;
        Ok(Self {
            options,
            nodes,
            node,
            load,
            queue,
            group,
            starts: BTreeMap::new(),
            totals: Totals::default(),
            runtime,
            power,
        })
    }

    /// Waits for the kill point. Returns false if the file system stopped
    /// first, on a torn write.
    fn wait_for(&mut self, kill: KillPoint) -> Result<bool, Failure> {
        let goal = self.load.acks() + kill.acks;
        let started = Instant::now();
        while self.load.acks() < goal {
            self.load.failure()?;
            if let Some(power) = &mut self.power
                && power.stopped()?
            {
                return Ok(false);
            }
            if self.node.exited()?.is_some() {
                // The crash below says why.
                return Ok(true);
            }
            if started.elapsed() > CYCLE_TIMEOUT {
                return Err(Failure::Check(format!(
                    "the node acknowledged only {} of {} records in {CYCLE_TIMEOUT:?}",
                    kill.acks.saturating_sub(goal - self.load.acks()),
                    kill.acks
                )));
            }
            thread::sleep(POLL);
        }
        thread::sleep(Duration::from_micros(kill.delay_us));
        Ok(true)
    }

    /// Kills the node and drops what a power loss would. The node may only
    /// have stopped before that if the file system had.
    fn crash(&mut self, seed: u64, fs_stopped: bool) -> Result<(), Failure> {
        let by_itself = self.node.exited()?;
        self.node.kill()?;
        let fs_stopped = match &mut self.power {
            Some(power) => power.lose(seed)?,
            None => fs_stopped,
        };
        if fs_stopped {
            self.totals.torn += 1;
        }
        if let Some(status) = by_itself {
            if !fs_stopped {
                return Err(Failure::Check(format!(
                    "the node stopped by itself ({status}): {}",
                    self.node.last_words()
                )));
            }
            self.totals.exited += 1;
        }
        Ok(())
    }

    /// Reads everything back and holds the node to what it said.
    fn check(&mut self) -> Result<(), Failure> {
        self.load.failure()?;
        self.queue.failure()?;
        self.group.failure()?;
        let acks = self.load.acks();
        let read = self.runtime.block_on(async {
            streams_are_as_said(&self.load).await?;
            read_back(&self.load).await
        })?;
        for (stream, partitions) in read.into_iter().enumerate() {
            for (partition, found) in partitions {
                let before = self.starts.insert((stream, partition), found.range.start);
                if let Some(before) = before
                    && found.range.start < before
                {
                    return Err(Failure::Check(format!(
                        "partition {partition} of `{}` starts at offset {}, before {before} \
                         where it started earlier",
                        STREAMS[stream].name, found.range.start
                    )));
                }
                self.totals.checked += u64::try_from(found.numbers.len()).unwrap_or(0);
            }
        }
        self.totals.acks = acks;
        self.load.failure()
    }
}

/// What was read of a partition.
struct Found {
    range: Range<Offset>,
    /// The number of each record, in order.
    numbers: Vec<u64>,
}

type Partitions = BTreeMap<u32, Found>;

/// Checks that streams the node said it made are there, and those it said
/// it deleted are not.
async fn streams_are_as_said(load: &Load) -> Result<(), Failure> {
    let before = load.streams();
    let listed = within("listing streams", load.client.admin().list_streams()).await?;
    let listed = listed.map_err(|e| Failure::Check(format!("streams cannot be listed: {e}")))?;
    let after = load.streams();
    for (name, presence) in before {
        // What changed meanwhile may be listed either way.
        if after.get(&name) != Some(&presence) {
            continue;
        }
        let there = listed.iter().any(|s| s.name == name);
        let wrong = match presence {
            Presence::There => !there,
            Presence::Gone => there,
            Presence::Unsettled => false,
        };
        if wrong {
            return Err(Failure::Check(format!(
                "the node said that stream `{name}` was {}, and now it is {}",
                if there { "deleted" } else { "made" },
                if there { "there" } else { "gone" },
            )));
        }
    }
    Ok(())
}

/// Reads every partition from its start to its end, and checks each record
/// against what was published and acknowledged.
async fn read_back(load: &Load) -> Result<Vec<Partitions>, Failure> {
    let mut read = Vec::new();
    for (index, plan) in STREAMS.iter().enumerate() {
        // What is acknowledged from here on may be past the end that the
        // node is asked for next.
        let acked = load.acked(index).clone();
        let mut tries = 0;
        let partitions = loop {
            match read_stream(load, index, plan).await? {
                Some(partitions) => break partitions,
                // Retention deleted what was about to be read.
                None if plan.retention.is_some() && tries < 20 => tries += 1,
                None => {
                    return Err(Failure::Check(format!(
                        "`{}` does not hold the records it says it holds",
                        plan.name
                    )));
                }
            }
        };
        for (&partition, found) in &partitions {
            check_partition(plan, partition, found, &acked)?;
        }
        // Retention deleted these; they need not be looked for again.
        load.acked(index).retain(|(partition, offset), _| {
            partitions
                .get(partition)
                .is_none_or(|found| *offset >= found.range.start)
        });
        read.push(partitions);
    }
    Ok(read)
}

/// Reads a stream to where it ended when this was called. `None` if a part
/// of it was gone before it was read.
async fn read_stream(
    load: &Load,
    index: usize,
    plan: &StreamPlan,
) -> Result<Option<Partitions>, Failure> {
    let lost = |e: Error| Failure::Check(format!("`{}` cannot be read: {e}", plan.name));
    let admin = load.client.admin();
    let info = within("describing a stream", admin.describe_stream(plan.name)).await?;
    let info: StreamInfo = info.map_err(lost)?;
    let mut positions = Positions::default();
    let mut partitions = Partitions::new();
    let mut left = 0;
    for partition in &info.partitions {
        let range = partition.start_offset..partition.end_offset;
        positions.set(partition.index, range.start);
        left += range.end.get() - range.start.get();
        let numbers = Vec::new();
        partitions.insert(partition.index, Found { range, numbers });
    }
    let consumer = load.client.stream(plan.name).consumer();
    let consumer = within("subscribing", consumer.positions(positions).build()).await?;
    let mut consumer = match consumer {
        Ok(consumer) => consumer,
        Err(Error::OffsetOutOfRange { .. }) => return Ok(None),
        Err(e) => return Err(lost(e)),
    };
    while left > 0 {
        let record = match within("reading", consumer.recv()).await? {
            Ok(record) => record,
            Err(Error::OffsetOutOfRange { .. }) => return Ok(None),
            Err(e) => return Err(lost(e)),
        };
        let Some(found) = partitions.get_mut(&record.partition()) else {
            continue;
        };
        if record.offset() >= found.range.end {
            continue;
        }
        let read = u64::try_from(found.numbers.len()).unwrap_or(0);
        if record.offset().get() != found.range.start.get() + read {
            return Ok(None);
        }
        let Some(n) = load::number(index, record.value()) else {
            return Err(Failure::Check(format!(
                "the record at offset {} of partition {} of `{}` is not one that was published",
                record.offset(),
                record.partition(),
                plan.name
            )));
        };
        found.numbers.push(n);
        left -= 1;
    }
    Ok(Some(partitions))
}

/// Runs `work`, which must not take longer than a cycle may.
async fn within<T>(what: &str, work: impl Future<Output = T>) -> Result<T, Failure> {
    tokio::time::timeout(CYCLE_TIMEOUT, work)
        .await
        .map_err(|_| Failure::Check(format!("{what} took longer than {CYCLE_TIMEOUT:?}")))
}

/// Checks the records of a partition against each other and against what the
/// node acknowledged.
fn check_partition(
    plan: &StreamPlan,
    partition: u32,
    found: &Found,
    acked: &Acked,
) -> Result<(), Failure> {
    let name = plan.name;
    if plan.retention.is_none() && found.range.start != Offset::ZERO {
        return Err(Failure::Check(format!(
            "partition {partition} of `{name}` starts at offset {}, and nothing may be deleted \
             from it",
            found.range.start
        )));
    }
    if let Some([before, after]) = found.numbers.array_windows().find(|[a, b]| a >= b) {
        return Err(Failure::Check(format!(
            "partition {partition} of `{name}` holds record {after} after record {before}: one was \
             written twice, or out of order"
        )));
    }
    let of_partition = (partition, found.range.start)..=(partition, Offset::MAX);
    for (&(_, offset), &n) in acked.range(of_partition) {
        let at = usize::try_from(offset.get() - found.range.start.get()).unwrap_or(usize::MAX);
        match found.numbers.get(at) {
            Some(&there) if there == n => {}
            Some(there) => {
                return Err(Failure::Check(format!(
                    "record {n} of `{name}` was acknowledged at offset {offset} of partition \
                     {partition}, where record {there} is"
                )));
            }
            None => {
                return Err(Failure::Check(format!(
                    "record {n} of `{name}`, acknowledged at offset {offset} of partition \
                     {partition}, is lost: the partition ends at offset {}",
                    found.range.end
                )));
            }
        }
    }
    Ok(())
}

/// Checks that a stream holds records 0 to `published` once each.
fn every_record_is_there(
    plan: &StreamPlan,
    published: u64,
    partitions: &Partitions,
) -> Result<(), Failure> {
    let mut all: Vec<u64> = partitions
        .values()
        .flat_map(|found| &found.numbers)
        .copied()
        .collect();
    all.sort_unstable();
    let wrong = (0..published).zip(&all).find(|(n, there)| n != *there);
    if let Some((n, there)) = wrong {
        return Err(Failure::Check(format!(
            "`{}` holds record {there} where record {n} should be: {}",
            plan.name,
            if n < *there {
                "a record is lost"
            } else {
                "one was written twice"
            }
        )));
    }
    let count = u64::try_from(all.len()).unwrap_or(u64::MAX);
    if count != published {
        return Err(Failure::Check(format!(
            "`{}` holds {count} records, and {published} were published",
            plan.name
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn found(start: u64, numbers: &[u64]) -> Found {
        let end = start + u64::try_from(numbers.len()).unwrap();
        Found {
            range: Offset::new(start)..Offset::new(end),
            numbers: numbers.to_vec(),
        }
    }

    fn acked(list: &[(u32, u64, u64)]) -> Acked {
        list.iter()
            .map(|&(partition, offset, n)| ((partition, Offset::new(offset)), n))
            .collect()
    }

    fn problem(result: Result<(), Failure>) -> String {
        match result {
            Err(Failure::Check(message)) => message,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_partition_is_held_to_what_was_acknowledged() {
        let [kept, trimmed] = STREAMS;
        let acks = acked(&[(0, 9, 1), (1, 0, 3), (1, 2, 8), (2, 5, 2)]);
        check_partition(&kept, 1, &found(0, &[3, 5, 8]), &acks).unwrap();
        // Acknowledged below the start: retention deleted it.
        check_partition(&trimmed, 1, &found(1, &[5, 8]), &acks).unwrap();

        let of = |plan: &StreamPlan, found: Found| problem(check_partition(plan, 1, &found, &acks));
        assert!(of(&kept, found(0, &[3, 5])).contains("record 8 of `kept`, acknowledged"));
        assert!(of(&kept, found(0, &[3, 5, 9])).contains("where record 9 is"));
        assert!(of(&kept, found(0, &[3, 5, 5])).contains("written twice, or out of order"));
        assert!(of(&kept, found(1, &[5, 8])).contains("nothing may be deleted"));
    }

    #[test]
    fn at_the_end_every_record_is_there_once() {
        let kept = &STREAMS[0];
        let held = |a: &[u64], b: &[u64]| Partitions::from([(0, found(0, a)), (1, found(0, b))]);
        every_record_is_there(kept, 5, &held(&[0, 3], &[1, 2, 4])).unwrap();
        let of = |partitions| problem(every_record_is_there(kept, 5, &partitions));
        assert!(of(held(&[0, 3], &[1, 4])).contains("a record is lost"));
        assert!(of(held(&[0, 1, 3], &[1, 2, 4])).contains("written twice"));
        assert!(of(held(&[0, 3], &[1, 2])).contains("holds 4 records, and 5"));
    }
}
