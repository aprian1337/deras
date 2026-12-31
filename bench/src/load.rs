// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The load, which is the same for every system: producers that send records
//! with the time they were due in their first eight bytes, and consumers
//! that read them. What differs is behind [`System`].

use std::fmt::Display;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use tokio::runtime::Handle;
use tokio::task::JoinSet;

use crate::record::{self, Recorder, Tally, Window};
use crate::server::Usage;
use crate::work::Work;

/// Every record starts with the time it was due.
const STAMP: usize = 8;
/// Values start at random places in this much noise, so that nothing that
/// compresses has something to gain.
const NOISE: usize = 1 << 20;
/// What a producer has under way at most: this much, or this many records.
const IN_FLIGHT_BYTES: usize = 8 << 20;
const IN_FLIGHT: usize = 32_768;
/// Without a fixed rate, producers wait while consumers are further behind
/// than this, so that what is measured is what a system does with both.
const BEHIND_BYTES: usize = 128 << 20;
/// The same for a queue, in messages.
const WAITING: usize = 65_536;
/// How long a producer that has to wait sleeps, with a schedule to keep.
const PAUSE: Duration = Duration::from_micros(50);
/// The same without one, where much is under way: waking up takes the CPU
/// that the clients need.
const LONG_PAUSE: Duration = Duration::from_millis(1);
/// How many records a producer without a schedule sends between two looks at
/// the clock, and how many a consumer counts with one.
const GLANCE: u64 = 32;
pub const GLANCE_READS: usize = 256;
/// Records that are due closer together than this are sent once a
/// millisecond, because waking up for each would take the load's CPUs.
const DENSE: u64 = 50_000;
/// How long what is under way may take once the producers have stopped.
const DRAIN: Duration = Duration::from_secs(20);

/// A system under test, as a producer and a consumer see it.
pub trait System: Send + Sync {
    type Sink: Sink;

    /// Records of this size a producer may have under way, if the system has
    /// a limit of its own.
    fn in_flight(&self, _value_bytes: usize) -> usize {
        IN_FLIGHT
    }

    /// Whether a consumer gets everything that was acknowledged. What does
    /// not keep records loses those that a slow consumer does not take.
    fn keeps(&self) -> bool {
        true
    }

    /// A producer with a connection of its own. `partitions` are the two it
    /// sends to where the client does not spread records by itself.
    fn sink(
        &self,
        partitions: Vec<u32>,
        answers: Answers,
    ) -> impl Future<Output = Result<Self::Sink, String>> + Send;

    /// A consumer of `partitions` with a connection of its own, which is
    /// ready once this returns, and the future that reads.
    fn source(
        &self,
        partitions: Vec<u32>,
        reads: Reads,
    ) -> impl Future<
        Output = Result<impl Future<Output = Result<(), String>> + Send + 'static, String>,
    > + Send;

    /// A worker of a queue over all `partitions`, with a connection of its
    /// own: it works on one message after the other and acknowledges each by
    /// itself.
    fn worker(
        &self,
        _index: usize,
        _partitions: Vec<u32>,
        _reads: Reads,
    ) -> impl Future<
        Output = Result<impl Future<Output = Result<(), String>> + Send + 'static, String>,
    > + Send {
        async { Err::<std::future::Pending<_>, _>("it has no queues".to_owned()) }
    }
}

/// One producer. What it sends is answered through its [`Answers`].
pub trait Sink: Send + 'static {
    fn send(&mut self, due: u64, value: Vec<u8>) -> impl Future<Output = Result<(), String>>;

    /// Called when nothing more is due for now, for clients that leave
    /// batches to their caller.
    fn flush(&mut self) -> impl Future<Output = Result<(), String>> {
        async { Ok(()) }
    }
}

/// The time since the load started, in nanoseconds.
#[derive(Clone, Copy, Debug)]
struct Clock(Instant);

impl Clock {
    fn now(self) -> u64 {
        u64::try_from(self.0.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }
}

/// What everyone in a run shares.
struct Shared {
    clock: OnceLock<Clock>,
    stop: AtomicBool,
    sent: AtomicU64,
    read: AtomicU64,
    due_in_window: AtomicU64,
    failed: AtomicU64,
    first_failure: OnceLock<String>,
}

impl Shared {
    fn now(&self) -> u64 {
        self.clock.get().map_or(0, |clock| clock.now())
    }

    fn fail(&self, records: u64, why: impl Display) {
        self.failed.fetch_add(records, Ordering::Relaxed);
        self.first_failure.get_or_init(|| why.to_string());
    }
}

/// Where a producer's client says what was acknowledged.
#[derive(Clone)]
pub struct Answers {
    shared: Arc<Shared>,
    recorder: Arc<Recorder>,
    answered: Arc<AtomicU64>,
}

impl Answers {
    /// The records that were due at `dues` were acknowledged just now.
    pub fn acked(&self, dues: &[u64]) {
        self.recorder.record_all(dues, self.shared.now());
        self.answered
            .fetch_add(dues.len() as u64, Ordering::Release);
    }

    pub fn failed(&self, records: u64, why: impl Display) {
        self.shared.fail(records, why);
        self.answered.fetch_add(records, Ordering::Release);
    }
}

/// Where a consumer says what it read.
#[derive(Clone)]
pub struct Reads {
    shared: Arc<Shared>,
    recorder: Arc<Recorder>,
    work: Option<Work>,
}

impl Reads {
    /// Records that were due at `dues` came in just now.
    pub fn read_all(&self, dues: &[u64]) {
        self.recorder.record_all(dues, self.shared.now());
        self.shared
            .read
            .fetch_add(dues.len() as u64, Ordering::Relaxed);
    }

    /// The message with this value came in just now, and this returns when
    /// the work on it is done.
    pub async fn work_on(&self, value: &[u8]) {
        self.read_all(&[due(value)]);
        if let Some(work) = &self.work {
            work.once().await;
        }
    }

    /// Whether the run is over, for consumers that block a thread.
    pub fn is_over(&self) -> bool {
        self.shared.stop.load(Ordering::Relaxed)
    }
}

/// When the record with this value was due.
pub fn due(value: &[u8]) -> u64 {
    value
        .first_chunk::<STAMP>()
        .map_or(0, |due| u64::from_le_bytes(*due))
}

/// The load of one run.
#[derive(Clone, Copy, Debug)]
pub struct Load {
    pub value_bytes: usize,
    pub partitions: u32,
    pub producers: usize,
    pub consumers: usize,
    /// Records per second of all producers together. `None` sends as fast
    /// as the system and its consumers take them.
    pub rate: Option<u64>,
    /// How long the consumers work on a message, if they are the workers of
    /// a queue.
    pub work: Option<Duration>,
    pub warm_up: Duration,
    pub window: Duration,
}

/// What a run measured.
#[derive(Debug)]
pub struct Outcome {
    pub acked: Tally,
    pub consumed: Tally,
    pub due: u64,
    pub failed: u64,
    pub first_failure: Option<String>,
    /// What the system had used when the window began and ended.
    pub usage: (Usage, Usage),
    /// The CPU time of the load itself in the window, in milliseconds.
    pub load_cpu_ms: u64,
}

/// When the records of one producer are due.
#[derive(Clone, Copy, Debug)]
struct Schedule {
    next: u64,
    producers: u64,
    rate: u64,
}

impl Schedule {
    fn due(&self) -> u64 {
        let nanos = u128::from(self.next) * 1_000_000_000 / u128::from(self.rate.max(1));
        u64::try_from(nanos).unwrap_or(u64::MAX)
    }

    fn pause(&self, early: u64) -> u64 {
        let apart = self.producers.saturating_mul(1_000_000_000) / self.rate.max(1);
        if apart < DENSE {
            early.max(1_000_000)
        } else {
            early
        }
    }
}

/// Runs `load` against `system`; `usage` says what it has used so far.
pub async fn run<S: System>(
    system: &S,
    load: &Load,
    usage: impl Fn() -> Usage,
) -> Result<Outcome, String> {
    let nanos = |d: Duration| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX);
    let window = Window {
        from: nanos(load.warm_up),
        to: nanos(load.warm_up + load.window),
    };
    let shared = Arc::new(Shared {
        clock: OnceLock::new(),
        stop: AtomicBool::new(false),
        sent: AtomicU64::new(0),
        read: AtomicU64::new(0),
        due_in_window: AtomicU64::new(0),
        failed: AtomicU64::new(0),
        first_failure: OnceLock::new(),
    });
    // Whoever sends to a queue or works on it does so with all of it.
    let own = |index: usize, of: usize| {
        let all = 0..load.partitions;
        all.filter(|p| load.work.is_some() || *p as usize % of == index)
            .collect::<Vec<_>>()
    };
    let work = load.work.map(Work::new);
    let recorders = |count: usize| {
        (0..count)
            .map(|_| Arc::new(Recorder::new(window)))
            .collect::<Vec<_>>()
    };
    let (acks, reads) = (recorders(load.producers), recorders(load.consumers));

    let mut reading = JoinSet::new();
    for (index, recorder) in reads.iter().enumerate() {
        let to = Reads {
            shared: Arc::clone(&shared),
            recorder: Arc::clone(recorder),
            work: work.clone(),
        };
        let could_not = |e: String| format!("a consumer could not start: {e}");
        let partitions = own(index, load.consumers);
        if work.is_some() {
            let worker = system.worker(index, partitions, to).await;
            reading.spawn(worker.map_err(could_not)?);
        } else {
            let source = system.source(partitions, to).await;
            reading.spawn(source.map_err(could_not)?);
        }
    }
    let mut sinks = Vec::new();
    for (index, recorder) in acks.iter().enumerate() {
        let answers = Answers {
            shared: Arc::clone(&shared),
            recorder: Arc::clone(recorder),
            answered: Arc::new(AtomicU64::new(0)),
        };
        let sink = system
            .sink(own(index, load.producers), answers.clone())
            .await;
        let sink = sink.map_err(|e| format!("a producer could not start: {e}"))?;
        sinks.push((sink, answers));
    }

    let mut noise = vec![0; NOISE + load.value_bytes];
    fastrand::fill(&mut noise);
    let noise = Arc::new(noise);
    let bounds = Bounds {
        in_flight: (IN_FLIGHT_BYTES / load.value_bytes).min(system.in_flight(load.value_bytes))
            as u64,
        behind: load
            .work
            .map_or(BEHIND_BYTES / load.value_bytes, |_| WAITING) as u64,
        keeps: system.keeps(),
        window,
        value_bytes: load.value_bytes.max(STAMP),
    };
    let _ = shared.clock.set(Clock(Instant::now()));
    let threads: Vec<_> = sinks
        .into_iter()
        .zip(0_u64..)
        .map(|((sink, answers), index)| {
            let schedule = load.rate.map(|rate| Schedule {
                next: index,
                producers: load.producers as u64,
                rate,
            });
            let (noise, handle) = (Arc::clone(&noise), Handle::current());
            thread::spawn(move || {
                handle.block_on(produce(sink, schedule, &answers, &noise, bounds));
            })
        })
        .collect();

    tokio::time::sleep(load.warm_up).await;
    let began = (usage(), own_cpu_ms());
    tokio::time::sleep(load.window).await;
    let ended = (usage(), own_cpu_ms());
    let joined = tokio::task::spawn_blocking(|| threads.into_iter().all(|t| t.join().is_ok()));
    if !matches!(joined.await, Ok(true)) {
        return Err("a producer panicked".into());
    }
    let count = |of: &[Arc<Recorder>]| record::window(of.iter().map(|r| &**r)).records;
    let (sent, started) = (count(&acks), Instant::now());
    let (mut read, mut news) = (count(&reads), Instant::now());
    while read < sent && started.elapsed() < DRAIN {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let now = count(&reads);
        if now > read {
            (read, news) = (now, Instant::now());
        }
        // What was lost never comes.
        if !system.keeps() && news.elapsed() > DRAIN / 10 {
            break;
        }
    }
    shared.stop.store(true, Ordering::Relaxed);
    if let Some(Ok(Err(error))) = reading.try_join_next() {
        return Err(format!("a consumer stopped: {error}"));
    }
    reading.shutdown().await;
    Ok(Outcome {
        acked: record::window(acks.iter().map(|r| &**r)),
        consumed: record::window(reads.iter().map(|r| &**r)),
        due: shared.due_in_window.load(Ordering::Relaxed),
        failed: shared.failed.load(Ordering::Relaxed),
        first_failure: shared.first_failure.get().cloned(),
        usage: (began.0, ended.0),
        load_cpu_ms: ended.1.saturating_sub(began.1),
    })
}

fn own_cpu_ms() -> u64 {
    Usage::of_processes(&["self".to_owned()]).cpu_ms
}

#[derive(Clone, Copy)]
struct Bounds {
    in_flight: u64,
    behind: u64,
    keeps: bool,
    window: Window,
    value_bytes: usize,
}

/// Sends the records of one producer, and waits until they are answered.
async fn produce(
    mut sink: impl Sink,
    mut schedule: Option<Schedule>,
    answers: &Answers,
    noise: &[u8],
    bounds: Bounds,
) {
    let shared = &answers.shared;
    let mut sent = 0_u64;
    let mut now = 0;
    let under_way = |sent: u64| sent.saturating_sub(answers.answered.load(Ordering::Acquire));
    loop {
        // Looking at the clock takes as long as much of the rest. Without a
        // schedule nothing depends on it to the microsecond.
        if schedule.is_some() || sent.is_multiple_of(GLANCE) {
            now = shared.now();
        }
        let due = schedule.map_or(now, |s| s.due());
        if due >= bounds.window.to || now >= bounds.window.to + bounds.window.to / 2 {
            break;
        }
        let early = due.saturating_sub(now);
        if early > 0 {
            flush(&mut sink, shared).await;
            let pause = schedule.map_or(early, |s| s.pause(early));
            thread::sleep(Duration::from_nanos(pause));
        }
        let mut flushed = false;
        loop {
            let behind = shared.sent.load(Ordering::Relaxed);
            let behind = behind.saturating_sub(shared.read.load(Ordering::Relaxed));
            let free_running = schedule.is_none() && bounds.keeps;
            if under_way(sent) < bounds.in_flight && !(free_running && behind > bounds.behind) {
                break;
            }
            if !flushed {
                flush(&mut sink, shared).await;
                flushed = true;
            }
            if shared.now() > bounds.window.to * 2 {
                shared.fail(under_way(sent), "no answer came");
                return;
            }
            thread::sleep(if free_running { LONG_PAUSE } else { PAUSE });
            now = shared.now();
        }
        // Without a schedule, a record is due when there is room for it.
        let due = schedule.map_or(now, |s| s.due());
        if let Some(schedule) = &mut schedule {
            schedule.next += schedule.producers;
        }
        if bounds.window.holds(due) {
            shared.due_in_window.fetch_add(1, Ordering::Relaxed);
        }
        let mut value = Vec::with_capacity(bounds.value_bytes);
        value.extend_from_slice(&due.to_le_bytes());
        let at = fastrand::usize(..NOISE);
        value.extend_from_slice(&noise[at..at + bounds.value_bytes - STAMP]);
        sent += 1;
        shared.sent.fetch_add(1, Ordering::Relaxed);
        if let Err(error) = sink.send(due, value).await {
            answers.failed(1, error);
        }
    }
    flush(&mut sink, shared).await;
    let started = Instant::now();
    while under_way(sent) > 0 {
        if started.elapsed() > DRAIN {
            shared.fail(under_way(sent), "no answer came");
            break;
        }
        thread::sleep(Duration::from_millis(1));
    }
}

async fn flush(sink: &mut impl Sink, shared: &Shared) {
    if let Err(error) = sink.flush().await {
        shared.fail(0, error);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn producers_take_turns_at_an_even_pace() {
        let mut schedule = Schedule {
            next: 1,
            producers: 2,
            rate: 1000,
        };
        assert_eq!(schedule.due(), 1_000_000);
        assert_eq!(schedule.pause(7), 7, "each on its own");
        schedule.rate = 1_000_000;
        assert_eq!(schedule.pause(7), 1_000_000, "many at a time");
    }

    #[test]
    fn a_value_says_when_it_was_due() {
        let mut value = 77_u64.to_le_bytes().to_vec();
        value.push(1);
        assert_eq!(due(&value), 77);
        assert_eq!(due(&[1]), 0);
    }
}
