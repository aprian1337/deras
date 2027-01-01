// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The load: producers that send on a fixed schedule whatever the node does
//! (an open loop), and consumers that read what they sent.
//!
//! Each producer has a thread that sleeps until its next record is due, and
//! a task for each partition that waits for the acknowledgements, which come
//! in order there. A record carries the time it was due and its number in its
//! first bytes, so whoever reads it knows how long it took from end to end.
//! All of it runs in one process, on one clock.

use std::collections::HashMap;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use deras::{Client, Compression, Consumer, Delivery, Message, Preset, Producer, QueueConsumer};
use tokio::runtime::Handle;
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use crate::node::Usage;
use crate::queue::{self, Bench, Book, Handled, Job};
use crate::record::{self, Recorder, Tally, Window};
use crate::work::Work;

/// Every record starts with the time it was due and its number.
const STAMP: usize = 16;
/// Values start at random places in this much noise, so that a file system
/// or disk that compresses has nothing to gain.
const NOISE: usize = 1 << 20;
/// A producer whose records are due closer together than this many
/// nanoseconds sends what is due once every `PAUSE`. Waking up for each
/// would take the CPUs the node is meant to be loaded with.
const DENSE: u64 = 50_000;
const PAUSE: u64 = 1_000_000;
/// How many answers a producer looks at with one look at the clock.
const ANSWERS: usize = 256;
/// How long records still under way may take once the producers have stopped.
const DRAIN: Duration = Duration::from_secs(30);
/// A run that is this far behind will not catch up.
const HOPELESS: Duration = Duration::from_secs(5);
/// How many messages wait in a queue at most while its producers send as
/// fast as its workers go.
const WAITING: u64 = 16_384;

/// The load of one run.
#[derive(Clone, Debug)]
pub(crate) struct Load {
    pub(crate) url: String,
    pub(crate) stream: String,
    pub(crate) value_bytes: usize,
    pub(crate) partitions: u32,
    pub(crate) producers: usize,
    pub(crate) consumers: usize,
    pub(crate) preset: Preset,
    /// What the consumers do if they are the workers of a queue.
    pub(crate) job: Option<Job>,
    /// Records per second of all producers together. `None` sends as fast as
    /// the node takes them (a closed loop), which says how much that is and
    /// nothing about latency.
    pub(crate) rate: Option<u64>,
    pub(crate) warm_up: Duration,
    pub(crate) window: Duration,
}

/// One second of a run.
#[derive(Clone, Debug)]
pub(crate) struct Second {
    /// Seconds since the load started.
    pub(crate) at: f64,
    /// Whether it is in the measured window.
    pub(crate) measured: bool,
    pub(crate) acked: u64,
    pub(crate) consumed: u64,
    /// Records due and not consumed yet.
    pub(crate) backlog: u64,
    pub(crate) usage: Usage,
}

/// What a run measured.
#[derive(Debug)]
pub(crate) struct Outcome {
    /// Records due in the window that were acknowledged, and how long it took.
    pub(crate) acked: Tally,
    /// Records due in the window that were consumed, and how long it took.
    pub(crate) consumed: Tally,
    /// Records due in the window.
    pub(crate) due: u64,
    /// Records the node did not take.
    pub(crate) failed: u64,
    pub(crate) first_failure: Option<String>,
    pub(crate) seconds: Vec<Second>,
    /// The latencies of each second, in the order of `seconds`.
    pub(crate) by_second: Vec<(record::Latencies, record::Latencies)>,
    /// What the node had used when the window began and ended.
    pub(crate) usage: (Usage, Usage),
    pub(crate) window: Duration,
    /// Whether the backlog stayed under a second of load throughout.
    pub(crate) kept_up: bool,
    /// What the workers did, if it was a queue.
    pub(crate) handled: Option<Handled>,
}

/// The time since the load started, in nanoseconds.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Clock(Instant);

impl Clock {
    pub(crate) fn start() -> Self {
        Self(Instant::now())
    }

    pub(crate) fn now(self) -> u64 {
        u64::try_from(self.0.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }
}

/// What the producers share.
struct Sending {
    clock: Clock,
    noise: Vec<u8>,
    value_bytes: usize,
    /// When the last record is due.
    end: u64,
    window: Window,
    /// Set once the run is hopeless.
    stop: AtomicBool,
    /// Records due so far.
    due: AtomicU64,
    /// Those of them due in the window.
    due_in_window: AtomicU64,
    /// Messages a queue delivered, if the producers wait for its workers.
    worked: Option<Arc<AtomicU64>>,
    failures: Failures,
}

impl Sending {
    /// Whether as much waits in the queue as may.
    fn is_full(&self) -> bool {
        self.worked.as_ref().is_some_and(|worked| {
            self.due.load(Ordering::Relaxed) > worked.load(Ordering::Relaxed) + WAITING
        })
    }
}

#[derive(Default)]
struct Failures {
    count: AtomicU64,
    first: std::sync::OnceLock<String>,
}

impl Failures {
    fn add(&self, error: &deras::Error) {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.first.get_or_init(|| error.to_string());
    }
}

/// When the records of one producer are due.
#[derive(Clone, Copy, Debug)]
struct Schedule {
    /// The next one, counted over all producers.
    next: u64,
    producers: u64,
    /// Records per second of all producers.
    rate: u64,
}

impl Schedule {
    /// When the next record is due, in nanoseconds.
    fn due(&self) -> u64 {
        let nanos = u128::from(self.next) * 1_000_000_000 / u128::from(self.rate.max(1));
        u64::try_from(nanos).unwrap_or(u64::MAX)
    }

    fn advance(&mut self) {
        self.next += self.producers;
    }

    /// How long to sleep when the next record is due in `early` nanoseconds.
    fn pause(&self, early: u64) -> u64 {
        let apart = self.producers.saturating_mul(1_000_000_000) / self.rate.max(1);
        if apart < DENSE {
            early.max(PAUSE)
        } else {
            early
        }
    }
}

/// When the record with this value was due, and its number.
pub(crate) fn stamp(value: &[u8]) -> (u64, u64) {
    let part = |at: usize| {
        let bytes = value.get(at..).and_then(|rest| rest.first_chunk());
        bytes.map_or(0, |bytes| u64::from_le_bytes(*bytes))
    };
    (part(0), part(8))
}

/// The consumers of one run.
enum Readers {
    Stream(Vec<Consumer>),
    Queue(Vec<QueueConsumer>, Job),
}

/// The clients of one run, and what runs over them.
struct Cast {
    clients: Vec<Client>,
    producers: Vec<Producer>,
    readers: Readers,
}

fn failed(what: &str, e: &deras::Error) -> String {
    format!("{what}: {e}")
}

/// Connects every producer and consumer with a client of its own.
async fn assemble(load: &Load) -> Result<Cast, String> {
    let connect = async || {
        let client = Client::builder(&load.url)
            .environment(false)
            .connect()
            .await;
        client.map_err(|e| failed("a client could not connect", &e))
    };
    let mut clients = Vec::new();
    let mut producers = Vec::new();
    for _ in 0..load.producers {
        let client = connect().await?;
        let producer = client.stream(&load.stream).producer(load.preset);
        let producer = producer.compression(Compression::None).build().await;
        producers.push(producer.map_err(|e| failed("a producer could not start", &e))?);
        clients.push(client);
    }
    let mut readers = load.job.map_or_else(
        || Readers::Stream(Vec::new()),
        |job| Readers::Queue(Vec::new(), job),
    );
    for index in 0..load.consumers {
        let client = connect().await?;
        let could_not = |e: deras::Error| failed("a consumer could not start", &e);
        match &mut readers {
            Readers::Stream(consumers) => {
                let own = (0..load.partitions).filter(|p| *p as usize % load.consumers == index);
                let consumer = client.stream(&load.stream).consumer().partitions(own);
                consumers.push(consumer.build().await.map_err(could_not)?);
            }
            Readers::Queue(workers, _) => {
                let worker = queue::worker(&client, &load.stream).await;
                workers.push(worker.map_err(could_not)?);
            }
        }
        clients.push(client);
    }
    Ok(Cast {
        clients,
        producers,
        readers,
    })
}

/// Starts a thread for each producer.
fn start(
    load: &Load,
    producers: Vec<Producer>,
    acks: &[Arc<Recorder>],
    sending: &Arc<Sending>,
) -> Result<Vec<thread::JoinHandle<()>>, String> {
    let threads = producers.into_iter().zip(acks).zip(0_u64..);
    threads
        .map(|((producer, recorder), index)| {
            let schedule = load.rate.map(|rate| Schedule {
                next: index,
                producers: load.producers as u64,
                rate,
            });
            let (sending, recorder) = (Arc::clone(sending), Arc::clone(recorder));
            let handle = Handle::current();
            thread::Builder::new()
                .name(format!("producer-{index}"))
                .spawn(move || handle.block_on(produce(&producer, schedule, &sending, &recorder)))
                .map_err(|e| format!("cannot start a thread: {e}"))
        })
        .collect()
}

/// Runs `load`; `usage` says what the node has used so far.
pub(crate) async fn run(load: &Load, usage: impl Fn() -> Usage) -> Result<Outcome, String> {
    let Cast {
        clients,
        producers,
        readers,
    } = assemble(load).await?;
    let nanos = |d: Duration| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX);
    let window = Window {
        from: nanos(load.warm_up),
        to: nanos(load.warm_up + load.window),
    };
    let mut noise = vec![0; NOISE + load.value_bytes];
    fastrand::fill(&mut noise);
    let done = Arc::new(AtomicU64::new(0));
    let waits = load.job.is_some() && load.rate.is_none();
    let sending = Arc::new(Sending {
        clock: Clock::start(),
        noise,
        value_bytes: load.value_bytes.max(STAMP),
        end: window.to,
        window,
        stop: AtomicBool::new(false),
        due: AtomicU64::new(0),
        due_in_window: AtomicU64::new(0),
        worked: waits.then(|| Arc::clone(&done)),
        failures: Failures::default(),
    });
    let recorders = |count| -> Vec<Arc<Recorder>> {
        (0..count)
            .map(|_| Arc::new(Recorder::new(window)))
            .collect()
    };
    let (acks, reads) = (recorders(load.producers), recorders(load.consumers));

    let book = Arc::new(Book::new());
    let settled = recorders(load.job.map_or(0, |_| load.consumers));
    let mut reading = JoinSet::new();
    match readers {
        Readers::Stream(consumers) => {
            for (consumer, recorder) in consumers.into_iter().zip(&reads) {
                reading.spawn(consume(consumer, sending.clock, Arc::clone(recorder)));
            }
        }
        Readers::Queue(workers, job) => {
            let work = Work::new(job.takes);
            for (worker, (reads, settled)) in workers.into_iter().zip(reads.iter().zip(&settled)) {
                let bench = Bench {
                    clock: sending.clock,
                    job,
                    work: work.clone(),
                    book: Arc::clone(&book),
                    done: Arc::clone(&done),
                    reads: Arc::clone(reads),
                    settled: Arc::clone(settled),
                };
                reading.spawn(queue::work(worker, bench));
            }
        }
    }
    let threads = start(load, producers, &acks, &sending)?;

    let mut watch = Watch::new(load, &sending, usage);
    watch.until_the_end(&acks, &reads).await;
    // The producers wait for what they sent, however long that takes.
    let joined = tokio::task::spawn_blocking(|| threads.into_iter().all(|t| t.join().is_ok()));
    if !matches!(joined.await, Ok(true)) {
        return Err("a producer thread panicked".into());
    }
    watch.drain(&acks, &reads, &book).await;
    if let Some(Ok(Err(error))) = reading.try_join_next() {
        return Err(failed("a consumer stopped", &error));
    }
    reading.shutdown().await;
    for client in clients {
        let _ = client.close().await;
    }
    let mut outcome = watch.outcome(&acks, &reads);
    outcome.handled = load.job.map(|_| {
        let lost = outcome
            .acked
            .records
            .saturating_sub(outcome.consumed.records);
        book.close(record::window(settled.iter().map(|r| &**r)), lost)
    });
    Ok(outcome)
}

/// Sends the records of one producer when they are due, and waits until all
/// of them are answered.
async fn produce(
    producer: &Producer,
    mut schedule: Option<Schedule>,
    sending: &Arc<Sending>,
    recorder: &Arc<Recorder>,
) {
    let clock = sending.clock;
    let mut waiting = HashMap::new();
    let mut answers = JoinSet::new();
    while !sending.stop.load(Ordering::Relaxed) {
        if sending.is_full() && clock.now() < sending.end {
            thread::sleep(Duration::from_nanos(PAUSE));
            continue;
        }
        let due = schedule.map_or_else(|| clock.now(), |s| s.due());
        if due >= sending.end {
            break;
        }
        let early = due.saturating_sub(clock.now());
        if early > 0 {
            // This thread has nothing else to do, and the system's sleep is
            // far finer than the runtime's timer.
            let pause = schedule.map_or(early, |s| s.pause(early));
            thread::sleep(Duration::from_nanos(pause));
        }
        if let Some(schedule) = &mut schedule {
            schedule.advance();
        }
        let number = sending.due.fetch_add(1, Ordering::Relaxed);
        if sending.window.holds(due) {
            sending.due_in_window.fetch_add(1, Ordering::Relaxed);
        }
        let mut value = Vec::with_capacity(sending.value_bytes);
        value.extend_from_slice(&due.to_le_bytes());
        value.extend_from_slice(&number.to_le_bytes());
        let at = fastrand::usize(..NOISE);
        let rest = sending.value_bytes - STAMP;
        value.extend_from_slice(&sending.noise[at..at + rest]);
        match producer.enqueue(Message::new(value)).await {
            Ok(delivery) => {
                let partition = waiting.entry(delivery.partition()).or_insert_with(|| {
                    // Bounded by the producer's own buffer.
                    let (sender, deliveries) = mpsc::unbounded_channel();
                    let (sending, recorder) = (Arc::clone(sending), Arc::clone(recorder));
                    answers.spawn(acknowledged(deliveries, sending, recorder));
                    sender
                });
                let _ = partition.send((due, delivery));
            }
            Err(error) => sending.failures.add(&error),
        }
    }
    drop(waiting);
    while answers.join_next().await.is_some() {}
    let _ = producer.close().await;
}

/// Waits for the answers of one partition, which come in order.
async fn acknowledged(
    mut deliveries: mpsc::UnboundedReceiver<(u64, Delivery)>,
    sending: Arc<Sending>,
    recorder: Arc<Recorder>,
) {
    let mut some = Vec::with_capacity(ANSWERS);
    let mut stored = Vec::with_capacity(ANSWERS);
    while deliveries.recv_many(&mut some, ANSWERS).await > 0 {
        let mut now = sending.clock.now();
        for (due, mut delivery) in some.drain(..) {
            let mut waited = false;
            let answer = poll_fn(|cx| {
                let answer = Pin::new(&mut delivery).poll(cx);
                waited |= answer.is_pending();
                answer
            });
            let answer = answer.await;
            if waited {
                recorder.record_all(&stored, now);
                stored.clear();
                now = sending.clock.now();
            }
            match answer {
                Ok(_) => stored.push(due),
                Err(error) => sending.failures.add(&error),
            }
        }
        recorder.record_all(&stored, now);
        stored.clear();
    }
}

async fn consume(
    mut consumer: Consumer,
    clock: Clock,
    recorder: Arc<Recorder>,
) -> Result<(), deras::Error> {
    loop {
        let record = consumer.recv().await?;
        recorder.record(stamp(record.value()).0, clock.now());
    }
}

/// Looks at the run once a second.
struct Watch<'a, U> {
    load: &'a Load,
    sending: &'a Sending,
    usage: U,
    began: Option<Usage>,
    ended: Usage,
    seconds: Vec<Second>,
    by_second: Vec<(record::Latencies, record::Latencies)>,
    consumed: u64,
    kept_up: bool,
}

impl<'a, U: Fn() -> Usage> Watch<'a, U> {
    fn new(load: &'a Load, sending: &'a Sending, usage: U) -> Self {
        Self {
            load,
            sending,
            ended: usage(),
            usage,
            began: None,
            seconds: Vec::new(),
            by_second: Vec::new(),
            consumed: 0,
            kept_up: true,
        }
    }

    async fn until_the_end(&mut self, acks: &[Arc<Recorder>], reads: &[Arc<Recorder>]) {
        let end = Duration::from_nanos(self.sending.end);
        for second in 1.. {
            let at = Duration::from_secs(second).min(end);
            let left = at.saturating_sub(self.sending.clock.0.elapsed());
            tokio::time::sleep(left).await;
            self.look(acks, reads);
            if at == end || self.sending.stop.load(Ordering::Relaxed) {
                break;
            }
        }
    }

    fn look(&mut self, acks: &[Arc<Recorder>], reads: &[Arc<Recorder>]) {
        let now = self.sending.clock.now();
        let window = self.sending.window;
        let usage = (self.usage)();
        // The look at the end of a second counts for that second.
        let measured = window.from < now && now <= window.to + 500_000_000;
        if now <= window.from + 500_000_000 || self.began.is_none() {
            self.began = Some(usage);
        }
        self.ended = usage;
        let acked = record::recent(acks.iter().map(|r| &**r));
        let consumed = record::recent(reads.iter().map(|r| &**r));
        self.consumed += consumed.records;
        // By the schedule, not by what was sent: a producer that is held up
        // is behind too.
        let due = self.load.rate.map_or_else(
            || self.sending.due.load(Ordering::Relaxed),
            |rate| {
                let nanos = u128::from(now.min(self.sending.end));
                u64::try_from(nanos * u128::from(rate) / 1_000_000_000).unwrap_or(u64::MAX)
            },
        );
        let backlog = due.saturating_sub(self.consumed);
        if let Some(rate) = self.load.rate {
            self.kept_up &= !(measured && backlog > rate);
            if backlog > rate.saturating_mul(HOPELESS.as_secs()) {
                self.kept_up = false;
                self.sending.stop.store(true, Ordering::Relaxed);
            }
        }
        self.seconds.push(Second {
            at: Duration::from_nanos(now).as_secs_f64(),
            measured,
            acked: acked.records,
            consumed: consumed.records,
            backlog,
            usage,
        });
        self.by_second.push((acked.latencies, consumed.latencies));
    }

    /// Waits until everything that was acknowledged has been read, and what
    /// was handed back has come again.
    async fn drain(&mut self, acks: &[Arc<Recorder>], reads: &[Arc<Recorder>], book: &Book) {
        let started = Instant::now();
        let window =
            |recorders: &[Arc<Recorder>]| record::window(recorders.iter().map(|r| &**r)).records;
        let acked = window(acks);
        while (window(reads) < acked || !book.is_settled()) && started.elapsed() < DRAIN {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    fn outcome(self, acks: &[Arc<Recorder>], reads: &[Arc<Recorder>]) -> Outcome {
        Outcome {
            acked: record::window(acks.iter().map(|r| &**r)),
            consumed: record::window(reads.iter().map(|r| &**r)),
            due: self.sending.due_in_window.load(Ordering::Relaxed),
            failed: self.sending.failures.count.load(Ordering::Relaxed),
            first_failure: self.sending.failures.first.get().cloned(),
            seconds: self.seconds,
            by_second: self.by_second,
            usage: (self.began.unwrap_or(self.ended), self.ended),
            window: self.load.window,
            kept_up: self.kept_up,
            handled: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn producers_take_turns_at_an_even_pace() {
        let mut schedules = [0, 1].map(|next| Schedule {
            next,
            producers: 2,
            rate: 1000,
        });
        let mut due = Vec::new();
        for _ in 0..3 {
            for schedule in &mut schedules {
                due.push(schedule.due());
                schedule.advance();
            }
        }
        assert_eq!(due, [0, 1, 2, 3, 4, 5].map(|ms| ms * 1_000_000));
        assert_eq!(schedules[0].pause(7), 7, "each on its own");
        schedules[0].rate = 1_000_000;
        assert_eq!(schedules[0].pause(7), PAUSE, "many at a time");
        assert_eq!(schedules[0].pause(2 * PAUSE), 2 * PAUSE);
        // No error adds up, whatever the rate.
        let far = Schedule {
            next: 3_000_000_000,
            producers: 16,
            rate: 3,
        };
        assert_eq!(far.due(), 1_000_000_000_000_000_000);
    }
}
