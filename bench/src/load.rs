// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The load, which is the same for every system: producers that send records
//! with the time they were due in their first eight bytes, and consumers
//! that read them. What differs is behind [`System`].

use std::fmt::Display;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use tokio::runtime::Handle;
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::record::{self, Recorder, Tally, Window};
use crate::series::{Series, Watch};
use crate::server::Container;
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
/// What producers without a pace send a second while a system warms up.
pub const GENTLE_BYTES: u64 = 100_000_000;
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
const DENSE: u64 = 200_000;
/// How long what is under way may take once the producers have stopped.
pub const DRAIN: Duration = Duration::from_secs(20);
/// How much of a step passes before it is measured: a fifth.
const SETTLES: u32 = 5;
/// A step is too much for a system that has not acknowledged this share of it
/// a second after it ended, or whose consumers are a second behind.
const KEEPS_UP: f64 = 0.99;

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
pub struct Shared {
    clock: OnceLock<Clock>,
    /// Producers send nothing that is due from here on.
    until: AtomicU64,
    /// Consumers that block a thread end when it is set.
    stop: AtomicBool,
    /// Producers drop what they do when it turns true.
    gone: watch::Sender<bool>,
    /// How many records are a backlog, after which producers keep a pace.
    pub backlog: AtomicU64,
    pub sent: AtomicU64,
    pub read: AtomicU64,
    due_in_window: AtomicU64,
    failed: AtomicU64,
    first_failure: OnceLock<String>,
    /// When producers that built up a backlog began to keep a pace.
    pub paced: OnceLock<u64>,
    /// When each record was due that was acknowledged and that was read, if
    /// somebody has to compare them. No two are due at the same time.
    pub book: Option<Book>,
}

/// Which records were acknowledged, and which were read.
#[derive(Default)]
pub struct Book {
    pub acked: Mutex<Vec<u64>>,
    pub read: Mutex<Vec<u64>>,
}

pub fn note(page: &Mutex<Vec<u64>>, dues: &[u64]) {
    let mut page = page.lock().unwrap_or_else(PoisonError::into_inner);
    page.extend_from_slice(dues);
}

impl Shared {
    pub fn new(until: u64, book: Option<Book>) -> Arc<Self> {
        Arc::new(Self {
            clock: OnceLock::new(),
            until: AtomicU64::new(until),
            stop: AtomicBool::new(false),
            gone: watch::Sender::new(false),
            backlog: AtomicU64::new(u64::MAX),
            sent: AtomicU64::new(0),
            read: AtomicU64::new(0),
            due_in_window: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            first_failure: OnceLock::new(),
            paced: OnceLock::new(),
            book,
        })
    }

    /// Starts the clock, or has it go on from when another one started.
    pub fn start(&self, at: Instant) {
        let _ = self.clock.set(Clock(at));
    }

    /// Nothing that is due from now on is sent.
    pub fn end_sending(&self) {
        self.until.store(self.now(), Ordering::Relaxed);
    }

    /// Consumers stop.
    pub fn stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
    }

    /// Producers and consumers let go of everything, whatever it is.
    pub fn abandon(&self) {
        self.stop();
        self.gone.send_replace(true);
    }

    fn is_gone(&self) -> bool {
        *self.gone.borrow()
    }

    pub fn failures(&self) -> (u64, Option<String>) {
        let first = self.first_failure.get().cloned();
        (self.failed.load(Ordering::Relaxed), first)
    }

    pub fn now(&self) -> u64 {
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
    pub fn new(shared: &Arc<Shared>, recorder: &Arc<Recorder>) -> Self {
        Self {
            shared: Arc::clone(shared),
            recorder: Arc::clone(recorder),
            answered: Arc::new(AtomicU64::new(0)),
        }
    }

    /// The records that were due at `dues` were acknowledged just now.
    pub fn acked(&self, dues: &[u64]) {
        if let Some(book) = &self.shared.book {
            note(&book.acked, dues);
        }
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
    pub fn new(shared: &Arc<Shared>, recorder: &Arc<Recorder>, work: Option<Work>) -> Self {
        Self {
            shared: Arc::clone(shared),
            recorder: Arc::clone(recorder),
            work,
        }
    }

    /// Records that were due at `dues` came in just now.
    pub fn read_all(&self, dues: &[u64]) {
        if let Some(book) = &self.shared.book {
            note(&book.read, dues);
        }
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

/// How records come.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pace {
    /// As fast as the system and its consumers take them.
    Free,
    /// Records per second of all producers together.
    Fixed(u64),
    /// The same, one window after the other, until one is too much.
    Steps(&'static [u64]),
    /// This many as fast as they go, without a consumer, and then this many
    /// a second.
    Backlog { messages: u64, rate: u64 },
}

/// The load of one run.
#[derive(Clone, Copy, Debug)]
pub struct Load {
    pub value_bytes: usize,
    pub partitions: u32,
    pub producers: usize,
    pub consumers: usize,
    pub pace: Pace,
    /// How long the consumers work on a message, if they are the workers of
    /// a queue.
    pub work: Option<Duration>,
    pub warm_up: Duration,
    pub window: Duration,
}

/// What one window of a run measured.
#[derive(Debug)]
pub struct Stretch {
    pub window: Window,
    /// Records per second it was to take, if there was a number.
    pub rate: Option<u64>,
    pub acked: Tally,
    pub consumed: Tally,
    pub due: u64,
}

/// What a run measured.
#[derive(Debug)]
pub struct Outcome {
    pub stretches: Vec<Stretch>,
    pub failed: u64,
    pub first_failure: Option<String>,
    pub series: Series,
}

pub fn nanos(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

/// From when on records come at a rate, and which record is the first.
#[derive(Clone, Copy, Debug)]
struct Stage {
    rate: u64,
    from: u64,
    first: u64,
}

/// When the records of one producer are due.
#[derive(Clone, Debug)]
struct Schedule {
    next: u64,
    producers: u64,
    stages: Arc<[Stage]>,
}

impl Schedule {
    fn stage(&self) -> Stage {
        let begun = self.stages.iter().rfind(|stage| stage.first <= self.next);
        begun.or(self.stages.first()).copied().unwrap_or(Stage {
            rate: 1,
            from: u64::MAX,
            first: 0,
        })
    }

    fn due(&self) -> u64 {
        let stage = self.stage();
        let after = u128::from(self.next.saturating_sub(stage.first)) * 1_000_000_000;
        let nanos = after / u128::from(stage.rate.max(1));
        stage
            .from
            .saturating_add(u64::try_from(nanos).unwrap_or(u64::MAX))
    }

    fn pause(&self, early: u64) -> u64 {
        let apart = self.producers.saturating_mul(1_000_000_000) / self.stage().rate.max(1);
        if apart < DENSE {
            early.max(1_000_000)
        } else {
            early
        }
    }
}

impl Load {
    /// The rates, and from when on each is.
    fn stages(&self) -> Option<Arc<[Stage]>> {
        let only = |rate| Stage {
            rate,
            from: 0,
            first: 0,
        };
        match self.pace {
            Pace::Free | Pace::Backlog { .. } => None,
            Pace::Fixed(rate) => Some([only(rate)].into()),
            Pace::Steps(rates) => {
                let mut stages = vec![only(*rates.first()?)];
                let mut from = nanos(self.warm_up);
                for &rate in rates {
                    let last = *stages.last()?;
                    let sent = u128::from(from - last.from) * u128::from(last.rate);
                    let first = last.first + u64::try_from(sent / 1_000_000_000).ok()?;
                    stages.push(Stage { rate, from, first });
                    from += nanos(self.window);
                }
                Some(stages.into())
            }
        }
    }

    /// What is measured, each with its rate if it has one.
    fn windows(&self) -> Vec<(Window, Option<u64>)> {
        let from = nanos(self.warm_up);
        let window = nanos(self.window);
        let whole = |rate| {
            let to = from + window;
            vec![(Window { from, to }, rate)]
        };
        match self.pace {
            Pace::Free => whole(None),
            Pace::Fixed(rate) => whole(Some(rate)),
            Pace::Backlog { .. } => Vec::new(),
            Pace::Steps(rates) => {
                let steps = rates.iter().zip(0_u64..).map(|(&rate, step)| {
                    let begins = from + step * window;
                    let window = Window {
                        from: begins + window / u64::from(SETTLES),
                        to: begins + window,
                    };
                    (window, Some(rate))
                });
                steps.collect()
            }
        }
    }

    pub fn recorders(&self, count: usize) -> Vec<Arc<Recorder>> {
        let windows: Vec<_> = self.windows().into_iter().map(|(w, _)| w).collect();
        let recorders = (0..count).map(|_| Arc::new(Recorder::over(windows.clone())));
        recorders.collect()
    }

    /// The partitions of one of `of` clients. Whoever sends to a queue or
    /// works on it does so with all of it.
    pub fn own(&self, index: usize, of: usize) -> Vec<u32> {
        let all = 0..self.partitions;
        all.filter(|p| self.work.is_some() || *p as usize % of == index)
            .collect()
    }
}

/// Starts the consumers. Each is ready once this returns.
pub async fn consumers<S: System>(
    system: &S,
    load: &Load,
    shared: &Arc<Shared>,
    recorders: &[Arc<Recorder>],
) -> Result<JoinSet<Result<(), String>>, String> {
    let work = load.work.map(Work::new);
    let mut reading = JoinSet::new();
    for (index, recorder) in recorders.iter().enumerate() {
        let to = Reads::new(shared, recorder, work.clone());
        let could_not = |e: String| format!("a consumer could not start: {e}");
        let partitions = load.own(index, load.consumers);
        if work.is_some() {
            let worker = system.worker(index, partitions, to).await;
            reading.spawn(worker.map_err(could_not)?);
        } else {
            let source = system.source(partitions, to).await;
            reading.spawn(source.map_err(could_not)?);
        }
    }
    Ok(reading)
}

/// The producers, with a connection each, before they send anything.
pub struct Producers<K> {
    sinks: Vec<(K, Answers)>,
    noise: Arc<Vec<u8>>,
    bounds: Bounds,
}

impl<K: Sink> Producers<K> {
    pub async fn connect<S: System<Sink = K>>(
        system: &S,
        load: &Load,
        shared: &Arc<Shared>,
        recorders: &[Arc<Recorder>],
    ) -> Result<Self, String> {
        let mut sinks = Vec::new();
        for (index, recorder) in recorders.iter().enumerate() {
            let answers = Answers::new(shared, recorder);
            let sink = system.sink(load.own(index, load.producers), answers.clone());
            let sink = sink
                .await
                .map_err(|e| format!("a producer could not start: {e}"))?;
            sinks.push((sink, answers));
        }
        let mut noise = vec![0; NOISE + load.value_bytes];
        fastrand::fill(&mut noise);
        let behind = match (load.pace, load.work) {
            (Pace::Backlog { .. }, _) => usize::MAX,
            (_, Some(_)) => WAITING,
            (_, None) => BEHIND_BYTES / load.value_bytes,
        };
        let windows = load.windows().into_iter().map(|(window, _)| window);
        Ok(Self {
            sinks,
            noise: Arc::new(noise),
            bounds: Bounds {
                in_flight: (IN_FLIGHT_BYTES / load.value_bytes)
                    .min(system.in_flight(load.value_bytes)) as u64,
                behind: behind as u64,
                keeps: system.keeps(),
                windows: windows.collect(),
                value_bytes: load.value_bytes.max(STAMP),
                after_backlog: match load.pace {
                    Pace::Backlog { rate, .. } => Some(rate),
                    _ => None,
                },
                gentle: match load.pace {
                    Pace::Free => Some(Gentle {
                        until: nanos(load.warm_up),
                        rate: GENTLE_BYTES / load.value_bytes as u64,
                    }),
                    _ => None,
                },
            },
        })
    }

    /// Sends on a thread for each. The first record is due at `from`.
    pub fn send(self, load: &Load, from: u64) -> Vec<thread::JoinHandle<()>> {
        let stages = load.stages().map(|stages| {
            let later = stages.iter().map(|stage| Stage {
                from: stage.from + from,
                ..*stage
            });
            later.collect::<Arc<[_]>>()
        });
        let sending = self
            .sinks
            .into_iter()
            .zip(0_u64..)
            .map(|((sink, answers), next)| {
                let schedule = stages.clone().map(|stages| Schedule {
                    next,
                    producers: load.producers as u64,
                    stages,
                });
                let (noise, bounds) = (Arc::clone(&self.noise), self.bounds.clone());
                let (handle, producers) = (Handle::current(), load.producers as u64);
                thread::spawn(move || {
                    let turn = Turn {
                        index: next,
                        producers,
                    };
                    let producing = produce(sink, schedule, turn, &answers, &noise, &bounds);
                    handle.block_on(producing);
                })
            });
        sending.collect()
    }
}

/// Waits for the threads of producers to end.
pub async fn joined(threads: Vec<thread::JoinHandle<()>>) -> Result<(), String> {
    let all = move || threads.into_iter().all(|t| t.join().is_ok());
    match tokio::task::spawn_blocking(all).await {
        Ok(true) => Ok(()),
        _ => Err("a producer panicked".into()),
    }
}

/// Runs `load` against `system`, whose server is in `container`.
pub async fn run<S: System>(
    system: &S,
    load: &Load,
    container: Container,
) -> Result<Outcome, String> {
    let windows = load.windows();
    let end = windows.last().map_or(0, |(window, _)| window.to);
    let shared = Shared::new(end, None);
    let (acks, reads) = (
        load.recorders(load.producers),
        load.recorders(load.consumers),
    );
    let mut reading = consumers(system, load, &shared, &reads).await?;
    let producers = Producers::connect(system, load, &shared, &acks).await?;
    shared.start(Instant::now());
    let watch = Watch::start(&shared, &acks, &reads, container);
    let threads = producers.send(load, 0);

    let count = |of: &[Arc<Recorder>], at| record::window_at(of.iter().map(|r| &**r), at).records;
    let due = |window: Window, rate: u64| rate * (window.to - window.from) / 1_000_000_000;
    let mut measured = 1;
    if let Pace::Steps(_) = load.pace {
        for (step, &(window, rate)) in windows.iter().enumerate() {
            measured = step + 1;
            until(&shared, window.to + 1_000_000_000).await;
            let rate = rate.unwrap_or_default();
            let read = shared.read.load(Ordering::Relaxed);
            let behind = shared.sent.load(Ordering::Relaxed).saturating_sub(read);
            let acked = count(&acks, step) as f64;
            if acked < KEEPS_UP * due(window, rate) as f64 || behind > rate {
                shared.end_sending();
                break;
            }
        }
    }
    joined(threads).await?;
    let all = |of: &[Arc<Recorder>]| (0..measured).map(|at| count(of, at)).sum::<u64>();
    let (sent, started) = (all(&acks), Instant::now());
    let (mut read, mut news) = (all(&reads), Instant::now());
    while read < sent && started.elapsed() < DRAIN {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let now = all(&reads);
        if now > read {
            (read, news) = (now, Instant::now());
        }
        // What was lost never comes.
        if !system.keeps() && news.elapsed() > DRAIN / 10 {
            break;
        }
    }
    shared.stop();
    let series = watch.end().await?;
    if let Some(Ok(Err(error))) = reading.try_join_next() {
        return Err(format!("a consumer stopped: {error}"));
    }
    reading.shutdown().await;
    let (failed, first_failure) = shared.failures();
    let stretches = windows.into_iter().take(measured).enumerate();
    let stretches = stretches.map(|(at, (window, rate))| Stretch {
        window,
        rate,
        acked: record::window_at(acks.iter().map(|r| &**r), at),
        consumed: record::window_at(reads.iter().map(|r| &**r), at),
        due: match load.pace {
            Pace::Steps(_) => rate.map_or(0, |rate| due(window, rate)),
            _ => shared.due_in_window.load(Ordering::Relaxed),
        },
    });
    Ok(Outcome {
        stretches: stretches.collect(),
        failed,
        first_failure,
        series,
    })
}

/// Sleeps until the clock of `shared` says `at`.
pub async fn until(shared: &Shared, at: u64) {
    let left = at.saturating_sub(shared.now());
    tokio::time::sleep(Duration::from_nanos(left)).await;
}

#[derive(Clone)]
struct Bounds {
    in_flight: u64,
    behind: u64,
    keeps: bool,
    windows: Vec<Window>,
    value_bytes: usize,
    /// How many a second follow a backlog.
    after_backlog: Option<u64>,
    /// How a load without a pace of its own begins.
    gentle: Option<Gentle>,
}

/// What producers keep to while the system warms up, so that it is warm when
/// they let go and the disk has nothing left to put away.
#[derive(Clone, Copy, Debug)]
struct Gentle {
    until: u64,
    /// Records a second of all producers together.
    rate: u64,
}

impl Gentle {
    /// When a producer that sent `sent` records may send the next, if that
    /// is not now.
    fn next(self, now: u64, sent: u64, producers: u64) -> Option<u64> {
        let due = u128::from(sent) * u128::from(producers) * 1_000_000_000;
        let due = due / u128::from(self.rate.max(1));
        let due = u64::try_from(due).unwrap_or(u64::MAX).min(self.until);
        (due > now).then_some(due)
    }
}

/// Which of the producers one is.
#[derive(Clone, Copy)]
struct Turn {
    index: u64,
    producers: u64,
}

/// Sends the records of one producer, and waits until they are answered.
async fn produce(
    mut sink: impl Sink,
    mut schedule: Option<Schedule>,
    turn: Turn,
    answers: &Answers,
    noise: &[u8],
    bounds: &Bounds,
) {
    let shared = &answers.shared;
    let mut gone = shared.gone.subscribe();
    let mut sent = 0_u64;
    let mut now = 0;
    let under_way = |sent: u64| sent.saturating_sub(answers.answered.load(Ordering::Acquire));
    loop {
        // Looking at the clock takes as long as much of the rest. Without a
        // schedule nothing depends on it to the microsecond.
        if schedule.is_some() || sent.is_multiple_of(GLANCE) {
            now = shared.now();
        }
        if let (None, Some(rate)) = (&schedule, bounds.after_backlog)
            && shared.sent.load(Ordering::Relaxed) >= shared.backlog.load(Ordering::Relaxed)
        {
            let from = *shared.paced.get_or_init(|| now);
            let stage = Stage {
                rate,
                from,
                first: 0,
            };
            schedule = Some(Schedule {
                next: turn.index,
                producers: turn.producers,
                stages: [stage].into(),
            });
        }
        if let Some(gentle) = bounds.gentle
            && let Some(next) = gentle.next(now, sent, turn.producers)
        {
            now = shared.now();
            if next > now {
                flush(&mut sink, shared).await;
                thread::sleep(Duration::from_nanos((next - now).max(1_000_000)));
                now = shared.now();
            }
        }
        let due = schedule.as_ref().map_or(now, Schedule::due);
        let until = shared.until.load(Ordering::Relaxed);
        if due >= until || now >= until.saturating_add(until / 2) || shared.is_gone() {
            break;
        }
        let early = due.saturating_sub(now);
        if early > 0 {
            flush(&mut sink, shared).await;
            let pause = schedule.as_ref().map_or(early, |s| s.pause(early));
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
            let until = shared.until.load(Ordering::Relaxed);
            if shared.now() > until.saturating_add(nanos(DRAIN)) || shared.is_gone() {
                shared.fail(under_way(sent), "no answer came");
                return;
            }
            thread::sleep(if free_running { LONG_PAUSE } else { PAUSE });
            now = shared.now();
        }
        // Without a schedule, a record is due when there is room for it.
        let due = schedule.as_ref().map_or(now, Schedule::due);
        if let Some(schedule) = &mut schedule {
            schedule.next += schedule.producers;
        }
        if bounds.windows.iter().any(|window| window.holds(due)) {
            shared.due_in_window.fetch_add(1, Ordering::Relaxed);
        }
        let mut value = Vec::with_capacity(bounds.value_bytes);
        value.extend_from_slice(&due.to_le_bytes());
        let at = fastrand::usize(..NOISE);
        value.extend_from_slice(&noise[at..at + bounds.value_bytes - STAMP]);
        sent += 1;
        shared.sent.fetch_add(1, Ordering::Relaxed);
        let sending = tokio::select! {
            biased;
            done = sink.send(due, value) => done,
            _ = gone.wait_for(|gone| *gone) => break,
        };
        if let Err(error) = sending {
            answers.failed(1, error);
        }
    }
    if shared.is_gone() {
        return;
    }
    flush(&mut sink, shared).await;
    let started = Instant::now();
    while under_way(sent) > 0 && !shared.is_gone() {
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
    fn producers_go_gently_until_the_system_is_warm() {
        let gentle = Gentle {
            until: 5_000_000_000,
            rate: 1000,
        };
        assert_eq!(gentle.next(0, 0, 4), None);
        assert_eq!(gentle.next(0, 1, 4), Some(4_000_000));
        assert_eq!(gentle.next(4_000_000, 1, 4), None);
        // Whoever is ahead when it is warm waits no longer.
        assert_eq!(gentle.next(1, u64::MAX, 4), Some(5_000_000_000));
        assert_eq!(gentle.next(5_000_000_000, u64::MAX, 4), None);
    }

    #[test]
    fn producers_take_turns_at_an_even_pace() {
        let schedule = |rate| Schedule {
            next: 1,
            producers: 2,
            stages: [Stage {
                rate,
                from: 0,
                first: 0,
            }]
            .into(),
        };
        assert_eq!(schedule(1000).due(), 1_000_000);
        assert_eq!(schedule(1000).pause(7), 7, "each on its own");
        assert_eq!(schedule(1_000_000).pause(7), 1_000_000, "many at a time");
    }

    #[test]
    fn steps_follow_each_other_without_a_gap() {
        let load = Load {
            value_bytes: 100,
            partitions: 1,
            producers: 1,
            consumers: 1,
            pace: Pace::Steps(&[10, 100]),
            work: None,
            warm_up: Duration::from_secs(2),
            window: Duration::from_secs(5),
        };
        let mut schedule = Schedule {
            next: 0,
            producers: 1,
            stages: load.stages().unwrap(),
        };
        let mut due_at = |next| {
            schedule.next = next;
            schedule.due() / 1_000_000
        };
        // 20 in the warm-up, 50 in the first step, and then ten times as many.
        assert_eq!([0, 19, 20, 69].map(&mut due_at), [0, 1900, 2000, 6900]);
        assert_eq!([70, 71, 569].map(&mut due_at), [7000, 7010, 11_990]);
        let windows = load.windows();
        assert_eq!(windows[1].0.from, 8_000_000_000, "a fifth goes by first");
        assert_eq!((windows[1].0.to, windows[1].1), (12_000_000_000, Some(100)));
    }

    #[test]
    fn a_value_says_when_it_was_due() {
        let mut value = 77_u64.to_le_bytes().to_vec();
        value.push(1);
        assert_eq!(due(&value), 77);
        assert_eq!(due(&[1]), 0);
    }
}
