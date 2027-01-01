// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What a steady load does not show: consumers that come late to a backlog,
//! and a server that is killed.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use futures_util::future::join_all;
use tokio::time::{sleep, timeout};

use crate::load::{
    Answers, Book, DRAIN, Load, Pace, Producers, Reads, Shared, Sink, System, consumers, joined,
    nanos, note, until,
};
use crate::record::Recorder;
use crate::results::Percentiles;
use crate::series::{Series, Watch};
use crate::server::Container;
use crate::systems::AGAIN;
use crate::work::Work;

const SECOND: u64 = 1_000_000_000;
/// How long building up a backlog may take. What is there then is it.
const FILL: Duration = Duration::from_secs(60);
/// How long producers keep their pace before and after what is measured.
const CALM: u64 = 5 * SECOND;
/// How long consumers may take to catch up.
const CATCH_UP: u64 = 120 * SECOND;
/// How long a server may take until it serves again.
const BACK: u64 = 90 * SECOND;
/// How long producers go on after that.
const STEADY: u64 = 10 * SECOND;
/// How long a message that a dead worker held may take to come to another.
/// The longest of the systems hides it for 60 seconds.
const COMES_BACK: Duration = Duration::from_secs(90);
/// A consumer that has read nothing new for this long has read everything.
const QUIET: Duration = Duration::from_secs(5);
/// How long the first try to send to a server that starts may take. The
/// next may take twice as long, and so on.
const PATIENCE: Duration = Duration::from_secs(1);

/// Consumers that came to a backlog.
#[derive(Debug)]
pub struct CaughtUp {
    /// Messages that waited when they came.
    pub waiting: u64,
    /// When they came, in seconds since the load started.
    pub came: f64,
    /// How long they took until they were with the producers, connecting
    /// included. None if they never were.
    pub seconds: Option<f64>,
    /// Messages a second they read in that time.
    pub rate: f64,
    /// How long acks took before they came and while they caught up.
    pub before: Percentiles,
    pub during: Percentiles,
    pub failed: u64,
    pub first_failure: Option<String>,
    pub series: Series,
}

pub async fn catch_up<S: System>(
    system: &S,
    load: &Load,
    container: Container,
) -> Result<CaughtUp, String> {
    let Pace::Backlog { messages, rate } = load.pace else {
        return Err("there is no backlog to catch up with".to_owned());
    };
    let shared = Shared::new(u64::MAX, None);
    shared.backlog.store(messages, Ordering::Relaxed);
    let (acks, reads) = (
        load.recorders(load.producers),
        load.recorders(load.consumers),
    );
    let producers = Producers::connect(system, load, &shared, &acks).await?;
    shared.start(Instant::now());
    let watch = Watch::start(&shared, &acks, &reads, container);
    let threads = producers.send(load, 0);
    let paced = loop {
        if let Some(&paced) = shared.paced.get() {
            break paced;
        }
        if shared.now() > nanos(FILL) {
            shared.backlog.store(0, Ordering::Relaxed);
        }
        sleep(AGAIN).await;
    };
    until(&shared, paced + CALM).await;
    let came = shared.now();
    let behind = || {
        let sent = shared.sent.load(Ordering::Relaxed);
        sent.saturating_sub(shared.read.load(Ordering::Relaxed))
    };
    let waiting = behind();
    let mut reading = consumers(system, load, &shared, &reads).await?;
    let caught = loop {
        if behind() <= rate / 2 {
            break Some(shared.now());
        }
        if let Some(Ok(Err(error))) = reading.try_join_next() {
            return Err(format!("a consumer stopped: {error}"));
        }
        if shared.now() > came + CATCH_UP {
            break None;
        }
        sleep(Duration::from_millis(5)).await;
    };
    let done = caught.unwrap_or_else(|| shared.now());
    let read = shared.read.load(Ordering::Relaxed);
    until(&shared, done + CALM).await;
    shared.end_sending();
    joined(threads).await?;
    let ended = Instant::now();
    while behind() > 0 && caught.is_some() && ended.elapsed() < DRAIN {
        sleep(AGAIN).await;
    }
    shared.stop();
    let series = watch.end().await?;
    reading.shutdown().await;
    let seconds = |nanos: u64| nanos as f64 / SECOND as f64;
    let (failed, first_failure) = shared.failures();
    Ok(CaughtUp {
        waiting,
        came: seconds(came),
        seconds: caught.map(|caught| seconds(caught - came)),
        rate: read as f64 / seconds(done - came),
        // A second for what was under way when the pace began.
        before: Percentiles::of(&series.acks_between(paced + SECOND, came)),
        during: Percentiles::of(&series.acks_between(came, done + SECOND)),
        failed,
        first_failure,
        series,
    })
}

/// A server that was killed under load, and started again at once.
#[derive(Debug)]
pub struct Restarted {
    /// When it was killed, in seconds since the load started.
    pub killed: f64,
    /// Seconds from then until a message of a new producer was acknowledged,
    /// and until new consumers read again.
    pub to_ack: Option<f64>,
    pub to_read: Option<f64>,
    /// Messages that were acknowledged, and those of them that never came.
    pub acked: u64,
    pub lost: u64,
    /// Messages that came more than once.
    pub again: u64,
    pub series: Series,
}

/// Waits until `page` has something, and says when that was.
async fn first(page: &Mutex<Vec<u64>>, shared: &Shared) -> u64 {
    let empty = || {
        page.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    };
    while empty() {
        sleep(Duration::from_millis(1)).await;
    }
    shared.now()
}

fn copy(page: &Mutex<Vec<u64>>) -> Vec<u64> {
    page.lock().unwrap_or_else(PoisonError::into_inner).clone()
}

pub async fn restart<S: System>(
    system: &S,
    load: &Load,
    container: Container,
) -> Result<Restarted, String> {
    let begun = Instant::now();
    let shared = || {
        let shared = Shared::new(u64::MAX, Some(Book::default()));
        shared.start(begun);
        shared
    };
    let before = shared();
    let (acks, reads) = (
        load.recorders(load.producers),
        load.recorders(load.consumers),
    );
    let mut reading = consumers(system, load, &before, &reads).await?;
    let producers = Producers::connect(system, load, &before, &acks).await?;
    let from = before.now();
    let watch = Watch::start(&before, &acks, &reads, container.clone());
    let threads = producers.send(load, from);
    until(&before, from + nanos(load.warm_up)).await;
    if let Some(Ok(Err(error))) = reading.try_join_next() {
        return Err(format!("a consumer stopped: {error}"));
    }

    let after = shared();
    let killed = after.now();
    let start = tokio::task::spawn_blocking(move || container.kill_and_start());
    start.await.map_err(|e| e.to_string())??;
    before.abandon();
    // What it was doing goes with it, whether it can end or not.
    reading.abort_all();
    let again = join_all((0..load.consumers).map(|index| {
        let recorder = &reads[index];
        read_on(system, load, index, &after, recorder)
    }));
    let books: Vec<&Book> = [&before, &after]
        .iter()
        .filter_map(|shared| shared.book.as_ref())
        .collect();
    let observed = async {
        let read = async {
            let page = &after.book.as_ref()?.read;
            let limit = Duration::from_nanos(BACK);
            timeout(limit, first(page, &after)).await.ok()
        };
        let write = write_on(system, load, &after, &acks, killed);
        let (read_at, acked_at) = tokio::join!(read, write);
        // What a queue still has comes to the workers that are there now.
        let times = match load.work {
            Some(_) => everything(&books).await,
            None => HashMap::new(),
        };
        Ok::<_, String>((read_at, acked_at?, times))
    };
    let (read_at, acked_at, mut times) = tokio::select! {
        observed = observed => observed?,
        _ = again => return Err("the consumers ended".to_owned()),
    };
    drop(threads);
    let acked = acked_by(&books);
    if load.work.is_none() {
        // Everything is still there, and is read once more from its first
        // message.
        after.stop();
        times = read_once(system, load, &acked).await?;
    }
    after.stop();
    let series = watch.end().await?;
    let seconds = |at: u64| at.saturating_sub(killed) as f64 / SECOND as f64;
    Ok(Restarted {
        killed: killed as f64 / SECOND as f64,
        to_ack: acked_at.map(seconds),
        to_read: read_at.map(seconds),
        acked: acked.len() as u64,
        lost: acked.iter().filter(|due| !times.contains_key(due)).count() as u64,
        again: times.values().filter(|&&times| times > 1).count() as u64,
        series,
    })
}

/// A consumer that starts again whenever it ends.
async fn read_on<S: System>(
    system: &S,
    load: &Load,
    index: usize,
    shared: &Arc<Shared>,
    recorder: &Arc<Recorder>,
) {
    let partitions = load.own(index, load.consumers);
    let work = load.work.map(Work::new);
    loop {
        let to = Reads::new(shared, recorder, work.clone());
        // Its error is that of a server that is not back yet.
        if work.is_some() {
            if let Ok(worker) = system.worker(index, partitions.clone(), to).await {
                let _ = worker.await;
            }
        } else if let Ok(source) = system.source(partitions.clone(), to).await {
            let _ = source.await;
        }
        sleep(AGAIN).await;
    }
}

/// Sends one message until it is acknowledged, and then as many as before.
/// Returns when the first was.
async fn write_on<S: System>(
    system: &S,
    load: &Load,
    shared: &Arc<Shared>,
    acks: &[Arc<Recorder>],
    killed: u64,
) -> Result<Option<u64>, String> {
    let mut patience = PATIENCE;
    let first = loop {
        if shared.now() > killed + BACK {
            return Ok(None);
        }
        let tried = timeout(patience, one(system, load, shared, &acks[0])).await;
        match tried {
            Ok(Ok(at)) => break at,
            Ok(Err(_)) => {}
            Err(_) => patience = (patience * 2).min(PATIENCE * 16),
        }
        sleep(AGAIN).await;
    };
    let producers = Producers::connect(system, load, shared, acks).await?;
    let from = shared.now();
    let threads = producers.send(load, from);
    until(shared, from + STEADY).await;
    shared.end_sending();
    joined(threads).await?;
    Ok(Some(first))
}

/// Sends one message with a producer of its own.
async fn one<S: System>(
    system: &S,
    load: &Load,
    shared: &Arc<Shared>,
    recorder: &Arc<Recorder>,
) -> Result<u64, String> {
    let own = Shared::new(u64::MAX, Some(Book::default()));
    let answers = Answers::new(&own, recorder);
    let mut sink = system.sink(load.own(0, load.producers), answers).await?;
    let due = shared.now();
    let mut value = due.to_le_bytes().to_vec();
    value.resize(load.value_bytes, 0);
    sink.send(due, value).await?;
    sink.flush().await?;
    let page = own.book.as_ref().map(|book| &book.acked);
    let page = page.ok_or("nothing is written down")?;
    let at = first(page, shared).await;
    if let Some(book) = &shared.book {
        note(&book.acked, &[due]);
    }
    // Some wait for their connection to end.
    tokio::task::spawn_blocking(move || drop(sink));
    Ok(at)
}

fn acked_by(books: &[&Book]) -> HashSet<u64> {
    books.iter().flat_map(|book| copy(&book.acked)).collect()
}

/// How often each message was read, once all that were acknowledged were or
/// it has taken too long.
async fn everything(books: &[&Book]) -> HashMap<u64, u32> {
    let started = Instant::now();
    let acked = acked_by(books);
    loop {
        let mut times = HashMap::new();
        for due in books.iter().flat_map(|book| copy(&book.read)) {
            *times.entry(due).or_default() += 1;
        }
        let all = acked.iter().all(|due| times.contains_key(due));
        if all || started.elapsed() > COMES_BACK {
            return times;
        }
        sleep(Duration::from_millis(500)).await;
    }
}

/// Reads all partitions from their first message, and says how often each
/// message is there.
async fn read_once<S: System>(
    system: &S,
    load: &Load,
    acked: &HashSet<u64>,
) -> Result<HashMap<u64, u32>, String> {
    let shared = Shared::new(u64::MAX, Some(Book::default()));
    shared.start(Instant::now());
    let reads = load.recorders(load.consumers);
    let mut reading = consumers(system, load, &shared, &reads).await?;
    let (mut read, mut news) = (0, Instant::now());
    while news.elapsed() < QUIET {
        sleep(AGAIN).await;
        let now = shared.read.load(Ordering::Relaxed);
        if now > read {
            (read, news) = (now, Instant::now());
        }
    }
    shared.stop();
    let ended = reading.try_join_next();
    reading.abort_all();
    if let (Some(Ok(Err(error))), true) = (ended, (read as usize) < acked.len()) {
        return Err(format!("a consumer stopped: {error}"));
    }
    let mut times = HashMap::new();
    for due in shared.book.iter().flat_map(|book| copy(&book.read)) {
        *times.entry(due).or_default() += 1;
    }
    Ok(times)
}
