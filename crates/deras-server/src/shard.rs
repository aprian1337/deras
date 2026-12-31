// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! One shard: a single-threaded compio runtime pinned to a core, serving the
//! native protocol on the shared port and its own until SIGTERM, then
//! draining its connections.

use std::cell::{Cell, RefCell};
use std::future::{Future, poll_fn};
use std::net::TcpListener;
use std::num::NonZeroU16;
use std::path::{Path, PathBuf};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::task::{Poll, Waker};
use std::time::Duration;

use deras_io::compio::{
    ActiveDriver, CompioFs, CompioListener, Driver, active_driver, os_seeded_rng, pinned_runtime,
    runtime,
};
use deras_io::mem::MemFs;
use deras_io::{Fs, Instant, Listener, Stream, write_all};
use deras_meta::StoreOptions;
use deras_proto::ShardId;
use deras_proto::error::ErrorCode;
use deras_storage::LogConfig;

use crate::ahead::Ahead;
use crate::config::Node;
use crate::conn::{self, Limits, Session, Step};
use crate::cpus;
use crate::engine::{DataConfig, Meta, MetaConfig, OpenPartition, Partitions, Pool, View};
use crate::listen::Listeners;
use crate::log;
use crate::shutdown::{Either, Shutdown, StopFlag, first, poll_once};
use crate::watchdog::Pulse;

mod hub;

pub(crate) use hub::Ring;
use hub::{ConnId, Hub};

/// Connections one shard serves at once. Past this, it stops accepting
/// until one closes, and new clients wait in the listen backlog.
pub(crate) const MAX_CONNECTIONS: usize = 10_000;

/// How long a stopping connection waits for the work in flight to finish
/// before it ends what is left with `shutting_down`.
const DRAIN_GRACE: Duration = Duration::from_secs(1);

/// How often a shard looks whether the connections it drains are done.
const DRAIN_POLL: Duration = Duration::from_millis(5);

/// How long a stopping shard may take to close its partitions.
pub(crate) const CLOSE_TIMEOUT: Duration = Duration::from_secs(30);

/// Each connection starts with this much room to read into. It grows to fit
/// a larger frame as its bytes arrive, and shrinks back once the frame is
/// handled, so an idle connection holds little.
const READ_BUFFER: usize = 8 * 1024;

/// A connection that sent frames as large as this gets the room for another
/// one at once.
const PROVEN: usize = 256 * 1024;

/// What one shard needs from the node configuration.
#[derive(Debug)]
pub(crate) struct Config {
    pub(crate) index: usize,
    /// The CPU to pin the shard's thread to, unless it shares its process
    /// with other work.
    pub(crate) core: Option<usize>,
    pub(crate) listeners: Listeners,
    /// The shared port, and each shard's own, for `Metadata`.
    pub(crate) port: u16,
    pub(crate) ports: Vec<u16>,
    pub(crate) driver: Driver,
    pub(crate) drain_timeout: Duration,
    /// The heartbeat the watchdog reads, when systemd asked for a watchdog.
    pub(crate) pulse: Option<Pulse>,
    /// The directory the streams are in, whose free space is watched;
    /// `None` if they are in memory.
    pub(crate) data_dir: Option<PathBuf>,
    pub(crate) stop: Stop,
    pub(crate) data: DataConfig,
    /// When the node's clock starts, the same for every shard: work that
    /// moves between shards carries its deadlines with it.
    pub(crate) epoch: std::time::Instant,
    pub(crate) ahead: Arc<Ahead>,
    /// This shard's end of the rings.
    pub(crate) ring: Ring,
    /// How this shard learns what it serves at startup.
    pub(crate) boot: Boot,
    pub(crate) stops: Arc<Stops>,
}

/// Gives each shard the file system the node keeps its streams on.
///
/// The binary runs on [`Direct`]; the crash tests put a layer over the same
/// files that leaves syncs out.
pub trait Disk: Clone + Send + 'static {
    /// The file system, with the data directory as its root.
    type Fs: Fs + Clone + 'static;

    /// The file system for one shard, on whose thread this is called.
    fn open(&self) -> Self::Fs;

    /// What the logs of new partitions start from.
    fn log(&self) -> LogConfig {
        LogConfig::DEFAULT
    }
}

/// What a partition's segment allocates ahead when it is in memory, where
/// allocating means writing zeros.
const MEMORY_PREALLOCATE: u32 = 1_048_576;

/// The files of a directory, as the operating system has them.
#[derive(Clone, Debug)]
pub struct Direct(pub PathBuf);

impl Disk for Direct {
    type Fs = CompioFs;

    fn open(&self) -> CompioFs {
        CompioFs::new(&self.0)
    }
}

/// Files in memory, gone with the node. Only for a node of one shard, since
/// they cannot be shared between threads.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Memory;

impl Disk for Memory {
    type Fs = MemFs;

    fn open(&self) -> MemFs {
        MemFs::new()
    }

    fn log(&self) -> LogConfig {
        let mut log = LogConfig::DEFAULT;
        log.segment.preallocate_bytes = MEMORY_PREALLOCATE;
        log
    }
}

/// What makes a shard drain and end.
#[derive(Clone, Debug)]
pub(crate) enum Stop {
    /// SIGTERM, for a node with a process of its own.
    Signal,
    /// Whoever runs the node inside its process.
    Flag(Arc<StopFlag>),
}

/// What a shard serves when it starts.
#[derive(Debug)]
pub(crate) struct Start {
    view: Arc<View>,
    partitions: Vec<OpenPartition>,
}

/// How a shard learns what it serves: shard 0 opens the node's metadata
/// and tells every other shard.
#[derive(Debug)]
pub(crate) enum Boot {
    /// Shard 0, with a sender to each other shard, in shard order.
    Meta(Vec<mpsc::Sender<Start>>),
    /// Every other shard.
    Wait(mpsc::Receiver<Start>),
}

/// How far the shards of a node are with stopping.
///
/// A shard keeps its partitions open until every shard has finished its
/// connections, whose requests may be for any of them, and the shard that
/// closes its partitions last marks the stop as clean.
#[derive(Debug)]
pub(crate) struct Stops {
    shards: usize,
    drained: AtomicUsize,
    closed: AtomicUsize,
}

impl Stops {
    pub(crate) fn new(shards: usize) -> Arc<Self> {
        Arc::new(Self {
            shards,
            drained: AtomicUsize::new(0),
            closed: AtomicUsize::new(0),
        })
    }

    /// Notes that a shard has no connections left, and waits until none has.
    async fn all_drained(&self) {
        self.drained.fetch_add(1, Ordering::AcqRel);
        while self.drained.load(Ordering::Acquire) < self.shards {
            compio::time::sleep(DRAIN_POLL).await;
        }
    }

    /// Notes that a shard closed all of its partitions, and says whether it
    /// was the last.
    fn closed(&self) -> bool {
        self.closed.fetch_add(1, Ordering::AcqRel) + 1 == self.shards
    }
}

/// What a shard thread tells the main thread while it runs.
#[derive(Debug)]
pub(crate) enum Event {
    /// The shard was asked to stop and started draining.
    Stopping,
    /// The shard thread ended, cleanly or not.
    Exited { index: usize, clean: bool },
}

/// What the node gives each shard to start.
#[derive(Debug)]
pub(crate) struct Wiring {
    pub(crate) listeners: Listeners,
    pub(crate) port: u16,
    pub(crate) ports: Vec<u16>,
    pub(crate) pulse: Option<Pulse>,
    pub(crate) epoch: std::time::Instant,
    pub(crate) ahead: Arc<Ahead>,
    pub(crate) ring: Ring,
    pub(crate) boot: Boot,
    pub(crate) stops: Arc<Stops>,
}

impl Config {
    pub(crate) fn new(node: &Node, index: usize, wiring: Wiring) -> Self {
        let mut data = DataConfig::DEFAULT;
        data.space = node.space;
        // The rate is the node's, for its one disk.
        data.scrub_bytes_per_sec = node.scrub_bytes_per_sec.div_ceil(node.shards.max(1) as u64);
        Self {
            index,
            core: Some(cpus::of_shard(index, node.cores.get())),
            listeners: wiring.listeners,
            port: wiring.port,
            ports: wiring.ports,
            driver: node.driver,
            drain_timeout: node.drain_timeout,
            pulse: wiring.pulse,
            data_dir: Some(node.data_dir.clone()),
            stop: Stop::Signal,
            data,
            epoch: wiring.epoch,
            ahead: wiring.ahead,
            ring: wiring.ring,
            boot: wiring.boot,
            stops: wiring.stops,
        }
    }
}

/// The boot channels of `shards` shards, in shard order.
pub(crate) fn boots(shards: usize) -> Vec<Boot> {
    let (senders, receivers): (Vec<_>, Vec<_>) = (1..shards).map(|_| mpsc::channel()).unzip();
    core::iter::once(Boot::Meta(senders))
        .chain(receivers.into_iter().map(Boot::Wait))
        .collect()
}

/// The node's time, `ahead` of the machine's, as milliseconds since the Unix
/// epoch, for record timestamps and the metadata log.
fn wall_ms(ahead: Duration) -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            i64::try_from(since.saturating_add(ahead).as_millis()).unwrap_or(i64::MAX)
        })
}

/// Runs the shard until it is asked to stop, and a drain. Sends `Ok(())` on
/// `ready` once it listens and can be stopped, or `Err` with a message if it
/// cannot start, and [`Event::Stopping`] on `events` when it is asked to
/// stop.
pub(crate) fn run(
    config: Config,
    disk: &impl Disk,
    ready: &mpsc::Sender<Result<(), String>>,
    events: &mpsc::Sender<Event>,
) -> Result<(), ()> {
    let built = match config.core {
        Some(core) => pinned_runtime(config.driver, core),
        None => runtime(config.driver),
    };
    let runtime = match built {
        Ok(runtime) => runtime,
        Err(e) => {
            let _ = ready.send(Err(format!(
                "shard {}: cannot start the {:?} driver: {e}",
                config.index, config.driver
            )));
            return Err(());
        }
    };
    let driver = active_driver(&runtime);
    runtime.block_on(serve(
        config,
        disk.open(),
        disk.log(),
        driver,
        ready,
        events,
    ))
}

/// Whether the node would run on `io_uring` if the machine let it. Shard 0
/// says so for all of them.
const fn fell_back(index: usize, wanted: Driver, active: ActiveDriver) -> bool {
    cfg!(target_os = "linux")
        && matches!(
            (index, wanted, active),
            (0, Driver::Auto, ActiveDriver::Polling)
        )
}

/// What every connection of a shard shares.
struct Shard {
    node: Rc<conn::Node>,
    clock: Clock,
    shutdown: Shutdown,
    connections: Connections,
    hub: Rc<Hub>,
}

/// Serves with the streams kept on `fs`.
async fn serve<F: Fs + Clone + 'static>(
    config: Config,
    fs: F,
    log: LogConfig,
    driver: ActiveDriver,
    ready: &mpsc::Sender<Result<(), String>>,
    events: &mpsc::Sender<Event>,
) -> Result<(), ()> {
    let index = config.index;
    let fail = |message: String| {
        let _ = ready.send(Err(format!("shard {index}: {message}")));
        Err(())
    };
    let adopt = |listener: TcpListener| {
        let addr = listener.local_addr();
        CompioListener::from_std(listener).and_then(|l| Ok((l, addr?)))
    };
    let (own, own_addr) = match adopt(config.listeners.own) {
        Ok(adopted) => adopted,
        Err(e) => return fail(format!("cannot use its listener: {e}")),
    };
    let shared = match config.listeners.shared.map(adopt).transpose() {
        Ok(adopted) => adopted,
        Err(e) => return fail(format!("cannot use the shared listener: {e}")),
    };

    let shutdown = Shutdown::default();
    let events = events.clone();
    let stopping = move || {
        let _ = events.send(Event::Stopping);
    };
    if let Err(e) = watch_stop(config.stop, &shutdown, stopping).await {
        return fail(format!("cannot handle SIGTERM: {e}"));
    }
    let clock = Clock::with_epoch(config.epoch);
    let started = start_tasks(
        fs.clone(),
        config.data_dir.as_deref(),
        (&config.data, log),
        config.ring,
        config.boot,
        (clock, config.ahead),
    );
    let (hub, opened) = match started.await {
        Ok(started) => started,
        Err(message) => return fail(message),
    };
    log::line(&format!(
        "listening on {own_addr}{}, driver {}{}, {opened} partitions",
        if shared.is_some() {
            " and the shared port"
        } else {
            ""
        },
        driver.as_str(),
        config
            .core
            .map_or_else(String::new, |core| format!(", core {core}")),
    ));
    if fell_back(index, config.driver, driver) {
        log::warn(
            "io_uring is not allowed here, so the node uses the slower polling driver; \
             in a container, run it with the seccomp profile of Deras",
        );
    }
    let _ = ready.send(Ok(()));
    if let Some(pulse) = &config.pulse {
        spawn_heartbeat(pulse.clone());
    }
    if index == 0 && crate::fault_requested("shard-error-after-ready") {
        log::line("shard 0 stopping with an error, as DERAS_FAULT asks");
        return Err(());
    }
    if index == 0 && crate::fault_requested("stall-after-ready") {
        stall();
    }

    let stopping = Rc::clone(&hub);
    let state = Shard {
        node: Rc::new(conn::Node {
            version: env!("CARGO_PKG_VERSION"),
            shard: ShardId::new(u16::try_from(index).unwrap_or(u16::MAX)),
            port: config.port,
            shard_ports: config.ports,
            limits: Limits::default(),
        }),
        clock,
        shutdown,
        connections: Connections::default(),
        hub,
    };
    let shared = shared.map(|(listener, _)| listener);
    serve_connections(own, shared, state, config.drain_timeout, &config.stops).await;
    close_partitions(&fs, &stopping, &config.stops).await;
    Ok(())
}

/// Closes the shard's partitions, so that the next start reads none of
/// their batches, and marks the stop as clean if every shard did.
async fn close_partitions<F: Fs>(fs: &F, hub: &Hub, stops: &Stops) {
    let Ok(failed) = compio::time::timeout(CLOSE_TIMEOUT, hub.stop()).await else {
        log::warn(&format!(
            "the partitions were not closed within {} seconds; the next start recovers them as \
             after a crash",
            CLOSE_TIMEOUT.as_secs()
        ));
        return;
    };
    if failed > 0 {
        log::warn(&format!(
            "{failed} partitions could not be closed; the next start recovers them as after a crash"
        ));
        return;
    }
    if stops.closed()
        && let Err(e) = deras_storage::mark_clean_shutdown(fs, Path::new("")).await
    {
        log::warn(&format!("cannot mark the stop as clean: {e}"));
    }
}

/// Serves connections on the shard's listeners until shutdown, then waits up
/// to `drain_timeout` for those that are open to finish.
async fn serve_connections(
    own: CompioListener,
    shared: Option<CompioListener>,
    state: Shard,
    drain_timeout: Duration,
    stops: &Stops,
) {
    let state = Rc::new(state);
    if let Some(listener) = shared {
        compio::runtime::spawn(accept(listener, Rc::clone(&state))).detach();
    }
    accept(own, Rc::clone(&state)).await;

    let active = &state.connections.active;
    log::line(&format!("draining {} connections", active.get()));
    let drained = compio::time::timeout(drain_timeout, async {
        while active.get() > 0 {
            compio::time::sleep(DRAIN_POLL).await;
        }
        stops.all_drained().await;
    })
    .await;
    if let Some(line) = cut_off(drained.is_err(), active.get()) {
        log::line(&line);
    }
}

/// What to say of connections the drain deadline cuts off. A shard with none
/// left may still have waited for the others, which say it of theirs.
fn cut_off(past_deadline: bool, open: usize) -> Option<String> {
    (past_deadline && open > 0)
        .then(|| format!("drain deadline passed, closing {open} connections"))
}

/// Learns what the shard serves, opens its partitions, and starts its
/// storage task, its task for the rings and, on shard 0, the metadata
/// task. Returns the hub they share and how many partitions it serves.
async fn start_tasks<F: Fs + Clone + 'static>(
    fs: F,
    disk: Option<&Path>,
    (data_config, log_config): (&DataConfig, LogConfig),
    ring: Ring,
    boot: Boot,
    (clock, ahead): (Clock, Arc<Ahead>),
) -> Result<(Rc<Hub>, usize), String> {
    let shards = ring.shards();
    let pool = Pool::for_shard();
    let mut data = Partitions::new(fs.clone(), *data_config)
        .map_err(|e| format!("cannot set up its caches: {e}"))?
        .with_pool(pool.clone());
    if let Some(dir) = disk {
        // Refusals name the disk by the path the operator gave, made absolute
        // so that the file system does not resolve it below the data
        // directory.
        let disk = std::path::absolute(dir).unwrap_or_else(|_| dir.to_path_buf());
        data = data.watch_disk(&disk);
    }
    let (start, meta) = match boot {
        Boot::Meta(others) => {
            let (start, meta) = open_meta(fs, shards, log_config, others).await?;
            (start, Some(meta))
        }
        // Shard 0 opens the metadata first; nothing else runs here meanwhile.
        Boot::Wait(starts) => {
            let start = starts
                .recv()
                .map_err(|_| String::from("shard 0 could not open the node's streams"))?;
            (start, None)
        }
    };
    let hub = Rc::new(Hub::new(
        ring,
        (clock, ahead),
        pool,
        start.view,
        data_config,
    ));
    let opened = start.partitions.len();
    hub::open_partitions(&hub, &mut data, start.partitions).await?;
    let read = data.health().recovery_bytes;
    if read > 0 {
        log::line(&format!("recovery read {read} bytes of batches"));
    }
    let seeded = match meta {
        Some(meta) => {
            let seed =
                os_seeded_rng().map_err(|e| format!("cannot seed its random numbers: {e}"))?;
            Some((meta, seed))
        }
        None => None,
    };
    compio::runtime::spawn(hub::storage(Rc::clone(&hub), data)).detach();
    let receiving = Rc::clone(&hub);
    compio::runtime::spawn(async move { receiving.receive().await }).detach();
    if let Some((meta, seed)) = seeded {
        compio::runtime::spawn(hub::metadata(Rc::clone(&hub), meta, seed)).detach();
    }
    Ok((hub, opened))
}

/// Opens the node's streams on shard 0, and tells every other shard what
/// it serves.
async fn open_meta<F: Fs + Clone>(
    fs: F,
    shards: usize,
    log: LogConfig,
    others: Vec<mpsc::Sender<Start>>,
) -> Result<(Start, Meta<F>), String> {
    let count = u16::try_from(shards)
        .ok()
        .and_then(NonZeroU16::new)
        .ok_or_else(|| format!("{shards} shards is more than the metadata can place"))?;
    let mut options = StoreOptions::new(count);
    options.log = log;
    let config = MetaConfig::new(options);
    // Taken before anything is written, so that a crash from here on finds
    // none.
    let clean = deras_storage::take_clean_shutdown(&fs, Path::new(""))
        .await
        .map_err(|e| format!("cannot take the mark of the last stop: {e}"))?;
    // The store keeps `meta/` and `streams/` in the data directory itself.
    let (meta, _) = Meta::open(fs, PathBuf::new(), config)
        .await
        .map_err(|e| format!("cannot open the node's streams: {e}"))?;
    if !clean && !meta.partitions().is_empty() {
        log::line("the last stop was not clean; reading the end of each partition's log");
    }
    let mut partitions: Vec<Vec<OpenPartition>> = (0..shards).map(|_| Vec::new()).collect();
    for (shard, partition) in meta.partitions() {
        let shard = usize::from(shard.get());
        if let Some(list) = partitions.get_mut(shard) {
            list.push(partition);
        }
    }
    let view = Arc::clone(meta.view());
    let mut partitions = partitions.into_iter();
    let own = partitions.next().unwrap_or_default();
    for (sender, partitions) in others.iter().zip(partitions) {
        let start = Start {
            view: Arc::clone(&view),
            partitions,
        };
        // A shard that is gone already reports its own failure.
        let _ = sender.send(start);
    }
    Ok((
        Start {
            view,
            partitions: own,
        },
        meta,
    ))
}

/// Accepts connections on `listener` until shutdown, serving each in a task
/// of its own.
async fn accept<L: Listener<Stream: 'static>>(listener: L, shard: Rc<Shard>) {
    loop {
        if let Either::Right(()) = first(shard.connections.room(), shard.shutdown.wait()).await {
            break;
        }
        match first(listener.accept(), shard.shutdown.wait()).await {
            Either::Left(Ok((stream, _peer))) => {
                // Metadata reports the address the client reached.
                let host = stream.local_addr().map(|addr| addr.ip().to_string());
                let open = Open::new(Rc::clone(&shard));
                compio::runtime::spawn(async move {
                    let host = host.unwrap_or_default();
                    connection(stream, &host, &open.0).await;
                })
                .detach();
            }
            Either::Left(Err(e)) => {
                // Usually a full file table; back off instead of spinning.
                log::line(&format!("accept failed: {e}"));
                compio::time::sleep(Duration::from_millis(10)).await;
            }
            Either::Right(()) => break,
        }
    }
}

/// The open connections of a shard, bounded by [`MAX_CONNECTIONS`].
#[derive(Default)]
struct Connections {
    active: Cell<usize>,
    full: Cell<bool>,
    /// The accept loops waiting for room, at most one per listener.
    waiting: RefCell<Vec<Waker>>,
}

impl Connections {
    /// Resolves while the shard may accept one more connection.
    async fn room(&self) {
        poll_fn(|cx| {
            if self.active.get() < MAX_CONNECTIONS {
                return Poll::Ready(());
            }
            if self.became_full() {
                log::line(&format!(
                    "{MAX_CONNECTIONS} connections open, the most one shard serves; \
                     new clients wait until one closes"
                ));
            }
            let mut waiting = self.waiting.borrow_mut();
            if !waiting.iter().any(|w| w.will_wake(cx.waker())) {
                waiting.push(cx.waker().clone());
            }
            Poll::Pending
        })
        .await;
    }

    /// Marks the shard full, and says whether it just became so: the log
    /// says it once, not on every accept that waits.
    fn became_full(&self) -> bool {
        !self.full.replace(true)
    }

    fn open(&self) {
        self.active.set(self.active.get() + 1);
    }

    /// One connection closed: wakes the accept loops if they waited for room.
    fn close(&self) {
        self.active.set(self.active.get() - 1);
        if self.full.replace(false) {
            log::line("accepting connections again");
            for waker in self.waiting.borrow_mut().drain(..) {
                waker.wake();
            }
        }
    }
}

/// One open connection, counted until it drops.
struct Open(Rc<Shard>);

impl Open {
    fn new(shard: Rc<Shard>) -> Self {
        shard.connections.open();
        Self(shard)
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        self.0.connections.close();
    }
}

/// Serves one connection until the client closes it, the session ends it,
/// it times out, or the node stops.
///
/// One half of the stream always has a read pending, so a request is taken
/// in while the answers to earlier ones are on their way; the other half
/// writes. The session's answers come from its mailbox on the hub.
async fn connection<S: Stream>(stream: S, host: &str, shard: &Shard) {
    let (hub, clock) = (&shard.hub, shard.clock);
    let (conn, mut session) = open_session(shard, host);
    let (reader, mut writer) = stream.split();
    let mut output;
    // How much was written at a time lately, as a guess at the next.
    let mut typical = 0;
    let mut frames = Frames::default();
    let mut reading = pin!(read_from(reader, Vec::with_capacity(READ_BUFFER)));
    let mut timer = Timer::new(clock, wake_at(&session));
    let mut stop = pin!(shard.shutdown.wait());
    let mut stopping = false;
    loop {
        let mut waited = false;
        // New input comes last: a client that always has more to send must
        // not hold back answers, deadlines or a shutdown.
        let event = poll_fn(|cx| {
            if !stopping && stop.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Wake::Stop);
            }
            if hub.poll_mail(conn, cx).is_ready() {
                return Poll::Ready(Wake::Mail);
            }
            if timer.sleep.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Wake::Timer);
            }
            if hub.unwritten().poll_room(cx).is_ready()
                && let Poll::Ready(read) = reading.as_mut().poll(cx)
            {
                return Poll::Ready(Wake::Read(read));
            }
            waited = true;
            Poll::Pending
        })
        .await;
        // On the polling driver a read or write that the socket can take
        // finishes without waiting, so a busy client would keep the shard
        // from its other tasks, its heartbeat among them. A turn that found
        // its event ready lets them run first, which bounds what one poll
        // of this task does to one read of input.
        if !waited {
            yield_now().await;
        }
        // A buffer is taken for the answers only while there are some, so
        // that connections with nothing to say hold none.
        output = hub.pool().take(typical);
        let keep = match event {
            Wake::Read((reader, (result, mut input))) => {
                let mut open = matches!(result, Ok(n) if n > 0);
                // The output is written out each time it passes the
                // session's high-water mark, before more input is taken in.
                while open {
                    let next = take_input(
                        &mut session,
                        (hub, conn, clock),
                        (&mut input, &mut frames),
                        &mut output,
                    );
                    open = next != Step::Close
                        && write_out(&mut writer, &mut output, &session, &mut timer, &mut typical)
                            .await;
                    if let Step::Read { .. } = next {
                        break;
                    }
                }
                // The next read is only set up when the connection goes on,
                // so the finished one is never polled again.
                if open {
                    reading.set(read_from(reader, input));
                }
                open
            }
            Wake::Mail => {
                hub.deliver(conn, &mut session, &mut output);
                hub.dispatch(conn, &mut session, &mut output);
                write_out(&mut writer, &mut output, &session, &mut timer, &mut typical).await
            }
            Wake::Timer => {
                let now = clock.now();
                if now >= session.expires_at() {
                    false
                } else {
                    session.expire(now, &mut output);
                    hub.dispatch(conn, &mut session, &mut output);
                    timer = Timer::new(clock, wake_at(&session));
                    write_out(&mut writer, &mut output, &session, &mut timer, &mut typical).await
                }
            }
            Wake::Stop => {
                stopping = true;
                // What the pending read had is lost; whole frames read before
                // were taken in already and are answered.
                session.drain(&[], &mut output);
                hub.dispatch(conn, &mut session, &mut output);
                drain(&mut session, hub, conn, clock, &mut writer, &mut output).await;
                false
            }
        };
        hub.pool().give(output);
        if !keep {
            break;
        }
        timer.rearm(clock, wake_at(&session));
    }
    // Nothing more is answered: what is left in flight is ended, which also
    // cancels its watches and subscriptions on their shards.
    session.end_all(
        ErrorCode::CANCELLED,
        "the connection closed",
        &mut Vec::new(),
    );
    hub.dispatch(conn, &mut session, &mut Vec::new());
    hub.close(conn);
    let _ = writer.shutdown().await;
}

fn open_session(shard: &Shard, host: &str) -> (ConnId, Session) {
    let hub = &shard.hub;
    let (conn, number) = hub.open();
    let (node, now) = (Rc::clone(&shard.node), shard.clock.now());
    let session = Session::open(node, hub.view(), number, host, now)
        .with_pool(hub.pool().clone())
        .with_budget(hub.unwritten().clone());
    (conn, session)
}

/// Lets the shard's other tasks run before this one goes on.
async fn yield_now() {
    let mut yielded = false;
    poll_fn(|cx| {
        if yielded {
            return Poll::Ready(());
        }
        yielded = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

/// What woke a connection.
enum Wake<S> {
    Read((S, deras_io::BufResult<usize>)),
    Mail,
    Timer,
    Stop,
}

/// Reads into `input` on `reader`, and hands both back.
async fn read_from<S: Stream>(mut reader: S, input: Vec<u8>) -> (S, deras_io::BufResult<usize>) {
    let read = reader.read(input).await;
    (reader, read)
}

/// Hands what was read to the session, and its work to the hub, until the
/// session asks to read more, to flush its output, or to close. On a read,
/// `input` has room for it.
fn take_input(
    session: &mut Session,
    (hub, conn, clock): (&Hub, ConnId, Clock),
    (input, frames): (&mut Vec<u8>, &mut Frames),
    output: &mut Vec<u8>,
) -> Step {
    let progress = session.receive(clock.now(), input, output);
    input.drain(..progress.consumed);
    hub.dispatch(conn, session, output);
    if let Step::Read { needed } = progress.step {
        let proven = frames.next(progress.consumed > 0, needed);
        make_room(input, needed, proven);
    }
    progress.step
}

/// How large the frames of a connection are.
#[derive(Default)]
struct Frames {
    /// The one that is coming.
    needed: usize,
    /// Those that came lately.
    proven: usize,
}

impl Frames {
    /// Notes that a frame comes that is `needed` long, and whether the one
    /// before it is `done`. Returns how much room it gets at once.
    fn next(&mut self, done: bool, needed: usize) -> usize {
        if done {
            self.proven = self.needed.min(PROVEN).max(self.proven / 2);
        }
        self.needed = needed;
        self.proven
    }
}

/// Writes what the session answered. A write is not interrupted by
/// shutdown, since half a frame would leave the client unable to read the
/// rest, but a client that stops reading is closed at the session's expiry.
/// Returns whether the connection stays open, and leaves in `typical` how
/// much was written.
async fn write_out<S: Stream>(
    writer: &mut S,
    output: &mut Vec<u8>,
    session: &Session,
    timer: &mut Timer,
    typical: &mut usize,
) -> bool {
    if output.is_empty() {
        return true;
    }
    *typical = output.len();
    let mut write = pin!(write_all(writer, core::mem::take(output)));
    loop {
        match first(write.as_mut(), timer.sleep.as_mut()).await {
            Either::Left((Ok(()), mut written)) => {
                written.clear();
                *output = written;
                return true;
            }
            Either::Left((Err(_), _)) => return false,
            Either::Right(()) => {
                let now = timer.clock.now();
                if now >= session.expires_at() {
                    return false;
                }
                *timer = Timer::new(timer.clock, session.expires_at());
            }
        }
    }
}

/// Waits a moment for the work in flight to finish, then ends what is left
/// and writes the answers.
async fn drain<S: Stream>(
    session: &mut Session,
    hub: &Hub,
    conn: ConnId,
    clock: Clock,
    writer: &mut S,
    output: &mut Vec<u8>,
) {
    let mut grace = pin!(compio::time::sleep(DRAIN_GRACE));
    let mut typical = 0;
    while session.in_flight() > 0 {
        let mail = poll_fn(|cx| hub.poll_mail(conn, cx));
        if let Either::Right(()) = first(mail, grace.as_mut()).await {
            break;
        }
        hub.deliver(conn, session, output);
        hub.dispatch(conn, session, output);
        // Written as it comes: the hub delivers no more than a write takes.
        let mut never = Timer::new(clock, Instant::from_nanos(u64::MAX));
        let written = write_out(writer, output, session, &mut never, &mut typical);
        if !matches!(first(written, grace.as_mut()).await, Either::Left(true)) {
            return;
        }
    }
    session.end_all(
        ErrorCode::SHUTTING_DOWN,
        "the node is stopping; reconnect",
        output,
    );
    hub.dispatch(conn, session, output);
    let mut never = Timer::new(clock, Instant::from_nanos(u64::MAX));
    let _ = write_out(writer, output, session, &mut never, &mut typical).await;
}

/// When the connection next has something to do without input: its
/// expiry, or the deadline of a request in flight.
fn wake_at(session: &Session) -> Instant {
    let expires_at = session.expires_at();
    session
        .next_deadline()
        .map_or(expires_at, |at| at.min(expires_at))
}

/// Makes room in `input` to read towards `needed` bytes. The buffer grows
/// towards a large frame as its bytes arrive, at most fourfold per read or to
/// what is `proven`, not all at once on the word of a header, and no further
/// than the frame. Once the frame is done it shrinks back to what is left:
/// each connection has such a buffer, and no budget counts them.
fn make_room(input: &mut Vec<u8>, needed: usize, proven: usize) {
    if input.len().max(needed.min(proven)) < input.capacity() / 4 {
        input.shrink_to(READ_BUFFER.max(input.len()));
    }
    let room = needed
        .saturating_sub(input.len())
        .min(READ_BUFFER.max(3 * input.len()).max(proven));
    input.reserve_exact(room);
}

/// A connection's timer, armed for when it next has something to do.
struct Timer {
    clock: Clock,
    at: Instant,
    sleep: Pin<Box<dyn Future<Output = ()>>>,
}

impl Timer {
    fn new(clock: Clock, at: Instant) -> Self {
        Self {
            clock,
            at,
            sleep: Box::pin(compio::time::sleep_until(clock.to_std(at))),
        }
    }

    /// Arms the timer for `at` if that is sooner than it fires now. A later
    /// time waits until it fires: a busy connection does not touch the
    /// shard's timers on every request.
    fn rearm(&mut self, clock: Clock, at: Instant) {
        if at < self.at {
            *self = Self::new(clock, at);
        }
    }
}

/// The shard's monotonic clock, as the sans-I/O session counts time and as
/// compio's timers do.
#[derive(Clone, Copy, Debug)]
struct Clock {
    epoch: std::time::Instant,
}

impl Clock {
    #[cfg(test)]
    fn new() -> Self {
        Self::with_epoch(std::time::Instant::now())
    }

    const fn with_epoch(epoch: std::time::Instant) -> Self {
        Self { epoch }
    }

    fn now(self) -> Instant {
        Instant::from_nanos(u64::try_from(self.epoch.elapsed().as_nanos()).unwrap_or(u64::MAX))
    }

    /// `at` on the system clock, or a year from now if it is past what the
    /// system clock can hold.
    fn to_std(self, at: Instant) -> std::time::Instant {
        let far = std::time::Instant::now() + Duration::from_hours(365 * 24);
        self.epoch
            .checked_add(Duration::from_nanos(at.as_nanos()))
            .map_or(far, |at| at.min(far))
    }
}

/// Calls `stopping` and triggers `shutdown` when `stop` says so.
async fn watch_stop(
    stop: Stop,
    shutdown: &Shutdown,
    stopping: impl FnOnce() + 'static,
) -> std::io::Result<()> {
    let flag = match stop {
        Stop::Signal => return watch_sigterm(shutdown, stopping).await,
        Stop::Flag(flag) => flag,
    };
    let shutdown = shutdown.clone();
    compio::runtime::spawn(async move {
        flag.asked().await;
        stopping();
        shutdown.trigger();
    })
    .detach();
    Ok(())
}

/// Registers for SIGTERM now, so a signal sent right after "ready" is not
/// lost, and calls `stopping` and triggers `shutdown` when it arrives.
async fn watch_sigterm(
    shutdown: &Shutdown,
    stopping: impl FnOnce() + 'static,
) -> std::io::Result<()> {
    let mut signal = Box::pin(termination_signal());
    if let Some(result) = poll_once(&mut signal).await {
        result?;
        stopping();
        shutdown.trigger();
        return Ok(());
    }
    let shutdown = shutdown.clone();
    compio::runtime::spawn(async move {
        if signal.await.is_ok() {
            log::line("SIGTERM received");
            stopping();
            shutdown.trigger();
        }
    })
    .detach();
    Ok(())
}

/// Beats `pulse` from this shard's event loop for as long as the loop runs,
/// through the drain too: the beat proves the loop is not blocked, so it
/// stops only when the loop does.
fn spawn_heartbeat(pulse: Pulse) {
    compio::runtime::spawn(async move {
        loop {
            pulse.beat();
            compio::time::sleep(pulse.every()).await;
        }
    })
    .detach();
}

/// Blocks this shard's thread for good, as a stuck event loop would, so the
/// integration tests can check that the watchdog stops being fed.
fn stall() -> ! {
    log::line("shard 0 blocking its event loop, as DERAS_FAULT asks");
    loop {
        std::thread::park();
    }
}

/// The signal that starts a drain: SIGTERM on Unix, Ctrl+C elsewhere.
#[cfg(unix)]
fn termination_signal() -> impl Future<Output = std::io::Result<()>> {
    const SIGTERM: i32 = 15;
    compio::signal::unix::signal(SIGTERM)
}

#[cfg(not(unix))]
fn termination_signal() -> impl Future<Output = std::io::Result<()>> {
    compio::signal::ctrl_c()
}

#[cfg(test)]
mod tests;
