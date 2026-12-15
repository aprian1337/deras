// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! One shard: a single-threaded compio runtime pinned to a core, serving the
//! native protocol on the shared port and its own until SIGTERM, then
//! draining its connections.

use std::cell::{Cell, RefCell};
use std::future::{Future, pending, poll_fn};
use std::net::TcpListener;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::mpsc;
use std::task::{Poll, Waker};
use std::time::Duration;

use deras_io::compio::{ActiveDriver, CompioListener, Driver, active_driver, pinned_runtime};
use deras_io::{Instant, Listener, Stream, write_all};
use deras_proto::ShardId;

use crate::config::Node;
use crate::conn::{self, Limits, Session, Step};
use crate::listen::Listeners;
use crate::log;
use crate::shutdown::{Either, Shutdown, first, poll_once};
use crate::watchdog::Pulse;

/// Connections one shard serves at once. Past this, it stops accepting
/// until one closes, and new clients wait in the listen backlog.
pub(crate) const MAX_CONNECTIONS: usize = 10_000;

/// Each connection starts with this much room to read into. It grows to fit
/// a larger frame as its bytes arrive, and shrinks back once the frame is
/// handled, so an idle connection holds little.
const READ_BUFFER: usize = 8 * 1024;

/// What one shard needs from the node configuration.
#[derive(Debug)]
pub(crate) struct Config {
    pub(crate) index: usize,
    pub(crate) core: usize,
    pub(crate) listeners: Listeners,
    /// The shared port, and each shard's own, for `Metadata`.
    pub(crate) port: u16,
    pub(crate) ports: Vec<u16>,
    pub(crate) driver: Driver,
    pub(crate) drain_timeout: Duration,
    /// The heartbeat the watchdog reads, when systemd asked for a watchdog.
    pub(crate) pulse: Option<Pulse>,
}

/// What a shard thread tells the main thread while it runs.
#[derive(Debug)]
pub(crate) enum Event {
    /// SIGTERM arrived and the shard started draining.
    Stopping,
    /// The shard thread ended, cleanly or not.
    Exited { index: usize, clean: bool },
}

impl Config {
    pub(crate) fn new(
        node: &Node,
        index: usize,
        listeners: Listeners,
        port: u16,
        ports: Vec<u16>,
        pulse: Option<Pulse>,
    ) -> Self {
        Self {
            index,
            core: index % node.cores,
            listeners,
            port,
            ports,
            driver: node.driver,
            drain_timeout: node.drain_timeout,
            pulse,
        }
    }
}

/// Runs the shard until SIGTERM and a drain. Sends `Ok(())` on `ready` once it
/// listens and handles SIGTERM, or `Err` with a message if it cannot start,
/// and [`Event::Stopping`] on `events` when SIGTERM arrives.
pub(crate) fn run(
    config: Config,
    ready: &mpsc::Sender<Result<(), String>>,
    events: &mpsc::Sender<Event>,
) -> Result<(), ()> {
    let runtime = match pinned_runtime(config.driver, config.core) {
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
    runtime.block_on(serve(config, driver, ready, events))
}

/// What every connection of a shard shares.
struct Shard {
    node: Rc<conn::Node>,
    clock: Clock,
    shutdown: Shutdown,
    connections: Connections,
}

async fn serve(
    config: Config,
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
    if let Err(e) = watch_sigterm(&shutdown, stopping).await {
        return fail(format!("cannot handle SIGTERM: {e}"));
    }
    log::line(&format!(
        "listening on {own_addr}{}, driver {}, core {}",
        if shared.is_some() {
            " and the shared port"
        } else {
            ""
        },
        driver.as_str(),
        config.core
    ));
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

    let state = Rc::new(Shard {
        node: Rc::new(conn::Node {
            version: env!("CARGO_PKG_VERSION"),
            shard: ShardId::new(u16::try_from(index).unwrap_or(u16::MAX)),
            port: config.port,
            shard_ports: config.ports,
            limits: Limits::default(),
        }),
        clock: Clock::new(),
        shutdown,
        connections: Connections::default(),
    });
    if let Some((listener, _)) = shared {
        compio::runtime::spawn(accept(listener, Rc::clone(&state))).detach();
    }
    accept(own, Rc::clone(&state)).await;

    let active = &state.connections.active;
    log::line(&format!("draining {} connections", active.get()));
    let drained = compio::time::timeout(config.drain_timeout, async {
        while active.get() > 0 {
            compio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    if drained.is_err() {
        log::line(&format!(
            "drain deadline passed, closing {} connections",
            active.get()
        ));
    }
    Ok(())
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
async fn connection<S: Stream>(mut stream: S, host: &str, shard: &Shard) {
    let clock = shard.clock;
    let mut session = Session::new(Rc::clone(&shard.node), host, clock.now());
    let mut timer = Timer::new(clock.to_std(session.expires_at()));
    let mut buffers = Some((Vec::with_capacity(READ_BUFFER), Vec::new()));
    // `None` once a buffer was lost to an interrupted operation: the
    // connection then closes without a drain.
    while let Some((input, output)) = buffers.take() {
        match turn(&mut stream, &mut session, &mut timer, shard, input, output).await {
            Turn::Continue(input, output) => buffers = Some((input, output)),
            Turn::Close => break,
            Turn::Drain(input, mut output) => {
                session.drain(&input, &mut output);
                let _ = write_all(&mut stream, output).await;
                break;
            }
        }
    }
    let _ = stream.shutdown().await;
}

/// What [`turn`] leaves the connection to do.
enum Turn {
    Continue(Vec<u8>, Vec<u8>),
    Close,
    /// The node is stopping: answer the whole requests still in the input.
    Drain(Vec<u8>, Vec<u8>),
}

/// Handles what the client sent, writes the answers, and reads more.
async fn turn<S: Stream>(
    stream: &mut S,
    session: &mut Session,
    timer: &mut Timer,
    shard: &Shard,
    mut input: Vec<u8>,
    mut output: Vec<u8>,
) -> Turn {
    let clock = shard.clock;
    let progress = session.receive(clock.now(), &input, &mut output);
    input.drain(..progress.consumed);
    if !output.is_empty() {
        // A write is not interrupted by shutdown: half a frame would leave
        // the client unable to read the rest.
        let write = pin!(write_all(stream, output));
        match guard(write, timer, session, clock, None).await {
            Ok((Ok(()), written)) => output = written,
            Ok((Err(_), _)) | Err(_) => return Turn::Close,
        }
        output.clear();
    }
    let needed = match progress.step {
        Step::Close => return Turn::Close,
        Step::Flush => return Turn::Continue(input, output),
        Step::Read { needed } => needed,
    };
    if shard.shutdown.is_triggered() {
        return Turn::Drain(input, output);
    }
    make_room(&mut input, needed);
    let read = pin!(stream.read(input));
    match guard(read, timer, session, clock, Some(&shard.shutdown)).await {
        Ok((Ok(n), filled)) if n > 0 => Turn::Continue(filled, output),
        // The client closed, the connection failed, or it timed out.
        Ok(_) | Err(Interrupted::Expired) => Turn::Close,
        // What the read had in flight is lost; whole frames already read are
        // answered.
        Err(Interrupted::Shutdown) => Turn::Drain(Vec::new(), output),
    }
}

/// Makes room in `input` to read towards `needed` bytes. The buffer grows
/// towards a large frame as its bytes arrive, at most doubling per read,
/// not all at once on the word of a header; an empty one shrinks back.
fn make_room(input: &mut Vec<u8>, needed: usize) {
    if input.is_empty() {
        input.shrink_to(READ_BUFFER);
    }
    let room = needed
        .saturating_sub(input.len())
        .min(input.len().max(READ_BUFFER));
    input.reserve(room);
}

/// Why [`guard`] gave up on an operation.
enum Interrupted {
    /// The session's handshake or idle timeout passed.
    Expired,
    /// The node is stopping.
    Shutdown,
}

/// Runs `op` until it finishes, the session expires, or, when `shutdown`
/// is given, the node stops. The timer moves only when it fires early, so a
/// busy connection does not touch the shard's timers per request.
async fn guard<F: Future>(
    mut op: Pin<&mut F>,
    timer: &mut Timer,
    session: &Session,
    clock: Clock,
    shutdown: Option<&Shutdown>,
) -> Result<F::Output, Interrupted> {
    loop {
        let stop = async {
            match shutdown {
                Some(shutdown) => shutdown.wait().await,
                None => pending().await,
            }
        };
        match first(op.as_mut(), first(timer.sleep.as_mut(), stop)).await {
            Either::Left(out) => return Ok(out),
            Either::Right(Either::Left(())) => {
                let expires_at = session.expires_at();
                if clock.now() >= expires_at {
                    return Err(Interrupted::Expired);
                }
                *timer = Timer::new(clock.to_std(expires_at));
            }
            Either::Right(Either::Right(())) => return Err(Interrupted::Shutdown),
        }
    }
}

/// A connection's timeout, armed for the session's expiry.
struct Timer {
    sleep: Pin<Box<dyn Future<Output = ()>>>,
}

impl Timer {
    fn new(at: std::time::Instant) -> Self {
        Self {
            sleep: Box::pin(compio::time::sleep_until(at)),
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
    fn new() -> Self {
        Self {
            epoch: std::time::Instant::now(),
        }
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
