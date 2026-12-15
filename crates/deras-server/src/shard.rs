// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! One shard: a single-threaded compio runtime pinned to a core, serving a
//! line protocol over the toy counter until SIGTERM, then draining its connections.

use std::cell::Cell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::mpsc;
use std::time::Duration;

use deras_io::compio::{ActiveDriver, CompioNetwork, Driver, active_driver, pinned_runtime};
use deras_io::{Listener, Network, Stream, write_all};

use crate::config::Node;
use crate::counter::{self, Host, Mailbox};
use crate::log;
use crate::shutdown::{Either, Shutdown, first, poll_once};
use crate::watchdog::Pulse;

/// Longest request line a connection may send.
const MAX_LINE: usize = 4096;

/// What one shard needs from the node configuration.
#[derive(Clone, Debug)]
pub(crate) struct Config {
    pub(crate) index: usize,
    pub(crate) core: usize,
    pub(crate) listen: SocketAddr,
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
    pub(crate) fn new(node: &Node, index: usize, pulse: Option<Pulse>) -> Self {
        let mut listen = node.listen;
        if listen.port() != 0 {
            // Loading the configuration checked that the last shard's port fits.
            let offset = u16::try_from(index).unwrap_or(u16::MAX);
            listen.set_port(listen.port().saturating_add(offset));
        }
        Self {
            index,
            core: index % node.cores,
            listen,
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
    config: &Config,
    mailbox: Mailbox,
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
    let host = Rc::new(Host::new(config.index, mailbox));
    runtime.block_on(serve(config, driver, &host, ready, events))
}

async fn serve(
    config: &Config,
    driver: ActiveDriver,
    host: &Rc<Host>,
    ready: &mpsc::Sender<Result<(), String>>,
    events: &mpsc::Sender<Event>,
) -> Result<(), ()> {
    let fail = |message: String| {
        let _ = ready.send(Err(format!("shard {}: {message}", config.index)));
        Err(())
    };
    let listener = match CompioNetwork.bind(config.listen).await {
        Ok(listener) => listener,
        Err(e) => return fail(format!("cannot listen on {}: {e}", config.listen)),
    };
    let addr = match listener.local_addr() {
        Ok(addr) => addr,
        Err(e) => return fail(format!("cannot read the listening address: {e}")),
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
        "listening on {addr}, driver {}, core {}",
        driver.as_str(),
        config.core
    ));
    let _ = ready.send(Ok(()));
    if let Some(pulse) = &config.pulse {
        spawn_heartbeat(pulse.clone());
    }
    if config.index == 0 && crate::fault_requested("shard-error-after-ready") {
        log::line("shard 0 stopping with an error, as DERAS_FAULT asks");
        return Err(());
    }
    if config.index == 0 && crate::fault_requested("stall-after-ready") {
        stall();
    }
    spawn_ticker(Rc::clone(host), shutdown.clone());

    let active = Rc::new(Cell::new(0_usize));
    loop {
        match first(listener.accept(), shutdown.wait()).await {
            Either::Left(Ok((stream, _peer))) => {
                active.set(active.get() + 1);
                let active = Rc::clone(&active);
                let shutdown = shutdown.clone();
                let host = Rc::clone(host);
                compio::runtime::spawn(async move {
                    connection(stream, &host, &shutdown).await;
                    active.set(active.get() - 1);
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
    drop(listener);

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

/// Serves one connection: one reply line per request line. Stops at EOF, on
/// an error, or once shutdown starts, after the request in hand is answered.
async fn connection<S: Stream>(mut stream: S, host: &Host, shutdown: &Shutdown) {
    let mut buf = Vec::with_capacity(MAX_LINE);
    'serve: loop {
        while let Some(end) = buf.iter().position(|&b| b == b'\n') {
            let line: Vec<u8> = buf.drain(..=end).collect();
            let reply = respond(&line, host);
            let (result, _) = write_all(&mut stream, reply.into_bytes()).await;
            if result.is_err() {
                break 'serve;
            }
        }
        if shutdown.is_triggered() {
            break;
        }
        if buf.len() == MAX_LINE {
            let _ = write_all(&mut stream, b"error line too long\n".to_vec()).await;
            break;
        }
        match first(stream.read(buf), shutdown.wait()).await {
            Either::Left((Ok(n), filled)) if n > 0 => buf = filled,
            Either::Left(_) | Either::Right(()) => break,
        }
    }
    let _ = stream.shutdown().await;
}

/// Requests: `ping`, `inc N` (replies `ok TOTAL`), and `get` (replies
/// `value TOTAL`). The total is this shard's view, which catches up with the
/// other shards' increments through gossip.
fn respond(line: &[u8], host: &Host) -> String {
    let line = String::from_utf8_lossy(line);
    let mut words = line.split_whitespace();
    match (words.next(), words.next(), words.next()) {
        (Some("ping"), None, _) => String::from("pong\n"),
        (Some("get"), None, _) => format!("value {}\n", host.value()),
        (Some("inc"), Some(by), None) => match by.parse() {
            Ok(by) => format!("ok {}\n", host.increment(by)),
            Err(_) => format!("error `{by}` is not a count\n"),
        },
        _ => format!("error unknown request `{}`\n", line.trim()),
    }
}

/// Feeds the counter its ticks and incoming gossip until shutdown.
fn spawn_ticker(host: Rc<Host>, shutdown: Shutdown) {
    compio::runtime::spawn(async move {
        while let Either::Left(()) =
            first(compio::time::sleep(counter::TICK), shutdown.wait()).await
        {
            host.tick();
        }
    })
    .detach();
}

#[cfg(test)]
mod tests {
    use super::*;
    use deras_io::mem::{MemNetwork, block_on};

    #[test]
    fn answers_each_line_and_stops_at_eof() {
        block_on(async {
            let net = MemNetwork::default();
            let listener = net.bind("10.0.0.1:1".parse().unwrap()).await.unwrap();
            let mut client = net.connect(listener.local_addr().unwrap()).await.unwrap();
            let (server, _) = listener.accept().await.unwrap();
            let (result, _) =
                write_all(&mut client, b"ping\ninc 3\ninc x\nget\nnope\n".to_vec()).await;
            result.unwrap();
            client.shutdown().await.unwrap();
            let host = Host::new(0, counter::mailboxes(1).pop().unwrap());
            connection(server, &host, &Shutdown::default()).await;
            let mut reply = Vec::with_capacity(256);
            loop {
                let (n, buf) = client.read(reply).await;
                reply = buf;
                if n.unwrap() == 0 {
                    break;
                }
            }
            assert_eq!(
                String::from_utf8(reply).unwrap(),
                "pong\nok 3\nerror `x` is not a count\nvalue 3\nerror unknown request `nope`\n"
            );
        });
    }
}
