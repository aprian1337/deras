// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A whole node inside another program, for tests and for `deras-embedded`.
//!
//! The shards are those of `deras-server`: the same listeners, protocol and
//! storage. What a process does around them is left out: an embedded node
//! handles no signals, installs no panic hook, pins no thread, tells no
//! service manager anything, reads no environment variable, and logs only
//! where it is told to.

use std::fmt;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::{Arc, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use deras_io::compio::Driver;

use crate::ahead::Ahead;
use crate::engine::DataConfig;
use crate::log::Sink;
use crate::shard::{self, Direct, Disk, Event, Memory, Stop};
use crate::shutdown::StopFlag;
use crate::{listen, log, ring};

/// How an embedded node runs.
#[derive(Clone)]
#[non_exhaustive]
pub struct Options {
    /// Where the node listens. Port 0, the default, picks a free port. Each
    /// shard's own port is always a free one.
    pub listen: SocketAddr,
    /// The directory the node keeps its streams in, created if it is not
    /// there. `None` keeps them in memory, which takes one shard.
    pub data_dir: Option<PathBuf>,
    /// How many shards, each with a thread, the node runs.
    pub shards: NonZeroUsize,
    /// How long connections get to finish when the node stops.
    pub drain_timeout: Duration,
    /// How far ahead of this machine's clock the node's starts. See
    /// [`Embedded::advance`].
    pub ahead: Duration,
    /// Called with every line the node logs.
    pub log: Option<Sink>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            listen: SocketAddr::from(([127, 0, 0, 1], 0)),
            data_dir: None,
            shards: NonZeroUsize::MIN,
            drain_timeout: Duration::from_secs(5),
            ahead: Duration::ZERO,
            log: None,
        }
    }
}

impl fmt::Debug for Options {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Options")
            .field("listen", &self.listen)
            .field("data_dir", &self.data_dir)
            .field("shards", &self.shards)
            .field("drain_timeout", &self.drain_timeout)
            .field("ahead", &self.ahead)
            .finish_non_exhaustive()
    }
}

/// A node running on threads of this process, until it is stopped or dropped.
#[derive(Debug)]
pub struct Embedded {
    address: SocketAddr,
    shards: Vec<Shard>,
    ahead: Arc<Ahead>,
}

#[derive(Debug)]
struct Shard {
    stop: Arc<StopFlag>,
    /// `None` once it was waited for.
    thread: Option<JoinHandle<Result<(), ()>>>,
}

impl Embedded {
    /// Starts a node and waits until it serves.
    ///
    /// # Errors
    ///
    /// Why it cannot run, as text with the fix, such as a port that is in
    /// use.
    pub fn start(options: &Options) -> Result<Self, String> {
        let shards = options.shards.get();
        if let Some(dir) = options.data_dir.clone() {
            std::fs::create_dir_all(&dir)
                .map_err(|e| format!("cannot create data directory {}: {e}", dir.display()))?;
            return Self::start_on(&Direct(dir), options);
        }
        if shards > 1 {
            return Err(format!(
                "a node that keeps its streams in memory has one shard, not {shards}; give it a \
                 data directory, or one shard"
            ));
        }
        Self::start_on(&Memory, options)
    }

    fn start_on(disk: &impl Disk, options: &Options) -> Result<Self, String> {
        let shards = options.shards.get();
        let mut data = DataConfig::small();
        // The disk belongs to whoever runs the program; a test on a nearly
        // full one should not fail for the reserve a server keeps.
        data.space.reserve_percent = 0;
        let bound = listen::bind_free(options.listen, shards)?;
        let address = bound.shared;
        let (ready_tx, ready) = mpsc::channel();
        let (events, _) = mpsc::channel::<Event>();
        let epoch = Instant::now();
        let ahead = Arc::new(Ahead::new(options.ahead, shards));
        let stops = shard::Stops::new(shards);
        let rings = ring::ports(shards, ring::capacity_for(shards));
        let wiring = bound
            .shards
            .into_iter()
            .zip(rings)
            .zip(shard::boots(shards));
        // Dropped on an error, which stops the shards that did start.
        let mut node = Self {
            address,
            shards: Vec::with_capacity(shards),
            ahead: Arc::clone(&ahead),
        };
        for (index, ((listeners, ring), boot)) in wiring.enumerate() {
            let flag = Arc::new(StopFlag::default());
            let config = shard::Config {
                index,
                core: None,
                listeners,
                port: address.port(),
                ports: bound.ports.clone(),
                driver: Driver::Auto,
                drain_timeout: options.drain_timeout,
                pulse: None,
                data_dir: options.data_dir.clone(),
                stop: Stop::Flag(Arc::clone(&flag)),
                data,
                epoch,
                ahead: Arc::clone(&ahead),
                ring,
                boot,
                stops: Arc::clone(&stops),
            };
            let (ready, events) = (ready_tx.clone(), events.clone());
            let sink: Sink = options.log.clone().unwrap_or_else(|| Arc::new(|_| {}));
            let disk = disk.clone();
            let thread = thread::Builder::new()
                .name(format!("deras-shard-{index}"))
                .spawn(move || {
                    log::redirect(sink);
                    shard::run(config, &disk, &ready, &events)
                })
                .map_err(|e| format!("cannot start shard {index}: {e}"))?;
            node.shards.push(Shard {
                stop: flag,
                thread: Some(thread),
            });
        }
        drop(ready_tx);
        for _ in 0..shards {
            match ready.recv() {
                Ok(Ok(())) => {}
                Ok(Err(message)) => return Err(message),
                Err(mpsc::RecvError) => return Err("a shard ended before it was ready".into()),
            }
        }
        Ok(node)
    }

    /// Where clients connect.
    #[must_use]
    pub const fn address(&self) -> SocketAddr {
        self.address
    }

    /// Whether every shard is still running. One that is not has failed, and
    /// the node is of no use without it.
    #[must_use]
    pub fn is_running(&self) -> bool {
        self.shards.iter().all(|shard| {
            shard
                .thread
                .as_ref()
                .is_some_and(|thread| !thread.is_finished())
        })
    }

    /// Moves the node's clock on and returns where it is then, for
    /// [`followed`](Self::followed).
    ///
    /// The partitions go by it, with their locks, delays and retention.
    /// Connections go by the machine's clock.
    #[must_use]
    pub fn advance(&self, by: Duration) -> Duration {
        self.ahead.advance(by)
    }

    /// Whether the partitions did what was due when the clock was at `at`.
    #[must_use]
    pub fn followed(&self, at: Duration) -> bool {
        self.ahead.followed(at)
    }

    /// How far the node's clock is ahead of the machine's.
    #[must_use]
    pub fn ahead(&self) -> Duration {
        self.ahead.by()
    }

    /// Finishes the requests under way, ends every connection, and waits for
    /// the shards to end.
    ///
    /// # Errors
    ///
    /// Which shard failed or panicked, if one did.
    pub fn stop(mut self) -> Result<(), String> {
        self.end()
    }

    fn end(&mut self) -> Result<(), String> {
        for shard in &self.shards {
            shard.stop.stop();
        }
        let mut result = Ok(());
        for (index, shard) in self.shards.iter_mut().enumerate() {
            let Some(thread) = shard.thread.take() else {
                continue;
            };
            let ended = match thread.join() {
                Ok(Ok(())) => Ok(()),
                Ok(Err(())) => Err(format!("shard {index} failed; its log says why")),
                Err(_) => Err(format!("shard {index} panicked")),
            };
            result = result.and(ended);
        }
        result
    }
}

impl Drop for Embedded {
    fn drop(&mut self) {
        // `stop` returns the error to whoever wants it.
        if thread::panicking() {
            // A test that failed with its node still running. The shards'
            // runtime aborts the process when it is woken from a thread that
            // unwinds, and the other tests with it, so another thread stops
            // them.
            let _ = thread::scope(|scope| scope.spawn(|| self.end()).join());
        } else {
            let _ = self.end();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::TcpStream;
    use std::sync::Mutex;

    use super::*;

    /// The kernel ends a shard's ring in the background, and its listener
    /// is open until then.
    fn wait_until_gone(address: SocketAddr) {
        let give_up = Instant::now() + Duration::from_secs(20);
        while TcpStream::connect(address).is_ok() {
            assert!(Instant::now() < give_up, "{address} is still open");
            thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn a_node_starts_logs_where_it_is_told_and_stops() {
        let lines = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&lines);
        let options = Options {
            log: Some(Arc::new(move |line| {
                sink.lock().unwrap().push(line.to_owned());
            })),
            ..Options::default()
        };
        assert!(format!("{options:?}").contains("127.0.0.1:0"));
        let node = Embedded::start(&options).unwrap();
        let address = node.address();
        assert_ne!(address.port(), 0);
        assert!(node.is_running());
        TcpStream::connect(address).unwrap();
        node.stop().unwrap();
        wait_until_gone(address);
        let lines = lines.lock().unwrap();
        assert!(lines[0].starts_with("listening on 127.0.0.1:"), "{lines:?}");
        assert!(lines[0].ends_with(", 0 partitions"), "{lines:?}");
    }

    #[test]
    fn a_test_that_fails_stops_its_node_and_nothing_else() {
        let (tell, told) = mpsc::channel();
        let failed = thread::spawn(move || {
            let node = Embedded::start(&Options::default()).unwrap();
            tell.send(node.address()).unwrap();
            // Without the panic hook, which would print it.
            std::panic::resume_unwind(Box::new("an assertion"));
        });
        assert!(failed.join().is_err());
        wait_until_gone(told.recv().unwrap());
    }

    #[test]
    fn a_node_without_one_of_its_shards_is_not_running() {
        let directory = std::env::temp_dir().join(format!("deras-embed-{}", std::process::id()));
        let node = Embedded::start(&Options {
            data_dir: Some(directory.clone()),
            shards: NonZeroUsize::new(2).unwrap(),
            ..Options::default()
        });
        let node = node.unwrap();
        assert!(node.is_running());
        node.shards[1].stop.stop();
        while !node.shards[1].thread.as_ref().unwrap().is_finished() {
            thread::sleep(Duration::from_millis(1));
        }
        assert!(!node.is_running());
        let address = node.address();
        drop(node);
        wait_until_gone(address);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn a_shard_that_failed_is_named_when_the_node_stops() {
        let ended = |shard: fn() -> Result<(), ()>| {
            let mut node = Embedded::start(&Options::default()).unwrap();
            node.end().unwrap();
            node.shards[0].thread = Some(thread::spawn(shard));
            node.stop()
        };
        assert_eq!(ended(|| Ok(())), Ok(()));
        let failed = "shard 0 failed; its log says why";
        assert_eq!(ended(|| Err(())), Err(failed.into()));
        // Without the panic hook, which would print it.
        let panicked = ended(|| std::panic::resume_unwind(Box::new(())));
        assert_eq!(panicked, Err("shard 0 panicked".into()));
    }

    #[test]
    fn a_store_in_memory_takes_one_shard() {
        let error = Embedded::start(&Options {
            shards: NonZeroUsize::new(2).unwrap(),
            ..Options::default()
        })
        .unwrap_err();
        assert!(
            error.ends_with("give it a data directory, or one shard"),
            "{error}"
        );
    }

    #[test]
    fn a_node_that_cannot_start_leaves_nothing_running() {
        let first = Embedded::start(&Options::default()).unwrap();
        let error = Embedded::start(&Options {
            listen: first.address(),
            ..Options::default()
        })
        .unwrap_err();
        assert!(error.contains("another process uses it"), "{error}");
        assert!(first.is_running());
        drop(first);
    }
}
