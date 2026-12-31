// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Members of a consumer group that read the stream that keeps everything,
//! and commit how far they got through every crash (ADR 0019).
//!
//! They come and go while the node crashes, so partitions move all the time.
//! No record before an offset whose commit was confirmed may ever come
//! again, no record may be passed over, and in the end all were handled.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use deras::{Client, Error, GroupConsumer, Offset, Positions, Start};
use tokio::task::JoinSet;
use tokio::time::timeout;

use super::load;
use crate::plan::{CYCLE_TIMEOUT, Failure};

const GROUP: &str = "ledger";
const MEMBERS: usize = 2;
/// Records between two commits, at most.
const BATCH: u64 = 50;
/// Records after which a member leaves, to come back as another.
const STAY: u64 = 2000;

/// What the members know of one partition.
#[derive(Clone, Copy, Debug, Default)]
struct Place {
    /// Every record before this one was handled.
    handled: u64,
    /// The highest offset whose commit was confirmed.
    confirmed: u64,
}

struct Shared {
    client: Client,
    stream: &'static str,
    places: Mutex<BTreeMap<u32, Place>>,
    /// Commits that were confirmed.
    commits: AtomicU64,
    failed: Mutex<Option<String>>,
    /// Why a member last had to join again.
    broken: Mutex<String>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Shared {
    fn read(&self, partition: u32, offset: Offset, value: &[u8]) -> Result<(), String> {
        let at = offset.get();
        if load::number(0, value).is_none() {
            return Err(format!(
                "the record at offset {at} of partition {partition} is not one that was published"
            ));
        }
        let mut places = lock(&self.places);
        let place = places.entry(partition).or_default();
        if at < place.confirmed {
            return Err(format!(
                "the record at offset {at} of partition {partition} came again after a commit of \
                 {} was confirmed",
                place.confirmed
            ));
        }
        if at > place.handled {
            return Err(format!(
                "the record at offset {} of partition {partition} was passed over; {at} came",
                place.handled
            ));
        }
        place.handled = place.handled.max(at + 1);
        Ok(())
    }

    fn confirmed(&self, positions: &Positions) {
        self.commits.fetch_add(1, Ordering::Relaxed);
        let mut places = lock(&self.places);
        for (partition, next) in positions.iter() {
            let place = places.entry(partition).or_default();
            place.confirmed = place.confirmed.max(next.get());
        }
    }
}

/// The members of the group.
pub(crate) struct Group {
    shared: Arc<Shared>,
    tasks: JoinSet<()>,
}

impl Group {
    /// Has the members join, over connections of their own: a client limits
    /// how often all of it tries again.
    pub(crate) async fn start(url: &str, stream: &'static str) -> Result<Self, Failure> {
        let shared = Arc::new(Shared {
            client: load::connect(url).await?,
            stream,
            places: Mutex::default(),
            commits: AtomicU64::new(0),
            failed: Mutex::new(None),
            broken: Mutex::default(),
        });
        let mut tasks = JoinSet::new();
        for _ in 0..MEMBERS {
            let shared = Arc::clone(&shared);
            tasks.spawn(async move {
                loop {
                    let Err(stop) = belong(&shared).await;
                    match stop {
                        Stop::Wrong(message) => {
                            lock(&shared.failed).get_or_insert(message);
                            return;
                        }
                        Stop::Broken(error) => *lock(&shared.broken) = error.to_string(),
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            });
        }
        Ok(Self { shared, tasks })
    }

    /// What the node did wrong, if anything.
    pub(crate) fn failure(&self) -> Result<(), Failure> {
        match &*lock(&self.shared.failed) {
            Some(message) => Err(Failure::Check(format!("group `{GROUP}`: {message}"))),
            None => Ok(()),
        }
    }

    /// Waits until everything is committed, and checks that it was handled.
    /// Returns how many commits it took.
    pub(crate) async fn finish(&mut self, ends: &BTreeMap<u32, Offset>) -> Result<u64, Failure> {
        let started = Instant::now();
        let admin = self.shared.client.admin();
        loop {
            self.failure()?;
            let group = admin.describe_subscription(self.shared.stream, GROUP).await;
            let lag = group.map(|group| group.backlog());
            if matches!(lag, Ok(0)) {
                break;
            }
            if started.elapsed() > CYCLE_TIMEOUT {
                return Err(Failure::Check(format!(
                    "group `{GROUP}` was not done in {CYCLE_TIMEOUT:?}; its lag: {lag:?}; its \
                     members last had trouble with: {}",
                    lock(&self.shared.broken)
                )));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        self.tasks.shutdown().await;
        self.failure()?;
        let places = lock(&self.shared.places);
        for (partition, end) in ends {
            let handled = places.get(partition).map_or(0, |place| place.handled);
            if handled != end.get() {
                return Err(Failure::Check(format!(
                    "group `{GROUP}` committed partition {partition} to its end at {end}, and \
                     handled it to {handled}"
                )));
            }
        }
        Ok(self.shared.commits.load(Ordering::Relaxed))
    }
}

/// Why a member stops.
enum Stop {
    /// It is out of the group, and may join again.
    Broken(Error),
    /// The node broke a promise.
    Wrong(String),
}

impl From<Error> for Stop {
    fn from(error: Error) -> Self {
        Self::Broken(error)
    }
}

/// Belongs to the group again and again, as another member each time.
async fn belong(shared: &Shared) -> Result<Infallible, Stop> {
    loop {
        let mut consumer = shared
            .client
            .stream(shared.stream)
            .consumer()
            .group(GROUP)
            .start(Start::Earliest)
            .build()
            .await?;
        let (mut handled, mut owes) = (0, false);
        while handled < STAY {
            handled += work(shared, &mut consumer, &mut owes).await?;
        }
        consumer.close().await;
    }
}

/// Handles what is there and commits it. Returns how many records it was.
/// `owes` says whether something handled before is not committed yet: no
/// record may come after the last ones, so a commit that failed is made again
/// without one.
async fn work(shared: &Shared, consumer: &mut GroupConsumer, owes: &mut bool) -> Result<u64, Stop> {
    let mut handled = 0;
    while handled < BATCH {
        let Ok(record) = timeout(Duration::from_millis(5), consumer.recv()).await else {
            break;
        };
        let record = record?;
        shared
            .read(record.partition(), record.offset(), record.value())
            .map_err(Stop::Wrong)?;
        handled += 1;
    }
    if handled > 0 || *owes {
        let positions = consumer.positions();
        // One that fails may have counted: the records may come again, or not.
        let committed = consumer.commit().await;
        *owes = committed.is_err();
        match committed {
            Ok(()) => shared.confirmed(&positions),
            Err(error) => *lock(&shared.broken) = format!("a commit failed: {error}"),
        }
    }
    Ok(handled)
}
