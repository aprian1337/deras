// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Runs a handler on the records of a consumer group's member: one after
//! the other within a partition, and the partitions side by side.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::time::Duration;

use serde::de::DeserializeOwned;
use tokio::sync::{mpsc, oneshot};
use tokio::task::{Id, JoinError, JoinSet};
use tokio::time::{sleep, sleep_until};
use tracing::Instrument;

use super::super::follow::{Chunk, Event, Track};
use super::super::unpack;
use super::GroupConsumer;
use super::member::{Group, Told};
use crate::retry::Backoff;
use crate::{Error, Record, trace};

/// The waits between two tries of a record whose handler failed.
const RETRY: (Duration, Duration) = (Duration::from_millis(100), Duration::from_secs(30));

/// What a handler of records takes: any type that is read from JSON, or the
/// [`Record`] itself, with its key, headers and offset.
pub trait FromRecord: Sized + Send + 'static {
    /// Makes one of a record.
    ///
    /// # Errors
    ///
    /// Why the record is not one.
    fn from_record(record: Record) -> Result<Self, Error>;
}

impl FromRecord for Record {
    fn from_record(record: Record) -> Result<Self, Error> {
        Ok(record)
    }
}

impl<T: DeserializeOwned + Send + 'static> FromRecord for T {
    fn from_record(record: Record) -> Result<Self, Error> {
        record.json()
    }
}

/// What a handler of records returns: nothing, or a `Result` whose error has
/// the handler called again.
pub trait IntoHandled {
    /// Whether the record was handled.
    ///
    /// # Errors
    ///
    /// Why not, for the log.
    fn into_handled(self) -> Result<(), String>;
}

impl IntoHandled for () {
    fn into_handled(self) -> Result<(), String> {
        Ok(())
    }
}

impl<E: fmt::Display> IntoHandled for Result<(), E> {
    fn into_handled(self) -> Result<(), String> {
        self.map_err(|e| e.to_string())
    }
}

/// A partition whose records are handled.
struct Lane {
    track: Arc<Track>,
    chunks: mpsc::UnboundedSender<Chunk>,
}

#[derive(Default)]
struct Runner {
    lanes: HashMap<u32, Lane>,
    working: JoinSet<Result<(), Error>>,
    /// The partition of each task, and who waits for its end.
    tasks: HashMap<Id, (u32, Option<oneshot::Sender<()>>)>,
}

impl Runner {
    fn add<T, F, Fut>(&mut self, group: &Arc<Group>, handler: &Arc<F>, track: Arc<Track>)
    where
        T: FromRecord,
        F: Fn(T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: IntoHandled> + Send + 'static,
    {
        let (chunks, waiting) = mpsc::unbounded_channel();
        let work = work(
            Arc::clone(group),
            Arc::clone(&track),
            waiting,
            Arc::clone(handler),
        );
        let id = self.working.spawn(work).id();
        self.tasks.insert(id, (track.index, None));
        self.lanes.insert(track.index, Lane { track, chunks });
    }

    /// Lets the handler at work on this partition finish, and `done` know.
    fn end(&mut self, track: &Arc<Track>, done: oneshot::Sender<()>) {
        self.lanes
            .retain(|_, lane| !Arc::ptr_eq(&lane.track, track));
        // Without a task the sender is dropped, which says the same.
        let mut tasks = self.tasks.values_mut();
        if let Some(task) = tasks.find(|(index, done)| *index == track.index && done.is_none()) {
            task.1 = Some(done);
        }
    }

    fn give(&self, chunk: Chunk) {
        if let Some(lane) = self.lanes.get(&chunk.track.index)
            && Arc::ptr_eq(&lane.track, &chunk.track)
        {
            let _ = lane.chunks.send(chunk);
        }
    }

    /// A partition's task is over.
    fn ended(&mut self, ended: Result<(Id, Result<(), Error>), JoinError>) -> Result<(), Error> {
        let (id, result) = match ended {
            Ok(ended) => ended,
            // It ran out of time.
            Err(error) => (error.id(), Ok(())),
        };
        if let Some((_, Some(done))) = self.tasks.remove(&id) {
            let _ = done.send(());
        }
        result
    }
}

impl GroupConsumer {
    /// Runs `handler` on every record of the member's partitions: one after
    /// the other within a partition, and different partitions at the same
    /// time.
    ///
    /// The handler takes any type that is read from JSON, or the [`Record`]
    /// itself. A record is done when the handler returned; what is done is
    /// committed every `consumer.commit_interval_ms`, when a partition moves
    /// to another member, and at the end. So every record is handled, and
    /// after a crash some are handled again.
    ///
    /// When the handler returns an error or panics, it is called again with
    /// the same record after a wait that grows to 30 seconds, and the
    /// partition waits: the records of a partition are handled in order, and
    /// none is left out. A record that can never succeed is one for the
    /// handler to put aside, or for a [queue](crate::Queue), which has a
    /// dead-letter stream.
    ///
    /// This returns once the consumer was told to stop, with the handlers
    /// that were running done or given `consumer.shutdown_grace_ms`.
    ///
    /// # Errors
    ///
    /// Why the member is out of the group, as for [`recv`](Self::recv), or
    /// that a record is not what the handler takes. Such a record is not
    /// committed. Take a [`Record`] to decide about it in the handler.
    pub async fn consume<T, F, Fut>(self, handler: F) -> Result<(), Error>
    where
        T: FromRecord,
        F: Fn(T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: IntoHandled> + Send + 'static,
    {
        let Self {
            group,
            mut inner,
            mut told,
            ..
        } = self;
        group.handles.store(true, Ordering::Relaxed);
        let handler = Arc::new(handler);
        let mut runner = Runner::default();
        let mut result = Ok(());
        let mut out_of_time = false;
        loop {
            tokio::select! {
                biased;
                said = told.recv() => match said {
                    Some(Told::Added(track)) => runner.add(&group, &handler, track),
                    Some(Told::Revoked(track, done)) => runner.end(&track, done),
                    Some(Told::Failed(error)) => result = result.and(Err(error)),
                    // The member has left.
                    None => break,
                },
                Some(ended) = runner.working.join_next_with_id() => {
                    if let Err(error) = runner.ended(ended) {
                        result = result.and(Err(error));
                        group.stop();
                    }
                }
                () = async { sleep_until(group.stopped().await).await }, if !out_of_time => {
                    out_of_time = true;
                    if !runner.working.is_empty() {
                        tracing::warn!(
                            group = %group.name,
                            "handlers were still running when the grace period ended"
                        );
                        runner.working.abort_all();
                    }
                }
                Some(event) = inner.events.recv() => {
                    if let Event::Batch(chunk) = event {
                        runner.give(chunk);
                    }
                }
            }
        }
        // It failed, and the server will hear nothing more of this member.
        runner.working.shutdown().await;
        group.ended().await;
        result
    }
}

/// Handles the records of one partition until it is somebody else's.
async fn work<T, F, Fut>(
    group: Arc<Group>,
    track: Arc<Track>,
    mut chunks: mpsc::UnboundedReceiver<Chunk>,
    handler: Arc<F>,
) -> Result<(), Error>
where
    T: FromRecord,
    F: Fn(T) -> Fut + Send + Sync + 'static,
    Fut: Future<Output: IntoHandled> + Send + 'static,
{
    let mut records = VecDeque::new();
    loop {
        let chunk = tokio::select! {
            biased;
            () = track.closing() => return Ok(()),
            chunk = chunks.recv() => chunk,
        };
        let Some(chunk) = chunk else {
            return Ok(());
        };
        unpack(&group.shared.stream, &chunk, &mut records)?;
        for record in records.drain(..) {
            if track.is_closed() || !handle(&group, &track, &record, &*handler).await? {
                return Ok(());
            }
            track.done_until(record.offset().get().saturating_add(1));
            let count = &group.shared.metrics.records;
            count.fetch_add(1, Ordering::Relaxed);
        }
        track.done_until(chunk.end.get());
        track.give_back(chunk.amount);
    }
}

/// Calls the handler until it is done with a record. Returns whether it is
/// before the partition is somebody else's.
async fn handle<T, F, Fut>(
    group: &Group,
    track: &Track,
    record: &Record,
    handler: &F,
) -> Result<bool, Error>
where
    T: FromRecord,
    F: Fn(T) -> Fut + Send + Sync + 'static,
    Fut: Future<Output: IntoHandled> + Send + 'static,
{
    let mut backoff = Backoff::new(RETRY);
    loop {
        let input = T::from_record(record.clone())?;
        let span = tracing::info_span!(
            "handle",
            stream = %group.shared.stream,
            group = %group.name,
            partition = record.partition(),
            offset = record.offset().get(),
        );
        let work = async { guarded(|| handler(input)).await };
        let context = trace::context_of(record);
        let Err(why) = trace::within(context, work.instrument(span)).await else {
            return Ok(true);
        };
        let wait = backoff.next(None);
        tracing::warn!(
            stream = %group.shared.stream,
            group = %group.name,
            partition = record.partition(),
            offset = record.offset().get(),
            error = %why,
            retry_in_ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
            "a handler failed; the partition waits for it"
        );
        tokio::select! {
            () = track.closing() => return Ok(false),
            () = sleep(wait) => {}
        }
    }
}

/// Runs a handler; one that panics has failed.
async fn guarded<Fut>(handler: impl FnOnce() -> Fut) -> Result<(), String>
where
    Fut: Future<Output: IntoHandled>,
{
    let panicked = |_| "it panicked".to_owned();
    // What a panic leaves half done is the application's own, as it is when
    // a thread of it panics.
    let work = catch_unwind(AssertUnwindSafe(handler)).map_err(panicked)?;
    let mut work = pin!(work);
    let outcome = std::future::poll_fn(|cx| {
        match catch_unwind(AssertUnwindSafe(|| work.as_mut().poll(cx))) {
            Ok(poll) => poll.map(Ok),
            Err(panic) => Poll::Ready(Err(panicked(panic))),
        }
    });
    outcome.await?.into_handled()
}
