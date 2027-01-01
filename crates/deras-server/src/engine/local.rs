// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A whole node in one thread: the metadata store and every shard's
//! partitions, driven by direct calls instead of rings and tasks.
//!
//! The simulator runs sessions against it on an in-memory file system and a
//! virtual clock, and the tests use it to check every API end to end
//! without sockets. A request that names a partition on another shard is
//! handed to that shard's [`Partitions`] as the rings would hand it, so a
//! misrouted request is forwarded once here too.

use std::path::PathBuf;
use std::sync::Arc;

use deras_io::{Fs, Instant, SeededRng};
use deras_proto::{PartitionUid, ShardId};

use super::admin::{self, Shards};
use super::budget::Claim;
use super::data::{DataConfig, DataOp, Done, Failure, OpenPartition, Partitions};
use super::meta::{Meta, MetaConfig, MetaError};
use super::pool::Pool;
use super::share::Burial;
use super::view::{StreamView, View};
use crate::conn::{AdminDone, AdminRequest, CallRef, Completion, Session, Target, WorkOp};

/// Which session an answer goes to, and where in it.
pub type Reply = (usize, CallRef);

/// The session a burial is answered to, less its number: past every session.
const BURIALS: usize = 0x4000_0000;

/// Far more rounds than work at one moment takes: past them, a shard is busy
/// with nothing.
const MAX_ROUNDS: u32 = 1_000_000;

/// Why a [`Local`] node cannot open.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum OpenError {
    /// The metadata store.
    #[error(transparent)]
    Meta(#[from] MetaError),
    /// A shard's caches.
    #[error(transparent)]
    Storage(#[from] deras_storage::StorageError),
    /// A partition.
    #[error(transparent)]
    Partition(#[from] deras_storage::PartitionError),
}

/// A node whose shards all run on the caller's thread.
pub struct Local<S: Fs + Clone + 'static> {
    meta: Meta<S>,
    shards: Vec<Partitions<S, Reply>>,
    rng: SeededRng,
    view: Arc<View>,
    pool: Pool,
    /// Dead letters on their way, each at its number.
    /// Each with the shard it came from.
    burials: Vec<Option<(usize, Burial)>>,
    leaves_files: bool,
}

impl<S: Fs + Clone + 'static> core::fmt::Debug for Local<S> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Local")
            .field("meta", &self.meta)
            .field("shards", &self.shards.len())
            .finish_non_exhaustive()
    }
}

impl<S: Fs + Clone + 'static> Local<S> {
    /// Opens the node's store in `root` on `fs` and every partition it
    /// lists, on `config.store`'s shards.
    ///
    /// # Errors
    ///
    /// [`OpenError`] if the store, a shard or a partition cannot open.
    pub async fn open(
        fs: S,
        root: impl Into<PathBuf>,
        config: MetaConfig,
        data: DataConfig,
        seed: u64,
        wall_ms: i64,
        now: Instant,
    ) -> Result<Self, OpenError> {
        let count = usize::from(config.store.shards.get());
        let (meta, _) = Meta::open(fs.clone(), root, config).await?;
        let pool = Pool::for_shard();
        let mut shards = Vec::with_capacity(count);
        for _ in 0..count {
            shards.push(Partitions::new(fs.clone(), data)?.with_pool(pool.clone()));
        }
        for (shard, partition) in meta.partitions() {
            shards[usize::from(shard.get())]
                .open(partition, wall_ms, now)
                .await?;
        }
        let view = Arc::clone(meta.view());
        Ok(Self {
            meta,
            shards,
            rng: SeededRng::new(seed),
            view,
            pool,
            burials: Vec::new(),
            leaves_files: false,
        })
    }

    /// The view the shards route by.
    #[must_use]
    pub const fn view(&self) -> &Arc<View> {
        &self.view
    }

    /// The buffers every shard of the node shares, for its sessions too:
    /// see [`Session::with_pool`].
    #[must_use]
    pub const fn pool(&self) -> &Pool {
        &self.pool
    }

    /// The partitions of shard `shard`.
    #[must_use]
    pub fn shard(&self, shard: usize) -> &Partitions<S, Reply> {
        &self.shards[shard]
    }

    /// Whether [`run`](Self::run) may return while files are read and written
    /// beside the steps, and go on with them when it is called again.
    /// Otherwise it waits for them.
    pub const fn leave_files(&mut self, leaves: bool) {
        self.leaves_files = leaves;
    }

    /// Runs the work every session queued, and every shard's steps, until
    /// nothing more can run at `now`: answers go to `outs`, one per
    /// session. Returns whether anything ran.
    ///
    /// # Panics
    ///
    /// If a shard always has work and never gets done.
    pub async fn run(
        &mut self,
        sessions: &mut [Session],
        outs: &mut [Vec<u8>],
        now: Instant,
        wall_ms: i64,
    ) -> bool {
        let mut ran = false;
        let mut rounds = 0_u32;
        loop {
            rounds += 1;
            assert!(rounds < MAX_ROUNDS, "the shards never rest");
            let mut busy = false;
            for index in 0..sessions.len() {
                let work: Vec<_> = sessions[index].take_work().collect();
                for work in work {
                    busy = true;
                    match (work.target, work.op) {
                        (Target::Shard(shard), WorkOp::Data(op)) => {
                            if let Err((op, (session, call))) =
                                shard_of(&mut self.shards, shard).submit(op, (index, work.call))
                            {
                                let failure = super::busy();
                                if let Some(done) = op.refused(failure) {
                                    sessions[session].complete(
                                        now,
                                        call,
                                        Completion::Data(done),
                                        &mut outs[session],
                                    );
                                }
                            }
                        }
                        (_, WorkOp::Admin(request)) => {
                            let done = self.change(&request, sessions, now, wall_ms).await;
                            sessions[index].pool().give(request.meta);
                            sessions[index].complete(
                                now,
                                work.call,
                                Completion::Admin(done),
                                &mut outs[index],
                            );
                        }
                        (Target::Meta, WorkOp::Data(_)) => {}
                    }
                }
            }
            let mut buried = Vec::new();
            let mut expired = Vec::new();
            let mut answered = Vec::new();
            for (number, shard) in self.shards.iter_mut().enumerate() {
                if shard.has_work(now) {
                    busy = true;
                    shard.turn(now, wall_ms).await;
                }
                // A close answers what waited on its partition, outside a step.
                let done: Vec<_> = shard.take_done().collect();
                busy |= !done.is_empty();
                for burial in shard.take_burials() {
                    busy = true;
                    buried.push((number, burial));
                }
                expired.extend(shard.take_expired());
                for ((session, call), done) in done {
                    if let Some(number) = session.checked_sub(BURIALS) {
                        answered.push((number, done));
                    } else if let Some(session_ref) = sessions.get_mut(session) {
                        session_ref.complete(now, call, Completion::Data(done), &mut outs[session]);
                    }
                }
            }
            for (from, burial) in buried {
                self.bury(from, burial);
            }
            for (number, done) in answered {
                self.buried(number, &done);
            }
            for expired in expired {
                busy = true;
                if let Some(request) = expired.delete(&self.view) {
                    self.change(&request, sessions, now, wall_ms).await;
                }
            }
            if !busy {
                let Some(shard) = self.shards.iter_mut().find(|shard| shard.reads_files()) else {
                    return ran;
                };
                if !self.leaves_files {
                    shard.resumable().await;
                } else if !shard.try_resume().await {
                    return ran;
                }
            }
            ran = true;
        }
    }

    /// Runs a change, and has everyone see what came of it.
    async fn change(
        &mut self,
        request: &AdminRequest,
        sessions: &mut [Session],
        now: Instant,
        wall_ms: i64,
    ) -> AdminDone {
        let mut shards = LocalShards {
            shards: &mut self.shards,
            view: None,
            wall_ms,
            now,
        };
        let rng = &mut self.rng;
        let done = admin::run(&mut self.meta, request, rng, wall_ms, &mut shards).await;
        if let Some(view) = shards.view.take() {
            self.publish(view, sessions, now);
        }
        done
    }

    /// When a shard next has work even if nothing is sent.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Instant> {
        self.shards
            .iter()
            .filter_map(Partitions::next_deadline)
            .min()
    }

    /// When a shard next owes a request something even if nothing is sent:
    /// [`next_deadline`](Self::next_deadline) without retention's looks.
    #[must_use]
    pub fn next_request_deadline(&self) -> Option<Instant> {
        self.shards
            .iter()
            .filter_map(Partitions::next_request_deadline)
            .min()
    }

    /// Brings a dead letter to its stream.
    fn bury(&mut self, from: usize, mut burial: Burial) {
        let batch = core::mem::take(&mut burial.batch);
        let to = burial.to;
        let free = self.burials.iter().position(Option::is_none);
        let number = free.unwrap_or_else(|| {
            self.burials.push(None);
            self.burials.len() - 1
        });
        self.burials[number] = Some((from, burial));
        let failure = match self.view.route(to).map(|route| route.shard) {
            Some(shard) => {
                let op = DataOp::bury(to, batch, Claim::none());
                let reply = (BURIALS + number, CallRef::NONE);
                let queued = shard_of(&mut self.shards, shard).submit(op, reply);
                queued.err().map(|_| Failure::busy("the shard is busy"))
            }
            None => Some(Failure::unknown(to)),
        };
        if failure.is_some() {
            self.tell_buried(number, failure);
        }
    }

    fn buried(&mut self, number: usize, done: &Done) {
        if let Done::Produced(done) = done {
            self.tell_buried(number, done.failure.clone());
        }
    }

    /// Tells the partition the dead letter is of what became of it.
    fn tell_buried(&mut self, number: usize, refused: Option<Failure>) {
        let Some((from, burial)) = self.burials.get_mut(number).and_then(Option::take) else {
            return;
        };
        // Never refused.
        let _ = self.shards[from].submit(burial.done(refused), (usize::MAX, CallRef::NONE));
    }

    fn publish(&mut self, view: Arc<View>, sessions: &mut [Session], now: Instant) {
        for session in sessions {
            session.set_view(Arc::clone(&view));
        }
        for shard in &mut self.shards {
            shard.update_streams(|uid| view.route(uid).map(|route| &route.stream), now);
        }
        self.view = view;
    }
}

/// The shards of a [`Local`] node, as the metadata flow sees them.
struct LocalShards<'a, S: Fs + Clone + 'static> {
    shards: &'a mut Vec<Partitions<S, Reply>>,
    view: Option<Arc<View>>,
    wall_ms: i64,
    now: Instant,
}

impl<S: Fs + Clone + 'static> Shards for LocalShards<'_, S> {
    async fn open(&mut self, shard: ShardId, partition: OpenPartition) -> Result<(), Failure> {
        shard_of(self.shards, shard)
            .open(partition, self.wall_ms, self.now)
            .await
            .map_err(|e| super::partition_failure(&e))
    }

    async fn close(&mut self, shard: ShardId, partition: PartitionUid, failure: Failure) {
        shard_of(self.shards, shard)
            .close(partition, &failure, self.now)
            .await;
    }

    async fn share(
        &mut self,
        shard: ShardId,
        partition: PartitionUid,
        stream: Arc<StreamView>,
    ) -> Result<(), Failure> {
        shard_of(self.shards, shard)
            .share(partition, &stream, self.now, self.wall_ms)
            .await
    }

    async fn publish(&mut self, view: Arc<View>) {
        self.view = Some(view);
    }
}

/// The partitions of `shard`. The view and the metadata place partitions
/// only on the node's shards, which `Local::open` made.
fn shard_of<S: Fs + Clone + 'static>(
    shards: &mut [Partitions<S, Reply>],
    shard: ShardId,
) -> &mut Partitions<S, Reply> {
    let count = shards.len();
    shards
        .get_mut(usize::from(shard.get()))
        .unwrap_or_else(|| unreachable!("shard {shard} is placed on, but the node runs {count}"))
}
