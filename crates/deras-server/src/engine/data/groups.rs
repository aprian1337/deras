// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The share groups of a shard's partitions: how a step runs them.

use super::{
    Arc, BTreeMap, Burial, ConsumeOp, Counts, Done, ErrorCode, Failure, Fs, Home, Instant, Notice,
    PartitionUid, Partitions, Path, PurgeOp, Reads, Served, SettleDone, SettleOp, Shard, Shares,
    Standing, StreamUid, StreamView, SubscriptionUid, in_lanes,
};

/// The served partitions, what of the shard their groups work with, and
/// what the operator is told.
type Parts<'a, S, R> = (
    &'a mut BTreeMap<PartitionUid, Served<S, R>>,
    Shard<'a, R>,
    &'a mut Vec<Notice>,
);

/// What became of the messages of a subscription on one partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Shared {
    /// The stream.
    pub stream: StreamUid,
    /// The partition.
    pub partition: PartitionUid,
    /// The subscription.
    pub subscription: SubscriptionUid,
    /// The counts, since the partition was opened.
    pub counts: Counts,
}

impl<S: Fs + Clone, R: Clone> Partitions<S, R> {
    pub(super) fn parts(&mut self, now: Instant, wall_ms: i64) -> Parts<'_, S, R> {
        let shard = Shard {
            reads: Reads {
                tail: &mut self.tail,
                segments: &mut self.segments,
                cold: &mut self.cold,
            },
            no_tail: &mut self.no_tail,
            stretch: &mut self.stretch,
            scratch: &mut self.scratch,
            buffers: &mut self.filter_buffers,
            pool: &self.pool,
            unsent: &self.unsent,
            waiting: &self.waiting,
            max_push: self.config.max_push_bytes as usize,
            done: &mut self.done,
            burials: &mut self.burials,
            now,
            wall_ms,
        };
        (&mut self.served, shard, &mut self.notices)
    }

    /// Has a partition's share groups be those of `stream`'s subscriptions,
    /// durably: creates what is missing and deletes what is gone.
    ///
    /// # Errors
    ///
    /// Why the partition does not serve its groups. It tries again when a
    /// consumer comes.
    pub async fn share(
        &mut self,
        partition: PartitionUid,
        stream: &Arc<StreamView>,
        now: Instant,
        wall_ms: i64,
    ) -> Result<(), Failure> {
        let fs = self.fs.clone();
        let (served, mut shard, _) = self.parts(now, wall_ms);
        let Some(served) = served.get_mut(&partition) else {
            return Err(Failure::unknown(partition));
        };
        served.stream = Arc::clone(stream);
        Box::pin(served.share(&fs, &mut shard)).await
    }

    /// The dead letters to bring to their streams since the last call, each
    /// with a [`Bury`](super::DataOp::Bury) whose answer comes back as a
    /// [`Buried`](super::DataOp::Buried).
    pub fn take_burials(&mut self) -> std::vec::Drain<'_, Burial> {
        self.burials.drain(..)
    }

    /// What became of the messages of every subscription served.
    pub fn shared(&self) -> impl Iterator<Item = Shared> {
        self.served.iter().flat_map(|(&partition, served)| {
            let groups = served.shares.iter().flat_map(|shares| shares.counts());
            groups.map(move |(view, counts)| Shared {
                stream: served.stream.uid,
                partition,
                subscription: view.uid,
                counts,
            })
        })
    }

    pub(super) async fn consume(&mut self, op: ConsumeOp, reply: R, now: Instant, wall_ms: i64) {
        let fs = self.fs.clone();
        let (served, mut shard, _) = self.parts(now, wall_ms);
        let ready = match served.get_mut(&op.partition) {
            None => Err(Failure::unknown(op.partition)),
            Some(served) => served
                .ready_for(op.subscription, &fs, &mut shard)
                .await
                .map(|()| served),
        };
        match ready {
            Ok(Served {
                shares: Some(shares),
                ..
            }) => shares.consume(&op, reply, shard.done),
            Ok(_) => {
                let failure = super::super::share::unknown(op.subscription);
                shard.done.push((reply, Done::Consuming(Err(failure))));
            }
            Err(failure) => shard.done.push((reply, Done::Consuming(Err(failure)))),
        }
    }

    pub(super) fn settle(&mut self, op: &SettleOp, reply: R, now: Instant, wall_ms: i64) {
        let failure = match self.served.get_mut(&op.partition) {
            None => Failure::unknown(op.partition),
            Some(served) => {
                if let Some(shares) = &mut served.shares {
                    shares.settle(op, reply, (now, wall_ms), &mut self.done);
                    return;
                }
                served.why_unshared(op.subscription)
            }
        };
        if op.answered {
            let answer = SettleDone::failed(failure);
            self.done.push((reply, Done::Settled(answer)));
        }
    }

    pub(super) async fn purge(&mut self, op: PurgeOp, reply: R) {
        let failure = match self.served.get_mut(&op.partition) {
            None => Failure::unknown(op.partition),
            Some(served) => match served.shares.as_mut() {
                None => served.why_unshared(op.subscription),
                Some(shares) => {
                    let log = served.partition.log_mut();
                    match shares.purge(&op, log, &reply).await {
                        Ok(()) => return,
                        Err(failure) => failure,
                    }
                }
            },
        };
        let answer = SettleDone::failed(failure);
        self.done.push((reply, Done::Settled(answer)));
    }

    /// The groups of a partition, for the tests.
    #[cfg(test)]
    pub(in crate::engine) fn shares_of(
        &mut self,
        partition: PartitionUid,
    ) -> Option<&mut Shares<S, R>> {
        self.shares(partition)
    }

    /// Where the log of a partition starts, for the tests.
    #[cfg(test)]
    pub(in crate::engine) fn start_of(
        &self,
        partition: PartitionUid,
    ) -> Option<deras_proto::Offset> {
        self.served.get(&partition).map(Served::start)
    }

    /// The groups of a partition, if it serves any.
    pub(super) fn shares(&mut self, partition: PartitionUid) -> Option<&mut Shares<S, R>> {
        self.served.get_mut(&partition)?.shares.as_deref_mut()
    }

    /// Moves the share groups on whose turn it is, before the step's commit.
    pub(super) async fn advance(&mut self, now: Instant, wall_ms: i64) {
        let (served, mut shard, notices) = self.parts(now, wall_ms);
        for served in served.values_mut() {
            if served.failed.is_some() {
                continue;
            }
            let Some(shares) = served.shares.as_mut().filter(|shares| shares.is_due(now)) else {
                continue;
            };
            let home = Home {
                log: served.partition.log_mut(),
                stream: &served.stream,
            };
            // Boxed, so that every step is not as large as this one.
            Box::pin(shares.advance(home, &mut shard)).await;
            if core::mem::take(&mut shares.damaged) {
                served.report_damage(notices);
            }
        }
    }

    /// Lets out what the share groups did, after the step's commit.
    pub(super) async fn finish(&mut self, now: Instant, wall_ms: i64) {
        let mut held_back = false;
        let (served, mut shard, notices) = self.parts(now, wall_ms);
        for served in served.values_mut() {
            let Some(shares) = served
                .shares
                .as_mut()
                .filter(|shares| shares.is_unfinished())
            else {
                continue;
            };
            let home = Home {
                log: served.partition.log_mut(),
                stream: &served.stream,
            };
            Box::pin(shares.finish(home, &mut shard)).await;
            held_back |= shares.held_back;
            let damaged = core::mem::take(&mut shares.damaged);
            if let Some(failure) = shares.failure().cloned() {
                notices.push(served.notice(super::Finding::Unshared(failure.message.clone())));
                served.unshared = Some(failure);
                served.shares = None;
            }
            if damaged {
                served.report_damage(notices);
            }
        }
        self.held_back |= held_back;
    }

    /// Closes the journals of `closing`, up to 32 at a time.
    pub(super) async fn close_journals(&mut self, closing: Vec<Box<Shares<S, R>>>) {
        let closing: Vec<_> = closing
            .into_iter()
            .map(|shares| Box::pin(shares.close(&mut self.no_tail)))
            .collect();
        // The next open recovers one that cannot be closed, as after a
        // crash.
        in_lanes(closing.into_iter(), async |close| drop(close.await)).await;
    }
}

impl<S: Fs + Clone, R: Clone> Served<S, R> {
    /// Opens the partition's share groups, or has them follow its stream's
    /// subscriptions.
    pub(super) async fn share(&mut self, fs: &S, shard: &mut Shard<'_, R>) -> Result<(), Failure> {
        if let Some(failure) = &self.failed {
            return Err(failure.clone());
        }
        if self.shares.is_none() && self.stream.subscriptions.is_empty() {
            return Ok(());
        }
        let log = self.partition.log_mut();
        let dir = log.dir().to_owned();
        let home = Home {
            log,
            stream: &self.stream,
        };
        let result = match &mut self.shares {
            Some(shares) => shares.sync(home, shard).await,
            None => Shares::open(fs, Path::new(&dir), home, shard)
                .await
                .map(|shares| self.shares = Some(Box::new(shares))),
        };
        self.unshared = result.as_ref().err().cloned();
        if self.shares.is_none() {
            self.publish_unshared();
        }
        result
    }

    /// Why the partition, which has no groups, does not have that of
    /// `subscription`.
    fn why_unshared(&self, subscription: SubscriptionUid) -> Failure {
        let known = self.failed.as_ref().or(self.unshared.as_ref());
        known
            .cloned()
            .unwrap_or_else(|| super::super::share::unknown(subscription))
    }

    /// Nobody knows which messages the groups are done with, so all that the
    /// log has may wait.
    fn publish_unshared(&self) {
        let log = self.partition.log();
        let (start, end) = (log.start_offset().get(), log.committed_offset().get());
        let Some(index) = self.stream.index_of(log.partition()) else {
            return;
        };
        for view in &self.stream.subscriptions {
            if let Some(standings) = view.standings.get(index) {
                standings.set(Standing {
                    oldest: start,
                    backlog: end.saturating_sub(start),
                    ..Standing::default()
                });
            }
        }
    }

    /// Makes sure that the partition has the group of a subscription its
    /// stream has, which an earlier failure may have left out.
    async fn ready_for(
        &mut self,
        subscription: SubscriptionUid,
        fs: &S,
        shard: &mut Shard<'_, R>,
    ) -> Result<(), Failure> {
        if let Some(failure) = &self.failed {
            return Err(failure.clone());
        }
        let there = self
            .shares
            .as_ref()
            .is_some_and(|shares| shares.has(subscription));
        if there || self.stream.subscription(subscription).is_none() {
            return Ok(());
        }
        if let Some(failure) = &self.unshared
            && failure.code != ErrorCode::STORAGE_FULL
        {
            // What went wrong stays wrong until somebody looks at it.
            return Err(failure.clone());
        }
        self.share(fs, shard).await
    }
}
