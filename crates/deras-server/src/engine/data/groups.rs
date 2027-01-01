// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The share groups of a shard's partitions: how a step runs them.

use super::{
    Arc, BTreeMap, Burial, CommitOp, ConsumeOp, Counts, Done, ErrorCode, Expired, Failure, Fs,
    HeartbeatOp, Home, Instant, JoinOp, Keeper, Notice, Offset, PartitionUid, Partitions, Path,
    PurgeOp, Reads, SeekOp, Served, SettleDone, SettleOp, Shard, Shares, Standing, Starting,
    StreamUid, StreamView, SubscribeOp, SubscriptionUid, in_lanes,
};

/// The served partitions, what of the shard their groups work with, and
/// what the operator is told.
type Parts<'a, S, R> = (
    &'a mut BTreeMap<PartitionUid, Box<Served<S, R>>>,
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

impl<S: Fs + Clone + 'static, R: Clone + 'static> Partitions<S, R> {
    pub(super) fn parts(&mut self, now: Instant, wall_ms: i64) -> Parts<'_, S, R> {
        let shard = Shard {
            reads: Reads {
                tail: &mut self.tail,
                segments: &mut self.segments,
                cold: &mut self.cold,
            },
            no_tail: &mut self.no_tail,
            stretches: &mut self.stretches,
            scratch: &mut self.scratch,
            buffers: &mut self.filter_buffers,
            pool: &self.pool,
            unsent: &self.unsent,
            waiting: &self.waiting,
            max_push: self.config.max_push_bytes as usize,
            done: &mut self.done,
            burials: &mut self.burials,
            under_way: &mut self.under_way,
            findings: &mut self.findings,
            expired: &mut self.expired,
            now,
            wall_ms,
        };
        (&mut self.served, shard, &mut self.notices)
    }

    /// Has the groups of a partition read its log anew.
    #[cfg(test)]
    pub(in crate::engine) fn forget_reads(&mut self, partition: PartitionUid) {
        self.stretches.forget(partition);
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
        self.gather(now).await;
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

    /// The consumer groups to delete since the last call, since they had no
    /// member for long enough.
    pub fn take_expired(&mut self) -> std::vec::Drain<'_, Expired> {
        self.expired.drain(..)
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
        match ready.map(|served| served.shares.as_mut()) {
            Ok(Some(shares)) => shares.consume(&op, reply, shard.done),
            Ok(None) => {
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

    // ---- consumer groups ----

    /// The groups of `partition`, with that of `subscription` among them if
    /// its stream has it.
    async fn ready(
        &mut self,
        partition: PartitionUid,
        subscription: SubscriptionUid,
        now: Instant,
        wall_ms: i64,
    ) -> Result<(&mut Served<S, R>, &mut Vec<(R, Done)>), Failure> {
        self.gather(now).await;
        let fs = self.fs.clone();
        let (served, mut shard, _) = self.parts(now, wall_ms);
        let served = served
            .get_mut(&partition)
            .ok_or_else(|| Failure::unknown(partition))?;
        served.ready_for(subscription, &fs, &mut shard).await?;
        Ok((served, shard.done))
    }

    /// A member comes to read a partition. It gets nothing before the
    /// journal says that it is the owner; who read before ends now.
    pub(super) async fn own(&mut self, op: SubscribeOp, reply: R, now: Instant, wall_ms: i64) {
        let Some((group, epoch)) = op.group else {
            return;
        };
        let max = self.config.max_subscriptions;
        let refused = match self.ready(op.partition, group, now, wall_ms).await {
            Err(failure) => (failure, reply),
            Ok((served, _)) if served.subscriptions.len() >= max => (
                Failure::busy("the partition has as many subscriptions as it takes"),
                reply,
            ),
            Ok((served, done)) => {
                let Some(shares) = &mut served.shares else {
                    let failure = super::super::share::unknown(group);
                    done.push((reply, Done::Subscribed(Err(failure))));
                    return;
                };
                let Err(refused) = shares.own(group, epoch, Starting { op, reply }) else {
                    let mine = |sub: &mut super::Subscription<R>| sub.group == Some(group);
                    for before in served.subscriptions.extract_if(.., mine) {
                        let failure = Failure::new(
                            ErrorCode::MEMBER_FENCED,
                            "another member of the consumer group reads the partition now",
                        );
                        done.push((before.reply, Done::Ended(failure)));
                    }
                    return;
                };
                refused
            }
        };
        self.done
            .push((refused.1, Done::Subscribed(Err(refused.0))));
    }

    pub(super) async fn join(&mut self, op: JoinOp, reply: R, now: Instant, wall_ms: i64) {
        let ready = self
            .ready(op.partition, op.subscription, now, wall_ms)
            .await;
        let failure = match ready {
            Err(failure) => failure,
            Ok((served, done)) => {
                if let Some(shares) = &mut served.shares {
                    shares.join(&op, reply, now, done);
                    return;
                }
                super::super::share::unknown(op.subscription)
            }
        };
        self.done.push((reply, Done::Joined(Err(failure))));
    }

    pub(super) fn heard(&mut self, op: &HeartbeatOp, reply: R, now: Instant) {
        let heard = self
            .group_of(op.partition, op.subscription)
            .and_then(|(shares, _)| shares.heard(op, now));
        self.done.push((reply, Done::Heard(heard)));
    }

    pub(super) fn commit_offset(&mut self, op: &CommitOp, reply: R) {
        let failure = match self.served.get_mut(&op.partition) {
            None => Failure::unknown(op.partition),
            Some(served) => {
                let end = served.committed().get();
                if let Some(shares) = &mut served.shares {
                    shares.commit_offset(op, end, reply, &mut self.done);
                    return;
                }
                served.why_unshared(op.subscription)
            }
        };
        self.done.push((reply, Done::Committed(Err(failure))));
    }

    pub(super) async fn seek(&mut self, op: SeekOp, reply: R, now: Instant, wall_ms: i64) {
        let ready = self
            .ready(op.partition, op.subscription, now, wall_ms)
            .await;
        let to = match ready {
            Err(failure) => Err(failure),
            Ok((served, _)) => served.point(op.to).await,
        };
        let served = self.served.get_mut(&op.partition);
        let shares = served.and_then(|served| served.shares.as_mut());
        let (failure, reply) = match (to, shares) {
            (Err(failure), _) => (failure, reply),
            (Ok(_), None) => (super::super::share::unknown(op.subscription), reply),
            (Ok(to), Some(shares)) => match shares.seek(&op, to.get(), reply, &mut self.done) {
                Ok(()) => return,
                Err(refused) => refused,
            },
        };
        self.done.push((reply, Done::Sought(Err(failure))));
    }

    /// The groups of a partition and where its log ends.
    fn group_of(
        &mut self,
        partition: PartitionUid,
        subscription: SubscriptionUid,
    ) -> Result<(&mut Shares<S, R>, u64), Failure> {
        let served = self
            .served
            .get_mut(&partition)
            .ok_or_else(|| Failure::unknown(partition))?;
        if served.shares.is_none() {
            return Err(served.why_unshared(subscription));
        }
        let end = served.committed().get();
        served
            .shares
            .as_deref_mut()
            .map(|shares| (shares, end))
            .ok_or_else(|| super::super::share::unknown(subscription))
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
        self.served.get(&partition).map(|served| served.start())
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
            served.pass_over();
            let Some(shares) = served.shares.as_mut().filter(|shares| shares.is_due(now)) else {
                continue;
            };
            let home = Home {
                log: served.partition.log_mut(),
                stream: &served.stream,
                cut: served.keeper.as_deref().map(Keeper::cut),
                fielded: served.fielded,
            };
            // Boxed, so that every step is not as large as this one.
            Box::pin(shares.advance(home, &mut shard)).await;
            if core::mem::take(&mut shares.damaged) {
                served.report_damage(notices);
            }
        }
    }

    #[cfg(test)]
    pub(in crate::engine) fn looked_at_for_tests(&self, partition: PartitionUid) -> Option<u64> {
        self.served
            .get(&partition)?
            .shares
            .as_ref()?
            .looked_at_for_tests()
    }

    /// Lets out what the share groups did, after the step's commit.
    pub(super) async fn finish(&mut self, now: Instant, wall_ms: i64) {
        let mut held_back = false;
        let (served, mut shard, notices) = self.parts(now, wall_ms);
        for served in served.values_mut() {
            if served.wants_commit(now) {
                // What is not written yet does not leave.
                continue;
            }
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
                cut: served.keeper.as_deref().map(Keeper::cut),
                fielded: served.fielded,
            };
            Box::pin(shares.finish(home, &mut shard)).await;
            served.start_readers(shard.done);
            let Some(shares) = &mut served.shares else {
                continue;
            };
            held_back |= shares.held_back;
            let damaged = core::mem::take(&mut shares.damaged);
            if let Some(failure) = shares.failure().cloned() {
                notices.push(served.notice(super::Finding::Unshared(failure.message.clone())));
                served.unshared = Some(failure);
                served.shares = None;
            }
            for finding in shard.findings.drain(..) {
                notices.push(served.notice(finding));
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
            cut: self.keeper.as_deref().map(Keeper::cut),
            fielded: self.fielded,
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

    /// Has the members read whose epochs the journal has now.
    fn start_readers(&mut self, done: &mut Vec<(R, Done)>) {
        let start = self.partition.log().start_offset().get();
        let Some(shares) = &mut self.shares else {
            return;
        };
        let begun: Vec<_> = shares.start(start).collect();
        if begun.is_empty() {
            return;
        }
        for (Starting { op, reply }, from) in begun {
            match from {
                Ok(from) => self.begin(op, reply, Offset::new(from), done),
                Err(failure) => done.push((reply, Done::Subscribed(Err(failure)))),
            }
        }
        self.update_readers();
    }

    /// Notes for each consumer group that it is done with what its filter
    /// left out after the last message its reader got and committed.
    fn pass_over(&mut self) {
        let Some(shares) = &mut self.shares else {
            return;
        };
        for sub in &self.subscriptions {
            let leaves_out = sub.filter.is_some() || self.keeper.is_some();
            if let Some(group) = sub.group.filter(|_| leaves_out) {
                shares.pass(group, sub.sent.get(), sub.next.get());
            }
        }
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

impl<S: Fs + Clone, R> Served<S, R> {
    /// Has the readers of consumer groups follow the newest filters and
    /// settings.
    pub(super) fn update_readers(&mut self) {
        for sub in &mut self.subscriptions {
            let view = sub.group.and_then(|group| self.stream.subscription(group));
            if let Some(view) = view {
                sub.filter.clone_from(&view.filter);
                self.push |= sub.paused && !view.config.paused;
                sub.paused = view.config.paused;
            }
        }
    }
}
