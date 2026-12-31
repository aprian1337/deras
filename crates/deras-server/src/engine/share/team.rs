// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The consumer groups of one partition (ADR 0019): each group's committed
//! offset and owner, and on the stream's first partition its members.

use super::{
    Arc, BTreeMap, Change, Done, Duration, ErrorCode, Failure, Instant, Standing, StreamView,
    SubscribeOp, SubscriptionId, SubscriptionUid, SubscriptionView, Writer,
};
use deras_core::members::{CommitError, Coordinator, Fenced, MemberId, Owned, Place, Report};
use deras_core::members::{Refused, Settings};
use deras_core::share::journal::Image;
use deras_proto::api::{ApiKey, DeleteSubscriptionRequest, Message as _};
use deras_proto::{PartitionUid, RequestToken};

use super::super::view::{MemberView, View};
use crate::conn::AdminRequest;

/// Epochs set aside at a time, so that few of them cost a write.
const RESERVE: u64 = 1000;

/// How long a group that nobody deleted though it was idle for long enough
/// waits before it asks again.
const EXPIRE_AGAIN: Duration = Duration::from_mins(1);

/// Has a member join a consumer group, on the stream's first partition.
#[derive(Clone, Debug)]
pub struct JoinOp {
    /// The partition.
    pub partition: PartitionUid,
    /// The group.
    pub subscription: SubscriptionUid,
    /// Whom the assignments go to, chosen by the driver.
    pub id: SubscriptionId,
    /// The member.
    pub member: MemberId,
    /// What it calls itself through every restart.
    pub instance: Option<Box<str>>,
    /// The partitions it has from before.
    pub holds: Vec<Owned>,
}

/// A member says that it is there.
#[derive(Clone, Debug)]
pub struct HeartbeatOp {
    /// The partition that coordinates.
    pub partition: PartitionUid,
    /// The group.
    pub subscription: SubscriptionUid,
    /// The member.
    pub member: MemberId,
    /// The newest assignment it saw.
    pub seen: u64,
    /// The partitions it has not given up.
    pub holds: Vec<Owned>,
    /// Whether it is about to go.
    pub leaves: bool,
}

/// Commits an offset of a consumer group.
#[derive(Clone, Copy, Debug)]
pub struct CommitOp {
    /// The partition.
    pub partition: PartitionUid,
    /// The group.
    pub subscription: SubscriptionUid,
    /// The epoch that the member has the partition with.
    pub epoch: u64,
    /// The offset that is read next.
    pub offset: u64,
}

/// What a member of a consumer group has now.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Assignment {
    /// Its number, which goes up with each change.
    pub version: u64,
    /// The partitions.
    pub owned: Vec<Owned>,
}

/// A consumer group that had no member for so long that it is to be deleted.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Expired {
    /// The partition that coordinates it.
    pub partition: PartitionUid,
    /// The group.
    pub subscription: SubscriptionUid,
    /// Its epoch when it was found to be idle.
    pub epoch: u64,
}

impl Expired {
    /// The request that deletes it, unless `view` does not have it any more
    /// as it was.
    pub(crate) fn delete(&self, view: &View) -> Option<AdminRequest> {
        let stream = &view.route(self.partition)?.stream;
        let group = stream.subscription(self.subscription)?;
        if group.epoch != self.epoch {
            return None;
        }
        // The same each time, so that asking twice deletes once.
        let token = RequestToken::new(self.subscription.get());
        let mut meta = Vec::new();
        DeleteSubscriptionRequest::new(stream.uid, &group.name, token).encode(&mut meta);
        Some(AdminRequest {
            api_key: ApiKey::DELETE_SUBSCRIPTION,
            api_version: 0,
            meta,
            only: Some((self.subscription, self.epoch)),
        })
    }
}

/// A member's open request.
#[derive(Debug)]
struct Line<R> {
    id: SubscriptionId,
    reply: R,
}

/// What the stream's first partition does for a group.
#[derive(Debug)]
struct Office<R> {
    group: Coordinator,
    lines: BTreeMap<MemberId, Line<R>>,
    /// Epochs below may be given out, as far as the journal goes.
    reserved: u64,
    /// Since when nobody is there, or 0.
    idle_since_ms: i64,
    /// What the journal has of the two.
    written: (u64, i64),
    /// When it is to be deleted.
    expires_at: Option<Instant>,
    /// How many members the view has, or `MAX` before it was first written.
    shown: usize,
}

/// One consumer group on one partition.
#[derive(Debug)]
pub(super) struct Team<R> {
    pub(super) view: Arc<SubscriptionView>,
    place: Place,
    /// The member that reads the partition.
    reader: Option<SubscriptionId>,
    office: Option<Office<R>>,
}

/// A member that starts to read once the journal says that it is the owner.
#[derive(Debug)]
pub(in crate::engine) struct Starting<R> {
    pub(in crate::engine) op: SubscribeOp,
    pub(in crate::engine) reply: R,
}

fn settings(view: &SubscriptionView) -> Settings {
    let max = view.config.max_consumers;
    Settings {
        session_timeout: view.timeouts.session,
        rebalance_timeout: view.timeouts.rebalance,
        max_members: (max > 0).then_some(max),
    }
}

fn count(stream: &StreamView) -> u32 {
    u32::try_from(stream.partitions.len()).unwrap_or(u32::MAX)
}

pub(super) fn fenced(view: &SubscriptionView, error: Fenced) -> Failure {
    Failure::new(
        ErrorCode::MEMBER_FENCED,
        format!("consumer group {}: {error}", view.name),
    )
}

impl<R> Team<R> {
    /// The oldest offset the group is not done with.
    pub(super) const fn oldest(&self) -> u64 {
        self.place.committed()
    }
}

impl<R: Clone> Team<R> {
    /// A group as the journal has it, or a new one that begins at `start`.
    /// The first partition coordinates.
    pub(super) fn new(
        view: &Arc<SubscriptionView>,
        from: Result<&Image, u64>,
        stream: &StreamView,
        is_first: bool,
        now: Instant,
    ) -> Self {
        let place = from.map_or_else(Place::new, Place::restore);
        let office = is_first.then(|| {
            let (reserved, idle) = from.map_or((0, 0), |i| (i.reserved(), i.idle_since_ms()));
            let (settings, count) = (settings(view), count(stream));
            // Without an epoch nobody was ever there, and with a time nobody
            // was there in the end.
            let group = if reserved > 0 && idle == 0 {
                Coordinator::recovering(settings, count, reserved, now)
            } else {
                Coordinator::new(settings, count, reserved)
            };
            Office {
                group,
                lines: BTreeMap::new(),
                reserved,
                idle_since_ms: idle,
                written: (reserved, idle),
                expires_at: None,
                shown: usize::MAX,
            }
        });
        Self {
            view: Arc::clone(view),
            place,
            reader: None,
            office,
        }
    }

    /// Takes the newest settings.
    pub(super) fn update(
        &mut self,
        view: &Arc<SubscriptionView>,
        stream: &StreamView,
        now: Instant,
    ) {
        if let Some(office) = &mut self.office {
            office.group.update(settings(view), count(stream), now);
        }
        self.view = Arc::clone(view);
    }

    pub(super) const fn is_read(&self) -> bool {
        self.reader.is_some()
    }

    // ---- the partition's part ----

    /// A member comes to read the partition.
    pub(super) fn own(&mut self, epoch: u64) -> Result<(), Failure> {
        self.reader = None;
        let attached = self.place.attach(epoch);
        attached.map_err(|error| fenced(&self.view, error))
    }

    /// The member that came may read, from the offset returned.
    pub(super) fn begin(&mut self, epoch: u64, id: SubscriptionId) -> Result<u64, Failure> {
        self.own(epoch)?;
        self.reader = Some(id);
        Ok(self.place.committed())
    }

    pub(super) fn commit(&mut self, op: &CommitOp, end: u64) -> Result<u64, Failure> {
        let committed = self.place.commit(op.epoch, op.offset, end);
        committed.map_err(|error| match error {
            CommitError::Fenced(error) => fenced(&self.view, error),
            error => Failure::new(
                ErrorCode::OFFSET_OUT_OF_RANGE,
                format!("consumer group {}: {error}", self.view.name),
            ),
        })
    }

    /// The owner is done with everything up to `sent`, and there is nothing
    /// for it before `next`.
    pub(super) fn pass(&mut self, sent: u64, next: u64) -> bool {
        let passes = self.place.committed() >= sent && self.place.committed() < next;
        if passes {
            self.place.advance(next);
        }
        passes
    }

    pub(super) fn may_seek(&self) -> Result<(), Failure> {
        if self.is_read() {
            return Err(Failure::new(
                ErrorCode::SUBSCRIPTION_IN_USE,
                format!(
                    "consumer group {} has a member that reads this partition; stop its members \
                     first",
                    self.view.name
                ),
            ));
        }
        Ok(())
    }

    pub(super) fn seek(&mut self, to: u64) -> Result<(), Failure> {
        self.may_seek()?;
        self.place.seek(to);
        Ok(())
    }

    // ---- the first partition's part ----

    fn office(&mut self) -> Result<&mut Office<R>, Failure> {
        self.office.as_mut().ok_or_else(|| {
            Failure::new(
                ErrorCode::INVALID_REQUEST,
                "the stream's first partition coordinates its consumer groups; send this there",
            )
        })
    }

    pub(super) fn join(
        &mut self,
        op: &JoinOp,
        reply: R,
        now: Instant,
        done: &mut Vec<(R, Done)>,
    ) -> Result<Duration, Failure> {
        let (name, max) = (self.view.name.clone(), self.view.config.max_consumers);
        let timeout = self.view.timeouts.session;
        let office = self.office()?;
        let joined = office
            .group
            .join(op.member, op.instance.as_deref(), &op.holds, now);
        joined.map_err(|_| {
            let failure = Failure::new(
                ErrorCode::TOO_MANY_CONSUMERS,
                format!("consumer group {name} has {max} members, which is all it takes"),
            );
            failure.retry_after(1000)
        })?;
        let line = Line { id: op.id, reply };
        if let Some(before) = office.lines.insert(op.member, line) {
            let failure = Failure::new(
                ErrorCode::MEMBER_FENCED,
                "the member joined again over another request",
            );
            done.push((before.reply, Done::Ended(failure)));
        }
        Ok(timeout)
    }

    pub(super) fn heard(&mut self, op: &HeartbeatOp, now: Instant) -> Result<(), Failure> {
        let name = self.view.name.clone();
        let office = self.office()?;
        let report = Report {
            seen: op.seen,
            holds: &op.holds,
        };
        office
            .group
            .heard(op.member, report, now)
            .map_err(|_: Refused| unknown_member(&name))?;
        if op.leaves {
            office.group.leave(op.member, now);
        }
        Ok(())
    }

    /// The request `id` is over: a member's assignments, or its reading.
    pub(super) fn part(&mut self, id: SubscriptionId, now: Instant) -> bool {
        if self.reader == Some(id) {
            self.reader = None;
            return true;
        }
        let Some(office) = &mut self.office else {
            return false;
        };
        let member = office.lines.iter().find(|(_, line)| line.id == id);
        let Some(member) = member.map(|(&member, _)| member) else {
            return false;
        };
        office.lines.remove(&member);
        office.group.cut_off(member, now);
        true
    }

    // ---- a step ----

    /// Does what time asks for.
    pub(super) fn tick(&mut self, now: Instant, wall_ms: i64) {
        let Some(office) = &mut self.office else {
            return;
        };
        office.group.tick(now);
        if office.group.next_epoch() > office.reserved {
            office.reserved = office.group.next_epoch() + RESERVE;
        }
        if !office.group.is_empty() {
            (office.idle_since_ms, office.expires_at) = (0, None);
        } else if !office.group.is_recovering() {
            if office.idle_since_ms == 0 {
                office.idle_since_ms = wall_ms.max(1);
                office.expires_at = None;
            }
            if let Some(after) = self.view.timeouts.expire_after {
                let gone = wall_ms.saturating_sub(office.idle_since_ms);
                let gone = Duration::from_millis(u64::try_from(gone).unwrap_or(0));
                let due = now.saturating_add(after.saturating_sub(gone));
                office.expires_at.get_or_insert(due);
            } else {
                office.expires_at = None;
            }
        }
    }

    pub(super) fn has_changes(&self) -> bool {
        let office = self.office.as_ref();
        self.place.has_changes()
            || office
                .is_some_and(|office| office.written != (office.reserved, office.idle_since_ms))
    }

    pub(super) fn write_changes(&mut self, writer: &mut Writer<'_>) {
        self.place.write_changes(writer);
        if let Some(office) = &mut self.office {
            if office.reserved != office.written.0 {
                writer.change(&Change::Reserved(office.reserved));
            }
            if office.idle_since_ms != office.written.1 {
                writer.change(&Change::Idle(office.idle_since_ms));
            }
            office.written = (office.reserved, office.idle_since_ms);
        }
    }

    pub(super) fn snapshot(&mut self, writer: &mut Writer<'_>) {
        self.place.snapshot(writer);
        if let Some(office) = &mut self.office {
            office.written = (0, 0);
        }
        self.write_changes(writer);
    }

    /// Goes back to what the journal has.
    pub(super) fn go_back(&mut self, image: &Image) {
        self.place = Place::restore(image);
        if let Some(office) = &mut self.office {
            office.reserved = image.reserved();
            office.idle_since_ms = image.idle_since_ms();
            office.written = (office.reserved, office.idle_since_ms);
        }
    }

    /// Tells the members what they have now, once the journal has the epochs
    /// that go with it, and returns whether to delete the group.
    pub(super) fn tell(&mut self, now: Instant, done: &mut Vec<(R, Done)>) -> bool {
        let Some(office) = &mut self.office else {
            return false;
        };
        if office.group.next_epoch() > office.written.0 {
            return false;
        }
        for member in office.group.take_replaced() {
            if let Some(line) = office.lines.remove(&member) {
                let failure = Failure::new(
                    ErrorCode::MEMBER_FENCED,
                    "another member with the same instance ID took this one's place",
                );
                done.push((line.reply, Done::Ended(failure)));
            }
        }
        let gone = |member: &MemberId, _: &mut Line<R>| !office.group.has(*member);
        for (_, line) in office.lines.extract_if(.., gone) {
            done.push((line.reply, Done::Ended(unknown_member(&self.view.name))));
        }
        let changed = office.group.take_changed();
        // Nothing changes for the others when one without a partition goes.
        if !changed.is_empty() || office.shown != office.group.len() {
            self.view.members.set(members_of(&office.group));
            office.shown = office.group.len();
        }
        for member in changed {
            if let Some(line) = office.lines.get(&member)
                && let Some((version, owned)) = office.group.assignment(member)
            {
                let assignment = Assignment { version, owned };
                done.push((line.reply.clone(), Done::Assigned(assignment)));
            }
        }
        let expires = office.expires_at.is_some_and(|at| at <= now);
        if expires {
            office.expires_at = Some(now.saturating_add(EXPIRE_AGAIN));
        }
        expires
    }

    pub(super) fn next_deadline(&self) -> Option<Instant> {
        let office = self.office.as_ref()?;
        let deadlines = [office.group.next_deadline(), office.expires_at];
        deadlines.into_iter().flatten().min()
    }

    /// Ends every request.
    pub(super) fn end(&mut self, failure: &Failure, done: &mut Vec<(R, Done)>) {
        if let Some(office) = &mut self.office {
            for (_, line) in core::mem::take(&mut office.lines) {
                done.push((line.reply, Done::Ended(failure.clone())));
            }
        }
    }

    /// Where the group is in a partition that has messages from `start` to
    /// `end`.
    pub(super) fn standing(&self, start: u64, end: u64) -> Standing {
        let oldest = self.place.committed().max(start);
        Standing {
            oldest,
            backlog: end.saturating_sub(oldest),
            consumers: u64::from(self.is_read()),
            ..Standing::default()
        }
    }
}

fn members_of(group: &Coordinator) -> Vec<MemberView> {
    let members = group.members().into_iter();
    members
        .map(|(id, instance)| {
            let owned = group.assignment(id).map(|(_, owned)| owned);
            let owned = owned.into_iter().flatten();
            MemberView {
                id,
                instance: instance.map(Into::into),
                partitions: owned.map(|owned| owned.partition).collect(),
            }
        })
        .collect()
}

fn unknown_member(group: &str) -> Failure {
    Failure::new(
        ErrorCode::UNKNOWN_MEMBER,
        format!("consumer group {group} does not know this member any more; it has to join again"),
    )
}
