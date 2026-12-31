// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The requests a session has in flight, one slot each.
//!
//! A slot keeps what a request needs until it is answered: its header, its
//! deadline, and a part per partition, each with its answer so far. Slots
//! and their parts are reused, so a busy connection stops allocating once
//! its slots have grown. Every slot has a generation that its release
//! raises, so an answer that arrives for a request already ended, by its
//! deadline or a cancel, finds no slot and is dropped.

use std::sync::Arc;

use deras_core::subject::SubjectFilter;
use deras_io::Instant;
use deras_proto::api::Position;
use deras_proto::frame::{Header, RequestId};
use deras_proto::{Offset, PartitionUid, ShardId, SubscriptionUid};

use crate::engine::{Claim, Failure};

/// Where an answer goes: a slot, its generation, the round of work it
/// belongs to, and the part of the request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CallRef {
    /// The slot.
    pub slot: u32,
    /// The slot's generation when the work was sent.
    pub generation: u32,
    /// The request's round when the work was sent: a fetch reads, then
    /// watches, then reads again, and answers from an earlier round are
    /// dropped.
    pub round: u32,
    /// The part, by its place in the request.
    pub part: u32,
}

impl CallRef {
    /// Work whose answer nobody waits for.
    pub const NONE: Self = Self {
        slot: u32::MAX,
        generation: 0,
        round: 0,
        part: 0,
    };
}

/// What a request in flight is.
#[derive(Debug)]
pub(super) enum Kind {
    Free,
    Admin,
    Produce,
    Fetch {
        max_bytes: u32,
        min_bytes: u32,
        wait_until: Instant,
        filter: Option<Arc<SubjectFilter>>,
        /// Whether the fetch waits for data, with a watch per partition.
        watching: bool,
    },
    Subscribe {
        partition: PartitionUid,
        /// Whether the first response went out: from then on the
        /// subscription has no deadline.
        started: bool,
    },
    Consume {
        partition: PartitionUid,
        subscription: SubscriptionUid,
        /// As for a subscription.
        started: bool,
    },
    Settle,
    Purge,
    /// A member of a consumer group.
    Join {
        partition: PartitionUid,
        /// As for a subscription.
        started: bool,
    },
    Heartbeat,
    Commit,
    Seek,
    Erase,
}

impl Kind {
    /// Whether the request goes on until one side ends it.
    const fn stays(&self) -> bool {
        matches!(
            self,
            Self::Subscribe { .. } | Self::Consume { .. } | Self::Join { .. }
        )
    }
}

/// One partition of a request.
#[derive(Debug)]
pub(super) struct Part {
    pub(super) partition: PartitionUid,
    pub(super) shard: ShardId,
    pub(super) failure: Option<Failure>,
    pub(super) base_offset: Offset,
    pub(super) log_append_time: i64,
    pub(super) log_start_offset: Offset,
    pub(super) high_watermark: Offset,
    pub(super) position: Position,
    pub(super) next_offset: Offset,
    /// Bytes the fetch may return for the partition.
    pub(super) max: u32,
    pub(super) batch_count: u32,
    pub(super) data: Vec<u8>,
    /// The memory `data` takes, counted until the fetch is answered.
    pub(super) claim: Claim,
    /// A later round read a batch past `max`, which was left for the next
    /// fetch: the part takes nothing more.
    pub(super) full: bool,
}

impl Part {
    /// Whether a fetch can read more from this partition: it has not
    /// failed, and holds less than its limit. A part that holds nothing can
    /// always read, since its first batch goes whatever its size.
    pub(super) fn can_take_more(&self) -> bool {
        let held = u32::try_from(self.data.len()).unwrap_or(u32::MAX);
        self.failure.is_none() && !self.full && (held == 0 || held < self.max)
    }

    pub(super) fn new(partition: PartitionUid) -> Self {
        Self {
            partition,
            shard: ShardId::new(0),
            failure: None,
            base_offset: Offset::ZERO,
            log_append_time: -1,
            log_start_offset: Offset::ZERO,
            high_watermark: Offset::ZERO,
            position: Position::Latest,
            next_offset: Offset::ZERO,
            max: 0,
            batch_count: 0,
            data: Vec::new(),
            claim: Claim::none(),
            full: false,
        }
    }
}

/// One request in flight.
#[derive(Debug)]
pub(super) struct Slot {
    index: u32,
    generation: u32,
    pub(super) header: Header,
    pub(super) deadline: Instant,
    pub(super) kind: Kind,
    pub(super) parts: Vec<Part>,
    /// Answers still to come in this round.
    pub(super) outstanding: u32,
    pub(super) round: u32,
    /// The shard every forwarded part went to.
    pub(super) hint: Option<ShardId>,
}

impl Slot {
    /// Where the answer to part `part` of this round goes.
    pub(super) fn call_ref(&self, part: usize) -> CallRef {
        CallRef {
            slot: self.index,
            generation: self.generation,
            round: self.round,
            part: u32::try_from(part).unwrap_or(u32::MAX),
        }
    }

    const fn is_live(&self) -> bool {
        !matches!(self.kind, Kind::Free)
    }

    /// Whether the deadline still holds: a subscription loses it once its
    /// first response went out.
    const fn has_deadline(&self) -> bool {
        !matches!(
            self.kind,
            Kind::Free
                | Kind::Subscribe { started: true, .. }
                | Kind::Consume { started: true, .. }
                | Kind::Join { started: true, .. }
        )
    }
}

/// Every slot of a session.
#[derive(Debug)]
pub(super) struct Slots {
    all: Vec<Slot>,
    free: Vec<u32>,
    max: u32,
    live: usize,
}

impl Slots {
    /// Room for `max` requests in flight; slots are made as they are needed.
    pub(super) fn new(max: u32) -> Self {
        Self {
            all: Vec::new(),
            free: Vec::new(),
            max,
            live: 0,
        }
    }

    /// Requests in flight.
    pub(super) const fn live(&self) -> usize {
        self.live
    }

    /// Takes a slot for a request, or `None` at the limit.
    pub(super) fn take(&mut self, header: Header, kind: Kind, deadline: Instant) -> Option<usize> {
        if self.live >= self.max as usize {
            return None;
        }
        let index = if let Some(index) = self.free.pop() {
            index as usize
        } else {
            let index = self.all.len();
            self.all.push(Slot {
                index: u32::try_from(index).unwrap_or(u32::MAX),
                generation: 0,
                header,
                deadline,
                kind: Kind::Free,
                parts: Vec::new(),
                outstanding: 0,
                round: 0,
                hint: None,
            });
            index
        };
        let slot = &mut self.all[index];
        assert!(!slot.is_live(), "a free slot holds no request");
        slot.header = header;
        slot.deadline = deadline;
        slot.kind = kind;
        slot.outstanding = 0;
        slot.round = 0;
        slot.hint = None;
        assert!(slot.parts.is_empty(), "a free slot holds no parts");
        self.live += 1;
        Some(index)
    }

    /// Frees a slot, and returns the buffers of its parts, emptied.
    pub(super) fn free(&mut self, index: usize) -> impl Iterator<Item = Vec<u8>> + '_ {
        let slot = &mut self.all[index];
        assert!(slot.is_live(), "only a live slot is freed");
        slot.kind = Kind::Free;
        slot.generation = slot.generation.wrapping_add(1);
        self.live -= 1;
        self.free.push(slot.index);
        slot.parts.drain(..).map(|part| part.data)
    }

    /// The live slot an answer is for, if its request is still in flight.
    pub(super) fn find(&self, call: CallRef) -> Option<usize> {
        let index = call.slot as usize;
        let slot = self.all.get(index)?;
        (slot.is_live() && slot.generation == call.generation).then_some(index)
    }

    /// The live slot of the request with this ID.
    pub(super) fn find_request(&self, id: RequestId) -> Option<usize> {
        self.all
            .iter()
            .position(|slot| slot.is_live() && slot.header.request_id == id)
    }

    pub(super) fn get(&self, index: usize) -> &Slot {
        &self.all[index]
    }

    pub(super) fn get_mut(&mut self, index: usize) -> &mut Slot {
        &mut self.all[index]
    }

    /// Whether a subscription is live, which keeps its connection open.
    pub(super) fn has_subscription(&self) -> bool {
        self.live > 0 && self.all.iter().any(|slot| slot.kind.stays())
    }

    /// The earliest deadline that still holds.
    pub(super) fn next_deadline(&self) -> Option<Instant> {
        if self.live == 0 {
            return None;
        }
        self.all
            .iter()
            .filter(|slot| slot.has_deadline())
            .map(|slot| slot.deadline)
            .min()
    }

    /// The live slots past their deadline at `now`.
    pub(super) fn expired(&self, now: Instant) -> Vec<usize> {
        if self.live == 0 {
            return Vec::new();
        }
        self.all
            .iter()
            .enumerate()
            .filter(|(_, slot)| slot.has_deadline() && slot.deadline <= now)
            .map(|(index, _)| index)
            .collect()
    }

    /// The live slots that wait for records to come rather than for work to
    /// finish: subscriptions, and fetches with nothing to return yet.
    pub(super) fn idle_indexes(&self) -> Vec<usize> {
        self.all
            .iter()
            .enumerate()
            .filter(|(_, slot)| {
                slot.kind.stays() || matches!(slot.kind, Kind::Fetch { watching: true, .. })
            })
            .map(|(index, _)| index)
            .collect()
    }

    /// Every live slot.
    pub(super) fn live_indexes(&self) -> Vec<usize> {
        self.all
            .iter()
            .enumerate()
            .filter(|(_, slot)| slot.is_live())
            .map(|(index, _)| index)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use deras_proto::api::ApiKey;
    use deras_proto::frame::{Flags, Kind as FrameKind};

    use super::*;

    fn header(id: u32) -> Header {
        Header::new(
            FrameKind::Request,
            Flags::EMPTY,
            ApiKey::PRODUCE,
            0,
            RequestId::new(id),
            0,
        )
    }

    fn at(ms: u64) -> Instant {
        Instant::from_nanos(ms * 1_000_000)
    }

    #[test]
    fn slots_are_bounded_and_reused_with_a_new_generation() {
        let mut slots = Slots::new(2);
        let a = slots.take(header(1), Kind::Produce, at(10)).unwrap();
        let b = slots.take(header(2), Kind::Admin, at(5)).unwrap();
        assert!(slots.take(header(3), Kind::Produce, at(1)).is_none());
        assert_eq!(slots.live(), 2);
        let old = slots.get(a).call_ref(0);
        assert_eq!(slots.find(old), Some(a));
        assert_eq!(slots.find_request(RequestId::new(2)), Some(b));
        assert_eq!(slots.next_deadline(), Some(at(5)));
        assert_eq!(slots.expired(at(7)), [b]);
        slots.get_mut(a).parts.push(Part::new(PartitionUid::new(1)));
        assert_eq!(slots.free(a).count(), 1);
        assert_eq!(
            slots.find(old),
            None,
            "an answer for the old request is dropped"
        );
        let again = slots.take(header(4), Kind::Produce, at(9)).unwrap();
        assert_eq!(again, a, "the slot is reused");
        assert_ne!(slots.get(again).call_ref(0), old);
        assert_eq!(slots.find(CallRef::NONE), None);
        assert_eq!(slots.live_indexes().len(), 2);
    }

    #[test]
    fn a_started_subscription_has_no_deadline_but_keeps_the_connection() {
        let mut slots = Slots::new(4);
        assert!(!slots.has_subscription());
        assert_eq!(slots.next_deadline(), None);
        assert!(slots.expired(at(1)).is_empty(), "nothing is in flight");
        let kind = Kind::Subscribe {
            partition: PartitionUid::new(1),
            started: true,
        };
        let index = slots.take(header(1), kind, at(1)).unwrap();
        assert!(slots.has_subscription());
        assert_eq!(slots.next_deadline(), None);
        assert!(
            slots.expired(at(100)).is_empty(),
            "a live subscription never expires"
        );
        let _ = slots.free(index);
        assert!(!slots.has_subscription());
    }
}
