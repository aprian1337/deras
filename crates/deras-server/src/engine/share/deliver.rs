// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What leaves a partition for the consumers of its share groups.

use std::collections::VecDeque;

use deras_core::share::journal::Range;
use deras_core::share::{Group, Handed, How, Settlement};
use deras_core::subject::Filtered;
use deras_io::{Fs, Instant};
use deras_proto::api::{ConsumerPlace, Delivery};
use deras_proto::{Offset, PartitionUid};

use super::stretch::Found;
use super::{Home, Member, Shard, past};
use crate::engine::budget::{Claim, Share};
use crate::engine::data::{Done, Failure, SubscriptionId, room_for};
use crate::engine::error::storage_failure;

/// Messages handed to a consumer.
#[derive(Debug, PartialEq, Eq)]
pub struct HandedDone {
    /// The partition.
    pub partition: PartitionUid,
    /// Whole batches in `data`.
    pub batch_count: u32,
    /// How long the messages are locked from here on, in milliseconds.
    pub lock_ms: u32,
    /// Messages that wait for a consumer with room.
    pub ready: u32,
    /// Where the consumer stands among the others.
    pub place: Option<ConsumerPlace>,
    /// Which messages, by offset.
    pub deliveries: Vec<Delivery>,
    /// The batches, cut to those messages, back to back.
    pub data: Vec<u8>,
    /// The memory `data` takes, counted until it is dropped.
    pub claim: Claim,
}

/// An attached consumer, and what is on its way to it.
#[derive(Debug)]
pub(super) struct Seat<R> {
    pub(super) id: SubscriptionId,
    pub(super) reply: R,
    /// What the consumers are ordered by, which each chose for all of its
    /// partitions.
    number: Option<u64>,
    /// Where that puts it.
    place: Option<ConsumerPlace>,
    /// Handed out and not pushed yet, by offset.
    out: VecDeque<Out>,
    /// Pushed and not sent yet.
    unsent: Share,
    /// How much the last push brought, as a guess at the next.
    typical: usize,
    tries: u8,
    /// Whether it knows that messages wait for a consumer with room.
    told: bool,
}

/// Messages handed out together.
#[derive(Clone, Copy, Debug)]
struct Out {
    range: Range,
    attempt: u32,
    deliveries: u32,
    until: Instant,
}

impl<R> Seat<R> {
    pub(super) fn new(id: SubscriptionId, number: Option<u64>, reply: R) -> Self {
        Self {
            id,
            reply,
            number,
            place: None,
            out: VecDeque::new(),
            unsent: Share::default(),
            typical: 0,
            tries: 0,
            told: false,
        }
    }

    /// Has it hear once more that messages wait, if it has no room for them.
    pub(super) const fn tell_again(&mut self) {
        self.told = false;
    }

    /// Forgets what is on its way to it.
    pub(super) fn empty(&mut self) {
        self.out.clear();
    }

    /// Releases what never left for it.
    pub(super) fn give_back(self, group: &mut Group, now: Instant, wall_ms: i64) {
        // The last first, so that none is taken back by one before it.
        for out in self.out.into_iter().rev() {
            let release = Settlement {
                range: out.range,
                attempt: out.attempt,
                how: How::Release,
            };
            group.settle(&release, now, wall_ms, &mut Vec::new());
        }
    }
}

/// What delivering came to.
#[derive(Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "a consumer's push may come to any of these together"
)]
pub(super) struct Delivered {
    /// There is more to push, in the next step.
    pub(super) more: bool,
    /// Something waits until what was pushed before is sent.
    pub(super) held_back: bool,
    /// The group lost messages, which the journal has to be told.
    pub(super) lost: bool,
    /// To the disk.
    pub(super) damaged: bool,
    /// The log cannot be read.
    pub(super) failure: Option<Failure>,
}

/// A push being put together.
struct Push {
    data: Vec<u8>,
    batches: u32,
    deliveries: Vec<Delivery>,
    until: Option<Instant>,
}

/// Orders the consumers by their numbers, so that those of all partitions
/// agree on who stands where.
pub(super) fn order<R>(seats: &mut [Seat<R>]) {
    let mut numbers: Vec<_> = seats.iter().filter_map(|seat| seat.number).collect();
    numbers.sort_unstable();
    let count = |n: usize| u32::try_from(n).unwrap_or(u32::MAX);
    for seat in seats {
        seat.place = seat.number.map(|number| {
            let place = numbers.partition_point(|&other| other < number);
            ConsumerPlace::new(count(numbers.len()), count(place))
        });
    }
}

impl<R: Clone> Member<R> {
    /// Puts what was handed out on its way to its consumer.
    pub(super) fn assign(&mut self, handed: &Handed, now: Instant) {
        let Some(seat) = self
            .seats
            .iter_mut()
            .find(|seat| seat.id.0 == handed.consumer)
        else {
            return;
        };
        let out = Out {
            range: handed.range,
            attempt: handed.attempt,
            deliveries: handed.deliveries,
            until: now.saturating_add(handed.lock),
        };
        let at = seat
            .out
            .partition_point(|other| other.range.base <= out.range.base);
        seat.out.insert(at, out);
    }

    /// Pushes to each consumer what it was handed, one push each.
    pub(super) async fn deliver<S: Fs + Clone>(
        &mut self,
        home: &mut Home<'_, S>,
        end: u64,
        shard: &mut Shard<'_, R>,
    ) -> Delivered {
        let mut delivered = Delivered::default();
        let partition = home.log.partition();
        let mut seats = core::mem::take(&mut self.seats);
        let waiting = self.waiting(end);
        for seat in &mut seats {
            if seat.out.is_empty() {
                self.tell(seat, waiting, partition, shard);
                continue;
            }
            let spent = shard.unsent.is_spent();
            let Some(room) = room_for(seat.unsent.used(), spent, shard.max_push) else {
                delivered.held_back = true;
                continue;
            };
            let mut push = Push {
                data: shard.pool.take(seat.typical),
                batches: 0,
                deliveries: Vec::new(),
                until: None,
            };
            self.gather(seat, &mut push, room, home, shard, &mut delivered)
                .await;
            delivered.more |= !seat.out.is_empty() && seat.tries == 0;
            if push.batches == 0 {
                shard.pool.give(push.data);
                continue;
            }
            seat.typical = push.data.len();
            seat.told = waiting > 0;
            let data = shard.pool.fit(push.data);
            let until = push.until.unwrap_or(shard.now);
            let lock = until.saturating_duration_since(shard.now);
            let handed = HandedDone {
                partition,
                batch_count: push.batches,
                lock_ms: u32::try_from(lock.as_millis()).unwrap_or(u32::MAX),
                ready: waiting,
                place: seat.place,
                deliveries: push.deliveries,
                claim: shard.unsent.claim_for(Some(&seat.unsent), data.capacity()),
                data,
            };
            shard
                .done
                .push((seat.reply.clone(), Done::Handed(Box::new(handed))));
        }
        self.seats = seats;
        delivered
    }

    /// Messages that wait for a consumer with room, as far as the group
    /// knows without a look at them.
    fn waiting(&self, end: u64) -> u32 {
        if self.group.is_paused() {
            return 0;
        }
        let unseen = end.saturating_sub(self.group.end());
        let waiting = self.group.stats().available.saturating_add(unseen);
        // What the consumers have room for is about to go out.
        let waiting = waiting.saturating_sub(self.group.room_left());
        u32::try_from(waiting).unwrap_or(u32::MAX)
    }

    /// Tells a consumer that has no room, once, that messages wait, and then
    /// that none do any more.
    fn tell(
        &self,
        seat: &mut Seat<R>,
        waiting: u32,
        partition: PartitionUid,
        shard: &mut Shard<'_, R>,
    ) {
        if seat.told == (waiting > 0) {
            return;
        }
        let is_full = self.group.is_full(seat.id.0);
        seat.told = waiting > 0 && is_full;
        if is_full {
            let notice = HandedDone {
                partition,
                batch_count: 0,
                lock_ms: 0,
                ready: waiting,
                place: seat.place,
                deliveries: Vec::new(),
                data: Vec::new(),
                claim: Claim::none(),
            };
            shard
                .done
                .push((seat.reply.clone(), Done::Handed(Box::new(notice))));
        }
    }

    /// Adds batches to `push` until it has `room` bytes or the seat has
    /// nothing more on its way.
    async fn gather<S: Fs + Clone>(
        &mut self,
        seat: &mut Seat<R>,
        push: &mut Push,
        room: usize,
        home: &mut Home<'_, S>,
        shard: &mut Shard<'_, R>,
        delivered: &mut Delivered,
    ) {
        while let Some(first) = seat.out.front().map(|out| out.range.base) {
            if push.data.len() >= room {
                return;
            }
            let found = shard.stretches.find(
                home,
                first,
                &mut shard.reads,
                (&mut *shard.scratch, &mut *shard.buffers),
                &mut seat.tries,
            );
            match found.await {
                Found::Here(at) => self.add_batch(seat, push, at, shard),
                Found::Later => return,
                Found::Damaged(damage) => {
                    self.lose(first, &damage);
                    drop_below(&mut seat.out, past(first, damage.resume));
                    (delivered.lost, delivered.damaged) = (true, true);
                }
                Found::Gone => {
                    // Retention took it; the group hears of it in the next
                    // step.
                    drop_below(&mut seat.out, past(first, home.log.start_offset()));
                    delivered.lost = true;
                }
                Found::Nothing(next) => {
                    // A limit or a purge took them since.
                    for out in seat.out.iter().filter(|out| out.range.base < next) {
                        let last = out.range.last.min(next - 1);
                        self.group.remove(Range { last, ..out.range });
                    }
                    drop_below(&mut seat.out, next);
                    delivered.lost = true;
                }
                Found::Unfit(failure) => {
                    delivered.failure = Some(failure);
                    seat.out.clear();
                    return;
                }
                Found::Failed(error) => {
                    delivered.failure = Some(storage_failure(&error));
                    seat.out.clear();
                    return;
                }
            }
        }
    }

    /// Adds what the seat gets of one batch.
    fn add_batch(
        &mut self,
        seat: &mut Seat<R>,
        push: &mut Push,
        at: usize,
        shard: &mut Shard<'_, R>,
    ) {
        let there = shard.stretches.offsets(at, shard.scratch);
        let (_, last, _) = shard.stretches.batch(at);
        let added = push.deliveries.len();
        while let Some(&out) = seat.out.front().filter(|out| out.range.base <= last) {
            seat.out.pop_front();
            let range = Range {
                base: out.range.base,
                last: out.range.last.min(last),
            };
            let rest = Range {
                base: last + 1,
                last: out.range.last,
            };
            if rest.base <= rest.last {
                let at = seat.out.partition_point(|o| o.range.base <= rest.base);
                seat.out.insert(at, Out { range: rest, ..out });
            }
            for offset in range.base..=range.last {
                if there
                    .as_ref()
                    .is_some_and(|there| there.binary_search(&offset).is_err())
                {
                    // A limit or a purge took it since.
                    self.group.remove(Range::one(offset));
                    continue;
                }
                // Its lock may have run out meanwhile, or it was taken back.
                if self.group.is_out(offset, out.attempt) {
                    note(&mut push.deliveries, added, offset, &out);
                    push.until = Some(push.until.map_or(out.until, |until| until.min(out.until)));
                }
            }
        }
        let runs = &push.deliveries[added..];
        if runs.is_empty() {
            return;
        }
        let count: u32 = runs.iter().map(|run| run.count).sum();
        let runs = runs.iter().map(|run| {
            let last = run.base_offset.get() + u64::from(run.count) - 1;
            (run.base_offset, Offset::new(last))
        });
        let buffers = (&mut *shard.scratch, &mut *shard.buffers);
        match shard
            .stretches
            .cut(at, (runs, count), buffers, &mut push.data)
        {
            Ok(Filtered::Unchanged) => {
                push.data.extend_from_slice(shard.stretches.batch(at).2);
            }
            Ok(Filtered::Reencoded { .. }) => {}
            // It was read when the group looked at it, so this does not
            // happen. The locks run out.
            Ok(_) | Err(_) => {
                push.deliveries.truncate(added);
                return;
            }
        }
        push.batches += 1;
    }
}

/// Adds a message to the runs of a push that begin at `from`.
fn note(runs: &mut Vec<Delivery>, from: usize, offset: u64, out: &Out) {
    if let Some(run) = runs[from..].last_mut()
        && run.base_offset.get() + u64::from(run.count) == offset
        && (run.attempt, run.deliveries) == (out.attempt, out.deliveries)
    {
        run.count += 1;
        return;
    }
    let base = Offset::new(offset);
    runs.push(Delivery::new(base, 1, out.attempt, out.deliveries));
}

/// Forgets the messages below `offset`.
fn drop_below(out: &mut VecDeque<Out>, offset: u64) {
    out.retain_mut(|out| {
        out.range.base = out.range.base.max(offset);
        out.range.base <= out.range.last
    });
}
