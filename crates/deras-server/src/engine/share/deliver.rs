// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What leaves a partition for its share groups: messages for consumers, and
//! copies of dying ones for the dead-letter stream.

use std::collections::VecDeque;

use deras_core::share::journal::{Range, Reason};
use deras_core::share::{Group, Handed, How, Settlement};
use deras_core::subject::Filtered;
use deras_io::{Fs, Instant};
use deras_proto::api::Delivery;
use deras_proto::batch::{
    BatchBuilder, BatchEncoder, Compression, Header, Limits, NewRecord, RecordView, Seal, reserved,
};
use deras_proto::{Offset, PartitionUid};

use super::stretch::Found;
use super::{Burial, Home, Member, Shard, past};
use crate::engine::budget::{Claim, Share};
use crate::engine::data::{Done, Failure, SubscriptionId, room_for};
use crate::engine::error::storage_failure;

/// Dying messages copied in one batch.
const MAX_BURIED: usize = 100;

/// Bytes of messages after which such a batch takes no more.
const MAX_BURIED_BYTES: usize = 1 << 20;

/// How long a dying message waits when its subscription has no dead-letter
/// stream, though it wants one.
const NO_STREAM_WAIT: core::time::Duration = core::time::Duration::from_secs(5);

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
    pub(super) fn new(id: SubscriptionId, reply: R) -> Self {
        Self {
            id,
            reply,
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
        if self.group.config().paused {
            return 0;
        }
        let unseen = end.saturating_sub(self.group.end());
        let waiting = self.group.stats().available.saturating_add(unseen);
        // What the consumers have room for is about to go out.
        let waiting = waiting.saturating_sub(self.group.room_left());
        u32::try_from(waiting).unwrap_or(u32::MAX)
    }

    /// Tells a consumer that has no room, once, that messages wait.
    fn tell(
        &self,
        seat: &mut Seat<R>,
        waiting: u32,
        partition: PartitionUid,
        shard: &mut Shard<'_, R>,
    ) {
        if waiting == 0 {
            seat.told = false;
        } else if !seat.told && self.group.is_full(seat.id.0) {
            seat.told = true;
            let notice = HandedDone {
                partition,
                batch_count: 0,
                lock_ms: 0,
                ready: waiting,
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

    /// Takes dying messages off the group's hands: copies them for the
    /// dead-letter stream. Returns whether the group changed.
    pub(super) async fn bury<S: Fs + Clone>(
        &mut self,
        home: &mut Home<'_, S>,
        shard: &mut Shard<'_, R>,
    ) -> bool {
        if self.burying > 0
            || !self.group.has_burials()
            || self.bury_at.is_some_and(|at| at > shard.now)
        {
            return false;
        }
        self.bury_at = None;
        let (stream, partition) = (home.stream, home.log.partition());
        let index = stream.index_of(partition).unwrap_or(0);
        let Some(to) = stream.dead_letters_of(index) else {
            // A stream with that name brings a new view, which wakes the
            // group sooner.
            self.bury_at = Some(shard.now.saturating_add(NO_STREAM_WAIT));
            return false;
        };
        let mut changed = false;
        let mut builder = BatchBuilder::new();
        let mut offsets = Vec::new();
        // Every partition of a node has the same limits.
        let max_len = home.log.config().segment.limits.max_batch_len;
        let max_len = usize::try_from(max_len).unwrap_or(usize::MAX);
        while offsets.len() < MAX_BURIED && builder.batch_len() < MAX_BURIED_BYTES {
            let Some((offset, deliveries, reason, text)) = self.group.next_burial() else {
                break;
            };
            let tag = Tag {
                stream: &stream.name,
                partition: index,
                offset,
                subscription: &self.view.name,
                deliveries,
                reason,
                text,
            };
            let mut tries = u8::MAX;
            let found = shard.stretches.find(
                home,
                offset,
                &mut shard.reads,
                (&mut *shard.scratch, &mut *shard.buffers),
                &mut tries,
            );
            let copied = match found.await {
                Found::Here(at) => copy(&mut builder, at, &tag, max_len, shard),
                Found::Damaged(_) | Found::Gone | Found::Nothing(_) => Copied::Lost,
                Found::Later | Found::Failed(_) | Found::Unfit(_) => Copied::Not,
            };
            match copied {
                Copied::Yes => offsets.push(offset),
                Copied::Lost => {
                    self.group.remove(Range::one(offset));
                    changed = true;
                }
                Copied::Full => {
                    // The next batch begins with it.
                    self.group.bury_again(offset);
                    break;
                }
                Copied::Not => {
                    self.group.bury_again(offset);
                    self.rest_burials(shard.now);
                    break;
                }
            }
        }
        if offsets.is_empty() {
            return changed;
        }
        let seal = Seal {
            partition_uid: to,
            compression: Compression::None,
            producer: None,
        };
        let Ok(batch) = builder.finish(&seal, &mut BatchEncoder::new()) else {
            for offset in offsets {
                self.group.bury_again(offset);
            }
            self.rest_burials(shard.now);
            return changed;
        };
        self.burying = offsets.len();
        shard.burials.push(Burial {
            from: partition,
            subscription: self.view.uid,
            offsets,
            to,
            batch,
        });
        changed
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

enum Copied {
    Yes,
    /// The log does not have it.
    Lost,
    /// The batch has no room left for it.
    Full,
    Not,
}

/// Where a dead letter comes from.
struct Tag<'a> {
    stream: &'a str,
    partition: usize,
    offset: u64,
    subscription: &'a str,
    deliveries: u32,
    reason: Reason,
    text: Option<&'a str>,
}

/// Adds a copy of the message that `tag` names to `builder`, whose batch may
/// have `max_len` bytes.
fn copy<R>(
    builder: &mut BatchBuilder,
    at: usize,
    tag: &Tag<'_>,
    max_len: usize,
    shard: &mut Shard<'_, R>,
) -> Copied {
    let Some(view) = shard.stretches.view(at) else {
        return Copied::Lost;
    };
    let base = view.base_offset().get();
    let Ok(records) = view.records(shard.scratch, &Limits::DEFAULT) else {
        return Copied::Lost;
    };
    for record in records {
        let Ok(record) = record else {
            return Copied::Lost;
        };
        if base.saturating_add_signed(record.offset_delta.into()) == tag.offset {
            let timestamp_ms = view.base_timestamp().saturating_add(record.timestamp_delta);
            return copy_record(builder, &record, timestamp_ms, tag, max_len);
        }
    }
    Copied::Lost
}

fn copy_record(
    builder: &mut BatchBuilder,
    record: &RecordView<'_>,
    timestamp_ms: i64,
    tag: &Tag<'_>,
    max_len: usize,
) -> Copied {
    let partition = tag.partition.to_string();
    let offset = tag.offset.to_string();
    let deliveries = tag.deliveries.to_string();
    let mut headers: Vec<Header<'_>> = record
        .headers
        .clone()
        // Its time was up to the subscription, and it is no duplicate.
        .filter(|header| {
            ![
                reserved::DELIVER_AT,
                reserved::EXPIRES_AT,
                reserved::DEDUP_ID,
            ]
            .contains(&header.key)
        })
        .collect();
    let named = [
        (&b"x-deras-origin-stream"[..], tag.stream),
        (b"x-deras-origin-partition", &partition),
        (b"x-deras-origin-offset", &offset),
        (b"x-deras-origin-subscription", tag.subscription),
        (b"x-deras-origin-deliveries", &deliveries),
        (b"x-deras-origin-reason", tag.reason.as_str()),
    ];
    let text = tag
        .text
        .map(|text| (&b"x-deras-origin-reason-text"[..], text));
    let own = headers.len();
    headers.extend(named.into_iter().chain(text).map(|(key, value)| Header {
        key,
        value: Some(value.as_bytes()),
    }));
    let mut headers = &headers[..];
    let mut record = NewRecord {
        timestamp_ms,
        key: record.key,
        value: record.value,
    };
    let fits = |record, headers: &[Header<'_>]| {
        builder
            .len_of(record, headers.iter().copied())
            .is_ok_and(|len| builder.batch_len().saturating_add(len) <= max_len)
    };
    if !fits(&record, headers) {
        if !builder.is_empty() {
            return Copied::Full;
        }
        // Only the headers above made it too large for any batch. Where it
        // came from is what can still be told, and trying again would hold
        // up every dead letter after it.
        headers = &headers[own..];
        (record.key, record.value) = (None, None);
    }
    match builder.push(&record, headers.iter().copied()) {
        Ok(_) => Copied::Yes,
        Err(_) => Copied::Not,
    }
}
