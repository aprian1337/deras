// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Copies of dying messages for the dead-letter stream (ADR 0022).
//!
//! They go there in batches, one batch of a group at a time. If the stream
//! refuses one because of what is in it, each of its messages goes alone, so
//! that the one at fault is found and holds back no other. Any other refusal
//! is about the stream, and all of them wait.

use core::time::Duration;
use std::collections::BTreeSet;

use deras_core::share::Group;
use deras_core::share::journal::{Range, Reason};
use deras_io::{Fs, Instant};
use deras_proto::batch::{
    BatchBuilder, BatchEncoder, BatchView, Compression, EncodeError, Header, Limits, NewRecord,
    RecordView, Seal, reserved,
};
use deras_proto::error::ErrorCode;

use super::stretch::Found;
use super::{Burial, Home, Member, Shard};
use crate::engine::data::Failure;
use crate::engine::error::storage_failure;
use crate::engine::health::Finding;

/// Dying messages copied in one batch.
const MAX_BURIED: usize = 1000;

/// Bytes of messages after which such a batch takes no more.
const MAX_BURIED_BYTES: usize = 1 << 20;

/// Batches of a shard's partitions that are under way at once: each is in
/// memory until it is written.
const MAX_UNDER_WAY: usize = 16;

/// How long a group waits for one of those to be done.
const TURN: Duration = Duration::from_millis(10);

/// How long a dying message waits when its subscription has no dead-letter
/// stream, though it wants one.
const NO_STREAM_WAIT: Duration = Duration::from_secs(5);

/// How long to wait after a stream took no dead letter: twice as long each
/// time, up to the longest.
const WAITS: (Duration, Duration) = (Duration::from_secs(1), Duration::from_mins(1));

/// How long a message waits that was refused alone.
const ALONE_WAIT: Duration = Duration::from_mins(1);

/// Why dead letters are not taken.
#[derive(Debug)]
struct Refusal {
    code: ErrorCode,
    why: Box<str>,
    /// The message, if it is refused alone and others are taken.
    only: Option<u64>,
}

/// How the dead letters of one group get on.
#[derive(Debug)]
pub(super) struct Burials {
    /// Messages whose copy is under way.
    under_way: usize,
    /// Nothing is copied before then, and how long to wait after that.
    rests_until: Option<Instant>,
    wait: Duration,
    /// Messages that go alone, and when.
    alone: BTreeSet<(Instant, u64)>,
    /// Whether a batch went last, so that one of those is next.
    was_batch: bool,
    refusal: Option<Refusal>,
    /// The error that was said.
    said: Option<ErrorCode>,
}

impl Burials {
    pub(super) const fn new() -> Self {
        Self {
            under_way: 0,
            rests_until: None,
            wait: WAITS.0,
            alone: BTreeSet::new(),
            was_batch: false,
            refusal: None,
            said: None,
        }
    }

    /// The group went back to what its journal has, where every dying
    /// message waits for its copy.
    pub(super) fn reset(&mut self) {
        let said = self.said;
        *self = Self {
            said,
            ..Self::new()
        };
    }

    /// Something changed that may have been in the way.
    pub(super) const fn hurry(&mut self) {
        self.rests_until = None;
    }

    /// Messages that the stream refused by themselves.
    pub(super) fn refused(&self) -> u64 {
        self.alone.len() as u64
    }

    /// Why the stream does not take all of them.
    pub(super) fn error(&self) -> Option<ErrorCode> {
        self.refusal.as_ref().map(|refusal| refusal.code)
    }

    /// What to tell the operator, once for each change.
    pub(super) fn finding(&mut self, subscription: &str) -> Option<Finding> {
        let error = self.error();
        if error == self.said {
            return None;
        }
        self.said = error;
        Some(match &self.refusal {
            Some(refusal) => Finding::Undelivered {
                subscription: subscription.into(),
                why: refusal.why.clone(),
                only: refusal.only,
            },
            None => Finding::Delivered(subscription.into()),
        })
    }

    /// When there is something to copy next, as far as time has to pass.
    pub(super) fn next_at(&self, group: &Group) -> Option<Instant> {
        if self.under_way > 0 {
            return None;
        }
        let rests = self.rests_until;
        let batch = rests.filter(|_| group.has_burials());
        let alone = self.alone.first().map(|&(at, _)| at);
        let alone = alone.map(|at| rests.map_or(at, |rests| rests.max(at)));
        [batch, alone].into_iter().flatten().min()
    }

    fn rest(&mut self, now: Instant) {
        self.rests_until = Some(now.saturating_add(self.wait));
        self.wait = (self.wait * 2).min(WAITS.1);
    }

    fn refuse(&mut self, failure: Failure, only: Option<u64>) {
        self.refusal = Some(Refusal {
            code: failure.code,
            why: failure.message,
            only,
        });
    }

    /// All is well once no message is left that was refused alone.
    fn forget_refusal(&mut self) {
        if self.alone.is_empty() {
            self.refusal = None;
        }
    }

    /// Takes the message that goes alone now, if it is its turn.
    fn take_alone(&mut self, group: &Group, now: Instant) -> Option<u64> {
        let &(at, offset) = self.alone.first()?;
        if at > now || (group.has_burials() && !self.was_batch) {
            return None;
        }
        self.alone.pop_first();
        Some(offset)
    }

    /// The copy of `offsets` was written, or refused for a reason.
    pub(super) fn done(
        &mut self,
        group: &mut Group,
        offsets: &[u64],
        refused: Option<Failure>,
        now: Instant,
    ) {
        self.under_way = self.under_way.saturating_sub(offsets.len());
        let Some(failure) = refused else {
            for &offset in offsets {
                group.buried(offset);
            }
            self.wait = WAITS.0;
            self.forget_refusal();
            return;
        };
        if !is_about_the_batch(failure.code) {
            for &offset in offsets {
                group.bury_again(offset);
            }
            self.refuse(failure, None);
            self.rest(now);
            return;
        }
        if let &[offset] = offsets {
            self.alone.insert((now.saturating_add(ALONE_WAIT), offset));
            self.refuse(failure, Some(offset));
        } else {
            self.alone
                .extend(offsets.iter().map(|&offset| (now, offset)));
        }
    }
}

/// Whether an error is about what was sent, so that another batch may be
/// taken. What the disk, the load, or a full stream is to blame for goes for
/// every batch.
fn is_about_the_batch(code: ErrorCode) -> bool {
    matches!(
        code,
        ErrorCode::BATCH_TOO_LARGE
            | ErrorCode::CORRUPT_BATCH
            | ErrorCode::INVALID_BATCH
            | ErrorCode::INVALID_REQUEST
            | ErrorCode::INVALID_SUBJECT
            | ErrorCode::TOO_MANY_SUBJECTS
    )
}

impl<R: Clone> Member<R> {
    /// Takes dying messages off the group's hands: copies them for the
    /// dead-letter stream. Returns whether the group changed.
    pub(super) async fn bury<S: Fs + Clone>(
        &mut self,
        home: &mut Home<'_, S>,
        shard: &mut Shard<'_, R>,
    ) -> bool {
        let now = shard.now;
        let has_some = self.group.has_burials()
            || self.burials.alone.first().is_some_and(|&(at, _)| at <= now);
        if self.burials.under_way > 0
            || !has_some
            || self.burials.rests_until.is_some_and(|at| at > now)
        {
            return false;
        }
        self.burials.rests_until = None;
        let (stream, partition) = (home.stream, home.log.partition());
        let index = stream.index_of(partition).unwrap_or(0);
        let Some(to) = stream.dead_letters_of(index) else {
            // A stream with that name brings a new view, which wakes the
            // group sooner.
            self.burials.rests_until = Some(now.saturating_add(NO_STREAM_WAIT));
            let why = Failure::new(ErrorCode::UNKNOWN_STREAM, "there is no such stream");
            self.burials.refuse(why, None);
            return false;
        };
        if *shard.under_way >= MAX_UNDER_WAY {
            self.burials.rests_until = Some(now.saturating_add(TURN));
            return false;
        }
        let mut copy = Copy::new(index);
        let alone = self.burials.take_alone(&self.group, now);
        self.burials.was_batch = alone.is_none();
        if let Some(offset) = alone {
            copy.left = 1;
            self.copy_from(offset, &mut copy, home, shard).await;
            if copy.offsets.is_empty() && !copy.failed {
                // It is gone since.
                self.burials.forget_refusal();
            }
        } else {
            while copy.has_room()
                && let Some(offset) = self.group.next_burial()
            {
                self.copy_from(offset, &mut copy, home, shard).await;
            }
        }
        let Copy {
            mut builder,
            offsets,
            changed,
            ..
        } = copy;
        if offsets.is_empty() {
            return changed;
        }
        let seal = Seal {
            partition_uid: to,
            compression: Compression::None,
            producer: None,
        };
        let batch = match builder.finish(&seal, &mut BatchEncoder::new()) {
            Ok(batch) => batch,
            Err(error) => {
                let failure = Failure::new(ErrorCode::INVALID_BATCH, error.to_string());
                self.burials
                    .done(&mut self.group, &offsets, Some(failure), now);
                return true;
            }
        };
        self.burials.under_way = offsets.len();
        *shard.under_way += 1;
        shard.burials.push(Burial {
            from: partition,
            subscription: self.view.uid,
            offsets,
            to,
            batch,
        });
        changed
    }

    /// Copies the dying message at `offset`, and those that the group gives
    /// next as long as they are in the same batch, which is read once for
    /// all of them. One that cannot be read waits by itself.
    async fn copy_from<S: Fs + Clone>(
        &mut self,
        offset: u64,
        copy: &mut Copy,
        home: &mut Home<'_, S>,
        shard: &mut Shard<'_, R>,
    ) {
        let mut tries = u8::MAX;
        let found = shard.stretches.find(
            home,
            offset,
            &mut shard.reads,
            (&mut *shard.scratch, &mut *shard.buffers),
            &mut tries,
        );
        let failure = match found.await {
            Found::Here(at) => {
                // Every partition of a node has the same limits.
                let max_len = home.log.config().segment.limits.max_batch_len;
                copy.max_len = usize::try_from(max_len).unwrap_or(usize::MAX);
                let view = shard.stretches.view(at);
                self.copy_batch(
                    offset,
                    copy,
                    &home.stream.name,
                    view,
                    shard.scratch,
                    shard.now,
                );
                return;
            }
            Found::Damaged(_) | Found::Gone | Found::Nothing(_) => {
                self.group.remove(Range::one(offset));
                copy.changed = true;
                return;
            }
            Found::Later => Failure::busy("it is still being read"),
            Found::Unfit(failure) => failure,
            Found::Failed(error) => storage_failure(&error),
        };
        self.set_aside(offset, failure, copy, shard.now);
    }

    /// The message cannot be copied now, and holds back no other.
    fn set_aside(&mut self, offset: u64, failure: Failure, copy: &mut Copy, now: Instant) {
        self.burials.refuse(failure, Some(offset));
        self.burials
            .alone
            .insert((now.saturating_add(ALONE_WAIT), offset));
        copy.left -= 1;
        copy.failed = true;
        copy.changed = true;
    }

    /// Copies what is dying of one batch, from `offset` on.
    fn copy_batch(
        &mut self,
        mut offset: u64,
        copy: &mut Copy,
        stream: &str,
        view: Option<BatchView<'_>>,
        scratch: &mut Vec<u8>,
        now: Instant,
    ) {
        let records = view
            .as_ref()
            .and_then(|view| Some((view, view.records(scratch, &Limits::DEFAULT).ok()?)));
        if let Some((view, records)) = records {
            let base = view.base_offset().get();
            let end = base + u64::try_from(view.last_offset_delta()).unwrap_or(0) + 1;
            for record in records.flatten() {
                let at = base.saturating_add_signed(record.offset_delta.into());
                while offset <= at {
                    if offset < at {
                        // The batch does not have it.
                        self.group.remove(Range::one(offset));
                        copy.changed = true;
                    } else {
                        let timestamp_ms =
                            view.base_timestamp().saturating_add(record.timestamp_delta);
                        if !self.copy_one(offset, copy, stream, &record, timestamp_ms, now) {
                            return;
                        }
                    }
                    let next = self.group.first_burial();
                    if !copy.has_room() || next.is_none_or(|next| next >= end) {
                        return;
                    }
                    let Some(next) = self.group.next_burial() else {
                        return;
                    };
                    offset = next;
                }
            }
        }
        self.group.remove(Range::one(offset));
        copy.changed = true;
    }

    /// Adds a copy of `record`, the dying message at `offset`. Returns
    /// whether there may be room for another.
    fn copy_one(
        &mut self,
        offset: u64,
        copy: &mut Copy,
        stream: &str,
        record: &RecordView<'_>,
        timestamp_ms: i64,
        now: Instant,
    ) -> bool {
        // It may be gone since it was set aside.
        let Some((deliveries, reason, text)) = self.group.burial(offset) else {
            copy.changed = true;
            return true;
        };
        let tag = Tag {
            stream,
            partition: copy.partition,
            offset,
            subscription: &self.view.name,
            deliveries,
            reason,
            text,
        };
        match copy_record(&mut copy.builder, record, timestamp_ms, &tag, copy.max_len) {
            Ok(true) => {
                copy.offsets.push(offset);
                copy.left -= 1;
                true
            }
            Ok(false) => {
                // The next batch begins with it.
                self.group.bury_again(offset);
                copy.left = 0;
                false
            }
            Err(error) => {
                let failure = Failure::new(ErrorCode::INVALID_BATCH, error.to_string());
                self.set_aside(offset, failure, copy, now);
                true
            }
        }
    }
}

/// A batch of copies being put together.
struct Copy {
    builder: BatchBuilder,
    offsets: Vec<u64>,
    /// The index of the partition they are of.
    partition: usize,
    /// How many more messages to look at.
    left: usize,
    /// The largest batch that a partition takes.
    max_len: usize,
    /// Whether the group changed.
    changed: bool,
    /// Whether a message was set aside.
    failed: bool,
}

impl Copy {
    fn new(partition: usize) -> Self {
        Self {
            builder: BatchBuilder::new(),
            offsets: Vec::new(),
            partition,
            left: MAX_BURIED,
            max_len: 0,
            changed: false,
            failed: false,
        }
    }

    fn has_room(&self) -> bool {
        self.left > 0 && self.builder.batch_len() < MAX_BURIED_BYTES
    }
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

/// Adds a copy of `record`, which `tag` names, to `builder`, whose batch may
/// have `max_len` bytes. Returns whether there was room for it.
fn copy_record(
    builder: &mut BatchBuilder,
    record: &RecordView<'_>,
    timestamp_ms: i64,
    tag: &Tag<'_>,
    max_len: usize,
) -> Result<bool, EncodeError> {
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
            return Ok(false);
        }
        // Only the headers above made it too large for any batch. Where it
        // came from is what can still be told, and trying again would hold
        // up every dead letter after it.
        headers = &headers[own..];
        (record.key, record.value) = (None, None);
    }
    builder.push(&record, headers.iter().copied())?;
    Ok(true)
}
