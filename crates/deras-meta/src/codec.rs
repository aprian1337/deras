// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! How catalog and producer changes and snapshots are written in the
//! metadata log.
//!
//! Each payload starts with a format version and a tag. Integers are
//! little-endian; a string is a `u16` length and UTF-8 bytes; an id is 16
//! bytes. Decoding is strict: anything [`encode_change`] or
//! [`encode_snapshot`] would not write is refused, so every payload has one
//! meaning, and a count can never claim more items than the bytes hold.

use deras_core::share::Mode;
use deras_core::subject::SubjectFilter;
use deras_proto::api::{ProducerEpoch, ProducerId, ProducerIdentity};
use deras_proto::route::HashVersion;
use deras_proto::subject::Pattern;
use deras_proto::{PartitionUid, RequestToken, StreamUid, SubscriptionUid};

use crate::catalog::{Change, Done, Op, PartitionMeta, Pending, StreamMeta};
use crate::name::{DEFAULT_NAMESPACE, StreamName};
use crate::producers::{NamedProducer, ProducerChange, ProducerIdSnapshot, ProducerName};
use crate::settings::{Explicit, Kind};
use crate::subscription::{Start, SubscriptionMeta, SubscriptionName};

/// The version of the payload format.
pub const CODEC_VERSION: u8 = 1;

mod tag {
    pub(super) const CREATE: u8 = 1;
    pub(super) const GROW: u8 = 2;
    pub(super) const COMMIT: u8 = 3;
    pub(super) const ABORT: u8 = 4;
    pub(super) const ALTER: u8 = 5;
    pub(super) const DELETE: u8 = 6;
    pub(super) const PURGE: u8 = 7;
    pub(super) const RESERVE_PRODUCER_IDS: u8 = 8;
    pub(super) const NAMED_PRODUCER: u8 = 9;
    pub(super) const SUBSCRIBE: u8 = 10;
    pub(super) const ALTER_SUBSCRIPTION: u8 = 11;
    pub(super) const UNSUBSCRIBE: u8 = 12;
    pub(super) const SNAPSHOT: u8 = 0x53;
}

/// Bytes one partition takes: its id and index.
const PARTITION_LEN: usize = 16 + 4;

/// A payload this version cannot read.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum DecodeError {
    /// Written by a format version this node does not know.
    #[error(
        "metadata format version {0} is not one this node reads; run the release that wrote it"
    )]
    Version(u8),
    /// Ends before a field does.
    #[error("metadata payload ends inside a field at byte {0}")]
    Short(usize),
    /// Bytes after the last field.
    #[error("metadata payload has bytes after its last field, at byte {0}")]
    Trailing(usize),
    /// A field holds a value it never holds.
    #[error("metadata payload has an invalid {what} at byte {at}")]
    Invalid {
        /// The field.
        what: &'static str,
        /// Where it starts.
        at: usize,
    },
}

/// Every stream, remembered token and producer ID: what a snapshot holds.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Snapshot {
    /// Streams in creation order.
    pub streams: Vec<StreamMeta>,
    /// Remembered request tokens, oldest first.
    pub tokens: Vec<Done>,
    /// Producer IDs reserved and named producers.
    pub producers: ProducerIdSnapshot,
}

/// One entry of the metadata log.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Record {
    /// A change to the streams.
    Stream(Change),
    /// A change to the producer IDs.
    Producer(ProducerChange),
}

/// Writes `change` as a payload.
pub fn encode_producer_change(change: &ProducerChange, out: &mut Vec<u8>) {
    out.push(CODEC_VERSION);
    match change {
        ProducerChange::Reserve { end } => {
            out.push(tag::RESERVE_PRODUCER_IDS);
            out.extend_from_slice(&end.to_le_bytes());
        }
        ProducerChange::Named {
            name,
            producer,
            previous,
            at_ms,
            forget,
        } => {
            out.push(tag::NAMED_PRODUCER);
            put_named(name, *producer, *previous, *at_ms, out);
            match forget {
                None => out.push(0),
                Some(forget) => {
                    out.push(1);
                    put_str(forget.as_str(), out);
                }
            }
        }
    }
}

/// Writes `change` as a payload.
pub fn encode_change(change: &Change, out: &mut Vec<u8>) {
    out.push(CODEC_VERSION);
    match change {
        Change::Create { stream } => {
            out.push(tag::CREATE);
            put_stream(stream, out);
        }
        Change::Grow {
            uid,
            epoch,
            settings,
            added,
            token,
        } => {
            out.push(tag::GROW);
            out.extend_from_slice(&uid.to_le_bytes());
            put_grow(*epoch, settings, added, out);
            put_token(*token, out);
        }
        Change::Commit { uid } => {
            out.push(tag::COMMIT);
            out.extend_from_slice(&uid.to_le_bytes());
        }
        Change::Abort { uid } => {
            out.push(tag::ABORT);
            out.extend_from_slice(&uid.to_le_bytes());
        }
        Change::Alter {
            uid,
            epoch,
            settings,
            token,
        } => {
            out.push(tag::ALTER);
            out.extend_from_slice(&uid.to_le_bytes());
            out.extend_from_slice(&epoch.to_le_bytes());
            put_settings(settings, out);
            put_token(*token, out);
        }
        Change::Delete { uid, epoch, token } => {
            out.push(tag::DELETE);
            out.extend_from_slice(&uid.to_le_bytes());
            out.extend_from_slice(&epoch.to_le_bytes());
            put_token(*token, out);
        }
        Change::Purge { uid } => {
            out.push(tag::PURGE);
            out.extend_from_slice(&uid.to_le_bytes());
        }
        Change::Subscribe {
            uid,
            subscription,
            token,
        } => {
            out.push(tag::SUBSCRIBE);
            out.extend_from_slice(&uid.to_le_bytes());
            put_subscription(subscription, out);
            put_token(*token, out);
        }
        Change::AlterSubscription {
            uid,
            subscription,
            token,
        } => {
            out.push(tag::ALTER_SUBSCRIPTION);
            out.extend_from_slice(&uid.to_le_bytes());
            put_subscription(subscription, out);
            put_token(*token, out);
        }
        Change::Unsubscribe {
            uid,
            subscription,
            token,
        } => {
            out.push(tag::UNSUBSCRIBE);
            out.extend_from_slice(&uid.to_le_bytes());
            out.extend_from_slice(&subscription.to_le_bytes());
            put_token(*token, out);
        }
    }
}

/// Reads a payload [`encode_change`] wrote.
///
/// # Errors
///
/// The payload is not one [`encode_change`] writes.
pub fn decode_change(bytes: &[u8]) -> Result<Change, DecodeError> {
    match decode_record(bytes)? {
        Record::Stream(change) => Ok(change),
        Record::Producer(_) => Err(DecodeError::Invalid {
            what: "change tag",
            at: 1,
        }),
    }
}

/// Reads a payload [`encode_change`] or [`encode_producer_change`] wrote.
///
/// # Errors
///
/// The payload is not one either writes.
pub fn decode_record(bytes: &[u8]) -> Result<Record, DecodeError> {
    let mut r = Reader::new(bytes)?;
    let change = match r.u8()? {
        tag::RESERVE_PRODUCER_IDS => {
            let at = r.pos;
            let end = r.u64()?;
            if end > ProducerId::MAX.get() + 1 {
                return Err(r.invalid("producer id", at));
            }
            r.finish()?;
            return Ok(Record::Producer(ProducerChange::Reserve { end }));
        }
        tag::NAMED_PRODUCER => {
            let named = r.named()?;
            let at = r.pos;
            let forget = match r.u8()? {
                0 => None,
                1 => Some(r.producer_name()?),
                _ => return Err(r.invalid("forgotten name", at)),
            };
            r.finish()?;
            return Ok(Record::Producer(ProducerChange::Named {
                name: named.name,
                producer: named.producer,
                previous: named.previous,
                at_ms: named.at_ms,
                forget,
            }));
        }
        tag::CREATE => Change::Create {
            stream: r.stream()?,
        },
        tag::GROW => {
            let uid = r.stream_uid()?;
            let (epoch, settings, added) = r.grow()?;
            Change::Grow {
                uid,
                epoch,
                settings,
                added,
                token: r.token()?,
            }
        }
        tag::COMMIT => Change::Commit {
            uid: r.stream_uid()?,
        },
        tag::ABORT => Change::Abort {
            uid: r.stream_uid()?,
        },
        tag::ALTER => Change::Alter {
            uid: r.stream_uid()?,
            epoch: r.u64()?,
            settings: r.settings()?,
            token: r.token()?,
        },
        tag::DELETE => Change::Delete {
            uid: r.stream_uid()?,
            epoch: r.u64()?,
            token: r.token()?,
        },
        tag::PURGE => Change::Purge {
            uid: r.stream_uid()?,
        },
        tag::SUBSCRIBE => Change::Subscribe {
            uid: r.stream_uid()?,
            subscription: r.subscription()?,
            token: r.token()?,
        },
        tag::ALTER_SUBSCRIPTION => Change::AlterSubscription {
            uid: r.stream_uid()?,
            subscription: r.subscription()?,
            token: r.token()?,
        },
        tag::UNSUBSCRIBE => Change::Unsubscribe {
            uid: r.stream_uid()?,
            subscription: r.subscription_uid()?,
            token: r.token()?,
        },
        _ => return Err(r.invalid("change tag", 1)),
    };
    r.finish()?;
    Ok(Record::Stream(change))
}

/// Writes a snapshot of every stream and token.
pub fn encode_snapshot(snapshot: &Snapshot, out: &mut Vec<u8>) {
    out.push(CODEC_VERSION);
    out.push(tag::SNAPSHOT);
    put_len32(snapshot.streams.len(), out);
    for stream in &snapshot.streams {
        put_stream(stream, out);
    }
    put_len32(snapshot.tokens.len(), out);
    for done in &snapshot.tokens {
        out.extend_from_slice(&done.token.to_le_bytes());
        out.push(match done.op {
            Op::Create => 0,
            Op::Alter => 1,
            Op::Delete => 2,
            Op::Subscribe => 3,
            Op::AlterSubscription => 4,
            Op::Unsubscribe => 5,
        });
        out.extend_from_slice(&done.stream.to_le_bytes());
    }
    // A node that never issued a producer ID writes no producer section,
    // as before producer IDs (#86); an empty section is never written.
    if snapshot.producers != ProducerIdSnapshot::default() {
        out.extend_from_slice(&snapshot.producers.reserved_end.to_le_bytes());
        put_len32(snapshot.producers.named.len(), out);
        for named in &snapshot.producers.named {
            put_named(
                &named.name,
                named.producer,
                named.previous,
                named.at_ms,
                out,
            );
        }
    }
}

/// Reads a payload [`encode_snapshot`] wrote.
///
/// # Errors
///
/// The payload is not one [`encode_snapshot`] writes.
pub fn decode_snapshot(bytes: &[u8]) -> Result<Snapshot, DecodeError> {
    let mut r = Reader::new(bytes)?;
    if r.u8()? != tag::SNAPSHOT {
        return Err(r.invalid("snapshot tag", 1));
    }
    // The smallest stream is far larger than this; it only bounds the
    // allocation by the bytes there are.
    let count = r.count32(32)?;
    let mut streams = Vec::with_capacity(count);
    for _ in 0..count {
        streams.push(r.stream()?);
    }
    let count = r.count32(16 + 1 + 16)?;
    let mut tokens = Vec::with_capacity(count);
    for _ in 0..count {
        let at = r.pos;
        let token = RequestToken::new(r.u128()?);
        if token.get() == 0 {
            return Err(r.invalid("request token", at));
        }
        let at = r.pos;
        let op = match r.u8()? {
            0 => Op::Create,
            1 => Op::Alter,
            2 => Op::Delete,
            3 => Op::Subscribe,
            4 => Op::AlterSubscription,
            5 => Op::Unsubscribe,
            _ => return Err(r.invalid("request kind", at)),
        };
        tokens.push(Done {
            token,
            op,
            stream: r.stream_uid()?,
        });
    }
    // A snapshot of a node that never issued a producer ID ends here.
    let producers = if r.pos == r.bytes.len() {
        ProducerIdSnapshot::default()
    } else {
        let at = r.pos;
        let reserved_end = r.u64()?;
        if reserved_end == 0 || reserved_end > ProducerId::MAX.get() + 1 {
            return Err(r.invalid("producer id", at));
        }
        let count = r.count32(2 + 1 + 8 + 2 + 1 + 8)?;
        let mut named: Vec<NamedProducer> = Vec::with_capacity(count);
        for _ in 0..count {
            let at = r.pos;
            let next = r.named()?;
            if named.last().is_some_and(|last| last.name >= next.name) {
                return Err(r.invalid("producer name order", at));
            }
            named.push(next);
        }
        ProducerIdSnapshot {
            reserved_end,
            named,
        }
    };
    r.finish()?;
    Ok(Snapshot {
        streams,
        tokens,
        producers,
    })
}

fn put_len32(len: usize, out: &mut Vec<u8>) {
    // Every list is bounded far below 2^32 by the catalog's limits.
    let len = u32::try_from(len).unwrap_or(u32::MAX);
    out.extend_from_slice(&len.to_le_bytes());
}

fn put_str(s: &str, out: &mut Vec<u8>) {
    // Names, patterns and setting values are at most 255 bytes.
    let len = u16::try_from(s.len()).unwrap_or(u16::MAX);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&s.as_bytes()[..usize::from(len)]);
}

fn put_named(
    name: &ProducerName,
    producer: ProducerIdentity,
    previous: Option<ProducerEpoch>,
    at_ms: i64,
    out: &mut Vec<u8>,
) {
    put_str(name.as_str(), out);
    out.extend_from_slice(&producer.id.get().to_le_bytes());
    out.extend_from_slice(&producer.epoch.get().to_le_bytes());
    match previous {
        None => out.push(0),
        Some(previous) => {
            out.push(1);
            out.extend_from_slice(&previous.get().to_le_bytes());
        }
    }
    out.extend_from_slice(&at_ms.to_le_bytes());
}

fn put_token(token: Option<RequestToken>, out: &mut Vec<u8>) {
    out.extend_from_slice(&token.map_or(0, RequestToken::get).to_le_bytes());
}

fn put_settings<K: Kind>(settings: &Explicit<K>, out: &mut Vec<u8>) {
    // There are about ten settings of each kind.
    out.push(u8::try_from(settings.len()).unwrap_or(u8::MAX));
    for (name, value) in settings.iter() {
        put_str(name, out);
        put_str(value, out);
    }
}

fn put_subscription(subscription: &SubscriptionMeta, out: &mut Vec<u8>) {
    out.extend_from_slice(&subscription.uid.to_le_bytes());
    put_str(subscription.name.as_str(), out);
    out.extend_from_slice(&subscription.epoch.to_le_bytes());
    out.push(match subscription.mode {
        Mode::Shared => 0,
        Mode::KeyShared => 1,
        Mode::Failover => 2,
        Mode::Exclusive => 3,
        Mode::Group => 4,
    });
    let patterns = subscription
        .filter
        .as_ref()
        .map_or(&[][..], SubjectFilter::patterns);
    // A filter has at least one pattern, and far fewer than 2^16.
    let count = u16::try_from(patterns.len()).unwrap_or(u16::MAX);
    out.extend_from_slice(&count.to_le_bytes());
    for pattern in patterns.iter().take(usize::from(count)) {
        put_str(pattern.as_str(), out);
    }
    let (start, at_ms) = match subscription.start {
        Start::Earliest => (0, 0),
        Start::Latest => (1, 0),
        Start::Timestamp(at_ms) => (2, at_ms),
    };
    out.push(start);
    out.extend_from_slice(&at_ms.to_le_bytes());
    put_settings(&subscription.settings, out);
}

fn put_partitions(partitions: &[PartitionMeta], out: &mut Vec<u8>) {
    put_len32(partitions.len(), out);
    for p in partitions {
        out.extend_from_slice(&p.uid.to_le_bytes());
        out.extend_from_slice(&p.index.to_le_bytes());
    }
}

fn put_grow(epoch: u64, settings: &Explicit, added: &[PartitionMeta], out: &mut Vec<u8>) {
    out.extend_from_slice(&epoch.to_le_bytes());
    put_settings(settings, out);
    put_partitions(added, out);
}

fn put_stream(stream: &StreamMeta, out: &mut Vec<u8>) {
    out.extend_from_slice(&stream.uid.to_le_bytes());
    put_str(DEFAULT_NAMESPACE, out);
    put_str(stream.name.as_str(), out);
    out.extend_from_slice(&stream.epoch.to_le_bytes());
    out.push(stream.hash_version.code());
    // At most the subject limit, far below 2^16.
    let subjects = u16::try_from(stream.subjects.len()).unwrap_or(u16::MAX);
    out.extend_from_slice(&subjects.to_le_bytes());
    for pattern in stream.subjects.iter().take(usize::from(subjects)) {
        put_str(pattern.as_str(), out);
    }
    put_partitions(&stream.partitions, out);
    put_settings(&stream.settings, out);
    // At most the subscription limit, far below 2^16.
    let subscriptions = u16::try_from(stream.subscriptions.len()).unwrap_or(u16::MAX);
    out.extend_from_slice(&subscriptions.to_le_bytes());
    for subscription in stream.subscriptions.iter().take(usize::from(subscriptions)) {
        put_subscription(subscription, out);
    }
    match &stream.pending {
        None => out.push(0),
        Some(Pending::Create { token }) => {
            out.push(1);
            put_token(*token, out);
        }
        Some(Pending::Grow {
            epoch,
            settings,
            added,
            token,
        }) => {
            out.push(2);
            put_grow(*epoch, settings, added, out);
            put_token(*token, out);
        }
    }
    out.push(u8::from(stream.deleting));
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Result<Self, DecodeError> {
        let mut r = Self { bytes, pos: 0 };
        match r.u8()? {
            CODEC_VERSION => Ok(r),
            other => Err(DecodeError::Version(other)),
        }
    }

    fn invalid(&self, what: &'static str, at: usize) -> DecodeError {
        let _ = self;
        DecodeError::Invalid { what, at }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], DecodeError> {
        let end = self
            .pos
            .checked_add(n)
            .filter(|&end| end <= self.bytes.len())
            .ok_or(DecodeError::Short(self.pos))?;
        let out = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(out)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], DecodeError> {
        let mut out = [0; N];
        out.copy_from_slice(self.take(N)?);
        Ok(out)
    }

    fn u8(&mut self) -> Result<u8, DecodeError> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16, DecodeError> {
        self.array().map(u16::from_le_bytes)
    }

    fn u32(&mut self) -> Result<u32, DecodeError> {
        self.array().map(u32::from_le_bytes)
    }

    fn u64(&mut self) -> Result<u64, DecodeError> {
        self.array().map(u64::from_le_bytes)
    }

    fn u128(&mut self) -> Result<u128, DecodeError> {
        self.array().map(u128::from_le_bytes)
    }

    fn stream_uid(&mut self) -> Result<StreamUid, DecodeError> {
        let at = self.pos;
        match self.u128()? {
            0 => Err(self.invalid("stream id", at)),
            uid => Ok(StreamUid::new(uid)),
        }
    }

    fn token(&mut self) -> Result<Option<RequestToken>, DecodeError> {
        let token = self.u128()?;
        Ok((token != 0).then(|| RequestToken::new(token)))
    }

    fn str(&mut self) -> Result<&'a str, DecodeError> {
        let at = self.pos;
        let len = usize::from(self.u16()?);
        core::str::from_utf8(self.take(len)?).map_err(|_| self.invalid("string", at))
    }

    /// A `u32` count of items of at least `item` bytes each.
    fn count32(&mut self, item: usize) -> Result<usize, DecodeError> {
        let at = self.pos;
        let count = usize::try_from(self.u32()?).map_err(|_| self.invalid("count", at))?;
        let room = (self.bytes.len() - self.pos) / item;
        if count > room {
            return Err(DecodeError::Short(at));
        }
        Ok(count)
    }

    fn producer_name(&mut self) -> Result<ProducerName, DecodeError> {
        let at = self.pos;
        let text = self.str()?;
        ProducerName::new(text).map_err(|_| self.invalid("producer name", at))
    }

    fn epoch(&mut self) -> Result<ProducerEpoch, DecodeError> {
        let at = self.pos;
        ProducerEpoch::new(self.u16()?).ok_or_else(|| self.invalid("producer epoch", at))
    }

    fn named(&mut self) -> Result<NamedProducer, DecodeError> {
        let name = self.producer_name()?;
        let at = self.pos;
        let id = ProducerId::new(self.u64()?).ok_or_else(|| self.invalid("producer id", at))?;
        let epoch = self.epoch()?;
        let at = self.pos;
        let previous = match self.u8()? {
            0 => None,
            1 => Some(self.epoch()?),
            _ => return Err(self.invalid("previous epoch", at)),
        };
        let at_ms = i64::from_le_bytes(self.array()?);
        Ok(NamedProducer::new(
            name,
            ProducerIdentity::new(id, epoch),
            previous,
            at_ms,
        ))
    }

    fn subscription_uid(&mut self) -> Result<SubscriptionUid, DecodeError> {
        let at = self.pos;
        match self.u128()? {
            0 => Err(self.invalid("subscription id", at)),
            uid => Ok(SubscriptionUid::new(uid)),
        }
    }

    fn pattern(&mut self) -> Result<Pattern, DecodeError> {
        let at = self.pos;
        let text = self.str()?;
        Pattern::new(text)
            .ok()
            .filter(|p| p.as_str() == text)
            .ok_or_else(|| self.invalid("subject pattern", at))
    }

    fn subscription(&mut self) -> Result<SubscriptionMeta, DecodeError> {
        let uid = self.subscription_uid()?;
        let at = self.pos;
        let name = SubscriptionName::new(self.str()?)
            .map_err(|_| self.invalid("subscription name", at))?;
        let epoch = self.u64()?;
        let at = self.pos;
        let mode = match self.u8()? {
            0 => Mode::Shared,
            1 => Mode::KeyShared,
            2 => Mode::Failover,
            3 => Mode::Exclusive,
            4 => Mode::Group,
            _ => return Err(self.invalid("subscription mode", at)),
        };
        let at = self.pos;
        let count = usize::from(self.u16()?);
        let mut patterns = Vec::with_capacity(count.min(self.bytes.len() - self.pos));
        for _ in 0..count {
            patterns.push(self.pattern()?);
        }
        let filter = if patterns.is_empty() {
            None
        } else {
            Some(SubjectFilter::new(patterns).map_err(|_| self.invalid("filter", at))?)
        };
        let at = self.pos;
        let start = (self.u8()?, i64::from_le_bytes(self.array()?));
        let start = match start {
            (0, 0) => Start::Earliest,
            (1, 0) => Start::Latest,
            (2, at_ms) => Start::Timestamp(at_ms),
            _ => return Err(self.invalid("subscription start", at)),
        };
        Ok(SubscriptionMeta {
            uid,
            name,
            epoch,
            mode,
            filter,
            start,
            settings: self.settings()?,
        })
    }

    fn settings<K: Kind>(&mut self) -> Result<Explicit<K>, DecodeError> {
        let at = self.pos;
        let count = usize::from(self.u8()?);
        if count > K::ALL.len() {
            return Err(self.invalid("setting count", at));
        }
        let mut settings = Explicit::default();
        let mut last: Option<&str> = None;
        for _ in 0..count {
            let at = self.pos;
            let name = self.str()?;
            let value = self.str()?;
            // In name order with no repeat, and in canonical form, as written.
            let ordered = last.is_none_or(|last| last < name);
            if !ordered
                || settings.restore(name, value).is_err()
                || settings.get(name) != Some(value)
            {
                return Err(self.invalid("setting", at));
            }
            last = Some(name);
        }
        Ok(settings)
    }

    /// Partitions numbered on from `first`, or from the first one's index.
    fn partitions(&mut self, first: Option<u32>) -> Result<Vec<PartitionMeta>, DecodeError> {
        let count = self.count32(PARTITION_LEN)?;
        let mut partitions: Vec<PartitionMeta> = Vec::with_capacity(count);
        for _ in 0..count {
            let at = self.pos;
            let uid = self.u128()?;
            let index = self.u32()?;
            let expected = match partitions.last() {
                Some(last) => last.index.checked_add(1),
                None => first.or(Some(index)),
            };
            if uid == 0 || expected != Some(index) {
                return Err(self.invalid("partition", at));
            }
            partitions.push(PartitionMeta {
                uid: PartitionUid::new(uid),
                index,
            });
        }
        Ok(partitions)
    }

    fn grow(&mut self) -> Result<(u64, Explicit, Vec<PartitionMeta>), DecodeError> {
        let epoch = self.u64()?;
        let settings = self.settings()?;
        // The catalog checks that the new partitions follow the old.
        let at = self.pos;
        let added = self.partitions(None)?;
        if added.is_empty() {
            return Err(self.invalid("new partitions", at));
        }
        Ok((epoch, settings, added))
    }

    fn stream(&mut self) -> Result<StreamMeta, DecodeError> {
        let uid = self.stream_uid()?;
        let at = self.pos;
        if self.str()? != DEFAULT_NAMESPACE {
            return Err(self.invalid("namespace", at));
        }
        let at = self.pos;
        let name = StreamName::new(self.str()?).map_err(|_| self.invalid("stream name", at))?;
        let epoch = self.u64()?;
        let at = self.pos;
        let hash_version =
            HashVersion::from_code(self.u8()?).ok_or_else(|| self.invalid("hash version", at))?;
        let count = usize::from(self.u16()?);
        let mut subjects = Vec::with_capacity(count.min(self.bytes.len() - self.pos));
        for _ in 0..count {
            subjects.push(self.pattern()?);
        }
        let partitions = self.partitions(Some(0))?;
        let settings = self.settings()?;
        let count = usize::from(self.u16()?);
        let mut subscriptions = Vec::with_capacity(count.min(self.bytes.len() - self.pos) / 64);
        for _ in 0..count {
            subscriptions.push(self.subscription()?);
        }
        let at = self.pos;
        let pending = match self.u8()? {
            0 => None,
            1 => Some(Pending::Create {
                token: self.token()?,
            }),
            2 => {
                let (epoch, settings, added) = self.grow()?;
                Some(Pending::Grow {
                    epoch,
                    settings,
                    added,
                    token: self.token()?,
                })
            }
            _ => return Err(self.invalid("pending change", at)),
        };
        let at = self.pos;
        let deleting = match self.u8()? {
            0 => false,
            1 => true,
            _ => return Err(self.invalid("deleting flag", at)),
        };
        Ok(StreamMeta {
            uid,
            name,
            epoch,
            subjects,
            hash_version,
            partitions,
            settings,
            subscriptions,
            pending,
            deleting,
        })
    }

    fn finish(self) -> Result<(), DecodeError> {
        if self.pos == self.bytes.len() {
            Ok(())
        } else {
            Err(DecodeError::Trailing(self.pos))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A reader over `body`, after the version byte.
    fn reader(body: &[u8]) -> (Vec<u8>, usize) {
        let mut bytes = vec![CODEC_VERSION];
        bytes.extend_from_slice(body);
        (bytes, 1)
    }

    fn partition(uid: u128, index: u32, out: &mut Vec<u8>) {
        out.extend_from_slice(&uid.to_le_bytes());
        out.extend_from_slice(&index.to_le_bytes());
    }

    #[test]
    fn a_count_the_bytes_cannot_hold_is_refused_where_it_stands() {
        // Two partitions claimed, one and most of a second present: the count
        // is refused before any partition is read.
        let mut body = 2u32.to_le_bytes().to_vec();
        partition(1, 0, &mut body);
        body.extend_from_slice(&[0; PARTITION_LEN - 1]);
        let (bytes, at) = reader(&body);
        let mut r = Reader::new(&bytes).unwrap();
        assert_eq!(r.partitions(Some(0)), Err(DecodeError::Short(at)));

        // Exactly as many as the bytes hold reads.
        let mut body = 2u32.to_le_bytes().to_vec();
        partition(1, 0, &mut body);
        partition(2, 1, &mut body);
        let (bytes, _) = reader(&body);
        let mut r = Reader::new(&bytes).unwrap();
        assert_eq!(r.partitions(Some(0)).map(|p| p.len()), Ok(2));
    }

    #[test]
    fn a_partition_needs_an_id_and_the_next_index() {
        for (raw, index) in [(0, 0), (5, 1)] {
            let mut body = 1u32.to_le_bytes().to_vec();
            partition(raw, index, &mut body);
            let (bytes, at) = reader(&body);
            let mut r = Reader::new(&bytes).unwrap();
            assert_eq!(
                r.partitions(Some(0)),
                Err(DecodeError::Invalid {
                    what: "partition",
                    at: at + 4
                }),
                "raw id {raw}, index {index}"
            );
        }
    }

    #[test]
    fn settings_read_back_all_at_once_and_only_in_name_order() {
        let all: Explicit = Explicit::parse([
            ("delete_acked", "true"),
            ("fsync", "none"),
            ("keep_unread", "false"),
            ("max_bytes", "-1"),
            ("max_message_bytes", "2048"),
            ("max_messages", "7"),
            ("overflow", "auto"),
            ("retention_bytes", "-1"),
            ("retention_ms", "1000"),
            ("subject_index", "true"),
            ("subject_limits", "a.* messages=1; > age=5"),
            ("timestamp_type", "append"),
        ])
        .unwrap();
        assert_eq!(all.len(), crate::settings::SETTINGS.len());
        let mut body = Vec::new();
        put_settings(&all, &mut body);
        let (bytes, _) = reader(&body);
        assert_eq!(
            Reader::new(&bytes).unwrap().settings::<crate::OfStream>(),
            Ok(all)
        );

        // A value as a client may send it, but not as it is stored.
        let mut body = vec![1];
        put_str("fsync", &mut body);
        put_str("interval:0250", &mut body);
        let (bytes, at) = reader(&body);
        assert_eq!(
            Reader::new(&bytes).unwrap().settings::<crate::OfStream>(),
            Err(DecodeError::Invalid {
                what: "setting",
                at: at + 1
            })
        );

        // Two settings out of order, and one setting twice.
        for pairs in [
            ["max_message_bytes", "2048", "fsync", "none"],
            ["fsync", "none", "fsync", "none"],
        ] {
            let mut body = vec![2];
            for text in pairs {
                put_str(text, &mut body);
            }
            let (bytes, at) = reader(&body);
            assert_eq!(
                Reader::new(&bytes).unwrap().settings::<crate::OfStream>(),
                Err(DecodeError::Invalid {
                    what: "setting",
                    at: at + 1 + 2 + pairs[0].len() + 2 + pairs[1].len()
                }),
                "{pairs:?}"
            );
        }
    }
}
