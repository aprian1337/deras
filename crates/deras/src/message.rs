// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What an application publishes and what it reads back.

use std::fmt;
use std::ops::Range;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use deras_proto::batch::{Header, Headers, RecordView, reserved};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::{Error, Offset};

/// A message to publish.
///
/// A value on its own is enough: a producer takes a reference to anything
/// that serializes and sends it as JSON. Use a `Message` to add a key,
/// headers, or another subject, or to send bytes of your own.
///
/// ```
/// use deras::Message;
/// use serde::Serialize;
///
/// #[derive(Serialize)]
/// struct Order { id: u64, total_cents: u64 }
///
/// let order = Order { id: 7, total_cents: 1250 };
/// let message = Message::json(&order)?
///     .key("customer-42")
///     .subject("orders.eu.created")
///     .header("source", "checkout");
/// assert_eq!(message.value(), Some(&br#"{"id":7,"total_cents":1250}"#[..]));
/// # Ok::<(), deras::Error>(())
/// ```
///
/// `Message::default()` has no value, only what is added to it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Message {
    pub(crate) value: Option<Bytes>,
    pub(crate) key: Option<Bytes>,
    pub(crate) subject: Option<String>,
    pub(crate) headers: Vec<(String, Option<Bytes>)>,
    pub(crate) timestamp_ms: Option<i64>,
    pub(crate) partition: Option<u32>,
    pub(crate) expect: Option<Expect>,
    /// When queues may deliver it, and until when, as their headers hold it.
    deliver_at: Option<[u8; 8]>,
    expires_at: Option<[u8; 8]>,
}

/// What a message expects to be the last one before it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Expect {
    /// Of its subject, and not of the partition.
    pub(crate) of_subject: bool,
    pub(crate) last: Option<Offset>,
}

impl Message {
    /// A message with these bytes as its value.
    #[must_use]
    pub fn new(value: impl Into<Bytes>) -> Self {
        Self {
            value: Some(value.into()),
            ..Self::default()
        }
    }

    /// A message with `value` as JSON.
    ///
    /// For another format, serialize with its crate and pass the bytes to
    /// [`Message::new`].
    ///
    /// # Errors
    ///
    /// [`Error::Serialize`] if `value` cannot be written as JSON, such as a
    /// map whose keys are not text.
    pub fn json<T: Serialize + ?Sized>(value: &T) -> Result<Self, Error> {
        serde_json::to_vec(value)
            .map(Self::new)
            .map_err(|e| Error::Serialize(e.to_string()))
    }

    /// Sets the key: messages with the same key go to the same partition, in
    /// order.
    #[must_use]
    pub fn key(mut self, key: impl Into<Bytes>) -> Self {
        self.key = Some(key.into());
        self
    }

    /// Sets the subject, such as `orders.eu.created`, instead of the
    /// producer's.
    #[must_use]
    pub fn subject(mut self, subject: impl Into<String>) -> Self {
        self.subject = Some(subject.into());
        self
    }

    /// Adds a header. Names starting with `__deras.` are reserved, and a
    /// producer refuses them.
    #[must_use]
    pub fn header(mut self, name: impl Into<String>, value: impl Into<Bytes>) -> Self {
        self.headers.push((name.into(), Some(value.into())));
        self
    }

    /// Sets when the message was made, instead of when it is published.
    #[must_use]
    pub fn timestamp(mut self, at: SystemTime) -> Self {
        self.timestamp_ms = Some(to_ms(at));
        self
    }

    /// Has queues hold the message back until this time, at most 90 days
    /// ahead. A consumer of the stream itself sees it at once.
    #[must_use]
    pub fn deliver_at(mut self, at: SystemTime) -> Self {
        self.deliver_at = Some(reserved::timestamp_value(to_ms(at)));
        self
    }

    /// Has queues hold the message back for this long from now on. A consumer
    /// of the stream itself sees it at once.
    #[must_use]
    pub fn delay(self, delay: Duration) -> Self {
        let now = SystemTime::now();
        self.deliver_at(now.checked_add(delay).unwrap_or(now))
    }

    /// Has queues drop the message at this time if nobody has handled it by
    /// then.
    #[must_use]
    pub fn expires_at(mut self, at: SystemTime) -> Self {
        self.expires_at = Some(reserved::timestamp_value(to_ms(at)));
        self
    }

    /// Has queues drop the message if nobody has handled it this long from
    /// now on.
    #[must_use]
    pub fn ttl(self, ttl: Duration) -> Self {
        let now = SystemTime::now();
        match now.checked_add(ttl) {
            Some(at) => self.expires_at(at),
            None => self,
        }
    }

    /// Sends the message to this partition, whatever its key.
    #[must_use]
    pub const fn partition(mut self, partition: u32) -> Self {
        self.partition = Some(partition);
        self
    }

    /// Writes the message only if the last one in its partition has this
    /// offset, or, with `None`, if there is none. The server checks and
    /// writes in one step, so of several publishers that expect the same
    /// offset, one goes through.
    ///
    /// The others get [`Error::WrongLastOffset`], which says what the last
    /// message is. A message sent again because an answer was lost is not
    /// mistaken for another publisher's.
    ///
    /// Such a message travels in a batch of its own, and says which partition
    /// it is for: by [`key`](Self::key) or by [`partition`](Self::partition),
    /// unless the stream has only one.
    #[must_use]
    pub const fn expect_last(mut self, offset: Option<Offset>) -> Self {
        self.expect = Some(Expect {
            of_subject: false,
            last: offset,
        });
        self
    }

    /// Like [`expect_last`](Self::expect_last), but only messages with the
    /// same subject count, whatever others were published to the partition.
    /// The stream needs the setting `subject_index`.
    ///
    /// ```no_run
    /// # async fn f(accounts: deras::Producer) -> Result<(), deras::Error> {
    /// use deras::{Error, Message};
    ///
    /// // The state of account 42 was read up to here.
    /// let read_to = None;
    /// let opened = Message::new("opened")
    ///     .subject("accounts.42")
    ///     .key("42")
    ///     .expect_last_of_subject(read_to);
    /// match accounts.publish(opened).await {
    ///     Ok(receipt) => println!("written at {:?}", receipt.offset()),
    ///     Err(Error::WrongLastOffset { last, .. }) => {
    ///         println!("somebody else was first: read on to {last:?}, and decide again");
    ///     }
    ///     Err(error) => return Err(error),
    /// }
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub const fn expect_last_of_subject(mut self, offset: Option<Offset>) -> Self {
        self.expect = Some(Expect {
            of_subject: true,
            last: offset,
        });
        self
    }

    /// A message with this value, or with none.
    pub(crate) fn of(value: Option<Bytes>) -> Self {
        let mut message = Self::new(Bytes::new());
        message.value = value;
        message
    }

    /// The value, if it has one.
    #[must_use]
    pub fn value(&self) -> Option<&[u8]> {
        self.value.as_deref()
    }
}

/// What a producer publishes: a [`Message`], or a reference to a value to
/// send as JSON.
pub trait IntoMessage {
    /// The message to send.
    ///
    /// # Errors
    ///
    /// [`Error::Serialize`] if the value cannot be serialized.
    fn into_message(self) -> Result<Message, Error>;
}

impl IntoMessage for Message {
    fn into_message(self) -> Result<Message, Error> {
        Ok(self)
    }
}

impl<T: Serialize + ?Sized> IntoMessage for &T {
    fn into_message(self) -> Result<Message, Error> {
        Message::json(self)
    }
}

/// The headers of a message on their way into a batch: its subject, what
/// queues go by, its trace context, then its own.
#[derive(Clone)]
pub(crate) struct Outbound<'a> {
    subject: Option<&'a str>,
    deliver_at: Option<&'a [u8; 8]>,
    expires_at: Option<&'a [u8; 8]>,
    trace: std::slice::Iter<'a, (&'static str, String)>,
    own: std::slice::Iter<'a, (String, Option<Bytes>)>,
}

impl<'a> Outbound<'a> {
    pub(crate) fn new(
        subject: &'a str,
        trace: &'a [(&'static str, String)],
        message: &'a Message,
    ) -> Self {
        Self {
            subject: Some(subject),
            deliver_at: message.deliver_at.as_ref(),
            expires_at: message.expires_at.as_ref(),
            trace: trace.iter(),
            own: message.headers.iter(),
        }
    }
}

impl<'a> Iterator for Outbound<'a> {
    type Item = Header<'a>;

    fn next(&mut self) -> Option<Header<'a>> {
        if let Some(subject) = self.subject.take() {
            return Some(Header {
                key: reserved::SUBJECT,
                value: Some(subject.as_bytes()),
            });
        }
        let time = |key, at: &'a [u8; 8]| Header {
            key,
            value: Some(&at[..]),
        };
        if let Some(at) = self.deliver_at.take() {
            return Some(time(reserved::DELIVER_AT, at));
        }
        if let Some(at) = self.expires_at.take() {
            return Some(time(reserved::EXPIRES_AT, at));
        }
        if let Some((name, value)) = self.trace.next() {
            return Some(Header {
                key: name.as_bytes(),
                value: Some(value.as_bytes()),
            });
        }
        self.own.next().map(|(name, value)| Header {
            key: name.as_bytes(),
            value: value.as_deref(),
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let left = usize::from(self.subject.is_some())
            + usize::from(self.deliver_at.is_some())
            + usize::from(self.expires_at.is_some())
            + self.trace.len()
            + self.own.len();
        (left, Some(left))
    }
}

impl ExactSizeIterator for Outbound<'_> {}

/// A record read from a stream.
///
/// It shares the memory of the batch it came in: cloning it is cheap, and
/// keeping one keeps its whole batch. Copy what you need from a record you
/// keep for long.
#[derive(Clone, PartialEq, Eq)]
pub struct Record {
    partition: u32,
    offset: Offset,
    timestamp_ms: i64,
    data: Bytes,
    key: Option<Range<usize>>,
    value: Option<Range<usize>>,
    subject: Range<usize>,
    headers: Range<usize>,
    header_count: usize,
}

impl Record {
    /// Reads a record out of `data`, which holds its bytes. `None` if it has
    /// no subject, which every record a server stored has.
    pub(crate) fn new(
        partition: u32,
        offset: Offset,
        timestamp_ms: i64,
        data: &Bytes,
        view: &RecordView<'_>,
    ) -> Option<Self> {
        let place = |part: &[u8]| {
            // Every part was read out of `data`, so it starts inside it.
            let start = (part.as_ptr() as usize).wrapping_sub(data.as_ptr() as usize);
            start..start.wrapping_add(part.len())
        };
        let subject = view
            .headers
            .clone()
            .find(|header| header.key == reserved::SUBJECT)
            .and_then(|header| header.value)
            .filter(|value| std::str::from_utf8(value).is_ok())?;
        Some(Self {
            partition,
            offset,
            timestamp_ms,
            key: view.key.map(place),
            value: view.value.map(place),
            subject: place(subject),
            headers: place(view.headers.encoded()),
            header_count: view.headers.len(),
            data: data.clone(),
        })
    }

    fn part(&self, range: &Range<usize>) -> &[u8] {
        self.data.get(range.clone()).unwrap_or_default()
    }

    /// The partition it was read from.
    #[must_use]
    pub const fn partition(&self) -> u32 {
        self.partition
    }

    /// Its offset in the partition. To go on after this record, start from
    /// the next one.
    #[must_use]
    pub const fn offset(&self) -> Offset {
        self.offset
    }

    /// When it was made, or when the server stored it, by the stream's
    /// `timestamp_type`.
    #[must_use]
    pub fn timestamp(&self) -> SystemTime {
        from_ms(self.timestamp_ms)
    }

    /// The subject it was published to.
    #[must_use]
    pub fn subject(&self) -> &str {
        // `new` checked that it is UTF-8.
        std::str::from_utf8(self.part(&self.subject)).unwrap_or_default()
    }

    /// Its key, if it has one.
    #[must_use]
    pub fn key(&self) -> Option<&[u8]> {
        self.key.as_ref().map(|range| self.part(range))
    }

    /// Its value; empty if it has none.
    #[must_use]
    pub fn value(&self) -> &[u8] {
        self.value.as_ref().map_or(&[], |range| self.part(range))
    }

    /// Its value, sharing the batch's memory. `None` if it has none.
    #[must_use]
    pub fn value_bytes(&self) -> Option<Bytes> {
        self.value.clone().map(|range| self.data.slice(range))
    }

    /// The bytes of its key, value and headers.
    pub(crate) fn size(&self) -> usize {
        let of = |range: &Option<Range<usize>>| range.as_ref().map_or(0, Range::len);
        of(&self.key) + of(&self.value) + self.headers.len()
    }

    /// Its value read as JSON.
    ///
    /// # Errors
    ///
    /// [`Error::Deserialize`] if the value is not the JSON of a `T`.
    pub fn json<T: DeserializeOwned>(&self) -> Result<T, Error> {
        serde_json::from_slice(self.value()).map_err(|e| Error::Deserialize {
            partition: self.partition,
            offset: self.offset,
            message: e.to_string(),
        })
    }

    /// Its headers, in order, without the ones Deras uses itself.
    pub fn headers(&self) -> impl Iterator<Item = (&str, &[u8])> {
        Headers::from_encoded(self.part(&self.headers), self.header_count)
            .filter(|header| !header.key.starts_with(reserved::PREFIX))
            .filter_map(|header| {
                let name = std::str::from_utf8(header.key).ok()?;
                Some((name, header.value.unwrap_or_default()))
            })
    }

    /// The value of the first header with this name.
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&[u8]> {
        self.headers()
            .find_map(|(other, value)| (other == name).then_some(value))
    }
}

impl fmt::Debug for Record {
    /// Everything but the payload, which logs should not hold.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Record")
            .field("partition", &self.partition)
            .field("offset", &self.offset)
            .field("subject", &self.subject())
            .field("value_len", &self.value().len())
            .finish_non_exhaustive()
    }
}

/// Milliseconds since the Unix epoch, before it if negative.
pub(crate) fn to_ms(at: SystemTime) -> i64 {
    match at.duration_since(UNIX_EPOCH) {
        Ok(since) => i64::try_from(since.as_millis()).unwrap_or(i64::MAX),
        Err(before) => {
            i64::try_from(before.duration().as_millis()).map_or(i64::MIN, i64::wrapping_neg)
        }
    }
}

/// The time `ms` stands for, or the epoch if the platform cannot hold it.
pub(crate) fn from_ms(ms: i64) -> SystemTime {
    let distance = Duration::from_millis(ms.unsigned_abs());
    if ms >= 0 {
        UNIX_EPOCH.checked_add(distance)
    } else {
        UNIX_EPOCH.checked_sub(distance)
    }
    .unwrap_or(UNIX_EPOCH)
}

#[cfg(test)]
mod tests {
    use deras_proto::PartitionUid;
    use deras_proto::batch::{
        BatchBuilder, BatchEncoder, Compression, Decoded, Limits, NewRecord, Seal, decode,
    };

    use super::*;

    /// The record `message` turns into, as a consumer reads it.
    fn round_trip(message: &Message, trace: &[(&'static str, String)]) -> Record {
        let mut builder = BatchBuilder::new();
        let record = NewRecord {
            timestamp_ms: message.timestamp_ms.unwrap_or(9),
            key: message.key.as_deref(),
            value: message.value.as_deref(),
        };
        let headers = Outbound::new("orders.eu", trace, message);
        builder.push(&record, headers).unwrap();
        let uid = PartitionUid::new(1);
        let seal = Seal {
            partition_uid: uid,
            compression: Compression::None,
            producer: None,
        };
        let batch = Bytes::from(builder.finish(&seal, &mut BatchEncoder::new()).unwrap());
        let Ok(Decoded::Batch(view, _)) = decode(&batch, uid, &Limits::DEFAULT) else {
            panic!("the batch decodes");
        };
        let mut scratch = Vec::new();
        let record = view
            .records(&mut scratch, &Limits::DEFAULT)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        Record::new(3, Offset::new(40), view.base_timestamp(), &batch, &record).unwrap()
    }

    #[test]
    fn a_record_holds_what_the_message_did() {
        let made = UNIX_EPOCH + Duration::from_millis(1_700_000_000_123);
        let message = Message::json(&[1, 2])
            .unwrap()
            .key("k")
            .header("a", "1")
            .header("b", vec![0xff])
            .timestamp(made);
        let record = round_trip(&message, &[("traceparent", "00-x".into())]);
        assert_eq!(record.partition(), 3);
        assert_eq!(record.offset(), Offset::new(40));
        assert_eq!(record.timestamp(), made);
        assert_eq!(record.subject(), "orders.eu");
        assert_eq!(record.key(), Some(&b"k"[..]));
        assert_eq!(record.value(), b"[1,2]");
        assert_eq!(record.value_bytes().unwrap(), "[1,2]");
        assert_eq!(record.json::<Vec<u8>>().unwrap(), [1, 2]);
        assert_eq!(
            record.headers().collect::<Vec<_>>(),
            [("traceparent", &b"00-x"[..]), ("a", b"1"), ("b", b"\xff")]
        );
        assert_eq!(record.header("a"), Some(&b"1"[..]));
        assert_eq!(record.header("__deras.subject"), None);
        assert_eq!(
            format!("{record:?}"),
            "Record { partition: 3, offset: Offset(40), subject: \"orders.eu\", value_len: 5, .. }"
        );
    }

    #[test]
    fn a_record_without_key_or_value_says_so() {
        let record = round_trip(&Message::default(), &[]);
        assert_eq!(record.key(), None);
        assert_eq!(record.value(), b"");
        assert_eq!(record.value_bytes(), None);
        assert_eq!(record.headers().count(), 0);
        let bare = record.size();
        assert!(bare > 0, "its subject is a header");
        let full = Message::new("value").key("key").header("name", "text");
        let more = round_trip(&full, &[]).size() - bare;
        assert!((15..25).contains(&more), "{more}");
        let error = record.json::<u8>().unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with("the value at offset 40 of partition 3 could not be read:"),
            "{error}"
        );
    }

    #[test]
    fn values_that_are_not_json_are_refused() {
        let map = std::collections::BTreeMap::from([(vec![1_u8], 1)]);
        assert!(matches!((&map).into_message(), Err(Error::Serialize(_))));
        assert_eq!((&"a").into_message().unwrap().value(), Some(&b"\"a\""[..]));
        let raw = Message::new("a").partition(2).subject("s");
        assert_eq!(raw.clone().into_message().unwrap(), raw);
    }

    #[test]
    fn times_before_the_epoch_and_past_the_clock_do_not_panic() {
        assert_eq!(to_ms(UNIX_EPOCH - Duration::from_millis(5)), -5);
        assert_eq!(from_ms(-5), UNIX_EPOCH - Duration::from_millis(5));
        assert_eq!(to_ms(from_ms(86_400_000)), 86_400_000);
        let _ = from_ms(i64::MAX);
        let _ = from_ms(i64::MIN);
    }

    #[test]
    fn outbound_headers_know_how_many_are_left() {
        let trace = [("traceparent", String::from("t"))];
        let message = Message::default()
            .header("a", "1")
            .deliver_at(UNIX_EPOCH + Duration::from_millis(258))
            .expires_at(UNIX_EPOCH + Duration::from_millis(259));
        let mut headers = Outbound::new("s", &trace, &message);
        assert_eq!(headers.len(), 5);
        let fields = reserved::Reserved::parse(headers.clone()).unwrap();
        assert_eq!(
            (fields.subject, fields.deliver_at_ms, fields.expires_at_ms),
            (Some("s"), Some(258), Some(259))
        );
        for left in (0..5).rev() {
            assert!(headers.next().is_some());
            assert_eq!(headers.len(), left);
        }
        assert_eq!(headers.next(), None);
    }

    #[test]
    fn a_delay_and_a_time_to_live_count_from_now() {
        let before = to_ms(SystemTime::now());
        let message = Message::default()
            .delay(Duration::from_secs(5))
            .ttl(Duration::from_secs(9));
        let after = to_ms(SystemTime::now());
        let at = |value: Option<[u8; 8]>| i64::from_be_bytes(value.unwrap());
        assert!((before + 5000..=after + 5000).contains(&at(message.deliver_at)));
        assert!((before + 9000..=after + 9000).contains(&at(message.expires_at)));
        // Longer than the clock reaches: at once, and for ever.
        let message = Message::default().delay(Duration::MAX).ttl(Duration::MAX);
        assert!(at(message.deliver_at) <= to_ms(SystemTime::now()));
        assert_eq!(message.expires_at, None);
    }
}
