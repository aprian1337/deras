// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Kafka's v2 record encoding, unchanged (ADR 0006).
//!
//! ```text
//! length            varint   bytes after this field
//! attributes        i8       unused, zero
//! timestamp_delta   varlong  relative to the batch's base_timestamp
//! offset_delta      varint   relative to the batch's base_offset
//! key_length        varint   -1 for a null key
//! key               bytes
//! value_length      varint   -1 for a null value
//! value             bytes
//! header_count      varint
//! headers           key_length varint, key, value_length varint (-1: null), value
//! ```

use super::{BatchError, EncodeError, varint};

/// One record header. Keys are bytes as stored; Kafka clients read them as UTF-8.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header<'a> {
    /// The header's name.
    pub key: &'a [u8],
    /// The header's value, or `None` for null.
    pub value: Option<&'a [u8]>,
}

/// A record to encode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Record<'a> {
    /// Kafka's record attributes; unused, normally zero.
    pub attributes: i8,
    /// Milliseconds after the batch's `base_timestamp`.
    pub timestamp_delta: i64,
    /// Offset relative to the batch's `base_offset`.
    pub offset_delta: i32,
    /// The record key, or `None` for null.
    pub key: Option<&'a [u8]>,
    /// The record value, or `None` for null.
    pub value: Option<&'a [u8]>,
    /// The record headers, including any reserved `__deras.` headers.
    pub headers: &'a [Header<'a>],
}

/// Length of a null field: the varint -1, which takes one byte.
const NULL_LEN: usize = 1;

/// Length of a nullable field: its varint and its bytes.
fn nullable_len(field: Option<&[u8]>) -> Result<usize, EncodeError> {
    match field {
        None => Ok(NULL_LEN),
        Some(bytes) => {
            let len = i32::try_from(bytes.len()).map_err(|_| EncodeError::FieldTooLong)?;
            Ok(varint::len(i64::from(len)) + bytes.len())
        }
    }
}

fn write_nullable(out: &mut Vec<u8>, field: Option<&[u8]>) {
    match field {
        None => varint::write(out, -1),
        Some(bytes) => {
            // nullable_len checked that the length fits an i32.
            varint::write(out, i64::try_from(bytes.len()).unwrap_or(i64::MAX));
            out.extend_from_slice(bytes);
        }
    }
}

/// A record's fields apart from its headers, which [`Fields::write`] takes
/// from any iterator, so a caller need not collect them into a slice first.
#[derive(Clone, Copy)]
pub(super) struct Fields<'a> {
    pub(super) attributes: i8,
    pub(super) timestamp_delta: i64,
    pub(super) offset_delta: i32,
    pub(super) key: Option<&'a [u8]>,
    pub(super) value: Option<&'a [u8]>,
}

impl Fields<'_> {
    /// Bytes after the length field.
    fn body_len<'h>(
        &self,
        headers: impl ExactSizeIterator<Item = Header<'h>>,
    ) -> Result<usize, EncodeError> {
        let count = i32::try_from(headers.len()).map_err(|_| EncodeError::FieldTooLong)?;
        let mut len = 1
            + varint::len(self.timestamp_delta)
            + varint::len(i64::from(self.offset_delta))
            + nullable_len(self.key)?
            + nullable_len(self.value)?
            + varint::len(i64::from(count));
        for header in headers {
            len = len
                .checked_add(nullable_len(Some(header.key))? + nullable_len(header.value)?)
                .ok_or(EncodeError::FieldTooLong)?;
        }
        if i32::try_from(len).is_err() {
            return Err(EncodeError::FieldTooLong);
        }
        Ok(len)
    }

    /// Bytes the whole record takes, its length field included.
    pub(super) fn encoded_len<'h>(
        &self,
        headers: impl ExactSizeIterator<Item = Header<'h>>,
    ) -> Result<usize, EncodeError> {
        let len = self.body_len(headers)?;
        Ok(varint::len(i64::try_from(len).map_err(|_| EncodeError::FieldTooLong)?) + len)
    }

    /// Appends the record, length first.
    pub(super) fn write<'h>(
        &self,
        headers: impl ExactSizeIterator<Item = Header<'h>> + Clone,
        out: &mut Vec<u8>,
    ) -> Result<(), EncodeError> {
        let len = self.body_len(headers.clone())?;
        varint::write(
            out,
            i64::try_from(len).map_err(|_| EncodeError::FieldTooLong)?,
        );
        let start = out.len();
        out.push(self.attributes.to_be_bytes()[0]);
        varint::write(out, self.timestamp_delta);
        varint::write(out, i64::from(self.offset_delta));
        write_nullable(out, self.key);
        write_nullable(out, self.value);
        varint::write(out, i64::try_from(headers.len()).unwrap_or(i64::MAX));
        for header in headers {
            write_nullable(out, Some(header.key));
            write_nullable(out, header.value);
        }
        assert_eq!(
            out.len() - start,
            len,
            "a record takes the bytes body_len computed for it"
        );
        Ok(())
    }
}

impl Record<'_> {
    /// Appends the record, length first.
    pub(super) fn write(&self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
        let fields = Fields {
            attributes: self.attributes,
            timestamp_delta: self.timestamp_delta,
            offset_delta: self.offset_delta,
            key: self.key,
            value: self.value,
        };
        fields.write(self.headers.iter().copied(), out)
    }
}

/// Reads fields from the front of a record.
struct Cursor<'a> {
    buf: &'a [u8],
}

impl<'a> Cursor<'a> {
    fn i32(&mut self) -> Result<i32, BatchError> {
        let (value, used) = varint::read_i32(self.buf)?;
        self.buf = self.buf.get(used..).ok_or(BatchError::Truncated)?;
        Ok(value)
    }

    fn i64(&mut self) -> Result<i64, BatchError> {
        let (value, used) = varint::read_i64(self.buf)?;
        self.buf = self.buf.get(used..).ok_or(BatchError::Truncated)?;
        Ok(value)
    }

    fn byte(&mut self) -> Result<u8, BatchError> {
        let (&first, rest) = self.buf.split_first().ok_or(BatchError::Truncated)?;
        self.buf = rest;
        Ok(first)
    }

    fn bytes(&mut self, len: usize) -> Result<&'a [u8], BatchError> {
        let (bytes, rest) = self
            .buf
            .split_at_checked(len)
            .ok_or(BatchError::Truncated)?;
        self.buf = rest;
        Ok(bytes)
    }

    /// A field whose length -1 means null.
    fn nullable(&mut self) -> Result<Option<&'a [u8]>, BatchError> {
        match self.i32()? {
            -1 => Ok(None),
            len => {
                let len = usize::try_from(len).map_err(|_| BatchError::Record)?;
                self.bytes(len).map(Some)
            }
        }
    }

    /// A header; its key may not be null.
    fn header(&mut self) -> Result<Header<'a>, BatchError> {
        let key = self.nullable()?.ok_or(BatchError::Record)?;
        let value = self.nullable()?;
        Ok(Header { key, value })
    }
}

/// A record read in place from a batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordView<'a> {
    /// Kafka's record attributes.
    pub attributes: i8,
    /// Milliseconds after the batch's `base_timestamp`.
    pub timestamp_delta: i64,
    /// Offset relative to the batch's `base_offset`.
    pub offset_delta: i32,
    /// The record key, or `None` for null.
    pub key: Option<&'a [u8]>,
    /// The record value, or `None` for null.
    pub value: Option<&'a [u8]>,
    /// The record headers, already checked.
    pub headers: Headers<'a>,
}

impl<'a> RecordView<'a> {
    /// Reads the record at the start of `buf`, checking every field, and
    /// returns it with the bytes it used.
    fn parse(buf: &'a [u8]) -> Result<(Self, usize), BatchError> {
        let mut outer = Cursor { buf };
        let len = usize::try_from(outer.i32()?).map_err(|_| BatchError::Record)?;
        let body = outer.bytes(len)?;
        let used = buf.len() - outer.buf.len();
        // Inside the record, a field that runs past its end breaks the record's
        // own length, not the batch.
        let record = Self::parse_body(body).map_err(|error| match error {
            BatchError::Truncated => BatchError::Record,
            other => other,
        })?;
        Ok((record, used))
    }

    fn parse_body(body: &'a [u8]) -> Result<Self, BatchError> {
        let mut cursor = Cursor { buf: body };
        let attributes = i8::from_be_bytes([cursor.byte()?]);
        let timestamp_delta = cursor.i64()?;
        let offset_delta = cursor.i32()?;
        let key = cursor.nullable()?;
        let value = cursor.nullable()?;
        let count = usize::try_from(cursor.i32()?).map_err(|_| BatchError::Record)?;
        let headers_start = cursor.buf;
        // Each header takes at least two bytes, so the loop is bounded by the record.
        for _ in 0..count {
            cursor.header()?;
        }
        if !cursor.buf.is_empty() {
            return Err(BatchError::Record);
        }
        Ok(Self {
            attributes,
            timestamp_delta,
            offset_delta,
            key,
            value,
            headers: Headers {
                buf: headers_start,
                remaining: count,
            },
        })
    }

    /// The record as a [`Record`] to encode, with its headers collected into `headers`.
    pub fn to_record<'h>(&self, headers: &'h mut Vec<Header<'a>>) -> Record<'h>
    where
        'a: 'h,
    {
        headers.clear();
        headers.extend(self.headers.clone());
        Record {
            attributes: self.attributes,
            timestamp_delta: self.timestamp_delta,
            offset_delta: self.offset_delta,
            key: self.key,
            value: self.value,
            headers,
        }
    }
}

/// The headers of a [`RecordView`], read in place.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Headers<'a> {
    buf: &'a [u8],
    remaining: usize,
}

impl<'a> Headers<'a> {
    /// The encoded headers not yet read, for a reader that keeps the bytes
    /// and reads the headers later with [`Headers::from_encoded`].
    #[must_use]
    pub const fn encoded(&self) -> &'a [u8] {
        self.buf
    }

    /// Reads `count` headers from `encoded`, which [`Headers::encoded`]
    /// gave. Bytes from elsewhere are safe to pass too: the iterator ends at
    /// the first header that cannot be read.
    #[must_use]
    pub const fn from_encoded(encoded: &'a [u8], count: usize) -> Self {
        Self {
            buf: encoded,
            remaining: count,
        }
    }
}

impl<'a> Iterator for Headers<'a> {
    type Item = Header<'a>;

    fn next(&mut self) -> Option<Header<'a>> {
        self.remaining = self.remaining.checked_sub(1)?;
        let mut cursor = Cursor { buf: self.buf };
        // RecordView::parse read every header already, so this cannot fail.
        let header = cursor.header().ok()?;
        self.buf = cursor.buf;
        Some(header)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining, Some(self.remaining))
    }
}

impl ExactSizeIterator for Headers<'_> {}

/// The records of a batch, read one at a time.
///
/// Yields an error at the first record that cannot be read, or when bytes
/// follow the last record, and nothing after it.
#[derive(Clone, Debug)]
pub struct Records<'a> {
    buf: &'a [u8],
    remaining: u32,
    done: bool,
}

impl<'a> Records<'a> {
    pub(super) const fn new(buf: &'a [u8], count: u32) -> Self {
        Self {
            buf,
            remaining: count,
            done: false,
        }
    }

    /// The same records as they are stored, for who wants to copy some of
    /// them.
    #[must_use]
    pub const fn raw(self) -> RawRecords<'a> {
        RawRecords(self)
    }

    /// The bytes of the records that were not read yet.
    #[must_use]
    pub const fn as_bytes(&self) -> &'a [u8] {
        self.buf
    }

    /// The same records, each with how it is stored.
    pub fn with_raw(
        mut self,
    ) -> impl Iterator<Item = Result<(RecordView<'a>, RawRecord<'a>), BatchError>> {
        core::iter::from_fn(move || {
            self.read(|buf| {
                let (record, used) = RecordView::parse(buf)?;
                let raw = RawRecord {
                    offset_delta: record.offset_delta,
                    bytes: buf.get(..used).unwrap_or_default(),
                };
                Ok(((record, raw), used))
            })
        })
    }

    fn read<T>(
        &mut self,
        parse: impl FnOnce(&'a [u8]) -> Result<(T, usize), BatchError>,
    ) -> Option<Result<T, BatchError>> {
        if self.done {
            return None;
        }
        let Some(remaining) = self.remaining.checked_sub(1) else {
            self.done = true;
            return (!self.buf.is_empty()).then_some(Err(BatchError::TrailingBytes));
        };
        self.remaining = remaining;
        match parse(self.buf) {
            Ok((record, used)) => {
                self.buf = self.buf.get(used..).unwrap_or_default();
                Some(Ok(record))
            }
            Err(error) => {
                self.done = true;
                Some(Err(error))
            }
        }
    }
}

/// A record as it is stored, with its length in front.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RawRecord<'a> {
    offset_delta: i32,
    bytes: &'a [u8],
}

impl<'a> RawRecord<'a> {
    /// Reads the length, and the fields up to the offset.
    fn parse(buf: &'a [u8]) -> Result<(Self, usize), BatchError> {
        let mut outer = Cursor { buf };
        let len = usize::try_from(outer.i32()?).map_err(|_| BatchError::Record)?;
        let mut body = Cursor {
            buf: outer.bytes(len)?,
        };
        let used = buf.len() - outer.buf.len();
        let mut offset_delta = || {
            body.byte()?;
            body.i64()?;
            body.i32()
        };
        let record = Self {
            offset_delta: offset_delta().map_err(|_| BatchError::Record)?,
            bytes: buf.get(..used).unwrap_or_default(),
        };
        Ok((record, used))
    }

    /// Offset relative to the batch's `base_offset`.
    #[must_use]
    pub const fn offset_delta(&self) -> i32 {
        self.offset_delta
    }

    /// The bytes it takes in the batch.
    #[must_use]
    pub const fn as_bytes(&self) -> &'a [u8] {
        self.bytes
    }

    /// All of its fields.
    ///
    /// # Errors
    ///
    /// [`BatchError`] if one of them cannot be read.
    pub fn view(&self) -> Result<RecordView<'a>, BatchError> {
        RecordView::parse(self.bytes).map(|(record, _)| record)
    }
}

/// Where the records of a batch are, for who takes a few of them at a time and
/// often.
#[derive(Clone, Debug, Default)]
pub struct Layout {
    places: Vec<Place>,
}

#[derive(Clone, Copy, Debug)]
struct Place {
    offset_delta: i32,
    /// Where it ends in the bytes of all records.
    end: u32,
    has_queue_field: bool,
}

impl Layout {
    /// Reads `records` through. It looks for queue fields only if `some_do`
    /// have them.
    ///
    /// # Errors
    ///
    /// [`BatchError`] if one of them cannot be read.
    pub fn of(records: Records<'_>, some_do: bool) -> Result<Self, BatchError> {
        // Every record takes a byte at least.
        let count = (records.remaining as usize).min(records.buf.len());
        let mut places = Vec::with_capacity(count);
        let mut end = 0;
        let mut place = |record: Result<RawRecord<'_>, BatchError>| {
            let record = record?;
            let len = u32::try_from(record.bytes.len()).map_err(|_| BatchError::Record)?;
            end += len;
            Ok(Place {
                offset_delta: record.offset_delta,
                end,
                has_queue_field: some_do && has_queue_field(&record.view()?),
            })
        };
        for record in records.raw() {
            places.push(place(record)?);
        }
        Ok(Self { places })
    }

    /// How many records there are.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.places.len()
    }

    /// Whether there are none.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.places.is_empty()
    }

    /// Those with an offset delta from `first` to `last`: how many, where in
    /// the bytes of all records they are, and whether one has a queue field.
    #[must_use]
    pub fn find(&self, first: i32, last: i32) -> (usize, core::ops::Range<usize>, bool) {
        let from = self.places.partition_point(|p| p.offset_delta < first);
        let rest = self.places.get(from..).unwrap_or_default();
        let found = rest.iter().take_while(|p| p.offset_delta <= last);
        let (count, end, fields) = found.fold((0, None, false), |(count, _, fields), place| {
            (count + 1, Some(place.end), fields | place.has_queue_field)
        });
        let before = from.checked_sub(1).and_then(|at| self.places.get(at));
        let start = before.map_or(0, |place| place.end);
        let end = end.unwrap_or(start);
        (count, start as usize..end as usize, fields)
    }
}

fn has_queue_field(record: &RecordView<'_>) -> bool {
    let mut headers = record.headers.clone();
    headers.any(|header| super::reserved::is_queue_field(header.key))
}

/// The records of a batch as they are stored, one at a time. It reads no
/// more of each than its length and offset, and ends as [`Records`] does.
#[derive(Clone, Debug)]
pub struct RawRecords<'a>(Records<'a>);

impl<'a> Iterator for RawRecords<'a> {
    type Item = Result<RawRecord<'a>, BatchError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.0.read(RawRecord::parse)
    }
}

impl core::iter::FusedIterator for RawRecords<'_> {}

impl<'a> Iterator for Records<'a> {
    type Item = Result<RecordView<'a>, BatchError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.read(RecordView::parse)
    }
}

impl core::iter::FusedIterator for Records<'_> {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_null_field_takes_one_byte() {
        assert_eq!(varint::len(-1), NULL_LEN);
        let mut out = Vec::new();
        varint::write(&mut out, -1);
        assert_eq!(out.len(), NULL_LEN);
    }

    fn encoded(record: &Record<'_>) -> Vec<u8> {
        let mut out = Vec::new();
        record.write(&mut out).unwrap();
        out
    }

    const EMPTY: Record<'static> = Record {
        attributes: 0,
        timestamp_delta: 0,
        offset_delta: 0,
        key: None,
        value: None,
        headers: &[],
    };

    #[test]
    fn matches_kafka_layout() {
        let headers = [Header {
            key: b"h",
            value: None,
        }];
        let record = Record {
            attributes: 0,
            timestamp_delta: 1,
            offset_delta: 2,
            key: Some(b"k"),
            value: Some(b"vv"),
            headers: &headers,
        };
        // length 12, attributes, ts 1, offset 2, key "k", value "vv",
        // one header "h" with a null value.
        assert_eq!(
            encoded(&record),
            [24, 0, 2, 4, 2, b'k', 4, b'v', b'v', 2, 2, b'h', 1]
        );
        assert_eq!(encoded(&EMPTY), [12, 0, 0, 0, 1, 1, 0]);
    }

    #[test]
    fn parses_what_it_writes() {
        let headers = [
            Header {
                key: b"a",
                value: Some(b"1"),
            },
            Header {
                key: b"",
                value: None,
            },
        ];
        let record = Record {
            attributes: -3,
            timestamp_delta: -40,
            offset_delta: 7,
            key: None,
            value: Some(b""),
            headers: &headers,
        };
        let mut wire = encoded(&record);
        let len = wire.len();
        wire.push(0xff);
        let (view, used) = RecordView::parse(&wire).unwrap();
        assert_eq!(used, len);
        assert_eq!(view.headers.len(), 2);
        let again = Headers::from_encoded(view.headers.encoded(), 2);
        assert!(again.eq(view.headers.clone()));
        assert_eq!(Headers::from_encoded(&[9], 1).next(), None);
        let mut collected = Vec::new();
        assert_eq!(view.to_record(&mut collected), record);
    }

    /// A record whose body is `body`, with a correct length in front.
    fn framed(body: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        varint::write(&mut out, i64::try_from(body.len()).unwrap());
        out.extend_from_slice(body);
        out
    }

    #[test]
    fn rejects_malformed_records() {
        let cases: [(&[u8], BatchError); 9] = [
            // Negative record length.
            (&[1], BatchError::Record),
            // Length past the end.
            (&[4, 0], BatchError::Truncated),
            // Empty body: no attributes byte.
            (&framed(&[]), BatchError::Record),
            // Key length -2.
            (&framed(&[0, 0, 0, 3]), BatchError::Record),
            // Negative header count.
            (&framed(&[0, 0, 0, 1, 1, 1]), BatchError::Record),
            // A header with a null key.
            (&framed(&[0, 0, 0, 1, 1, 2, 1, 1]), BatchError::Record),
            // A header that runs past the record.
            (&framed(&[0, 0, 0, 1, 1, 2, 2]), BatchError::Record),
            // A byte after the headers.
            (&framed(&[0, 0, 0, 1, 1, 0, 9]), BatchError::Record),
            // An overlong varint for the offset delta.
            (&framed(&[0, 0, 0x80, 0, 1, 1, 0]), BatchError::Varint),
        ];
        for (wire, error) in cases {
            assert_eq!(RecordView::parse(wire).map(|_| ()), Err(error), "{wire:?}");
        }
    }

    #[test]
    fn records_stop_at_the_first_error() {
        let mut wire = encoded(&EMPTY);
        wire.extend_from_slice(&encoded(&EMPTY));
        let records: Vec<_> = Records::new(&wire, 2).collect();
        assert_eq!(records.len(), 2);
        assert!(records.iter().all(Result::is_ok));

        let mut records = Records::new(&wire, 1);
        assert!(records.next().unwrap().is_ok());
        assert_eq!(records.next(), Some(Err(BatchError::TrailingBytes)));
        assert_eq!(records.next(), None);

        let mut records = Records::new(&wire, 3);
        assert!(records.next().unwrap().is_ok());
        assert!(records.next().unwrap().is_ok());
        assert_eq!(records.next(), Some(Err(BatchError::Truncated)));
        assert_eq!(records.next(), None);

        assert_eq!(Records::new(&[], 0).next(), None);
    }

    #[test]
    fn fields_count_their_length_varint() {
        assert_eq!(nullable_len(Some(&[])), Ok(1));
        assert_eq!(nullable_len(None), Ok(1));
        assert_eq!(nullable_len(Some(&[0; 64])), Ok(66));
    }
}
