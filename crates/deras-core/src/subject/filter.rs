// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Subject filters, applied to stored batches when a subscription reads them.

use core::ops::Range;

use deras_proto::Offset;
use deras_proto::batch::{
    BatchEncoder, BatchError, BatchInfo, BatchView, Compression, EncodeError, Header, Limits,
    Record, RecordView, reserved,
};
use deras_proto::subject::{Pattern, Subject, SubjectError};

/// The most patterns one subscription filter may have.
pub const MAX_FILTER_PATTERNS: usize = 32;

/// What [`SubjectFilter::apply`] reuses to cut a batch down to its matching
/// records: the encoder and the lists of the records kept. A reader keeps
/// one for every filter it applies, so that once its lists have grown to
/// the largest batch, cutting one allocates nothing (architecture rule 4).
#[derive(Debug, Default)]
pub struct FilterBuffers {
    encoder: BatchEncoder,
    /// Each list is empty between calls; only its room is kept.
    headers: Vec<Header<'static>>,
    kept: Vec<(RecordView<'static>, Range<usize>)>,
    records: Vec<Record<'static>>,
}

impl FilterBuffers {
    /// Empty buffers, which grow on first use.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Empty buffers that write cut batches with `encoder` and its limits.
    #[must_use]
    pub fn with_encoder(encoder: BatchEncoder) -> Self {
        Self {
            encoder,
            ..Self::default()
        }
    }
}

/// An empty list of `U` in the room of `list`, which is emptied: the room
/// of a list of records borrowed from one batch is reused for the next.
fn reuse<T, U>(mut list: Vec<T>) -> Vec<U> {
    list.clear();
    // Collecting an emptied list's iterator into one of another type of the
    // same size and alignment keeps its allocation (the standard library
    // collects in place); the hot path check in the benchmarks counts it.
    list.into_iter()
        .map(|_| unreachable!("the list is empty"))
        .collect()
}

/// The subjects a subscription reads: those that match any of its patterns.
///
/// A filter is checked against each record when a batch is read, so it is
/// kept small ([`MAX_FILTER_PATTERNS`]) and matched by trying each pattern.
///
/// ```
/// use deras_core::subject::SubjectFilter;
/// use deras_proto::subject::{Pattern, Subject};
///
/// let filter = SubjectFilter::new(vec![
///     Pattern::new("orders.*.created")?,
///     Pattern::new("orders.eu.>")?,
/// ])
/// .unwrap();
/// assert!(filter.matches(Subject::new("orders.us.created")?));
/// assert!(filter.matches(Subject::new("orders.eu.paid")?));
/// assert!(!filter.matches(Subject::new("orders.us.paid")?));
/// # Ok::<(), deras_proto::subject::SubjectError>(())
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubjectFilter {
    patterns: Box<[Pattern]>,
}

/// A subscription filter that cannot be built.
///
/// The protocol reports it as `invalid_request` (code 7).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum SubjectFilterError {
    /// The filter has no patterns.
    #[error("the subject filter has no patterns; give at least one, or read without a filter")]
    Empty,
    /// The filter has more than [`MAX_FILTER_PATTERNS`] patterns.
    #[error(
        "the subject filter has {count} patterns, over the limit of {MAX_FILTER_PATTERNS}; \
         use wildcards to cover several subjects with one pattern"
    )]
    TooMany {
        /// Patterns in the filter.
        count: usize,
    },
    /// A pattern of the filter breaks the naming rules.
    #[error("pattern {position} of the subject filter is not valid: {source}")]
    Pattern {
        /// Its place in the filter, from 1.
        position: usize,
        /// The rule it breaks.
        source: SubjectError,
    },
}

/// What a filter did with a batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Filtered {
    /// Every record matches: send the stored batch as it is.
    Unchanged,
    /// No record matches: skip the batch.
    Skipped,
    /// Some records match: a batch with only those was appended to the output.
    Reencoded {
        /// Records in the new batch.
        records: usize,
    },
}

/// A stored batch that a filter could not read.
///
/// Stored batches were checked when they were written, so each of these
/// means the stored data is damaged or a bug let a bad batch in.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum FilterError {
    /// The records could not be read.
    #[error("the stored batch cannot be read: {0}")]
    Batch(#[from] BatchError),
    /// A record has no subject header, or it is null.
    #[error("the stored record at offset {offset} has no subject; every record must have one")]
    MissingSubject {
        /// The record's offset.
        offset: Offset,
    },
    /// A record's subject breaks the naming rules.
    #[error("the stored record at offset {offset} has an invalid subject: {source}")]
    InvalidSubject {
        /// The record's offset.
        offset: Offset,
        /// The rule it breaks.
        source: SubjectError,
    },
    /// The matching records could not be written to a new batch.
    #[error("the matching records cannot be written to a new batch: {0}")]
    Encode(#[from] EncodeError),
}

/// The patterns, separated by commas, as [`SubjectFilter::parse`] reads them.
impl core::fmt::Display for SubjectFilter {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        for (at, pattern) in self.patterns.iter().enumerate() {
            let comma = if at == 0 { "" } else { "," };
            write!(f, "{comma}{pattern}")?;
        }
        Ok(())
    }
}

impl SubjectFilter {
    /// A filter that matches any of `patterns`.
    ///
    /// # Errors
    ///
    /// [`SubjectFilterError`] if there are no patterns or more than
    /// [`MAX_FILTER_PATTERNS`].
    pub fn new(patterns: Vec<Pattern>) -> Result<Self, SubjectFilterError> {
        match patterns.len() {
            0 => Err(SubjectFilterError::Empty),
            1..=MAX_FILTER_PATTERNS => Ok(Self {
                patterns: patterns.into_boxed_slice(),
            }),
            count => Err(SubjectFilterError::TooMany { count }),
        }
    }

    /// Reads a filter as the protocol carries it (ADR 0012): patterns
    /// separated by commas, with any spaces around them ignored, such as
    /// `orders.*.created, orders.eu.>`.
    ///
    /// ```
    /// use deras_core::subject::SubjectFilter;
    /// use deras_proto::subject::Subject;
    ///
    /// let filter = SubjectFilter::parse("orders.*.created, orders.eu.>").unwrap();
    /// assert_eq!(filter.patterns().len(), 2);
    /// assert!(filter.matches(Subject::new("orders.eu.paid")?));
    /// assert!(SubjectFilter::parse("orders.*,").is_err());
    /// # Ok::<(), deras_proto::subject::SubjectError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// [`SubjectFilterError`] if a pattern breaks the naming rules, or there
    /// are none or too many.
    pub fn parse(text: &str) -> Result<Self, SubjectFilterError> {
        // Bound the work before it is done: a longer filter is refused anyway.
        let count = text.split(',').count();
        if count > MAX_FILTER_PATTERNS {
            return Err(SubjectFilterError::TooMany { count });
        }
        let patterns = text
            .split(',')
            .enumerate()
            .map(|(index, pattern)| {
                Pattern::new(pattern.trim()).map_err(|source| SubjectFilterError::Pattern {
                    position: index + 1,
                    source,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        Self::new(patterns)
    }

    /// The filter's patterns, in the order they were given.
    #[must_use]
    pub fn patterns(&self) -> &[Pattern] {
        &self.patterns
    }

    /// Whether the filter lets `subject` through.
    #[must_use]
    pub fn matches(&self, subject: Subject<'_>) -> bool {
        self.patterns.iter().any(|pattern| pattern.matches(subject))
    }

    /// Applies the filter to a stored batch (ADR 0007).
    ///
    /// A batch whose records all match is sent unchanged and one with no
    /// match is skipped; neither allocates. When only some records match, a
    /// batch with just those is appended to `out`. Their offsets keep their
    /// values, with gaps, as in a compacted Kafka batch, and the batch keeps
    /// its position, timestamps, producer fields, and codec. If the codec
    /// would compress the remaining records past the encoder's ratio limit,
    /// they are written uncompressed instead, so a read never fails for it.
    ///
    /// A batch of control records, such as transaction markers, has no
    /// subjects and is sent unchanged.
    ///
    /// `scratch` holds decompressed records, as in [`BatchView::records`],
    /// and `buffers` what cutting a batch needs; both are reused from one
    /// call to the next.
    ///
    /// # Errors
    ///
    /// [`FilterError`] if a record cannot be read, has no valid subject, or
    /// the matching records cannot be encoded. `out` is unchanged then.
    pub fn apply(
        &self,
        batch: &BatchView<'_>,
        scratch: &mut Vec<u8>,
        limits: &Limits,
        buffers: &mut FilterBuffers,
        out: &mut Vec<u8>,
    ) -> Result<Filtered, FilterError> {
        sift(
            batch,
            |subject, _| self.matches(subject),
            scratch,
            limits,
            buffers,
            out,
        )
    }
}

/// Cuts a stored batch to the records whose offsets `keep` names, as
/// [`SubjectFilter::apply`] cuts one to the records that match.
///
/// # Errors
///
/// [`FilterError`] if a record cannot be read, or the records kept cannot be
/// encoded. `out` is unchanged then.
pub fn cut(
    batch: &BatchView<'_>,
    keep: impl Fn(Offset) -> bool,
    scratch: &mut Vec<u8>,
    limits: &Limits,
    buffers: &mut FilterBuffers,
    out: &mut Vec<u8>,
) -> Result<Filtered, FilterError> {
    let base = batch.base_offset();
    select(batch, scratch, limits, buffers, out, |record| {
        Ok(keep(offset_of(record, base)))
    })
}

/// Cuts a stored batch to the records that `keep` lets through by their
/// subject and offset, as [`SubjectFilter::apply`] cuts one to the records
/// that match. A batch of control records is sent unchanged.
///
/// # Errors
///
/// As for [`SubjectFilter::apply`].
pub fn sift(
    batch: &BatchView<'_>,
    keep: impl Fn(Subject<'_>, Offset) -> bool,
    scratch: &mut Vec<u8>,
    limits: &Limits,
    buffers: &mut FilterBuffers,
    out: &mut Vec<u8>,
) -> Result<Filtered, FilterError> {
    if batch.attributes().is_control() {
        return Ok(Filtered::Unchanged);
    }
    let base = batch.base_offset();
    select(batch, scratch, limits, buffers, out, |record| {
        Ok(keep(subject(record, base)?, offset_of(record, base)))
    })
}

/// Appends a batch of the records that `wanted` picks to `out`, unless it
/// picks all or none.
fn select(
    batch: &BatchView<'_>,
    scratch: &mut Vec<u8>,
    limits: &Limits,
    buffers: &mut FilterBuffers,
    out: &mut Vec<u8>,
    wanted: impl Fn(&RecordView<'_>) -> Result<bool, FilterError>,
) -> Result<Filtered, FilterError> {
    let records = batch.records(scratch, limits)?;
    let mut total = 0_usize;
    let mut matched = 0_usize;
    for record in records.clone() {
        total += 1;
        matched += usize::from(wanted(&record?)?);
    }
    if matched == total {
        return Ok(Filtered::Unchanged);
    }
    if matched == 0 {
        return Ok(Filtered::Skipped);
    }

    // Some match: collect them, then write them as a new batch, in lists
    // that reuse the room of the last batch cut.
    let mut headers: Vec<Header<'_>> = reuse(core::mem::take(&mut buffers.headers));
    let mut views: Vec<(RecordView<'_>, Range<usize>)> = reuse(core::mem::take(&mut buffers.kept));
    let collected = collect(records, &wanted, &mut headers, &mut views);
    let mut kept: Vec<Record<'_>> = reuse(core::mem::take(&mut buffers.records));
    kept.extend(views.iter().map(|(record, range)| Record {
        attributes: record.attributes,
        timestamp_delta: record.timestamp_delta,
        offset_delta: record.offset_delta,
        key: record.key,
        value: record.value,
        headers: &headers[range.clone()],
    }));
    let result = collected.and_then(|()| {
        encode_kept(batch, batch.base_offset(), &kept, &mut buffers.encoder, out)?;
        Ok(Filtered::Reencoded { records: matched })
    });
    buffers.records = reuse(kept);
    buffers.kept = reuse(views);
    buffers.headers = reuse(headers);
    result
}

/// The records of `records` that `wanted` picks, with their headers.
fn collect<'a>(
    records: deras_proto::batch::Records<'a>,
    wanted: impl Fn(&RecordView<'_>) -> Result<bool, FilterError>,
    headers: &mut Vec<Header<'a>>,
    kept: &mut Vec<(RecordView<'a>, Range<usize>)>,
) -> Result<(), FilterError> {
    for record in records {
        let record = record?;
        if wanted(&record)? {
            let start = headers.len();
            headers.extend(record.headers.clone());
            kept.push((record, start..headers.len()));
        }
    }
    Ok(())
}

/// Writes the kept records of `batch` as a batch of their own.
fn encode_kept(
    batch: &BatchView<'_>,
    base: Offset,
    kept: &[Record<'_>],
    encoder: &mut BatchEncoder,
    out: &mut Vec<u8>,
) -> Result<(), FilterError> {
    let info = BatchInfo {
        base_offset: base,
        term: batch.term(),
        prev_link: batch.prev_link(),
        partition_uid: batch.partition_uid(),
        attributes: batch.attributes(),
        last_offset_delta: batch.last_offset_delta(),
        base_timestamp: batch.base_timestamp(),
        max_timestamp: batch.max_timestamp(),
        producer_id: batch.producer_id(),
        producer_epoch: batch.producer_epoch(),
        base_sequence: batch.base_sequence(),
    };
    match encoder.encode(&info, kept, out) {
        Err(EncodeError::CompressionRatio { .. }) => {
            let info = BatchInfo {
                attributes: info.attributes.with_compression(Compression::None),
                ..info
            };
            encoder.encode(&info, kept, out)?;
        }
        result => {
            result?;
        }
    }
    Ok(())
}

/// The offset of a stored record.
fn offset_of(record: &RecordView<'_>, base: Offset) -> Offset {
    Offset::new(
        base.get()
            .saturating_add_signed(i64::from(record.offset_delta)),
    )
}

/// The subject of a stored record.
fn subject<'a>(record: &RecordView<'a>, base: Offset) -> Result<Subject<'a>, FilterError> {
    let offset = || offset_of(record, base);
    let value = record
        .headers
        .clone()
        .find(|header| header.key == reserved::SUBJECT)
        .and_then(|header| header.value)
        .ok_or_else(|| FilterError::MissingSubject { offset: offset() })?;
    Subject::from_bytes(value).map_err(|source| FilterError::InvalidSubject {
        offset: offset(),
        source,
    })
}

#[cfg(test)]
mod tests;
