// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Record headers that Deras reserves under the `__deras.` prefix (ADR 0006,
//! ADR 0007).
//!
//! The queue fields travel as these headers so the record encoding stays
//! Kafka's. Values are big-endian like the rest of the batch body:
//!
//! | Key                  | Value                                   | Sets flag bit 0 |
//! |----------------------|-----------------------------------------|-----------------|
//! | `__deras.subject`    | the subject, UTF-8                      | no              |
//! | `__deras.deliver_at` | `i64` milliseconds since the Unix epoch | yes             |
//! | `__deras.expires_at` | `i64` milliseconds since the Unix epoch | yes             |
//! | `__deras.priority`   | one byte, 0 to 9                        | yes             |
//! | `__deras.group_id`   | the FIFO group, UTF-8                   | yes             |
//! | `__deras.dedup_id`   | the deduplication id, UTF-8             | yes             |
//!
//! Every key appears at most once per record, and none has a null value.
//!
//! ```
//! use deras_proto::batch::{Header, reserved};
//!
//! let at = reserved::timestamp_value(1_700_000_000_000);
//! let headers = [Header { key: reserved::DELIVER_AT, value: Some(&at) }];
//! let fields = reserved::Reserved::parse(headers.iter().copied()).unwrap();
//! assert_eq!(fields.deliver_at_ms, Some(1_700_000_000_000));
//! assert!(fields.has_queue_fields());
//! ```

use super::{BatchError, Header};

/// The prefix of every reserved key. Producers may not use it for their own headers.
pub const PREFIX: &[u8] = b"__deras.";

/// The record's subject (ADR 0007).
pub const SUBJECT: &[u8] = b"__deras.subject";
/// The earliest time the record may be delivered to a share group.
pub const DELIVER_AT: &[u8] = b"__deras.deliver_at";
/// The time after which the record is no longer delivered.
pub const EXPIRES_AT: &[u8] = b"__deras.expires_at";
/// The priority lane.
pub const PRIORITY: &[u8] = b"__deras.priority";
/// The FIFO message group.
pub const GROUP_ID: &[u8] = b"__deras.group_id";
/// The id used for deduplication.
pub const DEDUP_ID: &[u8] = b"__deras.dedup_id";

/// The highest priority a record can have.
pub const MAX_PRIORITY: u8 = 9;

/// Whether a header with this key makes a batch carry queue fields (flag bit 0).
#[must_use]
pub fn is_queue_field(key: &[u8]) -> bool {
    [DELIVER_AT, EXPIRES_AT, PRIORITY, GROUP_ID, DEDUP_ID].contains(&key)
}

/// The value of a `deliver_at` or `expires_at` header.
#[must_use]
pub const fn timestamp_value(ms: i64) -> [u8; 8] {
    ms.to_be_bytes()
}

/// The reserved headers of one record, read and checked.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Reserved<'a> {
    /// The record's subject.
    pub subject: Option<&'a str>,
    /// Milliseconds since the Unix epoch before which the record is not delivered.
    pub deliver_at_ms: Option<i64>,
    /// Milliseconds since the Unix epoch after which the record is not delivered.
    pub expires_at_ms: Option<i64>,
    /// The priority lane, 0 to [`MAX_PRIORITY`].
    pub priority: Option<u8>,
    /// The FIFO message group.
    pub group_id: Option<&'a str>,
    /// The id used for deduplication.
    pub dedup_id: Option<&'a str>,
}

impl<'a> Reserved<'a> {
    /// Reads the reserved headers among `headers`; other headers are skipped.
    ///
    /// # Errors
    ///
    /// [`BatchError::ReservedHeader`] for a reserved key Deras does not define,
    /// a key that appears twice, or a value that is null or malformed.
    pub fn parse(headers: impl IntoIterator<Item = Header<'a>>) -> Result<Self, BatchError> {
        let mut fields = Self::default();
        for header in headers {
            if header.key.starts_with(PREFIX) {
                fields.set(header)?;
            }
        }
        Ok(fields)
    }

    /// Whether any queue field is set, which flag bit 0 of the batch must say.
    #[must_use]
    pub const fn has_queue_fields(&self) -> bool {
        self.deliver_at_ms.is_some()
            || self.expires_at_ms.is_some()
            || self.priority.is_some()
            || self.group_id.is_some()
            || self.dedup_id.is_some()
    }

    fn set(&mut self, header: Header<'a>) -> Result<(), BatchError> {
        let invalid = BatchError::ReservedHeader;
        let value = header.value.ok_or(invalid)?;
        let text = || core::str::from_utf8(value).map_err(|_| invalid);
        let timestamp = || {
            <[u8; 8]>::try_from(value)
                .map(i64::from_be_bytes)
                .map_err(|_| invalid)
        };
        let taken = match header.key {
            SUBJECT => self.subject.replace(text()?).is_some(),
            DELIVER_AT => self.deliver_at_ms.replace(timestamp()?).is_some(),
            EXPIRES_AT => self.expires_at_ms.replace(timestamp()?).is_some(),
            PRIORITY => match *value {
                [priority] if priority <= MAX_PRIORITY => self.priority.replace(priority).is_some(),
                _ => return Err(invalid),
            },
            GROUP_ID => self.group_id.replace(text()?).is_some(),
            DEDUP_ID => self.dedup_id.replace(text()?).is_some(),
            _ => return Err(invalid),
        };
        if taken { Err(invalid) } else { Ok(()) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header<'a>(key: &'a [u8], value: &'a [u8]) -> Header<'a> {
        Header {
            key,
            value: Some(value),
        }
    }

    #[test]
    fn reads_every_field() {
        let deliver = timestamp_value(10);
        let expires = timestamp_value(-20);
        let headers = [
            header(b"app", b"kept out"),
            header(SUBJECT, b"orders.eu"),
            header(DELIVER_AT, &deliver),
            header(EXPIRES_AT, &expires),
            header(PRIORITY, &[9]),
            header(GROUP_ID, b"customer-7"),
            header(DEDUP_ID, b"abc"),
        ];
        let fields = Reserved::parse(headers).unwrap();
        assert_eq!(
            fields,
            Reserved {
                subject: Some("orders.eu"),
                deliver_at_ms: Some(10),
                expires_at_ms: Some(-20),
                priority: Some(9),
                group_id: Some("customer-7"),
                dedup_id: Some("abc"),
            }
        );
        assert!(fields.has_queue_fields());
    }

    #[test]
    fn a_subject_alone_is_not_a_queue_field() {
        let fields = Reserved::parse([header(SUBJECT, b"a")]).unwrap();
        assert!(!fields.has_queue_fields());
        assert!(!is_queue_field(SUBJECT));
        assert!(!is_queue_field(b"app"));
        for key in [DELIVER_AT, EXPIRES_AT, PRIORITY, GROUP_ID, DEDUP_ID] {
            assert!(is_queue_field(key));
        }
    }

    #[test]
    fn each_queue_field_alone_sets_the_flag() {
        let at = timestamp_value(1);
        for single in [
            header(DELIVER_AT, &at),
            header(EXPIRES_AT, &at),
            header(PRIORITY, &[0]),
            header(GROUP_ID, b"g"),
            header(DEDUP_ID, b"d"),
        ] {
            assert!(Reserved::parse([single]).unwrap().has_queue_fields());
        }
    }

    #[test]
    fn rejects_what_deras_does_not_define() {
        let at = timestamp_value(1);
        let rejected: [&[Header<'_>]; 8] = [
            &[header(b"__deras.other", b"")],
            &[header(SUBJECT, b"a"), header(SUBJECT, b"b")],
            &[header(PRIORITY, &[1]), header(PRIORITY, &[1])],
            &[Header {
                key: GROUP_ID,
                value: None,
            }],
            &[header(DELIVER_AT, &at[..7])],
            &[header(PRIORITY, &[MAX_PRIORITY + 1])],
            &[header(PRIORITY, &[1, 2])],
            &[header(DEDUP_ID, &[0xff])],
        ];
        for headers in rejected {
            assert_eq!(
                Reserved::parse(headers.iter().copied()),
                Err(BatchError::ReservedHeader),
                "{headers:?}"
            );
        }
    }
}
