// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `InitProducerId`: an idempotent producer's identity.

use core::fmt;

use crate::api::{MessageError, message};
use crate::wire::{Field, Reader, Wire, wire_struct};

/// An idempotent producer's ID, as batches carry it (ADR 0006).
///
/// Batches store it as a signed 64-bit integer where -1 means none, so only
/// values up to `i64::MAX` are IDs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProducerId(u64);

impl ProducerId {
    /// The largest ID.
    pub const MAX: Self = Self(i64::MAX.unsigned_abs());

    /// The ID, or `None` above [`ProducerId::MAX`].
    #[must_use]
    pub const fn new(value: u64) -> Option<Self> {
        if value <= Self::MAX.0 {
            Some(Self(value))
        } else {
            None
        }
    }

    /// The ID's value.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for ProducerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "producer {}", self.0)
    }
}

impl Field<'_> for ProducerId {
    const WIRE: Wire = Wire::Fixed("u64, at most 2^63 - 1");

    fn read(r: &mut Reader<'_>, field: &'static str) -> Result<Self, MessageError> {
        let value = u64::read(r, field)?;
        Self::new(value).ok_or(MessageError::OutOfRange { field, value })
    }

    fn write(&self, out: &mut Vec<u8>) {
        self.0.write(out);
    }
}

/// A producer's epoch: bumped each time its ID is claimed again, so writes
/// from an older claim are fenced.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProducerEpoch(u16);

impl ProducerEpoch {
    /// The largest epoch.
    pub const MAX: Self = Self(i16::MAX.unsigned_abs());

    /// The epoch, or `None` above [`ProducerEpoch::MAX`].
    #[must_use]
    pub const fn new(value: u16) -> Option<Self> {
        if value <= Self::MAX.0 {
            Some(Self(value))
        } else {
            None
        }
    }

    /// The epoch's value.
    #[must_use]
    pub const fn get(self) -> u16 {
        self.0
    }
}

impl fmt::Display for ProducerEpoch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "epoch {}", self.0)
    }
}

impl Field<'_> for ProducerEpoch {
    const WIRE: Wire = Wire::Fixed("u16, at most 2^15 - 1");

    fn read(r: &mut Reader<'_>, field: &'static str) -> Result<Self, MessageError> {
        let value = u16::read(r, field)?;
        Self::new(value).ok_or(MessageError::OutOfRange {
            field,
            value: u64::from(value),
        })
    }

    fn write(&self, out: &mut Vec<u8>) {
        self.0.write(out);
    }
}

wire_struct! {
    /// A producer's ID and epoch.
    pub struct ProducerIdentity {
        /// The ID.
        pub id: ProducerId,
        /// The epoch.
        pub epoch: ProducerEpoch,
    }
}

message! {
    /// Issues a producer ID, or bumps the epoch of one the client holds.
    request INIT_PRODUCER_ID pub struct InitProducerIdRequest<'a> {
        /// A stable name, so the same producer gets the same ID back after a
        /// restart; `None` for a fresh ID each time.
        pub producer_name: Option<&'a str>,
        /// The identity the client holds, to bump its epoch.
        pub current: Option<ProducerIdentity>,
    }
}

message! {
    /// The producer's identity.
    response INIT_PRODUCER_ID pub struct InitProducerIdResponse<'a> {
        /// The identity to write with; `None` on error.
        pub producer: Option<ProducerIdentity>,
    }
}
