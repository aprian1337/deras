// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Framing for the native protocol: how a byte stream splits into frames.
//!
//! Every frame starts with a 12-byte header, all integers big-endian:
//!
//! | Bytes | Field         | Meaning                                              |
//! |-------|---------------|------------------------------------------------------|
//! | 0..4  | `length`      | bytes that follow this field: 8 + payload length     |
//! | 4..6  | `api`         | which request or response this is                    |
//! | 6..8  | `version`     | version of that API                                  |
//! | 8..12 | `correlation` | chosen by the client, echoed in the response         |
//!
//! The payload follows. The decoder checks `length` against a limit before it
//! waits for the payload, so a peer cannot make a reader buffer more than the
//! limit. The layout is provisional until the protocol is specified in M2.
//!
//! ```
//! use deras_proto::frame::{Decoded, Frame, MAX_FRAME_LEN, decode};
//!
//! let frame = Frame { api: 1, version: 0, correlation: 7, payload: b"hi" };
//! let mut wire = Vec::new();
//! frame.encode(&mut wire).unwrap();
//!
//! assert_eq!(decode(&wire[..5], MAX_FRAME_LEN), Ok(Decoded::Incomplete { needed: 12 }));
//! assert_eq!(decode(&wire[..13], MAX_FRAME_LEN), Ok(Decoded::Incomplete { needed: 14 }));
//! assert_eq!(decode(&wire, MAX_FRAME_LEN), Ok(Decoded::Frame(frame, 14)));
//! ```

use core::fmt;

/// Size of the frame header, including the length field.
pub const HEADER_LEN: usize = 12;

/// Bytes counted by `length` that belong to the header.
const HEADER_AFTER_LENGTH: u32 = 8;

/// Default limit on `length`: 16 MiB.
pub const MAX_FRAME_LEN: u32 = 16 * 1024 * 1024;

/// One frame, borrowing its payload from the buffer it was decoded from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Frame<'a> {
    /// Which request or response this is.
    pub api: u16,
    /// Version of that API.
    pub version: u16,
    /// Chosen by the client, echoed in the response.
    pub correlation: u32,
    /// The body, interpreted by the API.
    pub payload: &'a [u8],
}

/// The result of decoding from the start of a buffer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decoded<'a> {
    /// A whole frame, and how many bytes of the buffer it used.
    Frame(Frame<'a>, usize),
    /// The buffer holds part of a frame; read until it has `needed` bytes.
    Incomplete {
        /// Total bytes the buffer must hold to decode the next step.
        needed: usize,
    },
}

/// A frame header that can never be valid. The connection should be closed:
/// the stream cannot be resynchronised.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecodeError {
    /// `length` is smaller than the rest of the header.
    TooShort {
        /// The length field as received.
        length: u32,
    },
    /// `length` is over the limit.
    TooLong {
        /// The length field as received.
        length: u32,
        /// The limit in force.
        max: u32,
    },
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooShort { length } => {
                write!(f, "frame length {length} is shorter than its header")
            }
            Self::TooLong { length, max } => {
                write!(f, "frame length {length} is over the limit of {max}")
            }
        }
    }
}

impl core::error::Error for DecodeError {}

/// The frame's payload is too large to encode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PayloadTooLong {
    /// The payload's length.
    pub len: usize,
}

impl fmt::Display for PayloadTooLong {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "payload of {} bytes does not fit in a frame", self.len)
    }
}

impl core::error::Error for PayloadTooLong {}

impl Frame<'_> {
    /// Bytes this frame takes on the wire.
    #[must_use]
    pub const fn encoded_len(&self) -> usize {
        HEADER_LEN + self.payload.len()
    }

    /// Appends the frame to `out`.
    ///
    /// # Errors
    ///
    /// [`PayloadTooLong`] if the length does not fit the 32-bit field; `out`
    /// is unchanged then. Receivers usually enforce a lower limit.
    pub fn encode(&self, out: &mut Vec<u8>) -> Result<(), PayloadTooLong> {
        let too_long = PayloadTooLong {
            len: self.payload.len(),
        };
        let length = u32::try_from(self.payload.len())
            .ok()
            .and_then(|len| len.checked_add(HEADER_AFTER_LENGTH))
            .ok_or(too_long)?;
        out.reserve(self.encoded_len());
        out.extend_from_slice(&length.to_be_bytes());
        out.extend_from_slice(&self.api.to_be_bytes());
        out.extend_from_slice(&self.version.to_be_bytes());
        out.extend_from_slice(&self.correlation.to_be_bytes());
        out.extend_from_slice(self.payload);
        Ok(())
    }
}

/// Decodes the frame at the start of `buf`, accepting `length` up to `max_len`.
///
/// # Errors
///
/// [`DecodeError`] if the header can never be valid. Short buffers are not an
/// error: they return [`Decoded::Incomplete`].
pub fn decode(buf: &[u8], max_len: u32) -> Result<Decoded<'_>, DecodeError> {
    let Some((header, rest)) = buf.split_first_chunk::<HEADER_LEN>() else {
        // The length field alone is enough to reject a frame early.
        if let Some(length) = buf.first_chunk::<4>() {
            check_length(u32::from_be_bytes(*length), max_len)?;
        }
        return Ok(Decoded::Incomplete { needed: HEADER_LEN });
    };
    let [l0, l1, l2, l3, a0, a1, v0, v1, c0, c1, c2, c3] = *header;
    let length = u32::from_be_bytes([l0, l1, l2, l3]);
    check_length(length, max_len)?;
    // usize is at least 32 bits on every supported target, so this never saturates.
    let payload_len = usize::try_from(length - HEADER_AFTER_LENGTH).unwrap_or(usize::MAX);
    let Some(payload) = rest.get(..payload_len) else {
        return Ok(Decoded::Incomplete {
            needed: HEADER_LEN.saturating_add(payload_len),
        });
    };
    let frame = Frame {
        api: u16::from_be_bytes([a0, a1]),
        version: u16::from_be_bytes([v0, v1]),
        correlation: u32::from_be_bytes([c0, c1, c2, c3]),
        payload,
    };
    Ok(Decoded::Frame(frame, HEADER_LEN + payload_len))
}

const fn check_length(length: u32, max_len: u32) -> Result<(), DecodeError> {
    if length < HEADER_AFTER_LENGTH {
        return Err(DecodeError::TooShort { length });
    }
    if length > max_len {
        return Err(DecodeError::TooLong {
            length,
            max: max_len,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn encoded(frame: &Frame<'_>) -> Vec<u8> {
        let mut out = Vec::new();
        frame.encode(&mut out).unwrap();
        out
    }

    #[test]
    fn header_layout_is_big_endian() {
        let frame = Frame {
            api: 0x0102,
            version: 0x0304,
            correlation: 0x0506_0708,
            payload: b"x",
        };
        assert_eq!(encoded(&frame), [0, 0, 0, 9, 1, 2, 3, 4, 5, 6, 7, 8, b'x']);
    }

    #[test]
    fn empty_payload_is_a_whole_frame() {
        let frame = Frame {
            api: 3,
            version: 1,
            correlation: 9,
            payload: b"",
        };
        let wire = encoded(&frame);
        assert_eq!(wire.len(), HEADER_LEN);
        assert_eq!(
            decode(&wire, MAX_FRAME_LEN),
            Ok(Decoded::Frame(frame, HEADER_LEN))
        );
    }

    #[test]
    fn short_buffers_ask_for_more() {
        let wire = encoded(&Frame {
            api: 1,
            version: 0,
            correlation: 0,
            payload: &[7; 20],
        });
        for cut in 0..HEADER_LEN {
            assert_eq!(
                decode(&wire[..cut], MAX_FRAME_LEN),
                Ok(Decoded::Incomplete { needed: HEADER_LEN })
            );
        }
        for cut in HEADER_LEN..wire.len() {
            assert_eq!(
                decode(&wire[..cut], MAX_FRAME_LEN),
                Ok(Decoded::Incomplete { needed: wire.len() })
            );
        }
    }

    #[test]
    fn rejects_bad_lengths_from_the_length_field_alone() {
        assert_eq!(
            decode(&[0, 0, 0, 7], MAX_FRAME_LEN),
            Err(DecodeError::TooShort { length: 7 })
        );
        assert_eq!(
            decode(&[0, 0, 1, 1], 256),
            Err(DecodeError::TooLong {
                length: 257,
                max: 256
            })
        );
        assert_eq!(
            decode(&[0, 0, 1, 0], 256),
            Ok(Decoded::Incomplete { needed: HEADER_LEN })
        );
        assert_eq!(
            decode(&[0, 0, 0, 8], 8),
            Ok(Decoded::Incomplete { needed: HEADER_LEN })
        );
        assert!(decode(&[255; HEADER_LEN], u32::MAX).is_ok());
    }

    #[test]
    fn default_limit_is_16_mib() {
        let at_limit = (16_u32 << 20).to_be_bytes();
        let over = ((16_u32 << 20) + 1).to_be_bytes();
        assert_eq!(
            decode(&at_limit, MAX_FRAME_LEN),
            Ok(Decoded::Incomplete { needed: HEADER_LEN })
        );
        assert!(decode(&over, MAX_FRAME_LEN).is_err());
    }

    #[test]
    fn errors_explain_themselves() {
        assert_eq!(
            DecodeError::TooShort { length: 2 }.to_string(),
            "frame length 2 is shorter than its header"
        );
        assert_eq!(
            DecodeError::TooLong { length: 9, max: 8 }.to_string(),
            "frame length 9 is over the limit of 8"
        );
        assert_eq!(
            PayloadTooLong { len: 5 }.to_string(),
            "payload of 5 bytes does not fit in a frame"
        );
    }

    proptest! {
        #[test]
        fn decode_inverts_encode(
            api: u16,
            version: u16,
            correlation: u32,
            payload in proptest::collection::vec(any::<u8>(), 0..64),
            trailing in proptest::collection::vec(any::<u8>(), 0..16),
        ) {
            let frame = Frame { api, version, correlation, payload: &payload };
            let mut wire = encoded(&frame);
            prop_assert_eq!(wire.len(), frame.encoded_len());
            let len = wire.len();
            wire.extend_from_slice(&trailing);
            prop_assert_eq!(decode(&wire, MAX_FRAME_LEN), Ok(Decoded::Frame(frame, len)));
        }
    }
}
