// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Kafka's variable-length integers: zigzag-encoded, seven bits per byte,
//! least significant group first, the high bit set on every byte but the last.
//!
//! The reader accepts only the shortest encoding of each value. Kafka's
//! encoder always writes that form, and rejecting the others means a batch
//! that decodes also re-encodes to the same bytes.

use super::BatchError;

/// Bytes needed for any `i32`.
pub(super) const MAX_VARINT_LEN: usize = 5;

/// Bytes needed for any `i64`.
pub(super) const MAX_VARLONG_LEN: usize = 10;

const fn zigzag(value: i64) -> u64 {
    // Interpret the bits as unsigned: the shift and xor need no sign.
    (value.cast_unsigned() << 1) ^ (value >> 63).cast_unsigned()
}

const fn unzigzag(value: u64) -> i64 {
    (value >> 1).cast_signed() ^ (value & 1).cast_signed().wrapping_neg()
}

/// Bytes the encoding of `value` takes.
pub(super) const fn len(value: i64) -> usize {
    let bits = 64 - zigzag(value).leading_zeros() as usize;
    if bits == 0 { 1 } else { bits.div_ceil(7) }
}

/// Appends `value`.
pub(super) fn write(out: &mut Vec<u8>, value: i64) {
    let mut rest = zigzag(value);
    while rest >= 0x80 {
        out.push(rest.to_le_bytes()[0] | 0x80);
        rest >>= 7;
    }
    out.push(rest.to_le_bytes()[0]);
}

/// Reads a value at the start of `buf` that fits in `max_len` bytes; returns
/// it and the bytes it used.
fn read_raw(buf: &[u8], max_len: usize, max_value: u64) -> Result<(u64, usize), BatchError> {
    let mut value: u64 = 0;
    for (i, &byte) in buf.iter().take(max_len).enumerate() {
        let group = u64::from(byte & 0x7f);
        let shift = 7 * u32::try_from(i).map_err(|_| BatchError::Varint)?;
        value |= group.checked_shl(shift).ok_or(BatchError::Varint)?;
        if byte & 0x80 == 0 {
            // A last byte of zero after the first would be a longer encoding of
            // a value that fits in fewer bytes; bits beyond max_value overflow.
            if (i > 0 && byte == 0) || value > max_value || group > (max_value >> shift) {
                return Err(BatchError::Varint);
            }
            return Ok((value, i + 1));
        }
    }
    // Every byte had the continuation bit: either the buffer ended or the
    // encoding is longer than the type allows.
    if buf.len() < max_len {
        Err(BatchError::Truncated)
    } else {
        Err(BatchError::Varint)
    }
}

/// Reads a zigzag `i32`.
pub(super) fn read_i32(buf: &[u8]) -> Result<(i32, usize), BatchError> {
    let (raw, used) = read_raw(buf, MAX_VARINT_LEN, u64::from(u32::MAX))?;
    let value = i32::try_from(unzigzag(raw)).map_err(|_| BatchError::Varint)?;
    Ok((value, used))
}

/// Reads a zigzag `i64`.
pub(super) fn read_i64(buf: &[u8]) -> Result<(i64, usize), BatchError> {
    let (raw, used) = read_raw(buf, MAX_VARLONG_LEN, u64::MAX)?;
    Ok((unzigzag(raw), used))
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn encoded(value: i64) -> Vec<u8> {
        let mut out = Vec::new();
        write(&mut out, value);
        out
    }

    #[test]
    fn matches_kafka_encodings() {
        // Values from Kafka's ByteUtilsTest.
        assert_eq!(encoded(0), [0x00]);
        assert_eq!(encoded(-1), [0x01]);
        assert_eq!(encoded(1), [0x02]);
        assert_eq!(encoded(63), [0x7e]);
        assert_eq!(encoded(-64), [0x7f]);
        assert_eq!(encoded(64), [0x80, 0x01]);
        assert_eq!(encoded(-65), [0x81, 0x01]);
        assert_eq!(encoded(i64::from(i32::MAX)), [0xfe, 0xff, 0xff, 0xff, 0x0f]);
        assert_eq!(encoded(i64::from(i32::MIN)), [0xff, 0xff, 0xff, 0xff, 0x0f]);
        assert_eq!(encoded(i64::MIN).len(), MAX_VARLONG_LEN);
        assert_eq!(*encoded(i64::MIN).last().unwrap(), 0x01);
    }

    #[test]
    fn rejects_longer_encodings_of_small_values() {
        assert_eq!(read_i32(&[0x80, 0x00]), Err(BatchError::Varint));
        assert_eq!(read_i64(&[0x82, 0x80, 0x00]), Err(BatchError::Varint));
        assert_eq!(read_i32(&[0x00, 0x00]), Ok((0, 1)));
    }

    #[test]
    fn rejects_values_too_wide_for_the_type() {
        // u32::MAX + 1 in five bytes.
        assert_eq!(
            read_i32(&[0x80, 0x80, 0x80, 0x80, 0x10]),
            Err(BatchError::Varint)
        );
        // Six bytes for an i32.
        assert_eq!(
            read_i32(&[0x80, 0x80, 0x80, 0x80, 0x80, 0x01]),
            Err(BatchError::Varint)
        );
        // A tenth byte above 1 overflows 64 bits.
        let mut wide = [0xff; 10];
        wide[9] = 0x02;
        assert_eq!(read_i64(&wide), Err(BatchError::Varint));
        wide[9] = 0x01;
        assert_eq!(read_i64(&wide), Ok((i64::MIN, 10)));
    }

    #[test]
    fn a_missing_last_byte_is_truncation() {
        assert_eq!(read_i32(&[]), Err(BatchError::Truncated));
        assert_eq!(read_i32(&[0x80]), Err(BatchError::Truncated));
        assert_eq!(read_i64(&[0xff; 9]), Err(BatchError::Truncated));
        assert_eq!(read_i64(&[0xff; 11]), Err(BatchError::Varint));
        // As many bytes as the type allows, all continued: too long, not cut off.
        assert_eq!(read_i32(&[0xff; 5]), Err(BatchError::Varint));
        assert_eq!(read_i64(&[0xff; 10]), Err(BatchError::Varint));
    }

    proptest! {
        #[test]
        fn i64_round_trips(value: i64, trailing: u8) {
            let mut wire = encoded(value);
            prop_assert_eq!(wire.len(), len(value));
            let used = wire.len();
            wire.push(trailing);
            prop_assert_eq!(read_i64(&wire), Ok((value, used)));
        }

        #[test]
        fn i32_round_trips(value: i32) {
            let wire = encoded(i64::from(value));
            prop_assert!(wire.len() <= MAX_VARINT_LEN);
            prop_assert_eq!(read_i32(&wire), Ok((value, wire.len())));
        }

        #[test]
        fn decoded_bytes_re_encode_exactly(bytes in proptest::collection::vec(any::<u8>(), 0..12)) {
            if let Ok((value, used)) = read_i64(&bytes) {
                prop_assert_eq!(encoded(value), &bytes[..used]);
            }
            if let Ok((value, used)) = read_i32(&bytes) {
                prop_assert_eq!(encoded(i64::from(value)), &bytes[..used]);
            }
        }
    }
}
