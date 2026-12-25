// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Reads and writes LZ4 frames straight to and from the caller's buffers.
//!
//! `lz4_flex`'s frame reader keeps a source and a destination buffer of its
//! own, up to 64 KiB each for the block size producers use, and allocates
//! them for every frame. The server decompresses each compressed batch it
//! is sent to check its records, so that cost every produce two
//! allocations (architecture rule 4). This reader parses the frame format
//! itself and has `lz4_flex` decompress each block into the output, which
//! the caller reuses: once the output has grown to its largest batch,
//! nothing is allocated.
//!
//! It accepts the one frame of the [LZ4 frame format] that a record batch
//! carries: independent or linked blocks of 64 KiB to 4 MiB, with or without
//! block checksums, a content checksum and a content size, all of which are
//! checked. It refuses legacy, skippable and dictionary frames, a frame cut
//! short, which the format allows a stream reader to take for its end, and
//! bytes after the frame, which are not part of the records (`lz4_flex`'s
//! reader stops at the end of the first frame and never looks at them).
//!
//! Writing keeps its hash table and block buffer in an [`Lz4Encoder`] that
//! the batch encoder owns, for the same reason: `lz4_flex`'s frame writer
//! allocates three buffers for every frame, which cost the server three
//! allocations each time a subject filter cuts a compressed batch. Frames
//! are written as `lz4_flex` writes them by default: independent 64 KiB
//! blocks, no checksums, each block stored uncompressed when compressing
//! does not shrink it.
//!
//! [LZ4 frame format]: https://github.com/lz4/lz4/blob/dev/doc/lz4_Frame_format.md

use twox_hash::XxHash32;

/// The block size frames are written with: 64 KiB, the format's smallest
/// and Kafka's choice.
const WRITE_BLOCK: usize = 64 * 1024;
/// The frame descriptor written: version 01, independent blocks, no
/// checksums, no content size; and 64 KiB blocks.
/// Written out rather than as `FLG_VERSION | FLG_INDEPENDENT_BLOCKS`, whose
/// bits do not overlap, so `|` and `^` would give it alike; a test checks
/// the two agree.
const WRITE_FLG: u8 = 0b0110_0000;
const WRITE_BD: u8 = 4 << 4;

/// What writing frames reuses: the compressor's hash table and the buffer
/// a block is compressed into, both made on first use.
#[derive(Default)]
pub(super) struct Lz4Encoder {
    state: Option<(lz4_flex::block::CompressTable, Vec<u8>)>,
}

impl core::fmt::Debug for Lz4Encoder {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Lz4Encoder")
            .field("ready", &self.state.is_some())
            .finish()
    }
}

impl Lz4Encoder {
    /// An encoder with nothing made yet.
    pub(super) const fn new() -> Self {
        Self { state: None }
    }

    /// Appends `input` to `out` as one frame. Kept out of line so that the
    /// batch encoder's other codecs compile as they did without it.
    #[inline(never)]
    pub(super) fn compress(&mut self, input: &[u8], out: &mut Vec<u8>) {
        let (table, block) = self.state.get_or_insert_with(|| {
            (
                lz4_flex::block::CompressTable::large(),
                vec![0; lz4_flex::block::get_maximum_output_size(WRITE_BLOCK)],
            )
        });
        let checksum = header_checksum(&[WRITE_FLG, WRITE_BD]);
        out.extend_from_slice(&MAGIC.to_le_bytes());
        out.extend_from_slice(&[WRITE_FLG, WRITE_BD, checksum]);
        for chunk in input.chunks(WRITE_BLOCK) {
            // The buffer holds the most a 64 KiB block can compress to, so
            // the compressor always has room.
            match lz4_flex::block::compress_into_with_table(chunk, block, table) {
                Ok(len) if len < chunk.len() => {
                    out.extend_from_slice(&u32::try_from(len).unwrap_or(u32::MAX).to_le_bytes());
                    out.extend_from_slice(&block[..len]);
                }
                _ => {
                    // A chunk is at most 64 KiB, so its length fits.
                    let len = u32::try_from(chunk.len()).unwrap_or(0) | UNCOMPRESSED_BIT;
                    out.extend_from_slice(&len.to_le_bytes());
                    out.extend_from_slice(chunk);
                }
            }
        }
        out.extend_from_slice(&0_u32.to_le_bytes());
    }
}

/// Why a frame could not be read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Lz4Error {
    /// The input is not a well-formed frame, or a checksum does not match.
    Malformed,
    /// The frames hold more than the limit.
    TooLong,
}

const MAGIC: u32 = 0x184D_2204;
const FLG_VERSION_MASK: u8 = 0b1100_0000;
const FLG_VERSION: u8 = 0b0100_0000;
const FLG_INDEPENDENT_BLOCKS: u8 = 0b0010_0000;
const FLG_BLOCK_CHECKSUMS: u8 = 0b0001_0000;
const FLG_CONTENT_SIZE: u8 = 0b0000_1000;
const FLG_CONTENT_CHECKSUM: u8 = 0b0000_0100;
const FLG_RESERVED: u8 = 0b0000_0010;
const FLG_DICTIONARY_ID: u8 = 0b0000_0001;
const BD_BLOCK_SIZE_MASK: u8 = 0b0111_0000;
const UNCOMPRESSED_BIT: u32 = 0x8000_0000;
/// How far back a linked block may copy from.
const WINDOW: usize = 64 * 1024;

/// Appends what the frame in `input` holds to `out`, failing with
/// [`Lz4Error::TooLong`] as soon as `out` would hold more than `max` bytes
/// after what it held before. Empty input holds nothing. On an error, `out`
/// holds a part of the output; the caller discards it.
pub(super) fn decompress(input: &[u8], out: &mut Vec<u8>, max: usize) -> Result<(), Lz4Error> {
    if input.is_empty() {
        return Ok(());
    }
    let limit = out.len().saturating_add(max);
    if frame(input, out, limit)?.is_empty() {
        Ok(())
    } else {
        Err(Lz4Error::Malformed)
    }
}

/// Reads one frame from the start of `input` and returns what follows it.
fn frame<'a>(input: &'a [u8], out: &mut Vec<u8>, limit: usize) -> Result<&'a [u8], Lz4Error> {
    let (magic, rest) = take_u32(input)?;
    if magic != MAGIC {
        return Err(Lz4Error::Malformed);
    }
    let (&[flg, bd], mut rest) = split::<2>(rest)?;
    if flg & FLG_VERSION_MASK != FLG_VERSION
        || flg & (FLG_RESERVED | FLG_DICTIONARY_ID) != 0
        || bd & !BD_BLOCK_SIZE_MASK != 0
    {
        return Err(Lz4Error::Malformed);
    }
    let max_block = match (bd & BD_BLOCK_SIZE_MASK) >> 4 {
        4 => 64 << 10,
        5 => 256 << 10,
        6 => 1 << 20,
        7 => 4 << 20,
        _ => return Err(Lz4Error::Malformed),
    };
    let mut content_size = None;
    if flg & FLG_CONTENT_SIZE != 0 {
        let (size, after) = split::<8>(rest)?;
        content_size = Some(u64::from_le_bytes(*size));
        rest = after;
    }
    let descriptor_len = input.len() - rest.len() - 4;
    let (&[header_checksum], mut rest) = split::<1>(rest)?;
    let descriptor = &input[4..4 + descriptor_len];
    if self::header_checksum(descriptor) != header_checksum {
        return Err(Lz4Error::Malformed);
    }
    let linked = flg & FLG_INDEPENDENT_BLOCKS == 0;
    let block_checksums = flg & FLG_BLOCK_CHECKSUMS != 0;
    let start = out.len();
    loop {
        let (size, after) = take_u32(rest)?;
        rest = after;
        if size == 0 {
            break;
        }
        let len = (size & !UNCOMPRESSED_BIT) as usize;
        if len > max_block || len > rest.len() {
            return Err(Lz4Error::Malformed);
        }
        let (data, after) = rest.split_at(len);
        rest = after;
        if block_checksums {
            let (checksum, after) = take_u32(rest)?;
            rest = after;
            if XxHash32::oneshot(0, data) != checksum {
                return Err(Lz4Error::Malformed);
            }
        }
        if size & UNCOMPRESSED_BIT != 0 {
            if out.len() + len > limit {
                return Err(Lz4Error::TooLong);
            }
            out.extend_from_slice(data);
        } else {
            block(data, out, start, linked, max_block, limit)?;
        }
    }
    if content_size.is_some_and(|size| u64::try_from(out.len() - start).ok() != Some(size)) {
        return Err(Lz4Error::Malformed);
    }
    if flg & FLG_CONTENT_CHECKSUM != 0 {
        let (checksum, after) = take_u32(rest)?;
        rest = after;
        if XxHash32::oneshot(0, &out[start..]) != checksum {
            return Err(Lz4Error::Malformed);
        }
    }
    Ok(rest)
}

/// Decompresses one compressed block onto the end of `out`. A linked block
/// may copy from the frame's output before it, which starts at `start`.
fn block(
    data: &[u8],
    out: &mut Vec<u8>,
    start: usize,
    linked: bool,
    max_block: usize,
    limit: usize,
) -> Result<(), Lz4Error> {
    let at = out.len();
    if at >= limit {
        // Every compressed block holds at least one byte.
        return Err(Lz4Error::TooLong);
    }
    // A block never holds more than the frame's block size. Past the limit
    // only one byte is needed to tell that the output is too long.
    let room = max_block.min((limit - at).saturating_add(1));
    out.resize(at + room, 0);
    let (before, after) = out.split_at_mut(at);
    let written = if linked {
        let dict = &before[at.saturating_sub(WINDOW).max(start)..];
        lz4_flex::block::decompress_into_with_dict(data, after, dict)
    } else {
        lz4_flex::block::decompress_into(data, after)
    };
    match written {
        Ok(written) => {
            out.truncate(at + written);
            if at + written > limit {
                return Err(Lz4Error::TooLong);
            }
            Ok(())
        }
        // Too little room means more than the limit; with a whole block of
        // room the block itself is broken.
        Err(lz4_flex::block::DecompressError::OutputTooSmall { .. }) if room < max_block => {
            Err(Lz4Error::TooLong)
        }
        Err(_) => Err(Lz4Error::Malformed),
    }
}

/// The frame descriptor's checksum: the second byte of its xxHash32.
fn header_checksum(descriptor: &[u8]) -> u8 {
    XxHash32::oneshot(0, descriptor).to_le_bytes()[1]
}

fn split<const N: usize>(input: &[u8]) -> Result<(&[u8; N], &[u8]), Lz4Error> {
    input.split_first_chunk::<N>().ok_or(Lz4Error::Malformed)
}

fn take_u32(input: &[u8]) -> Result<(u32, &[u8]), Lz4Error> {
    let (bytes, rest) = split::<4>(input)?;
    Ok((u32::from_le_bytes(*bytes), rest))
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};

    use lz4_flex::frame::{BlockMode, BlockSize, FrameDecoder, FrameEncoder, FrameInfo};
    use proptest::prelude::*;

    use super::*;

    fn encode(info: FrameInfo, input: &[u8]) -> Vec<u8> {
        let mut encoder = FrameEncoder::with_frame_info(info, Vec::new());
        encoder.write_all(input).unwrap();
        encoder.finish().unwrap()
    }

    fn reference(input: &[u8]) -> Option<Vec<u8>> {
        let mut out = Vec::new();
        FrameDecoder::new(input).read_to_end(&mut out).ok()?;
        Some(out)
    }

    fn info(linked: bool, big: bool, checksums: bool, size: Option<u64>) -> FrameInfo {
        FrameInfo::new()
            .block_mode(if linked {
                BlockMode::Linked
            } else {
                BlockMode::Independent
            })
            .block_size(if big {
                BlockSize::Max256KB
            } else {
                BlockSize::Max64KB
            })
            .block_checksums(checksums)
            .content_checksum(checksums)
            .content_size(size)
    }

    /// Text-like input that compresses, with repeats far apart so that
    /// linked blocks copy across block boundaries.
    fn sample(len: usize, seed: u32) -> Vec<u8> {
        let mut state = seed | 1;
        let words: [&[u8]; 6] = [b"order ", b"eu ", b"12.50 ", b"shipped ", b"7 ", b"id "];
        let mut out = Vec::with_capacity(len + 8);
        while out.len() < len {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            out.extend_from_slice(words[(state % 6) as usize]);
        }
        out.truncate(len);
        out
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        /// Every frame `lz4_flex` writes reads back the same as through its
        /// own reader, in every mode.
        #[cfg_attr(miri, ignore = "megabytes through safe code; far too slow under Miri")]
        #[test]
        fn reads_what_lz4_flex_writes(
            len in 0_usize..600_000,
            seed: u32,
            linked: bool,
            big: bool,
            checksums: bool,
            sized: bool,
        ) {
            let input = sample(len, seed);
            let size = sized.then_some(input.len() as u64);
            let wire = encode(info(linked, big, checksums, size), &input);
            let mut out = b"kept".to_vec();
            decompress(&wire, &mut out, input.len()).unwrap();
            prop_assert_eq!(&out[..4], b"kept");
            prop_assert_eq!(&out[4..], &input[..]);
            prop_assert_eq!(Some(out[4..].to_vec()), reference(&wire));
            if !input.is_empty() {
                let mut out = Vec::new();
                prop_assert_eq!(
                    decompress(&wire, &mut out, input.len() - 1),
                    Err(Lz4Error::TooLong)
                );
            }
        }

        /// Whatever the bytes, the reader returns what `lz4_flex` does or
        /// refuses them; it never accepts bytes `lz4_flex` refuses.
        #[test]
        fn never_accepts_what_lz4_flex_refuses(bytes in proptest::collection::vec(any::<u8>(), 0..256)) {
            let mut out = Vec::new();
            if decompress(&bytes, &mut out, 1 << 20).is_ok() {
                prop_assert_eq!(Some(out), reference(&bytes));
            }
        }

        /// A flipped bit in a frame with checksums is caught or reads as
        /// `lz4_flex` reads it.
        #[cfg_attr(miri, ignore = "megabytes through safe code; far too slow under Miri")]
        #[test]
        fn damage_is_caught(len in 1_usize..100_000, seed: u32, flip: usize) {
            let input = sample(len, seed);
            let mut wire = encode(info(false, false, true, None), &input);
            let bit = flip % (wire.len() * 8);
            wire[bit / 8] ^= 1 << (bit % 8);
            let mut out = Vec::new();
            if decompress(&wire, &mut out, 1 << 20).is_ok() {
                prop_assert_eq!(Some(out), reference(&wire));
            }
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(32))]

        /// What the encoder writes, `lz4_flex` and this reader read back.
        #[cfg_attr(miri, ignore = "megabytes through safe code; far too slow under Miri")]
        #[test]
        fn writes_frames_both_readers_read(len in 0_usize..300_000, seed: u32, random: bool) {
            let input = if random {
                let mut state = seed | 1;
                (0..len)
                    .map(|_| {
                        state ^= state << 13;
                        state ^= state >> 17;
                        state ^= state << 5;
                        state.to_le_bytes()[0]
                    })
                    .collect()
            } else {
                sample(len, seed)
            };
            let mut encoder = Lz4Encoder::new();
            let mut wire = b"head".to_vec();
            encoder.compress(&input, &mut wire);
            prop_assert_eq!(&wire[..4], b"head");
            prop_assert_eq!(reference(&wire[4..]), Some(input.clone()));
            let mut out = Vec::new();
            decompress(&wire[4..], &mut out, input.len()).unwrap();
            prop_assert_eq!(out, input.clone());
            // The same encoder writes the next frame the same way.
            let mut again = Vec::new();
            encoder.compress(&input, &mut again);
            prop_assert_eq!(&again[..], &wire[4..]);
        }
    }

    #[test]
    fn refuses_frames_it_does_not_take() {
        let wire = encode(info(false, false, false, None), b"records");
        let mut cut = wire.clone();
        cut.pop();
        let legacy = [0x02, 0x21, 0x4c, 0x18, 0, 0, 0, 0];
        let skippable = [0x50, 0x2a, 0x4d, 0x18, 0, 0, 0, 0];
        let mut trailing = wire.clone();
        trailing.push(0);
        let mut twice = wire.clone();
        twice.extend_from_slice(&wire);
        for bytes in [&cut[..], &legacy, &skippable, &wire[..3], &trailing, &twice] {
            assert_eq!(
                decompress(bytes, &mut Vec::new(), 1 << 20),
                Err(Lz4Error::Malformed),
                "{bytes:?}"
            );
        }
        let mut out = Vec::new();
        decompress(&[], &mut out, 0).unwrap();
        assert_eq!(out, b"");
    }

    /// A frame with descriptor `flg` and `bd`, its right checksum, the
    /// given blocks (size word, data), and the end mark.
    fn frame_with(flg: u8, bd: u8, blocks: &[(u32, &[u8])]) -> Vec<u8> {
        let mut out = MAGIC.to_le_bytes().to_vec();
        out.extend_from_slice(&[flg, bd, header_checksum(&[flg, bd])]);
        for (size, data) in blocks {
            out.extend_from_slice(&size.to_le_bytes());
            out.extend_from_slice(data);
        }
        out.extend_from_slice(&0_u32.to_le_bytes());
        out
    }

    #[test]
    fn the_written_descriptor_is_version_01_with_independent_blocks() {
        assert_eq!(WRITE_FLG, FLG_VERSION | FLG_INDEPENDENT_BLOCKS);
        assert_eq!(WRITE_BD >> 4, 4);
    }

    #[test]
    fn each_descriptor_bit_it_does_not_take_is_refused() {
        decompress(&frame_with(0x60, 0x40, &[]), &mut Vec::new(), 0).unwrap();
        // Versions 00 and 11, the reserved bit, a dictionary id, the low
        // and high reserved bits of BD, and block sizes 0 to 3.
        let bad = [
            (0x20, 0x40),
            (0xe0, 0x40),
            (0x62, 0x40),
            (0x61, 0x40),
            (0x60, 0x41),
            (0x60, 0xc0),
        ]
        .into_iter()
        .chain((0..4).map(|size| (0x60, size << 4)));
        for (flg, bd) in bad {
            assert_eq!(
                decompress(&frame_with(flg, bd, &[]), &mut Vec::new(), 1 << 20),
                Err(Lz4Error::Malformed),
                "FLG {flg:#04x}, BD {bd:#04x}"
            );
        }
    }

    #[cfg_attr(miri, ignore = "megabytes through safe code; far too slow under Miri")]
    #[test]
    fn a_block_may_fill_its_frame_size_and_no_more() {
        for (code, max) in [
            (4_u8, 64_usize << 10),
            (5, 256 << 10),
            (6, 1 << 20),
            (7, 4 << 20),
        ] {
            let data = vec![7_u8; max + 1];
            let word = |len: usize| u32::try_from(len).unwrap() | UNCOMPRESSED_BIT;
            let full = frame_with(0x60, code << 4, &[(word(max), &data[..max])]);
            let mut out = Vec::new();
            decompress(&full, &mut out, 8 << 20).unwrap();
            assert_eq!(out.len(), max, "block size code {code}");
            let over = frame_with(0x60, code << 4, &[(word(max + 1), &data)]);
            assert_eq!(
                decompress(&over, &mut Vec::new(), 8 << 20),
                Err(Lz4Error::Malformed),
                "block size code {code}"
            );
        }
    }

    #[cfg_attr(miri, ignore = "megabytes through safe code; far too slow under Miri")]
    #[test]
    fn a_compressed_block_bigger_than_its_frame_says_is_malformed() {
        // 128 KiB of zeros in one block, in a frame of 64 KiB blocks: the
        // block itself is broken, whatever the output limit.
        let data = lz4_flex::block::compress(&vec![0_u8; 128 << 10]);
        let wire = frame_with(0x60, 0x40, &[(u32::try_from(data.len()).unwrap(), &data)]);
        assert_eq!(
            decompress(&wire, &mut Vec::new(), 1 << 20),
            Err(Lz4Error::Malformed)
        );
    }

    #[test]
    fn a_block_longer_than_what_is_left_is_malformed() {
        let word = 0x64 | UNCOMPRESSED_BIT;
        let mut wire = frame_with(0x60, 0x40, &[]);
        // In place of the end mark: a block of 100 (0x64) bytes with 10 left.
        wire.truncate(wire.len() - 4);
        wire.extend_from_slice(&word.to_le_bytes());
        wire.extend_from_slice(&[7; 10]);
        assert_eq!(
            decompress(&wire, &mut Vec::new(), 1 << 20),
            Err(Lz4Error::Malformed)
        );
    }

    #[test]
    fn the_encoder_shows_whether_it_is_ready() {
        let mut encoder = Lz4Encoder::new();
        assert_eq!(format!("{encoder:?}"), "Lz4Encoder { ready: false }");
        encoder.compress(b"records", &mut Vec::new());
        assert_eq!(format!("{encoder:?}"), "Lz4Encoder { ready: true }");
    }

    #[cfg_attr(miri, ignore = "megabytes through safe code; far too slow under Miri")]
    #[test]
    fn frames_are_written_in_64_kib_blocks() {
        let mut state = 0x9e37_79b9_u32;
        let input: Vec<u8> = (0..150_000)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                state.to_le_bytes()[0]
            })
            .collect();
        let mut wire = Vec::new();
        Lz4Encoder::new().compress(&input, &mut wire);
        // Random bytes do not compress, so the first block is stored as it is.
        let first = u32::from_le_bytes(wire[7..11].try_into().unwrap());
        assert_eq!(first, 65_536 | UNCOMPRESSED_BIT);
        let mut out = Vec::new();
        decompress(&wire, &mut out, usize::MAX).unwrap();
        assert_eq!(out, input);
    }

    #[cfg_attr(miri, ignore = "megabytes through safe code; far too slow under Miri")]
    #[test]
    fn a_reused_output_needs_no_allocation_once_grown() {
        let input = sample(200_000, 9);
        let wire = encode(info(true, false, false, None), &input);
        let mut out = Vec::new();
        decompress(&wire, &mut out, usize::MAX).unwrap();
        let capacity = out.capacity();
        for _ in 0..4 {
            out.clear();
            decompress(&wire, &mut out, usize::MAX).unwrap();
            assert_eq!(out, input);
            assert_eq!(out.capacity(), capacity);
        }
    }
}
