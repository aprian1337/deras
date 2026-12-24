// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! LZ4 and Zstandard through pure-Rust crates (PLAN 6.3).
//!
//! LZ4 uses the frame format with Kafka's defaults: independent 64 KiB blocks
//! and no checksums, since `body_crc` covers the records. Zstandard writes one
//! frame at the fastest level the pure-Rust encoder has.
//!
//! Decompressing allocates nothing once the caller's buffer has grown
//! (architecture rule 4): LZ4 frames are read straight into it, and each
//! thread keeps one Zstandard decoder whose tables and window are reused,
//! at most [`MAX_ZSTD_WINDOW`] of memory. A shard runs on one thread, so
//! this is one decoder per shard.

use std::cell::RefCell;
use std::io::Read;

use super::lz4::{self, Lz4Encoder, Lz4Error};
use super::{BatchError, Compression};

/// Largest Zstandard window a batch may ask a reader to keep. Producers
/// compressing at level 19 or below use at most this much.
const MAX_ZSTD_WINDOW: u64 = 8 * 1024 * 1024;

thread_local! {
    /// This thread's Zstandard decoder, made on first use. Each frame starts
    /// it afresh, so a frame that failed leaves nothing behind for the next.
    static ZSTD: RefCell<Option<ruzstd::decoding::FrameDecoder>> = const { RefCell::new(None) };
}

/// Appends `input` compressed with `codec` to `out`. `lz4` holds what LZ4
/// reuses between batches.
pub(super) fn compress(codec: Compression, input: &[u8], out: &mut Vec<u8>, lz4: &mut Lz4Encoder) {
    match codec {
        Compression::None => out.extend_from_slice(input),
        Compression::Lz4 => lz4.compress(input, out),
        Compression::Zstd => {
            ruzstd::encoding::compress(input, out, ruzstd::encoding::CompressionLevel::Fastest);
        }
    }
}

/// Replaces the contents of `out` with `input` decompressed, reading at most
/// `max` bytes of output.
pub(super) fn decompress(
    codec: Compression,
    input: &[u8],
    out: &mut Vec<u8>,
    max: usize,
) -> Result<(), BatchError> {
    out.clear();
    let failed = BatchError::Decompression { codec };
    // One byte over the limit tells a batch at the limit from one past it.
    let bound = u64::try_from(max).unwrap_or(u64::MAX).saturating_add(1);
    match codec {
        Compression::None => out.extend_from_slice(input),
        Compression::Lz4 => match lz4::decompress(input, out, max) {
            Ok(()) => {}
            Err(Lz4Error::TooLong) => {
                out.clear();
                return Err(BatchError::DecompressedTooLong { max });
            }
            Err(Lz4Error::Malformed) => {
                out.clear();
                return Err(failed);
            }
        },
        Compression::Zstd => ZSTD.with_borrow_mut(|frames| {
            let frames = frames.get_or_insert_with(|| {
                let mut frames = ruzstd::decoding::FrameDecoder::new();
                frames.set_max_window_size(MAX_ZSTD_WINDOW);
                frames
            });
            let mut decoder = ruzstd::decoding::StreamingDecoder::new_with_decoder(input, frames)
                .map_err(|_| failed)?;
            (&mut decoder)
                .take(bound)
                .read_to_end(out)
                .map_err(|_| failed)?;
            // Bytes after the frame are not part of the records.
            if out.len() <= max && !decoder.get_ref().is_empty() {
                return Err(failed);
            }
            Ok(())
        })?,
    }
    if out.len() > max {
        out.clear();
        return Err(BatchError::DecompressedTooLong { max });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compressed(codec: Compression, input: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        compress(codec, input, &mut out, &mut Lz4Encoder::new());
        out
    }

    #[test]
    fn round_trips_every_codec() {
        let input: Vec<u8> = (0..10_000_u32).map(|i| (i % 251) as u8).collect();
        for codec in Compression::ALL {
            let wire = compressed(codec, &input);
            let mut out = vec![1, 2, 3];
            decompress(codec, &wire, &mut out, input.len()).unwrap();
            assert_eq!(out, input, "{codec}");
            assert_eq!(
                decompress(codec, &wire, &mut out, input.len() - 1),
                Err(BatchError::DecompressedTooLong {
                    max: input.len() - 1
                }),
                "{codec}"
            );
            assert_eq!(out, Vec::<u8>::new());
        }
    }

    #[test]
    fn appends_after_what_is_already_there() {
        for codec in Compression::ALL {
            let mut out = b"head".to_vec();
            compress(codec, b"tail", &mut out, &mut Lz4Encoder::new());
            assert!(out.starts_with(b"head"), "{codec}");
            let mut inflated = Vec::new();
            decompress(codec, &out[4..], &mut inflated, 4).unwrap();
            assert_eq!(inflated, b"tail");
        }
    }

    #[test]
    fn rejects_garbage_and_trailing_bytes() {
        for codec in [Compression::Lz4, Compression::Zstd] {
            let mut out = Vec::new();
            assert_eq!(
                decompress(codec, b"not compressed", &mut out, 1024),
                Err(BatchError::Decompression { codec })
            );
        }
        let mut wire = compressed(Compression::Zstd, b"records");
        wire.push(0);
        assert_eq!(
            decompress(Compression::Zstd, &wire, &mut Vec::new(), 1024),
            Err(BatchError::Decompression {
                codec: Compression::Zstd
            })
        );
    }

    #[test]
    fn accepts_zstd_windows_at_the_limit() {
        // An 8 MiB window (descriptor 0x68: exponent 13) and one raw block of
        // three bytes marked last (block header (3 << 3) | 1).
        let frame = [
            0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x68, 0x19, 0x00, 0x00, b'a', b'b', b'c',
        ];
        let mut out = Vec::new();
        decompress(Compression::Zstd, &frame, &mut out, usize::MAX).unwrap();
        assert_eq!(out, b"abc");
    }

    #[test]
    fn refuses_zstd_windows_over_the_limit() {
        // A frame header announcing a 16 MiB window (window descriptor 0x70:
        // exponent 14, so 2^(10+14) bytes) and no content size.
        let frame = [0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x70, 0x01, 0x00, 0x00];
        assert_eq!(
            decompress(Compression::Zstd, &frame, &mut Vec::new(), usize::MAX),
            Err(BatchError::Decompression {
                codec: Compression::Zstd
            })
        );
    }
}
