// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! As much of the crate `crc` as Pulsar's client uses, with the instruction
//! of the CPU.

use std::marker::PhantomData;

/// Names an algorithm. There is one.
pub struct Algorithm<W>(PhantomData<W>);

/// CRC-32C.
pub const CRC_32_ISCSI: Algorithm<u32> = Algorithm(PhantomData);

pub struct Crc<W>(PhantomData<W>);

impl Crc<u32> {
    #[must_use]
    pub const fn new(_: &'static Algorithm<u32>) -> Self {
        Self(PhantomData)
    }

    #[must_use]
    pub fn checksum(&self, bytes: &[u8]) -> u32 {
        crc32c::crc32c(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_is_the_checksum_of_the_catalog() {
        // The check value of CRC-32/ISCSI.
        assert_eq!(
            Crc::<u32>::new(&CRC_32_ISCSI).checksum(b"123456789"),
            0xe306_9283
        );
    }
}
