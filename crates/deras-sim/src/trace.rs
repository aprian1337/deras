// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use core::fmt;

/// A running FNV-1a hash of every event a simulation processed.
///
/// Two runs with the same hash processed the same events at the same times.
/// The algorithm is fixed so that hashes stay comparable across versions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TraceHash(u64);

impl TraceHash {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;

    pub(crate) const fn new() -> Self {
        Self(Self::OFFSET)
    }

    pub(crate) fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 ^= u64::from(b);
            self.0 = self.0.wrapping_mul(Self::PRIME);
        }
    }

    /// Feeds the `Debug` representation of `value`.
    pub(crate) fn write_debug(&mut self, value: &impl fmt::Debug) {
        struct Sink<'a>(&'a mut TraceHash);
        impl fmt::Write for Sink<'_> {
            fn write_str(&mut self, s: &str) -> fmt::Result {
                self.0.write(s.as_bytes());
                Ok(())
            }
        }
        // Writing to the sink cannot fail.
        let _ = fmt::write(&mut Sink(self), format_args!("{value:?}"));
    }

    /// Returns the hash value.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for TraceHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_reference_fnv1a() {
        // FNV-1a 64 test vectors from the reference implementation.
        let mut empty = TraceHash::new();
        empty.write(b"");
        assert_eq!(empty.get(), 0xcbf2_9ce4_8422_2325);
        let mut a = TraceHash::new();
        a.write(b"a");
        assert_eq!(a.get(), 0xaf63_dc4c_8601_ec8c);
        let mut foobar = TraceHash::new();
        foobar.write(b"foobar");
        assert_eq!(foobar.get(), 0x8594_4171_f739_67e8);
    }
}
