// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Wire types shared by the Deras broker, the `deras` SDK, the CLI, and the console.
//!
//! Deras is in early development. Types in this crate will change until 0.1.0.

use core::fmt;

pub mod frame;

/// Position of a message within one partition.
///
/// Offsets are dense and monotonic: the first message in a partition has offset 0,
/// and each appended message gets the next offset.
///
/// ```
/// use deras_proto::Offset;
///
/// let first = Offset::ZERO;
/// assert_eq!(first.next(), Some(Offset::new(1)));
/// assert_eq!(Offset::MAX.next(), None);
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Offset(u64);

impl Offset {
    /// The offset of the first message in a partition.
    pub const ZERO: Self = Self(0);

    /// The largest representable offset.
    pub const MAX: Self = Self(u64::MAX);

    /// Creates an offset from its numeric value.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the numeric value of this offset.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    /// Returns the offset that follows this one, or `None` if this is [`Offset::MAX`].
    #[must_use]
    pub const fn next(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }
}

impl fmt::Display for Offset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl From<u64> for Offset {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

impl From<Offset> for u64 {
    fn from(offset: Offset) -> Self {
        offset.0
    }
}

/// Identity of a node in a cluster.
///
/// Node ids are assigned once, when a node joins, and never reused, so a
/// restarted node keeps its id and a replaced node gets a new one.
///
/// ```
/// use deras_proto::NodeId;
///
/// let node = NodeId::new(3);
/// assert_eq!(node.get(), 3);
/// assert_eq!(node.to_string(), "n3");
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId(u64);

impl NodeId {
    /// Creates a node id from its numeric value.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the numeric value of this node id.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "n{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::Offset;

    #[test]
    fn an_offset_returns_its_value() {
        assert_eq!(Offset::new(42).get(), 42);
        assert_eq!(Offset::MAX.get(), u64::MAX);
    }

    #[test]
    fn next_is_monotonic_until_max() {
        assert_eq!(Offset::new(41).next(), Some(Offset::new(42)));
        assert!(Offset::new(41) < Offset::new(42));
        assert_eq!(Offset::MAX.next(), None);
    }

    #[test]
    fn round_trips_through_u64() {
        let offset = Offset::from(7_u64);
        assert_eq!(u64::from(offset), 7);
        assert_eq!(offset.to_string(), "7");
    }
}
