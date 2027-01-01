// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Wire types shared by the Deras broker, the `deras` SDK, the CLI, and the console.
//!
//! Deras is in early development. Types in this crate will change until 0.1.0.

use core::fmt;

pub mod api;
pub mod batch;
pub mod error;
pub mod frame;
pub mod route;
pub mod subject;
mod wire;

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

/// A Raft term: the election epoch a log entry was written in.
///
/// Terms only grow. On a single node (M1) every batch is written in term 0.
///
/// ```
/// use deras_proto::Term;
///
/// assert_eq!(Term::new(4).get(), 4);
/// assert_eq!(Term::ZERO.to_string(), "t0");
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Term(u64);

impl Term {
    /// The term before any election.
    pub const ZERO: Self = Self(0);

    /// Creates a term from its numeric value.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the numeric value of this term.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for Term {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "t{}", self.0)
    }
}

/// The random 128-bit identity of one partition (ADR 0006).
///
/// It is recorded in the partition's metadata and in every batch, so a batch
/// written to the wrong partition is detected. A partition of a stream that is
/// deleted and created again gets a new id.
///
/// ```
/// use deras_proto::PartitionUid;
///
/// let uid = PartitionUid::new(0xab);
/// assert_eq!(uid.to_string(), "000000000000000000000000000000ab");
/// assert_eq!(PartitionUid::from_le_bytes(uid.to_le_bytes()), uid);
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PartitionUid(u128);

impl PartitionUid {
    /// Creates a partition id from its numeric value.
    #[must_use]
    pub const fn new(value: u128) -> Self {
        Self(value)
    }

    /// Returns the numeric value of this partition id.
    #[must_use]
    pub const fn get(self) -> u128 {
        self.0
    }

    /// The id as stored on disk: 16 bytes, little-endian.
    #[must_use]
    pub const fn to_le_bytes(self) -> [u8; 16] {
        self.0.to_le_bytes()
    }

    /// Reads an id stored as 16 little-endian bytes.
    #[must_use]
    pub const fn from_le_bytes(bytes: [u8; 16]) -> Self {
        Self(u128::from_le_bytes(bytes))
    }
}

/// Formats the id as 32 lowercase hex digits, the way directory names spell it.
impl fmt::Display for PartitionUid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:032x}", self.0)
    }
}

/// Identity of one shard: one core's event loop on a node (PLAN 5.2).
///
/// Shards are numbered from 0 on each node. A connection belongs to the
/// shard that accepted it, and each shard listens on its own port.
///
/// ```
/// use deras_proto::ShardId;
///
/// assert_eq!(ShardId::new(2).get(), 2);
/// assert_eq!(ShardId::new(2).to_string(), "s2");
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ShardId(u16);

impl ShardId {
    /// Creates a shard id from its numeric value.
    #[must_use]
    pub const fn new(value: u16) -> Self {
        Self(value)
    }

    /// Returns the numeric value of this shard id.
    #[must_use]
    pub const fn get(self) -> u16 {
        self.0
    }
}

impl fmt::Display for ShardId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "s{}", self.0)
    }
}

/// Defines a random 128-bit identity, stored as 16 little-endian bytes and
/// printed as 32 lowercase hex digits.
macro_rules! uid {
    ($(#[doc = $doc:literal])* $name:ident, $example:literal) => {
        $(#[doc = $doc])*
        ///
        /// ```
        #[doc = concat!("use deras_proto::", stringify!($name), ";")]
        ///
        #[doc = concat!("let uid = ", stringify!($name), "::new(", $example, ");")]
        #[doc = concat!("assert_eq!(", stringify!($name), "::from_le_bytes(uid.to_le_bytes()), uid);")]
        #[doc = concat!("assert_eq!(uid.get(), ", $example, ");")]
        /// assert_eq!(uid.to_string().len(), 32);
        /// ```
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(u128);

        impl $name {
            /// Creates the id from its numeric value.
            #[must_use]
            pub const fn new(value: u128) -> Self {
                Self(value)
            }

            /// Returns the numeric value of the id.
            #[must_use]
            pub const fn get(self) -> u128 {
                self.0
            }

            /// The id as stored and sent: 16 bytes, little-endian.
            #[must_use]
            pub const fn to_le_bytes(self) -> [u8; 16] {
                self.0.to_le_bytes()
            }

            /// Reads an id stored as 16 little-endian bytes.
            #[must_use]
            pub const fn from_le_bytes(bytes: [u8; 16]) -> Self {
                Self(u128::from_le_bytes(bytes))
            }
        }

        /// Formats the id as 32 lowercase hex digits.
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{:032x}", self.0)
            }
        }
    };
}

uid! {
    /// A subscription's identity, chosen at random when it is created and never
    /// used again, so that one created under an old name is a new one.
    SubscriptionUid, "0x5b"
}

uid! {
    /// The random 128-bit identity of one stream.
    ///
    /// Requests name a stream by this id, so a request meant for a stream
    /// that was deleted and created again under the same name fails instead
    /// of reaching the new one.
    StreamUid, "0x5eed"
}

uid! {
    /// The random 128-bit identity of a cluster, chosen when it is created.
    ClusterId, "0xc1"
}

uid! {
    /// A member of a consumer group: a random value that it makes up when it
    /// starts and keeps until it ends.
    MemberId, "0x3e3b"
}

uid! {
    /// A random value a client picks for one admin change and sends again
    /// with every retry of it, so a retry after a lost response does not act
    /// twice (PLAN 16.4).
    RequestToken, "0x7e57"
}

#[cfg(test)]
mod tests {
    use super::{ClusterId, NodeId, Offset, PartitionUid, ShardId, StreamUid, Term};

    #[test]
    fn uids_print_as_32_hex_digits() {
        assert_eq!(
            StreamUid::new(0xab).to_string(),
            "000000000000000000000000000000ab"
        );
        assert_eq!(ClusterId::new(u128::MAX).to_string(), "f".repeat(32));
        assert_eq!(StreamUid::new(0x0102).to_le_bytes()[..2], [2, 1]);
        assert_eq!(ClusterId::new(7).to_le_bytes()[0], 7);
    }

    #[test]
    fn a_shard_id_returns_its_value() {
        assert_eq!(ShardId::new(9).get(), 9);
        assert_eq!(ShardId::new(9).to_string(), "s9");
    }

    #[test]
    fn a_node_id_returns_its_value_and_prints_with_its_prefix() {
        assert_eq!(NodeId::new(3).get(), 3);
        assert_eq!(NodeId::new(3).to_string(), "n3");
        assert_eq!(NodeId::new(u64::MAX).to_string(), format!("n{}", u64::MAX));
    }

    #[test]
    fn a_term_returns_its_value_and_prints_with_its_prefix() {
        assert_eq!(Term::new(4).get(), 4);
        assert_eq!(Term::ZERO.to_string(), "t0");
        assert_eq!(Term::new(12).to_string(), "t12");
    }

    #[test]
    fn a_partition_uid_returns_its_value() {
        let value = 0x0123_4567_89ab_cdef_fedc_ba98_7654_3210;
        assert_eq!(PartitionUid::new(value).get(), value);
    }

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
