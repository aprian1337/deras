// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Share groups: which message of a partition is out with whom (ADR 0017).
//!
//! A [`Group`] is one subscription on one partition. It does no I/O and
//! holds no messages. Its driver tells it what the log holds
//! ([`load`](Group::load)), who takes messages ([`attach`](Group::attach))
//! and how they went ([`settle`](Group::settle)), and asks it to hand
//! messages out ([`fill`](Group::fill)). Everything that has to survive a
//! restart comes out as a [`Change`](journal::Change) for the partition's
//! journal, and nothing the group said may leave the node before the changes
//! that came with it are durable.
//!
//! ```
//! use core::time::Duration;
//! use deras_core::share::{Consumer, Group, GroupConfig, How, Meta, Settlement};
//! use deras_io::Instant;
//!
//! let now = Instant::ZERO;
//! let mut group = Group::new(GroupConfig::DEFAULT, 100, 1);
//! group.attach(Consumer { id: 7, records: 10, bytes: 1 << 20, lock: Duration::from_secs(30) })?;
//! assert_eq!(group.wants(), Some(100), "it has to be told what the log holds");
//! for offset in 100..103 {
//!     group.load(offset, Some(&Meta { size: 5, ..Meta::default() }), now, 0);
//! }
//!
//! let mut handed = Vec::new();
//! group.fill(now, 0, &mut handed);
//! assert_eq!((handed[0].consumer, handed[0].range.count(), handed[0].attempt), (7, 3, 1));
//!
//! let mut lost = Vec::new();
//! let ack = Settlement { range: handed[0].range, attempt: 1, how: How::Ack };
//! group.settle(&ack, now, 0, &mut lost);
//! assert!(lost.is_empty());
//! assert_eq!(group.oldest(), 103, "everything below is done");
//! # Ok::<(), deras_core::share::AttachError>(())
//! ```

mod config;
mod group;
pub mod journal;
mod lanes;
pub mod record;
#[cfg(test)]
mod tests;

pub use config::{GroupConfig, MAX_DELAY, Mode, Retry};
pub use group::{AttachError, Consumer, Counts, Group, GroupStats, Handed, How, Meta, Settlement};

/// A subscription, by the number the metadata log gave it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GroupId(pub u64);
