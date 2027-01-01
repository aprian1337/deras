// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Where an application is in a stream.

use std::collections::BTreeMap;

use deras_proto::Offset;
use serde::{Deserialize, Serialize};

use crate::message::Record;

/// The offset of the next record to read, per partition.
///
/// It reads and writes with serde as a map from partition to offset, so an
/// application can store it with its results.
///
/// ```
/// use deras::{Offset, Positions};
///
/// let mut positions = Positions::default();
/// positions.set(0, Offset::new(41));
/// let saved = serde_json::to_string(&positions).unwrap();
/// assert_eq!(saved, r#"{"0":41}"#);
///
/// let restored: Positions = serde_json::from_str(&saved).unwrap();
/// assert_eq!(restored.get(0), Some(Offset::new(41)));
/// assert_eq!(restored.get(1), None);
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Positions(BTreeMap<u32, u64>);

impl Positions {
    /// The offset of the next record to read of `partition`, if it is known.
    #[must_use]
    pub fn get(&self, partition: u32) -> Option<Offset> {
        self.0.get(&partition).copied().map(Offset::new)
    }

    /// Sets the offset of the next record to read of `partition`.
    pub fn set(&mut self, partition: u32, next: Offset) {
        self.0.insert(partition, next.get());
    }

    /// Notes that `record` is done, for an application that finishes
    /// records some time after it received them.
    pub fn passed(&mut self, record: &Record) {
        self.set(
            record.partition(),
            Offset::new(record.offset().get().saturating_add(1)),
        );
    }

    /// Every partition with its offset, in order.
    pub fn iter(&self) -> impl Iterator<Item = (u32, Offset)> {
        self.0
            .iter()
            .map(|(&partition, &next)| (partition, Offset::new(next)))
    }
}

impl FromIterator<(u32, Offset)> for Positions {
    fn from_iter<I: IntoIterator<Item = (u32, Offset)>>(positions: I) -> Self {
        Self(
            positions
                .into_iter()
                .map(|(partition, next)| (partition, next.get()))
                .collect(),
        )
    }
}
