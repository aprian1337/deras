// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Producer IDs and epochs: what `InitProducerId` answers (ADR 0011).
//!
//! An unnamed producer gets a fresh ID at epoch 0 each time it asks. IDs
//! are reserved in blocks of [`ID_BLOCK`] in the metadata log, so issuing
//! one rarely writes; after a restart the unused rest of the last block is
//! skipped, and no ID is ever issued twice.
//!
//! A named producer keeps its ID across restarts, and each
//! `InitProducerId` with its name bumps the epoch, which fences the
//! instance that held the older one: partitions refuse batches from an
//! older epoch. A client that holds the identity the name has now bumps it;
//! the client that made that bump, asking again with what it held because
//! the answer was lost, gets the same answer; any other is fenced. A client
//! that holds no identity, as at a fresh start, always bumps. When
//! the epoch is spent, the name moves to a fresh ID at epoch 0.
//!
//! Named producers are bounded: at [`ProducerIdLimits::max_named`] a new
//! name takes the place of the one initialized longest ago, but only once
//! that was [`ProducerIdLimits::forget_after_ms`] ago; until then the new
//! name is refused.
//!
//! Like the catalog, the registry changes only by [`ProducerChange`]s, so
//! replaying the log rebuilds it exactly.

use core::fmt;
use std::collections::BTreeMap;

use deras_proto::api::{ProducerEpoch, ProducerId, ProducerIdentity};
use deras_proto::error::ErrorCode;

/// IDs reserved in the metadata log at a time.
pub const ID_BLOCK: u64 = 1024;

/// The longest producer name, in bytes.
pub const MAX_PRODUCER_NAME_LEN: usize = 255;

/// Bounds on the named producers a node remembers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ProducerIdLimits {
    /// Named producers remembered at most.
    pub max_named: usize,
    /// How long after its last `InitProducerId` a named producer may be
    /// forgotten to make room for a new name.
    pub forget_after_ms: u64,
}

impl ProducerIdLimits {
    /// 65 536 names, forgotten only after a week without an
    /// `InitProducerId`.
    pub const DEFAULT: Self = Self {
        max_named: 65_536,
        forget_after_ms: 7 * 24 * 60 * 60 * 1000,
    };

    /// These limits with room for `max_named` names.
    #[must_use]
    pub const fn with_max_named(self, max_named: usize) -> Self {
        Self { max_named, ..self }
    }

    /// These limits, forgetting names after `forget_after_ms`.
    #[must_use]
    pub const fn with_forget_after_ms(self, forget_after_ms: u64) -> Self {
        Self {
            forget_after_ms,
            ..self
        }
    }
}

impl Default for ProducerIdLimits {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// A producer name: 1 to 255 printable ASCII bytes, no spaces. Names are
/// compared byte for byte.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProducerName(String);

/// A producer name that breaks the naming rules.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ProducerNameError {
    /// The name has no bytes.
    #[error("the producer name is empty; leave it out for an unnamed producer")]
    Empty,
    /// The name is longer than [`MAX_PRODUCER_NAME_LEN`].
    #[error(
        "the producer name is {len} bytes, over the limit of {MAX_PRODUCER_NAME_LEN}; use a shorter name"
    )]
    TooLong {
        /// Bytes in the name.
        len: usize,
    },
    /// A byte that names do not allow.
    #[error(
        "byte {at} of the producer name is {byte:#04x}, which names do not allow; \
         use printable ASCII without spaces"
    )]
    InvalidByte {
        /// Where the byte is.
        at: usize,
        /// The byte.
        byte: u8,
    },
}

impl ProducerName {
    /// Checks `name` against the naming rules.
    ///
    /// # Errors
    ///
    /// The first rule `name` breaks.
    pub fn new(name: &str) -> Result<Self, ProducerNameError> {
        if name.is_empty() {
            return Err(ProducerNameError::Empty);
        }
        if name.len() > MAX_PRODUCER_NAME_LEN {
            return Err(ProducerNameError::TooLong { len: name.len() });
        }
        if let Some((at, byte)) = name
            .bytes()
            .enumerate()
            .find(|&(_, b)| !b.is_ascii_graphic())
        {
            return Err(ProducerNameError::InvalidByte { at, byte });
        }
        Ok(Self(name.to_owned()))
    }

    /// The name.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ProducerName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A change to the producer registry, as the metadata log holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProducerChange {
    /// IDs below `end` may have been issued.
    Reserve {
        /// The end of the reserved IDs.
        end: u64,
    },
    /// A named producer has a new identity.
    Named {
        /// The name.
        name: ProducerName,
        /// Its identity now.
        producer: ProducerIdentity,
        /// The epoch the client held and asked to bump, on the same ID;
        /// `None` for a new ID or a bump by a client that held none.
        previous: Option<ProducerEpoch>,
        /// When it was initialized, in wall-clock milliseconds.
        at_ms: i64,
        /// A name forgotten to make room for this one.
        forget: Option<ProducerName>,
    },
}

/// A named producer the registry holds.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct NamedProducer {
    /// The name.
    pub name: ProducerName,
    /// Its identity now.
    pub producer: ProducerIdentity,
    /// The epoch the client that bumped it held, on the same ID: a client
    /// that asks again with it lost the answer and gets the same one.
    pub previous: Option<ProducerEpoch>,
    /// When it was last initialized, in wall-clock milliseconds.
    pub at_ms: i64,
}

impl NamedProducer {
    /// A named producer with this identity.
    #[must_use]
    pub const fn new(
        name: ProducerName,
        producer: ProducerIdentity,
        previous: Option<ProducerEpoch>,
        at_ms: i64,
    ) -> Self {
        Self {
            name,
            producer,
            previous,
            at_ms,
        }
    }
}

/// Everything the registry holds, for a snapshot of the metadata log.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ProducerIdSnapshot {
    /// The end of the reserved IDs.
    pub reserved_end: u64,
    /// The named producers, by name.
    pub named: Vec<NamedProducer>,
}

/// Why `InitProducerId` is refused.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ProducerIdError {
    /// The name breaks the naming rules.
    #[error(transparent)]
    Name(#[from] ProducerNameError),
    /// The client holds an identity older than the one before the name's
    /// current one: a newer instance took the name over.
    #[error(
        "producer {name} is now at {}, {}; a newer instance took the name over, \
         so this one must stop",
        latest.id,
        latest.epoch
    )]
    Fenced {
        /// The name.
        name: ProducerName,
        /// What the client holds.
        current: ProducerIdentity,
        /// The name's identity now.
        latest: ProducerIdentity,
    },
    /// The node remembers as many names as it may, none idle long enough
    /// to forget.
    #[error(
        "this node remembers {max} producer names, its limit, none idle long enough to forget; \
         retry later or use an unnamed producer"
    )]
    Full {
        /// The limit.
        max: usize,
    },
    /// Every producer ID was issued.
    #[error("every producer ID was issued; this node cannot issue more")]
    Exhausted,
}

impl ProducerIdError {
    /// The protocol error code for the refusal.
    #[must_use]
    pub const fn code(&self) -> ErrorCode {
        match self {
            Self::Name(_) => ErrorCode::INVALID_REQUEST,
            Self::Fenced { .. } => ErrorCode::PRODUCER_FENCED,
            Self::Full { .. } => ErrorCode::TOO_MANY_PRODUCERS,
            Self::Exhausted => ErrorCode::UNKNOWN_SERVER_ERROR,
        }
    }
}

/// A [`ProducerChange`] that does not fit the registry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("producer change does not fit the registry: {why}")]
#[non_exhaustive]
pub struct ProducerApplyError {
    /// What does not fit.
    pub why: &'static str,
}

/// What an `InitProducerId` comes to: the changes to write to the
/// metadata log, in order, and the identity to answer with once they are
/// written.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct InitPlan {
    /// The changes to write and apply first; none when the answer needs
    /// no write.
    pub changes: Vec<ProducerChange>,
    /// The identity to answer with.
    pub producer: ProducerIdentity,
    /// A fresh ID this answer issues: pass it to
    /// [`ProducerIds::issued`] once the changes are written.
    pub issued: Option<ProducerId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Entry {
    producer: ProducerIdentity,
    previous: Option<ProducerEpoch>,
    at_ms: i64,
}

/// The producer IDs a node issued and its named producers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProducerIds {
    limits: ProducerIdLimits,
    /// IDs below this were reserved in the log.
    reserved_end: u64,
    /// The next ID to issue, at most `reserved_end`.
    next: u64,
    named: BTreeMap<ProducerName, Entry>,
}

impl ProducerIds {
    /// A registry that issued nothing.
    #[must_use]
    pub const fn new(limits: ProducerIdLimits) -> Self {
        Self {
            limits,
            reserved_end: 0,
            next: 0,
            named: BTreeMap::new(),
        }
    }

    /// The registry a snapshot stands for. Call
    /// [`finish_replay`](Self::finish_replay) once the changes after it are
    /// applied too.
    ///
    /// # Errors
    ///
    /// The snapshot is not one a registry writes.
    pub fn restore(
        limits: ProducerIdLimits,
        snapshot: ProducerIdSnapshot,
    ) -> Result<Self, ProducerApplyError> {
        let mut ids = Self::new(limits);
        ids.apply(&ProducerChange::Reserve {
            end: snapshot.reserved_end,
        })?;
        for named in snapshot.named {
            let why = if ids.named.contains_key(&named.name) {
                Some("a name is in the snapshot twice")
            } else if named.producer.id.get() >= ids.reserved_end {
                Some("a named producer's ID was never reserved")
            } else if named.previous.is_some_and(|p| p >= named.producer.epoch) {
                Some("a named producer's epoch does not move up")
            } else if ids.named.len() >= ids.limits.max_named {
                Some("more named producers than the limit")
            } else {
                None
            };
            if let Some(why) = why {
                return Err(ProducerApplyError { why });
            }
            ids.insert(named.name, named.producer, named.previous, named.at_ms);
        }
        Ok(ids)
    }

    /// Ends a replay of the metadata log: any ID reserved may have been
    /// issued before the restart, so issuing goes on past them all.
    pub fn finish_replay(&mut self) {
        self.next = self.reserved_end;
    }

    /// Everything the registry holds.
    #[must_use]
    pub fn snapshot(&self) -> ProducerIdSnapshot {
        ProducerIdSnapshot {
            reserved_end: self.reserved_end,
            named: self
                .named
                .iter()
                .map(|(name, e)| NamedProducer::new(name.clone(), e.producer, e.previous, e.at_ms))
                .collect(),
        }
    }

    /// Named producers remembered.
    #[must_use]
    pub fn named_len(&self) -> usize {
        self.named.len()
    }

    /// The identity a named producer has now.
    #[must_use]
    pub fn named(&self, name: &ProducerName) -> Option<ProducerIdentity> {
        self.named.get(name).map(|e| e.producer)
    }

    /// Plans the answer to an `InitProducerId` with `name` and the
    /// identity the client holds, at `wall_ms`. Nothing changes until the
    /// plan's changes are applied.
    ///
    /// # Errors
    ///
    /// [`ProducerIdError`] when the request is refused.
    pub fn plan_init(
        &self,
        name: Option<&str>,
        current: Option<ProducerIdentity>,
        wall_ms: i64,
    ) -> Result<InitPlan, ProducerIdError> {
        let Some(name) = name else {
            // An unnamed producer that bumps its epoch gets a fresh ID: the
            // registry keeps nothing per unnamed ID to check a bump against.
            let mut changes = Vec::new();
            let id = self.fresh(&mut changes)?;
            return Ok(InitPlan {
                changes,
                producer: ProducerIdentity::new(id, ProducerEpoch::default()),
                issued: Some(id),
            });
        };
        let name = ProducerName::new(name)?;
        let Some(entry) = self.named.get(&name) else {
            return self.plan_new(name, false, wall_ms);
        };
        if let Some(current) = current
            && current != entry.producer
        {
            let retried = entry.previous.is_some_and(|previous| {
                current == ProducerIdentity::new(entry.producer.id, previous)
            });
            if retried {
                // The answer to its bump was lost; answer it again.
                return Ok(InitPlan {
                    changes: Vec::new(),
                    producer: entry.producer,
                    issued: None,
                });
            }
            return Err(ProducerIdError::Fenced {
                name,
                current,
                latest: entry.producer,
            });
        }
        let epoch = entry.producer.epoch;
        let Some(next) = epoch.get().checked_add(1).and_then(ProducerEpoch::new) else {
            // The epochs of this ID are spent: move the name to a fresh ID.
            return self.plan_new(name, true, wall_ms);
        };
        let producer = ProducerIdentity::new(entry.producer.id, next);
        Ok(InitPlan {
            changes: vec![ProducerChange::Named {
                name,
                producer,
                // Only the client that held the epoch may get the answer
                // again; after a bump with none, an instance holding the
                // epoch before is the older instance, and is fenced.
                previous: current.map(|_| epoch),
                at_ms: wall_ms,
                forget: None,
            }],
            producer,
            issued: None,
        })
    }

    /// A fresh ID for `name`, which is new, or is `known` and moves to a
    /// fresh ID because its epochs are spent.
    fn plan_new(
        &self,
        name: ProducerName,
        known: bool,
        wall_ms: i64,
    ) -> Result<InitPlan, ProducerIdError> {
        let forget = if !known && self.named.len() >= self.limits.max_named {
            let (oldest, entry) = self
                .named
                .iter()
                .min_by_key(|&(name, e)| (e.at_ms, name))
                .ok_or(ProducerIdError::Full { max: 0 })?;
            let idle = wall_ms.saturating_sub(entry.at_ms);
            if u64::try_from(idle).unwrap_or(0) < self.limits.forget_after_ms {
                return Err(ProducerIdError::Full {
                    max: self.limits.max_named,
                });
            }
            Some(oldest.clone())
        } else {
            None
        };
        let mut changes = Vec::new();
        let id = self.fresh(&mut changes)?;
        let producer = ProducerIdentity::new(id, ProducerEpoch::default());
        changes.push(ProducerChange::Named {
            name,
            producer,
            previous: None,
            at_ms: wall_ms,
            forget,
        });
        Ok(InitPlan {
            changes,
            producer,
            issued: Some(id),
        })
    }

    /// The next ID, with the reservation it needs pushed to `changes`.
    fn fresh(&self, changes: &mut Vec<ProducerChange>) -> Result<ProducerId, ProducerIdError> {
        let id = ProducerId::new(self.next).ok_or(ProducerIdError::Exhausted)?;
        if self.next == self.reserved_end {
            let end = self
                .reserved_end
                .saturating_add(ID_BLOCK)
                .min(ProducerId::MAX.get() + 1);
            changes.push(ProducerChange::Reserve { end });
        }
        Ok(id)
    }

    /// Notes that `id`, from a plan whose changes are applied, was issued.
    ///
    /// # Panics
    ///
    /// If `id` is not the next ID or is not reserved: the plan's changes
    /// were not applied, a bug.
    pub fn issued(&mut self, id: ProducerId) {
        assert_eq!(id.get(), self.next, "IDs are issued in order");
        assert!(
            self.next < self.reserved_end,
            "an issued ID is reserved first"
        );
        self.next += 1;
    }

    /// Applies a change from the metadata log.
    ///
    /// # Errors
    ///
    /// The change does not fit the registry: the log is not one this
    /// registry wrote.
    pub fn apply(&mut self, change: &ProducerChange) -> Result<(), ProducerApplyError> {
        match change {
            &ProducerChange::Reserve { end } => {
                if end < self.reserved_end || end > ProducerId::MAX.get() + 1 {
                    return Err(ProducerApplyError {
                        why: "a reservation does not move past the last",
                    });
                }
                self.reserved_end = end;
                Ok(())
            }
            ProducerChange::Named {
                name,
                producer,
                previous,
                at_ms,
                forget,
            } => {
                // Check everything first, so a refused change changes nothing.
                let refuse = |why| Err(ProducerApplyError { why });
                if let Some(forget) = forget
                    && (forget == name || !self.named.contains_key(forget))
                {
                    return refuse("the name to forget is not remembered");
                }
                let fresh = producer.epoch.get() == 0 && previous.is_none();
                match self.named.get(name) {
                    Some(entry) if producer.id == entry.producer.id => {
                        let next = entry.producer.epoch.get().checked_add(1);
                        if Some(producer.epoch.get()) != next
                            || previous.is_some_and(|previous| previous != entry.producer.epoch)
                        {
                            return refuse("a named producer's new epoch does not follow its last");
                        }
                    }
                    // A name moves to a fresh ID only once its epochs are spent.
                    Some(entry) if entry.producer.epoch != ProducerEpoch::MAX || !fresh => {
                        return refuse("a named producer moves to another ID too early");
                    }
                    None if !fresh => return refuse("a new named producer has an epoch before"),
                    Some(_) | None => {}
                }
                if forget.is_some() && forget.is_some() == self.named.contains_key(name) {
                    return refuse("a known name forgets another");
                }
                if producer.id.get() >= self.reserved_end {
                    return refuse("a named producer's ID was never reserved");
                }
                let replaces = self.named.contains_key(name);
                if forget.is_none() && !replaces && self.named.len() >= self.limits.max_named {
                    return refuse("more named producers than the limit");
                }
                if let Some(forget) = forget {
                    self.named.remove(forget);
                }
                self.insert(name.clone(), *producer, *previous, *at_ms);
                Ok(())
            }
        }
    }

    fn insert(
        &mut self,
        name: ProducerName,
        producer: ProducerIdentity,
        previous: Option<ProducerEpoch>,
        at_ms: i64,
    ) {
        self.named.insert(
            name,
            Entry {
                producer,
                previous,
                at_ms,
            },
        );
    }
}

#[cfg(test)]
mod tests;
