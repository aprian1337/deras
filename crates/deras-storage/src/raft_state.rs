// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A partition's durable Raft state, `raft.state.0` and `raft.state.1`
//! (ADR 0006), and the recovery point it carries (ADR 0010).
//!
//! Each file is one 4 KiB block that starts with a 128-byte record. Writes
//! alternate between the two files and each is synced, so a crash that tears
//! one write damages only the copy being written, and the other still holds
//! the state before it. On open, the valid copy with the higher sequence
//! number wins.
//!
//! The recovery point says where the synced batches of the active segment
//! ended when the record was written, and what the segment's chain and index
//! files held there. Recovery trusts what lies before it and reads only what
//! follows, so a start reads the active segment's tail, not the segment.
//!
//! | Bytes    | Field                                                     |
//! |----------|-----------------------------------------------------------|
//! | 0..4     | magic `DRRS`                                              |
//! | 4        | `version`, 1                                              |
//! | 5        | flags: 1 a vote, 2 a recovery point, 4 a last term,     |
//! |          | 8 closed: the log ends at the point                       |
//! | 6..8     | reserved, zero                                            |
//! | 8..16    | `sequence`: raised by every write                         |
//! | 16..24   | `term`                                                    |
//! | 24..32   | `voted_for`, zero without a vote                          |
//! | 32..40   | `commit_index`                                            |
//! | 40..56   | `partition_uid`                                           |
//! | 56..64   | point: `base_offset` of the active segment                |
//! | 64..68   | point: `end`, where the synced batches end                |
//! | 68..72   | point: entries in the offset index file                   |
//! | 72..76   | point: entries in the time index file                     |
//! | 76..80   | point: CRC32C of those offset index entries               |
//! | 80..84   | point: CRC32C of those time index entries                 |
//! | 84..88   | reserved, zero                                            |
//! | 88..96   | point: `next_offset`, the offset after the last batch     |
//! | 96..104  | point: `last_link`, the link of the last batch            |
//! | 104..112 | point: `last_term`, the term of the last batch            |
//! | 112..120 | point: largest timestamp of the batches, in milliseconds  |
//! | 120..124 | reserved, zero                                            |
//! | 124..128 | CRC32C of bytes 0..124                                    |
//!
//! The rest of the block is zero and not read. Point fields are zero when the
//! record has no point. Integers are little-endian.

use std::path::Path;

use deras_io::{File, Fs, OpenMode};
use deras_proto::batch::Link;
use deras_proto::{NodeId, Offset, PartitionUid, Term};

use crate::error::{Position, StorageError};
use crate::header::{field, put};
use crate::io::{read_exact_at, write_all_at};
use crate::write_buffers::WriteBuffers;

/// The magic a Raft state record starts with.
pub const STATE_MAGIC: [u8; 4] = *b"DRRS";

/// The Raft state format version this build writes and reads.
pub const STATE_VERSION: u8 = 1;

/// Size of the record at the start of each Raft state file.
pub const STATE_RECORD_LEN: usize = 128;

/// Size of each Raft state file: one block.
pub const STATE_FILE_LEN: usize = 4096;

/// Names of the two copies, written in turn.
pub const STATE_FILE_NAMES: [&str; 2] = ["raft.state.0", "raft.state.1"];

mod at {
    pub(super) const VERSION: usize = 4;
    pub(super) const FLAGS: usize = 5;
    pub(super) const RESERVED: usize = 6;
    pub(super) const SEQUENCE: usize = 8;
    pub(super) const TERM: usize = 16;
    pub(super) const VOTED_FOR: usize = 24;
    pub(super) const COMMIT_INDEX: usize = 32;
    pub(super) const PARTITION_UID: usize = 40;
    pub(super) const BASE_OFFSET: usize = 56;
    pub(super) const END: usize = 64;
    pub(super) const OFFSET_ENTRIES: usize = 68;
    pub(super) const TIME_ENTRIES: usize = 72;
    pub(super) const OFFSET_CRC: usize = 76;
    pub(super) const TIME_CRC: usize = 80;
    pub(super) const RESERVED_2: usize = 84;
    pub(super) const NEXT_OFFSET: usize = 88;
    pub(super) const LAST_LINK: usize = 96;
    pub(super) const LAST_TERM: usize = 104;
    pub(super) const MAX_TIMESTAMP: usize = 112;
    pub(super) const RESERVED_3: usize = 120;
    pub(super) const CRC: usize = super::STATE_RECORD_LEN - 4;
}

const FLAG_VOTE: u8 = 1;
const FLAG_POINT: u8 = 2;
const FLAG_LAST_TERM: u8 = 4;
const FLAG_CLOSED: u8 = 8;
const FLAGS: u8 = FLAG_VOTE | FLAG_POINT | FLAG_LAST_TERM | FLAG_CLOSED;

/// What Raft must not forget across a restart.
///
/// On a single node in M1 the term is 0 and there is no vote; the commit
/// index is the offset below which batches are durable.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct RaftState {
    /// The latest term this replica has seen.
    pub term: Term,
    /// The candidate this replica voted for in `term`, if any.
    pub voted_for: Option<NodeId>,
    /// The offset below which batches are committed.
    pub commit_index: Offset,
}

impl RaftState {
    /// A state with these fields.
    #[must_use]
    pub const fn new(term: Term, voted_for: Option<NodeId>, commit_index: Offset) -> Self {
        Self {
            term,
            voted_for,
            commit_index,
        }
    }
}

/// Where recovery of the active segment can start: every batch before `end`
/// was synced, and so were the first entries of its index files.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct RecoveryPoint {
    /// Base offset of the active segment when the point was taken.
    pub base_offset: Offset,
    /// End of the synced batches.
    pub end: Position,
    /// The offset after the last synced batch.
    pub next_offset: Offset,
    /// The link of the last synced batch, or the segment's `prev_link`.
    pub last_link: Link,
    /// The term of the last synced batch of the segment, if it has one.
    pub last_term: Option<Term>,
    /// The largest timestamp of the segment's batches so far, or
    /// `i64::MIN` before the first.
    pub max_timestamp_ms: i64,
    /// Synced entries of the offset index file.
    pub offset_entries: u32,
    /// Synced entries of the time index file.
    pub time_entries: u32,
    /// CRC32C of those offset index entries.
    pub offset_crc: u32,
    /// CRC32C of those time index entries.
    pub time_crc: u32,
    /// Whether the log was closed at the point, with nothing written after
    /// it, so that a start need not look for batches past it.
    pub closed: bool,
}

/// One copy of the Raft state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct StateRecord {
    /// Raised by every write: the newest valid copy wins.
    pub sequence: u64,
    /// The partition the state belongs to.
    pub partition_uid: PartitionUid,
    /// Raft's state.
    pub state: RaftState,
    /// Where recovery of the active segment can start, if known.
    pub point: Option<RecoveryPoint>,
}

/// Why a Raft state record was not used.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum StateError {
    /// The file is shorter than a record.
    #[error("the Raft state file is {len} bytes, shorter than a record")]
    Short {
        /// Its length.
        len: u64,
    },
    /// The record does not start with [`STATE_MAGIC`].
    #[error("the Raft state record does not start with DRRS")]
    Magic,
    /// The checksum does not match.
    #[error(
        "the Raft state record's checksum is {stored:#010x}, but its bytes give {computed:#010x}"
    )]
    Checksum {
        /// The checksum stored in the record.
        stored: u32,
        /// The checksum of its bytes.
        computed: u32,
    },
    /// The record was written by another format version.
    #[error("the Raft state record has version {0}; this build reads version {STATE_VERSION}")]
    Version(u8),
    /// The record belongs to another partition.
    #[error("the Raft state record belongs to partition {found}, not {expected}")]
    Partition {
        /// The partition the record was read for.
        expected: PartitionUid,
        /// The partition it names.
        found: PartitionUid,
    },
    /// Flags or reserved bytes this version does not write are set, or
    /// fields a flag leaves out are not zero.
    #[error("the Raft state record sets bytes this version leaves zero")]
    Reserved,
    /// The recovery point cannot belong to the segment it names: its end,
    /// offsets, and index entries do not agree.
    #[error("the Raft state's recovery point does not fit the segment it names")]
    Point,
}

impl StateRecord {
    /// Encodes the record.
    #[must_use]
    pub fn encode(&self) -> [u8; STATE_RECORD_LEN] {
        let mut block = [0; STATE_RECORD_LEN];
        put(&mut block, 0, &STATE_MAGIC);
        block[at::VERSION] = STATE_VERSION;
        let mut flags = 0;
        put(&mut block, at::SEQUENCE, &self.sequence.to_le_bytes());
        put(&mut block, at::TERM, &self.state.term.get().to_le_bytes());
        if let Some(node) = self.state.voted_for {
            flags |= FLAG_VOTE;
            put(&mut block, at::VOTED_FOR, &node.get().to_le_bytes());
        }
        let commit = self.state.commit_index.get().to_le_bytes();
        put(&mut block, at::COMMIT_INDEX, &commit);
        put(
            &mut block,
            at::PARTITION_UID,
            &self.partition_uid.to_le_bytes(),
        );
        if let Some(point) = self.point {
            flags |= FLAG_POINT;
            put(
                &mut block,
                at::BASE_OFFSET,
                &point.base_offset.get().to_le_bytes(),
            );
            put(&mut block, at::END, &point.end.get().to_le_bytes());
            put(
                &mut block,
                at::OFFSET_ENTRIES,
                &point.offset_entries.to_le_bytes(),
            );
            put(
                &mut block,
                at::TIME_ENTRIES,
                &point.time_entries.to_le_bytes(),
            );
            put(&mut block, at::OFFSET_CRC, &point.offset_crc.to_le_bytes());
            put(&mut block, at::TIME_CRC, &point.time_crc.to_le_bytes());
            put(
                &mut block,
                at::NEXT_OFFSET,
                &point.next_offset.get().to_le_bytes(),
            );
            put(
                &mut block,
                at::LAST_LINK,
                &point.last_link.get().to_le_bytes(),
            );
            if point.closed {
                flags |= FLAG_CLOSED;
            }
            if let Some(term) = point.last_term {
                flags |= FLAG_LAST_TERM;
                put(&mut block, at::LAST_TERM, &term.get().to_le_bytes());
            }
            let max = point.max_timestamp_ms.to_le_bytes();
            put(&mut block, at::MAX_TIMESTAMP, &max);
        }
        block[at::FLAGS] = flags;
        let crc = crc32c::crc32c(&block[..at::CRC]);
        put(&mut block, at::CRC, &crc.to_le_bytes());
        block
    }

    /// Decodes and checks a record read for `partition`.
    ///
    /// # Errors
    ///
    /// [`StateError`] names the first check that fails, the checksum first.
    pub fn decode(
        block: &[u8; STATE_RECORD_LEN],
        partition: PartitionUid,
    ) -> Result<Self, StateError> {
        if block[..4] != STATE_MAGIC {
            return Err(StateError::Magic);
        }
        let stored = u32::from_le_bytes(field(block, at::CRC));
        let computed = crc32c::crc32c(&block[..at::CRC]);
        if stored != computed {
            return Err(StateError::Checksum { stored, computed });
        }
        if block[at::VERSION] != STATE_VERSION {
            return Err(StateError::Version(block[at::VERSION]));
        }
        let found = PartitionUid::from_le_bytes(field(block, at::PARTITION_UID));
        if found != partition {
            return Err(StateError::Partition {
                expected: partition,
                found,
            });
        }
        let flags = block[at::FLAGS];
        let u32_at = |at| u32::from_le_bytes(field(block, at));
        let u64_at = |at| u64::from_le_bytes(field(block, at));
        let zero = |range: core::ops::Range<usize>| block[range].iter().all(|&b| b == 0);
        let has_point = flags & FLAG_POINT != 0;
        let reserved_ok = flags & !FLAGS == 0
            && zero(at::RESERVED..at::SEQUENCE)
            && zero(at::RESERVED_2..at::NEXT_OFFSET)
            && zero(at::RESERVED_3..at::CRC)
            && (flags & FLAG_VOTE != 0 || zero(at::VOTED_FOR..at::COMMIT_INDEX))
            && (has_point || flags & (FLAG_LAST_TERM | FLAG_CLOSED) == 0)
            && (has_point || zero(at::BASE_OFFSET..at::CRC))
            && (flags & FLAG_LAST_TERM != 0 || zero(at::LAST_TERM..at::MAX_TIMESTAMP));
        if !reserved_ok {
            return Err(StateError::Reserved);
        }
        let point = has_point.then(|| RecoveryPoint {
            base_offset: Offset::new(u64_at(at::BASE_OFFSET)),
            end: Position::new(u32_at(at::END)),
            next_offset: Offset::new(u64_at(at::NEXT_OFFSET)),
            last_link: Link::new(u64_at(at::LAST_LINK)),
            last_term: (flags & FLAG_LAST_TERM != 0).then(|| Term::new(u64_at(at::LAST_TERM))),
            max_timestamp_ms: i64::from_le_bytes(field(block, at::MAX_TIMESTAMP)),
            offset_entries: u32_at(at::OFFSET_ENTRIES),
            time_entries: u32_at(at::TIME_ENTRIES),
            offset_crc: u32_at(at::OFFSET_CRC),
            time_crc: u32_at(at::TIME_CRC),
            closed: flags & FLAG_CLOSED != 0,
        });
        Ok(Self {
            sequence: u64_at(at::SEQUENCE),
            partition_uid: found,
            state: RaftState {
                term: Term::new(u64_at(at::TERM)),
                voted_for: (flags & FLAG_VOTE != 0).then(|| NodeId::new(u64_at(at::VOTED_FOR))),
                commit_index: Offset::new(u64_at(at::COMMIT_INDEX)),
            },
            point,
        })
    }
}

/// What opening the Raft state files found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct StateLoad {
    /// The newest valid copy, if either is valid.
    pub record: Option<StateRecord>,
    /// Why each copy was not used, or `None` for a copy that was valid.
    /// A copy that was valid but older than the other is `None` too.
    pub rejected: [Option<StateError>; 2],
}

/// The operation a failed write of a Raft state file names; a failed sync
/// names another, so the two are told apart.
pub(crate) const WRITE_OP: &str = "write raft state";

/// The two Raft state files of a partition, written in turn.
#[derive(Debug)]
pub(crate) struct StateFiles<F> {
    files: [F; 2],
    partition: PartitionUid,
    block: usize,
    /// The sequence number of the newest copy written or read.
    sequence: u64,
    /// The copy the next write goes to: the one not holding the newest state.
    next: usize,
    /// Whether the files' directory is known to be synced since they were
    /// created.
    linked: bool,
}

impl<F: File> StateFiles<F> {
    /// Opens the two files in `dir`, creating those that are missing, and
    /// reads both. `block` is the size writes are aligned to.
    pub(crate) async fn open<S>(
        fs: &S,
        dir: &Path,
        partition: PartitionUid,
        block: usize,
    ) -> Result<(Self, StateLoad), StorageError>
    where
        S: Fs<File = F>,
    {
        let mut opened = Vec::with_capacity(2);
        let mut found = [None, None];
        let mut rejected = [None, None];
        let mut linked = true;
        for (copy, name) in STATE_FILE_NAMES.iter().enumerate() {
            let path = dir.join(name);
            let file = match fs.open(&path, OpenMode::Existing).await {
                Ok(file) => file,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    linked = false;
                    fs.open(&path, OpenMode::Create)
                        .await
                        .map_err(StorageError::io("create raft state"))?
                }
                Err(e) => return Err(StorageError::io("open raft state")(e)),
            };
            match read_record(&file, partition).await? {
                Ok(record) => found[copy] = Some(record),
                Err(e) => rejected[copy] = Some(e),
            }
            opened.push(file);
        }
        let newest = match found {
            [Some(a), Some(b)] if b.sequence > a.sequence => Some((1, b)),
            [Some(a), _] => Some((0, a)),
            [None, Some(b)] => Some((1, b)),
            [None, None] => None,
        };
        if let Some(refused) = refusal(found.iter().any(Option::is_some), &rejected) {
            return Err(StorageError::RaftState(refused));
        }
        let files: [F; 2] = opened
            .try_into()
            .unwrap_or_else(|_| unreachable!("two copies were opened"));
        let (sequence, next) = newest.map_or((0, 0), |(copy, record)| (record.sequence, 1 - copy));
        let load = StateLoad {
            record: newest.map(|(_, record)| record),
            rejected,
        };
        Ok((
            Self {
                files,
                partition,
                block,
                sequence,
                next,
                linked,
            },
            load,
        ))
    }

    /// Writes `state` and `point` over the older copy and syncs it, and the
    /// directory too the first time after the files were created.
    pub(crate) async fn write<S>(
        &mut self,
        fs: &S,
        dir: &Path,
        state: RaftState,
        point: Option<RecoveryPoint>,
        buffers: &WriteBuffers,
    ) -> Result<StateRecord, StorageError>
    where
        S: Fs<File = F>,
    {
        let record = StateRecord {
            sequence: self.sequence + 1,
            partition_uid: self.partition,
            state,
            point,
        };
        // A recovery point is taken on the append path, so its block is one
        // the shard's partitions share (architecture rule 4).
        let mut block = buffers.take_page();
        block.resize(STATE_FILE_LEN, 0);
        block[..STATE_RECORD_LEN].copy_from_slice(&record.encode());
        let file = &self.files[self.next];
        let (result, block) = write_all_at(file, block, 0, self.block).await;
        buffers.give_page(block);
        result.map_err(StorageError::io(WRITE_OP))?;
        file.sync_data()
            .await
            .map_err(StorageError::io("sync raft state"))?;
        if !self.linked {
            fs.sync_dir(dir)
                .await
                .map_err(StorageError::io("sync partition directory"))?;
            self.linked = true;
        }
        self.sequence = record.sequence;
        self.next = 1 - self.next;
        Ok(record)
    }
}

/// Reads the record at the start of a Raft state file.
/// Why the Raft state must not be used, if it must not.
///
/// A copy written by another format version or for another partition is
/// never passed over, even with the other copy valid: the newest state
/// could be in it. With no valid copy, only the state of a crash during the
/// very first write may start from the default: the copy written second is
/// then still empty. Any other loss of both copies is refused, because a
/// default state could vote twice in a term (PLAN 5.18).
fn refusal(any_valid: bool, rejected: &[Option<StateError>; 2]) -> Option<StateError> {
    if let Some(foreign) = rejected
        .iter()
        .flatten()
        .find(|e| matches!(e, StateError::Version(_) | StateError::Partition { .. }))
    {
        return Some(*foreign);
    }
    if any_valid || rejected.contains(&Some(StateError::Short { len: 0 })) {
        return None;
    }
    rejected.iter().flatten().next().copied()
}

async fn read_record<F: File>(
    file: &F,
    partition: PartitionUid,
) -> Result<Result<StateRecord, StateError>, StorageError> {
    let len = file
        .size()
        .await
        .map_err(StorageError::io("read raft state size"))?;
    if len < STATE_RECORD_LEN as u64 {
        return Ok(Err(StateError::Short { len }));
    }
    let mut bytes = Vec::with_capacity(STATE_RECORD_LEN);
    read_exact_at(file, &mut bytes, 0, STATE_RECORD_LEN)
        .await
        .map_err(StorageError::io("read raft state"))?;
    let block: &[u8; STATE_RECORD_LEN] = bytes
        .as_slice()
        .try_into()
        .unwrap_or_else(|_| unreachable!("exactly one record was read"));
    Ok(StateRecord::decode(block, partition))
}

#[cfg(test)]
mod tests {
    use deras_io::mem::{MemFs, block_on};
    use proptest::prelude::*;

    use super::*;

    const PARTITION: PartitionUid = PartitionUid::new(0x0080);

    fn point() -> RecoveryPoint {
        RecoveryPoint {
            base_offset: Offset::new(1 << 40),
            end: Position::new(0x0123_4567),
            next_offset: Offset::new((1 << 40) + 99),
            last_link: Link::new(0xdead_beef_cafe_f00d),
            last_term: Some(Term::new(7)),
            max_timestamp_ms: -5,
            offset_entries: 11,
            time_entries: 3,
            offset_crc: 0xaaaa_5555,
            time_crc: 0x1234_abcd,
            closed: true,
        }
    }

    fn record(sequence: u64) -> StateRecord {
        StateRecord {
            sequence,
            partition_uid: PARTITION,
            state: RaftState::new(Term::new(3), Some(NodeId::new(2)), Offset::new(42)),
            point: Some(point()),
        }
    }

    #[test]
    fn the_layout_is_the_documented_one() {
        let bytes = record(0x0102).encode();
        assert_eq!(&bytes[..4], b"DRRS");
        assert_eq!(bytes[4], 1);
        assert_eq!(bytes[5], 15, "a vote, a point, a last term, closed");
        assert_eq!(bytes[8..16], 0x0102_u64.to_le_bytes());
        assert_eq!(bytes[16..24], 3_u64.to_le_bytes());
        assert_eq!(bytes[24..32], 2_u64.to_le_bytes());
        assert_eq!(bytes[32..40], 42_u64.to_le_bytes());
        assert_eq!(bytes[40..56], PARTITION.to_le_bytes());
        assert_eq!(bytes[56..64], (1_u64 << 40).to_le_bytes());
        assert_eq!(bytes[64..68], 0x0123_4567_u32.to_le_bytes());
        assert_eq!(bytes[68..72], 11_u32.to_le_bytes());
        assert_eq!(bytes[72..76], 3_u32.to_le_bytes());
        assert_eq!(bytes[76..80], 0xaaaa_5555_u32.to_le_bytes());
        assert_eq!(bytes[80..84], 0x1234_abcd_u32.to_le_bytes());
        assert_eq!(bytes[96..104], 0xdead_beef_cafe_f00d_u64.to_le_bytes());
        assert_eq!(bytes[104..112], 7_u64.to_le_bytes());
        assert_eq!(bytes[112..120], (-5_i64).to_le_bytes());
        let crc = crc32c::crc32c(&bytes[..124]);
        assert_eq!(bytes[124..], crc.to_le_bytes());
    }

    #[test]
    fn a_record_without_vote_or_point_leaves_their_bytes_zero() {
        let bare = StateRecord {
            point: None,
            state: RaftState::default(),
            ..record(1)
        };
        let bytes = bare.encode();
        assert_eq!(bytes[5], 0);
        assert!(bytes[16..40].iter().all(|&b| b == 0));
        assert!(bytes[56..124].iter().all(|&b| b == 0));
        assert_eq!(StateRecord::decode(&bytes, PARTITION), Ok(bare));
    }

    #[test]
    fn each_check_names_its_failure() {
        let good = record(9).encode();
        let resealed = |mut bytes: [u8; STATE_RECORD_LEN]| {
            let crc = crc32c::crc32c(&bytes[..124]);
            bytes[124..].copy_from_slice(&crc.to_le_bytes());
            bytes
        };
        let mut bad = good;
        bad[0] = b'X';
        assert_eq!(StateRecord::decode(&bad, PARTITION), Err(StateError::Magic));
        let mut bad = good;
        bad[30] ^= 1;
        assert!(matches!(
            StateRecord::decode(&bad, PARTITION),
            Err(StateError::Checksum { .. })
        ));
        let mut bad = good;
        bad[4] = 2;
        assert_eq!(
            StateRecord::decode(&resealed(bad), PARTITION),
            Err(StateError::Version(2))
        );
        assert_eq!(
            StateRecord::decode(&good, PartitionUid::new(1)),
            Err(StateError::Partition {
                expected: PartitionUid::new(1),
                found: PARTITION
            })
        );
        for (at, value) in [(5, 8), (6, 1), (85, 1), (121, 1)] {
            let mut bad = good;
            bad[at] = value;
            assert_eq!(
                StateRecord::decode(&resealed(bad), PARTITION),
                Err(StateError::Reserved),
                "byte {at}"
            );
        }
        // A field its flag leaves out must be zero.
        let mut bare = StateRecord {
            point: None,
            ..record(1)
        }
        .encode();
        bare[60] = 1;
        assert_eq!(
            StateRecord::decode(&resealed(bare), PARTITION),
            Err(StateError::Reserved)
        );
    }

    #[test]
    fn a_flag_without_its_field_or_a_field_without_its_flag_is_refused() {
        let resealed = |mut bytes: [u8; STATE_RECORD_LEN]| {
            let crc = crc32c::crc32c(&bytes[..at::CRC]);
            bytes[at::CRC..].copy_from_slice(&crc.to_le_bytes());
            bytes
        };
        let bare = StateRecord {
            point: None,
            state: RaftState::default(),
            ..record(1)
        }
        .encode();
        let no_last_term = StateRecord {
            point: Some(RecoveryPoint {
                last_term: None,
                ..point()
            }),
            ..record(1)
        }
        .encode();
        assert!(StateRecord::decode(&no_last_term, PARTITION).is_ok());
        let cases: [(&str, [u8; STATE_RECORD_LEN], usize, u8); 4] = [
            ("closed without a point", bare, at::FLAGS, FLAG_CLOSED),
            (
                "a last term without a point",
                bare,
                at::FLAGS,
                FLAG_LAST_TERM,
            ),
            ("a vote without its flag", bare, at::VOTED_FOR, 1),
            (
                "a last term without its flag",
                no_last_term,
                at::LAST_TERM,
                1,
            ),
        ];
        for (case, mut bytes, at, value) in cases {
            bytes[at] |= value;
            assert_eq!(
                StateRecord::decode(&resealed(bytes), PARTITION),
                Err(StateError::Reserved),
                "{case}"
            );
        }
    }

    #[test]
    fn a_copy_exactly_one_record_long_is_read() {
        let fs = MemFs::new();
        let dir = Path::new("p");
        block_on(async {
            make_dir(&fs, dir).await;
            drop(StateFiles::open(&fs, dir, PARTITION, 512).await.unwrap());
            let path = dir.join(STATE_FILE_NAMES[0]);
            let file = fs.open(&path, OpenMode::Existing).await.unwrap();
            file.write_at(record(3).encode().to_vec(), 0)
                .await
                .0
                .unwrap();
            file.set_len(STATE_RECORD_LEN as u64).await.unwrap();
            file.sync_data().await.unwrap();
            let (_, load) = StateFiles::open(&fs, dir, PARTITION, 512).await.unwrap();
            assert_eq!(load.record, Some(record(3)));
        });
    }

    proptest! {
        #[test]
        fn records_read_back_as_written(
            sequence: u64, term: u64, vote: Option<u64>, commit: u64,
            point in proptest::option::of((
                any::<(u64, u32, u64, u64, Option<u64>, i64)>(),
                any::<(u32, u32, u32, u32, bool)>(),
            )),
        ) {
            let point = point.map(|((base, end, next, link, last_term, max), (o, t, oc, tc, closed))| {
                RecoveryPoint {
                    base_offset: Offset::new(base),
                    end: Position::new(end),
                    next_offset: Offset::new(next),
                    last_link: Link::new(link),
                    last_term: last_term.map(Term::new),
                    max_timestamp_ms: max,
                    offset_entries: o,
                    time_entries: t,
                    offset_crc: oc,
                    time_crc: tc,
                    closed,
                }
            });
            let record = StateRecord {
                sequence,
                partition_uid: PARTITION,
                state: RaftState::new(Term::new(term), vote.map(NodeId::new), Offset::new(commit)),
                point,
            };
            prop_assert_eq!(StateRecord::decode(&record.encode(), PARTITION), Ok(record));
        }

        #[test]
        fn any_bytes_decode_or_fail_without_panicking(bytes in proptest::array::uniform32(any::<u8>())) {
            let mut block = [0; STATE_RECORD_LEN];
            for (i, chunk) in block.chunks_mut(32).enumerate() {
                chunk.copy_from_slice(&bytes);
                chunk[0] ^= u8::try_from(i).unwrap();
            }
            let _ = StateRecord::decode(&block, PARTITION);
        }
    }

    /// Creates `dir` and makes it durable.
    async fn make_dir(fs: &MemFs, dir: &Path) {
        fs.create_dir(dir).await.unwrap();
        fs.sync_dir(Path::new("")).await.unwrap();
    }

    fn state(commit: u64) -> RaftState {
        RaftState::new(Term::ZERO, None, Offset::new(commit))
    }

    #[test]
    fn writes_alternate_and_the_newest_valid_copy_wins() {
        let fs = MemFs::new();
        let dir = Path::new("p");
        block_on(async {
            make_dir(&fs, dir).await;
            let (mut files, load) = StateFiles::open(&fs, dir, PARTITION, 512).await.unwrap();
            assert_eq!(load.record, None);
            assert!(matches!(
                load.rejected,
                [Some(StateError::Short { len: 0 }), Some(_)]
            ));
            for commit in 1..=3 {
                files
                    .write(&fs, dir, state(commit), None, &WriteBuffers::default())
                    .await
                    .unwrap();
            }
            // 1 and 3 went to copy 0, 2 to copy 1.
            let (_, load) = StateFiles::open(&fs, dir, PARTITION, 512).await.unwrap();
            assert_eq!(
                load.record.map(|r| (r.sequence, r.state)),
                Some((3, state(3)))
            );
            assert_eq!(load.rejected, [None, None]);

            // A torn write of copy 1 leaves copy 0's state.
            let (mut files, _) = StateFiles::open(&fs, dir, PARTITION, 512).await.unwrap();
            files
                .write(&fs, dir, state(4), None, &WriteBuffers::default())
                .await
                .unwrap();
            assert!(fs.faults().flip_bit(&dir.join("raft.state.1"), 20, 0));
            let (mut files, load) = StateFiles::open(&fs, dir, PARTITION, 512).await.unwrap();
            assert_eq!(load.record.map(|r| r.state), Some(state(3)));
            assert!(matches!(
                load.rejected,
                [None, Some(StateError::Checksum { .. })]
            ));
            // The next write replaces the damaged copy, not the good one.
            files
                .write(&fs, dir, state(5), None, &WriteBuffers::default())
                .await
                .unwrap();
            fs.crash();
            let (_, load) = StateFiles::open(&fs, dir, PARTITION, 512).await.unwrap();
            assert_eq!(
                load.record.map(|r| (r.sequence, r.state)),
                Some((4, state(5)))
            );
            assert_eq!(load.rejected, [None, None]);
        });
    }

    /// Replaces the first record of `copy` with `bytes`, as the disk holds it.
    async fn put_copy(fs: &MemFs, dir: &Path, copy: usize, bytes: &[u8]) {
        let file = fs
            .open(&dir.join(STATE_FILE_NAMES[copy]), OpenMode::Existing)
            .await
            .unwrap();
        let (result, _) = write_all_at(&file, bytes.to_vec(), 0, 512).await;
        result.unwrap();
        file.sync_data().await.unwrap();
    }

    fn refused(
        result: Result<(StateFiles<deras_io::mem::MemFile>, StateLoad), StorageError>,
    ) -> StateError {
        match result {
            Err(StorageError::RaftState(e)) => e,
            other => panic!("expected a refusal, got {other:?}"),
        }
    }

    #[test]
    fn both_copies_lost_after_a_write_is_refused_not_reset() {
        let fs = MemFs::new();
        let dir = Path::new("p");
        block_on(async {
            make_dir(&fs, dir).await;
            let (mut files, _) = StateFiles::open(&fs, dir, PARTITION, 512).await.unwrap();
            files
                .write(&fs, dir, state(1), None, &WriteBuffers::default())
                .await
                .unwrap();
            files
                .write(&fs, dir, state(2), None, &WriteBuffers::default())
                .await
                .unwrap();
            assert!(fs.faults().flip_bit(&dir.join("raft.state.0"), 20, 0));
            assert!(fs.faults().flip_bit(&dir.join("raft.state.1"), 30, 1));
            let e = refused(StateFiles::open(&fs, dir, PARTITION, 512).await);
            assert!(matches!(e, StateError::Checksum { .. }), "{e}");
        });
    }

    #[test]
    fn a_crash_in_the_first_write_starts_from_the_default() {
        let fs = MemFs::new();
        let dir = Path::new("p");
        block_on(async {
            make_dir(&fs, dir).await;
            let (_files, _) = StateFiles::open(&fs, dir, PARTITION, 512).await.unwrap();
            // Copy 0 holds half a record; copy 1 was never written.
            put_copy(&fs, dir, 0, &record(1).encode()[..64]).await;
            let (_, load) = StateFiles::open(&fs, dir, PARTITION, 512).await.unwrap();
            assert_eq!(load.record, None);
            assert_eq!(load.rejected[1], Some(StateError::Short { len: 0 }));
        });
    }

    #[test]
    fn a_copy_from_another_version_or_partition_is_refused() {
        let other_version = {
            let mut bytes = record(5).encode();
            bytes[at::VERSION] = STATE_VERSION + 1;
            let crc = crc32c::crc32c(&bytes[..124]);
            bytes[124..].copy_from_slice(&crc.to_le_bytes());
            bytes
        };
        let other_partition = StateRecord {
            partition_uid: PartitionUid::new(0x0081),
            ..record(5)
        }
        .encode();
        for (bytes, expected) in [
            (other_version, StateError::Version(STATE_VERSION + 1)),
            (
                other_partition,
                StateError::Partition {
                    expected: PARTITION,
                    found: PartitionUid::new(0x0081),
                },
            ),
        ] {
            let fs = MemFs::new();
            let dir = Path::new("p");
            block_on(async {
                make_dir(&fs, dir).await;
                let (mut files, _) = StateFiles::open(&fs, dir, PARTITION, 512).await.unwrap();
                files
                    .write(&fs, dir, state(1), None, &WriteBuffers::default())
                    .await
                    .unwrap();
                files
                    .write(&fs, dir, state(2), None, &WriteBuffers::default())
                    .await
                    .unwrap();
                // Copy 0 holds a valid state, so the refusal is not for
                // want of one.
                put_copy(&fs, dir, 1, &bytes).await;
                assert_eq!(
                    refused(StateFiles::open(&fs, dir, PARTITION, 512).await),
                    expected
                );
            });
        }
    }

    #[test]
    fn new_files_are_synced_into_their_directory() {
        let fs = MemFs::new();
        let dir = Path::new("p");
        block_on(async {
            make_dir(&fs, dir).await;
            let (mut files, _) = StateFiles::open(&fs, dir, PARTITION, 512).await.unwrap();
            files
                .write(&fs, dir, state(1), None, &WriteBuffers::default())
                .await
                .unwrap();
            assert_eq!(fs.stats().dir_syncs, 2, "the directory and its files");
            files
                .write(&fs, dir, state(2), None, &WriteBuffers::default())
                .await
                .unwrap();
            assert_eq!(fs.stats().dir_syncs, 2, "only the first write syncs it");
            fs.crash();
            let (_, load) = StateFiles::open(&fs, dir, PARTITION, 512).await.unwrap();
            assert_eq!(load.record.map(|r| r.state), Some(state(2)));
        });
    }

    #[test]
    fn a_failed_sync_leaves_the_last_durable_state() {
        let fs = MemFs::new();
        let dir = Path::new("p");
        block_on(async {
            make_dir(&fs, dir).await;
            let (mut files, _) = StateFiles::open(&fs, dir, PARTITION, 512).await.unwrap();
            files
                .write(&fs, dir, state(1), None, &WriteBuffers::default())
                .await
                .unwrap();
            fs.faults().fail_next_sync(std::io::ErrorKind::Other);
            assert!(
                files
                    .write(&fs, dir, state(2), None, &WriteBuffers::default())
                    .await
                    .is_err()
            );
            fs.crash();
            let (_, load) = StateFiles::open(&fs, dir, PARTITION, 512).await.unwrap();
            assert_eq!(load.record.map(|r| r.state), Some(state(1)));
        });
    }
}
