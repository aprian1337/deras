// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The partition log and its segment files: appending batches, sparse
//! offset and time indexes, sealing, and opening sealed segments (ADR 0006),
//! and over them the [`PartitionLog`] with group commit, fsync policies,
//! segment rolling, a per-shard [`TailCache`] for the newest batches and
//! [`SegmentCache`] for older ones, crash recovery, and [`Retention`] by
//! time and size under an [`IoBudget`] (PLAN 4.1, 5.4).
//!
//! A segment is a log file of batches behind a 4 KiB header, with two sparse
//! index files beside it. Sealing ends the log with a 64-byte trailer that
//! records where its batches end, so a sealed log cut short is detected
//! (ADR 0008). Files are named by the segment's base offset:
//! `00000000000000000000.log`, `.idx` and `.tix`. Each segment's header
//! carries the link of the batch before it, so segments chain like batches.
//!
//! The format, the index and the append checks are pure code. The segments
//! themselves run on the positional file traits of [`deras_io`], so the
//! simulator drives them on in-memory files and the server on `io_uring`
//! (ADR 0002). Nothing here reads a clock: the caller passes creation times.
//!
//! Beside the segments, `raft.state.0` and `raft.state.1` hold Raft's
//! durable state and a recovery point: where the synced batches of the
//! newest segment end, and how much of its index files is synced. The log
//! takes a point every `checkpoint_bytes` of synced batches, at each roll,
//! and when it closes, writing the two copies in turn so a torn write leaves
//! the other ([`StateRecord`]).
//!
//! After a crash, [`PartitionLog::open`] trusts what lies before the point
//! and checks only the batches after it, cutting off a write the crash tore,
//! so the log holds a prefix of what was appended and, under the default
//! `per-batch` fsync policy, every batch a commit acknowledged. A start
//! reads the tail past the point, not the whole segment, and after a clean
//! close no batch at all. A log shorter than its point is reported as
//! corrupt; a batch before the point that fails a check is recorded as
//! damage, which reads refuse with [`StorageError::Damaged`]. Neither is
//! ever cut.
//!
//! Beside the partitions, [`MetaLog`] keeps the node's metadata: which
//! streams exist and which are being deleted. It holds every record in two
//! copies, so a sector that goes bad in one is read from the other, and a
//! record lost in both stops recovery instead of being taken for the end of
//! the log (ADR 0009).
//!
//! ```
//! use std::path::Path;
//!
//! use deras_io::mem::{MemFs, block_on};
//! use deras_proto::batch::{Attributes, BatchEncoder, BatchInfo, Link, Record};
//! use deras_proto::{Offset, PartitionUid, Term};
//! use deras_storage::{ActiveSegment, SegmentConfig, SegmentHeader, StorageError};
//!
//! let partition = PartitionUid::new(7);
//! let fs = MemFs::new();
//! block_on(async {
//!     let header = SegmentHeader::new(partition, Offset::ZERO, Link::genesis(partition), 0);
//!     let config = SegmentConfig::default();
//!     let mut segment = ActiveSegment::create(&fs, Path::new(""), header, config).await?;
//!
//!     let info = BatchInfo {
//!         base_offset: Offset::ZERO,
//!         term: Term::ZERO,
//!         prev_link: segment.last_link(),
//!         partition_uid: partition,
//!         attributes: Attributes::default(),
//!         last_offset_delta: 0,
//!         base_timestamp: 1_000,
//!         max_timestamp: 1_000,
//!         producer_id: -1,
//!         producer_epoch: -1,
//!         base_sequence: -1,
//!     };
//!     let record = Record {
//!         attributes: 0,
//!         timestamp_delta: 0,
//!         offset_delta: 0,
//!         key: None,
//!         value: Some(b"hello"),
//!         headers: &[],
//!     };
//!     let mut batch = Vec::new();
//!     BatchEncoder::new()
//!         .encode(&info, &[record], &mut batch)
//!         .expect("a valid batch");
//!
//!     segment.append(&batch).await?;
//!     segment.flush().await?;
//!     let found = segment.find_offset(Offset::ZERO).await?;
//!     assert_eq!(found.map(|batch| batch.base_offset), Some(Offset::ZERO));
//!     Ok::<_, StorageError>(())
//! })?;
//! # Ok::<_, StorageError>(())
//! ```

mod cache;
mod commit;
mod config;
mod cut_file;
mod error;
mod header;
mod index;
mod io;
mod log;
mod meta;
mod partition;
mod policy;
mod producer;
mod raft_state;
mod retention;
mod scan;
mod seal;
mod segment;
mod segment_cache;
mod shutdown;
mod space;
mod stage;
mod state;
mod write_buffers;

pub use cache::{CacheSlot, CacheStats, TailCache};
pub use commit::PendingAppends;
pub use config::{ConfigError, MAX_SEGMENT_END, SegmentConfig};
pub use cut_file::{CUT_FILE, CutFileError, read_cut, write_cut};
pub use error::{AppendError, Corruption, Damage, Position, StorageError};
pub use header::{
    FORMAT_VERSION, FileKind, HeaderError, SEGMENT_HEADER_LEN, SEGMENT_MAGIC, SegmentHeader,
    file_name, parse_file_name,
};
pub use index::{
    OFFSET_ENTRY_LEN, OFFSET_INDEX_MAGIC, TIME_ENTRY_LEN, TIME_INDEX_MAGIC, TRAILER_LEN,
};
pub use log::{LogRead, LogStats, PartitionLog, Recovery, Scrubbed};
pub use meta::{
    MAX_META_FILE_BYTES, MAX_META_RECORD_BYTES, META_FILES, META_FORMAT_VERSION, META_HEADER_LEN,
    META_MAGIC, META_RECORD_HEADER_LEN, META_RECORD_MAGIC, MetaCorruption, MetaError, MetaLog,
    Replay,
};
pub use partition::{
    Partition, PartitionConfig, PartitionError, PartitionRecovery, PartitionStats, Produced,
    snapshot_dir,
};
pub use policy::{FsyncPolicy, LogConfig, ParsePolicyError};
pub use producer::{
    BATCHES_PER_PRODUCER, MAX_PRODUCERS_LIMIT, ProducerConfig, ProducerConfigError, ProducerEntry,
    ProducerError, ProducerState, ProducerStats, Verdict, WrittenBatch,
    snapshot::{ProducerSnapshot, SnapshotError},
};
pub use raft_state::{
    RaftState, RecoveryPoint, STATE_FILE_LEN, STATE_FILE_NAMES, STATE_MAGIC, STATE_RECORD_LEN,
    STATE_VERSION, StateError, StateLoad, StateRecord,
};
pub use retention::{
    IoBudget, RemovedSegment, Retained, Retention, RetentionReason, Roll, SEGMENT_DELETE_OPS,
};
pub use scan::ReadBatches;
pub use seal::{SEAL_LEN, SEAL_MAGIC, SealError, SealTrailer};
pub use segment::{ActiveSegment, BatchLocation, Recovered, SealedSegment, Synced};
pub use segment_cache::{
    ColdBlocks, ColdRead, Landed, SegmentCache, SegmentCacheConfig, SegmentCacheStats,
};
pub use shutdown::{CLEAN_SHUTDOWN_FILE, mark_clean_shutdown, take_clean_shutdown};
pub use space::{
    DiskFull, FullCause, MAX_RESERVE_PERCENT, SpaceConfig, SpaceEvent, SpaceGauges, SpaceGuard,
    SpaceStats,
};
pub use state::Appended;
