// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The protocol error each storage and partition error is answered with
//! (ADR 0007): what the client can do about it, and a message that says
//! what happened without any payload data.

use deras_proto::error::ErrorCode;
use deras_storage::{AppendError, PartitionError, StorageError};

use super::data::Failure;

/// How long a producer waits before it retries on a full disk.
pub(super) const DISK_FULL_RETRY_MS: u32 = 1000;

/// The answer to a storage error.
#[must_use]
pub fn storage_failure(error: &StorageError) -> Failure {
    match error {
        StorageError::Append(AppendError::Batch(batch)) => {
            Failure::new(batch_code(batch), format!("the batch is refused: {batch}"))
        }
        StorageError::Append(append) => Failure::new(
            ErrorCode::INVALID_BATCH,
            format!("the batch is refused: {append}"),
        ),
        StorageError::OffsetOutOfRange { .. } => {
            Failure::new(ErrorCode::OFFSET_OUT_OF_RANGE, error.to_string())
        }
        StorageError::Damaged(damage) => Failure::new(
            ErrorCode::DATA_DAMAGED,
            format!("{damage}; read on from offset {}", damage.resume),
        ),
        StorageError::DiskFull { .. } => Failure::new(
            ErrorCode::STORAGE_FULL,
            format!("{error}; retry once retention frees space"),
        )
        .retry_after(DISK_FULL_RETRY_MS),
        StorageError::Poisoned
        | StorageError::Io { .. }
        | StorageError::Corrupt { .. }
        | StorageError::RaftState(_)
        | StorageError::Config(_)
        | StorageError::OutOfRange { .. } => Failure::new(
            ErrorCode::STORAGE_ERROR,
            format!(
                "the partition hit a storage error and serves nothing until the node restarts: {error}"
            ),
        ),
        _ => Failure::new(
            ErrorCode::STORAGE_ERROR,
            format!("the partition hit a storage error: {error}"),
        ),
    }
}

/// The answer to a partition error.
#[must_use]
pub fn partition_failure(error: &PartitionError) -> Failure {
    match error {
        PartitionError::Storage(storage) => storage_failure(storage),
        PartitionError::Producer(producer) => {
            let failure = Failure::new(producer.code(), producer.to_string());
            if producer.code() == ErrorCode::TOO_MANY_PRODUCERS {
                failure.retry_after(DISK_FULL_RETRY_MS)
            } else {
                failure
            }
        }
        _ => Failure::new(ErrorCode::UNKNOWN_SERVER_ERROR, error.to_string()),
    }
}

/// A damaged batch is retried, since the damage happened in transit; any
/// other refusal is the producer's to fix.
fn batch_code(error: &deras_proto::batch::BatchError) -> ErrorCode {
    use deras_proto::batch::BatchError;
    match error {
        BatchError::HeaderChecksum { .. } | BatchError::BodyChecksum { .. } => {
            ErrorCode::CORRUPT_BATCH
        }
        BatchError::TooLong { .. } => ErrorCode::BATCH_TOO_LARGE,
        _ => ErrorCode::INVALID_BATCH,
    }
}

#[cfg(test)]
mod tests {
    use std::io;

    use deras_proto::Offset;
    use deras_proto::api::{ProducerEpoch, ProducerId};
    use deras_proto::batch::BatchError;
    use deras_storage::ProducerError;

    use super::*;

    fn batch(error: BatchError) -> Failure {
        storage_failure(&StorageError::Append(AppendError::Batch(error)))
    }

    #[test]
    fn a_refused_batch_says_whether_a_retry_can_help() {
        let torn = batch(BatchError::HeaderChecksum {
            stored: 1,
            computed: 2,
        });
        assert_eq!(torn.code, ErrorCode::CORRUPT_BATCH, "damaged in transit");
        let long = batch(BatchError::TooLong { length: 9, max: 8 });
        assert_eq!(long.code, ErrorCode::BATCH_TOO_LARGE);
        assert_eq!(batch(BatchError::BadMagic).code, ErrorCode::INVALID_BATCH);
        let cut = storage_failure(&StorageError::Append(AppendError::NotOneBatch {
            len: 10,
            batch_len: 64,
        }));
        assert_eq!(cut.code, ErrorCode::INVALID_BATCH);
        assert!(cut.message.starts_with("the batch is refused"));
        assert!(long.message.starts_with("the batch is refused"));
    }

    #[test]
    fn a_storage_error_names_what_the_client_can_do() {
        let out = storage_failure(&StorageError::OffsetOutOfRange {
            offset: Offset::new(9),
            start: Offset::ZERO,
            end: Offset::new(3),
        });
        assert_eq!(out.code, ErrorCode::OFFSET_OUT_OF_RANGE);
        assert_eq!(out.retry_after_ms, None);
        for fatal in [
            StorageError::Poisoned,
            StorageError::Io {
                op: "sync",
                source: io::Error::other("lost"),
            },
        ] {
            let failure = storage_failure(&fatal);
            assert_eq!(failure.code, ErrorCode::STORAGE_ERROR);
            assert!(
                failure.message.contains("until the node restarts"),
                "{}",
                failure.message
            );
        }
    }

    #[test]
    fn only_a_full_producer_table_is_retried() {
        let storage = partition_failure(&PartitionError::Storage(StorageError::Poisoned));
        assert_eq!(storage, storage_failure(&StorageError::Poisoned));
        let full = partition_failure(&PartitionError::Producer(ProducerError::Full { max: 4 }));
        assert_eq!(full.code, ErrorCode::TOO_MANY_PRODUCERS);
        assert_eq!(full.retry_after_ms, Some(DISK_FULL_RETRY_MS));
        let fenced = partition_failure(&PartitionError::Producer(ProducerError::Fenced {
            producer: ProducerId::new(1).unwrap(),
            found: ProducerEpoch::new(1).unwrap(),
            current: ProducerEpoch::new(2).unwrap(),
        }));
        assert_eq!(fenced.code, ErrorCode::PRODUCER_FENCED);
        assert_eq!(fenced.retry_after_ms, None);
    }
}
