// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use tokio::sync::Semaphore;
use tokio::time::timeout;

use super::*;

/// A lane without the task that empties it, and the producer's buffer.
fn lane() -> (Lane, Arc<Semaphore>) {
    let lane = Lane {
        index: 7,
        partition: PartitionUid::new(1),
        stream: StreamUid::new(2),
        pile: Mutex::default(),
        changed: Notify::new(),
    };
    (lane, Arc::new(Semaphore::new(9)))
}

/// Adds a message of ten bytes to `lane`, and says how many batches are
/// full, how many records wait in the one being filled, and whether the
/// task is told.
async fn append((lane, buffer): &(Lane, Arc<Semaphore>), limit: BatchLimit) -> (usize, u32, bool) {
    let reports = Arc::new(Reports {
        on_error: None,
        unseen: Mutex::default(),
        metrics: Metrics::default(),
    });
    let room = Arc::clone(buffer).try_acquire_owned().unwrap();
    let message = Message::new("ten bytes!");
    let headers = Outbound::new("s", &[], &[]);
    let _delivery = lane
        .append(&message, headers, 5, room, limit, &reports)
        .unwrap();
    let told = timeout(Duration::ZERO, lane.changed.notified()).await;
    let pile = lock(&lane.pile);
    let filling = pile.open.as_ref();
    let filling = filling.map_or(0, |open| open.builder.record_count());
    (pile.sealed.len(), filling, told.is_ok())
}

#[tokio::test]
async fn a_batch_is_sealed_when_it_is_full() {
    let limit = |bytes, records| BatchLimit { bytes, records };
    let len = |records: usize| {
        let mut builder = BatchBuilder::new();
        let message = Message::new("ten bytes!");
        let record = NewRecord {
            timestamp_ms: 5,
            key: None,
            value: message.value.as_deref(),
        };
        for _ in 0..records {
            builder.push(&record, Outbound::new("s", &[], &[])).unwrap();
        }
        builder.batch_len()
    };
    // As many records as the bytes hold exactly are one batch.
    let first = lane();
    assert_eq!(append(&first, limit(len(3), 9)).await, (0, 1, true));
    assert_eq!(append(&first, limit(len(3), 9)).await, (0, 2, false));
    assert_eq!(append(&first, limit(len(3), 9)).await, (1, 0, true));
    // A byte less, and the third starts another.
    let second = lane();
    let less = limit(len(3) - 1, 9);
    assert_eq!(append(&second, less).await, (0, 1, true));
    assert_eq!(append(&second, less).await, (0, 2, false));
    assert_eq!(append(&second, less).await, (1, 1, true));
    // So does a batch with as many records as fit in one.
    let third = lane();
    let few = limit(usize::MAX, 2);
    assert_eq!(append(&third, few).await, (0, 1, true));
    assert_eq!(append(&third, few).await, (1, 0, true));
    assert!(format!("{:?}", third.0).contains("index: 7"));
}
