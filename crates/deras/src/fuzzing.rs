// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Checks of what a client makes of the bytes a server sends, for the
//! `client` fuzz target and for the tests here, which run the same checks on
//! every pull request without nightly Rust.
//!
//! - Nothing panics, whatever arrives.
//! - The frames do not depend on how the bytes were cut into reads, and
//!   after a violation there are none.
//! - Every part of a record that is read lies inside the batch it came in.

use bytes::Bytes;
use deras_proto::PartitionUid;
use deras_proto::api::{
    AlterStreamResponse, AlterSubscriptionResponse, CommitResponse, ConsumePush, ConsumeResponse,
    CreateStreamResponse, CreateSubscriptionResponse, DeleteSubscriptionResponse,
    DescribeStreamResponse, GroupHeartbeatResponse, HelloResponse, InitProducerIdResponse,
    JoinGroupPush, JoinGroupResponse, ProduceResponse, PurgeSubscriptionResponse,
    SeekSubscriptionResponse, SettleResponse, SubscribePush, SubscribeResponse,
};
use deras_proto::batch::{self, Decoded, Limits, MIN_BATCH_LEN};
use deras_proto::frame::PREAMBLE;

use crate::consumer::{Place, records_in};
use crate::wire::{self, Inbound, Incoming};
use crate::{DeadLetter, Record, admin, cluster, purge, queue, subscription, trace};

/// The partition whose batches are read.
pub(crate) const PARTITION: PartitionUid = PartitionUid::new(1);

/// Feeds `data` to a client as what a server sends. The first byte says
/// whether the preamble is sent for it, and how the rest is cut into reads.
pub fn client(data: &[u8]) {
    let Some((&how, rest)) = data.split_first() else {
        return;
    };
    let mut sent = Vec::new();
    if how & 1 == 0 {
        sent.extend_from_slice(&PREAMBLE);
    }
    sent.extend_from_slice(rest);
    let whole = receive(&sent, sent.len().max(1));
    let cut = receive(&sent, 1 + usize::from(how >> 1));
    // Which of two violations is named may depend on what was there to read.
    assert_eq!(
        whole.1.is_some(),
        cut.1.is_some(),
        "whether the connection ends depends on the reads"
    );
    assert_eq!(whole.0.len(), cut.0.len());
    for (a, b) in whole.0.iter().zip(&cut.0) {
        assert_eq!((&a.header, &a.meta, &a.data), (&b.header, &b.meta, &b.data));
        answers(&a.meta);
        for record in records(&a.data) {
            touch(&record);
        }
        for record in handed_out(&a.meta, &a.data) {
            touch(&record);
        }
    }
}

/// The frames a connection finds in `sent`, read `cut` bytes at a time, and
/// why it closed, if it did.
fn receive(sent: &[u8], cut: usize) -> (Vec<Incoming>, Option<String>) {
    let mut inbound = Inbound::new();
    let mut frames = Vec::new();
    for read in sent.chunks(cut) {
        inbound.buffer().extend_from_slice(read);
        loop {
            match inbound.next() {
                Ok(Some(frame)) => frames.push(frame),
                Ok(None) => break,
                Err(why) => return (frames, Some(why)),
            }
        }
    }
    (frames, None)
}

/// Reads a frame's fields as every answer the client may expect.
fn answers(meta: &[u8]) {
    let _hello = wire::response::<HelloResponse>(meta);
    let _metadata = cluster::read_metadata(meta);
    let _page = admin::read_page(meta);
    let _produced = wire::response::<ProduceResponse>(meta);
    let _identity = wire::response::<InitProducerIdResponse>(meta);
    let _made = wire::response::<CreateStreamResponse>(meta);
    let _changed = wire::response::<AlterStreamResponse>(meta);
    if let Ok(Ok(described)) = wire::response::<DescribeStreamResponse>(meta) {
        let _stream = admin::read_stream(&described.status, described.stream.as_ref());
    }
    let _subscribed = wire::response::<SubscribeResponse>(meta);
    let _pushed = wire::push::<SubscribePush>(meta);
    if let Ok(Ok(made)) = wire::response::<CreateSubscriptionResponse<'_>>(meta) {
        let _read = subscription::read_subscription(&made.status, made.subscription.as_ref());
    }
    if let Ok(Ok(changed)) = wire::response::<AlterSubscriptionResponse<'_>>(meta) {
        let _read = subscription::read_subscription(&changed.status, changed.subscription.as_ref());
    }
    let _described = subscription::read_described(meta);
    let _listed = subscription::read_list(meta);
    let _purged = wire::response::<PurgeSubscriptionResponse<'_>>(meta);
    let _erased = purge::read(meta, 0);
    let _deleted = wire::response::<DeleteSubscriptionResponse<'_>>(meta);
    let _attached = wire::response::<ConsumeResponse<'_>>(meta);
    let _joined = wire::response::<JoinGroupResponse<'_>>(meta);
    if let Ok(assigned) = wire::push::<JoinGroupPush<'_>>(meta) {
        let _owned = assigned.partitions.iter().count();
    }
    let _heard = wire::response::<GroupHeartbeatResponse<'_>>(meta);
    let _committed = wire::response::<CommitResponse<'_>>(meta);
    let _sought = wire::response::<SeekSubscriptionResponse<'_>>(meta);
    if let Ok(Ok(settled)) = wire::response::<SettleResponse<'_>>(meta) {
        let _lost = settled.lost.iter().count();
    }
}

/// The messages a push hands to a consumer of a queue, if it is one: those
/// it lists, in their order.
fn handed_out(meta: &[u8], data: &Bytes) -> Vec<Record> {
    let Ok(push) = wire::push::<ConsumePush<'_>>(meta) else {
        return Vec::new();
    };
    let Ok(messages) = queue::unpack(&push, data, 0) else {
        return Vec::new();
    };
    messages
        .into_iter()
        .map(|(record, delivery)| {
            let past = record
                .offset()
                .get()
                .checked_sub(delivery.base_offset.get());
            assert!(past.is_some_and(|past| past < delivery.count.into()));
            record
        })
        .collect()
}

/// The records of the batches in `data`, up to the first that is not valid.
fn records(data: &Bytes) -> Vec<Record> {
    let mut rest = data.clone();
    let mut records = Vec::new();
    while let Ok(Decoded::Batch(view, len)) = batch::decode(&rest, PARTITION, &Limits::DEFAULT) {
        let raw = rest.slice(MIN_BATCH_LEN..len);
        let place = Place {
            partition: 0,
            base_offset: view.base_offset(),
            base_timestamp: view.base_timestamp(),
            append_time: None,
            from: view.base_offset(),
        };
        let packed = view.packed();
        let read = records_in(packed, &raw, &place, &mut |record| records.push(record));
        let _ = rest.split_to(len);
        if read.is_err() {
            break;
        }
    }
    records
}

/// Reads all there is of a record.
fn touch(record: &Record) {
    let mut len = record.subject().len() + record.value().len();
    len += record.key().map_or(0, <[u8]>::len);
    for (name, value) in record.headers() {
        len += name.len() + value.len();
    }
    // A part outside the batch reads as empty, so the clone is as long.
    assert_eq!(record, &record.clone());
    if let Some(letter) = DeadLetter::read(record) {
        let _original = letter.message();
    }
    let _context = trace::context_of(record);
    let _text = format!("{record:?} {len} {:?}", record.timestamp());
}

#[cfg(test)]
mod tests {
    use deras_proto::Offset;
    use deras_proto::api::{Delivery, List};
    use deras_proto::batch::{
        BatchBuilder, BatchEncoder, Compression, Header, NewRecord, Seal, reserved,
    };
    use deras_proto::frame::{self, Flags, RequestId};
    use proptest::prelude::*;

    use super::*;

    /// A batch of `records` records, as a server stores it.
    fn stored(records: u8, compression: Compression) -> Vec<u8> {
        let mut builder = BatchBuilder::new();
        for i in 0..records {
            let value = [i; 40];
            let record = NewRecord {
                timestamp_ms: i64::from(i),
                key: Some(b"key"),
                value: Some(&value),
            };
            let headers =
                [(reserved::SUBJECT, "orders"), (b"trace", "1")].map(|(key, value)| Header {
                    key,
                    value: Some(value.as_bytes()),
                });
            builder.push(&record, headers.into_iter()).unwrap();
        }
        let seal = Seal {
            partition_uid: PARTITION,
            compression,
            producer: None,
        };
        builder.finish(&seal, &mut BatchEncoder::new()).unwrap()
    }

    /// What a server sends: a push with `batches`, after the byte that says
    /// how to feed it.
    fn pushed(how: u8, batches: &[Vec<u8>]) -> Vec<u8> {
        let count = u32::try_from(batches.len()).unwrap();
        let push = SubscribePush::new(PARTITION, count, Offset::new(9));
        let data = batches.concat();
        let mut sent = vec![how];
        frame::encode(
            &mut sent,
            RequestId::new(3),
            Flags::EMPTY,
            0,
            &push,
            data.len(),
        )
        .unwrap();
        sent.extend(data);
        sent
    }

    /// As much for a consumer of a queue: a push of these messages, listed
    /// as `(offset, count)`.
    fn handed(how: u8, batches: &[Vec<u8>], listed: &[(u64, u32)]) -> Vec<u8> {
        let deliveries: Vec<_> = listed
            .iter()
            .map(|&(offset, count)| Delivery::new(Offset::new(offset), count, 2, 1))
            .collect();
        let count = u32::try_from(batches.len()).unwrap();
        let push = ConsumePush::new(PARTITION, count, 30_000, 0, List::new(&deliveries));
        let data = batches.concat();
        let mut sent = vec![how];
        let request = RequestId::new(3);
        frame::encode(&mut sent, request, Flags::EMPTY, 0, &push, data.len()).unwrap();
        sent.extend(data);
        sent
    }

    #[test]
    fn messages_are_handed_out_as_they_are_listed() {
        let read = |listed: &[(u64, u32)]| {
            let sent = handed(1, &[stored(3, Compression::None)], listed);
            let (frames, _) = receive(&[&PREAMBLE[..], &sent[1..]].concat(), 64);
            handed_out(&frames[0].meta, &frames[0].data).len()
        };
        assert_eq!(read(&[(0, 3)]), 3);
        assert_eq!(read(&[(0, 1), (1, 2)]), 3);
        // More, fewer, and others than it says.
        for wrong in [&[(0, 4)][..], &[(0, 2)], &[(1, 3)], &[]] {
            assert_eq!(read(wrong), 0, "{wrong:?}");
        }
    }

    #[test]
    fn records_of_every_batch_are_read() {
        let batches = [stored(3, Compression::None), stored(2, Compression::Lz4)];
        let found = records(&Bytes::from(batches.concat()));
        let values: Vec<u8> = found.iter().map(|r| r.value()[0]).collect();
        assert_eq!(values, [0, 1, 2, 0, 1]);
        assert!(found.iter().all(|r| r.subject() == "orders"));
    }

    #[test]
    fn what_a_server_sends_passes() {
        for how in [0, 1, 6, 255] {
            client(&pushed(
                how,
                &[stored(3, Compression::None), stored(2, Compression::Zstd)],
            ));
        }
        client(&[]);
    }

    proptest! {
        #[test]
        fn nothing_a_server_sends_breaks_the_client(data in prop::collection::vec(any::<u8>(), 0..512)) {
            client(&data);
        }

        #[test]
        fn damage_does_not_break_the_client(
            how in any::<u8>(),
            lz4 in any::<bool>(),
            damage in prop::collection::vec((any::<prop::sample::Index>(), any::<u8>()), 0..4),
        ) {
            let compression = if lz4 { Compression::Lz4 } else { Compression::None };
            let mut sent = pushed(how & !1, &[stored(3, compression)]);
            for (at, byte) in damage {
                let at = 1 + at.index(sent.len() - 1);
                sent[at] = byte;
            }
            client(&sent);
        }

        #[test]
        fn damage_does_not_break_a_consumer_of_a_queue(
            how in any::<u8>(),
            damage in prop::collection::vec((any::<prop::sample::Index>(), any::<u8>()), 0..4),
        ) {
            let batches = [stored(3, Compression::None)];
            let mut sent = handed(how & !1, &batches, &[(0, 1), (1, 2)]);
            for (at, byte) in damage {
                let at = 1 + at.index(sent.len() - 1);
                sent[at] = byte;
            }
            client(&sent);
        }
    }
}
