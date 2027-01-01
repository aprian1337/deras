// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use proptest::collection::vec;
use proptest::option;
use proptest::prelude::*;

use super::*;
use crate::api::tests::{credits, encoded, round_trip, status, status_spec, text};
use crate::api::{Message as _, MessageError, SubscribeRequest};

#[test]
fn a_member_is_told_its_partitions_with_their_epochs() {
    let partitions = [OwnedPartition::new(3, 7)];
    let push = JoinGroupPush::new(2, List::new(&partitions));
    let meta = encoded(&push);
    let number = |n: u8, len| (0..len).map(move |at| if at == 0 { n } else { 0 });
    // The assignment, a count, and an index and an epoch.
    let expected = number(2, 8)
        .chain([1])
        .chain(number(3, 4))
        .chain(number(7, 8));
    let expected: Vec<u8> = expected.collect();
    assert_eq!(meta[..expected.len()], expected);
}

#[test]
fn a_seek_goes_where_a_subscribe_can_begin() {
    let seek = SeekSubscriptionRequest::new(
        PartitionUid::new(1),
        SubscriptionUid::new(2),
        Position::Latest,
        true,
    );
    let mut meta = encoded(&seek);
    let at = 32;
    assert_eq!(meta[at], 3, "the position");
    assert_eq!(meta[at + 1..], [1, 0], "a dry run, and no tagged fields");
    for (at, field) in [
        (at, "SeekSubscriptionRequest.to"),
        (at + 1, "SeekSubscriptionRequest.dry_run"),
    ] {
        let before = std::mem::replace(&mut meta[at], 9);
        assert_eq!(
            SeekSubscriptionRequest::decode(&meta),
            Err(MessageError::OutOfRange { field, value: 9 })
        );
        meta[at] = before;
    }
}

fn owned() -> impl Strategy<Value = Vec<OwnedPartition>> {
    vec(
        (any::<u32>(), any::<u64>()).prop_map(|(index, epoch)| OwnedPartition::new(index, epoch)),
        0..4,
    )
}

proptest! {
    #[test]
    fn the_messages_of_a_member_round_trip(
        status_spec in status_spec(),
        ids in any::<(u128, u128, u128)>(),
        instance in option::of(text()),
        holds in owned(),
        assignment in any::<u64>(),
        session_timeout_ms in any::<u32>(),
        leaves in any::<bool>(),
    ) {
        let (partition, group, member) =
            (PartitionUid::new(ids.0), SubscriptionUid::new(ids.1), MemberId::new(ids.2));
        let holds = List::new(&holds);
        let mut meta = Vec::new();
        round_trip(
            JoinGroupRequest::new(partition, group, member, instance.as_deref(), holds),
            &mut meta,
        );
        let mut meta = Vec::new();
        round_trip(JoinGroupResponse::new(status(&status_spec), session_timeout_ms), &mut meta);
        let mut meta = Vec::new();
        round_trip(JoinGroupPush::new(assignment, holds), &mut meta);
        let mut meta = Vec::new();
        round_trip(
            GroupHeartbeatRequest::new(partition, group, member, assignment, holds, leaves),
            &mut meta,
        );
        let mut meta = Vec::new();
        round_trip(GroupHeartbeatResponse::new(status(&status_spec)), &mut meta);
    }

    #[test]
    fn the_messages_of_a_partition_round_trip(
        status_spec in status_spec(),
        ids in any::<(u128, u128)>(),
        (epoch, offset) in any::<(u64, u64)>(),
        capacity in credits(),
    ) {
        let (partition, group) = (PartitionUid::new(ids.0), SubscriptionUid::new(ids.1));
        let offset = Offset::new(offset);
        let mut meta = Vec::new();
        round_trip(CommitRequest::new(partition, group, epoch, offset), &mut meta);
        let mut meta = Vec::new();
        round_trip(CommitResponse::new(status(&status_spec), offset), &mut meta);
        for to in [Position::Earliest, Position::Latest, Position::Offset(offset), Position::Timestamp(-1)] {
            let mut meta = Vec::new();
            let request = SeekSubscriptionRequest::new(partition, group, to, epoch % 2 == 0);
            round_trip(request, &mut meta);
        }
        let mut meta = Vec::new();
        let before = Offset::new(epoch);
        let response = SeekSubscriptionResponse::new(status(&status_spec), before, offset);
        round_trip(response, &mut meta);
        let mut meta = Vec::new();
        let read = Some(GroupRead::new(group, epoch));
        round_trip(
            SubscribeRequest::new(partition, Position::Latest, None, capacity, read),
            &mut meta,
        );
    }
}
