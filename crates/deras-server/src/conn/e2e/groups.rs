// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Consumer groups and their members, end to end.

use deras_proto::MemberId;
use deras_proto::api::{
    CommitRequest, ConfigEntry, DescribeSubscriptionRequest, GroupHeartbeatRequest, GroupRead,
    JoinGroupRequest, OwnedPartition, Push, SeekSubscriptionRequest, SubscriptionMode,
};

use super::shares::created;
use super::*;
use crate::engine::Expired;

const ONE: MemberId = MemberId::new(1);
const TWO: MemberId = MemberId::new(2);

/// The stream `orders` of two partitions, one on each shard, with a group,
/// seen from the shard that coordinates it.
struct Fixture {
    client: Client,
    /// The partitions, the first of which is here.
    parts: Vec<PartitionUid>,
    group: SubscriptionUid,
}

impl Fixture {
    fn new() -> Self {
        Self::with(&[])
    }

    fn with(configs: &[ConfigEntry<'_>]) -> Self {
        let mut client = client_on(0, limits());
        let (stream, parts) = client.create("orders", "orders.>", 2);
        assert_eq!(client.shard_of(parts[0]), ShardId::new(0));
        assert_eq!(client.shard_of(parts[1]), ShardId::new(1));
        let made = client.subscribe_to(stream, "billing", SubscriptionMode::Group, configs);
        let group = created(&made);
        Self {
            client,
            parts,
            group,
        }
    }

    fn join(&mut self, member: MemberId, instance: Option<&str>) -> u32 {
        let request =
            JoinGroupRequest::new(self.parts[0], self.group, member, instance, List::new(&[]));
        let id = self.client.send(Flags::EMPTY, &request, &[]);
        self.client.run();
        id
    }

    fn heartbeat(&mut self, member: MemberId, seen: u64, leaves: bool) {
        let holds = List::new(&[]);
        let request =
            GroupHeartbeatRequest::new(self.parts[0], self.group, member, seen, holds, leaves);
        self.client.send(Flags::EMPTY, &request, &[]);
        self.client.run();
    }

    fn read(&mut self, index: usize, epoch: u64) -> u32 {
        let request = SubscribeRequest::new(
            self.parts[index],
            Position::Latest,
            None,
            Credits::new(100, 1 << 20),
            Some(GroupRead::new(self.group, epoch)),
        );
        let id = self.client.send(Flags::EMPTY, &request, &[]);
        self.client.run();
        id
    }

    fn commit(&mut self, index: usize, epoch: u64, offset: u64) -> Result<u64, ErrorCode> {
        let offset = Offset::new(offset);
        let request = CommitRequest::new(self.parts[index], self.group, epoch, offset);
        self.client.send(Flags::EMPTY, &request, &[]);
        self.client.run();
        let got = self.client.one();
        if got.code() != ErrorCode::NONE {
            return Err(got.code());
        }
        let Response::Commit(done) = got.response() else {
            panic!("{got:?}");
        };
        Ok(done.offset.get())
    }

    fn seek(&mut self, index: usize, to: Position, dry_run: bool) -> Result<(u64, u64), ErrorCode> {
        let request = SeekSubscriptionRequest::new(self.parts[index], self.group, to, dry_run);
        self.client.send(Flags::EMPTY, &request, &[]);
        self.client.run();
        let got = self.client.one();
        if got.code() != ErrorCode::NONE {
            return Err(got.code());
        }
        let Response::SeekSubscription(done) = got.response() else {
            panic!("{got:?}");
        };
        Ok((done.before.get(), done.offset.get()))
    }

    fn cancel(&mut self, api: ApiKey, request: u32) {
        let input = Header::cancel(api, RequestId::new(request));
        let input = input.encode(0, 0).unwrap();
        let client = &mut self.client;
        client
            .session
            .receive(at(client.now), &input, &mut client.out);
        client.run();
    }
}

/// The assignment that a push holds: its number, and each partition with its
/// epoch.
fn assigned(got: &Got) -> (u64, Vec<(u32, u64)>) {
    assert_eq!(got.header.kind, Kind::Push);
    let Push::JoinGroup(push) = Push::decode(got.header.api_key, 0, &got.meta).unwrap() else {
        panic!("{got:?}");
    };
    let owned = |owned: OwnedPartition| (owned.index, owned.epoch);
    (push.assignment, push.partitions.iter().map(owned).collect())
}

#[test]
fn members_join_share_and_leave() {
    let mut fixture = Fixture::new();
    let one = fixture.join(ONE, Some("a"));
    let got = fixture.client.take();
    let Response::JoinGroup(joined) = got[0].response() else {
        panic!("{got:?}");
    };
    assert_eq!(joined.session_timeout_ms, 30_000);
    assert_eq!(got[0].header.request_id, RequestId::new(one));
    assert!(!got[0].header.flags.contains(Flags::END), "it goes on");
    let (version, owned) = assigned(&got[1]);
    assert_eq!(owned, [(0, 1), (1, 2)]);

    // The first gives one up before the second gets it.
    fixture.join(TWO, None);
    let got = fixture.client.take();
    assert_eq!(got.len(), 3, "{got:?}");
    let told = got
        .iter()
        .find(|got| got.header.request_id == RequestId::new(one));
    let (newer, owned) = assigned(told.unwrap());
    assert!(newer > version);
    assert_eq!(owned, [(0, 1)]);
    fixture.heartbeat(ONE, newer, false);
    let got = fixture.client.take();
    let given = got.iter().find(|got| got.header.kind == Kind::Push);
    assert_eq!(assigned(given.unwrap()).1, [(1, 3)]);

    let request = DescribeSubscriptionRequest::new(StreamRef::Name("orders"), "billing");
    fixture.client.send(Flags::EMPTY, &request, &[]);
    let got = fixture.client.one();
    let Response::DescribeSubscription(described) = got.response() else {
        panic!("{got:?}");
    };
    let described = described.subscription.unwrap();
    assert_eq!(described.mode, SubscriptionMode::Group);
    let members = described.members.iter();
    let members: Vec<_> = members
        .map(|member| {
            let partitions: Vec<_> = member.partitions.iter().collect();
            (member.member_id, member.instance_id, partitions)
        })
        .collect();
    assert_eq!(members, [(ONE, Some("a"), vec![0]), (TWO, None, vec![1])]);

    fixture.heartbeat(TWO, 9, true);
    let got = fixture.client.take();
    let ended = got
        .iter()
        .find(|got| got.code() == ErrorCode::UNKNOWN_MEMBER);
    assert!(ended.unwrap().header.flags.contains(Flags::END));
    fixture.heartbeat(TWO, 9, false);
    assert_eq!(fixture.client.one().code(), ErrorCode::UNKNOWN_MEMBER);
}

#[test]
fn a_member_whose_request_is_cancelled_is_gone_after_a_moment() {
    let mut fixture = Fixture::new();
    let one = fixture.join(ONE, None);
    fixture.client.take();
    fixture.cancel(ApiKey::JOIN_GROUP, one);
    assert_eq!(fixture.client.one().code(), ErrorCode::CANCELLED);
    fixture.join(TWO, None);
    let got = fixture.client.take();
    assert_eq!(assigned(&got[1]).1, []);
    fixture.client.advance(10_000);
    let got = fixture.client.take();
    let owned: Vec<_> = assigned(got.last().unwrap()).1;
    assert_eq!(owned.len(), 2);
}

#[test]
fn a_member_reads_commits_and_moves_on_every_shard() {
    let mut fixture = Fixture::new();
    for part in fixture.parts.clone() {
        fixture.client.produce(part, &[orders(part, 5)]);
    }
    fixture.client.run();
    fixture.client.take();

    // It starts where the group is, whatever the position says.
    let reads = fixture.read(0, 1);
    let got = fixture.client.take();
    let Response::Subscribe(started) = got[0].response() else {
        panic!("{got:?}");
    };
    assert_eq!(started.offset, Offset::ZERO);
    assert_eq!(got[1].header.kind, Kind::Push);
    // Reading takes the shard's own port; committing does not.
    fixture.read(1, 1);
    assert_eq!(fixture.client.one().code(), ErrorCode::WRONG_SHARD);
    assert_eq!(fixture.commit(0, 1, 3), Ok(3));
    assert_eq!(fixture.commit(0, 1, 2), Ok(3), "it never goes back");
    assert_eq!(fixture.commit(0, 0, 4), Err(ErrorCode::MEMBER_FENCED));
    assert_eq!(fixture.commit(1, 7, 4), Ok(4), "a new owner commits first");
    assert_eq!(fixture.commit(1, 6, 5), Err(ErrorCode::MEMBER_FENCED));

    let earliest = Position::Earliest;
    let in_use = Err(ErrorCode::SUBSCRIPTION_IN_USE);
    assert_eq!(fixture.seek(0, earliest, false), in_use);
    fixture.cancel(ApiKey::SUBSCRIBE, reads);
    fixture.client.take();
    assert_eq!(fixture.seek(0, earliest, true), Ok((3, 0)));
    assert_eq!(fixture.seek(0, earliest, false), Ok((3, 0)));
    assert_eq!(fixture.seek(0, Position::Latest, false), Ok((0, 5)));
    assert_eq!(fixture.seek(1, Position::Latest, false), Ok((4, 5)));
}

#[test]
fn a_group_goes_on_after_what_was_purged() {
    let mut fixture = Fixture::new();
    let part = fixture.parts[0];
    fixture.client.produce(part, &[orders(part, 5)]);
    fixture.client.run();
    fixture.client.take();
    assert_eq!(fixture.commit(0, 1, 1), Ok(1));
    let to = Position::Offset(Offset::new(3));
    fixture.client.purge(part, to, None).unwrap();
    let request = DescribeSubscriptionRequest::new(StreamRef::Name("orders"), "billing");
    fixture.client.send(Flags::EMPTY, &request, &[]);
    let got = fixture.client.one();
    let Response::DescribeSubscription(described) = got.response() else {
        panic!("{got:?}");
    };
    let part = described.subscription.unwrap().partitions.iter().next();
    assert_eq!(part.unwrap().backlog, 2);

    fixture.read(0, 1);
    let got = fixture.client.take();
    assert_eq!(got.last().unwrap().header.kind, Kind::Push);
    assert_eq!(fixture.commit(0, 1, 4), Ok(4));
}

#[test]
fn a_group_without_members_is_deleted_in_time() {
    let mut fixture = Fixture::with(&[ConfigEntry::new("expire_after_ms", "60000")]);
    let has_group = |fixture: &Fixture| {
        let stream = fixture.client.node.view().named("orders").unwrap();
        stream.subscription(fixture.group).is_some()
    };
    fixture.client.advance(59_999);
    assert!(has_group(&fixture));
    fixture.client.advance(1);
    assert!(!has_group(&fixture));
}

#[test]
fn a_join_that_makes_no_sense_is_refused() {
    let mut fixture = Fixture::new();
    let long = "x".repeat(256);
    for wrong in ["", &long] {
        fixture.join(ONE, Some(wrong));
        let got = fixture.client.one();
        assert_eq!(got.code(), ErrorCode::INVALID_REQUEST, "{wrong:?}");
    }
    fixture.join(ONE, Some(&long[1..]));
    assert_eq!(fixture.client.take().len(), 2, "255 bytes are fine");

    // Another shard has the second partition, and no partition is unknown.
    let missing = PartitionUid::new(9);
    fixture.parts.swap(0, 1);
    fixture.join(TWO, None);
    assert_eq!(fixture.client.one().code(), ErrorCode::WRONG_SHARD);
    fixture.parts[0] = missing;
    fixture.join(TWO, None);
    assert_eq!(fixture.client.one().code(), ErrorCode::UNKNOWN_PARTITION);
    assert_eq!(fixture.commit(0, 1, 1), Err(ErrorCode::UNKNOWN_PARTITION));
}

#[test]
fn an_idle_group_is_deleted_unless_it_changed_since() {
    let fixture = Fixture::new();
    let view = fixture.client.node.view();
    let expired = |partition, subscription, epoch| Expired {
        partition,
        subscription,
        epoch,
    };
    let (here, group) = (fixture.parts[0], fixture.group);
    let request = expired(here, group, 1).delete(view).unwrap();
    assert_eq!(request.api_key, ApiKey::DELETE_SUBSCRIPTION);
    assert_eq!(request.only, Some((group, 1)));
    assert!(expired(here, group, 2).delete(view).is_none());
    let other = SubscriptionUid::new(9);
    assert!(expired(here, other, 1).delete(view).is_none());
    let other = PartitionUid::new(9);
    assert!(expired(other, group, 1).delete(view).is_none());
}
