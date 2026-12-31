// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroU16;
use std::rc::Rc;
use std::sync::Arc;

use deras_io::SeededRng;
use deras_io::mem::{MemFs, block_on};
use deras_meta::{Catalog, Change, CreateStream, Explicit, Plan, ShardMap, StreamSettings};
use deras_proto::api::ApiKey;
use deras_proto::error::ErrorCode;
use deras_proto::{Offset, PartitionUid, ShardId, StreamUid};
use deras_storage::LogConfig;

use super::*;
use crate::conn::{Limits, Node};

use crate::engine::{
    CommitOp, OpenPartition, PartitionView, Published, StreamView, SubscriptionId,
};
use crate::ring;

const P: PartitionUid = PartitionUid::new(7);

fn hubs(shards: usize, capacity: usize, max_jobs: usize) -> Vec<Hub> {
    ring::ports(shards, capacity)
        .into_iter()
        .map(|port| {
            Hub::new(
                port,
                (Clock::new(), Arc::new(Ahead::new(Duration::ZERO, 1))),
                Pool::own(),
                Arc::default(),
                &DataConfig {
                    max_jobs,
                    ..DataConfig::small()
                },
            )
        })
        .collect()
}

fn reply(shard: usize, conn: ConnId) -> Reply {
    Reply {
        shard,
        conn,
        call: CallRef::NONE,
    }
}

fn watch() -> DataOp {
    DataOp::Watch {
        partition: P,
        offset: Offset::ZERO,
        until: Instant::from_nanos(u64::MAX),
        id: 1,
    }
}

fn credit() -> DataOp {
    DataOp::Credit {
        partition: P,
        id: SubscriptionId(1),
        records: 1,
        bytes: 1,
    }
}

fn mail(hub: &Hub, conn: ConnId) -> usize {
    let mailboxes = hub.mailboxes.borrow();
    mailboxes.slots[conn.index as usize].done.len()
}

fn node() -> Node {
    Node {
        version: "0.0.0",
        shard: ShardId::new(0),
        port: 7400,
        shard_ports: vec![7401],
        limits: Limits::default(),
    }
}

#[test]
fn a_full_queue_refuses_work_and_drops_credits_past_twice_its_size() {
    let hub = hubs(1, 32, 4).remove(0);
    let (conn, _) = hub.open();
    for _ in 0..4 {
        assert!(hub.queue_data(watch(), reply(0, conn)).is_ok());
    }
    assert!(hub.queue_data(watch(), reply(0, conn)).is_err(), "full");
    for _ in 0..4 {
        assert!(hub.queue_data(credit(), reply(0, conn)).is_ok());
    }
    assert!(
        hub.queue_data(credit(), reply(0, conn)).is_err(),
        "twice full"
    );
    assert_eq!(hub.storage.ops.borrow().len(), 8);
}

#[test]
fn the_admin_queue_holds_its_limit() {
    let hub = hubs(1, 32, 4).remove(0);
    let (conn, _) = hub.open();
    let request = || AdminRequest {
        only: None,
        api_key: ApiKey::CREATE_STREAM,
        api_version: 0,
        meta: Vec::new(),
    };
    for _ in 0..MAX_ADMIN_QUEUE {
        assert!(hub.queue_admin(request(), reply(0, conn)).is_ok());
    }
    assert!(hub.queue_admin(request(), reply(0, conn)).is_err());
}

#[test]
fn an_answer_for_a_closed_connection_never_reaches_the_next_one() {
    let hub = hubs(1, 32, 4).remove(0);
    let (old, _) = hub.open();
    hub.close(old);
    let (new, _) = hub.open();
    assert_eq!(new.index, old.index, "the slot is reused");
    hub.deliver_local(
        old,
        CallRef::NONE,
        Completion::Data(Done::Watched { fired: false }),
    );
    assert_eq!(mail(&hub, new), 0);
    hub.deliver_local(
        new,
        CallRef::NONE,
        Completion::Data(Done::Watched { fired: false }),
    );
    assert_eq!(mail(&hub, new), 1);
    hub.close(new);
    hub.deliver_local(
        new,
        CallRef::NONE,
        Completion::Data(Done::Watched { fired: false }),
    );
    let mailboxes = hub.mailboxes.borrow();
    assert!(mailboxes.slots[new.index as usize].done.is_empty());
}

#[test]
fn a_session_is_handed_each_new_view_once() {
    let hub = hubs(1, 32, 4).remove(0);
    let (conn, number) = hub.open();
    let node = Rc::new(node());
    let mut session = Session::open(
        node,
        hub.view(),
        number,
        "127.0.0.1",
        Instant::from_nanos(0),
    );
    let mut out = Vec::new();
    hub.deliver(conn, &mut session, &mut out);
    assert_eq!(session.view_version(), 0);
    let mut view = View::default();
    view.version = 3;
    hub.publish(Arc::new(view));
    hub.deliver(conn, &mut session, &mut out);
    assert_eq!(session.view_version(), 3);
    assert_eq!(out, b"");
}

#[test]
fn answered_calls_free_their_room_on_the_ring() {
    let mut hubs = hubs(2, 4, 64);
    let there = hubs.remove(1);
    let here = hubs.remove(0);
    let (conn, _) = here.open();
    for _ in 0..3 * here.ring.capacity() {
        assert!(here.forward_data(1, watch(), reply(0, conn)).is_ok());
        let (lane, from, envelope) = there.ring.try_recv().expect("the call arrived");
        there.take(lane, from, *envelope);
        let (op, back) = there.storage.ops.borrow_mut().pop_front().expect("queued");
        assert!(matches!(op, DataOp::Watch { .. }));
        there.answer(back, Completion::Data(Done::Watched { fired: false }));
        let (lane, from, envelope) = here.ring.try_recv().expect("the answer came back");
        here.take(lane, from, *envelope);
    }
    assert_eq!(mail(&here, conn), 3 * here.ring.capacity());
    assert_eq!(here.outstanding[1].get(), 0);
}

#[test]
fn who_nobody_answers_is_no_dead_letter() {
    assert_ne!(ConnId::NOBODY.index, ConnId::BURIALS);
}

/// Whatever has an answer is counted, or the answer comes for nothing.
#[test]
fn a_commit_is_answered_across_shards() {
    let [here, there] = &hubs(2, 2, 8)[..] else {
        unreachable!("two were asked for");
    };
    let commit = CommitOp {
        partition: P,
        subscription: deras_proto::SubscriptionUid::new(1),
        epoch: 1,
        offset: 1,
    };
    let (conn, _) = here.open();
    here.forward_data(1, DataOp::Commit(commit), reply(0, conn))
        .unwrap();
    assert_eq!(here.outstanding[1].get(), 1);
    there.answer(reply(0, conn), Completion::Data(Done::Committed(Ok(1))));
    let (lane, from, envelope) = here.ring.try_recv().expect("the answer came back");
    here.take(lane, from, *envelope);
    assert_eq!(here.outstanding[1].get(), 0);
    assert_eq!(mail(here, conn), 1);
}

#[test]
fn a_full_disk_is_logged_as_a_warning_and_its_return_as_a_plain_line() {
    let mut guard = deras_storage::SpaceGuard::new(
        std::path::Path::new("/data"),
        deras_storage::SpaceConfig::DEFAULT,
    )
    .unwrap();
    let full = guard.no_space().expect("writes stop");
    let line = space_line(&full);
    assert!(
        line.starts_with("warning: the disk holding /data is full"),
        "{line}"
    );
    let resumed = guard
        .measured(
            deras_io::Space::new(1 << 30, 1 << 29),
            Instant::from_nanos(1),
        )
        .expect("writes resume");
    let line = space_line(&resumed);
    assert!(line.starts_with("the disk holding /data has"), "{line}");
}

#[test]
fn a_connection_is_handed_no_more_answers_than_it_can_send_at_once() {
    let hub = hubs(1, 32, 4).remove(0);
    let (conn, number) = hub.open();
    let mut session = Session::open(Rc::new(node()), hub.view(), number, "", hub.clock.now());
    for _ in 0..3 {
        let done = Completion::Data(Done::Watched { fired: false });
        hub.deliver_local(conn, CallRef::NONE, done);
    }
    let mut out = vec![0; OUTPUT_HIGH_WATER];
    hub.deliver(conn, &mut session, &mut out);
    assert_eq!(mail(&hub, conn), 3, "the output is sent first");
    out.pop();
    hub.deliver(conn, &mut session, &mut out);
    assert_eq!(mail(&hub, conn), 0);
}

#[test]
fn dead_letters_go_to_the_shard_of_their_stream() {
    let hubs = hubs(2, 32, 4);
    let burial = |to: PartitionUid| Burial {
        from: P,
        subscription: deras_proto::SubscriptionUid::new(1),
        offsets: vec![3],
        to,
        batch: vec![0; 8],
    };
    let mut catalog = Catalog::new(deras_meta::Limits::DEFAULT);
    let mut request = CreateStream::new("orders", vec!["orders.>"]);
    request.partitions = 2;
    let Plan::Write(change) = catalog
        .plan_create(&request, &mut SeededRng::new(7))
        .unwrap()
    else {
        panic!("a new stream is written");
    };
    let uid = change.stream();
    catalog.apply(&change).unwrap();
    catalog.apply(&Change::Commit { uid }).unwrap();
    let shards = ShardMap::build(NonZeroU16::new(2).unwrap(), catalog.streams());
    let view = View::build(1, catalog.streams(), &shards, &mut Published::default());
    let partitions = &view.named("orders").unwrap().partitions;
    let to = [0, 1].map(|shard| {
        let on = |p: &&PartitionView| p.shard == ShardId::new(shard);
        partitions.iter().find(on).unwrap().uid
    });
    hubs[0].publish(Arc::new(view));
    // To this shard itself, over the ring, and nowhere, which comes back.
    hubs[0].bury(burial(to[0]));
    assert_eq!(hubs[0].storage.ops.borrow().len(), 1);
    hubs[0].bury(burial(to[1]));
    assert_eq!(hubs[0].storage.ops.borrow().len(), 1);
    assert_eq!(hubs[0].burials.borrow().0.iter().flatten().count(), 2);
    hubs[0].bury(burial(P));
    assert_eq!(hubs[0].storage.ops.borrow().len(), 2, "it was not written");
    assert_eq!(hubs[0].burials.borrow().0.iter().flatten().count(), 2);
}

#[test]
fn a_shard_that_stops_opens_no_more_partitions() {
    let hub = hubs(1, 32, 4).remove(0);
    let mut data = Partitions::new(MemFs::new(), DataConfig::small()).unwrap();
    let mut open = || {
        let stream = StreamView {
            uid: StreamUid::new(1),
            name: "orders".into(),
            epoch: 1,
            subjects: Vec::new(),
            explicit: Explicit::default(),
            settings: StreamSettings::default(),
            limits: Arc::default(),
            partitions: Vec::new(),
            subscriptions: Vec::new(),
            dead_letters: Vec::new(),
        };
        let partition = OpenPartition {
            uid: P,
            dir: "p".into(),
            log: LogConfig::DEFAULT,
            stream: Arc::new(stream),
            offsets: Arc::default(),
        };
        block_on(apply(&hub, &mut data, Control::Open(partition))).unwrap()
    };
    let missing = open();
    assert_eq!(missing.code, ErrorCode::STORAGE_ERROR, "it has no files");
    for stop in [Stopping::Asked, Stopping::Done(0)] {
        hub.storage.stop.set(stop);
        assert_eq!(open().code, ErrorCode::SHUTTING_DOWN, "{stop:?}");
    }
}
