// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `JoinGroup`, `GroupHeartbeat`, `Commit` and `SeekSubscription`: the members of consumer groups
//! on one connection (ADR 0019).

use std::time::Duration;

use deras_core::members::{MemberId, Owned};
use deras_io::Instant;
use deras_proto::PartitionUid;
use deras_proto::api::{
    CommitRequest, CommitResponse, GroupHeartbeatRequest, GroupHeartbeatResponse, JoinGroupPush,
    JoinGroupRequest, JoinGroupResponse, List, OwnedPartition, SeekSubscriptionRequest,
    SeekSubscriptionResponse, Status,
};
use deras_proto::error::ErrorCode;
use deras_proto::frame::{self, Flags, Header};

use super::calls::{CallRef, Kind as CallKind};
use super::unknown_partition;
use super::{Session, Target, Work, WorkOp, error, send, send_failure, subscription_id};
use crate::engine::{Assignment, CommitOp, DataOp, Failure, HeartbeatOp, JoinOp, SeekOp, Sought};

/// The longest name a member may go by.
const MAX_INSTANCE_BYTES: usize = 255;

fn owned(list: &List<'_, OwnedPartition>) -> Vec<Owned> {
    let owned = list.iter().map(|owned| Owned {
        partition: owned.index,
        epoch: owned.epoch,
    });
    owned.collect()
}

impl Session {
    pub(super) fn join(
        &mut self,
        header: &Header,
        request: &JoinGroupRequest<'_>,
        deadline: Instant,
        out: &mut Vec<u8>,
    ) {
        // The connection of a member is its line to the shard that coordinates: when it breaks,
        // that shard hears of it at once.
        if !self.is_here(header, request.partition_uid, out) {
            return;
        }
        let long = |name: &str| name.is_empty() || name.len() > MAX_INSTANCE_BYTES;
        if request.instance_id.is_some_and(long) {
            error(
                out,
                header,
                ErrorCode::INVALID_REQUEST,
                "an instance ID has 1 to 255 bytes; leave it out for a member without one",
            );
            return;
        }
        let kind = CallKind::Join {
            partition: request.partition_uid,
            started: false,
        };
        let Some(index) = self.take_slot(header, kind, deadline, out) else {
            return;
        };
        let slot = self.calls.get_mut(index);
        slot.outstanding = 1;
        let call = slot.call_ref(0);
        self.work.push(Work {
            call,
            target: Target::Shard(self.node.shard),
            op: WorkOp::Data(DataOp::Join(JoinOp {
                partition: request.partition_uid,
                subscription: request.subscription_uid,
                id: subscription_id(self.id, index),
                member: MemberId(request.member_id.get()),
                instance: request.instance_id.map(Into::into),
                holds: owned(&request.holds),
            })),
        });
    }

    pub(super) fn joined(
        &mut self,
        index: usize,
        result: Result<Duration, Failure>,
        out: &mut Vec<u8>,
    ) {
        let slot = self.calls.get_mut(index);
        let header = slot.header;
        match result {
            Ok(timeout) => {
                if let CallKind::Join { started, .. } = &mut slot.kind {
                    *started = true;
                }
                slot.outstanding = 0;
                let timeout = u32::try_from(timeout.as_millis()).unwrap_or(u32::MAX);
                let response = JoinGroupResponse::new(Status::OK, timeout);
                let _ = frame::encode(out, header.request_id, Flags::EMPTY, 0, &response, 0);
            }
            Err(failure) => {
                send_failure(out, &header, &failure);
                // The shard holds nothing for a member it refused.
                self.release(index);
            }
        }
    }

    pub(super) fn assigned(&self, index: usize, assignment: &Assignment, out: &mut Vec<u8>) {
        let header = self.calls.get(index).header;
        let partitions = assignment.owned.iter();
        let partitions: Vec<_> = partitions
            .map(|owned| OwnedPartition::new(owned.partition, owned.epoch))
            .collect();
        let push = JoinGroupPush::new(assignment.version, List::new(&partitions));
        let _ = frame::encode(out, header.request_id, Flags::EMPTY, 0, &push, 0);
    }

    pub(super) fn heartbeat(
        &mut self,
        header: &Header,
        request: &GroupHeartbeatRequest<'_>,
        deadline: Instant,
        out: &mut Vec<u8>,
    ) {
        let op = DataOp::Heartbeat(HeartbeatOp {
            partition: request.partition_uid,
            subscription: request.subscription_uid,
            member: MemberId(request.member_id.get()),
            seen: request.assignment,
            holds: owned(&request.holds),
            leaves: request.leaves,
        });
        self.once(
            header,
            request.partition_uid,
            (CallKind::Heartbeat, op),
            deadline,
            out,
        );
    }

    pub(super) fn commit(
        &mut self,
        header: &Header,
        request: &CommitRequest,
        deadline: Instant,
        out: &mut Vec<u8>,
    ) {
        let op = DataOp::Commit(CommitOp {
            partition: request.partition_uid,
            subscription: request.subscription_uid,
            epoch: request.epoch,
            offset: request.offset.get(),
        });
        self.once(
            header,
            request.partition_uid,
            (CallKind::Commit, op),
            deadline,
            out,
        );
    }

    pub(super) fn seek(
        &mut self,
        header: &Header,
        request: &SeekSubscriptionRequest,
        deadline: Instant,
        out: &mut Vec<u8>,
    ) {
        let op = DataOp::Seek(SeekOp {
            partition: request.partition_uid,
            subscription: request.subscription_uid,
            to: request.to,
            dry_run: request.dry_run,
        });
        self.once(
            header,
            request.partition_uid,
            (CallKind::Seek, op),
            deadline,
            out,
        );
    }

    /// Sends work with one answer to the shard that has `partition`, wherever
    /// that is.
    pub(super) fn once(
        &mut self,
        header: &Header,
        partition: PartitionUid,
        (kind, op): (CallKind, DataOp),
        deadline: Instant,
        out: &mut Vec<u8>,
    ) {
        let Some(shard) = self.view.route(partition).map(|route| route.shard) else {
            send_failure(out, header, &unknown_partition(partition));
            return;
        };
        let Some(index) = self.take_slot(header, kind, deadline, out) else {
            return;
        };
        let slot = self.calls.get_mut(index);
        slot.outstanding = 1;
        let call = slot.call_ref(0);
        self.work.push(Work {
            call,
            target: Target::Shard(shard),
            op: WorkOp::Data(op),
        });
    }

    pub(super) fn heard(&mut self, index: usize, result: Result<(), Failure>, out: &mut Vec<u8>) {
        let header = self.calls.get(index).header;
        match result {
            Ok(()) => send(out, &header, &GroupHeartbeatResponse::new(Status::OK)),
            Err(failure) => send_failure(out, &header, &failure),
        }
        self.release(index);
    }

    pub(super) fn committed(
        &mut self,
        index: usize,
        result: Result<u64, Failure>,
        out: &mut Vec<u8>,
    ) {
        let header = self.calls.get(index).header;
        match result {
            Ok(offset) => send(
                out,
                &header,
                &CommitResponse::new(Status::OK, offset.into()),
            ),
            Err(failure) => send_failure(out, &header, &failure),
        }
        self.release(index);
    }

    pub(super) fn sought(
        &mut self,
        index: usize,
        result: Result<Sought, Failure>,
        out: &mut Vec<u8>,
    ) {
        let header = self.calls.get(index).header;
        match result {
            Ok(Sought { before, to }) => {
                let response = SeekSubscriptionResponse::new(Status::OK, before.into(), to.into());
                send(out, &header, &response);
            }
            Err(failure) => send_failure(out, &header, &failure),
        }
        self.release(index);
    }

    /// Has the shard forget the member in slot `index`, if there is one.
    pub(super) fn part(&mut self, index: usize) {
        if let CallKind::Join { partition, .. } = self.calls.get(index).kind {
            self.work.push(Work {
                call: CallRef::NONE,
                target: Target::Shard(self.node.shard),
                op: WorkOp::Data(DataOp::Part {
                    partition,
                    id: subscription_id(self.id, index),
                }),
            });
        }
    }
}
