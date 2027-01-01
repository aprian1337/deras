// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `Consume`, `Settle` and `PurgeSubscription`: the consumers of share groups on one connection
//! (ADR 0018).

use std::time::Duration;

use deras_core::share::journal::Range;
use deras_core::share::{How, Settlement};
use deras_io::Instant;
use deras_proto::api::{
    ConsumePush, ConsumeRequest, ConsumeResponse, List, OffsetRange, PurgeSubscriptionRequest,
    PurgeSubscriptionResponse, SettleRequest, SettleResponse, Status, Verdict,
};
use deras_proto::error::ErrorCode;
use deras_proto::frame::{self, Flags, Header};

use super::calls::{CallRef, Kind as CallKind};
use super::{
    Session, Target, Work, WorkOp, error, send, send_failure, subscription_id, unknown_partition,
};
use crate::engine::{
    ConsumeOp, DataOp, Failure, HandedDone, PurgeOp, SettleDone, SettleOp, start_of,
};

/// Bytes of a rejection's reason that are kept.
const MAX_REASON_BYTES: usize = 256;

impl Session {
    pub(super) fn consume(
        &mut self,
        header: &Header,
        request: &ConsumeRequest,
        deadline: Instant,
        out: &mut Vec<u8>,
    ) {
        if !self.is_here(header, request.partition_uid, out) {
            return;
        }
        let kind = CallKind::Consume {
            partition: request.partition_uid,
            subscription: request.subscription_uid,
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
            op: WorkOp::Data(DataOp::Consume(ConsumeOp {
                partition: request.partition_uid,
                subscription: request.subscription_uid,
                id: subscription_id(self.id, index),
                records: request.capacity.records,
                bytes: request.capacity.bytes,
                lock: Duration::from_millis(request.lock_ms.into()),
                number: request.member,
            })),
        });
    }

    pub(super) fn consuming(
        &mut self,
        index: usize,
        result: Result<(), Failure>,
        out: &mut Vec<u8>,
    ) {
        let slot = self.calls.get_mut(index);
        let header = slot.header;
        match result {
            Ok(()) => {
                if let CallKind::Consume { started, .. } = &mut slot.kind {
                    *started = true;
                }
                slot.outstanding = 0;
                let response = ConsumeResponse::new(Status::OK);
                let _ = frame::encode(out, header.request_id, Flags::EMPTY, 0, &response, 0);
            }
            Err(failure) => {
                send_failure(out, &header, &failure);
                // The shard holds nothing for a consumer it refused.
                self.release(index);
            }
        }
    }

    pub(super) fn handed(&mut self, index: usize, handed: HandedDone, out: &mut Vec<u8>) {
        let header = self.calls.get(index).header;
        let mut push = ConsumePush::new(
            handed.partition,
            handed.batch_count,
            handed.lock_ms,
            handed.ready,
            List::new(&handed.deliveries),
        );
        push.place = handed.place;
        let len = handed.data.len();
        if frame::encode(out, header.request_id, Flags::EMPTY, 0, &push, len).is_ok() {
            out.extend_from_slice(&handed.data);
        }
        self.pool.give(handed.data);
    }

    pub(super) fn settle(
        &mut self,
        header: &Header,
        request: &SettleRequest<'_>,
        reply: bool,
        deadline: Instant,
        out: &mut Vec<u8>,
    ) {
        let settlements: Option<Vec<_>> = request.settlements.iter().map(settlement).collect();
        let Some(settlements) = settlements else {
            if reply {
                error(
                    out,
                    header,
                    ErrorCode::INVALID_REQUEST,
                    "a settlement is for no message, or for ones past the last offset, or says \
                     how it went in a way this node does not know",
                );
            }
            return;
        };
        let Some(shard) = self.view.route(request.partition_uid).map(|r| r.shard) else {
            if reply {
                send_failure(out, header, &unknown_partition(request.partition_uid));
            }
            return;
        };
        // A consumer that ended meanwhile has no capacity to change.
        let capacity = request.capacity.and_then(|change| {
            let index = self.calls.find_request(change.consumer)?;
            let CallKind::Consume {
                partition,
                subscription,
                ..
            } = self.calls.get(index).kind
            else {
                return None;
            };
            let same =
                (partition, subscription) == (request.partition_uid, request.subscription_uid);
            same.then(|| {
                let id = subscription_id(self.id, index);
                (id, change.capacity.records, change.capacity.bytes)
            })
        });
        let mut call = CallRef::NONE;
        if reply {
            let Some(index) = self.take_slot(header, CallKind::Settle, deadline, out) else {
                return;
            };
            let slot = self.calls.get_mut(index);
            slot.outstanding = 1;
            call = slot.call_ref(0);
        }
        self.work.push(Work {
            call,
            target: Target::Shard(shard),
            op: WorkOp::Data(DataOp::Settle(SettleOp {
                partition: request.partition_uid,
                subscription: request.subscription_uid,
                settlements,
                capacity,
                answered: reply,
            })),
        });
    }

    pub(super) fn purge(
        &mut self,
        header: &Header,
        request: &PurgeSubscriptionRequest,
        deadline: Instant,
        out: &mut Vec<u8>,
    ) {
        let to = match start_of(request.to) {
            Ok(to) => to,
            Err(failure) => {
                send_failure(out, header, &failure);
                return;
            }
        };
        let Some(shard) = self.view.route(request.partition_uid).map(|r| r.shard) else {
            send_failure(out, header, &unknown_partition(request.partition_uid));
            return;
        };
        let Some(index) = self.take_slot(header, CallKind::Purge, deadline, out) else {
            return;
        };
        let slot = self.calls.get_mut(index);
        slot.outstanding = 1;
        let call = slot.call_ref(0);
        self.work.push(Work {
            call,
            target: Target::Shard(shard),
            op: WorkOp::Data(DataOp::Purge(PurgeOp {
                partition: request.partition_uid,
                subscription: request.subscription_uid,
                to,
            })),
        });
    }

    /// Detaches the consumer in slot `index`, if there is one.
    pub(super) fn leave(&mut self, index: usize, releases: bool) {
        if let CallKind::Consume { partition, .. } = self.calls.get(index).kind {
            self.work.push(Work {
                call: CallRef::NONE,
                target: Target::Shard(self.node.shard),
                op: WorkOp::Data(DataOp::Leave {
                    partition,
                    id: subscription_id(self.id, index),
                    releases,
                }),
            });
        }
    }
}

/// Answers a `PurgeSubscription`.
pub(super) fn answer_purge(out: &mut Vec<u8>, header: &Header, done: &SettleDone) {
    if let Some(failure) = &done.failure {
        send_failure(out, header, failure);
        return;
    }
    send(
        out,
        header,
        &PurgeSubscriptionResponse::new(Status::OK, done.purged),
    );
}

/// Answers a `Settle`.
pub(super) fn answer_settle(out: &mut Vec<u8>, header: &Header, done: &SettleDone) {
    if let Some(failure) = &done.failure {
        send_failure(out, header, failure);
        return;
    }
    let lost: Vec<OffsetRange> = done
        .lost
        .iter()
        .map(|range| {
            let count = u32::try_from(range.count()).unwrap_or(u32::MAX);
            OffsetRange::new(range.base.into(), count)
        })
        .collect();
    let status = if lost.is_empty() {
        Status::OK
    } else {
        Status::error(
            ErrorCode::LOCK_LOST,
            "some messages were settled before, or went to another consumer after their lock ran \
             out",
        )
    };
    send(out, header, &SettleResponse::new(status, List::new(&lost)));
}

/// A settlement for the group, or `None` for one that makes no sense.
fn settlement(settlement: deras_proto::api::Settlement<'_>) -> Option<Settlement> {
    let base = settlement.base_offset.get();
    let last = base.checked_add(u64::from(settlement.count.checked_sub(1)?))?;
    let ms = |ms: u32| Duration::from_millis(ms.into());
    let how = match settlement.verdict {
        Verdict::Ack => How::Ack,
        Verdict::AckThrough => How::AckThrough,
        Verdict::Nack(delay_ms) => How::Nack(delay_ms.map(Duration::from_millis)),
        Verdict::Release => How::Release,
        Verdict::Reject(reason) => How::Reject(reason.map(|reason| {
            let end = reason.floor_char_boundary(MAX_REASON_BYTES);
            reason[..end].into()
        })),
        Verdict::Touch(lock_ms) => How::Touch(lock_ms.map(ms)),
        _ => return None,
    };
    Some(Settlement {
        range: Range { base, last },
        attempt: settlement.attempt,
        how,
    })
}
