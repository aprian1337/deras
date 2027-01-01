// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `PurgeStream`: removes messages of a partition for good (ADR 0020).

use deras_io::Instant;
use deras_proto::api::{PurgeStreamRequest, PurgeStreamResponse, Status};
use deras_proto::error::ErrorCode;
use deras_proto::frame::Header;
use deras_proto::subject::Pattern;

use super::calls::Kind as CallKind;
use super::{Session, send, send_failure};
use crate::engine::{DataOp, EraseOp, Erased, Failure};

impl Session {
    pub(super) fn erase(
        &mut self,
        header: &Header,
        request: &PurgeStreamRequest<'_>,
        deadline: Instant,
        out: &mut Vec<u8>,
    ) {
        let pattern = match request.filter.map(Pattern::new).transpose() {
            Ok(pattern) => pattern,
            Err(error) => {
                let message = format!("the filter is not a subject pattern: {error}");
                let failure = Failure::new(ErrorCode::INVALID_SUBJECT, message);
                send_failure(out, header, &failure);
                return;
            }
        };
        let op = DataOp::Erase(EraseOp {
            partition: request.partition_uid,
            to: request.to,
            pattern,
        });
        self.once(
            header,
            request.partition_uid,
            (CallKind::Erase, op),
            deadline,
            out,
        );
    }

    pub(super) fn erased(
        &mut self,
        index: usize,
        result: Result<Erased, Failure>,
        out: &mut Vec<u8>,
    ) {
        let header = self.calls.get(index).header;
        match result {
            Ok(Erased {
                start,
                below,
                messages,
            }) => {
                let response = PurgeStreamResponse::new(Status::OK, start, below, messages);
                send(out, &header, &response);
            }
            Err(failure) => send_failure(out, &header, &failure),
        }
        self.release(index);
    }
}
