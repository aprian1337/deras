// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What a server sends, split into frames, without I/O.
//!
//! The bytes come from the network, so nothing here trusts or panics on
//! them: a length is checked against the limit before anything is buffered
//! for it, and the `client` fuzz target feeds this module what it likes.

use bytes::{Bytes, BytesMut};
use deras_proto::api::{ErrorResponse, Message, Status};
use deras_proto::error::ErrorCode;
use deras_proto::frame::{self, Decoded, Header, PREAMBLE_LEN, Preamble};

use crate::Error;

/// Room to read into when no frame asks for more.
const READ_ROOM: usize = 64 * 1024;

/// One frame, holding its part of the buffer it was read into.
#[derive(Clone, Debug)]
pub(crate) struct Incoming {
    pub(crate) header: Header,
    pub(crate) meta: Bytes,
    pub(crate) data: Bytes,
}

/// Splits the bytes a server sends into its preamble and its frames.
#[derive(Debug)]
pub(crate) struct Inbound {
    buf: BytesMut,
    max_frame_bytes: u32,
    greeted: bool,
}

impl Inbound {
    pub(crate) fn new() -> Self {
        Self {
            buf: BytesMut::with_capacity(READ_ROOM),
            max_frame_bytes: frame::DEFAULT_MAX_FRAME_BYTES,
            greeted: false,
        }
    }

    /// Takes frames up to the limit the server announced from now on.
    pub(crate) const fn set_max_frame_bytes(&mut self, max: u32) {
        self.max_frame_bytes = max;
    }

    /// The buffer to read more bytes into; it always has room.
    pub(crate) fn buffer(&mut self) -> &mut BytesMut {
        if self.buf.capacity() == self.buf.len() {
            self.buf.reserve(READ_ROOM);
        }
        &mut self.buf
    }

    /// The next whole frame, or `None` until more bytes are read.
    ///
    /// # Errors
    ///
    /// What the server did that no server does, as text: the connection
    /// cannot go on.
    pub(crate) fn next(&mut self) -> Result<Option<Incoming>, String> {
        if !self.greeted {
            match frame::read_preamble(&self.buf).map_err(|e| e.to_string())? {
                Preamble::Incomplete { .. } => return Ok(None),
                Preamble::Version(frame::FRAMING_VERSION) => {}
                Preamble::Version(version) => {
                    return Err(format!(
                        "it speaks framing version {version} and this client only {}; use a \
                         client of the server's release",
                        frame::FRAMING_VERSION
                    ));
                }
            }
            let _ = self.buf.split_to(PREAMBLE_LEN);
            self.greeted = true;
        }
        let (header, meta_len, data_len, used) =
            match frame::decode(&self.buf, self.max_frame_bytes).map_err(|e| e.to_string())? {
                Decoded::Frame(frame, used) => {
                    (frame.header, frame.meta.len(), frame.data.len(), used)
                }
                Decoded::Incomplete { needed } => {
                    // `needed` is within the limit; decode checked it.
                    self.buf.reserve(needed.saturating_sub(self.buf.len()));
                    return Ok(None);
                }
            };
        let mut whole = self.buf.split_to(used).freeze();
        let data = whole.split_off(used - data_len);
        let meta = whole.split_off(used - data_len - meta_len);
        Ok(Some(Incoming { header, meta, data }))
    }
}

/// A response's status as an error: `None` on success.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Refusal {
    pub(crate) code: ErrorCode,
    pub(crate) message: String,
    pub(crate) retry_after_ms: Option<u32>,
}

impl Refusal {
    pub(crate) fn from_status(status: &Status<'_>) -> Option<Self> {
        (!status.is_ok()).then(|| Self::new(status.code, status.message, status.retry_after_ms))
    }

    pub(crate) fn new(code: ErrorCode, message: Option<&str>, retry_after_ms: Option<u32>) -> Self {
        let message = message
            .filter(|m| !m.is_empty())
            .or_else(|| code.meaning())
            .unwrap_or("no reason given");
        Self {
            code,
            message: message.to_owned(),
            retry_after_ms,
        }
    }

    pub(crate) fn into_error(self, api: &'static str) -> Error {
        Error::Server {
            api,
            code: self.code,
            message: self.message,
        }
    }
}

/// Decodes a response of type `M`, or the status alone of a request the
/// server could not read.
///
/// # Errors
///
/// What is wrong with the message, as text.
pub(crate) fn response<'a, M: Message<'a>>(meta: &'a [u8]) -> Result<Result<M, Refusal>, String> {
    match M::decode(meta) {
        Ok(message) => Ok(Ok(message)),
        Err(error) => match ErrorResponse::decode(meta) {
            Ok(response) => match Refusal::from_status(&response.status) {
                Some(refusal) => Ok(Err(refusal)),
                None => Err(error.to_string()),
            },
            Err(_) => Err(error.to_string()),
        },
    }
}

/// Decodes a push of type `M`.
///
/// # Errors
///
/// What is wrong with it, as text.
pub(crate) fn push<'a, M: Message<'a>>(meta: &'a [u8]) -> Result<M, String> {
    M::decode(meta).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use deras_proto::api::{ApiKey, PingResponse};
    use deras_proto::frame::{Flags, PREAMBLE, RequestId};

    use super::*;

    fn ping(echo: u64) -> Vec<u8> {
        let mut out = Vec::new();
        let message = PingResponse::new(Status::OK, echo);
        frame::encode(&mut out, RequestId::new(3), Flags::END, 0, &message, 4).unwrap();
        out.extend_from_slice(b"data");
        out
    }

    #[test]
    fn frames_come_out_whole_however_the_bytes_arrive() {
        let mut wire = PREAMBLE.to_vec();
        wire.extend(ping(1));
        wire.extend(ping(2));
        for step in [1, 7, wire.len()] {
            let mut inbound = Inbound::new();
            let mut echoes = Vec::new();
            for chunk in wire.chunks(step) {
                inbound.buffer().extend_from_slice(chunk);
                while let Some(frame) = inbound.next().unwrap() {
                    assert_eq!(&frame.data[..], b"data");
                    assert_eq!(frame.header.request_id, RequestId::new(3));
                    let ping = response::<PingResponse<'_>>(&frame.meta).unwrap().unwrap();
                    echoes.push(ping.echo);
                }
            }
            assert_eq!(echoes, [1, 2], "step {step}");
        }
    }

    #[test]
    fn there_is_always_room_to_read_a_good_part_into() {
        let mut inbound = Inbound::new();
        let room = |buf: &BytesMut| buf.capacity() - buf.len();
        assert_eq!(room(inbound.buffer()), 65_536);
        inbound.buffer().extend_from_slice(&vec![0; 65_535]);
        assert_eq!(room(inbound.buffer()), 1, "a buffer with room is not grown");
        inbound.buffer().extend_from_slice(&[0]);
        assert!(room(inbound.buffer()) >= 65_536);
    }

    #[test]
    fn a_server_that_is_not_deras_or_too_new_is_refused() {
        let mut inbound = Inbound::new();
        inbound.buffer().extend_from_slice(b"HTTP/1.1 400");
        assert!(inbound.next().unwrap_err().contains("check the port"));

        let mut inbound = Inbound::new();
        inbound.buffer().extend_from_slice(&frame::preamble(9));
        assert!(inbound.next().unwrap_err().contains("framing version 9"));
    }

    #[test]
    fn a_frame_over_the_limit_is_refused_before_it_is_buffered() {
        let mut inbound = Inbound::new();
        inbound.set_max_frame_bytes(40);
        inbound.buffer().extend_from_slice(&PREAMBLE);
        inbound.buffer().extend_from_slice(&41_u32.to_le_bytes());
        assert!(inbound.next().unwrap_err().contains("limit of 40"));
    }

    #[test]
    fn a_refusal_is_read_even_when_the_message_is_not() {
        let mut meta = Vec::new();
        ErrorResponse::new(Status::error(ErrorCode::UNSUPPORTED_API, "not here")).encode(&mut meta);
        let refusal = response::<PingResponse<'_>>(&meta).unwrap().unwrap_err();
        assert_eq!(refusal.code, ErrorCode::UNSUPPORTED_API);
        assert_eq!(refusal.message, "not here");
        let error = refusal.into_error(ApiKey::PING.name().unwrap());
        assert_eq!(
            error.to_string(),
            "the server refused Ping: not here (unsupported_api (5))"
        );
        assert!(response::<PingResponse<'_>>(&[1, 2, 3]).is_err());

        let silent = Refusal::new(ErrorCode::SERVER_BUSY, None, Some(5));
        assert!(silent.message.contains("Admission control"));
        assert_eq!(
            Refusal::new(ErrorCode::new(999), Some(""), None).message,
            "no reason given"
        );
        assert_eq!(Refusal::from_status(&Status::OK), None);
    }
}
