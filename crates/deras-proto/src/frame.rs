// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Framing for the native protocol (ADR 0007): the preamble each side sends
//! first, and how the byte stream after it splits into frames.
//!
//! Every frame starts with a 24-byte header, all integers little-endian:
//!
//! | Bytes  | Field         | Meaning                                                    |
//! |--------|---------------|------------------------------------------------------------|
//! | 0..4   | `frame_len`   | the whole frame in bytes, this header included             |
//! | 4      | `kind`        | 1 request, 2 response, 3 push, 4 cancel                    |
//! | 5      | `flags`       | bit 0 `no_reply`, bit 1 `end`; bits 2 to 7 zero            |
//! | 6..8   | `header_len`  | 24; a later framing version may append fields              |
//! | 8..10  | `api_key`     | which API the frame belongs to                             |
//! | 10..12 | `api_version` | the version of that API                                    |
//! | 12..16 | `request_id`  | chosen by the client, echoed by responses and pushes       |
//! | 16..20 | `meta_len`    | length of the encoded message that follows the header      |
//! | 20..24 | `deadline_ms` | requests: time budget in ms from receipt; other kinds: 0   |
//!
//! `meta`, the encoded message, follows the header. The rest of the frame is
//! `data`: record batches exactly as ADR 0006 stores them, back to back, so a
//! server sends stored batches without decoding or copying them.
//!
//! [`decode`] checks `frame_len` from the first four bytes, then the whole
//! header, before it asks for the rest, so a peer can never make a reader
//! buffer more than the limit. A header that fails a check can never become
//! valid: the byte stream cannot be resynchronized and the connection closes.
//!
//! ```
//! use deras_proto::api::{Message, PingRequest};
//! use deras_proto::frame::{self, Decoded, Flags, HEADER_LEN, Kind, RequestId};
//!
//! let mut wire = Vec::new();
//! let ping = PingRequest::new(42);
//! frame::encode(&mut wire, RequestId::new(7), Flags::EMPTY, 5_000, &ping, 0).unwrap();
//!
//! let max = frame::DEFAULT_MAX_FRAME_BYTES;
//! assert_eq!(frame::decode(&wire[..3], max), Ok(Decoded::Incomplete { needed: HEADER_LEN }));
//! assert_eq!(frame::decode(&wire[..HEADER_LEN], max), Ok(Decoded::Incomplete { needed: wire.len() }));
//!
//! let Ok(Decoded::Frame(frame, used)) = frame::decode(&wire, max) else { unreachable!() };
//! assert_eq!(used, wire.len());
//! assert_eq!(frame.header.kind, Kind::Request);
//! assert_eq!(frame.header.request_id, RequestId::new(7));
//! assert_eq!(PingRequest::decode(frame.meta), Ok(ping));
//! ```

use core::fmt;

use crate::api::{ApiKey, ErrorResponse, Message};
use crate::batch;
use crate::error::ErrorCode;

/// The first four bytes each side sends.
pub const MAGIC: [u8; 4] = *b"DRSP";

/// The framing version this build speaks.
pub const FRAMING_VERSION: u8 = 0;

/// Length of the preamble: the magic, the framing version, three zero bytes.
pub const PREAMBLE_LEN: usize = 8;

/// The preamble this build sends.
pub const PREAMBLE: [u8; PREAMBLE_LEN] = preamble(FRAMING_VERSION);

/// Length of the frame header this build writes and the least any frame has.
pub const HEADER_LEN: usize = 24;

/// `header_len` as this build writes it.
const HEADER_LEN_U16: u16 = 24;
const HEADER_LEN_U32: u32 = 24;

/// Limit on `meta_len`: 1 MiB, whatever the frame limit.
pub const MAX_META_LEN: u32 = 1024 * 1024;

/// The frame limit a server announces unless a stream needs more: 16 MiB.
pub const DEFAULT_MAX_FRAME_BYTES: u32 = 16 * 1024 * 1024;

/// Builds the preamble for a framing version.
#[must_use]
pub const fn preamble(version: u8) -> [u8; PREAMBLE_LEN] {
    let [m0, m1, m2, m3] = MAGIC;
    [m0, m1, m2, m3, version, 0, 0, 0]
}

/// The result of reading the preamble from the start of a buffer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Preamble {
    /// A whole preamble, with the peer's framing version.
    Version(u8),
    /// The buffer holds part of a preamble; read until it has `needed` bytes.
    Incomplete {
        /// Total bytes the buffer must hold.
        needed: usize,
    },
}

/// A preamble that can never be valid. Close the connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum PreambleError {
    /// The peer does not speak the native protocol, for example an HTTP or
    /// TLS client on the wrong port. Detected from the first wrong byte.
    #[error("the peer did not start with the native protocol magic DRSP; check the port")]
    NotDeras,
    /// The three bytes after the version are not zero.
    #[error("the preamble's reserved bytes are not zero")]
    ReservedNotZero,
}

/// Reads the preamble at the start of `buf`.
///
/// # Errors
///
/// [`PreambleError`] as soon as a byte shows the preamble cannot be valid.
///
/// ```
/// use deras_proto::frame::{PREAMBLE, Preamble, PreambleError, read_preamble};
///
/// assert_eq!(read_preamble(&PREAMBLE), Ok(Preamble::Version(0)));
/// assert_eq!(read_preamble(b"DR"), Ok(Preamble::Incomplete { needed: 8 }));
/// assert_eq!(read_preamble(b"GET / HTTP/1.1"), Err(PreambleError::NotDeras));
/// assert_eq!(read_preamble(b"G"), Err(PreambleError::NotDeras));
/// ```
pub fn read_preamble(buf: &[u8]) -> Result<Preamble, PreambleError> {
    let seen = buf.len().min(MAGIC.len());
    if buf[..seen] != MAGIC[..seen] {
        return Err(PreambleError::NotDeras);
    }
    let Some(&[_, _, _, _, version, r0, r1, r2]) = buf.first_chunk::<PREAMBLE_LEN>() else {
        return Ok(Preamble::Incomplete {
            needed: PREAMBLE_LEN,
        });
    };
    if [r0, r1, r2] != [0; 3] {
        return Err(PreambleError::ReservedNotZero);
    }
    Ok(Preamble::Version(version))
}

/// What a frame is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Kind {
    /// Client to server.
    Request,
    /// Server to client, answering a request.
    Response,
    /// Server to client, for a subscription.
    Push,
    /// Client to server: stop the request with this `request_id`.
    Cancel,
}

impl Kind {
    /// The value of the `kind` byte.
    #[must_use]
    pub const fn to_u8(self) -> u8 {
        match self {
            Self::Request => 1,
            Self::Response => 2,
            Self::Push => 3,
            Self::Cancel => 4,
        }
    }

    /// The kind for a `kind` byte, or `None` if framing version 0 has none.
    #[must_use]
    pub const fn from_u8(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::Request),
            2 => Some(Self::Response),
            3 => Some(Self::Push),
            4 => Some(Self::Cancel),
            _ => None,
        }
    }
}

/// The `flags` byte.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Flags(u8);

impl Flags {
    /// No flag set.
    pub const EMPTY: Self = Self(0);
    /// Bit 0, on a request: the server sends no response, even for an error.
    pub const NO_REPLY: Self = Self(0b01);
    /// Bit 1, on a response: the request is over and its `request_id` free.
    pub const END: Self = Self(0b10);
    /// Every bit framing version 0 defines.
    const KNOWN: u8 = 0b11;

    /// The flags as the `flags` byte holds them.
    #[must_use]
    pub const fn bits(self) -> u8 {
        self.0
    }

    /// Whether every flag in `other` is set.
    #[must_use]
    pub const fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    /// These flags with `other` added.
    #[must_use]
    pub const fn with(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }
}

/// Chosen by the client for each request, unique among its requests in
/// flight on one connection; responses and pushes carry it back.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequestId(u32);

impl RequestId {
    /// Creates a request id from its numeric value.
    #[must_use]
    pub const fn new(value: u32) -> Self {
        Self(value)
    }

    /// Returns the numeric value of this request id.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl fmt::Display for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "r{}", self.0)
    }
}

/// The fields of a frame header that say what the frame is. The lengths are
/// derived when the frame is encoded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Header {
    /// What the frame is.
    pub kind: Kind,
    /// `no_reply` and `end`.
    pub flags: Flags,
    /// The API the frame belongs to.
    pub api_key: ApiKey,
    /// The version of that API.
    pub api_version: u16,
    /// The request this frame is, answers, or cancels.
    pub request_id: RequestId,
    /// Requests: the time budget in ms from receipt, 0 for the server's
    /// maximum. Other kinds: 0.
    pub deadline_ms: u32,
}

impl Header {
    /// A header with these fields.
    #[must_use]
    pub const fn new(
        kind: Kind,
        flags: Flags,
        api_key: ApiKey,
        api_version: u16,
        request_id: RequestId,
        deadline_ms: u32,
    ) -> Self {
        Self {
            kind,
            flags,
            api_key,
            api_version,
            request_id,
            deadline_ms,
        }
    }

    /// The header of a frame that cancels the request `request_id`, which
    /// called `api_key`. A cancel frame has no message and no data.
    #[must_use]
    pub const fn cancel(api_key: ApiKey, request_id: RequestId) -> Self {
        Self::new(Kind::Cancel, Flags::EMPTY, api_key, 0, request_id, 0)
    }

    /// Writes the header of a frame with `meta_len` bytes of message and
    /// `data_len` bytes of batches.
    ///
    /// # Errors
    ///
    /// [`EncodeError`] if a section is over its limit or the header breaks a
    /// rule [`decode`] enforces, such as `end` on a request.
    pub fn encode(
        &self,
        meta_len: usize,
        data_len: usize,
    ) -> Result<[u8; HEADER_LEN], EncodeError> {
        let meta = u32::try_from(meta_len)
            .ok()
            .filter(|len| *len <= MAX_META_LEN)
            .ok_or(EncodeError::MetaTooLarge { len: meta_len })?;
        let frame_len = HEADER_LEN
            .checked_add(meta_len)
            .and_then(|len| len.checked_add(data_len))
            .and_then(|len| u32::try_from(len).ok())
            .ok_or(EncodeError::FrameTooLarge { meta_len, data_len })?;
        check_rules(
            self.kind,
            self.flags,
            self.deadline_ms,
            frame_len > HEADER_LEN_U32,
        )
        .map_err(EncodeError::Header)?;
        let mut out = [0; HEADER_LEN];
        out[0..4].copy_from_slice(&frame_len.to_le_bytes());
        out[4] = self.kind.to_u8();
        out[5] = self.flags.0;
        out[6..8].copy_from_slice(&HEADER_LEN_U16.to_le_bytes());
        out[8..10].copy_from_slice(&self.api_key.get().to_le_bytes());
        out[10..12].copy_from_slice(&self.api_version.to_le_bytes());
        out[12..16].copy_from_slice(&self.request_id.0.to_le_bytes());
        out[16..20].copy_from_slice(&meta.to_le_bytes());
        out[20..24].copy_from_slice(&self.deadline_ms.to_le_bytes());
        Ok(out)
    }
}

/// One frame, borrowing its sections from the buffer it was decoded from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Frame<'a> {
    /// What the frame is.
    pub header: Header,
    /// The encoded message, for the API's decoder.
    pub meta: &'a [u8],
    /// Record batches as ADR 0006 lays them out, back to back, or empty.
    pub data: &'a [u8],
}

impl<'a> Frame<'a> {
    /// The batches in [`Frame::data`], each as its own slice.
    #[must_use]
    pub const fn batches(&self) -> Batches<'a> {
        Batches::new(self.data)
    }
}

/// The result of decoding from the start of a buffer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decoded<'a> {
    /// A whole frame, and how many bytes of the buffer it used.
    Frame(Frame<'a>, usize),
    /// The buffer holds part of a frame; read until it has `needed` bytes.
    Incomplete {
        /// Total bytes the buffer must hold to decode the next step.
        needed: usize,
    },
}

/// A frame header that can never be valid. Close the connection: the byte
/// stream cannot be resynchronized.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum DecodeError {
    /// `frame_len` is over the limit.
    #[error("frame length {frame_len} is over the limit of {max} bytes")]
    FrameTooLarge {
        /// The length as received.
        frame_len: u32,
        /// The limit in force.
        max: u32,
    },
    /// `frame_len` cannot hold the frame's header.
    #[error("frame length {frame_len} is shorter than its {header_len}-byte header")]
    FrameTooShort {
        /// The length as received.
        frame_len: u32,
        /// The header length in force: 24, or the header's own `header_len`.
        header_len: usize,
    },
    /// `header_len` is shorter than the header this framing version defines.
    #[error("header length {header_len} is shorter than the 24 bytes of framing version 0")]
    HeaderTooShort {
        /// The length as received.
        header_len: u16,
    },
    /// `meta_len` is over the limit of 1 MiB.
    #[error("message length {meta_len} is over the limit of {MAX_META_LEN} bytes")]
    MetaTooLarge {
        /// The length as received.
        meta_len: u32,
    },
    /// `meta_len` runs past the end of the frame.
    #[error("message length {meta_len} runs past the end of a {frame_len}-byte frame")]
    MetaPastEnd {
        /// The message length as received.
        meta_len: u32,
        /// The frame length as received.
        frame_len: u32,
    },
    /// `kind` is not one of the four kinds.
    #[error("frame kind {kind} is unknown; framing version 0 has kinds 1 to 4")]
    UnknownKind {
        /// The kind as received.
        kind: u8,
    },
    /// The header breaks a rule about which fields a kind may set.
    #[error(transparent)]
    Header(#[from] HeaderError),
}

impl DecodeError {
    /// The code to report before closing the connection.
    #[must_use]
    pub const fn code(&self) -> ErrorCode {
        match self {
            Self::FrameTooLarge { .. } | Self::MetaTooLarge { .. } => ErrorCode::FRAME_TOO_LARGE,
            Self::FrameTooShort { .. }
            | Self::HeaderTooShort { .. }
            | Self::MetaPastEnd { .. }
            | Self::UnknownKind { .. }
            | Self::Header(_) => ErrorCode::MALFORMED_FRAME,
        }
    }
}

/// A rule about which header fields a kind of frame may set.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum HeaderError {
    /// A flag outside bits 0 and 1 is set.
    #[error("frame flags {flags:#04x} set bits that framing version 0 does not define")]
    UnknownFlags {
        /// The flags as received.
        flags: u8,
    },
    /// `no_reply` on a frame that is not a request.
    #[error("only a request may set no_reply")]
    NoReplyOnNonRequest,
    /// `end` on a frame that is not a response.
    #[error("only a response may set end")]
    EndOnNonResponse,
    /// A deadline on a frame that is not a request.
    #[error("only a request may carry a deadline")]
    DeadlineOnNonRequest,
    /// A cancel frame with a message or data: it carries only its header.
    #[error("a cancel frame carries only its header, with no message and no data")]
    BodyOnCancel,
}

/// A frame that cannot be encoded. The output is left as it was.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum EncodeError {
    /// The message is over the 1 MiB limit on `meta_len`.
    #[error("the message is {len} bytes, over the limit of {MAX_META_LEN}")]
    MetaTooLarge {
        /// The message's length.
        len: usize,
    },
    /// The frame does not fit the 32-bit `frame_len`.
    #[error("a frame of {meta_len} bytes of message and {data_len} of data does not fit in 4 GiB")]
    FrameTooLarge {
        /// The message's length.
        meta_len: usize,
        /// The data's length.
        data_len: usize,
    },
    /// The header breaks a rule about which fields a kind may set.
    #[error(transparent)]
    Header(HeaderError),
}

const fn check_rules(
    kind: Kind,
    flags: Flags,
    deadline_ms: u32,
    has_body: bool,
) -> Result<(), HeaderError> {
    if flags.0 & !Flags::KNOWN != 0 {
        return Err(HeaderError::UnknownFlags { flags: flags.0 });
    }
    if flags.contains(Flags::NO_REPLY) && !matches!(kind, Kind::Request) {
        return Err(HeaderError::NoReplyOnNonRequest);
    }
    if flags.contains(Flags::END) && !matches!(kind, Kind::Response) {
        return Err(HeaderError::EndOnNonResponse);
    }
    if deadline_ms != 0 && !matches!(kind, Kind::Request) {
        return Err(HeaderError::DeadlineOnNonRequest);
    }
    if has_body && matches!(kind, Kind::Cancel) {
        return Err(HeaderError::BodyOnCancel);
    }
    Ok(())
}

/// Decodes the frame at the start of `buf`, accepting `frame_len` up to
/// `max_frame_bytes`.
///
/// # Errors
///
/// [`DecodeError`] if the header can never be valid. A short buffer is not
/// an error: it returns [`Decoded::Incomplete`].
pub fn decode(buf: &[u8], max_frame_bytes: u32) -> Result<Decoded<'_>, DecodeError> {
    let Some(header) = buf.first_chunk::<HEADER_LEN>() else {
        // The length alone is enough to refuse a frame early.
        if let Some(len) = buf.first_chunk::<4>() {
            check_frame_len(u32::from_le_bytes(*len), HEADER_LEN, max_frame_bytes)?;
        }
        return Ok(Decoded::Incomplete { needed: HEADER_LEN });
    };
    let [
        l0,
        l1,
        l2,
        l3,
        kind,
        flags,
        h0,
        h1,
        a0,
        a1,
        v0,
        v1,
        r0,
        r1,
        r2,
        r3,
        m0,
        m1,
        m2,
        m3,
        d0,
        d1,
        d2,
        d3,
    ] = *header;
    let frame_len = u32::from_le_bytes([l0, l1, l2, l3]);
    let header_len = u16::from_le_bytes([h0, h1]);
    let meta_len = u32::from_le_bytes([m0, m1, m2, m3]);
    if header_len < HEADER_LEN_U16 {
        return Err(DecodeError::HeaderTooShort { header_len });
    }
    check_frame_len(frame_len, usize::from(header_len), max_frame_bytes)?;
    if meta_len > MAX_META_LEN {
        return Err(DecodeError::MetaTooLarge { meta_len });
    }
    // check_frame_len made sure frame_len holds the header.
    if meta_len > frame_len - u32::from(header_len) {
        return Err(DecodeError::MetaPastEnd {
            meta_len,
            frame_len,
        });
    }
    let kind = Kind::from_u8(kind).ok_or(DecodeError::UnknownKind { kind })?;
    let flags = Flags(flags);
    let deadline_ms = u32::from_le_bytes([d0, d1, d2, d3]);
    check_rules(kind, flags, deadline_ms, frame_len > u32::from(header_len))?;
    let frame_len = to_usize(frame_len);
    let Some(frame) = buf.get(..frame_len) else {
        return Ok(Decoded::Incomplete { needed: frame_len });
    };
    let (meta, data) = frame[usize::from(header_len)..].split_at(to_usize(meta_len));
    let header = Header {
        kind,
        flags,
        api_key: ApiKey::new(u16::from_le_bytes([a0, a1])),
        api_version: u16::from_le_bytes([v0, v1]),
        request_id: RequestId(u32::from_le_bytes([r0, r1, r2, r3])),
        deadline_ms,
    };
    Ok(Decoded::Frame(Frame { header, meta, data }, frame_len))
}

/// `usize` is at least 32 bits on every target Deras supports.
fn to_usize(value: u32) -> usize {
    usize::try_from(value).unwrap_or(usize::MAX)
}

const fn check_frame_len(frame_len: u32, header_len: usize, max: u32) -> Result<(), DecodeError> {
    if frame_len > max {
        return Err(DecodeError::FrameTooLarge { frame_len, max });
    }
    if (frame_len as usize) < header_len {
        return Err(DecodeError::FrameTooShort {
            frame_len,
            header_len,
        });
    }
    Ok(())
}

/// Appends a frame carrying `message` to `out`: the header, then the message.
/// The frame's `data` is the next `data_len` bytes the caller sends, which
/// lets stored batches go to the socket from where they are, with a vectored
/// write, instead of being copied in after the message.
///
/// The kind, API key, and API version come from the message's type. Encoding
/// into a buffer that is reused allocates nothing once it has grown.
///
/// # Errors
///
/// [`EncodeError`] if the message or the frame is over its limit, or the
/// flags or deadline do not suit the message's kind. `out` is unchanged then.
pub fn encode<'m, M: Message<'m>>(
    out: &mut Vec<u8>,
    request_id: RequestId,
    flags: Flags,
    deadline_ms: u32,
    message: &M,
    data_len: usize,
) -> Result<(), EncodeError> {
    let header = Header::new(
        M::KIND,
        flags,
        M::API_KEY,
        M::API_VERSION,
        request_id,
        deadline_ms,
    );
    let start = out.len();
    out.extend_from_slice(&[0; HEADER_LEN]);
    message.encode(out);
    match header.encode(out.len() - start - HEADER_LEN, data_len) {
        Ok(bytes) => {
            out[start..start + HEADER_LEN].copy_from_slice(&bytes);
            Ok(())
        }
        Err(error) => {
            out.truncate(start);
            Err(error)
        }
    }
}

/// Appends a response frame for request `request_id` that carries only
/// `response`'s status, ending the request. Use it to answer a request the
/// server could not decode; [`ErrorResponse`] explains the form.
///
/// # Errors
///
/// [`EncodeError`] if the message is over its limit. `out` is unchanged then.
pub fn encode_error(
    out: &mut Vec<u8>,
    api_key: ApiKey,
    api_version: u16,
    request_id: RequestId,
    response: &ErrorResponse<'_>,
) -> Result<(), EncodeError> {
    let header = Header::new(
        Kind::Response,
        Flags::END,
        api_key,
        api_version,
        request_id,
        0,
    );
    let start = out.len();
    out.extend_from_slice(&[0; HEADER_LEN]);
    response.encode(out);
    match header.encode(out.len() - start - HEADER_LEN, 0) {
        Ok(bytes) => {
            out[start..start + HEADER_LEN].copy_from_slice(&bytes);
            Ok(())
        }
        Err(error) => {
            out.truncate(start);
            Err(error)
        }
    }
}

/// The batches in a frame's `data`, each delimited by the `batch_len` in its
/// own header (ADR 0006).
///
/// Only the length is read here. Each batch still needs [`batch::decode`],
/// which checks everything else, before anything trusts it. After an error
/// the iterator ends.
#[derive(Clone, Debug)]
pub struct Batches<'a> {
    rest: &'a [u8],
    at: usize,
}

/// A `batch_len` that cannot be right: the data from that batch on cannot be
/// split into batches.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error(
    "the batch at byte {at} of the frame's data has length {batch_len}; a batch takes 104 bytes or more and {left} bytes are left"
)]
pub struct BatchesError {
    /// Where the batch starts in the data section.
    pub at: usize,
    /// The batch's `batch_len`, or 0 if its header is cut short.
    pub batch_len: u32,
    /// The bytes left in the data section from `at`.
    pub left: usize,
}

impl BatchesError {
    /// The code a server answers with.
    #[must_use]
    pub const fn code(&self) -> ErrorCode {
        ErrorCode::INVALID_BATCH
    }
}

/// Where `batch_len` sits in a batch header (ADR 0006).
const BATCH_LEN_AT: usize = 8;

impl<'a> Batches<'a> {
    /// The batches in `data`.
    #[must_use]
    pub const fn new(data: &'a [u8]) -> Self {
        Self { rest: data, at: 0 }
    }
}

impl<'a> Iterator for Batches<'a> {
    type Item = Result<&'a [u8], BatchesError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.rest.is_empty() {
            return None;
        }
        let left = self.rest.len();
        let batch_len = self
            .rest
            .get(BATCH_LEN_AT..)
            .and_then(<[u8]>::first_chunk::<4>)
            .map_or(0, |len| u32::from_le_bytes(*len));
        let len = to_usize(batch_len);
        if len < batch::MIN_BATCH_LEN || len > left {
            self.rest = &[];
            return Some(Err(BatchesError {
                at: self.at,
                batch_len,
                left,
            }));
        }
        let (batch, rest) = self.rest.split_at(len);
        self.rest = rest;
        self.at += len;
        Some(Ok(batch))
    }
}

#[cfg(test)]
mod tests;
