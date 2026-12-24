// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use std::io;
use std::net::SocketAddr;

use crate::BufResult;

/// A stream network, as seen by one shard.
///
/// Futures are not `Send`, for the same reason as [`Fs`](crate::Fs).
#[expect(
    async_fn_in_trait,
    reason = "shard executors are single-threaded; futures are never sent"
)]
pub trait Network {
    /// A bound listener.
    type Listener: Listener<Stream = Self::Stream>;
    /// A connected stream.
    type Stream: Stream;

    /// Binds a listener to `addr`. Port 0 picks a free port.
    async fn bind(&self, addr: SocketAddr) -> io::Result<Self::Listener>;

    /// Connects to `addr`.
    ///
    /// Fails with [`io::ErrorKind::ConnectionRefused`] when nothing listens there.
    async fn connect(&self, addr: SocketAddr) -> io::Result<Self::Stream>;
}

/// A listener that accepts incoming connections.
#[expect(
    async_fn_in_trait,
    reason = "shard executors are single-threaded; futures are never sent"
)]
pub trait Listener {
    /// A connected stream.
    type Stream: Stream;

    /// Waits for the next connection and returns it with the peer's address.
    async fn accept(&self) -> io::Result<(Self::Stream, SocketAddr)>;

    /// Returns the address this listener is bound to.
    ///
    /// # Errors
    ///
    /// Returns the operating system's error if the address cannot be read.
    fn local_addr(&self) -> io::Result<SocketAddr>;
}

/// A connected, bidirectional byte stream.
#[expect(
    async_fn_in_trait,
    reason = "shard executors are single-threaded; futures are never sent"
)]
pub trait Stream {
    /// Reads into the spare capacity of `buf`, after its current length.
    ///
    /// Waits until at least one byte is available. Returns the number of bytes
    /// read; 0 means the peer shut down its side or `buf` has no spare capacity.
    ///
    /// Dropping the future before it completes may lose bytes that were
    /// already read, so drop it only to give up on the stream.
    async fn read(&mut self, buf: Vec<u8>) -> BufResult<usize>;

    /// Writes a prefix of `buf` and returns its length, waiting while the peer
    /// is not reading (backpressure). Never returns `Ok(0)` for a non-empty buffer.
    async fn write(&mut self, buf: Vec<u8>) -> BufResult<usize>;

    /// Shuts down the write side; the peer then reads end of stream.
    async fn shutdown(&mut self) -> io::Result<()>;

    /// The local address of the connection: the address the peer reached.
    ///
    /// # Errors
    ///
    /// Returns the operating system's error if the socket cannot be read.
    fn local_addr(&self) -> io::Result<SocketAddr>;

    /// Splits the stream into two handles on the same connection, so that
    /// one task reads while another writes. Use the first only to read and
    /// the second only to write and shut down.
    ///
    /// The connection closes once both handles are dropped.
    #[must_use]
    fn split(self) -> (Self, Self)
    where
        Self: Sized;
}

/// Writes all of `buf`, retrying partial writes.
///
/// # Errors
///
/// Returns the first error from [`Stream::write`].
pub async fn write_all<S: Stream>(stream: &mut S, mut buf: Vec<u8>) -> BufResult<()> {
    let total = buf.len();
    let mut done = 0;
    while done < total {
        let rest = buf.split_off(done);
        let (result, rest) = stream.write(rest).await;
        buf.extend_from_slice(&rest);
        match result {
            Ok(0) => return (Err(io::ErrorKind::WriteZero.into()), buf),
            Ok(n) => done += n,
            Err(e) => return (Err(e), buf),
        }
    }
    (Ok(()), buf)
}
