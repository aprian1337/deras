// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::future::poll_fn;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::rc::Rc;
use std::task::{Poll, Waker};

use crate::{BufResult, Listener, Network, Stream};

/// Bytes a stream buffers in each direction before writes wait for the reader.
const PIPE_CAPACITY: usize = 64 * 1024;

/// First port handed out for port 0 binds and outgoing connections.
const FIRST_EPHEMERAL_PORT: u16 = 49_152;

/// An in-memory stream network.
///
/// Listeners and streams live in one process and one thread. Each direction
/// of a stream buffers up to 64 KiB; beyond that, writes wait until the peer
/// reads, as they would on a real socket. Clones share the same network.
#[derive(Clone, Debug, Default)]
pub struct MemNetwork {
    inner: Rc<RefCell<NetInner>>,
}

#[derive(Debug, Default)]
struct NetInner {
    listeners: BTreeMap<SocketAddr, Rc<RefCell<Backlog>>>,
    next_port: u16,
}

impl NetInner {
    fn ephemeral(&mut self, ip: IpAddr) -> io::Result<SocketAddr> {
        self.next_port = self.next_port.max(FIRST_EPHEMERAL_PORT);
        while self.next_port < u16::MAX {
            let addr = SocketAddr::new(ip, self.next_port);
            self.next_port += 1;
            if !self.listeners.contains_key(&addr) {
                return Ok(addr);
            }
        }
        Err(io::ErrorKind::AddrNotAvailable.into())
    }
}

#[derive(Debug, Default)]
struct Backlog {
    pending: VecDeque<(MemStream, SocketAddr)>,
    waker: Option<Waker>,
    closed: bool,
}

impl MemNetwork {
    /// Creates an empty network.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl Network for MemNetwork {
    type Listener = MemListener;
    type Stream = MemStream;

    async fn bind(&self, addr: SocketAddr) -> io::Result<MemListener> {
        let mut inner = self.inner.borrow_mut();
        let addr = if addr.port() == 0 {
            inner.ephemeral(addr.ip())?
        } else {
            addr
        };
        if inner.listeners.contains_key(&addr) {
            return Err(io::ErrorKind::AddrInUse.into());
        }
        let backlog = Rc::new(RefCell::new(Backlog::default()));
        inner.listeners.insert(addr, Rc::clone(&backlog));
        Ok(MemListener {
            network: Rc::clone(&self.inner),
            addr,
            backlog,
        })
    }

    async fn connect(&self, addr: SocketAddr) -> io::Result<MemStream> {
        let mut inner = self.inner.borrow_mut();
        let backlog = inner
            .listeners
            .get(&addr)
            .cloned()
            .ok_or(io::ErrorKind::ConnectionRefused)?;
        let local = inner.ephemeral(IpAddr::V4(Ipv4Addr::LOCALHOST))?;
        let (client, server) = MemStream::pair(local, addr);
        let mut backlog = backlog.borrow_mut();
        backlog.pending.push_back((server, local));
        if let Some(waker) = backlog.waker.take() {
            waker.wake();
        }
        Ok(client)
    }
}

/// A listener on a [`MemNetwork`]. Dropping it frees the address.
#[derive(Debug)]
pub struct MemListener {
    network: Rc<RefCell<NetInner>>,
    addr: SocketAddr,
    backlog: Rc<RefCell<Backlog>>,
}

impl Listener for MemListener {
    type Stream = MemStream;

    async fn accept(&self) -> io::Result<(MemStream, SocketAddr)> {
        poll_fn(|cx| {
            let mut backlog = self.backlog.borrow_mut();
            if let Some(conn) = backlog.pending.pop_front() {
                return Poll::Ready(Ok(conn));
            }
            if backlog.closed {
                return Poll::Ready(Err(io::ErrorKind::NotConnected.into()));
            }
            backlog.waker = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        Ok(self.addr)
    }
}

impl Drop for MemListener {
    fn drop(&mut self) {
        self.network.borrow_mut().listeners.remove(&self.addr);
        self.backlog.borrow_mut().closed = true;
    }
}

#[derive(Debug, Default)]
struct Pipe {
    bytes: VecDeque<u8>,
    writer_closed: bool,
    reader_closed: bool,
    reader: Option<Waker>,
    writer: Option<Waker>,
}

impl Pipe {
    fn wake_reader(&mut self) {
        if let Some(waker) = self.reader.take() {
            waker.wake();
        }
    }

    fn wake_writer(&mut self) {
        if let Some(waker) = self.writer.take() {
            waker.wake();
        }
    }
}

/// One end of an in-memory connection.
///
/// Dropping it closes both directions: the peer reads end of stream and its
/// writes fail with [`io::ErrorKind::BrokenPipe`]. After a
/// [`split`](Stream::split), that happens when both handles are dropped.
#[derive(Debug)]
pub struct MemStream {
    incoming: Rc<RefCell<Pipe>>,
    outgoing: Rc<RefCell<Pipe>>,
    local: SocketAddr,
    /// Shared by the handles of one end, to close it when the last drops.
    handles: Rc<()>,
}

impl MemStream {
    /// A connected pair: the first end at `a`, the second at `b`.
    fn pair(a: SocketAddr, b: SocketAddr) -> (Self, Self) {
        let a_to_b = Rc::new(RefCell::new(Pipe::default()));
        let b_to_a = Rc::new(RefCell::new(Pipe::default()));
        let a = Self {
            incoming: Rc::clone(&b_to_a),
            outgoing: Rc::clone(&a_to_b),
            local: a,
            handles: Rc::new(()),
        };
        let b = Self {
            incoming: a_to_b,
            outgoing: b_to_a,
            local: b,
            handles: Rc::new(()),
        };
        (a, b)
    }
}

impl Stream for MemStream {
    async fn read(&mut self, mut buf: Vec<u8>) -> BufResult<usize> {
        let spare = buf.capacity() - buf.len();
        if spare == 0 {
            return (Ok(0), buf);
        }
        let n = poll_fn(|cx| {
            let mut pipe = self.incoming.borrow_mut();
            if pipe.bytes.is_empty() {
                if pipe.writer_closed {
                    return Poll::Ready(0);
                }
                pipe.reader = Some(cx.waker().clone());
                return Poll::Pending;
            }
            let n = spare.min(pipe.bytes.len());
            buf.extend(pipe.bytes.drain(..n));
            pipe.wake_writer();
            Poll::Ready(n)
        })
        .await;
        (Ok(n), buf)
    }

    async fn write(&mut self, buf: Vec<u8>) -> BufResult<usize> {
        if buf.is_empty() {
            return (Ok(0), buf);
        }
        let result = poll_fn(|cx| {
            let mut pipe = self.outgoing.borrow_mut();
            if pipe.reader_closed || pipe.writer_closed {
                return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
            }
            let room = PIPE_CAPACITY - pipe.bytes.len();
            if room == 0 {
                pipe.writer = Some(cx.waker().clone());
                return Poll::Pending;
            }
            let n = room.min(buf.len());
            pipe.bytes.extend(&buf[..n]);
            pipe.wake_reader();
            Poll::Ready(Ok(n))
        })
        .await;
        (result, buf)
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        let mut pipe = self.outgoing.borrow_mut();
        pipe.writer_closed = true;
        pipe.wake_reader();
        Ok(())
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        Ok(self.local)
    }

    fn split(self) -> (Self, Self) {
        let other = Self {
            incoming: Rc::clone(&self.incoming),
            outgoing: Rc::clone(&self.outgoing),
            local: self.local,
            handles: Rc::clone(&self.handles),
        };
        (self, other)
    }
}

impl Drop for MemStream {
    fn drop(&mut self) {
        if Rc::strong_count(&self.handles) > 1 {
            return;
        }
        let mut out = self.outgoing.borrow_mut();
        out.writer_closed = true;
        out.wake_reader();
        drop(out);
        let mut inc = self.incoming.borrow_mut();
        inc.reader_closed = true;
        inc.bytes.clear();
        inc.wake_writer();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;

    use crate::contract;
    use crate::mem::block_on;

    #[test]
    fn passes_the_network_contract() {
        block_on(contract::network(&MemNetwork::new()));
    }

    #[test]
    fn writes_wait_for_the_reader_when_the_pipe_is_full() {
        let net = MemNetwork::new();
        block_on(async {
            let listener = net.bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
            let mut client = net.connect(listener.local_addr().unwrap()).await.unwrap();
            let (mut server, _) = listener.accept().await.unwrap();

            let big = vec![7u8; PIPE_CAPACITY + 10];
            let (n, big) = client.write(big).await;
            assert_eq!(
                n.unwrap(),
                PIPE_CAPACITY,
                "the write stops at the buffer limit"
            );

            let mut write = std::pin::pin!(client.write(big[PIPE_CAPACITY..].to_vec()));
            let waker = Waker::noop();
            let mut cx = std::task::Context::from_waker(waker);
            assert!(
                write.as_mut().poll(&mut cx).is_pending(),
                "a full pipe blocks the writer"
            );

            let (n, _) = server.read(Vec::with_capacity(100)).await;
            assert_eq!(n.unwrap(), 100);
            let Poll::Ready((n, _)) = write.as_mut().poll(&mut cx) else {
                panic!("reading made room, so the write completes");
            };
            assert_eq!(n.unwrap(), 10);
        });
    }

    /// Counts how often it is woken.
    struct CountingWaker(std::sync::atomic::AtomicUsize);

    impl std::task::Wake for CountingWaker {
        fn wake(self: std::sync::Arc<Self>) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    fn counting_waker() -> (std::sync::Arc<CountingWaker>, Waker) {
        let counter = std::sync::Arc::new(CountingWaker(std::sync::atomic::AtomicUsize::new(0)));
        let waker = Waker::from(std::sync::Arc::clone(&counter));
        (counter, waker)
    }

    fn woken(counter: &CountingWaker) -> usize {
        counter.0.load(std::sync::atomic::Ordering::Relaxed)
    }

    async fn connected(net: &MemNetwork) -> (MemStream, MemStream) {
        let listener = net.bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let client = net.connect(listener.local_addr().unwrap()).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        (client, server)
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "fills a whole pipe or port range, too slow to interpret; checks logic, not memory safety"
    )]
    fn each_direction_buffers_64_kib() {
        let net = MemNetwork::new();
        block_on(async {
            let (mut client, _server) = connected(&net).await;
            let (n, _) = client.write(vec![1; 100 * 1024]).await;
            assert_eq!(n.unwrap(), 64 * 1024);
        });
    }

    #[test]
    fn a_write_wakes_a_waiting_reader() {
        let net = MemNetwork::new();
        block_on(async {
            let (mut client, mut server) = connected(&net).await;
            let (counter, waker) = counting_waker();
            let mut cx = std::task::Context::from_waker(&waker);
            let mut read = std::pin::pin!(server.read(Vec::with_capacity(8)));
            assert!(read.as_mut().poll(&mut cx).is_pending());
            assert_eq!(woken(&counter), 0);
            client.write(b"hi".to_vec()).await.0.unwrap();
            assert_eq!(woken(&counter), 1, "the write wakes the reader");
        });
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "fills a whole pipe or port range, too slow to interpret; checks logic, not memory safety"
    )]
    fn a_read_wakes_a_waiting_writer() {
        let net = MemNetwork::new();
        block_on(async {
            let (mut client, mut server) = connected(&net).await;
            client.write(vec![1; PIPE_CAPACITY]).await.0.unwrap();
            let (counter, waker) = counting_waker();
            let mut cx = std::task::Context::from_waker(&waker);
            let mut write = std::pin::pin!(client.write(b"more".to_vec()));
            assert!(write.as_mut().poll(&mut cx).is_pending());
            assert_eq!(woken(&counter), 0);
            server.read(Vec::with_capacity(8)).await.0.unwrap();
            assert_eq!(woken(&counter), 1, "the read wakes the writer");
        });
    }

    #[test]
    fn a_read_fills_only_the_spare_capacity() {
        let net = MemNetwork::new();
        block_on(async {
            let (mut client, mut server) = connected(&net).await;
            client.write(vec![9; 100]).await.0.unwrap();
            let mut buf = Vec::with_capacity(16);
            buf.extend_from_slice(&[0; 4]);
            let spare = buf.capacity() - buf.len();
            let (n, buf) = server.read(buf).await;
            assert_eq!(n.unwrap(), spare);
            assert_eq!(buf.len(), 4 + spare);
        });
    }

    #[test]
    fn port_zero_binds_count_up_from_the_first_ephemeral_port() {
        let net = MemNetwork::new();
        block_on(async {
            let a = net.bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
            let b = net.bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
            assert_eq!(a.local_addr().unwrap().port(), FIRST_EPHEMERAL_PORT);
            assert_eq!(b.local_addr().unwrap().port(), FIRST_EPHEMERAL_PORT + 1);
        });
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "fills a whole pipe or port range, too slow to interpret; checks logic, not memory safety"
    )]
    fn ephemeral_ports_run_out_below_the_last_port() {
        let net = MemNetwork::new();
        block_on(async {
            let mut listeners = Vec::new();
            loop {
                match net.bind("127.0.0.1:0".parse().unwrap()).await {
                    Ok(listener) => listeners.push(listener),
                    Err(e) => {
                        assert_eq!(e.kind(), io::ErrorKind::AddrNotAvailable);
                        break;
                    }
                }
            }
            assert_eq!(
                listeners.len(),
                usize::from(u16::MAX - FIRST_EPHEMERAL_PORT)
            );
            let last = listeners.last().unwrap().local_addr().unwrap().port();
            assert_eq!(last, u16::MAX - 1);
        });
    }

    #[test]
    fn dropping_a_stream_breaks_the_peer() {
        let net = MemNetwork::new();
        block_on(async {
            let listener = net.bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
            let client = net.connect(listener.local_addr().unwrap()).await.unwrap();
            let (mut server, _) = listener.accept().await.unwrap();
            drop(client);
            assert_eq!(server.read(Vec::with_capacity(8)).await.0.unwrap(), 0);
            let (result, _) = server.write(b"x".to_vec()).await;
            assert_eq!(result.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        });
    }

    #[test]
    fn dropping_a_listener_frees_its_address() {
        let net = MemNetwork::new();
        block_on(async {
            let addr: SocketAddr = "127.0.0.1:7000".parse().unwrap();
            let listener = net.bind(addr).await.unwrap();
            drop(listener);
            let err = net.connect(addr).await.unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::ConnectionRefused);
            assert!(net.bind(addr).await.is_ok());
        });
    }
}
