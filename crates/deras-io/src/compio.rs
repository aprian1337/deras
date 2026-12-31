// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The production driver, on compio (ADR 0003).
//!
//! With both `io_uring` and polling built in, compio's fusion driver picks
//! `io_uring` when the kernel allows it and polling otherwise. [`runtime`] can
//! force either, which CI uses to run the contract tests on both.

use std::ffi::OsString;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use compio::BufResult as CompioBufResult;
use compio::buf::{IntoInner, IoBuf};
use compio::driver::{DriverType, ProactorBuilder};
use compio::io::{AsyncRead, AsyncReadAt, AsyncWrite, AsyncWriteAt};
use compio::runtime::{Runtime, RuntimeBuilder};

use crate::direct::{self, DirectBuf};
use crate::{BufResult, File, Fs, Listener, Network, OpenMode, SeededRng, Space, Stream};

/// Which I/O backend a shard runtime uses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Driver {
    /// `io_uring` where the kernel allows it, polling otherwise.
    Auto,
    /// `io_uring` only; building the runtime fails where it is unavailable.
    IoUring,
    /// The readiness-based polling driver (epoll, kqueue).
    Polling,
}

/// The backend a runtime actually selected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActiveDriver {
    /// `io_uring`.
    IoUring,
    /// Readiness-based polling.
    Polling,
    /// Windows I/O completion ports.
    Iocp,
}

impl ActiveDriver {
    /// A short name for logs and metrics.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::IoUring => "io_uring",
            Self::Polling => "polling",
            Self::Iocp => "iocp",
        }
    }
}

/// Builds a single-threaded runtime with the requested backend.
///
/// # Errors
///
/// Returns the operating system's error, for example when `io_uring` is forced
/// on a kernel or container that blocks it.
pub fn runtime(driver: Driver) -> io::Result<Runtime> {
    tuned(driver, |_| {})
}

/// Like [`runtime`], with the runtime's thread pinned to CPU `core`.
///
/// # Errors
///
/// As for [`runtime`].
pub fn pinned_runtime(driver: Driver, core: usize) -> io::Result<Runtime> {
    tuned(driver, |builder| {
        builder.thread_affinity(std::collections::HashSet::from([core]));
    })
}

/// Builds a runtime that asks the kernel to finish its work on what was
/// submitted when the thread next enters it. By default the kernel interrupts
/// the thread for that, which costs a busy shard about a tenth of its time.
/// Kernels before 5.19 refuse, and get a runtime without it.
fn tuned(driver: Driver, set: impl Fn(&mut RuntimeBuilder)) -> io::Result<Runtime> {
    let build = |is_cooperative| {
        let mut builder = builder(driver, is_cooperative);
        set(&mut builder);
        builder.build()
    };
    if driver != Driver::Polling
        && let Ok(runtime) = build(true)
        && runtime.driver_type() == DriverType::IoUring
    {
        return Ok(runtime);
    }
    build(false)
}

fn builder(driver: Driver, is_cooperative: bool) -> RuntimeBuilder {
    let mut proactor = ProactorBuilder::new();
    proactor
        .coop_taskrun(is_cooperative)
        .taskrun_flag(is_cooperative);
    match driver {
        Driver::Auto => {}
        Driver::IoUring => {
            proactor.driver_type(DriverType::IoUring);
        }
        Driver::Polling => {
            proactor.driver_type(DriverType::Poll);
        }
    }
    let mut builder = RuntimeBuilder::new();
    builder.with_proactor(proactor);
    builder
}

/// Returns the backend a runtime selected.
#[must_use]
pub fn active_driver(runtime: &Runtime) -> ActiveDriver {
    match runtime.driver_type() {
        DriverType::IoUring => ActiveDriver::IoUring,
        DriverType::Poll => ActiveDriver::Polling,
        DriverType::IOCP => ActiveDriver::Iocp,
    }
}

/// Creates a generator seeded from the operating system's entropy.
///
/// # Errors
///
/// Returns an error if the operating system cannot provide entropy.
pub fn os_seeded_rng() -> io::Result<SeededRng> {
    let seed = getrandom::u64().map_err(io::Error::other)?;
    Ok(SeededRng::new(seed))
}

/// Files under one root directory.
#[derive(Clone, Debug)]
pub struct CompioFs {
    root: PathBuf,
    /// Whether files are never opened for direct I/O.
    #[cfg_attr(
        not(target_os = "linux"),
        expect(dead_code, reason = "only Linux has direct I/O here")
    )]
    buffered: bool,
}

impl CompioFs {
    /// Resolves every path relative to `root`.
    #[must_use]
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            buffered: false,
        }
    }

    /// The same files, always through the kernel's page cache, as on a file
    /// system without direct I/O.
    #[must_use]
    pub fn buffered(self) -> Self {
        Self {
            buffered: true,
            ..self
        }
    }
}

impl Fs for CompioFs {
    type File = CompioFile;

    async fn open(&self, path: &Path, mode: OpenMode) -> io::Result<CompioFile> {
        let mut options = compio::fs::OpenOptions::new();
        options.read(true).write(true);
        match mode {
            OpenMode::Existing => {}
            OpenMode::Create => {
                options.create(true);
            }
            OpenMode::CreateNew => {
                options.create_new(true);
            }
        }
        let file = options.open(self.root.join(path)).await?;
        Ok(CompioFile {
            file,
            direct: false,
        })
    }

    /// On Linux, opens with `O_DIRECT` and checks with `statx` that the file
    /// system takes direct I/O aligned to
    /// [`DIRECT_ALIGN`](crate::DIRECT_ALIGN). Where it does not (`tmpfs`
    /// before Linux 6.6, a device with blocks over 4 KiB), and on other
    /// platforms, the file is opened for ordinary I/O instead.
    async fn open_direct(&self, path: &Path) -> io::Result<CompioFile> {
        let path = self.root.join(path);
        #[cfg(target_os = "linux")]
        if !self.buffered {
            let mut options = compio::fs::OpenOptions::new();
            options
                .read(true)
                .write(true)
                .custom_flags(linux::o_direct());
            match options.open(&path).await {
                Ok(file) if linux::takes_direct_io(&file) => {
                    return Ok(CompioFile { file, direct: true });
                }
                // The file system has no direct I/O for this file: use the
                // page cache.
                Ok(_) => {}
                Err(e) if linux::refuses_direct(&e) => {}
                Err(e) => return Err(e),
            }
        }
        let file = compio::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .await?;
        Ok(CompioFile {
            file,
            direct: false,
        })
    }

    async fn remove(&self, path: &Path) -> io::Result<()> {
        compio::fs::remove_file(self.root.join(path)).await
    }

    async fn list(&self, dir: &Path) -> io::Result<Vec<OsString>> {
        // compio has no directory reads; it runs blocking metadata calls such
        // as `set_len` on its blocking pool the same way. Listing happens when
        // a partition opens, never on the produce or fetch path.
        let dir = self.root.join(dir);
        compio::runtime::spawn_blocking(move || -> io::Result<Vec<OsString>> {
            let mut names = Vec::new();
            for entry in std::fs::read_dir(dir)? {
                let entry = entry?;
                if entry.file_type()?.is_file() {
                    names.push(entry.file_name());
                }
            }
            names.sort();
            Ok(names)
        })
        .await
        .map_err(|e| io::Error::other(format!("listing a directory failed: {e:?}")))?
    }

    async fn list_dirs(&self, dir: &Path) -> io::Result<Vec<OsString>> {
        // As for `list`: only when partitions and streams open, never on the
        // produce or fetch path.
        let dir = self.root.join(dir);
        compio::runtime::spawn_blocking(move || -> io::Result<Vec<OsString>> {
            let mut names = Vec::new();
            for entry in std::fs::read_dir(dir)? {
                let entry = entry?;
                if entry.file_type()?.is_dir() {
                    names.push(entry.file_name());
                }
            }
            names.sort();
            Ok(names)
        })
        .await
        .map_err(|e| io::Error::other(format!("listing a directory failed: {e:?}")))?
    }

    async fn create_dir(&self, path: &Path) -> io::Result<()> {
        compio::fs::create_dir(self.root.join(path)).await
    }

    async fn remove_dir(&self, path: &Path) -> io::Result<()> {
        compio::fs::remove_dir(self.root.join(path)).await
    }

    async fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        compio::fs::rename(self.root.join(from), self.root.join(to)).await
    }

    async fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        let dir = self.root.join(dir);
        compio::runtime::spawn_blocking(move || sync_dir_blocking(&dir))
            .await
            .map_err(|e| io::Error::other(format!("syncing a directory failed: {e:?}")))?
    }

    async fn space(&self, path: &Path) -> io::Result<Space> {
        // One `statvfs` on the blocking pool, as for directory syncs: the
        // node reads it about once a second, never once per write.
        let path = self.root.join(path);
        compio::runtime::spawn_blocking(move || space_blocking(&path))
            .await
            .map_err(|e| io::Error::other(format!("reading free space failed: {e:?}")))?
    }
}

/// Reads the size and free space of the file system holding `path`.
///
/// Sizes are counted in fragments, `f_frsize`, as POSIX defines them; free
/// space is `f_bavail`, what an unprivileged process can still write.
fn space_blocking(path: &Path) -> io::Result<Space> {
    #[cfg(unix)]
    {
        let stat = rustix::fs::statvfs(path)?;
        let total = stat.f_blocks.saturating_mul(stat.f_frsize);
        let available = stat.f_bavail.saturating_mul(stat.f_frsize);
        Ok(Space::new(total, available))
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Err(io::ErrorKind::Unsupported.into())
    }
}

/// Syncs a directory so the names in it are durable.
///
/// On Unix a directory is opened read-only and synced like a file. Windows
/// cannot open a directory that way, and NTFS journals name changes itself,
/// so there it only checks that the directory exists.
fn sync_dir_blocking(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        std::fs::File::open(dir)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        if std::fs::metadata(dir)?.is_dir() {
            Ok(())
        } else {
            Err(io::ErrorKind::NotADirectory.into())
        }
    }
}

/// Direct I/O on Linux.
#[cfg(target_os = "linux")]
mod linux {
    use std::io;

    use rustix::fs::{AtFlags, OFlags, StatxFlags, statx};

    use crate::DIRECT_ALIGN;

    /// The `O_DIRECT` flag, as compio's open options take it.
    pub(super) fn o_direct() -> i32 {
        i32::try_from(OFlags::DIRECT.bits())
            .unwrap_or_else(|_| unreachable!("open flags fit in an i32"))
    }

    /// Whether `open` failed because the file system has no direct I/O.
    pub(super) fn refuses_direct(e: &io::Error) -> bool {
        e.raw_os_error() == Some(rustix::io::Errno::INVAL.raw_os_error())
    }

    /// Whether direct I/O aligned to [`DIRECT_ALIGN`] works on `file`.
    ///
    /// Linux 6.1 and later report the alignment direct I/O needs; 0 means
    /// the file has none. An older kernel reports nothing,
    /// and then the `O_DIRECT` open having succeeded is all there is to go
    /// on: every common device has blocks of 512 or 4096 bytes.
    pub(super) fn takes_direct_io(file: &compio::fs::File) -> bool {
        statx(file, "", AtFlags::EMPTY_PATH, StatxFlags::DIOALIGN).map_or(true, |stat| {
            alignment_fits(
                stat.stx_mask,
                stat.stx_dio_offset_align,
                stat.stx_dio_mem_align,
            )
        })
    }

    /// Whether `statx`'s answer allows direct reads aligned to
    /// [`DIRECT_ALIGN`]: `mask` says which fields the kernel filled in.
    pub(super) fn alignment_fits(mask: u32, offset_align: u32, mem_align: u32) -> bool {
        if !StatxFlags::from_bits_retain(mask).contains(StatxFlags::DIOALIGN) {
            return true;
        }
        let fits = |align: u32| align != 0 && align as usize <= DIRECT_ALIGN;
        fits(offset_align) && fits(mem_align)
    }
}

/// An open file on a compio runtime.
#[derive(Debug)]
pub struct CompioFile {
    file: compio::fs::File,
    /// Opened with `O_DIRECT`.
    direct: bool,
}

impl File for CompioFile {
    async fn read_at(&self, buf: Vec<u8>, pos: u64) -> BufResult<usize> {
        if buf.len() == buf.capacity() {
            return (Ok(0), buf);
        }
        let start = buf.len();
        let CompioBufResult(result, slice) = self.file.read_at(buf.slice(start..), pos).await;
        (result, slice.into_inner())
    }

    async fn write_at(&self, buf: Vec<u8>, pos: u64) -> BufResult<usize> {
        let mut file = &self.file;
        let CompioBufResult(result, buf) = file.write_at(buf, pos).await;
        (result, buf)
    }

    async fn sync_data(&self) -> io::Result<()> {
        self.file.sync_data().await
    }

    async fn size(&self) -> io::Result<u64> {
        Ok(self.file.metadata().await?.len())
    }

    async fn set_len(&self, len: u64) -> io::Result<()> {
        self.file.set_len(len).await
    }

    async fn read_direct(
        &self,
        mut buf: DirectBuf,
        pos: u64,
        len: usize,
    ) -> (io::Result<usize>, DirectBuf) {
        buf.clear();
        if !direct::is_aligned(pos, len) || len > buf.capacity() {
            return (Err(io::ErrorKind::InvalidInput.into()), buf);
        }
        let (bytes, pad, capacity) = buf.into_parts();
        // The kernel reads into the aligned window and nothing else.
        let CompioBufResult(result, slice) =
            self.file.read_at(bytes.slice(pad..pad + len), pos).await;
        (
            result,
            DirectBuf::from_parts(slice.into_inner(), pad, capacity),
        )
    }

    async fn write_direct(
        &self,
        buf: DirectBuf,
        from: usize,
        pos: u64,
    ) -> (io::Result<usize>, DirectBuf) {
        // `from` and the end both on a block are a whole number of blocks.
        let aligned = direct::is_aligned(pos, buf.filled().len()) && direct::is_aligned(0, from);
        if self.direct && !aligned {
            return (Err(io::ErrorKind::InvalidInput.into()), buf);
        }
        let (bytes, pad, capacity) = buf.into_parts();
        let mut file = &self.file;
        let CompioBufResult(result, slice) = file.write_at(bytes.slice(pad + from..), pos).await;
        (
            result,
            DirectBuf::from_parts(slice.into_inner(), pad, capacity),
        )
    }

    fn is_direct(&self) -> bool {
        self.direct
    }
}

/// TCP on a compio runtime.
#[derive(Clone, Copy, Debug, Default)]
pub struct CompioNetwork;

impl Network for CompioNetwork {
    type Listener = CompioListener;
    type Stream = CompioStream;

    async fn bind(&self, addr: SocketAddr) -> io::Result<CompioListener> {
        compio::net::TcpListener::bind(addr)
            .await
            .map(CompioListener)
    }

    async fn connect(&self, addr: SocketAddr) -> io::Result<CompioStream> {
        let stream = compio::net::TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;
        Ok(CompioStream(stream))
    }
}

/// How many connections the kernel queues for a listener before `accept`.
const BACKLOG: i32 = 1024;

/// Binds a listener outside any runtime, for a thread to adopt with
/// [`CompioListener::from_std`].
///
/// With `shared`, the socket sets `SO_REUSEPORT` before binding, so every
/// shard can bind its own socket to the same port and the kernel spreads new
/// connections across them. Bind the first with the configured port, then the
/// others with the port it got, which differs when the configured one is 0.
///
/// # Errors
///
/// Returns the operating system's error, such as
/// [`io::ErrorKind::AddrInUse`]. `shared` fails with
/// [`io::ErrorKind::Unsupported`] where the platform has no `SO_REUSEPORT`.
pub fn bind_std(addr: SocketAddr, shared: bool) -> io::Result<std::net::TcpListener> {
    use socket2::{Domain, Protocol, Socket, Type};

    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
    socket.set_reuse_address(true)?;
    if shared {
        set_reuse_port(&socket)?;
    }
    socket.bind(&addr.into())?;
    socket.listen(BACKLOG)?;
    Ok(socket.into())
}

/// Sets `SO_REUSEPORT` where the platform has it. One function holds both
/// versions, so the one that compiles is the one that is tested.
fn set_reuse_port(socket: &socket2::Socket) -> io::Result<()> {
    #[cfg(all(
        unix,
        not(any(target_os = "solaris", target_os = "illumos", target_os = "cygwin"))
    ))]
    return socket.set_reuse_port(true);
    #[cfg(not(all(
        unix,
        not(any(target_os = "solaris", target_os = "illumos", target_os = "cygwin"))
    )))]
    {
        let _ = socket;
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "this platform cannot share a port between sockets (SO_REUSEPORT)",
        ))
    }
}

/// A TCP listener on a compio runtime.
#[derive(Debug)]
pub struct CompioListener(compio::net::TcpListener);

impl CompioListener {
    /// Adopts a listener from [`bind_std`]. Call it on the runtime's thread,
    /// inside the runtime.
    ///
    /// # Errors
    ///
    /// Returns the operating system's error if the runtime cannot register it.
    pub fn from_std(listener: std::net::TcpListener) -> io::Result<Self> {
        listener.set_nonblocking(true)?;
        compio::net::TcpListener::from_std(listener).map(Self)
    }
}

impl Listener for CompioListener {
    type Stream = CompioStream;

    async fn accept(&self) -> io::Result<(CompioStream, SocketAddr)> {
        let (stream, peer) = self.0.accept().await?;
        // Responses are small and written whole; Nagle's delay would only add latency.
        stream.set_nodelay(true)?;
        Ok((CompioStream(stream), peer))
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }
}

/// A TCP connection on a compio runtime, with `TCP_NODELAY` set.
#[derive(Debug)]
pub struct CompioStream(compio::net::TcpStream);

impl Stream for CompioStream {
    async fn read(&mut self, buf: Vec<u8>) -> BufResult<usize> {
        if buf.len() == buf.capacity() {
            return (Ok(0), buf);
        }
        let start = buf.len();
        let CompioBufResult(result, slice) = self.0.read(buf.slice(start..)).await;
        (result, slice.into_inner())
    }

    async fn write(&mut self, buf: Vec<u8>) -> BufResult<usize> {
        let CompioBufResult(result, buf) = self.0.write(buf).await;
        (result, buf)
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        self.0.shutdown().await
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }

    fn split(self) -> (Self, Self) {
        let (read, write) = self.0.into_split();
        (Self(read), Self(write))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::write_all;

    #[test]
    fn drivers_have_stable_names() {
        // These names appear in logs and metric labels, so dashboards depend on them.
        assert_eq!(ActiveDriver::IoUring.as_str(), "io_uring");
        assert_eq!(ActiveDriver::Polling.as_str(), "polling");
        assert_eq!(ActiveDriver::Iocp.as_str(), "iocp");
    }
    use crate::contract;

    fn temp_root(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("deras-io-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn contracts(driver: Driver, name: &str) {
        let rt = runtime(driver).unwrap();
        let root = temp_root(name);
        rt.block_on(contract::fs(&CompioFs::new(&root)));
        rt.block_on(contract::fs(&CompioFs::new(&root).buffered()));
        rt.block_on(contract::network(&CompioNetwork));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn polling_driver_passes_the_contracts() {
        contracts(Driver::Polling, "polling");
        assert_eq!(
            active_driver(&runtime(Driver::Polling).unwrap()),
            ActiveDriver::Polling
        );
    }

    /// Runs where `io_uring` is available. CI sets ``DERAS_REQUIRE_IO_URING=1`` on Linux
    /// so that a runner without `io_uring` fails instead of skipping.
    #[cfg(target_os = "linux")]
    #[test]
    #[expect(
        clippy::print_stderr,
        reason = "the skip must be visible in the test output"
    )]
    fn io_uring_driver_passes_the_contracts() {
        let required = std::env::var("DERAS_REQUIRE_IO_URING").is_ok_and(|v| v == "1");
        match runtime(Driver::IoUring) {
            Ok(rt) => assert_eq!(active_driver(&rt), ActiveDriver::IoUring),
            Err(e) if !required => {
                eprintln!("skipping: io_uring unavailable here ({e})");
                return;
            }
            Err(e) => panic!("io_uring is required but unavailable: {e}"),
        }
        contracts(Driver::IoUring, "io-uring");
    }

    #[cfg(unix)]
    #[test]
    fn shared_listeners_bind_one_port() {
        let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let first = bind_std(any, true).unwrap();
        let addr = first.local_addr().unwrap();
        let second = bind_std(addr, true).unwrap();
        assert_eq!(second.local_addr().unwrap(), addr);
        // Some kernels let a second socket bind without the option too, so
        // check the option itself.
        assert!(socket2::SockRef::from(&second).reuse_port().unwrap());
        drop(second);

        let alone = bind_std(any, false).unwrap();
        assert!(!socket2::SockRef::from(&alone).reuse_port().unwrap());
        let err = bind_std(alone.local_addr().unwrap(), true).unwrap_err();
        assert_eq!(
            err.kind(),
            io::ErrorKind::AddrInUse,
            "a port bound without sharing stays exclusive"
        );

        runtime(Driver::Polling).unwrap().block_on(async {
            let listener = CompioListener::from_std(first).unwrap();
            assert_eq!(listener.local_addr().unwrap(), addr);
            let mut client = CompioNetwork.connect(addr).await.unwrap();
            let (mut server, _) = listener.accept().await.unwrap();
            assert_eq!(server.local_addr().unwrap(), addr);
            assert!(
                server.0.nodelay().unwrap(),
                "accepted streams send without delay"
            );
            write_all(&mut client, b"hi".to_vec()).await.0.unwrap();
            let (n, buf) = server.read(Vec::with_capacity(2)).await;
            assert_eq!((n.unwrap(), buf.as_slice()), (2, &b"hi"[..]));
        });
    }

    /// Where the temporary directory's file system takes direct reads, the
    /// handle really is opened with `O_DIRECT`, and reports it.
    #[cfg(target_os = "linux")]
    #[test]
    fn direct_io_uses_o_direct_where_the_file_system_allows() {
        let root = temp_root("direct");
        std::fs::write(root.join("blocks"), vec![7u8; 2 * crate::DIRECT_ALIGN]).unwrap();
        let rt = runtime(Driver::Polling).unwrap();
        let file = rt
            .block_on(CompioFs::new(&root).open_direct(Path::new("blocks")))
            .unwrap();
        let buffered = rt.block_on(
            CompioFs::new(&root)
                .buffered()
                .open_direct(Path::new("blocks")),
        );
        assert!(!buffered.unwrap().is_direct());
        let flags = rustix::fs::fcntl_getfl(&file.file).unwrap();
        assert_eq!(
            flags.contains(rustix::fs::OFlags::DIRECT),
            file.is_direct(),
            "is_direct reports the flag the descriptor carries"
        );
        assert_eq!(
            file.is_direct(),
            linux::takes_direct_io(&file.file),
            "a file system that takes direct I/O gets it"
        );
        let (n, buf) = rt.block_on(file.read_direct(
            DirectBuf::new(crate::DIRECT_ALIGN),
            crate::DIRECT_ALIGN as u64,
            crate::DIRECT_ALIGN,
        ));
        assert_eq!(n.unwrap(), crate::DIRECT_ALIGN);
        assert!(buf.filled().iter().all(|&b| b == 7));
        let (n, buf) = rt.block_on(file.write_direct(buf, 0, 1));
        if file.is_direct() {
            for refused in [n, rt.block_on(file.write_direct(buf, 1, 0)).0] {
                let e = refused.unwrap_err();
                assert_eq!(e.kind(), io::ErrorKind::InvalidInput);
                assert_eq!(e.raw_os_error(), None, "the kernel is not asked");
            }
        } else {
            assert_eq!(n.unwrap(), crate::DIRECT_ALIGN);
        }
        drop(file);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn direct_reads_need_alignments_the_buffers_meet() {
        use rustix::fs::StatxFlags;
        let told = StatxFlags::DIOALIGN.bits() | StatxFlags::SIZE.bits();
        let align = u32::try_from(crate::DIRECT_ALIGN).unwrap();
        assert!(
            linux::alignment_fits(StatxFlags::SIZE.bits(), 0, 0),
            "a kernel that reports no alignment is taken at the open's word"
        );
        assert!(linux::alignment_fits(told, 512, 512));
        assert!(linux::alignment_fits(told, align, 4));
        assert!(!linux::alignment_fits(told, 0, 0), "0 means no direct I/O");
        assert!(!linux::alignment_fits(told, 0, 512));
        assert!(!linux::alignment_fits(told, 512, 0));
        assert!(!linux::alignment_fits(told, 2 * align, 512));
        assert!(!linux::alignment_fits(told, 512, 2 * align));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn only_einval_means_no_direct_io() {
        let einval = io::Error::from_raw_os_error(rustix::io::Errno::INVAL.raw_os_error());
        assert!(linux::refuses_direct(&einval));
        let enoent = io::Error::from_raw_os_error(rustix::io::Errno::NOENT.raw_os_error());
        assert!(!linux::refuses_direct(&enoent));
    }

    #[test]
    fn os_seeded_generators_differ() {
        use crate::Rng;
        let mut a = os_seeded_rng().unwrap();
        let mut b = os_seeded_rng().unwrap();
        assert_ne!(a.next_u64(), b.next_u64());
    }
}
