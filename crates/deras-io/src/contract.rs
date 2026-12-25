// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Behaviour every implementation of the I/O traits must show.
//!
//! The in-memory implementations and the runtime drivers run the same checks,
//! so code tested against the former behaves the same on the latter.

use std::io;
use std::net::SocketAddr;
use std::path::Path;

use crate::{
    DIRECT_ALIGN, DirectBuf, File, Fs, Listener, Network, OpenMode, Stream, write_all, write_all_at,
};

async fn read_all_at<F: File>(file: &F, pos: u64, len: usize) -> Vec<u8> {
    let mut buf = Vec::with_capacity(len);
    loop {
        let start = buf.len();
        let (n, b) = file.read_at(buf, pos + start as u64).await;
        buf = b;
        if n.unwrap() == 0 {
            return buf;
        }
    }
}

/// Lists the root while it holds `contract-file` and one more file.
async fn listing<F: Fs>(fs: &F) {
    let other = fs
        .open(Path::new("contract-other"), OpenMode::CreateNew)
        .await
        .unwrap();
    assert_eq!(
        fs.list(Path::new("")).await.unwrap(),
        ["contract-file", "contract-other"],
        "list names the files, sorted"
    );
    drop(other);
    fs.remove(Path::new("contract-other")).await.unwrap();
}

/// Direct reads of `contract-file` after it was filled through another handle.
async fn direct_reads<F: Fs>(fs: &F, file: &F::File) {
    let len = 2 * DIRECT_ALIGN + 100;
    let data: Vec<u8> = (0..len).map(|i| u8::try_from(i % 251).unwrap()).collect();
    write_all_at(file, data.clone(), 0).await.0.unwrap();
    file.set_len(len as u64).await.unwrap();

    let err = fs
        .open_direct(Path::new("contract-missing"))
        .await
        .err()
        .unwrap();
    assert_eq!(
        err.kind(),
        io::ErrorKind::NotFound,
        "direct open of a missing file"
    );

    let direct = fs.open_direct(Path::new("contract-file")).await.unwrap();
    let buf = DirectBuf::new(4 * DIRECT_ALIGN);

    let (n, buf) = direct.read_direct(buf, 0, 2 * DIRECT_ALIGN).await;
    let n = n.unwrap();
    assert!(n > 0, "an aligned read makes progress");
    assert_eq!(buf.filled(), &data[..n], "unsynced writes are visible");

    // A read shorter than the window reads its length and no further, though
    // the file and the window both hold more.
    let (n, buf) = direct.read_direct(buf, 0, DIRECT_ALIGN).await;
    let n = n.unwrap();
    assert!(n > 0);
    assert!(n <= DIRECT_ALIGN, "a read stays within its length");
    assert_eq!(buf.filled(), &data[..n]);

    let (n, buf) = direct
        .read_direct(buf, DIRECT_ALIGN as u64, 2 * DIRECT_ALIGN)
        .await;
    let n = n.unwrap();
    assert!(n > 0);
    assert!(n <= 2 * DIRECT_ALIGN, "a read stays within its length");
    assert_eq!(buf.filled(), &data[DIRECT_ALIGN..DIRECT_ALIGN + n]);

    let (n, buf) = direct
        .read_direct(buf, 2 * DIRECT_ALIGN as u64, DIRECT_ALIGN)
        .await;
    assert_eq!(n.unwrap(), 100, "a read at the end of the file is short");
    assert_eq!(buf.filled(), &data[2 * DIRECT_ALIGN..]);

    let (n, buf) = direct
        .read_direct(buf, 4 * DIRECT_ALIGN as u64, DIRECT_ALIGN)
        .await;
    assert_eq!(n.unwrap(), 0, "reading past the end returns nothing");
    assert_eq!(
        buf.filled(),
        &[] as &[u8],
        "an empty read leaves nothing behind"
    );

    for (pos, len, what) in [
        (1, DIRECT_ALIGN, "a position off the block size"),
        (0, DIRECT_ALIGN + 1, "a length off the block size"),
        (0, 5 * DIRECT_ALIGN, "a length over the capacity"),
    ] {
        let (n, back) = direct
            .read_direct(DirectBuf::new(4 * DIRECT_ALIGN), pos, len)
            .await;
        assert_eq!(n.unwrap_err().kind(), io::ErrorKind::InvalidInput, "{what}");
        assert_eq!(back.filled(), &[] as &[u8], "{what} reads nothing");
    }
    drop(buf);

    direct_writes(file, &direct).await;
    direct_writes(file, file).await;
    drop(direct);
    file.set_len(7).await.unwrap();
    write_all_at(file, b"hello\0\0".to_vec(), 0)
        .await
        .0
        .unwrap();
}

/// Writes through `direct` what `file`, another handle, then reads.
async fn direct_writes<T: File>(file: &T, direct: &T) {
    let block = DIRECT_ALIGN as u64;
    file.set_len(3 * block).await.unwrap();
    // Read first, so that a page cache there is holds the old bytes.
    read_all_at(file, 0, 3 * DIRECT_ALIGN).await;
    let mut buf = DirectBuf::new(4 * DIRECT_ALIGN);
    buf.push(&[1; DIRECT_ALIGN]);
    buf.push(&[2; DIRECT_ALIGN + 1]);
    buf.pad_to(3 * DIRECT_ALIGN);
    // The second block on.
    let (mut from, mut pos) = (DIRECT_ALIGN, block);
    while from < buf.filled().len() {
        let (n, back) = direct.write_direct(buf, from, pos).await;
        let n = n.unwrap();
        assert!(n > 0, "an aligned write makes progress");
        buf = back;
        from += n;
        pos += n as u64;
    }
    assert_eq!(buf.filled().len(), 3 * DIRECT_ALIGN, "the buffer is whole");
    let read = read_all_at(file, block, 2 * DIRECT_ALIGN).await;
    assert!(
        read == buf.filled()[DIRECT_ALIGN..],
        "other handles read it"
    );
    if !direct.is_direct() {
        return;
    }
    for (from, pos, what) in [
        (0, 1, "a position off the block size"),
        (1, 0, "a start off the block size"),
    ] {
        let (n, back) = direct.write_direct(buf, from, pos).await;
        assert_eq!(n.unwrap_err().kind(), io::ErrorKind::InvalidInput, "{what}");
        buf = back;
    }
    buf.keep(0..1);
    let (n, _) = direct.write_direct(buf, 0, 0).await;
    let kind = n.unwrap_err().kind();
    assert_eq!(kind, io::ErrorKind::InvalidInput, "a part of a block");
    let same = read_all_at(file, block, 2 * DIRECT_ALIGN).await;
    assert!(same == read, "a refused write changes nothing");
}

/// Creates, fills, renames, syncs and removes directories, then reads the
/// free space of the disk they were on.
async fn directories<F: Fs>(fs: &F) {
    let kind = |result: io::Result<()>| result.unwrap_err().kind();
    let root = Path::new("");
    let dir = Path::new("contract-dir");
    let missing = fs
        .open(&dir.join("f"), OpenMode::Create)
        .await
        .err()
        .unwrap();
    assert_eq!(
        missing.kind(),
        io::ErrorKind::NotFound,
        "a file needs its directory"
    );
    assert_eq!(
        fs.list(dir).await.unwrap_err().kind(),
        io::ErrorKind::NotFound,
        "listing a missing directory"
    );

    fs.create_dir(dir).await.unwrap();
    assert_eq!(kind(fs.create_dir(dir).await), io::ErrorKind::AlreadyExists);
    fs.create_dir(&dir.join("sub")).await.unwrap();
    let file = fs.open(&dir.join("f"), OpenMode::CreateNew).await.unwrap();
    write_all_at(&file, b"moved".to_vec(), 0).await.0.unwrap();
    file.sync_data().await.unwrap();
    fs.sync_dir(dir).await.unwrap();
    fs.sync_dir(root).await.unwrap();
    assert_eq!(fs.list(dir).await.unwrap(), ["f"], "list skips directories");
    assert_eq!(fs.list_dirs(dir).await.unwrap(), ["sub"]);
    assert_eq!(fs.list_dirs(root).await.unwrap(), ["contract-dir"]);
    assert_eq!(
        kind(fs.remove_dir(dir).await),
        io::ErrorKind::DirectoryNotEmpty,
        "a directory with entries is not removed"
    );

    fs.rename(&dir.join("f"), &dir.join("sub/g")).await.unwrap();
    fs.sync_dir(dir).await.unwrap();
    fs.sync_dir(&dir.join("sub")).await.unwrap();
    assert!(
        fs.list(dir).await.unwrap().is_empty(),
        "the old name is gone"
    );
    assert_eq!(
        read_all_at(&file, 0, 16).await,
        b"moved",
        "an open handle follows a rename"
    );
    let other = fs.open(&dir.join("h"), OpenMode::CreateNew).await.unwrap();
    fs.rename(&dir.join("h"), &dir.join("sub/g")).await.unwrap();
    let replaced = fs
        .open(&dir.join("sub/g"), OpenMode::Existing)
        .await
        .unwrap();
    assert_eq!(
        replaced.size().await.unwrap(),
        0,
        "a rename replaces a file"
    );
    drop((file, other, replaced));

    fs.rename(dir, Path::new("contract-moved")).await.unwrap();
    fs.sync_dir(root).await.unwrap();
    let moved = Path::new("contract-moved");
    assert_eq!(fs.list(&moved.join("sub")).await.unwrap(), ["g"]);
    fs.remove(&moved.join("sub/g")).await.unwrap();
    fs.remove_dir(&moved.join("sub")).await.unwrap();
    fs.remove_dir(moved).await.unwrap();
    fs.sync_dir(root).await.unwrap();
    assert_eq!(
        fs.list_dirs(root).await.unwrap(),
        Vec::<std::ffi::OsString>::new()
    );
    assert_eq!(kind(fs.remove_dir(moved).await), io::ErrorKind::NotFound);
    assert_eq!(kind(fs.sync_dir(moved).await), io::ErrorKind::NotFound);
    space(fs).await;
}

/// Reads the free space of the disk holding the root and of a missing path.
async fn space<F: Fs>(fs: &F) {
    let space = fs.space(Path::new("")).await.unwrap();
    assert!(space.total_bytes() > 0, "a disk has a size");
    assert!(
        space.available_bytes() <= space.total_bytes(),
        "free space never passes the size"
    );
    assert_eq!(
        fs.space(Path::new("contract-missing"))
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::NotFound,
        "a missing path has no disk"
    );
}

/// Reads of a file that holds "hello world": where they start and end, and
/// what they do with the buffer they are given.
async fn reads<F: File>(file: &F) {
    assert_eq!(read_all_at(file, 0, 64).await, b"hello world");
    assert_eq!(
        read_all_at(file, 6, 64).await,
        b"world",
        "reads start at the position"
    );
    assert_eq!(
        read_all_at(file, 11, 64).await,
        b"",
        "reading at the end returns nothing"
    );
    assert_eq!(
        read_all_at(file, 100, 64).await,
        b"",
        "reading past the end returns nothing"
    );

    let (n, buf) = file.read_at(b"ab".to_vec(), 0).await;
    assert_eq!(n.unwrap(), 0, "a full buffer has no room to read into");
    assert_eq!(buf, b"ab", "existing buffer contents are kept");

    let mut prefixed = Vec::with_capacity(16);
    prefixed.extend_from_slice(b">>");
    let (n, prefixed) = file.read_at(prefixed, 0).await;
    let n = n.unwrap();
    assert!(n > 0);
    assert_eq!(
        &prefixed[..2],
        b">>",
        "reads append after the current length"
    );
    assert_eq!(&prefixed[2..], &b"hello world"[..n]);
}

/// File system contract. Paths are relative to the root `fs` was created with.
pub(crate) async fn fs<F: Fs>(fs: &F) {
    let path = Path::new("contract-file");

    let err = fs.open(path, OpenMode::Existing).await.err().unwrap();
    assert_eq!(
        err.kind(),
        io::ErrorKind::NotFound,
        "opening a missing file"
    );

    let file = fs.open(path, OpenMode::CreateNew).await.unwrap();
    assert_eq!(file.size().await.unwrap(), 0, "a new file is empty");
    let err = fs.open(path, OpenMode::CreateNew).await.err().unwrap();
    assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);

    write_all_at(&file, b"hello world".to_vec(), 0)
        .await
        .0
        .unwrap();
    reads(&file).await;

    write_all_at(&file, b"!".to_vec(), 13).await.0.unwrap();
    assert_eq!(
        file.size().await.unwrap(),
        14,
        "writing past the end extends the file"
    );
    assert_eq!(
        read_all_at(&file, 11, 8).await,
        b"\0\0!",
        "the gap reads as zeros"
    );

    file.set_len(5).await.unwrap();
    assert_eq!(
        read_all_at(&file, 0, 64).await,
        b"hello",
        "set_len truncates"
    );
    file.set_len(7).await.unwrap();
    assert_eq!(
        read_all_at(&file, 0, 64).await,
        b"hello\0\0",
        "set_len extends with zeros"
    );
    file.sync_data().await.unwrap();

    let reopened = fs.open(path, OpenMode::Existing).await.unwrap();
    assert_eq!(
        read_all_at(&reopened, 0, 64).await,
        b"hello\0\0",
        "data is shared across handles"
    );
    let created = fs.open(path, OpenMode::Create).await.unwrap();
    assert_eq!(
        created.size().await.unwrap(),
        7,
        "Create keeps an existing file"
    );

    listing(fs).await;
    direct_reads(fs, &file).await;

    drop((file, reopened, created));
    fs.remove(path).await.unwrap();
    assert_eq!(
        fs.list(Path::new("")).await.unwrap(),
        Vec::<std::ffi::OsString>::new(),
        "a removed file is not listed"
    );
    let err = fs.open(path, OpenMode::Existing).await.err().unwrap();
    assert_eq!(
        err.kind(),
        io::ErrorKind::NotFound,
        "a removed file is gone"
    );
    let err = fs.remove(path).await.unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::NotFound);

    directories(fs).await;
}

async fn read_exact<S: Stream>(stream: &mut S, len: usize) -> Vec<u8> {
    let mut buf = Vec::with_capacity(len);
    while buf.len() < len {
        let (n, b) = stream.read(buf).await;
        buf = b;
        assert!(n.unwrap() > 0, "unexpected end of stream");
    }
    buf
}

/// Network contract, on the loopback interface.
pub(crate) async fn network<N: Network>(net: &N) {
    let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let listener = net.bind(any).await.unwrap();
    let addr = listener.local_addr().unwrap();
    assert_ne!(addr.port(), 0, "binding port 0 picks a port");

    let err = net.bind(addr).await.err().unwrap();
    assert_eq!(err.kind(), io::ErrorKind::AddrInUse);

    let mut client = net.connect(addr).await.unwrap();
    let (mut server, peer) = listener.accept().await.unwrap();
    assert!(peer.ip().is_loopback());
    assert_eq!(
        server.local_addr().unwrap(),
        addr,
        "the server end is where the client connected"
    );
    assert_eq!(
        client.local_addr().unwrap(),
        peer,
        "the client end is the peer the server sees"
    );

    write_all(&mut client, b"ping".to_vec()).await.0.unwrap();
    assert_eq!(read_exact(&mut server, 4).await, b"ping");
    write_all(&mut server, b"pong!".to_vec()).await.0.unwrap();
    assert_eq!(read_exact(&mut client, 5).await, b"pong!");

    let payload: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();
    let expected = payload.clone();
    let mut received = Vec::with_capacity(payload.len());
    let mut sent = 0;
    while received.len() < expected.len() {
        if sent < payload.len() {
            let end = (sent + 16 * 1024).min(payload.len());
            let (n, _) = client.write(payload[sent..end].to_vec()).await;
            let n = n.unwrap();
            assert!(n > 0, "a write to a live stream makes progress");
            sent += n;
        }
        let (n, b) = server.read(Vec::with_capacity(32 * 1024)).await;
        received.extend_from_slice(&b);
        assert!(n.unwrap() > 0);
    }
    assert_eq!(received, expected, "bytes arrive complete and in order");

    // Split handles share the connection: what one writes, the peer reads,
    // and a read on the other handle sees the peer's answer.
    let (mut reader, mut writer) = server.split();
    write_all(&mut writer, b"split".to_vec()).await.0.unwrap();
    assert_eq!(read_exact(&mut client, 5).await, b"split");
    drop(writer);
    write_all(&mut client, b"back".to_vec()).await.0.unwrap();
    assert_eq!(
        read_exact(&mut reader, 4).await,
        b"back",
        "dropping one handle leaves the connection open"
    );

    client.shutdown().await.unwrap();
    let (n, _) = reader.read(Vec::with_capacity(8)).await;
    assert_eq!(n.unwrap(), 0, "shutdown is seen as end of stream");

    drop(listener);
    let err = net.connect(addr).await.err().unwrap();
    assert_eq!(
        err.kind(),
        io::ErrorKind::ConnectionRefused,
        "nothing listens after drop"
    );
}
