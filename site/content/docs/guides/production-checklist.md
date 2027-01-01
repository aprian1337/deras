+++
title = "Production checklist"
description = "What to settle before you rely on a node: durability, the machine, access, limits, and what to watch."
weight = 8
+++

Deras is before 0.1.0, the first release that promises compatibility. Until then a release can change formats and APIs, one node holds the only copy of its data, and there is no authentication. If you run it for something that matters all the same, go through this list first.

## The data

- [ ] **Everything in a stream can be produced again, or the disk is backed up.** One node survives a crash and a power cut, not a lost disk.
- [ ] **`fsync` is `per-batch`**, the default, on every stream whose messages must survive a power cut. `deras stream describe` shows it.
- [ ] **Retention fits the disk.** Add up, for each stream, the bytes it takes in a day times the days it keeps them, and leave a third free. `retention_bytes` counts per partition, and a partition can hold up to an eighth more, and at least 16 MiB.
- [ ] **Partitions leave room to grow.** They can be added, but adding them moves keys. See [Partitions and ordering](@/docs/how-it-works/partitions-and-ordering.md#how-many-partitions).

## The machine

- [ ] **`deras tune` finds nothing,** or you know why you left it.
- [ ] **The data directory is on a local SSD** with XFS or ext4, and not on the system's own disk, so a full one cannot stop the other.
- [ ] **`io_uring` is in use.** The node warns at start when it is not.
- [ ] **Memory covers the ceiling.** The node logs `caches and buffers take up to ... MiB` at start. Give it that, 4 KiB for each partition, and some room for connections. In a container, set the memory limit above the sum.
- [ ] **The caches have the size you want.** They take up to a quarter of the memory. On a machine that runs only Deras, half of it lets consumers fall further behind before they need the disk: set `storage.cache_bytes`.
- [ ] **Open files are enough:** five for each partition, and one for each connection. The package's unit sets the limit; a container inherits its host's.
- [ ] **The clock is synchronized.**

## Access

- [ ] **Only trusted machines reach the ports,** by firewall or private network. Anyone who can connect can read, write and delete.
- [ ] **Traffic that leaves your network goes through a tunnel** you already trust, such as WireGuard. TLS arrives with M5.
- [ ] **The node runs as its own user.** The packages and the image do that.

## The clients

- [ ] **Errors are handled.** The SDK retries what can be retried; what reaches your code needs a decision. A producer's `on_error` is set wherever you use `send`.
- [ ] **Consumers survive a restart.** A [consumer group](@/docs/guides/rust-sdk.md#share-a-stream-between-processes) goes on after what it committed, and can handle a record twice; a consumer that [keeps the position itself](@/docs/guides/rust-sdk.md#keep-the-position-yourself) stores it with its results.
- [ ] **A slow reader has been tried.** It must cost only itself: the node keeps its memory and the producers keep their pace.

## Day two

- [ ] **Someone sees the node's log.** `warning:` and `error:` lines are written to be acted on, each with its fix: a full disk, a damaged range, a driver that fell back. Metrics arrive with M3.
- [ ] **Free disk space has an alert** well above the reserve of 5%, from the monitoring you already have.
- [ ] **You have restarted it once under load,** and seen the clients carry on.
- [ ] **You have tried the upgrade on another machine first,** and read the release notes.
