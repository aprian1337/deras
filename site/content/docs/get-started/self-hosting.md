+++
title = "Self-hosting"
description = "Deras runs on your own machines. What that takes, and which way to deploy it."
weight = 7
+++

Deras is self-hosted. You run it on your own servers, VMs, or Kubernetes cluster. Nothing in it depends on a service run by the project, there is no license key, and no feature is kept for a paid edition: the whole product is Apache-2.0. The only outbound request it makes by default is a check for new releases, which you can turn off or point at your own mirror.

## Ways to run it

| Path | When to use it | From |
|---|---|---|
| [Install script, Homebrew, or `cargo binstall`](@/docs/get-started/install.md) | A laptop, a VM, a first look | 0.0.2 |
| [`.deb` or `.rpm` package](@/docs/guides/single-node.md#from-a-package) from the signed apt or dnf repository | Servers you manage with a package manager; includes the systemd unit | 0.0.2 |
| [Container image](@/docs/guides/single-node.md#in-a-container), with a compose file for one node | Containers on one host | 0.0.2 |
| Compose file with three nodes | A local cluster | M4 |
| Helm chart | Kubernetes | M4 |
| Kubernetes operator | Kubernetes, with upgrades and scaling handled for you | M9 |

[Deploy one node](@/docs/guides/single-node.md) takes you through the packages and the container, [Tune the machine](@/docs/guides/tune.md) through what `deras tune` checks, and the [production checklist](@/docs/guides/production-checklist.md) through what to settle before you rely on it.

Every archive is checked against the release's SHA-256 checksums by the install script, and also carries a build provenance attestation and a Sigstore signature. [How releases are cut](@/docs/internals/releases.md) shows how to verify them yourself.

## What a node needs

- **Linux, kernel 6.1 or newer, x86_64 or aarch64.** Kernels 5.15 to 6.0 work with fewer `io_uring` features. Where `io_uring` is blocked, as under Docker's default seccomp profile, Deras falls back to a polling driver and says so in its log and metrics. macOS and Windows are for development only.
- **A local SSD or NVMe disk for data,** formatted XFS (recommended) or ext4. Replication protects the data, so a node does not need RAID or network storage.
- **Whole CPU cores.** Deras runs one shard per core and sizes itself from the cores it is allowed to use, including container CPU limits. [Configuration](@/docs/reference/configuration.md) explains how the count is chosen and how to set it.
- **Memory for the caches, and for buffers on every core.** The caches take a quarter of the memory the process may use, or what `storage.cache_bytes` says, and fill as messages arrive. Buffers take up to about 170 MiB for each shard, of which most stays free on a quiet node. The node logs the total when it starts, for example `caches and buffers take up to 4872 MiB, 1218 MiB on each shard` on four cores and 16 GiB. Past a limit it takes in less, instead of more memory: connections wait until what they sent is on disk, and readers that fall behind get less at a time. Leave some room on top for each connection and about 4 KiB for each partition.
- **Synchronized clocks** (chrony or systemd-timesyncd).
- **Open ports** for clients, for the admin API and console, and between nodes. Clients connect to the native protocol port, 7400 by default, and each shard also listens on a port of its own after it (7401, 7402, and so on), which clients learn from the node and use to reach a partition's shard directly. Open the native port and one port per shard after it.

## When the disk fills up

A full data disk is a normal condition, not a crash. Each shard keeps `storage.disk_reserve_percent` of the disk free, 5% by default, and reads the free space at least every `storage.disk_check_interval_ms` and sooner while it writes fast. Under the reserve, or as soon as the file system refuses a write:

- **Produces are refused** with the throttled error `storage_full`. Its message names the disk and the free space needed to resume, and clients retry after a second. A batch the file system refused is discarded whole, so the log never holds half a batch, and every producer whose batch was discarded gets the same answer.
- **Reads go on.** Fetches and subscriptions keep serving everything already written.
- **The node says so once,** with a warning line such as `warning: the disk holding /var/lib/deras is full: 1.9 GiB of 100.0 GiB free, under the 5% reserve; writes resume once 6.0 GiB are free; writes are refused and reads go on`, and a second line when writes resume.
- **Writes resume by themselves** once free space is one percent above the reserve, so a disk at the line does not switch back and forth.

Only retention frees space: shorten `retention_ms` or `retention_bytes` on the streams that hold the most, or give the disk more room. Each shard also keeps the disk's total, free and reserved bytes, whether it is full, and how many writes it refused; the metrics endpoint that exports them, with an alert on the full gauge, arrives with the admin API in M3.

## When the disk damages data

Disks return wrong bytes now and then, most often in files nobody has read for months. The node reads through its data in the background and checks it, and logs what it finds once:

```text
[shard-0] warning: stream orders, partition 5b1f…: offsets 41200 up to 41260 are damaged on disk: …
```

A fetch of those offsets fails with `data_damaged` and says where to read on, a subscription goes on after them, and everything else is served. Restore the records from a backup or from whoever produced them, and look at the disk's own health with `smartctl`.

The checks read 8 MiB a second at most, across all shards, and wait while clients keep the disk busy. A terabyte takes about 36 hours, and a new pass starts a day after the last one did at the earliest. `storage.scrub_bytes_per_sec` changes the rate, and `0` turns the checks off.

## From one node to a cluster

A second and third node join with a token printed by the first, and the cluster spreads partitions across them on its own. [Scaling](@/docs/how-it-works/scaling.md) explains how partitions are placed on nodes and on the cores of each node, and what happens when you add or remove a node.
