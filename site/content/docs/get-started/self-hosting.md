+++
title = "Self-hosting"
description = "Deras runs on your own machines. What that takes, and which way to deploy it."
weight = 2
+++

Deras is self-hosted. You run it on your own servers, VMs, or Kubernetes cluster. Nothing in it depends on a service run by the project, there is no license key, and no feature is kept for a paid edition: the whole product is Apache-2.0. The only outbound request it makes by default is a check for new releases, which you can turn off or point at your own mirror.

There is no release yet. This page describes how deployment works from 0.0.2 on, so you can plan for it. Each section says which milestone delivers it.

## Ways to run it

| Path | When to use it | Arrives in |
|---|---|---|
| [Install script, Homebrew, or `cargo binstall`](@/docs/internals/releases.md) | A laptop, a VM, a first look | M1 (0.0.2) |
| [`.deb` or `.rpm` package](#from-a-package) from the signed apt or dnf repository | Servers you manage with a package manager; includes the systemd unit | M1 |
| [Container image](#in-a-container), with a compose file for one node | Containers on one host | M1 |
| Compose file with three nodes | A local cluster | M4 |
| Helm chart | Kubernetes | M4 |
| Kubernetes operator | Kubernetes, with upgrades and scaling handled for you | M9 |

Every archive is checked against the release's SHA-256 checksums by the install script, and also carries a build provenance attestation and a Sigstore signature. [How releases are cut](@/docs/internals/releases.md) shows how to verify them yourself.

## What a node needs

- **Linux, kernel 6.1 or newer, x86_64 or aarch64.** Kernels 5.15 to 6.0 work with fewer `io_uring` features. Where `io_uring` is blocked, as under Docker's default seccomp profile, Deras falls back to a polling driver and says so in its log and metrics. macOS and Windows are for development only.
- **A local SSD or NVMe disk for data,** formatted XFS (recommended) or ext4. Replication protects the data, so a node does not need RAID or network storage.
- **Whole CPU cores.** Deras runs one shard per core and sizes itself from the cores it is allowed to use, including container CPU limits. [Configuration](@/docs/reference/configuration.md) explains how the count is chosen and how to set it.
- **Memory for the caches, on every core.** Each shard keeps its own caches and buffers, with fixed limits: 295 MiB with everything full, of which most stays free on a quiet node. The node logs the total when it starts, for example `caches and buffers take up to 1180 MiB, 295 MiB on each shard` on four cores. Past a limit it takes in less, instead of more memory: connections wait until what they sent is on disk, and readers that fall behind get less at a time. Leave some room on top for each connection and about 4 KiB for each partition.
- **Synchronized clocks** (chrony or systemd-timesyncd).
- **Open ports** for clients, for the admin API and console, and between nodes. Clients connect to the native protocol port, 7400 by default, and each shard also listens on a port of its own after it (7401, 7402, and so on), which clients learn from the node and use to reach a partition's shard directly. Open the native port and one port per shard after it. The install guide lists the rest when M1 ships.

## Getting a machine ready

`deras tune` checks the machine and prints each finding with its fix: kernel and `io_uring`, filesystem, disk scheduler, CPU governor, transparent huge pages, swappiness, file and memory limits, NUMA layout, and clock sync. It needs no root and changes nothing. `sudo deras tune --apply` writes the fixes as files under `/etc/sysctl.d`, `/etc/udev/rules.d` and `/etc/security/limits.d`, so they survive a reboot, and `sudo deras tune --revert` removes them.

`deras tune --disk` measures the data disk for about a minute and writes `io-profile.toml` to the data directory. The node logs it at every start, so the log says what the disk can do, and the I/O scheduler will use it once it exists. Nodes on identical hardware can copy the file instead of measuring again.

## From a package

The packages work on Debian 12, Ubuntu 22.04, Fedora 44, Rocky Linux 9, and anything newer, on x86_64 and aarch64. The repositories and the packages are signed, and apt and dnf check that.

On Debian and Ubuntu, where the service starts right away:

```sh
sudo curl -fsSLo /etc/apt/keyrings/deras.asc https://deras.aprian1337.dev/deras.asc
sudo curl -fsSLo /etc/apt/sources.list.d/deras.sources https://deras.aprian1337.dev/deras.sources
sudo apt update && sudo apt install deras
```

On Fedora and Rocky Linux, where dnf shows the key and asks before it trusts it:

```sh
sudo curl -fsSLo /etc/yum.repos.d/deras.repo https://deras.aprian1337.dev/deras.repo
sudo dnf install deras
sudo systemctl enable --now deras
```

The node listens on `127.0.0.1` until you change `listen.native` in `/etc/deras/deras.toml`. There is no authentication yet, so give it another address only on a network you trust.

An upgrade keeps your configuration and restarts the node. Removing the package, or purging it, keeps `/var/lib/deras`: delete that directory yourself once nobody needs the streams.

## In a container

The image `ghcr.io/aprian1337/deras` holds the program and nothing else, not even a shell. It runs as user 65532 and writes to `/var/lib/deras` only, so its own file system can be read-only. To run one node, get the [compose file](https://github.com/aprian1337/deras/blob/main/packaging/container/compose.yaml) and the [seccomp profile](https://github.com/aprian1337/deras/blob/main/packaging/container/seccomp.json) it names, and start it:

```sh
curl -fsSLO https://raw.githubusercontent.com/aprian1337/deras/v0.0.2/packaging/container/compose.yaml
curl -fsSLO https://raw.githubusercontent.com/aprian1337/deras/v0.0.2/packaging/container/seccomp.json
docker compose up --detach --wait
docker compose exec deras deras stream create orders
```

The profile is Docker's own and the three system calls of `io_uring`. Without it, as with a plain `docker run`, the node runs on its slower polling driver and logs a warning that says so. Every [option](@/docs/reference/configuration.md) can be set with its environment variable.

The compose file publishes port 7400 on the host's own address only. Clients on the host reach every partition through that one port; other services in the same network connect to `deras://deras:7400`.

## Running it as a service

The packages install a systemd unit, `deras.service`, that runs Deras as its own `deras` user in a tight sandbox: the data directory is the only writable path, there are no extra capabilities, and system calls are limited to what a service needs plus `io_uring`. CI scores the unit with `systemd-analyze security` on every change and fails it above an exposure of 2.0, then starts a node under it on a real systemd.

| What | Where |
|---|---|
| Configuration | `/etc/deras/deras.toml` |
| Data directory | `/var/lib/deras`, readable by `deras` only |
| Logs | `journalctl -u deras` |

How the unit behaves:

- **Ready means serving.** `systemctl start deras` returns once every shard listens, and `systemctl status deras` shows how many shards are serving.
- **A stuck node is restarted.** Each shard proves from its own event loop that it is making progress, and the node feeds the systemd watchdog only while all of them do. If a shard makes no progress for 30 seconds, systemd stops the node with `SIGABRT` and starts it again.
- **A crash is restarted, a bad configuration is not.** After a crash the node starts again 2 seconds later and recovers from disk. An invalid configuration exits with status 78, which systemd does not restart: check the file with `deras config validate --config /etc/deras/deras.toml`, fix it, and start the node.
- **Stopping drains.** `systemctl stop deras` sends `SIGTERM`, and the node asks systemd for its drain timeout plus 5 seconds before it is killed, so a longer `runtime.drain_timeout_ms` needs no change to the unit.

Change the unit with a drop-in, `systemctl edit deras`, rather than editing the file, which an upgrade replaces. The unit sets the data directory with `DERAS_DATA_DIR`, which takes precedence over `data_dir` in the configuration file, so the sandbox and the node always agree on it. To move the data, create the directory for the `deras` user and set both:

```ini
[Service]
Environment=DERAS_DATA_DIR=/srv/deras
ReadWritePaths=/srv/deras
```

## When the disk fills up

A full data disk is a normal condition, not a crash. Each shard keeps `storage.disk_reserve_percent` of the disk free, 5% by default, and reads the free space at least every `storage.disk_check_interval_ms` and sooner while it writes fast. Under the reserve, or as soon as the file system refuses a write:

- **Produces are refused** with the throttled error `storage_full`. Its message names the disk and the free space needed to resume, and clients retry after a second. A batch the file system refused is discarded whole, so the log never holds half a batch, and every producer whose batch was discarded gets the same answer.
- **Reads go on.** Fetches and subscriptions keep serving everything already written.
- **The node says so once,** with a warning line such as `warning: the disk holding /var/lib/deras is full: 1.9 GiB of 100.0 GiB free, under the 5% reserve; writes resume once 6.0 GiB are free; writes are refused and reads go on`, and a second line when writes resume.
- **Writes resume by themselves** once free space is one percent above the reserve, so a disk at the line does not switch back and forth.

Only retention frees space: shorten `retention_ms` or `retention_bytes` on the streams that hold the most, or give the disk more room. Each shard also keeps the disk's total, free and reserved bytes, whether it is full, and how many writes it refused; the metrics endpoint that exports them, with an alert on the full gauge, arrives with the admin API in M3.

## From one node to a cluster

A second and third node join with a token printed by the first, and the cluster spreads partitions across them on its own. [Scaling](@/docs/how-it-works/scaling.md) explains how partitions are placed on nodes and on the cores of each node, and what happens when you add or remove a node.
