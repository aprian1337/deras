+++
title = "Deploy one node"
description = "Run a node that keeps its data and starts with the machine: from a package under systemd, or in a container."
weight = 2
needs_release = true
+++

One node keeps every acknowledged message on its own disk. That survives a crash and a power cut, but not the loss of the disk; replicas on other nodes arrive with M4. Until then, use one node where a stream can be filled again from its source, or back up the machine's disk.

Before you start, compare the machine with [what a node needs](@/docs/get-started/self-hosting.md#what-a-node-needs), and run [`deras tune`](@/docs/guides/tune.md) on it.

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

Check that it runs, and give it a first stream:

```sh
systemctl status deras
deras stream create orders --partitions 6
deras produce orders hello
deras consume orders
```

The node listens on `127.0.0.1` until you change `listen.native` in `/etc/deras/deras.toml`. There is no authentication yet, so give it another address only on a network you trust.

An upgrade keeps your configuration and restarts the node. Removing the package, or purging it, keeps `/var/lib/deras`: delete that directory yourself once nobody needs the streams.

## Let other machines in

Change the address in `/etc/deras/deras.toml`, check the file, and restart:

```toml
[listen]
native = "10.0.0.5:7400"
```

```sh
deras config validate --config /etc/deras/deras.toml
sudo systemctl restart deras
```

Open the port and one more for each shard after it (7401, 7402, and so on) to the machines that need them, and to no others: until M5 there is no authentication and no encryption, so whoever reaches the port can read and change everything. If only the first port is open, clients still work, with one more step inside the node for some requests.

`0.0.0.0` listens on every address of the machine. On the client's side:

```sh
export DERAS_SERVERS=deras://10.0.0.5:7400
deras stream list
```

## In a container

The image `ghcr.io/aprian1337/deras` holds the program and nothing else, not even a shell. It runs as user 65532 and writes to `/var/lib/deras` only, so its own file system can be read-only. To run one node, get the [compose file](https://github.com/aprian1337/deras/blob/main/packaging/container/compose.yaml) and the [seccomp profile](https://github.com/aprian1337/deras/blob/main/packaging/container/seccomp.json) it names, and start it:

```sh
curl -fsSLO https://raw.githubusercontent.com/aprian1337/deras/v0.0.2/packaging/container/compose.yaml
curl -fsSLO https://raw.githubusercontent.com/aprian1337/deras/v0.0.2/packaging/container/seccomp.json
docker compose up --detach --wait
docker compose exec deras deras stream create orders --partitions 6
```

The profile is Docker's own and the three system calls of `io_uring`. Without it, as with a plain `docker run`, the node runs on its slower polling driver and logs a warning that says so. Every [option](@/docs/reference/configuration.md) can be set with its environment variable.

The compose file publishes port 7400 on the host's own address only. Clients on the host reach every partition through that one port; other services in the same network connect to `deras://deras:7400`.

## The service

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
- **Stopping drains.** `systemctl stop deras` sends `SIGTERM`, and the node asks systemd for its drain timeout plus 35 seconds, to close its partitions, before it is killed, so a longer `runtime.drain_timeout_ms` needs no change to the unit.

Change the unit with a drop-in, `systemctl edit deras`, rather than editing the file, which an upgrade replaces. The unit sets the data directory with `DERAS_DATA_DIR`, which takes precedence over `data_dir` in the configuration file, so the sandbox and the node always agree on it. To move the data, create the directory for the `deras` user and set both:

```ini
[Service]
Environment=DERAS_DATA_DIR=/srv/deras
ReadWritePaths=/srv/deras
```

## Upgrade it

Read the release notes, then upgrade the package or pull the new image tag. The node finishes what it is doing, stops, and starts again on the same data; clients reconnect by themselves, and a producer's messages wait in the SDK meanwhile. On 0.0.x a release can change a format or an API, and its notes say what to do then. [Releases](@/docs/internals/releases.md#upgrade) covers `deras upgrade` and the daily check.
