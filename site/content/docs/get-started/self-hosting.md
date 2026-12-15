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
| Install script, Homebrew, or `cargo binstall deras` | A laptop, a VM, a first look | M1 (0.0.2) |
| `.deb` or `.rpm` package from the signed apt or dnf repository | Servers you manage with a package manager; includes the systemd unit | M1 |
| Container image | Containers on one host | M1 |
| Compose file with three nodes | A local cluster | M4 |
| Helm chart | Kubernetes | M4 |
| Kubernetes operator | Kubernetes, with upgrades and scaling handled for you | M9 |

Every archive is checked against the release's SHA-256 checksums by the install script, and also carries a build provenance attestation and a Sigstore signature. [How releases are cut](@/docs/internals/releases.md) shows how to verify them yourself.

## What a node needs

- **Linux, kernel 6.1 or newer, x86_64 or aarch64.** Kernels 5.15 to 6.0 work with fewer `io_uring` features. Where `io_uring` is blocked, as under Docker's default seccomp profile, Deras falls back to a polling driver and says so in its log and metrics. macOS and Windows are for development only.
- **A local SSD or NVMe disk for data,** formatted XFS (recommended) or ext4. Replication protects the data, so a node does not need RAID or network storage.
- **Whole CPU cores.** Deras runs one shard per core and sizes itself from the cores it is allowed to use, including container CPU limits. [Configuration](@/docs/reference/configuration.md) explains how the count is chosen and how to set it.
- **Synchronized clocks** (chrony or systemd-timesyncd).
- **Open ports** for clients, for the admin API and console, and between nodes. The install guide lists them when M1 ships.

## Getting a machine ready

`deras tune` checks the machine and prints each finding with its fix: kernel and `io_uring`, filesystem, disk scheduler, CPU governor, transparent huge pages, swappiness, file and memory limits, NUMA layout, and clock sync. `deras tune --apply` writes the fixes as files under `/etc`, so they survive a reboot, and `deras tune --revert` removes them.

`deras tune --disk` measures the data disk once and writes a profile the node's I/O scheduler uses. Nodes on identical hardware can copy the file instead of measuring again.

## Running it as a service

The packages install a systemd unit that runs Deras as its own `deras` user in a tight sandbox: the data directory is the only writable path, there are no extra capabilities, and system calls are limited to what a service needs plus `io_uring`. systemd learns that the node is ready only once it can serve requests, and restarts it if it stops responding. CI scores the unit with `systemd-analyze security` on every change.

## From one node to a cluster

A second and third node join with a token printed by the first, and the cluster spreads partitions across them on its own. [Scaling](@/docs/how-it-works/scaling.md) explains how partitions are placed on nodes and on the cores of each node, and what happens when you add or remove a node.
