+++
title = "Tune the machine"
description = "What deras tune checks on a machine, what it changes, and how to measure the disk."
weight = 5
+++

`deras tune` checks a Linux machine for what slows a node down and prints each finding with its fix. It needs no root and changes nothing:

```sh
deras tune
```

```text
ok       kernel          Linux 6.18.44
ok       io uring        on
ok       filesystem      ext4; XFS stays faster with many partitions
improve  open files      20000 for what starts from here; a node takes one per client and segment
...

To improve:
  open files  allow 1048576; the systemd unit does that by itself
```

| It checks | Because |
|---|---|
| The kernel's version, and that `io_uring` is allowed | Without it the node uses its polling driver, with more CPU for the same work |
| The file system of the data directory | XFS and ext4 are what Deras is tested on; network file systems are not safe for it |
| The disk's scheduler | NVMe disks order their own work, and a second queue in front of them adds latency |
| The CPU governor | A core that has to speed up first answers late |
| Transparent huge pages and swappiness | Memory the kernel moves or swaps out stalls a whole shard |
| Limits on open files and locked memory | Each partition keeps five files open |
| NUMA layout | Memory of the other socket is slower to reach |
| Clock synchronization | Message times and retention use the wall clock |

## Apply the fixes

```sh
sudo deras tune --apply
```

This writes files under `/etc/sysctl.d`, `/etc/udev/rules.d` and `/etc/security/limits.d` and applies them, so they survive a reboot. `sudo deras tune --revert` removes them again. What it cannot fix, such as the kernel version or the file system, stays in the list with what to do.

## Measure the disk

```sh
sudo -u deras deras tune --disk
```

It takes about a minute, with the node stopped. It measures how much the data disk reads and writes and how long a sync takes, and writes `io-profile.toml` to the data directory. The node logs the profile at each start, so its log says what the disk can do.

A sync's time matters more than bandwidth to most workloads: a message is acknowledged after one, so no node answers faster than its disk syncs. Consumer SSDs often need milliseconds, and those with power-loss protection tens of microseconds. Nodes on identical hardware can share the file.

## More throughput, or less waiting

The machine sets the limits. Within them, what clients send decides most:

- **Send bigger batches.** One disk write and one check per batch cost the same for one message as for hundreds. The SDK's [`HighThroughput` preset](@/docs/reference/sdk-options.md) waits a little to fill them, and compression makes them cheaper to store and send.
- **Use as many partitions as the busiest side needs, and no more.** Each has disk writes of its own, so the same traffic over ten times the partitions means smaller groups and more syncs.
- **Give the node whole cores,** and let the clients run elsewhere. [`runtime.shards`](@/docs/reference/configuration.md#runtimeshards) says how many it uses.

[Benchmarks](@/docs/how-it-works/benchmarks.md) shows what these make on one machine, and `cargo xtask bench` repeats it on yours.
