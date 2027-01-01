+++
title = "Scaling and placement"
description = "How Deras places partitions on nodes and cores, keeps them balanced, and splits them as they grow. Design for M4."
weight = 7
+++

Adding a node, giving a node more cores, or removing a node needs no manual reassignment. Deras places partitions, moves them, and keeps the load even by itself, and it shows what it plans to do before it does it. This is the design for milestone M4; until then a node runs alone.

## Two levels of placement

Placement happens at two levels, decided in two places:

- **Which nodes** hold the replicas of a partition is decided by the controller, a small Raft group that keeps the cluster's metadata.
- **Which core** of a node serves a replica is decided by that node. It reports its choice, so clients can still connect straight to the right core.

![The partition orders-0 has three copies. The controller picks three nodes in three zones for them, and each node picks which of its cores serves its copy.](@/diagrams/scaling-placement.svg)

The core count belongs to the machine, not to the cluster, so it stays out of cluster metadata. A partition's files live in their own directory rather than under a core, so moving a partition to another core of the same node copies no data: one core closes it and another opens it.

## Cores per node

A node runs one shard per core it may use, minus two cores for the admin API and console on larger machines. It reads the count from the operating system before pinning any thread, which respects container CPU limits. `--shards` overrides it.

If a node restarts with fewer cores, partitions on the cores that are gone move to the remaining ones before the node reports ready. With more cores, the new ones fill up gradually. The rest of the cluster sees no difference.

On Kubernetes, the Helm chart asks for whole CPUs with equal requests and limits, so the node gets cores of its own.

## Requests that reach the wrong core

Every shard of a node accepts connections on the port they share, and each also has a port of its own. A client on the shared port reaches whichever shard the kernel picks, which may not serve the partitions it asks for. Nothing breaks: the shard hands each piece of the request to the shard that serves that partition, once, and answers with what comes back. The answer names the right shard, and `Metadata` lists every shard's port, so the SDK connects straight to that shard from then on and pays the extra hop only once. On Linux, the kernel spreads new connections across the shards. On macOS, one shard gets them all, and the SDK reaches the others at their own ports.

A subscription is the exception. Its pushes go on for as long as it lives, so a shard does not forward them: it refuses the subscription with `wrong_shard` and names the shard to connect to.

The queues between shards are bounded. A shard that has as much work queued as it takes refuses more with `server_busy` and a time to retry after, rather than letting work pile up without limit; the SDK waits and tries again. [ADR 0012](https://github.com/aprian1337/deras/blob/main/docs/adr/0012-serving-requests-across-shards.md) explains the design.

## Bigger and smaller nodes in one cluster

Each node reports its capacity: cores, disk, and network bandwidth. Placement compares load per unit of capacity, so a node with 32 cores carries about four times the partitions of a node with 8, with no weights to set by hand.

Nodes also carry labels: `zone`, `rack`, and any of your own, such as `disk=nvme`. The replicas of one partition always go to different zones, then racks, then nodes. A stream can add its own rules, such as allowed zones, required labels, or a preferred zone for leaders. If no placement satisfies the rules, creating the stream fails with a message naming the missing label or zone. Deras never quietly creates fewer replicas than you asked for.

## The balancer

The balancer runs inside the controller and works across nodes and across the cores of each node. It goes after these goals in order:

1. Keep every disk below its high watermark.
2. Even out load per unit of capacity: bytes in and out, requests, and disk use.
3. Even out leaders.
4. Make as few moves as possible.

It waits for a partition to stay hot for a while before acting, and treats the cluster as balanced within a tolerance band, so short spikes do not cause moves. Moving leadership is cheap, so it tries that first. Moving a replica adds a new copy that catches up, then removes the old one. Moves are limited per node and pause by themselves while client latency or disk use is high.

`deras cluster balance plan` prints what the balancer would do. Every move can be listed and cancelled, the console shows moves in progress, and the balancer can be paused for the whole cluster or for one stream.

If a disk keeps filling anyway, the node rejects new writes with a retryable error that names the full disk. It does not crash or damage data.

## Adding, removing, and replacing nodes

| Task | What you do | What Deras does |
|---|---|---|
| Add a node | Start it with a join token | Fills it gradually; `deras cluster status` shows progress |
| Remove a node | `deras node decommission <id>` | Moves every replica and leader away, hands over its controller seat, then says the node is safe to stop |
| Replace a dead node | `deras node replace <dead-id> --with <new-node>` | Rebuilds its replicas from the surviving copies, a few partitions at a time |

The controller keeps three voters, or five once the cluster has at least five nodes in at least three zones, spread across zones. When a voter's node is removed or fails, another node takes its seat without a restart.

## Partitions that grow and shrink

Each partition owns a range of key hashes. A message with a key goes to the partition whose range holds the key's hash, so every message with the same key lands in the same partition, in order. Messages without a key are spread over the partitions in turn, one batch at a time.

When a partition grows too busy, it can **split**: it stops taking writes at an offset, and two new partitions take half of its range each.

![Partition 1 covers the upper half of the range of key hashes and is too busy. It ends at an offset, and partitions 2 and 3 take half of its range each, with offsets of their own. A consumer gets them after it has read partition 1 to the end.](@/diagrams/scaling-split.svg)

Two quiet neighbors can **merge** into one the same way. Each new partition remembers where it came from.

Order per key survives a split or merge because Deras hands a consumer the new partitions only after the old ones are read to the end. Your consumer code does not have to track this.

A stream can split and merge by itself between a minimum and maximum partition count, or keep a fixed count. Streams used through the Kafka gateway keep a fixed count that can only grow, because Kafka clients choose partitions themselves.

## How many partitions

With a fixed count, start with at least two partitions per core you expect the cluster to have within a year. For example, 3 nodes with 16 shards each have 48 shards, so 96 partitions or more. With automatic splits, start small and let the stream grow.

The full design, with the research behind each choice, is in section 5.20 of the [project plan](https://github.com/aprian1337/deras/blob/main/PLAN.md).
