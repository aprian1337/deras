+++
title = "Node runtime"
description = "One thread per core, each with its own partitions, connections and memory, and what that means for running a node."
weight = 6
+++

A node runs one **shard** on each core it may use. A shard is one thread that owns some of the partitions, some of the connections, and its own memory. Shards share nothing and take no locks; they send each other messages. So a busy partition slows down its own core and not the node, and a node with more cores does more.

```text
             shard 0            shard 1            shard 2
           ┌──────────┐       ┌──────────┐       ┌──────────┐
port 7400 ─┤ clients  ├───────┤ clients  ├───────┤ clients  │  any shard answers
           │ requests │◀─────▶│ requests │◀─────▶│ requests │  bounded queues
           │ logs     │       │ logs     │       │ logs     │  each partition has one owner
           │ caches   │       │ caches   │       │ caches   │
           └────┬─────┘       └────┬─────┘       └────┬─────┘
              7401               7402               7403       a port of its own
```

## How many shards

By default as many as the cores the process may use, less two on machines with more than a few, which are left for the admin API and the operating system. The node respects container CPU limits and `cpuset`s. [`runtime.shards`](@/docs/reference/configuration.md#runtimeshards) sets the number by hand. A node can be started again with another number: partitions belong to the node and are dealt out again at each start.

Each shard's thread is pinned to its core where the system allows it, so give a node whole cores. Two busy programs on one core make each other wait, and here a waiting shard holds up everything it owns.

## Which shard answers

Every shard listens on the node's port, so a client may land on one that does not own the partition it asks for. That shard passes the request on, once, and tells the client where the owner listens. From then on the client goes there directly. This is why a node uses one port per shard after the first. If a client can only reach the first port, everything still works, with one more step inside the node.

## Memory has a ceiling

Everything a shard keeps has a fixed size: the caches of new and old messages, what queues read last, the buffers for requests under way, the room for messages not written yet and for answers not sent yet. The caches take a quarter of the memory the process may use, [unless you set another size](@/docs/reference/configuration.md), and the shards divide it. The rest comes to about 170 MiB per shard when all of it is full. The node logs the total at start. On top come about 4 KiB per partition and a few dozen per connection.

What happens at a limit is always the same: the node takes in less. A producer that sends faster than the disk writes finds its connection read more slowly. A reader that does not keep up is sent less. Neither grows the node's memory, and neither is disconnected for it.

A queue between two shards has a fixed length too. When one is full the request is refused with a retryable error and a time to wait, which the SDK does by itself.

## Talking to the kernel

On Linux the node reads and writes files and sockets through `io_uring`: it hands the kernel a batch of work and collects the results, with few system calls. From kernel 5.19 on, the kernel waits with its own part of that work until the shard enters it, instead of interrupting the shard. Where that is not allowed, as under Docker's default profile, it uses the older polling interface, warns once in its log, and does the same work with more CPU. [`runtime.driver`](@/docs/reference/configuration.md#runtimedriver) picks one.

## A stuck shard is noticed

Each shard reports from its own loop that it is making progress. Under systemd the node passes that on to the service watchdog, and only while every shard does. If one is stuck for 30 seconds, systemd stops the node and starts it again, and the log says which shard it was.

[ADR 0012](https://github.com/aprian1337/deras/blob/main/docs/adr/0012-serving-requests-across-shards.md) has the reasoning, and [Scaling](@/docs/how-it-works/scaling.md) how the same idea carries on across nodes.
