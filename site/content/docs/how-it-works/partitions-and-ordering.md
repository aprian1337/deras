+++
title = "Partitions and ordering"
description = "Order holds within a partition, and a key decides the partition. How to choose a key and a partition count."
weight = 3
+++

Messages in one partition are read in the order they were written, by every reader, every time. Messages in two partitions have no order between them. A message's key decides its partition, so what has to stay in order needs the same key.

## Why partitions

A stream is split into partitions so that more than one core, and later more than one node, can work on it. Each partition is a log of its own, served by exactly one shard of the node, with no lock and nothing to agree on with the others. That is what makes order within a partition cheap, and order across partitions impossible to promise.

![The keys ana and bo are hashed. The hash sends the message with the key ana to the end of partition 1 and the one with the key bo to the end of partition 2. Each partition numbers its own messages from 0.](@/diagrams/partitions.svg)

The number of a message within its partition is its **offset**. Offsets start at 0, go up by one, and never change or repeat. A partition and an offset name one message for as long as it is kept.

## Keys

The key is hashed, and each partition owns an even share of the hash space. So:

- The same key always goes to the same partition, from any program and after any restart.
- A key decides only the partition. Two keys can share one, and usually do.
- Messages without a key are spread over the partitions. Each producer sends 16 KiB or more to one, and then goes on to the next.

Choose as key the thing whose history has to be in order: an account, an order, a device. A key with few values, such as a country, fills a few partitions and leaves the rest empty. One key that carries a large part of the traffic makes its partition as busy as that key is, and more partitions do not help it.

## How order is kept when something fails

A producer sends one partition's batches in sequence, and gives each a number. If a connection breaks, it sends the same batch again, and the node writes it once and in its place, even when the first try had arrived. [Delivery semantics](@/docs/how-it-works/delivery-semantics.md) shows the steps.

Order is the order of arrival at the node. Two programs that write the same key at the same moment are both kept in order, each on its own, but which of the two comes first is up to the network.

## How many partitions

A partition's share of the work can be read by one member of a consumer group at a time, so the count is the most readers that can share a stream in order. It is also how the work spreads over cores: a stream with one partition is served by one shard, however many the node has.

- **Start with the number of cores you expect to need**, on the busiest side: the node's, or the readers'.
- **Leave room to grow.** Partitions can be added but not removed, and adding them moves some keys to another partition. Messages already written stay where they are, so a moved key's old and new messages are in two partitions, with no order between them.
- **Do not add them for their own sake.** An empty partition takes about 4 KiB of memory and six files, and small batches spread over many partitions mean more, smaller writes to the disk.

If every message has to be in one order, use one partition. That is a sound choice up to what one core and one sequence of disk writes can do; [Performance](@/docs/how-it-works/performance.md) has measured numbers.
