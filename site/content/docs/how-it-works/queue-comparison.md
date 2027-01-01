+++
title = "Work queues compared"
description = "Deras, Kafka share groups, RabbitMQ, NATS, Pulsar, RocketMQ and Redis as a work queue, under the same load on one machine."
weight = 15
+++

<!-- Written by `cargo xtask compare publish`. Run it again instead of editing. -->

64 workers take messages of 1 KiB from one queue and acknowledge each by itself. The same load on the same machine, one system at a time, measured on 2026-12-31 with Deras at commit `99f7631569d1530f29fd63a493f3840640fd0dac`. It is a small virtual machine in a shared cloud, whose file system is mounted without write barriers, so a sync ends at the virtual disk. The numbers compare what these systems do on such a machine; runs on dedicated hardware will follow.

**One node each.** Every system ran as a single node without replicas. Most of them are made to run as a cluster that keeps three copies, and these numbers do not show how they do there.

The first number is how many messages the workers finish in a second while producers keep the queue filled, when a message is no work at all, so that it shows the queue and not the workers. The others are at 5,000 messages a second and 1 ms of work for each, but for memory, which is what the server holds after the first run. An ack is the answer to the producer, and both latencies count from when the message was due to be sent.

## On the disk before the ack

<figure class="bench-figure">
<figcaption>Messages finished in a second, each on the disk before it is acknowledged</figcaption>
<div tabindex="0" role="region" aria-label="Chart of throughput">
<svg viewBox="0 0 760 246" role="img" aria-label="Throughput of each system; the table below has the numbers">
<g class="bench-bar"><text x="138" y="21.5" text-anchor="end">Apache Kafka</text><path d="M150 7h476.0a4.0 4.0 0 0 1 4.0 4.0v12.0a4.0 4.0 0 0 1 -4.0 4.0h-476.0z"/><text x="640.0" y="21.5">417 thousand/s</text></g>
<g class="bench-bar bench-own"><text x="138" y="55.5" text-anchor="end">Deras</text><path d="M150 41h313.4a4.0 4.0 0 0 1 4.0 4.0v12.0a4.0 4.0 0 0 1 -4.0 4.0h-313.4z"/><text x="477.4" y="55.5">276 thousand/s</text></g>
<g class="bench-bar"><text x="138" y="89.5" text-anchor="end">Apache Pulsar</text><path d="M150 75h129.7a4.0 4.0 0 0 1 4.0 4.0v12.0a4.0 4.0 0 0 1 -4.0 4.0h-129.7z"/><text x="293.7" y="89.5">116 thousand/s</text></g>
<g class="bench-bar"><text x="138" y="123.5" text-anchor="end">Redis Streams</text><path d="M150 109h48.2a4.0 4.0 0 0 1 4.0 4.0v12.0a4.0 4.0 0 0 1 -4.0 4.0h-48.2z"/><text x="212.2" y="123.5">45 thousand/s</text></g>
<g class="bench-bar"><text x="138" y="157.5" text-anchor="end">RabbitMQ</text><path d="M150 143h19.1a4.0 4.0 0 0 1 4.0 4.0v12.0a4.0 4.0 0 0 1 -4.0 4.0h-19.1z"/><text x="183.1" y="157.5">20 thousand/s</text></g>
<g class="bench-bar"><text x="138" y="191.5" text-anchor="end">Apache RocketMQ</text><path d="M150 177h7.9a4.0 4.0 0 0 1 4.0 4.0v12.0a4.0 4.0 0 0 1 -4.0 4.0h-7.9z"/><text x="171.9" y="191.5">10 thousand/s</text></g>
<g class="bench-bar"><text x="138" y="225.5" text-anchor="end">NATS JetStream</text><path d="M150 211h0.2a4.0 4.0 0 0 1 4.0 4.0v12.0a4.0 4.0 0 0 1 -4.0 4.0h-0.2z"/><text x="164.2" y="225.5">3.7 thousand/s</text></g>
</svg>
</div>
</figure>

| System | Finished by the workers | Ack p50 | Ack p99 | At a worker p50 | At a worker p99 | CPUs | Memory |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Apache Kafka | 417 thousand/s (353 to 439) † | 5.4 ms | 12 ms | 6.8 ms | 15 ms | 1.45 | 821 MiB |
| Deras | 276 thousand/s (260 to 295) | 0.63 ms | 3.2 ms | 1.1 ms | 4.9 ms | 1.00 | 419 MiB |
| Apache Pulsar | 116 thousand/s (112 to 121) | 4.7 ms | 24 ms | 13 ms | 37 ms | 0.95 | 3114 MiB |
| Redis Streams | 45 thousand/s (44 to 46) | 1.5 ms | 7.8 ms | 1.5 ms | 8.4 ms | 0.65 | 622 MiB |
| RabbitMQ | 20 thousand/s (20 to 22) | 1.8 ms | 19 ms | 1.9 ms | 21 ms | 1.59 | 217 MiB |
| Apache RocketMQ | 10 thousand/s (8.6 to 11) | 6.8 ms | 55 ms | 22 ms | 84 ms | 1.94 | 2763 MiB |
| NATS JetStream | 3.7 thousand/s (3.6 to 3.9) | fell behind | fell behind | fell behind | fell behind | 0.58 | 176 MiB |

† The producers and workers used all of their CPUs, so the server can do more than this.

NATS JetStream did not keep up with 5,000 messages a second, and has no latency to speak of.

## Acknowledged before it is on the disk

A quorum queue of RabbitMQ always syncs first, so it is not in this table.

| System | Finished by the workers | Ack p50 | Ack p99 | At a worker p50 | At a worker p99 | CPUs | Memory |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Apache Kafka | 519 thousand/s (473 to 550) † | 0.57 ms | 9.6 ms | 0.67 ms | 14 ms | 1.72 | 758 MiB |
| Deras | 299 thousand/s (293 to 305) | 0.40 ms | 1.8 ms | 0.70 ms | 3.3 ms | 0.90 | 413 MiB |
| Apache Pulsar | 134 thousand/s (132 to 139) † | 3.8 ms | 8.6 ms | 12 ms | 22 ms | 0.95 | 3170 MiB |
| Redis Streams | 91 thousand/s (74 to 93) | 0.32 ms | 1.5 ms | 0.32 ms | 1.5 ms | 0.73 | 623 MiB |
| NATS JetStream | 52 thousand/s (49 to 53) | 0.20 ms | 1.1 ms | 0.26 ms | 1.7 ms | 0.92 | 96 MiB |
| Apache RocketMQ | 24 thousand/s (23 to 26) | 14 ms | 198 ms | 41 ms | 175 ms | 1.98 | 2765 MiB |

† The producers and workers used all of their CPUs, so the server can do more than this.

## What did better than Deras

On the disk before the ack:

- **Messages finished:** Apache Kafka.
- **CPUs:** Apache Pulsar, Redis Streams and NATS JetStream.
- **Memory:** RabbitMQ and NATS JetStream.

Acknowledged before it is on the disk:

- **Messages finished:** Apache Kafka.
- **Ack p50:** Redis Streams and NATS JetStream.
- **Ack p99:** Redis Streams and NATS JetStream.
- **At a worker p50:** Apache Kafka, Redis Streams and NATS JetStream.
- **At a worker p99:** Redis Streams and NATS JetStream.
- **CPUs:** Redis Streams.
- **Memory:** NATS JetStream.

## Messages that came twice, or not at all

Over all runs of a system. Whatever is not listed delivered each message once.

| System | Acknowledges | Came again | Did not come in time | Refused or not answered |
| --- | --- | --- | --- | --- |
| NATS JetStream | once it is on the disk | 0 | 225000 | 0 |
| Apache RocketMQ | once it is on the disk | 0 | 0 | 27218 |
| Apache RocketMQ | before it is on the disk | 0 | 0 | 53810 |

## How each was set up

The images, the settings and the producers are those of [the comparison of streams](@/docs/how-it-works/comparison.md). What makes each a queue:

| System | Image | Queue | Partitions |
| --- | --- | --- | --- |
| Deras | a release build in `debian:13` | a share group, `QueueConsumer` with 256 messages in flight | 16 |
| Apache Kafka | `apache/kafka:4.4.0` | a share group, the share consumer of librdkafka 2.16, which is a preview, about 256 messages a poll, acknowledged one by one with the next poll | 16 |
| RabbitMQ | `rabbitmq:4.4.2` | a prefetch of 256 | one queue |
| NATS JetStream | `nats:2.15.4` | a stream with work-queue retention and one pull consumer, 256 messages a request | one queue |
| Apache Pulsar | `apachepulsar/pulsar:4.2.6` | a shared subscription, a receiver queue of 256 for each partition, batches of up to 256 messages | 16 |
| Apache RocketMQ | `apache/rocketmq:5.5.0` | pop consumption, 32 messages a pop | 16 |
| Redis Streams | `redis:8.12.2` | a consumer group, `XREADGROUP` of up to 256, an `XACK` for each | one queue |

RabbitMQ, over AMQP 0.9.1 with lapin 4.13, publisher confirms with 1,000 under way, is the only one with a server that is set up differently: a [quorum queue](https://www.rabbitmq.com/docs/quorum-queues) in place of its streams.

## What was the same for all

- **Load:** 8 producers and 64 workers, each with a connection of its own. Systems with partitions have 16, and the others one queue, as an application would make it. Values are random bytes, and nothing is compressed.
- **Work:** none where the queue is kept filled. At 5,000 messages a second, a worker waits 1 ms for each. It takes the next one without waiting for the answer to its acknowledgement, and may hold 256 messages, so that it does not wait for the network. The broker of Kafka hands out whole batches of a producer, so its workers may hold more, and that of RocketMQ 32 at a time.
- **Limits:** producers wait while 65,536 messages are in the queue.
- **Server:** CPUs 0,1 and 8 GiB of memory, page cache included, in a container on the network of the host.
- **Runs:** 3 of each, a full round of all systems before the next, each on an empty server with 10 s of load, or 40 s at the fixed rate, before 15 s are measured. Tables show the middle run, and the lowest and highest in brackets.

## Machine

| | |
| --- | --- |
| CPU | Intel(R) Xeon(R) Processor @ 2.10GHz, 4 of them |
| CPUs of the load | 2,3 |
| Memory | 16087 MiB |
| Kernel | Linux 6.18.44-fc-v5796, Docker 29.10.2 |
| Disk alone | writes 2710 MB/s in sequence, and syncs a block in 43 µs |

## What these numbers do not say

- **Nothing about clusters.** Every system ran as a single node without replicas. Most of them are made to run as a cluster that keeps three copies, and these numbers do not show how they do there. That comparison comes with replication, in M4.
- **Clients differ,** and with 64 workers on two CPUs they weigh much. Kafka's share consumer in librdkafka is a preview, and the client for RocketMQ was written for this.
- **Nothing about failures.** Every worker finishes what it takes. What Deras does with messages that are handed back is in its [own results](@/docs/how-it-works/benchmarks.md).
- **The makers of Deras ran this.** Every setting is above, and one command runs it again. If a system is set up worse than it could be, [say so](https://github.com/aprian1337/deras/issues).

## Run it yourself

```sh
cargo xtask compare run --queues --data-root /path/on/the/disk/to/measure
```

It needs what [the comparison of streams](@/docs/how-it-works/comparison.md) needs, and one to two hours. [results.json](/benchmarks/queues/results.json) has the numbers of every run, and beside it is the latency histogram of each, such as [deras-synced-queue-latency-1k-1.hlog](/benchmarks/queues/deras-synced-queue-latency-1k-1.hlog).
