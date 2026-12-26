+++
title = "Compared with other brokers"
description = "Deras, Kafka, Redpanda, NATS, Pulsar, RabbitMQ, RocketMQ and Redis under the same load on one machine, with every setting."
weight = 13
+++

<!-- Written by `cargo xtask compare publish`. Run it again instead of editing. -->

The same load on the same machine, one system at a time, measured on 2026-12-25 with Deras at commit `126894d0a6a6`. It is a small virtual machine in a shared cloud, whose file system is mounted without write barriers, so a sync ends at the virtual disk. The numbers compare what these systems do on such a machine; runs on dedicated hardware will follow.

**One node each.** Every system ran as a single node without replicas. Most of them are made to run as a cluster that keeps three copies, and these numbers do not show how they do there.

Throughput is what consumers read while producers send all they can and wait whenever consumers fall behind. Latency, CPU use and memory answer other questions: the first two are at 10,000 messages of 1 KiB a second, and memory is what the server holds after the throughput run, without what the system can drop. An ack is the answer to the producer, and a read is a message in the hands of a consumer, both counted from when the message was due to be sent.

## On the disk before the ack

A message that was acknowledged survives a power cut. This is what Deras does unless it is told otherwise.

<figure class="bench-figure">
<figcaption>Throughput with 1 KiB messages, each on the disk before it is acknowledged</figcaption>
<div tabindex="0" role="region" aria-label="Chart of throughput">
<svg viewBox="0 0 760 246" role="img" aria-label="Throughput of each system; the table below has the numbers">
<g class="bench-bar bench-own"><text x="138" y="21.5" text-anchor="end">Deras</text><path d="M150 7h476.0a4.0 4.0 0 0 1 4.0 4.0v12.0a4.0 4.0 0 0 1 -4.0 4.0h-476.0z"/><text x="640.0" y="21.5">578 MB/s</text></g>
<g class="bench-bar"><text x="138" y="55.5" text-anchor="end">Apache Kafka</text><path d="M150 41h461.9a4.0 4.0 0 0 1 4.0 4.0v12.0a4.0 4.0 0 0 1 -4.0 4.0h-461.9z"/><text x="625.9" y="55.5">561 MB/s</text></g>
<g class="bench-bar"><text x="138" y="89.5" text-anchor="end">Redpanda</text><path d="M150 75h426.5a4.0 4.0 0 0 1 4.0 4.0v12.0a4.0 4.0 0 0 1 -4.0 4.0h-426.5z"/><text x="590.5" y="89.5">518 MB/s</text></g>
<g class="bench-bar"><text x="138" y="123.5" text-anchor="end">Apache Pulsar</text><path d="M150 109h121.1a4.0 4.0 0 0 1 4.0 4.0v12.0a4.0 4.0 0 0 1 -4.0 4.0h-121.1z"/><text x="285.1" y="123.5">151 MB/s</text></g>
<g class="bench-bar"><text x="138" y="157.5" text-anchor="end">Apache RocketMQ</text><path d="M150 143h104.1a4.0 4.0 0 0 1 4.0 4.0v12.0a4.0 4.0 0 0 1 -4.0 4.0h-104.1z"/><text x="268.1" y="157.5">130 MB/s</text></g>
<g class="bench-bar"><text x="138" y="191.5" text-anchor="end">Redis Streams</text><path d="M150 177h81.9a4.0 4.0 0 0 1 4.0 4.0v12.0a4.0 4.0 0 0 1 -4.0 4.0h-81.9z"/><text x="245.9" y="191.5">103 MB/s</text></g>
<g class="bench-bar"><text x="138" y="225.5" text-anchor="end">NATS JetStream</text><path d="M150 211h10.5a4.0 4.0 0 0 1 4.0 4.0v12.0a4.0 4.0 0 0 1 -4.0 4.0h-10.5z"/><text x="174.5" y="225.5">17 MB/s</text></g>
</svg>
</div>
</figure>

| System | 1 KiB messages | 100 byte messages |
| --- | --- | --- |
| Deras | 578 MB/s (437 to 587) | 2.04 million/s (1.84 to 2.07) † |
| Apache Kafka | 561 MB/s (530 to 617) † | 1.50 million/s (1.30 to 1.60) † |
| Redpanda | 518 MB/s (496 to 561) † | 1.44 million/s (1.24 to 1.60) † |
| Apache Pulsar | 151 MB/s (127 to 154) † | 181 thousand/s (166 to 185) † |
| Apache RocketMQ | 130 MB/s (108 to 132) | 310 thousand/s (229 to 326) |
| Redis Streams | 103 MB/s (86 to 109) | 321 thousand/s (261 to 327) |
| NATS JetStream | 17 MB/s (15 to 18) | 21 thousand/s (20 to 22) |

† The producers and consumers used all of their CPUs, so the server can do more than this.

At 10,000 messages a second, and the memory after the throughput run:

| System | Ack p50 | Ack p99 | Read p50 | Read p99 | CPUs | Memory |
| --- | --- | --- | --- | --- | --- | --- |
| Deras | 0.4 ms | 1.6 ms (1.4 to 1.7) | 0.4 ms | 1.6 ms (1.4 to 1.8) | 0.68 | 441 MiB |
| Apache Kafka | 4.5 ms | 17 ms (7.5 to 26) | 4.6 ms | 18 ms (7.6 to 26) | 0.66 | 731 MiB |
| Redpanda | 0.7 ms | 4.9 ms (1.5 to 4.9) | 0.7 ms | 5.3 ms (1.9 to 5.5) | 1.77 | 3847 MiB |
| Apache Pulsar | 13 ms | 38 ms (32 to 47) | 18 ms | 43 ms (38 to 52) | 0.64 | 3166 MiB |
| Apache RocketMQ | 1.1 ms | 7.3 ms (5.7 to 8.1) | 1.8 ms | 8.1 ms (6.6 to 9.3) | 1.85 | 2761 MiB |
| Redis Streams | 0.7 ms | 19 ms (18 to 19) | 0.8 ms | 21 ms (20 to 22) | 0.39 | 614 MiB |
| NATS JetStream | 0.4 ms | 14 ms (2.0 to 21) | 0.5 ms | 18 ms (2.3 to 23) | 1.13 | 894 MiB |

RabbitMQ Streams is not in these tables, because it cannot sync before it acknowledges.

## Acknowledged before it is on the disk

The server has the message, and a power cut loses the last ones. In a cluster the other copies make up for that, which is why it is the default of several of these.

| System | 1 KiB messages | 100 byte messages |
| --- | --- | --- |
| Apache Kafka | 639 MB/s (530 to 655) † | 1.55 million/s (1.12 to 1.66) † |
| Redpanda | 576 MB/s (572 to 655) † | 1.55 million/s (1.25 to 1.57) † |
| Deras | 526 MB/s (497 to 622) | 2.10 million/s (1.79 to 2.12) † |
| RabbitMQ Streams | 222 MB/s (209 to 250) | 414 thousand/s (411 to 427) |
| Redis Streams | 194 MB/s (180 to 200) | 459 thousand/s (448 to 479) |
| Apache Pulsar | 159 MB/s (142 to 159) † | 180 thousand/s (174 to 196) † |
| Apache RocketMQ | 152 MB/s (130 to 160) | 326 thousand/s (320 to 332) |
| NATS JetStream | 120 MB/s (110 to 124) | 142 thousand/s (120 to 148) |

† The producers and consumers used all of their CPUs, so the server can do more than this.

At 10,000 messages a second, and the memory after the throughput run:

| System | Ack p50 | Ack p99 | Read p50 | Read p99 | CPUs | Memory |
| --- | --- | --- | --- | --- | --- | --- |
| Apache Kafka | 0.2 ms | 1.6 ms (1.3 to 1.9) | 0.3 ms | 1.8 ms (1.6 to 2.1) | 1.38 | 723 MiB |
| Redpanda | 0.4 ms | 0.9 ms (0.8 to 0.9) | 0.5 ms | 1.1 ms (1.0 to 1.2) | 1.61 | 3856 MiB |
| Deras | 0.3 ms | 1.1 ms (0.9 to 19) | 0.3 ms | 1.1 ms (0.9 to 19) | 0.53 | 447 MiB |
| RabbitMQ Streams | 0.4 ms | 3.4 ms (3.3 to 3.4) | 0.6 ms | 4.0 ms (3.9 to 4.0) | 1.86 | 132 MiB |
| Redis Streams | 0.2 ms | 0.5 ms (0.4 to 0.6) | 0.2 ms | 0.5 ms (0.4 to 0.6) | 0.45 | 621 MiB |
| Apache Pulsar | 9.6 ms | 13 ms (13 to 14) | 15 ms | 21 ms (21 to 22) | 0.69 | 3203 MiB |
| Apache RocketMQ | 0.3 ms | 2.9 ms (2.9 to 4.3) | 1.1 ms | 4.3 ms (4.2 to 5.9) | 1.70 | 2765 MiB |
| NATS JetStream | 0.2 ms | 0.3 ms (0.3 to 0.5) | 0.2 ms | 0.4 ms (0.3 to 0.6) | 0.97 | 3081 MiB |

## Redis Pub/Sub, which keeps nothing

Pub/Sub passes a message to whoever listens at that moment and forgets it. Nobody can read it later, and a consumer that is too slow is cut off and misses what came meanwhile. So it is not in the tables above, and what got lost is part of its result. Its ack says that Redis has passed the message on.

| Load | Read by consumers | Lost | Ack p99 | Read p99 |
| --- | --- | --- | --- | --- |
| 1 KiB messages, all it takes | 89 MB/s (73 to 119) | 90.76% | | |
| 100 byte messages, all it takes | 955 thousand/s (951 to 973) | none | | |
| 1 KiB messages, 10,000 a second | 10 MB/s | none | 0.3 ms (0.2 to 0.3) | 0.3 ms (0.2 to 0.3) |

## What did better than Deras

On the disk before the ack:

- **CPU at 10,000 messages a second:** Apache Kafka, Apache Pulsar and Redis Streams.

Acknowledged before it is on the disk:

- **Throughput with 1 KiB messages:** Apache Kafka and Redpanda.
- **Ack p50:** Apache Kafka, Redis Streams and NATS JetStream.
- **Ack p99:** Redpanda, Redis Streams and NATS JetStream.
- **Read p50:** Redis Streams and NATS JetStream.
- **Read p99:** Redpanda, Redis Streams and NATS JetStream.
- **CPU at 10,000 messages a second:** Redis Streams.
- **Memory:** RabbitMQ Streams.

## Publishes that failed

A producer that has too much under way can be refused, or wait for an ack until it gives up. Each run counts those from its first message on, warm-up included. No other system had any.

| System | Acknowledges | Load | Failed in a run |
| --- | --- | --- | --- |
| NATS JetStream | once it is on the disk | 1 KiB messages, all it takes | 0 to 4 |
| Apache RocketMQ | once it is on the disk | 10,000 messages a second | 1440 to 2046 |
| Apache RocketMQ | before it is on the disk | 1 KiB messages, all it takes | 0 to 126 |
| Apache RocketMQ | before it is on the disk | 10,000 messages a second | 1078 to 2334 |

## How each was set up

The newest stable version of each, from its official image. Whatever is not listed is as the image has it, sizes of heaps and caches included.

| System | On the disk before the ack | Acknowledged before |
| --- | --- | --- |
| Deras | `fsync=per-batch`, its default | `fsync=interval:1000` |
| Apache Kafka | `log.flush.interval.messages=1` | its default, which leaves syncing to the system |
| Redpanda | `acks=all` with `write.caching=false`, its default | `write.caching=true` |
| NATS JetStream | `sync_interval: always` | `sync_interval: 2m`, its default |
| Apache Pulsar | `journalSyncData=true`, the default of a bookie | `journalSyncData=false`, the default of its standalone server |
| Apache RocketMQ | `flushDiskType=SYNC_FLUSH` | `flushDiskType=ASYNC_FLUSH`, its default |
| Redis Streams | `appendonly yes`, `appendfsync always` | `appendonly yes`, `appendfsync everysec`, its default |
| RabbitMQ Streams | cannot | its only way: it leaves syncing to the system |

| System | Image | Client |
| --- | --- | --- |
| Deras | a release build in `debian:13` | its Rust SDK, `Preset::HighThroughput` and `Preset::LowLatency` |
| Apache Kafka | `apache/kafka:4.4.0` | librdkafka 2.16, `acks=all`, idempotent, batches of up to 1 MB, `linger.ms` 10 for throughput and 0 for latency, or 5 where it syncs each batch, which made it faster |
| Redpanda | `redpandadata/redpanda:v26.3.2` | librdkafka 2.16, `acks=all`, idempotent, batches of up to 1 MB, `linger.ms` 10 for throughput and 0 for latency |
| NATS JetStream | `nats:2.15.4` | async-nats 0.53, asynchronous publishing with 5,000 under way, consumers without acks |
| Apache Pulsar | `apachepulsar/pulsar:4.2.6` | pulsar-rs 6.9, batches of up to 1,000 messages or 128 KiB, 10 ms and 1 ms, readers |
| Apache RocketMQ | `apache/rocketmq:5.5.0` | one written for this, with the protocol of the Java client and batches of 128 KiB |
| Redis Streams | `redis:8.12.2` | redis-rs 1.8, pipelines of 128 `XADD`, `XREAD` of up to 1,000 |
| RabbitMQ Streams | `rabbitmq:4.4.2` | rabbitmq-stream-client 0.11 with its defaults |
| Redis Pub/Sub | `redis:8.12.2` | redis-rs 1.8, pipelines of 128 `PUBLISH` |

Beyond that:

- **Redpanda** gets 4 GiB of memory, takes all of it when it starts, and shares it out by itself. So its memory in the tables is what it was given, not what it needed.
- **NATS** has streams and no partitions, so each partition is a stream. Its server takes at most 10,000 messages that wait for a stream, so its producers have 5,000 under way, the limit of its client.
- **Redis** keeps its streams in memory, so each is cut to about 32 MiB with `MAXLEN ~`.
- **RocketMQ** refuses what has waited in its queue for 200 ms, so its producers have 512 KiB under way. It hands out 32 messages or 256 KiB at a time by default. Here it may hand out 1,024 or 1 MiB (`maxTransferCountOnMessageInMemory`, `maxTransferBytesOnMessageInMemory`).

## What was the same for all

- **Load:** 8 producers and 8 consumers, each with a connection of its own, and 16 partitions. Values are random bytes, and nothing is compressed.
- **Limits:** a producer has at most 8 MiB or 32,768 messages under way, and waits while consumers are more than 128 MiB behind.
- **Server:** CPUs 0,1 and 8 GiB of memory, page cache included, in a container on the network of the host.
- **Runs:** 3 of each, a full round of all systems before the next, each on an empty server with 10 s of load, or 40 s at the fixed rate, before 15 s are measured. Tables show the middle run, and the lowest and highest in brackets.

## Machine

| | |
| --- | --- |
| CPU | Intel(R) Xeon(R) Processor @ 2.10GHz, 4 of them |
| CPUs of the load | 2,3 |
| Memory | 16087 MiB |
| Kernel | Linux 6.18.44-fc-v5705, Docker 29.10.2 |
| Disk alone | writes 2659 MB/s in sequence, and syncs a block in 47 µs |

## What these numbers do not say

- **Nothing about clusters.** Every system ran as a single node without replicas. Most of them are made to run as a cluster that keeps three copies, and these numbers do not show how they do there. That comparison comes with replication, in M4.
- **Nothing about other machines.** Two CPUs are few. A system that uses many threads or a large heap may gain more from a larger machine than another.
- **The disk is unusually quick to sync.** On one that takes milliseconds, the first table would look different, most of all for systems that sync more often.
- **Clients differ.** Each has its own way to batch, and the one for RocketMQ was written for this. Another client can give another result.
- **The makers of Deras ran this.** Every setting is above, and one command runs it again. If a system is set up worse than it could be, [say so](https://github.com/aprian1337/deras/issues).

## Run it yourself

```sh
cargo xtask compare run --data-root /path/on/the/disk/to/measure
```

It needs Linux with four CPUs, Docker, 40 GB of disk, CMake and `protoc` to build the clients, and two to three hours. If it stops, the same command goes on where it was. [results.json](/benchmarks/comparison/results.json) has the numbers of every run, and beside it is the latency histogram of each, such as [deras-synced-latency-1k-1.hlog](/benchmarks/comparison/deras-synced-latency-1k-1.hlog).
