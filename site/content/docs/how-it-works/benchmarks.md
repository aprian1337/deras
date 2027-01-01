+++
title = "Benchmark results"
description = "What one Deras node did under load, on which machine, and every number behind it."
weight = 13
+++

<!-- Written by `cargo xtask bench publish`. Run it again instead of editing. -->

Measured on 2027-01-01 with Deras 0.0.1 at commit `99384d499992`. It is a small virtual machine in a shared cloud, whose file system is mounted without write barriers, so a sync ends at the virtual disk. The numbers show how a node behaves under load, not how fast it can be; runs on dedicated hardware will replace them.

Each record is timed from the moment it was due to be sent, so a pause of the node counts for every record it held up. Every acknowledged record was synced to the disk first. MB/s counts the values of the records, and nothing is compressed. Where a load goes as fast as it can, producers do not wait for consumers. Those fall behind, and the node holds what they have yet to read, up to the limit of its caches.

<figure class="bench-figure">
<figcaption>How long until a message is acknowledged, by the share of messages that took no longer</figcaption>
<div tabindex="0" role="region" aria-label="Chart of acknowledgement latency">
<svg viewBox="0 0 760 360" role="img" aria-label="Acknowledgement latency by percentile; the tables below have the numbers">
<line class="bench-grid" x1="64" x2="588" y1="316.0" y2="316.0"/><text class="bench-axis" x="54" y="320.0" text-anchor="end">0.1 ms</text>
<line class="bench-grid" x1="64" x2="588" y1="242.0" y2="242.0"/><text class="bench-axis" x="54" y="246.0" text-anchor="end">1 ms</text>
<line class="bench-grid" x1="64" x2="588" y1="168.0" y2="168.0"/><text class="bench-axis" x="54" y="172.0" text-anchor="end">10 ms</text>
<line class="bench-grid" x1="64" x2="588" y1="94.0" y2="94.0"/><text class="bench-axis" x="54" y="98.0" text-anchor="end">100 ms</text>
<line class="bench-grid" x1="64" x2="588" y1="20.0" y2="20.0"/><text class="bench-axis" x="54" y="24.0" text-anchor="end">1 s</text>
<text class="bench-axis" x="64.0" y="342" text-anchor="middle">50%</text>
<text class="bench-axis" x="163.0" y="342" text-anchor="middle">90%</text>
<text class="bench-axis" x="304.7" y="342" text-anchor="middle">99%</text>
<text class="bench-axis" x="446.3" y="342" text-anchor="middle">99.9%</text>
<text class="bench-axis" x="588.0" y="342" text-anchor="middle">99.99%</text>
<g class="bench-series bench-w1 bench-rate-1"><polyline points="64.0,148.7 163.0,134.0 304.7,89.9 446.3,78.1 588.0,73.3"/>
<circle cx="64.0" cy="148.7" r="4"><title>W1, 570 MB/s: 18 ms</title></circle>
<circle cx="163.0" cy="134.0" r="4"><title>W1, 570 MB/s: 29 ms</title></circle>
<circle cx="304.7" cy="89.9" r="4"><title>W1, 570 MB/s: 113 ms</title></circle>
<circle cx="446.3" cy="78.1" r="4"><title>W1, 570 MB/s: 164 ms</title></circle>
<circle cx="588.0" cy="73.3" r="4"><title>W1, 570 MB/s: 190 ms</title></circle>
<text x="602" y="58.5">W1, 570 MB/s</text></g>
<g class="bench-series bench-w2 bench-rate-1"><polyline points="64.0,242.8 163.0,226.4 304.7,199.9 446.3,145.3 588.0,135.6"/>
<circle cx="64.0" cy="242.8" r="4"><title>W2, 50 MB/s: 0.98 ms</title></circle>
<circle cx="163.0" cy="226.4" r="4"><title>W2, 50 MB/s: 1.6 ms</title></circle>
<circle cx="304.7" cy="199.9" r="4"><title>W2, 50 MB/s: 3.7 ms</title></circle>
<circle cx="446.3" cy="145.3" r="4"><title>W2, 50 MB/s: 20 ms</title></circle>
<circle cx="588.0" cy="135.6" r="4"><title>W2, 50 MB/s: 27 ms</title></circle>
<text x="602" y="139.6">W2, 50 MB/s</text></g>
<g class="bench-series bench-w2 bench-rate-2"><polyline points="64.0,214.9 163.0,181.0 304.7,147.1 446.3,120.3 588.0,110.5"/>
<circle cx="64.0" cy="214.9" r="4"><title>W2, 200 MB/s: 2.3 ms</title></circle>
<circle cx="163.0" cy="181.0" r="4"><title>W2, 200 MB/s: 6.7 ms</title></circle>
<circle cx="304.7" cy="147.1" r="4"><title>W2, 200 MB/s: 19 ms</title></circle>
<circle cx="446.3" cy="120.3" r="4"><title>W2, 200 MB/s: 44 ms</title></circle>
<circle cx="588.0" cy="110.5" r="4"><title>W2, 200 MB/s: 60 ms</title></circle>
<text x="602" y="114.5">W2, 200 MB/s</text></g>
<g class="bench-series bench-w2 bench-rate-3"><polyline points="64.0,174.3 163.0,123.9 304.7,83.4 446.3,77.0 588.0,74.5"/>
<circle cx="64.0" cy="174.3" r="4"><title>W2, 500 MB/s: 8.2 ms</title></circle>
<circle cx="163.0" cy="123.9" r="4"><title>W2, 500 MB/s: 39 ms</title></circle>
<circle cx="304.7" cy="83.4" r="4"><title>W2, 500 MB/s: 139 ms</title></circle>
<circle cx="446.3" cy="77.0" r="4"><title>W2, 500 MB/s: 170 ms</title></circle>
<circle cx="588.0" cy="74.5" r="4"><title>W2, 500 MB/s: 184 ms</title></circle>
<text x="602" y="78.5">W2, 500 MB/s</text></g>
<g class="bench-series bench-w3 bench-rate-1"><polyline points="64.0,139.8 163.0,102.0 304.7,82.8 446.3,73.2 588.0,70.1"/>
<circle cx="64.0" cy="139.8" r="4"><title>W3, 2.1 million/s: 24 ms</title></circle>
<circle cx="163.0" cy="102.0" r="4"><title>W3, 2.1 million/s: 78 ms</title></circle>
<circle cx="304.7" cy="82.8" r="4"><title>W3, 2.1 million/s: 142 ms</title></circle>
<circle cx="446.3" cy="73.2" r="4"><title>W3, 2.1 million/s: 191 ms</title></circle>
<circle cx="588.0" cy="70.1" r="4"><title>W3, 2.1 million/s: 211 ms</title></circle>
<text x="602" y="38.5">W3, 2.1 million/s</text></g>
</svg>
</div>
</figure>

## W1: maximum throughput

Records of 1024 bytes, 100 partitions, 16 producers and 16 consumers. The rate is the highest the consumers kept up with.

| Load | Driver | Ack p50 | p99 | p99.9 | p99.99 | Consumed p99 | Node CPUs | Peak memory | Written per byte |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 570 MB/s, as fast as it goes | io_uring |  |  |  |  |  | 0.88 | 3694 MiB | 1.04 |
| 570 MB/s | io_uring | 18 | 113 (98 to 120) | 164 | 190 | 115 | 1.00 | 452 MiB | 1.05 |
| 400 MB/s | io_uring | 17 | 75 (54 to 78) | 152 | 179 | 75 | 0.71 | 350 MiB | 1.06 |
| 400 MB/s, keeping 16 MiB per partition | io_uring | 18 | 72 (68 to 230) | 106 | 139 | 72 | 0.70 | 378 MiB | 1.06 |
| 449 MB/s, as fast as it goes | polling |  |  |  |  |  | 0.63 | 3716 MiB | 1.04 |
| 651 MB/s | polling | 18 | 75 (49 to 272) | 128 | 172 | 78 | 1.07 | 522 MiB | 1.05 |

Milliseconds, of the run with the middle p99 of 3, with the lowest and highest p99.

## W2: latency at fixed rates

Records of 1024 bytes, 100 partitions, 16 producers and 16 consumers, at fixed rates.

| Load | Driver | Ack p50 | p99 | p99.9 | p99.99 | Consumed p99 | Node CPUs | Peak memory | Written per byte |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 50 MB/s | io_uring | 0.98 | 3.7 (2.9 to 4.0) | 20 | 27 | 3.7 | 1.42 | 225 MiB | 3.30 |
| 200 MB/s | io_uring | 2.3 | 19 (13 to 56) | 44 | 60 | 19 | 1.51 | 285 MiB | 1.46 |
| 500 MB/s | io_uring | 8.2 | 139 (137 to 288) | 170 | 184 | 139 | 1.63 | 350 MiB | 1.14 |
| 1000 MB/s, more than it takes | io_uring |  |  |  |  |  | 0.21 | 1956 MiB | 1.52 |
| 50 MB/s | polling | 1.3 | 4.1 (3.4 to 5.5) | 29 | 40 | 4.2 | 1.53 | 233 MiB | 2.87 |

Milliseconds, of the run with the middle p99 of 3, with the lowest and highest p99.

## W3: small records

Records of 100 bytes, 100 partitions, 16 producers and 16 consumers. The rate is the highest the consumers kept up with.

| Load | Driver | Ack p50 | p99 | p99.9 | p99.99 | Consumed p99 | Node CPUs | Peak memory | Written per byte |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 296 MB/s, 3.0 million/s, as fast as it goes | io_uring |  |  |  |  |  | 0.64 | 3553 MiB | 1.32 |
| 207 MB/s, 2.1 million/s | io_uring | 24 | 142 (73 to 186) | 191 | 211 | 155 | 0.64 | 441 MiB | 1.35 |

Milliseconds, of the run with the middle p99 of 3, with the lowest and highest p99.

## Machine

| | |
| --- | --- |
| CPU | Intel(R) Xeon(R) Processor @ 2.10GHz |
| CPUs | 0,1 for the node, 2,3 for the load |
| Memory | 16087 MiB |
| Kernel | Linux 6.18.44-fc-v5796 |
| File system | `ext4 (rw,relatime,discard,nobarrier,no_prefetch_block_bitmaps,resv_strict,resuid=65534,resgid=65534)` |
| Disk alone | vda: writes 3555 MB/s in sequence, and syncs a block in 34 µs |
| Caches and buffers of the node | up to 3840 MiB |
| Each run | 5 s of load, then 20 s measured, on a node with no data |

## What these numbers do not say

- **The load runs on the same machine as the node,** on CPUs of its own but with one memory and one kernel between them, and nothing crosses a network.
- **One node, one copy.** Replication, which arrives with M4, adds a round trip and a second sync.
- **No TLS and no compression.** The first arrives with M5; the second is the producer's work and makes the disk's lighter.
- **Minutes, not days.** Every run starts on an empty node, so nothing here shows what a full disk or a week of retention does.
- **Nothing about other brokers.** [Compared with other brokers](@/docs/how-it-works/comparison.md) has those, on this machine and under a load of its own.

## Every number

- [results.json](/benchmarks/0.0.2/results.json): each run second by second, the machine, and every option of the node.
- Latency histograms of each run in the tables, over the time it was measured: [W1-auto-closed](/benchmarks/0.0.2/W1-auto-closed.hlog), [W1-auto-100pct-1](/benchmarks/0.0.2/W1-auto-100pct-1.hlog), [W1-auto-100pct-2](/benchmarks/0.0.2/W1-auto-100pct-2.hlog), [W1-auto-100pct-3](/benchmarks/0.0.2/W1-auto-100pct-3.hlog), [W1-auto-400MBps-1](/benchmarks/0.0.2/W1-auto-400MBps-1.hlog), [W1-auto-400MBps-2](/benchmarks/0.0.2/W1-auto-400MBps-2.hlog), [W1-auto-400MBps-3](/benchmarks/0.0.2/W1-auto-400MBps-3.hlog), [W1-auto-400MBps-1-keep16MiB](/benchmarks/0.0.2/W1-auto-400MBps-1-keep16MiB.hlog), [W1-auto-400MBps-2-keep16MiB](/benchmarks/0.0.2/W1-auto-400MBps-2-keep16MiB.hlog), [W1-auto-400MBps-3-keep16MiB](/benchmarks/0.0.2/W1-auto-400MBps-3-keep16MiB.hlog), [W1-polling-closed](/benchmarks/0.0.2/W1-polling-closed.hlog), [W1-polling-145pct-1](/benchmarks/0.0.2/W1-polling-145pct-1.hlog), [W1-polling-145pct-2](/benchmarks/0.0.2/W1-polling-145pct-2.hlog), [W1-polling-145pct-3](/benchmarks/0.0.2/W1-polling-145pct-3.hlog), [W2-auto-50MBps-1](/benchmarks/0.0.2/W2-auto-50MBps-1.hlog), [W2-auto-50MBps-2](/benchmarks/0.0.2/W2-auto-50MBps-2.hlog), [W2-auto-50MBps-3](/benchmarks/0.0.2/W2-auto-50MBps-3.hlog), [W2-auto-200MBps-1](/benchmarks/0.0.2/W2-auto-200MBps-1.hlog), [W2-auto-200MBps-2](/benchmarks/0.0.2/W2-auto-200MBps-2.hlog), [W2-auto-200MBps-3](/benchmarks/0.0.2/W2-auto-200MBps-3.hlog), [W2-auto-500MBps-1](/benchmarks/0.0.2/W2-auto-500MBps-1.hlog), [W2-auto-500MBps-2](/benchmarks/0.0.2/W2-auto-500MBps-2.hlog), [W2-auto-500MBps-3](/benchmarks/0.0.2/W2-auto-500MBps-3.hlog), [W2-auto-1000MBps-1](/benchmarks/0.0.2/W2-auto-1000MBps-1.hlog), [W2-polling-50MBps-1](/benchmarks/0.0.2/W2-polling-50MBps-1.hlog), [W2-polling-50MBps-2](/benchmarks/0.0.2/W2-polling-50MBps-2.hlog), [W2-polling-50MBps-3](/benchmarks/0.0.2/W2-polling-50MBps-3.hlog), [W3-auto-closed](/benchmarks/0.0.2/W3-auto-closed.hlog), [W3-auto-70pct-1](/benchmarks/0.0.2/W3-auto-70pct-1.hlog), [W3-auto-70pct-2](/benchmarks/0.0.2/W3-auto-70pct-2.hlog), [W3-auto-70pct-3](/benchmarks/0.0.2/W3-auto-70pct-3.hlog). Those of the tries on the way to the highest rate are beside them, under their names in `results.json`.

The histograms are `HdrHistogram` interval logs, which its log analyzer and other tools read.

## Run it yourself

```sh
cargo xtask bench run --data-root /path/on/the/disk/to/measure
```

This builds the node and the load, gives each half of the CPUs, and takes about an hour with the default `laptop` profile. `cargo xtask bench run --help` lists the options.
