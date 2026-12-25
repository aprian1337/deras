+++
title = "Benchmark results"
description = "What one Deras node did under load, on which machine, and every number behind it."
weight = 9
+++

<!-- Written by `cargo xtask bench publish`. Run it again instead of editing. -->

Measured on 2026-12-25 with Deras 0.0.1 at commit `10d75241027e`. It is a small virtual machine in a shared cloud, whose file system is mounted without write barriers, so a sync ends at the virtual disk. The numbers show how a node behaves under load, not how fast it can be; runs on dedicated hardware will replace them.

Each record is timed from the moment it was due to be sent, so a pause of the node counts for every record it held up. Every acknowledged record was synced to the disk first. MB/s counts the values of the records, and nothing is compressed.

<figure class="bench-figure">
<figcaption>How long until a message is acknowledged, by the share of messages that took no longer</figcaption>
<div tabindex="0" role="region" aria-label="Chart of acknowledgement latency">
<svg viewBox="0 0 760 360" role="img" aria-label="Acknowledgement latency by percentile; the tables below have the numbers">
<line class="bench-grid" x1="64" x2="588" y1="316.0" y2="316.0"/><text class="bench-axis" x="54" y="320.0" text-anchor="end">1 ms</text>
<line class="bench-grid" x1="64" x2="588" y1="217.3" y2="217.3"/><text class="bench-axis" x="54" y="221.3" text-anchor="end">10 ms</text>
<line class="bench-grid" x1="64" x2="588" y1="118.7" y2="118.7"/><text class="bench-axis" x="54" y="122.7" text-anchor="end">100 ms</text>
<line class="bench-grid" x1="64" x2="588" y1="20.0" y2="20.0"/><text class="bench-axis" x="54" y="24.0" text-anchor="end">1 s</text>
<text class="bench-axis" x="64.0" y="342" text-anchor="middle">50%</text>
<text class="bench-axis" x="163.0" y="342" text-anchor="middle">90%</text>
<text class="bench-axis" x="304.7" y="342" text-anchor="middle">99%</text>
<text class="bench-axis" x="446.3" y="342" text-anchor="middle">99.9%</text>
<text class="bench-axis" x="588.0" y="342" text-anchor="middle">99.99%</text>
<g class="bench-series bench-w1 bench-rate-1"><polyline points="64.0,176.0 163.0,117.9 304.7,100.6 446.3,95.7 588.0,92.7"/>
<circle cx="64.0" cy="176.0" r="4"><title>W1, 643 MB/s: 26 ms</title></circle>
<circle cx="163.0" cy="117.9" r="4"><title>W1, 643 MB/s: 102 ms</title></circle>
<circle cx="304.7" cy="100.6" r="4"><title>W1, 643 MB/s: 152 ms</title></circle>
<circle cx="446.3" cy="95.7" r="4"><title>W1, 643 MB/s: 171 ms</title></circle>
<circle cx="588.0" cy="92.7" r="4"><title>W1, 643 MB/s: 183 ms</title></circle>
<text x="602" y="90.9">W1, 643 MB/s</text></g>
<g class="bench-series bench-w2 bench-rate-1"><polyline points="64.0,264.7 163.0,231.4 304.7,198.3 446.3,141.3 588.0,126.9"/>
<circle cx="64.0" cy="264.7" r="4"><title>W2, 50 MB/s: 3.3 ms</title></circle>
<circle cx="163.0" cy="231.4" r="4"><title>W2, 50 MB/s: 7.2 ms</title></circle>
<circle cx="304.7" cy="198.3" r="4"><title>W2, 50 MB/s: 16 ms</title></circle>
<circle cx="446.3" cy="141.3" r="4"><title>W2, 50 MB/s: 59 ms</title></circle>
<circle cx="588.0" cy="126.9" r="4"><title>W2, 50 MB/s: 82 ms</title></circle>
<text x="602" y="130.9">W2, 50 MB/s</text></g>
<g class="bench-series bench-w2 bench-rate-2"><polyline points="64.0,225.3 163.0,187.6 304.7,167.2 446.3,131.0 588.0,123.2"/>
<circle cx="64.0" cy="225.3" r="4"><title>W2, 200 MB/s: 8.3 ms</title></circle>
<circle cx="163.0" cy="187.6" r="4"><title>W2, 200 MB/s: 20 ms</title></circle>
<circle cx="304.7" cy="167.2" r="4"><title>W2, 200 MB/s: 32 ms</title></circle>
<circle cx="446.3" cy="131.0" r="4"><title>W2, 200 MB/s: 75 ms</title></circle>
<circle cx="588.0" cy="123.2" r="4"><title>W2, 200 MB/s: 90 ms</title></circle>
<text x="602" y="110.9">W2, 200 MB/s</text></g>
<g class="bench-series bench-w2 bench-rate-3"><polyline points="64.0,183.1 163.0,134.0 304.7,100.7 446.3,92.8 588.0,87.6"/>
<circle cx="64.0" cy="183.1" r="4"><title>W2, 500 MB/s: 22 ms</title></circle>
<circle cx="163.0" cy="134.0" r="4"><title>W2, 500 MB/s: 70 ms</title></circle>
<circle cx="304.7" cy="100.7" r="4"><title>W2, 500 MB/s: 152 ms</title></circle>
<circle cx="446.3" cy="92.8" r="4"><title>W2, 500 MB/s: 183 ms</title></circle>
<circle cx="588.0" cy="87.6" r="4"><title>W2, 500 MB/s: 206 ms</title></circle>
<text x="602" y="70.9">W2, 500 MB/s</text></g>
<g class="bench-series bench-w3 bench-rate-1"><polyline points="64.0,107.7 163.0,76.1 304.7,55.0 446.3,43.6 588.0,35.2"/>
<circle cx="64.0" cy="107.7" r="4"><title>W3, 212 MB/s, 2.1 million/s: 129 ms</title></circle>
<circle cx="163.0" cy="76.1" r="4"><title>W3, 212 MB/s, 2.1 million/s: 270 ms</title></circle>
<circle cx="304.7" cy="55.0" r="4"><title>W3, 212 MB/s, 2.1 million/s: 442 ms</title></circle>
<circle cx="446.3" cy="43.6" r="4"><title>W3, 212 MB/s, 2.1 million/s: 577 ms</title></circle>
<circle cx="588.0" cy="35.2" r="4"><title>W3, 212 MB/s, 2.1 million/s: 701 ms</title></circle>
<text x="602" y="39.2">W3, 212 MB/s, 2.1 million/s</text></g>
</svg>
</div>
</figure>

## W1: maximum throughput

Records of 1024 bytes, 100 partitions, 16 producers and 16 consumers. The rate is the highest the consumers kept up with.

| Load | Driver | Ack p50 | p99 | p99.9 | p99.99 | Consumed p99 | Node CPUs | Peak memory | Written per byte |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 443 MB/s, as fast as it goes | io_uring |  |  |  |  |  | 0.57 | 496 MiB | 1.04 |
| 643 MB/s | io_uring | 26 | 152 (133 to 168) | 171 | 183 | 173 | 1.16 | 384 MiB | 1.05 |
| 400 MB/s | io_uring | 17 | 82 (73 to 85) | 133 | 148 | 88 | 0.75 | 313 MiB | 1.06 |
| 400 MB/s, keeping 16 MiB per partition | io_uring | 19 | 52 (49 to 108) | 66 | 112 | 54 | 0.78 | 333 MiB | 1.06 |
| 717 MB/s, as fast as it goes | polling |  |  |  |  |  | 0.85 | 472 MiB | 1.04 |
| 645 MB/s | polling | 22 | 147 (126 to 163) | 170 | 184 | 166 | 1.17 | 392 MiB | 1.05 |

Milliseconds, of the run with the middle p99 of 3, with the lowest and highest p99.

## W2: latency at fixed rates

Records of 1024 bytes, 100 partitions, 16 producers and 16 consumers, at fixed rates.

| Load | Driver | Ack p50 | p99 | p99.9 | p99.99 | Consumed p99 | Node CPUs | Peak memory | Written per byte |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 50 MB/s | io_uring | 3.3 | 16 (9.1 to 37) | 59 | 82 | 16 | 1.33 | 236 MiB | 3.48 |
| 200 MB/s | io_uring | 8.3 | 32 (27 to 86) | 75 | 90 | 35 | 1.28 | 289 MiB | 1.38 |
| 500 MB/s | io_uring | 22 | 152 (119 to 171) | 183 | 206 | 158 | 1.40 | 347 MiB | 1.12 |
| 1000 MB/s, more than it takes | io_uring |  |  |  |  |  | 0.10 | 553 MiB | 8.78 |
| 50 MB/s | polling | 2.3 | 7.6 (5.9 to 29) | 22 | 38 | 8.1 | 1.62 | 225 MiB | 3.74 |

Milliseconds, of the run with the middle p99 of 3, with the lowest and highest p99.

## W3: small records

Records of 100 bytes, 100 partitions, 16 producers and 16 consumers. The rate is the highest the consumers kept up with.

| Load | Driver | Ack p50 | p99 | p99.9 | p99.99 | Consumed p99 | Node CPUs | Peak memory | Written per byte |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 266 MB/s, 2.7 million/s, as fast as it goes | io_uring |  |  |  |  |  | 0.62 | 489 MiB | 1.32 |
| 212 MB/s, 2.1 million/s | io_uring | 129 | 442 (395 to 857) | 577 | 701 | 728 | 0.63 | 398 MiB | 1.34 |

Milliseconds, of the run with the middle p99 of 3, with the lowest and highest p99.

## Machine

| | |
| --- | --- |
| CPU | Intel(R) Xeon(R) Processor @ 2.10GHz |
| CPUs | 0,1 for the node, 2,3 for the load |
| Memory | 16087 MiB |
| Kernel | Linux 6.18.44-fc-v5705 |
| File system | `ext4 (rw,relatime,discard,nobarrier,no_prefetch_block_bitmaps,resv_strict,resuid=65534,resgid=65534)` |
| Disk alone | vda: writes 2575 MB/s in sequence, and syncs a block in 43 µs |
| Caches and buffers of the node | up to 590 MiB |
| Each run | 5 s of load, then 20 s measured, on a node with no data |

## What these numbers do not say

- **The load runs on the same machine as the node,** on CPUs of its own but with one memory and one kernel between them, and nothing crosses a network.
- **One node, one copy.** Replication, which arrives with M4, adds a round trip and a second sync.
- **No TLS and no compression.** The first arrives with M5; the second is the producer's work and makes the disk's lighter.
- **Minutes, not days.** Every run starts on an empty node, so nothing here shows what a full disk or a week of retention does.
- **No other broker was measured.** The first comparison, on the same hardware with each system set up by its own guide, comes with M5.

## Every number

- [results.json](/benchmarks/0.0.2/results.json): each run second by second, the machine, and every option of the node.
- Latency histograms of each run over the time it was measured: [W1-auto-closed](/benchmarks/0.0.2/W1-auto-closed.hlog), [W1-auto-200pct-1](/benchmarks/0.0.2/W1-auto-200pct-1.hlog), [W1-auto-180pct-1](/benchmarks/0.0.2/W1-auto-180pct-1.hlog), [W1-auto-160pct-1](/benchmarks/0.0.2/W1-auto-160pct-1.hlog), [W1-auto-160pct-2](/benchmarks/0.0.2/W1-auto-160pct-2.hlog), [W1-auto-145pct-1](/benchmarks/0.0.2/W1-auto-145pct-1.hlog), [W1-auto-145pct-2](/benchmarks/0.0.2/W1-auto-145pct-2.hlog), [W1-auto-145pct-3](/benchmarks/0.0.2/W1-auto-145pct-3.hlog), [W2-auto-50MBps-1](/benchmarks/0.0.2/W2-auto-50MBps-1.hlog), [W2-auto-50MBps-2](/benchmarks/0.0.2/W2-auto-50MBps-2.hlog), [W2-auto-50MBps-3](/benchmarks/0.0.2/W2-auto-50MBps-3.hlog), [W2-auto-200MBps-1](/benchmarks/0.0.2/W2-auto-200MBps-1.hlog), [W2-auto-200MBps-2](/benchmarks/0.0.2/W2-auto-200MBps-2.hlog), [W2-auto-200MBps-3](/benchmarks/0.0.2/W2-auto-200MBps-3.hlog), [W2-auto-500MBps-1](/benchmarks/0.0.2/W2-auto-500MBps-1.hlog), [W2-auto-500MBps-2](/benchmarks/0.0.2/W2-auto-500MBps-2.hlog), [W2-auto-500MBps-3](/benchmarks/0.0.2/W2-auto-500MBps-3.hlog), [W2-auto-1000MBps-1](/benchmarks/0.0.2/W2-auto-1000MBps-1.hlog), [W3-auto-closed](/benchmarks/0.0.2/W3-auto-closed.hlog), [W3-auto-200pct-1](/benchmarks/0.0.2/W3-auto-200pct-1.hlog), [W3-auto-180pct-1](/benchmarks/0.0.2/W3-auto-180pct-1.hlog), [W3-auto-160pct-1](/benchmarks/0.0.2/W3-auto-160pct-1.hlog), [W3-auto-145pct-1](/benchmarks/0.0.2/W3-auto-145pct-1.hlog), [W3-auto-130pct-1](/benchmarks/0.0.2/W3-auto-130pct-1.hlog), [W3-auto-115pct-1](/benchmarks/0.0.2/W3-auto-115pct-1.hlog), [W3-auto-100pct-1](/benchmarks/0.0.2/W3-auto-100pct-1.hlog), [W3-auto-90pct-1](/benchmarks/0.0.2/W3-auto-90pct-1.hlog), [W3-auto-80pct-1](/benchmarks/0.0.2/W3-auto-80pct-1.hlog), [W3-auto-80pct-2](/benchmarks/0.0.2/W3-auto-80pct-2.hlog), [W3-auto-80pct-3](/benchmarks/0.0.2/W3-auto-80pct-3.hlog), [W1-auto-400MBps-1](/benchmarks/0.0.2/W1-auto-400MBps-1.hlog), [W1-auto-400MBps-2](/benchmarks/0.0.2/W1-auto-400MBps-2.hlog), [W1-auto-400MBps-3](/benchmarks/0.0.2/W1-auto-400MBps-3.hlog), [W1-auto-400MBps-1-keep16MiB](/benchmarks/0.0.2/W1-auto-400MBps-1-keep16MiB.hlog), [W1-auto-400MBps-2-keep16MiB](/benchmarks/0.0.2/W1-auto-400MBps-2-keep16MiB.hlog), [W1-auto-400MBps-3-keep16MiB](/benchmarks/0.0.2/W1-auto-400MBps-3-keep16MiB.hlog), [W1-polling-closed](/benchmarks/0.0.2/W1-polling-closed.hlog), [W1-polling-200pct-1](/benchmarks/0.0.2/W1-polling-200pct-1.hlog), [W1-polling-180pct-1](/benchmarks/0.0.2/W1-polling-180pct-1.hlog), [W1-polling-160pct-1](/benchmarks/0.0.2/W1-polling-160pct-1.hlog), [W1-polling-145pct-1](/benchmarks/0.0.2/W1-polling-145pct-1.hlog), [W1-polling-130pct-1](/benchmarks/0.0.2/W1-polling-130pct-1.hlog), [W1-polling-115pct-1](/benchmarks/0.0.2/W1-polling-115pct-1.hlog), [W1-polling-100pct-1](/benchmarks/0.0.2/W1-polling-100pct-1.hlog), [W1-polling-90pct-1](/benchmarks/0.0.2/W1-polling-90pct-1.hlog), [W1-polling-90pct-2](/benchmarks/0.0.2/W1-polling-90pct-2.hlog), [W1-polling-90pct-3](/benchmarks/0.0.2/W1-polling-90pct-3.hlog), [W2-polling-50MBps-1](/benchmarks/0.0.2/W2-polling-50MBps-1.hlog), [W2-polling-50MBps-2](/benchmarks/0.0.2/W2-polling-50MBps-2.hlog), [W2-polling-50MBps-3](/benchmarks/0.0.2/W2-polling-50MBps-3.hlog).

The histograms are `HdrHistogram` interval logs, which its log analyzer and other tools read.

## Run it yourself

```sh
cargo xtask bench run --data-root /path/on/the/disk/to/measure
```

This builds the node and the load, gives each half of the CPUs, and takes about an hour with the default `laptop` profile. `cargo xtask bench run --help` lists the options.
