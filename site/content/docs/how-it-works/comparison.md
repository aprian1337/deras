+++
title = "Compared with other brokers"
description = "Deras, Kafka, Redpanda, Iggy, NATS, Pulsar, RabbitMQ, RocketMQ and Redis under the same load on one machine, with every setting."
weight = 14
+++

<!-- Written by `cargo xtask compare publish`. Run it again instead of editing. -->

The same load on the same machine, one system at a time, measured on 2027-01-01 with Deras at commit `8e38c85`. It is a small virtual machine in a shared cloud, whose file system is mounted without write barriers, so a sync ends at the virtual disk. The numbers compare what these systems do on such a machine; runs on dedicated hardware will follow.

**One node each.** Every system ran as a single node without replicas. Most of them are made to run as a cluster that keeps three copies, and these numbers do not show how they do there.

Throughput is what consumers read while producers send all they can and wait whenever consumers fall behind. Latency, CPU use and memory answer other questions: the first two are at 10,000 messages of 1 KiB a second, and memory is what the programs of the server hold after the throughput run. The page cache, which the system drops when it needs the room, is apart. An ack is the answer to the producer, and a read is a message in the hands of a consumer, both counted from when the message was due to be sent.

## On the disk before the ack

A message that was acknowledged survives a power cut. This is what Deras does unless it is told otherwise.

<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 280" role="img" aria-label="Throughput with 1 KiB messages">
<text x="0.0" y="16.0" class="title">Throughput with 1 KiB messages</text>
<text x="136.0" y="52.0" class="name own">Deras</text>
<path class="bar own" d="M148 38.0h448.3a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-448.3z"><title>Deras: 851 MB/s (runs from 851 MB/s to 909 MB/s)</title></path>
<path d="M599.1 47.0L630.0 47.0" class="range"/>
<path d="M599.1 43.0L599.1 51.0" class="range"/>
<path d="M630.0 43.0L630.0 51.0" class="range"/>
<text x="640.0" y="52.0" class="value">851 MB/s</text>
<text x="136.0" y="82.0" class="name">Apache Iggy</text>
<path class="bar" d="M148 68.0h376.1a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-376.1z"><title>Apache Iggy: 715 MB/s (runs from 683 MB/s to 800 MB/s)</title></path>
<path d="M510.2 77.0L572.5 77.0" class="range"/>
<path d="M510.2 73.0L510.2 81.0" class="range"/>
<path d="M572.5 73.0L572.5 81.0" class="range"/>
<text x="582.5" y="82.0" class="value">715 MB/s</text>
<text x="136.0" y="112.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 98.0h354.7a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-354.7z"><title>Apache Kafka: 675 MB/s † (runs from 595 MB/s to 687 MB/s)</title></path>
<path d="M463.6 107.0L512.1 107.0" class="range"/>
<path d="M463.6 103.0L463.6 111.0" class="range"/>
<path d="M512.1 103.0L512.1 111.0" class="range"/>
<text x="522.1" y="112.0" class="value">675 MB/s †</text>
<text x="136.0" y="142.0" class="name">Redpanda</text>
<path class="bar" d="M148 128.0h343.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-343.4z"><title>Redpanda: 653 MB/s † (runs from 579 MB/s to 664 MB/s)</title></path>
<path d="M454.9 137.0L500.1 137.0" class="range"/>
<path d="M454.9 133.0L454.9 141.0" class="range"/>
<path d="M500.1 133.0L500.1 141.0" class="range"/>
<text x="510.1" y="142.0" class="value">653 MB/s †</text>
<text x="136.0" y="172.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 158.0h71.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-71.4z"><title>Apache Pulsar: 140 MB/s † (runs from 139 MB/s to 147 MB/s)</title></path>
<path d="M221.5 167.0L226.1 167.0" class="range"/>
<path d="M221.5 163.0L221.5 171.0" class="range"/>
<path d="M226.1 163.0L226.1 171.0" class="range"/>
<text x="236.1" y="172.0" class="value">140 MB/s †</text>
<text x="136.0" y="202.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 188.0h56.3a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-56.3z"><title>Apache RocketMQ: 112 MB/s (runs from 106 MB/s to 123 MB/s)</title></path>
<path d="M204.5 197.0L213.2 197.0" class="range"/>
<path d="M204.5 193.0L204.5 201.0" class="range"/>
<path d="M213.2 193.0L213.2 201.0" class="range"/>
<text x="223.2" y="202.0" class="value">112 MB/s</text>
<text x="136.0" y="232.0" class="name">Redis Streams</text>
<path class="bar" d="M148 218.0h49.9a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-49.9z"><title>Redis Streams: 100 MB/s (runs from 88 MB/s to 111 MB/s)</title></path>
<path d="M194.7 227.0L206.9 227.0" class="range"/>
<path d="M194.7 223.0L194.7 231.0" class="range"/>
<path d="M206.9 223.0L206.9 231.0" class="range"/>
<text x="216.9" y="232.0" class="value">100 MB/s</text>
<text x="136.0" y="262.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 248.0h6.1a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-6.1z"><title>NATS JetStream: 17 MB/s (runs from 17 MB/s to 18 MB/s)</title></path>
<text x="167.6" y="262.0" class="value">17 MB/s</text>
<path d="M148.0 32.0L148.0 272.0" class="axis"/>
</svg>
</div>
</figure>

| System | 1 KiB messages | 100 byte messages |
| --- | --- | --- |
| Deras | 851 MB/s (851 to 909) | 2.12 million/s (1.98 to 2.21) † |
| Apache Iggy | 715 MB/s (683 to 800) | 1.86 million/s (1.72 to 1.86) † |
| Apache Kafka | 675 MB/s (595 to 687) † | 1.40 million/s (1.31 to 1.53) † |
| Redpanda | 653 MB/s (579 to 664) † | 1.44 million/s (1.27 to 1.49) † |
| Apache Pulsar | 140 MB/s (139 to 147) † | 172 thousand/s (164 to 181) † |
| Apache RocketMQ | 112 MB/s (106 to 123) | 326 thousand/s (314 to 350) |
| Redis Streams | 100 MB/s (88 to 111) | 301 thousand/s (285 to 310) |
| NATS JetStream | 17 MB/s (17 to 18) | 21 thousand/s (18 to 21) |

† The producers and consumers used all of their CPUs, so the server can do more than this.

<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 558" role="img" aria-label="Every second of every round, one system to a row">
<text x="0.0" y="16.0" class="title">Every second of every round, one system to a row</text>
<text x="156.0" y="38.0" class="measure">Messages read</text>
<text x="156.0" y="53.0" class="unit">thousand/s</text>
<path class="window" d="M188.6 66.0H253.9V110.0H188.6z"/>
<path d="M156.0 110.0L254.0 110.0" class="axis"/>
<text x="151.0" y="114.0" class="tick end">0</text>
<path d="M156.0 88.0L254.0 88.0" class="grid"/>
<path d="M156.0 66.0L254.0 66.0" class="grid"/>
<text x="151.0" y="70.0" class="tick end">1,000</text>
<polyline class="line own more" points="156.0,105.7 164.2,105.7 172.3,105.7 180.5,105.7 188.6,105.7 196.8,76.4 205.0,69.7 213.1,70.2 221.3,70.6 229.4,69.4 237.6,68.2 245.8,74.0 253.9,74.5"><title>Deras, round 1, from 07:32:15 UTC</title></polyline>
<polyline class="line own more" points="156.0,105.7 164.2,105.7 172.3,105.7 180.5,105.7 188.7,105.7 196.8,76.9 205.0,68.4 213.1,66.4 221.3,71.1 229.5,76.8 237.6,75.9 245.8,77.2 253.9,80.3"><title>Deras, round 2, from 12:11:19 UTC</title></polyline>
<polyline class="line own" points="156.0,105.7 164.2,105.7 172.3,105.7 180.5,105.6 188.7,105.7 196.8,79.1 205.0,75.7 213.1,69.9 221.3,70.2 229.4,69.1 237.6,72.6 245.8,77.6 253.9,78.9"><title>Deras, round 3, from 13:37:24 UTC</title></polyline>
<path class="window" d="M188.6 126.0H253.9V170.0H188.6z"/>
<path d="M156.0 170.0L254.0 170.0" class="axis"/>
<text x="151.0" y="174.0" class="tick end">0</text>
<path d="M156.0 148.0L254.0 148.0" class="grid"/>
<path d="M156.0 126.0L254.0 126.0" class="grid"/>
<text x="151.0" y="130.0" class="tick end">1,000</text>
<polyline class="line more" points="156.0,165.7 164.2,165.7 172.3,165.7 180.5,165.7 188.8,165.8 196.8,139.8 205.0,133.9 213.1,136.0 221.3,135.9 229.4,135.3 237.6,135.1 245.7,135.2 253.9,136.4"><title>Apache Iggy, round 1, from 07:34:54 UTC</title></polyline>
<polyline class="line more" points="156.0,165.7 164.2,165.7 172.3,165.7 180.5,165.7 188.6,165.7 196.8,147.1 205.0,141.2 213.1,138.8 221.3,139.3 229.4,140.3 237.6,142.1 245.8,139.4 253.9,140.2"><title>Apache Iggy, round 2, from 11:59:36 UTC</title></polyline>
<polyline class="line" points="156.0,165.7 164.2,165.7 172.3,165.7 180.5,165.7 188.6,165.7 196.8,144.1 205.0,137.1 213.1,137.6 221.3,136.7 229.4,137.9 237.6,139.9 245.8,139.1 253.9,145.7"><title>Apache Iggy, round 3, from 13:03:31 UTC</title></polyline>
<path class="window" d="M188.6 186.0H253.9V230.0H188.6z"/>
<path d="M156.0 230.0L254.0 230.0" class="axis"/>
<text x="151.0" y="234.0" class="tick end">0</text>
<path d="M156.0 208.0L254.0 208.0" class="grid"/>
<path d="M156.0 186.0L254.0 186.0" class="grid"/>
<text x="151.0" y="190.0" class="tick end">1,000</text>
<polyline class="line more" points="156.0,225.7 164.2,225.7 172.3,225.7 180.5,225.7 188.6,225.7 196.8,208.5 205.0,206.8 213.1,206.0 221.3,206.0 229.5,203.9 237.6,202.5 245.8,204.8 253.9,202.1"><title>Apache Kafka, round 2, from 11:57:51 UTC</title></polyline>
<polyline class="line more" points="156.0,225.7 164.2,225.7 172.3,225.7 180.5,225.7 188.7,225.7 196.8,202.4 205.0,199.4 213.1,201.1 221.3,200.2 229.5,200.3 237.6,200.0 245.8,199.7 254.0,203.8"><title>Apache Kafka, round 3, from 13:38:18 UTC</title></polyline>
<polyline class="line" points="156.0,225.7 164.2,225.7 172.3,225.7 180.5,225.7 188.6,225.7 196.9,207.5 205.1,200.1 213.2,200.5 221.3,201.3 229.5,198.6 237.7,201.0 245.8,201.4 253.9,200.8"><title>Apache Kafka, round 1, from 07:33:10 UTC</title></polyline>
<path class="window" d="M188.6 246.0H253.9V290.0H188.6z"/>
<path d="M156.0 290.0L254.0 290.0" class="axis"/>
<text x="151.0" y="294.0" class="tick end">0</text>
<path d="M156.0 268.0L254.0 268.0" class="grid"/>
<path d="M156.0 246.0L254.0 246.0" class="grid"/>
<text x="151.0" y="250.0" class="tick end">1,000</text>
<polyline class="line more" points="156.0,285.7 164.2,285.7 172.3,285.7 180.5,285.7 188.6,285.7 196.8,261.2 205.0,260.1 213.1,259.7 221.3,257.8 229.4,262.6 237.6,266.3 245.7,263.4 254.0,263.5"><title>Redpanda, round 1, from 07:34:02 UTC</title></polyline>
<polyline class="line more" points="156.0,285.7 164.2,285.7 172.3,285.7 180.5,285.7 188.6,285.7 196.8,266.0 205.0,265.3 213.1,263.8 221.3,263.6 229.4,263.9 237.6,267.1 245.9,266.8 253.9,266.8"><title>Redpanda, round 2, from 11:58:43 UTC</title></polyline>
<polyline class="line" points="156.0,285.7 164.2,285.7 172.3,285.7 180.5,285.7 188.6,285.7 196.8,263.2 205.1,263.5 213.2,262.5 221.4,261.0 229.6,260.4 237.7,262.8 246.1,263.7 254.0,261.9"><title>Redpanda, round 3, from 13:02:39 UTC</title></polyline>
<path class="window" d="M188.6 306.0H253.9V350.0H188.6z"/>
<path d="M156.0 350.0L254.0 350.0" class="axis"/>
<text x="151.0" y="354.0" class="tick end">0</text>
<path d="M156.0 328.0L254.0 328.0" class="grid"/>
<path d="M156.0 306.0L254.0 306.0" class="grid"/>
<text x="151.0" y="310.0" class="tick end">1,000</text>
<polyline class="line more" points="156.0,346.2 164.2,345.2 172.3,345.7 180.5,345.7 188.6,345.7 196.8,343.4 205.0,343.3 213.1,344.8 221.3,344.0 229.4,344.5 237.6,342.6 245.7,343.6 253.9,343.4"><title>Apache Pulsar, round 1, from 07:36:38 UTC</title></polyline>
<polyline class="line more" points="156.0,346.2 164.2,345.2 172.3,345.7 180.5,345.7 188.6,345.7 196.8,344.4 205.0,344.3 213.1,344.3 221.3,342.9 229.4,344.4 237.6,343.7 245.7,344.3 253.9,344.4"><title>Apache Pulsar, round 2, from 12:01:18 UTC</title></polyline>
<polyline class="line" points="156.0,346.2 164.2,345.2 172.3,345.7 180.5,345.7 188.6,345.7 196.8,344.2 205.0,344.2 213.1,343.8 221.3,344.0 229.4,344.4 237.6,343.6 245.7,344.6 253.9,343.1"><title>Apache Pulsar, round 3, from 13:05:14 UTC</title></polyline>
<path class="window" d="M188.6 366.0H253.9V410.0H188.6z"/>
<path d="M156.0 410.0L254.0 410.0" class="axis"/>
<text x="151.0" y="414.0" class="tick end">0</text>
<path d="M156.0 388.0L254.0 388.0" class="grid"/>
<path d="M156.0 366.0L254.0 366.0" class="grid"/>
<text x="151.0" y="370.0" class="tick end">1,000</text>
<polyline class="line more" points="156.0,404.7 164.2,405.1 172.3,404.9 180.5,405.1 188.6,404.7 196.8,405.0 205.0,404.9 213.1,404.5 221.3,404.5 229.4,404.9 237.6,404.9 245.7,404.6 253.9,404.3"><title>Apache RocketMQ, round 1, from 07:37:32 UTC</title></polyline>
<polyline class="line more" points="156.0,405.6 164.2,406.4 172.3,405.8 180.5,405.1 188.6,405.5 196.8,405.3 205.0,405.4 213.1,406.0 221.3,405.7 229.4,405.8 237.6,405.2 245.7,405.3 253.9,404.8"><title>Apache RocketMQ, round 2, from 12:02:11 UTC</title></polyline>
<polyline class="line" points="156.0,405.7 164.2,406.0 172.3,405.7 180.5,405.5 188.6,405.3 196.8,405.1 205.0,405.2 213.1,405.2 221.3,405.2 229.4,405.4 237.6,405.6 245.7,405.1 253.9,404.7"><title>Apache RocketMQ, round 3, from 13:06:06 UTC</title></polyline>
<path class="window" d="M188.6 426.0H253.9V470.0H188.6z"/>
<path d="M156.0 470.0L254.0 470.0" class="axis"/>
<text x="151.0" y="474.0" class="tick end">0</text>
<path d="M156.0 448.0L254.0 448.0" class="grid"/>
<path d="M156.0 426.0L254.0 426.0" class="grid"/>
<text x="151.0" y="430.0" class="tick end">1,000</text>
<polyline class="line more" points="156.0,465.7 164.2,465.7 172.3,465.7 180.5,466.1 188.6,466.7 196.8,466.4 205.0,464.7 213.1,464.9 221.3,464.8 229.4,464.6 237.6,465.2 245.7,466.3 253.9,466.3"><title>Redis Streams, round 1, from 07:38:08 UTC</title></polyline>
<polyline class="line more" points="156.0,465.7 164.2,465.6 172.3,465.8 180.5,465.5 188.6,466.8 196.8,467.1 205.0,467.3 213.1,465.8 221.3,466.0 229.4,465.9 237.6,465.9 245.7,465.5 253.9,466.2"><title>Redis Streams, round 3, from 13:06:41 UTC</title></polyline>
<polyline class="line" points="156.0,465.6 164.2,465.7 172.3,466.1 180.5,466.9 188.6,467.4 196.8,465.6 205.0,465.1 213.1,465.6 221.3,465.5 229.4,465.1 237.6,465.4 245.7,466.8 253.9,466.7"><title>Redis Streams, round 2, from 12:02:45 UTC</title></polyline>
<path class="window" d="M188.6 486.0H253.9V530.0H188.6z"/>
<path d="M156.0 530.0L254.0 530.0" class="axis"/>
<text x="151.0" y="534.0" class="tick end">0</text>
<path d="M156.0 508.0L254.0 508.0" class="grid"/>
<path d="M156.0 486.0L254.0 486.0" class="grid"/>
<text x="151.0" y="490.0" class="tick end">1,000</text>
<polyline class="line more" points="156.0,529.2 164.2,529.1 172.3,529.2 180.5,529.2 188.6,529.0 196.8,529.4 205.0,528.8 213.1,529.3 221.3,529.3 229.4,529.2 237.6,529.4 245.7,529.2 253.9,529.0"><title>NATS JetStream, round 1, from 07:35:46 UTC</title></polyline>
<polyline class="line more" points="156.0,528.9 164.2,529.5 172.3,529.3 180.5,529.3 188.6,529.2 196.8,529.4 205.0,529.1 213.1,529.3 221.3,529.3 229.4,529.3 237.6,529.3 245.7,529.5 253.9,529.1"><title>NATS JetStream, round 2, from 12:00:28 UTC</title></polyline>
<polyline class="line" points="156.0,529.5 164.2,529.2 172.3,529.2 180.5,529.6 188.6,529.3 196.8,529.3 205.0,529.2 213.1,529.3 221.3,529.5 229.4,529.0 237.6,529.4 245.7,529.4 253.9,529.1"><title>NATS JetStream, round 3, from 13:04:23 UTC</title></polyline>
<text x="156.0" y="546.0" class="tick">0 s</text>
<text x="254.0" y="546.0" class="tick end">12 s</text>
<text x="296.0" y="38.0" class="measure">Server CPU</text>
<text x="296.0" y="53.0" class="unit">CPUs of 2</text>
<path class="window" d="M328.6 66.0H393.9V110.0H328.6z"/>
<path d="M296.0 110.0L394.0 110.0" class="axis"/>
<text x="291.0" y="114.0" class="tick end">0</text>
<path d="M296.0 88.0L394.0 88.0" class="grid"/>
<path d="M296.0 66.0L394.0 66.0" class="grid"/>
<text x="291.0" y="70.0" class="tick end">2</text>
<polyline class="line own more" points="296.0,103.8 304.2,103.6 312.3,104.3 320.5,104.1 328.6,104.5 336.8,79.4 345.0,77.2 353.1,76.6 361.3,77.2 369.4,76.4 377.6,76.3 385.8,79.7 393.9,81.2"><title>Deras, round 1, from 07:32:15 UTC</title></polyline>
<polyline class="line own more" points="296.0,103.2 304.2,103.2 312.3,103.2 320.5,103.6 328.7,103.4 336.8,78.3 345.0,75.9 353.1,73.9 361.3,77.1 369.5,80.9 377.6,79.6 385.8,81.4 393.9,82.2"><title>Deras, round 2, from 12:11:19 UTC</title></polyline>
<polyline class="line own" points="296.0,103.2 304.2,103.0 312.3,103.4 320.5,103.4 328.7,103.6 336.8,76.8 345.0,80.4 353.1,75.4 361.3,76.6 369.4,75.4 377.6,76.6 385.8,79.0 393.9,80.5"><title>Deras, round 3, from 13:37:24 UTC</title></polyline>
<path class="window" d="M328.6 126.0H393.9V170.0H328.6z"/>
<path d="M296.0 170.0L394.0 170.0" class="axis"/>
<text x="291.0" y="174.0" class="tick end">0</text>
<path d="M296.0 148.0L394.0 148.0" class="grid"/>
<path d="M296.0 126.0L394.0 126.0" class="grid"/>
<text x="291.0" y="130.0" class="tick end">2</text>
<polyline class="line more" points="296.0,128.2 304.2,130.0 312.3,130.0 320.5,128.4 328.8,128.6 336.8,132.2 345.0,129.3 353.1,131.3 361.3,129.5 369.4,130.0 377.6,129.7 385.7,130.0 393.9,132.2"><title>Apache Iggy, round 1, from 07:34:54 UTC</title></polyline>
<polyline class="line more" points="296.0,136.1 304.2,129.7 312.3,129.7 320.5,130.4 328.6,130.4 336.8,133.7 345.0,131.3 353.1,130.4 361.3,131.5 369.4,131.5 377.6,130.4 385.8,130.0 393.9,131.3"><title>Apache Iggy, round 2, from 11:59:36 UTC</title></polyline>
<polyline class="line" points="296.0,129.1 304.2,130.4 312.3,130.4 320.5,128.9 328.6,128.6 336.8,132.8 345.0,131.7 353.1,130.4 361.3,129.9 369.4,130.8 377.6,131.7 385.8,130.9 393.9,134.8"><title>Apache Iggy, round 3, from 13:03:31 UTC</title></polyline>
<path class="window" d="M328.6 186.0H393.9V230.0H328.6z"/>
<path d="M296.0 230.0L394.0 230.0" class="axis"/>
<text x="291.0" y="234.0" class="tick end">0</text>
<path d="M296.0 208.0L394.0 208.0" class="grid"/>
<path d="M296.0 186.0L394.0 186.0" class="grid"/>
<text x="291.0" y="190.0" class="tick end">2</text>
<polyline class="line more" points="296.0,202.5 304.2,206.2 312.3,206.0 320.5,209.3 328.6,198.8 336.8,197.0 345.0,195.3 353.1,198.7 361.3,195.1 369.5,192.9 377.6,195.7 385.8,190.8 393.9,191.4"><title>Apache Kafka, round 2, from 11:57:51 UTC</title></polyline>
<polyline class="line more" points="296.0,202.9 304.2,206.5 312.3,205.1 320.5,202.7 328.7,212.4 336.8,192.8 345.0,191.9 353.1,194.6 361.3,193.3 369.5,196.4 377.6,196.4 385.8,196.2 394.0,200.7"><title>Apache Kafka, round 3, from 13:38:18 UTC</title></polyline>
<polyline class="line" points="296.0,202.9 304.2,210.2 312.3,209.8 320.5,209.3 328.6,208.9 336.9,193.2 345.1,196.3 353.2,192.6 361.3,195.5 369.5,199.9 377.7,199.9 385.8,195.1 393.9,200.8"><title>Apache Kafka, round 1, from 07:33:10 UTC</title></polyline>
<path class="window" d="M328.6 246.0H393.9V290.0H328.6z"/>
<path d="M296.0 290.0L394.0 290.0" class="axis"/>
<text x="291.0" y="294.0" class="tick end">0</text>
<path d="M296.0 268.0L394.0 268.0" class="grid"/>
<path d="M296.0 246.0L394.0 246.0" class="grid"/>
<text x="291.0" y="250.0" class="tick end">2</text>
<polyline class="line more" points="296.0,277.0 304.2,277.2 312.3,277.0 320.5,277.2 328.6,275.5 336.8,258.8 345.0,260.1 353.1,260.1 361.3,260.3 369.4,264.3 377.6,266.4 385.7,264.5 394.0,265.6"><title>Redpanda, round 1, from 07:34:02 UTC</title></polyline>
<polyline class="line more" points="296.0,273.5 304.2,273.1 312.3,272.6 320.5,275.9 328.6,272.6 336.8,258.1 345.0,258.8 353.1,258.6 361.3,259.7 369.4,258.5 377.6,259.0 385.9,259.8 393.9,258.6"><title>Redpanda, round 2, from 11:58:43 UTC</title></polyline>
<polyline class="line" points="296.0,274.6 304.2,275.0 312.3,274.6 320.5,273.7 328.6,274.4 336.8,259.9 345.1,259.2 353.2,259.6 361.4,260.7 369.6,259.2 377.7,261.8 386.1,263.1 394.0,262.6"><title>Redpanda, round 3, from 13:02:39 UTC</title></polyline>
<path class="window" d="M328.6 306.0H393.9V350.0H328.6z"/>
<path d="M296.0 350.0L394.0 350.0" class="axis"/>
<text x="291.0" y="354.0" class="tick end">0</text>
<path d="M296.0 328.0L394.0 328.0" class="grid"/>
<path d="M296.0 306.0L394.0 306.0" class="grid"/>
<text x="291.0" y="310.0" class="tick end">2</text>
<polyline class="line more" points="296.0,324.7 304.2,326.7 312.3,329.5 320.5,327.8 328.6,332.6 336.8,318.3 345.0,326.9 353.1,325.1 361.3,324.5 369.4,326.7 377.6,326.0 385.7,327.3 393.9,328.4"><title>Apache Pulsar, round 1, from 07:36:38 UTC</title></polyline>
<polyline class="line more" points="296.0,325.8 304.2,327.6 312.3,330.4 320.5,326.0 328.6,323.4 336.8,322.7 345.0,326.5 353.1,325.6 361.3,323.4 369.4,324.9 377.6,325.8 385.7,322.9 393.9,326.9"><title>Apache Pulsar, round 2, from 12:01:18 UTC</title></polyline>
<polyline class="line" points="296.0,322.5 304.2,323.6 312.3,326.7 320.5,325.4 328.6,327.8 336.8,318.1 345.0,324.5 353.1,322.7 361.3,324.3 369.4,319.0 377.6,322.5 385.7,323.6 393.9,322.5"><title>Apache Pulsar, round 3, from 13:05:14 UTC</title></polyline>
<path class="window" d="M328.6 366.0H393.9V410.0H328.6z"/>
<path d="M296.0 410.0L394.0 410.0" class="axis"/>
<text x="291.0" y="414.0" class="tick end">0</text>
<path d="M296.0 388.0L394.0 388.0" class="grid"/>
<path d="M296.0 366.0L394.0 366.0" class="grid"/>
<text x="291.0" y="370.0" class="tick end">2</text>
<polyline class="line more" points="296.0,367.5 304.2,367.6 312.3,367.3 320.5,367.8 328.6,367.5 336.8,367.8 345.0,368.2 353.1,367.8 361.3,368.0 369.4,367.5 377.6,367.8 385.7,368.0 393.9,367.5"><title>Apache RocketMQ, round 1, from 07:37:32 UTC</title></polyline>
<polyline class="line more" points="296.0,368.0 304.2,366.7 312.3,367.8 320.5,367.3 328.6,367.5 336.8,367.8 345.0,368.0 353.1,368.0 361.3,367.8 369.4,367.1 377.6,368.6 385.7,367.5 393.9,368.2"><title>Apache RocketMQ, round 2, from 12:02:11 UTC</title></polyline>
<polyline class="line" points="296.0,367.5 304.2,367.8 312.3,367.5 320.5,367.3 328.6,367.8 336.8,367.8 345.0,367.8 353.1,367.1 361.3,367.8 369.4,367.8 377.6,367.3 385.7,368.2 393.9,367.3"><title>Apache RocketMQ, round 3, from 13:06:06 UTC</title></polyline>
<path class="window" d="M328.6 426.0H393.9V470.0H328.6z"/>
<path d="M296.0 470.0L394.0 470.0" class="axis"/>
<text x="291.0" y="474.0" class="tick end">0</text>
<path d="M296.0 448.0L394.0 448.0" class="grid"/>
<path d="M296.0 426.0L394.0 426.0" class="grid"/>
<text x="291.0" y="430.0" class="tick end">2</text>
<polyline class="line more" points="296.0,456.8 304.2,457.0 312.3,457.0 320.5,442.9 328.6,436.6 336.8,426.0 345.0,455.3 353.1,455.3 361.3,455.7 369.4,455.3 377.6,450.4 385.7,435.2 393.9,426.0"><title>Redis Streams, round 1, from 07:38:08 UTC</title></polyline>
<polyline class="line more" points="296.0,455.3 304.2,455.0 312.3,455.3 320.5,455.5 328.6,441.8 336.8,436.3 345.0,426.0 353.1,455.5 361.3,454.8 369.4,455.3 377.6,454.8 385.7,455.7 393.9,450.2"><title>Redis Streams, round 3, from 13:06:41 UTC</title></polyline>
<polyline class="line" points="296.0,455.5 304.2,455.5 312.3,452.0 320.5,434.8 328.6,426.0 336.8,455.3 345.0,454.8 353.1,455.0 361.3,455.5 369.4,455.3 377.6,453.9 385.7,434.1 393.9,426.0"><title>Redis Streams, round 2, from 12:02:45 UTC</title></polyline>
<path class="window" d="M328.6 486.0H393.9V530.0H328.6z"/>
<path d="M296.0 530.0L394.0 530.0" class="axis"/>
<text x="291.0" y="534.0" class="tick end">0</text>
<path d="M296.0 508.0L394.0 508.0" class="grid"/>
<path d="M296.0 486.0L394.0 486.0" class="grid"/>
<text x="291.0" y="490.0" class="tick end">2</text>
<polyline class="line more" points="296.0,504.7 304.2,504.0 312.3,504.5 320.5,504.9 328.6,505.6 336.8,506.2 345.0,505.6 353.1,505.2 361.3,504.5 369.4,504.7 377.6,505.6 385.7,504.7 393.9,504.3"><title>NATS JetStream, round 1, from 07:35:46 UTC</title></polyline>
<polyline class="line more" points="296.0,504.9 304.2,503.6 312.3,504.3 320.5,503.8 328.6,503.8 336.8,503.8 345.0,503.4 353.1,503.8 361.3,503.8 369.4,504.0 377.6,504.3 385.7,505.1 393.9,504.9"><title>NATS JetStream, round 2, from 12:00:28 UTC</title></polyline>
<polyline class="line" points="296.0,504.7 304.2,504.3 312.3,503.4 320.5,503.6 328.6,503.6 336.8,504.3 345.0,503.4 353.1,504.0 361.3,503.8 369.4,503.6 377.6,502.7 385.7,503.4 393.9,503.4"><title>NATS JetStream, round 3, from 13:04:23 UTC</title></polyline>
<text x="296.0" y="546.0" class="tick">0 s</text>
<text x="394.0" y="546.0" class="tick end">12 s</text>
<text x="436.0" y="38.0" class="measure">Memory</text>
<text x="436.0" y="53.0" class="unit">MiB of its own</text>
<path class="window" d="M468.6 66.0H533.9V110.0H468.6z"/>
<path d="M436.0 110.0L534.0 110.0" class="axis"/>
<text x="431.0" y="114.0" class="tick end">0</text>
<path d="M436.0 99.0L534.0 99.0" class="grid"/>
<path d="M436.0 88.0L534.0 88.0" class="grid"/>
<path d="M436.0 77.0L534.0 77.0" class="grid"/>
<path d="M436.0 66.0L534.0 66.0" class="grid"/>
<text x="431.0" y="70.0" class="tick end">4,000</text>
<polyline class="line own more" points="436.0,97.7 444.2,96.6 452.3,95.5 460.5,94.4 468.6,93.3 476.8,91.4 485.0,91.2 493.1,91.1 501.3,91.2 509.4,91.1 517.6,91.1 525.8,91.1 533.9,91.0"><title>Deras, round 1, from 07:32:15 UTC</title></polyline>
<polyline class="line own more" points="436.0,97.6 444.2,96.5 452.3,95.4 460.5,94.3 468.7,93.2 476.8,91.5 485.0,91.2 493.1,91.1 501.3,91.0 509.5,91.0 517.6,91.0 525.8,91.0 533.9,91.0"><title>Deras, round 2, from 12:11:19 UTC</title></polyline>
<polyline class="line own" points="436.0,97.6 444.2,96.4 452.3,95.3 460.5,94.2 468.7,93.2 476.8,91.4 485.0,91.2 493.1,91.2 501.3,91.0 509.4,90.9 517.6,91.0 525.8,91.0 533.9,90.9"><title>Deras, round 3, from 13:37:24 UTC</title></polyline>
<path class="window" d="M468.6 126.0H533.9V170.0H468.6z"/>
<path d="M436.0 170.0L534.0 170.0" class="axis"/>
<text x="431.0" y="174.0" class="tick end">0</text>
<path d="M436.0 159.0L534.0 159.0" class="grid"/>
<path d="M436.0 148.0L534.0 148.0" class="grid"/>
<path d="M436.0 137.0L534.0 137.0" class="grid"/>
<path d="M436.0 126.0L534.0 126.0" class="grid"/>
<text x="431.0" y="130.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,168.7 444.2,168.7 452.3,168.7 460.5,168.7 468.8,168.6 476.8,168.3 485.0,168.5 493.1,168.5 501.3,168.4 509.4,168.6 517.6,168.5 525.7,168.5 533.9,168.5"><title>Apache Iggy, round 1, from 07:34:54 UTC</title></polyline>
<polyline class="line more" points="436.0,168.5 444.2,168.7 452.3,168.6 460.5,168.6 468.6,168.6 476.8,168.2 485.0,168.3 493.1,168.4 501.3,168.3 509.4,168.4 517.6,168.4 525.8,168.4 533.9,168.4"><title>Apache Iggy, round 2, from 11:59:36 UTC</title></polyline>
<polyline class="line" points="436.0,168.7 444.2,168.7 452.3,168.6 460.5,168.7 468.6,168.6 476.8,168.1 485.0,168.3 493.1,168.4 501.3,168.4 509.4,168.4 517.6,168.3 525.8,168.4 533.9,168.4"><title>Apache Iggy, round 3, from 13:03:31 UTC</title></polyline>
<path class="window" d="M468.6 186.0H533.9V230.0H468.6z"/>
<path d="M436.0 230.0L534.0 230.0" class="axis"/>
<text x="431.0" y="234.0" class="tick end">0</text>
<path d="M436.0 219.0L534.0 219.0" class="grid"/>
<path d="M436.0 208.0L534.0 208.0" class="grid"/>
<path d="M436.0 197.0L534.0 197.0" class="grid"/>
<path d="M436.0 186.0L534.0 186.0" class="grid"/>
<text x="431.0" y="190.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,218.9 444.2,218.9 452.3,218.9 460.5,218.9 468.6,218.9 476.8,217.5 485.0,217.4 493.1,217.4 501.3,217.5 509.5,217.4 517.6,217.4 525.8,217.4 533.9,217.4"><title>Apache Kafka, round 2, from 11:57:51 UTC</title></polyline>
<polyline class="line more" points="436.0,218.9 444.2,218.9 452.3,218.9 460.5,218.9 468.7,218.8 476.8,217.4 485.0,217.4 493.1,217.4 501.3,217.5 509.5,217.5 517.6,217.5 525.8,217.5 534.0,217.5"><title>Apache Kafka, round 3, from 13:38:18 UTC</title></polyline>
<polyline class="line" points="436.0,219.5 444.2,219.1 452.3,219.1 460.5,219.1 468.6,219.0 476.9,217.2 485.1,217.2 493.2,217.2 501.3,217.2 509.5,217.2 517.7,217.2 525.8,217.2 533.9,217.2"><title>Apache Kafka, round 1, from 07:33:10 UTC</title></polyline>
<path class="window" d="M468.6 246.0H533.9V290.0H468.6z"/>
<path d="M436.0 290.0L534.0 290.0" class="axis"/>
<text x="431.0" y="294.0" class="tick end">0</text>
<path d="M436.0 279.0L534.0 279.0" class="grid"/>
<path d="M436.0 268.0L534.0 268.0" class="grid"/>
<path d="M436.0 257.0L534.0 257.0" class="grid"/>
<path d="M436.0 246.0L534.0 246.0" class="grid"/>
<text x="431.0" y="250.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,275.2 444.2,273.9 452.3,272.9 460.5,271.8 468.6,268.1 476.8,260.4 485.0,253.3 493.1,249.7 501.3,249.6 509.4,249.5 517.6,249.5 525.7,249.5 534.0,249.5"><title>Redpanda, round 1, from 07:34:02 UTC</title></polyline>
<polyline class="line more" points="436.0,274.0 444.2,272.9 452.3,270.5 460.5,269.3 468.6,268.2 476.8,261.9 485.0,255.8 493.1,249.8 501.3,249.7 509.4,249.6 517.6,249.5 525.9,249.5 533.9,249.5"><title>Redpanda, round 2, from 11:58:43 UTC</title></polyline>
<polyline class="line" points="436.0,274.0 444.2,272.9 452.3,271.6 460.5,269.3 468.6,268.2 476.8,261.4 485.1,254.4 493.2,249.7 501.4,249.6 509.6,249.5 517.7,249.5 526.1,249.5 534.0,249.5"><title>Redpanda, round 3, from 13:02:39 UTC</title></polyline>
<path class="window" d="M468.6 306.0H533.9V350.0H468.6z"/>
<path d="M436.0 350.0L534.0 350.0" class="axis"/>
<text x="431.0" y="354.0" class="tick end">0</text>
<path d="M436.0 339.0L534.0 339.0" class="grid"/>
<path d="M436.0 328.0L534.0 328.0" class="grid"/>
<path d="M436.0 317.0L534.0 317.0" class="grid"/>
<path d="M436.0 306.0L534.0 306.0" class="grid"/>
<text x="431.0" y="310.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,316.3 444.2,316.2 452.3,316.2 460.5,316.1 468.6,316.1 476.8,315.5 485.0,315.4 493.1,315.6 501.3,315.8 509.4,315.7 517.6,315.2 525.7,315.2 533.9,315.1"><title>Apache Pulsar, round 1, from 07:36:38 UTC</title></polyline>
<polyline class="line more" points="436.0,316.3 444.2,316.3 452.3,316.2 460.5,316.2 468.6,316.2 476.8,315.9 485.0,316.0 493.1,315.7 501.3,315.5 509.4,315.3 517.6,315.4 525.7,315.4 533.9,315.4"><title>Apache Pulsar, round 2, from 12:01:18 UTC</title></polyline>
<polyline class="line" points="436.0,316.4 444.2,316.4 452.3,316.4 460.5,316.3 468.6,316.3 476.8,315.9 485.0,316.0 493.1,315.6 501.3,315.7 509.4,315.6 517.6,315.6 525.7,315.8 533.9,315.4"><title>Apache Pulsar, round 3, from 13:05:14 UTC</title></polyline>
<path class="window" d="M468.6 366.0H533.9V410.0H468.6z"/>
<path d="M436.0 410.0L534.0 410.0" class="axis"/>
<text x="431.0" y="414.0" class="tick end">0</text>
<path d="M436.0 399.0L534.0 399.0" class="grid"/>
<path d="M436.0 388.0L534.0 388.0" class="grid"/>
<path d="M436.0 377.0L534.0 377.0" class="grid"/>
<path d="M436.0 366.0L534.0 366.0" class="grid"/>
<text x="431.0" y="370.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,379.6 444.2,379.5 452.3,379.4 460.5,379.4 468.6,379.4 476.8,379.4 485.0,379.4 493.1,379.4 501.3,379.4 509.4,379.4 517.6,379.4 525.7,379.3 533.9,379.3"><title>Apache RocketMQ, round 1, from 07:37:32 UTC</title></polyline>
<polyline class="line more" points="436.0,379.8 444.2,379.7 452.3,379.7 460.5,379.7 468.6,379.7 476.8,379.7 485.0,379.7 493.1,379.6 501.3,379.6 509.4,379.6 517.6,379.6 525.7,379.6 533.9,379.6"><title>Apache RocketMQ, round 2, from 12:02:11 UTC</title></polyline>
<polyline class="line" points="436.0,380.0 444.2,380.0 452.3,380.0 460.5,379.9 468.6,379.9 476.8,379.9 485.0,379.8 493.1,379.8 501.3,379.8 509.4,379.8 517.6,379.8 525.7,379.8 533.9,379.8"><title>Apache RocketMQ, round 3, from 13:06:06 UTC</title></polyline>
<path class="window" d="M468.6 426.0H533.9V470.0H468.6z"/>
<path d="M436.0 470.0L534.0 470.0" class="axis"/>
<text x="431.0" y="474.0" class="tick end">0</text>
<path d="M436.0 459.0L534.0 459.0" class="grid"/>
<path d="M436.0 448.0L534.0 448.0" class="grid"/>
<path d="M436.0 437.0L534.0 437.0" class="grid"/>
<path d="M436.0 426.0L534.0 426.0" class="grid"/>
<text x="431.0" y="430.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,463.2 444.2,463.2 452.3,463.2 460.5,456.5 468.6,456.5 476.8,463.2 485.0,463.2 493.1,463.2 501.3,463.2 509.4,463.2 517.6,456.5 525.7,456.5 533.9,463.2"><title>Redis Streams, round 1, from 07:38:08 UTC</title></polyline>
<polyline class="line more" points="436.0,463.2 444.2,463.2 452.3,463.2 460.5,463.2 468.6,456.5 476.8,456.5 485.0,463.2 493.1,463.2 501.3,463.2 509.4,463.2 517.6,463.2 525.7,463.2 533.9,456.5"><title>Redis Streams, round 3, from 13:06:41 UTC</title></polyline>
<polyline class="line" points="436.0,463.2 444.2,463.2 452.3,456.4 460.5,456.5 468.6,463.2 476.8,463.2 485.0,463.2 493.1,463.2 501.3,463.2 509.4,463.2 517.6,456.5 525.7,456.5 533.9,463.2"><title>Redis Streams, round 2, from 12:02:45 UTC</title></polyline>
<path class="window" d="M468.6 486.0H533.9V530.0H468.6z"/>
<path d="M436.0 530.0L534.0 530.0" class="axis"/>
<text x="431.0" y="534.0" class="tick end">0</text>
<path d="M436.0 519.0L534.0 519.0" class="grid"/>
<path d="M436.0 508.0L534.0 508.0" class="grid"/>
<path d="M436.0 497.0L534.0 497.0" class="grid"/>
<path d="M436.0 486.0L534.0 486.0" class="grid"/>
<text x="431.0" y="490.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,523.5 444.2,523.3 452.3,523.1 460.5,522.6 468.6,521.6 476.8,521.0 485.0,520.7 493.1,520.5 501.3,520.5 509.4,520.4 517.6,520.4 525.7,520.4 533.9,520.3"><title>NATS JetStream, round 1, from 07:35:46 UTC</title></polyline>
<polyline class="line more" points="436.0,524.5 444.2,523.9 452.3,523.5 460.5,523.3 468.6,523.1 476.8,522.7 485.0,521.8 493.1,521.1 501.3,520.7 509.4,520.7 517.6,520.7 525.7,520.7 533.9,520.7"><title>NATS JetStream, round 2, from 12:00:28 UTC</title></polyline>
<polyline class="line" points="436.0,524.2 444.2,523.5 452.3,523.3 460.5,523.2 468.6,523.0 476.8,522.4 485.0,521.7 493.1,521.0 501.3,520.8 509.4,520.8 517.6,520.8 525.7,520.8 533.9,520.8"><title>NATS JetStream, round 3, from 13:04:23 UTC</title></polyline>
<text x="436.0" y="546.0" class="tick">0 s</text>
<text x="534.0" y="546.0" class="tick end">12 s</text>
<text x="576.0" y="38.0" class="measure">Disk writes</text>
<text x="576.0" y="53.0" class="unit">MB/s</text>
<path class="window" d="M608.6 66.0H673.9V110.0H608.6z"/>
<path d="M576.0 110.0L674.0 110.0" class="axis"/>
<text x="571.0" y="114.0" class="tick end">0</text>
<path d="M576.0 95.3L674.0 95.3" class="grid"/>
<path d="M576.0 80.7L674.0 80.7" class="grid"/>
<path d="M576.0 66.0L674.0 66.0" class="grid"/>
<text x="571.0" y="70.0" class="tick end">1,500</text>
<polyline class="line own more" points="576.0,106.9 584.2,106.9 592.3,106.9 600.5,106.9 608.6,106.9 616.8,83.0 625.0,81.1 633.1,82.2 641.3,82.0 649.4,81.2 657.6,80.1 665.8,84.2 673.9,85.4"><title>Deras, round 1, from 07:32:15 UTC</title></polyline>
<polyline class="line own more" points="576.0,106.9 584.2,106.9 592.3,106.9 600.5,106.9 608.7,106.9 616.8,83.0 625.0,80.8 633.1,79.1 641.3,82.7 649.5,86.2 657.6,86.5 665.8,86.2 673.9,88.6"><title>Deras, round 2, from 12:11:19 UTC</title></polyline>
<polyline class="line own" points="576.0,106.9 584.2,106.8 592.3,106.9 600.5,106.9 608.7,106.9 616.8,84.7 625.0,85.5 633.1,81.6 641.3,82.4 649.4,80.4 657.6,83.6 665.8,86.8 673.9,88.0"><title>Deras, round 3, from 13:37:24 UTC</title></polyline>
<path class="window" d="M608.6 126.0H673.9V170.0H608.6z"/>
<path d="M576.0 170.0L674.0 170.0" class="axis"/>
<text x="571.0" y="174.0" class="tick end">0</text>
<path d="M576.0 155.3L674.0 155.3" class="grid"/>
<path d="M576.0 140.7L674.0 140.7" class="grid"/>
<path d="M576.0 126.0L674.0 126.0" class="grid"/>
<text x="571.0" y="130.0" class="tick end">1,500</text>
<polyline class="line more" points="576.0,164.6 584.2,164.6 592.3,164.7 600.5,164.4 608.8,164.6 616.8,147.5 625.0,143.5 633.1,145.3 641.3,144.2 649.4,145.0 657.6,144.6 665.7,145.0 673.9,147.2"><title>Apache Iggy, round 1, from 07:34:54 UTC</title></polyline>
<polyline class="line more" points="576.0,165.3 584.2,164.8 592.3,164.8 600.5,164.9 608.6,164.8 616.8,152.6 625.0,147.4 633.1,147.6 641.3,147.8 649.4,148.3 657.6,149.8 665.8,147.8 673.9,150.5"><title>Apache Iggy, round 2, from 11:59:36 UTC</title></polyline>
<polyline class="line" points="576.0,164.7 584.2,165.0 592.3,164.8 600.5,164.8 608.6,164.8 616.8,149.1 625.0,145.8 633.1,146.1 641.3,146.2 649.4,146.6 657.6,149.1 665.8,148.2 673.9,152.6"><title>Apache Iggy, round 3, from 13:03:31 UTC</title></polyline>
<path class="window" d="M608.6 186.0H673.9V230.0H608.6z"/>
<path d="M576.0 230.0L674.0 230.0" class="axis"/>
<text x="571.0" y="234.0" class="tick end">0</text>
<path d="M576.0 215.3L674.0 215.3" class="grid"/>
<path d="M576.0 200.7L674.0 200.7" class="grid"/>
<path d="M576.0 186.0L674.0 186.0" class="grid"/>
<text x="571.0" y="190.0" class="tick end">1,500</text>
<polyline class="line more" points="576.0,226.8 584.2,226.8 592.3,226.8 600.5,226.8 608.6,226.8 616.8,214.0 625.0,213.6 633.1,214.0 641.3,212.6 649.5,211.2 657.6,211.5 665.8,210.8 673.9,211.1"><title>Apache Kafka, round 2, from 11:57:51 UTC</title></polyline>
<polyline class="line more" points="576.0,226.8 584.2,226.8 592.3,226.8 600.5,226.8 608.7,226.8 616.8,209.7 625.0,208.7 633.1,209.9 641.3,209.4 649.5,209.2 657.6,209.1 665.8,209.2 674.0,211.8"><title>Apache Kafka, round 3, from 13:38:18 UTC</title></polyline>
<polyline class="line" points="576.0,226.8 584.2,226.8 592.3,226.8 600.5,226.8 608.6,226.8 616.9,211.8 625.1,210.2 633.2,210.0 641.3,209.5 649.5,208.6 657.7,209.8 665.8,209.3 673.9,210.5"><title>Apache Kafka, round 1, from 07:33:10 UTC</title></polyline>
<path class="window" d="M608.6 246.0H673.9V290.0H608.6z"/>
<path d="M576.0 290.0L674.0 290.0" class="axis"/>
<text x="571.0" y="294.0" class="tick end">0</text>
<path d="M576.0 275.3L674.0 275.3" class="grid"/>
<path d="M576.0 260.7L674.0 260.7" class="grid"/>
<path d="M576.0 246.0L674.0 246.0" class="grid"/>
<text x="571.0" y="250.0" class="tick end">1,500</text>
<polyline class="line more" points="576.0,286.9 584.2,286.9 592.3,286.9 600.5,286.9 608.6,286.9 616.8,268.7 625.0,270.2 633.1,269.1 641.3,267.8 649.4,270.7 657.6,273.4 665.7,271.4 674.0,272.3"><title>Redpanda, round 1, from 07:34:02 UTC</title></polyline>
<polyline class="line more" points="576.0,287.0 584.2,286.9 592.3,286.9 600.5,286.9 608.6,287.0 616.8,272.7 625.0,273.0 633.1,271.4 641.3,272.1 649.4,271.9 657.6,273.7 665.9,274.0 673.9,274.3"><title>Redpanda, round 2, from 11:58:43 UTC</title></polyline>
<polyline class="line" points="576.0,286.9 584.2,286.9 592.3,286.9 600.5,286.9 608.6,287.0 616.8,271.0 625.1,270.9 633.2,271.5 641.4,269.7 649.6,269.1 657.7,270.5 666.1,271.5 674.0,271.4"><title>Redpanda, round 3, from 13:02:39 UTC</title></polyline>
<path class="window" d="M608.6 306.0H673.9V350.0H608.6z"/>
<path d="M576.0 350.0L674.0 350.0" class="axis"/>
<text x="571.0" y="354.0" class="tick end">0</text>
<path d="M576.0 335.3L674.0 335.3" class="grid"/>
<path d="M576.0 320.7L674.0 320.7" class="grid"/>
<path d="M576.0 306.0L674.0 306.0" class="grid"/>
<text x="571.0" y="310.0" class="tick end">1,500</text>
<polyline class="line more" points="576.0,339.5 584.2,346.7 592.3,347.0 600.5,339.1 608.6,347.0 616.8,337.5 625.0,345.3 633.1,338.6 641.3,345.8 649.4,338.3 657.6,344.8 665.7,337.7 673.9,341.4"><title>Apache Pulsar, round 1, from 07:36:38 UTC</title></polyline>
<polyline class="line more" points="576.0,339.4 584.2,346.7 592.3,347.0 600.5,339.1 608.6,347.0 616.8,338.2 625.0,346.0 633.1,338.2 641.3,345.0 649.4,338.2 657.6,345.6 665.7,338.2 673.9,346.1"><title>Apache Pulsar, round 2, from 12:01:18 UTC</title></polyline>
<polyline class="line" points="576.0,339.4 584.2,346.7 592.3,347.0 600.5,339.1 608.6,347.0 616.8,338.1 625.0,345.9 633.1,337.9 641.3,345.8 649.4,338.2 657.6,345.6 665.7,338.4 673.9,345.2"><title>Apache Pulsar, round 3, from 13:05:14 UTC</title></polyline>
<path class="window" d="M608.6 366.0H673.9V410.0H608.6z"/>
<path d="M576.0 410.0L674.0 410.0" class="axis"/>
<text x="571.0" y="414.0" class="tick end">0</text>
<path d="M576.0 395.3L674.0 395.3" class="grid"/>
<path d="M576.0 380.7L674.0 380.7" class="grid"/>
<path d="M576.0 366.0L674.0 366.0" class="grid"/>
<text x="571.0" y="370.0" class="tick end">1,500</text>
<polyline class="line more" points="576.0,406.0 584.2,406.2 592.3,406.1 600.5,406.2 608.6,406.0 616.8,406.1 625.0,406.1 633.1,405.8 641.3,405.7 649.4,406.2 657.6,406.1 665.7,406.0 673.9,405.7"><title>Apache RocketMQ, round 1, from 07:37:32 UTC</title></polyline>
<polyline class="line more" points="576.0,406.6 584.2,407.3 592.3,406.7 600.5,406.3 608.6,406.6 616.8,406.4 625.0,406.5 633.1,406.9 641.3,406.7 649.4,406.8 657.6,406.3 665.7,406.4 673.9,406.0"><title>Apache RocketMQ, round 2, from 12:02:11 UTC</title></polyline>
<polyline class="line" points="576.0,406.8 584.2,406.9 592.3,406.7 600.5,406.6 608.6,406.3 616.8,406.3 625.0,406.3 633.1,406.3 641.3,406.4 649.4,406.5 657.6,406.6 665.7,406.3 673.9,406.0"><title>Apache RocketMQ, round 3, from 13:06:06 UTC</title></polyline>
<path class="window" d="M608.6 426.0H673.9V470.0H608.6z"/>
<path d="M576.0 470.0L674.0 470.0" class="axis"/>
<text x="571.0" y="474.0" class="tick end">0</text>
<path d="M576.0 455.3L674.0 455.3" class="grid"/>
<path d="M576.0 440.7L674.0 440.7" class="grid"/>
<path d="M576.0 426.0L674.0 426.0" class="grid"/>
<text x="571.0" y="430.0" class="tick end">1,500</text>
<polyline class="line more" points="576.0,466.7 584.2,466.6 592.3,466.6 600.5,461.7 608.6,457.0 616.8,466.9 625.0,466.0 633.1,466.1 641.3,466.0 649.4,465.9 657.6,463.7 665.7,454.9 673.9,465.9"><title>Redis Streams, round 1, from 07:38:08 UTC</title></polyline>
<polyline class="line more" points="576.0,466.7 584.2,466.6 592.3,466.8 600.5,466.5 608.6,462.4 616.8,457.0 625.0,467.8 633.1,466.8 641.3,466.9 649.4,466.9 657.6,466.9 665.7,466.6 673.9,465.1"><title>Redis Streams, round 3, from 13:06:41 UTC</title></polyline>
<polyline class="line" points="576.0,466.6 584.2,466.7 592.3,465.9 600.5,458.8 608.6,461.9 616.8,466.6 625.0,466.2 633.1,466.6 641.3,466.5 649.4,466.2 657.6,466.3 665.7,458.8 673.9,460.4"><title>Redis Streams, round 2, from 12:02:45 UTC</title></polyline>
<path class="window" d="M608.6 486.0H673.9V530.0H608.6z"/>
<path d="M576.0 530.0L674.0 530.0" class="axis"/>
<text x="571.0" y="534.0" class="tick end">0</text>
<path d="M576.0 515.3L674.0 515.3" class="grid"/>
<path d="M576.0 500.7L674.0 500.7" class="grid"/>
<path d="M576.0 486.0L674.0 486.0" class="grid"/>
<text x="571.0" y="490.0" class="tick end">1,500</text>
<polyline class="line more" points="576.0,527.2 584.2,527.1 592.3,527.1 600.5,527.4 608.6,527.4 616.8,527.0 625.0,527.3 633.1,527.2 641.3,527.2 649.4,527.2 657.6,527.1 665.7,527.4 673.9,527.5"><title>NATS JetStream, round 1, from 07:35:46 UTC</title></polyline>
<polyline class="line more" points="576.0,527.6 584.2,527.4 592.3,527.7 600.5,527.4 608.6,527.7 616.8,527.7 625.0,527.6 633.1,527.6 641.3,527.5 649.4,527.5 657.6,527.4 665.7,527.5 673.9,527.6"><title>NATS JetStream, round 2, from 12:00:28 UTC</title></polyline>
<polyline class="line" points="576.0,527.4 584.2,527.6 592.3,527.7 600.5,527.7 608.6,527.8 616.8,527.6 625.0,527.6 633.1,527.6 641.3,527.7 649.4,527.7 657.6,527.5 665.7,527.3 673.9,527.6"><title>NATS JetStream, round 3, from 13:04:23 UTC</title></polyline>
<text x="576.0" y="546.0" class="tick">0 s</text>
<text x="674.0" y="546.0" class="tick end">12 s</text>
<text x="716.0" y="38.0" class="measure">Load CPU</text>
<text x="716.0" y="53.0" class="unit">CPUs of 2</text>
<path class="window" d="M748.6 66.0H813.9V110.0H748.6z"/>
<path d="M716.0 110.0L814.0 110.0" class="axis"/>
<text x="711.0" y="114.0" class="tick end">0</text>
<path d="M716.0 88.0L814.0 88.0" class="grid"/>
<path d="M716.0 66.0L814.0 66.0" class="grid"/>
<text x="711.0" y="70.0" class="tick end">2</text>
<polyline class="line own more" points="716.0,102.3 724.2,102.1 732.3,102.5 740.5,102.5 748.6,102.5 756.8,73.1 765.0,70.4 773.1,72.0 781.3,70.8 789.4,70.4 797.6,70.1 805.8,75.3 813.9,76.5"><title>Deras, round 1, from 07:32:15 UTC</title></polyline>
<polyline class="line own more" points="716.0,101.2 724.2,101.6 732.3,101.4 740.5,101.6 748.7,101.5 756.8,76.1 765.0,73.9 773.1,72.2 781.3,73.8 789.5,78.3 797.6,78.0 805.8,78.1 813.9,80.3"><title>Deras, round 2, from 12:11:19 UTC</title></polyline>
<polyline class="line own" points="716.0,101.6 724.2,102.1 732.3,101.9 740.5,101.9 748.7,102.1 756.8,77.7 765.0,78.9 773.1,72.1 781.3,73.3 789.4,74.8 797.6,74.4 805.8,76.3 813.9,78.7"><title>Deras, round 3, from 13:37:24 UTC</title></polyline>
<path class="window" d="M748.6 126.0H813.9V170.0H748.6z"/>
<path d="M716.0 170.0L814.0 170.0" class="axis"/>
<text x="711.0" y="174.0" class="tick end">0</text>
<path d="M716.0 148.0L814.0 148.0" class="grid"/>
<path d="M716.0 126.0L814.0 126.0" class="grid"/>
<text x="711.0" y="130.0" class="tick end">2</text>
<polyline class="line more" points="716.0,151.3 724.2,151.7 732.3,150.2 740.5,149.5 748.8,149.4 756.8,137.2 765.0,132.6 773.1,133.5 781.3,131.9 789.4,132.6 797.6,133.4 805.7,133.5 813.9,136.8"><title>Apache Iggy, round 1, from 07:34:54 UTC</title></polyline>
<polyline class="line more" points="716.0,151.7 724.2,149.1 732.3,148.9 740.5,148.2 748.6,148.7 756.8,138.1 765.0,131.7 773.1,130.2 781.3,130.2 789.4,130.0 797.6,132.3 805.8,131.3 813.9,133.9"><title>Apache Iggy, round 2, from 11:59:36 UTC</title></polyline>
<polyline class="line" points="716.0,149.3 724.2,148.4 732.3,148.2 740.5,149.8 748.6,149.3 756.8,136.3 765.0,129.7 773.1,131.3 781.3,131.9 789.4,131.3 797.6,133.3 805.8,133.1 813.9,137.6"><title>Apache Iggy, round 3, from 13:03:31 UTC</title></polyline>
<path class="window" d="M748.6 186.0H813.9V230.0H748.6z"/>
<path d="M716.0 230.0L814.0 230.0" class="axis"/>
<text x="711.0" y="234.0" class="tick end">0</text>
<path d="M716.0 208.0L814.0 208.0" class="grid"/>
<path d="M716.0 186.0L814.0 186.0" class="grid"/>
<text x="711.0" y="190.0" class="tick end">2</text>
<polyline class="line more" points="716.0,214.8 724.2,215.9 732.3,215.7 740.5,216.6 748.6,215.0 756.8,186.9 765.0,187.3 773.1,186.4 781.3,186.8 789.5,187.2 797.6,186.0 805.8,187.1 813.9,186.9"><title>Apache Kafka, round 2, from 11:57:51 UTC</title></polyline>
<polyline class="line more" points="716.0,217.0 724.2,215.7 732.3,212.2 740.5,217.0 748.7,217.1 756.8,186.5 765.0,186.0 773.1,187.3 781.3,186.9 789.5,186.0 797.6,186.5 805.8,186.6 814.0,187.1"><title>Apache Kafka, round 3, from 13:38:18 UTC</title></polyline>
<polyline class="line" points="716.0,217.9 724.2,217.7 732.3,217.5 740.5,219.0 748.6,218.8 756.9,186.2 765.1,187.0 773.2,186.4 781.3,186.9 789.5,187.0 797.7,186.2 805.8,186.7 813.9,186.5"><title>Apache Kafka, round 1, from 07:33:10 UTC</title></polyline>
<path class="window" d="M748.6 246.0H813.9V290.0H748.6z"/>
<path d="M716.0 290.0L814.0 290.0" class="axis"/>
<text x="711.0" y="294.0" class="tick end">0</text>
<path d="M716.0 268.0L814.0 268.0" class="grid"/>
<path d="M716.0 246.0L814.0 246.0" class="grid"/>
<text x="711.0" y="250.0" class="tick end">2</text>
<polyline class="line more" points="716.0,279.7 724.2,279.2 732.3,279.4 740.5,279.2 748.6,279.4 756.8,248.0 765.0,248.0 773.1,247.9 781.3,248.2 789.4,248.2 797.6,248.0 805.7,248.4 814.0,248.1"><title>Redpanda, round 1, from 07:34:02 UTC</title></polyline>
<polyline class="line more" points="716.0,277.2 724.2,276.6 732.3,276.4 740.5,277.0 748.6,275.5 756.8,247.5 765.0,248.6 773.1,248.0 781.3,247.8 789.4,248.1 797.6,248.6 805.9,247.9 813.9,249.2"><title>Redpanda, round 2, from 11:58:43 UTC</title></polyline>
<polyline class="line" points="716.0,278.1 724.2,278.3 732.3,278.1 740.5,277.9 748.6,277.9 756.8,248.0 765.1,247.7 773.2,248.2 781.4,249.1 789.6,248.2 797.7,249.2 806.1,248.2 814.0,247.3"><title>Redpanda, round 3, from 13:02:39 UTC</title></polyline>
<path class="window" d="M748.6 306.0H813.9V350.0H748.6z"/>
<path d="M716.0 350.0L814.0 350.0" class="axis"/>
<text x="711.0" y="354.0" class="tick end">0</text>
<path d="M716.0 328.0L814.0 328.0" class="grid"/>
<path d="M716.0 306.0L814.0 306.0" class="grid"/>
<text x="711.0" y="310.0" class="tick end">2</text>
<polyline class="line more" points="716.0,325.4 724.2,319.4 732.3,322.5 740.5,322.9 748.6,322.5 756.8,312.8 765.0,307.5 773.1,313.3 781.3,307.3 789.4,312.2 797.6,306.7 805.7,309.1 813.9,307.1"><title>Apache Pulsar, round 1, from 07:36:38 UTC</title></polyline>
<polyline class="line more" points="716.0,322.7 724.2,316.3 732.3,319.2 740.5,319.6 748.6,320.5 756.8,312.4 765.0,307.3 773.1,311.5 781.3,306.9 789.4,311.3 797.6,308.4 805.7,310.8 813.9,309.1"><title>Apache Pulsar, round 2, from 12:01:18 UTC</title></polyline>
<polyline class="line" points="716.0,319.2 724.2,315.7 732.3,316.8 740.5,319.7 748.6,318.7 756.8,310.2 765.0,309.1 773.1,311.9 781.3,306.9 789.4,313.0 797.6,307.1 805.7,311.5 813.9,307.3"><title>Apache Pulsar, round 3, from 13:05:14 UTC</title></polyline>
<path class="window" d="M748.6 366.0H813.9V410.0H748.6z"/>
<path d="M716.0 410.0L814.0 410.0" class="axis"/>
<text x="711.0" y="414.0" class="tick end">0</text>
<path d="M716.0 388.0L814.0 388.0" class="grid"/>
<path d="M716.0 366.0L814.0 366.0" class="grid"/>
<text x="711.0" y="370.0" class="tick end">2</text>
<polyline class="line more" points="716.0,404.3 724.2,404.3 732.3,404.3 740.5,404.1 748.6,403.8 756.8,403.8 765.0,403.4 773.1,403.6 781.3,403.4 789.4,403.6 797.6,403.8 805.7,403.0 813.9,402.7"><title>Apache RocketMQ, round 1, from 07:37:32 UTC</title></polyline>
<polyline class="line more" points="716.0,403.8 724.2,404.5 732.3,403.8 740.5,403.8 748.6,403.8 756.8,403.6 765.0,403.4 773.1,403.8 781.3,403.6 789.4,403.4 797.6,403.6 805.7,403.4 813.9,403.0"><title>Apache RocketMQ, round 2, from 12:02:11 UTC</title></polyline>
<polyline class="line" points="716.0,403.6 724.2,404.1 732.3,403.6 740.5,403.2 748.6,403.4 756.8,403.0 765.0,403.0 773.1,403.2 781.3,403.2 789.4,403.2 797.6,403.4 805.7,403.4 813.9,403.0"><title>Apache RocketMQ, round 3, from 13:06:06 UTC</title></polyline>
<path class="window" d="M748.6 426.0H813.9V470.0H748.6z"/>
<path d="M716.0 470.0L814.0 470.0" class="axis"/>
<text x="711.0" y="474.0" class="tick end">0</text>
<path d="M716.0 448.0L814.0 448.0" class="grid"/>
<path d="M716.0 426.0L814.0 426.0" class="grid"/>
<text x="711.0" y="430.0" class="tick end">2</text>
<polyline class="line more" points="716.0,449.5 724.2,449.3 732.3,449.1 740.5,451.1 748.6,455.3 756.8,453.9 765.0,450.6 773.1,450.4 781.3,450.2 789.4,450.6 797.6,452.4 805.7,455.5 813.9,456.1"><title>Redis Streams, round 1, from 07:38:08 UTC</title></polyline>
<polyline class="line more" points="716.0,447.3 724.2,446.0 732.3,446.5 740.5,446.9 748.6,451.3 756.8,453.1 765.0,454.4 773.1,447.6 781.3,447.8 789.4,447.6 797.6,448.4 805.7,447.3 813.9,449.5"><title>Redis Streams, round 3, from 13:06:41 UTC</title></polyline>
<polyline class="line" points="716.0,448.2 724.2,447.3 732.3,448.7 740.5,452.4 748.6,455.7 756.8,448.0 765.0,447.8 773.1,449.3 781.3,448.4 789.4,448.4 797.6,449.5 805.7,454.4 813.9,454.8"><title>Redis Streams, round 2, from 12:02:45 UTC</title></polyline>
<path class="window" d="M748.6 486.0H813.9V530.0H748.6z"/>
<path d="M716.0 530.0L814.0 530.0" class="axis"/>
<text x="711.0" y="534.0" class="tick end">0</text>
<path d="M716.0 508.0L814.0 508.0" class="grid"/>
<path d="M716.0 486.0L814.0 486.0" class="grid"/>
<text x="711.0" y="490.0" class="tick end">2</text>
<polyline class="line more" points="716.0,522.5 724.2,523.0 732.3,522.5 740.5,522.7 748.6,521.4 756.8,523.8 765.0,520.5 773.1,523.6 781.3,524.5 789.4,522.3 797.6,524.5 805.7,522.7 813.9,523.4"><title>NATS JetStream, round 1, from 07:35:46 UTC</title></polyline>
<polyline class="line more" points="716.0,519.2 724.2,523.2 732.3,521.6 740.5,521.9 748.6,521.4 756.8,522.5 765.0,520.8 773.1,522.5 781.3,522.3 789.4,521.9 797.6,522.3 805.7,524.3 813.9,520.8"><title>NATS JetStream, round 2, from 12:00:28 UTC</title></polyline>
<polyline class="line" points="716.0,524.1 724.2,521.0 732.3,521.0 740.5,523.2 748.6,522.7 756.8,521.6 765.0,521.0 773.1,522.7 781.3,523.6 789.4,520.3 797.6,522.3 805.7,523.2 813.9,518.8"><title>NATS JetStream, round 3, from 13:04:23 UTC</title></polyline>
<text x="716.0" y="546.0" class="tick">0 s</text>
<text x="814.0" y="546.0" class="tick end">12 s</text>
<text x="0.0" y="80.0" class="strip">Deras</text>
<text x="0.0" y="96.0" class="unit">07:32, 12:11, 13:37</text>
<text x="0.0" y="140.0" class="strip">Apache Iggy</text>
<text x="0.0" y="156.0" class="unit">07:34, 11:59, 13:03</text>
<text x="0.0" y="200.0" class="strip">Apache Kafka</text>
<text x="0.0" y="216.0" class="unit">07:33, 11:57, 13:38</text>
<text x="0.0" y="260.0" class="strip">Redpanda</text>
<text x="0.0" y="276.0" class="unit">07:34, 11:58, 13:02</text>
<text x="0.0" y="320.0" class="strip">Apache Pulsar</text>
<text x="0.0" y="336.0" class="unit">07:36, 12:01, 13:05</text>
<text x="0.0" y="380.0" class="strip">Apache RocketMQ</text>
<text x="0.0" y="396.0" class="unit">07:37, 12:02, 13:06</text>
<text x="0.0" y="440.0" class="strip">Redis Streams</text>
<text x="0.0" y="456.0" class="unit">07:38, 12:02, 13:06</text>
<text x="0.0" y="500.0" class="strip">NATS JetStream</text>
<text x="0.0" y="516.0" class="unit">07:35, 12:00, 13:04</text>
</svg>
</div>
</figure>

Each line is a round, the middle one drawn strongly, and below each name is when its rounds began (UTC). The shaded part is what the tables measure; before it are the last 4 seconds of the warm-up.

<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 280" role="img" aria-label="Ack p99 at 10,000 messages a second">
<text x="0.0" y="16.0" class="title">Ack p99 at 10,000 messages a second</text>
<text x="136.0" y="52.0" class="name own">Deras</text>
<path class="bar own" d="M148 38.0h9.6a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-9.6z"><title>Deras: 1.4 ms (runs from 1.3 ms to 2.4 ms)</title></path>
<path d="M159.8 47.0L169.6 47.0" class="range"/>
<path d="M159.8 43.0L159.8 51.0" class="range"/>
<path d="M169.6 43.0L169.6 51.0" class="range"/>
<text x="179.6" y="52.0" class="value">1.4 ms</text>
<text x="136.0" y="82.0" class="name">Redis Streams</text>
<path class="bar" d="M148 68.0h44.2a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-44.2z"><title>Redis Streams: 5.4 ms (runs from 4.9 ms to 8.2 ms)</title></path>
<path d="M191.0 77.0L220.6 77.0" class="range"/>
<path d="M191.0 73.0L191.0 81.0" class="range"/>
<path d="M220.6 73.0L220.6 81.0" class="range"/>
<text x="230.6" y="82.0" class="value">5.4 ms</text>
<text x="136.0" y="112.0" class="name">Redpanda</text>
<path class="bar" d="M148 98.0h47.1a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-47.1z"><title>Redpanda: 5.7 ms (runs from 4.9 ms to 7.6 ms)</title></path>
<path d="M191.4 107.0L215.3 107.0" class="range"/>
<path d="M191.4 103.0L191.4 111.0" class="range"/>
<path d="M215.3 103.0L215.3 111.0" class="range"/>
<text x="225.3" y="112.0" class="value">5.7 ms</text>
<text x="136.0" y="142.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 128.0h82.6a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-82.6z"><title>Apache Kafka: 9.7 ms (runs from 7.8 ms to 9.7 ms)</title></path>
<path d="M216.8 137.0L233.6 137.0" class="range"/>
<path d="M216.8 133.0L216.8 141.0" class="range"/>
<path d="M233.6 133.0L233.6 141.0" class="range"/>
<text x="243.6" y="142.0" class="value">9.7 ms</text>
<text x="136.0" y="172.0" class="name">Apache Iggy</text>
<path class="bar" d="M148 158.0h89.9a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-89.9z"><title>Apache Iggy: 11 ms (runs from 8.9 ms to 11 ms)</title></path>
<path d="M226.3 167.0L245.3 167.0" class="range"/>
<path d="M226.3 163.0L226.3 171.0" class="range"/>
<path d="M245.3 163.0L245.3 171.0" class="range"/>
<text x="255.3" y="172.0" class="value">11 ms</text>
<text x="136.0" y="202.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 188.0h97.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-97.5z"><title>Apache RocketMQ: 11 ms (runs from 11 ms to 12 ms)</title></path>
<path d="M245.8 197.0L258.0 197.0" class="range"/>
<path d="M245.8 193.0L245.8 201.0" class="range"/>
<path d="M258.0 193.0L258.0 201.0" class="range"/>
<text x="268.0" y="202.0" class="value">11 ms</text>
<text x="136.0" y="232.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 218.0h170.1a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-170.1z"><title>NATS JetStream: 20 ms (runs from 10 ms to 54 ms)</title></path>
<path d="M238.4 227.0L622.5 227.0" class="range"/>
<path d="M238.4 223.0L238.4 231.0" class="range"/>
<path d="M622.5 223.0L622.5 231.0" class="range"/>
<text x="632.5" y="232.0" class="value">20 ms</text>
<text x="136.0" y="262.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 248.0h392.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-392.4z"><title>Apache Pulsar: 45 ms (runs from 32 ms to 55 ms)</title></path>
<path d="M432.9 257.0L630.0 257.0" class="range"/>
<path d="M432.9 253.0L432.9 261.0" class="range"/>
<path d="M630.0 253.0L630.0 261.0" class="range"/>
<text x="640.0" y="262.0" class="value">45 ms</text>
<path d="M148.0 32.0L148.0 272.0" class="axis"/>
</svg>
</div>
</figure>


<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 280" role="img" aria-label="CPUs the server uses at 10,000 messages a second">
<text x="0.0" y="16.0" class="title">CPUs the server uses at 10,000 messages a second</text>
<text x="136.0" y="52.0" class="name">Redis Streams</text>
<path class="bar" d="M148 38.0h113.7a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-113.7z"><title>Redis Streams: 0.45 (runs from 0.44 to 0.47)</title></path>
<path d="M262.2 47.0L269.5 47.0" class="range"/>
<path d="M262.2 43.0L262.2 51.0" class="range"/>
<path d="M269.5 43.0L269.5 51.0" class="range"/>
<text x="279.5" y="52.0" class="value">0.45</text>
<text x="136.0" y="82.0" class="name own">Deras</text>
<path class="bar own" d="M148 68.0h177.1a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-177.1z"><title>Deras: 0.69 (runs from 0.69 to 0.87)</title></path>
<path d="M326.4 77.0L374.2 77.0" class="range"/>
<path d="M326.4 73.0L326.4 81.0" class="range"/>
<path d="M374.2 73.0L374.2 81.0" class="range"/>
<text x="384.2" y="82.0" class="value">0.69</text>
<text x="136.0" y="112.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 98.0h205.1a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-205.1z"><title>Apache Pulsar: 0.80 (runs from 0.77 to 0.82)</title></path>
<path d="M347.8 107.0L359.5 107.0" class="range"/>
<path d="M347.8 103.0L347.8 111.0" class="range"/>
<path d="M359.5 103.0L359.5 111.0" class="range"/>
<text x="369.5" y="112.0" class="value">0.80</text>
<text x="136.0" y="142.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 128.0h209.9a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-209.9z"><title>Apache Kafka: 0.82 (runs from 0.78 to 0.93)</title></path>
<path d="M349.0 137.0L388.4 137.0" class="range"/>
<path d="M349.0 133.0L349.0 141.0" class="range"/>
<path d="M388.4 133.0L388.4 141.0" class="range"/>
<text x="398.4" y="142.0" class="value">0.82</text>
<text x="136.0" y="172.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 158.0h322.1a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-322.1z"><title>NATS JetStream: 1.25 (runs from 1.25 to 1.28)</title></path>
<path d="M472.6 167.0L480.7 167.0" class="range"/>
<path d="M472.6 163.0L472.6 171.0" class="range"/>
<path d="M480.7 163.0L480.7 171.0" class="range"/>
<text x="490.7" y="172.0" class="value">1.25</text>
<text x="136.0" y="202.0" class="name">Redpanda</text>
<path class="bar" d="M148 188.0h466.6a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-466.6z"><title>Redpanda: 1.81 (runs from 1.77 to 1.82)</title></path>
<path d="M607.5 197.0L620.0 197.0" class="range"/>
<path d="M607.5 193.0L607.5 201.0" class="range"/>
<path d="M620.0 193.0L620.0 201.0" class="range"/>
<text x="630.0" y="202.0" class="value">1.81</text>
<text x="136.0" y="232.0" class="name">Apache Iggy</text>
<path class="bar" d="M148 218.0h476.8a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-476.8z"><title>Apache Iggy: 1.85 (runs from 1.82 to 1.86)</title></path>
<path d="M618.9 227.0L630.0 227.0" class="range"/>
<path d="M618.9 223.0L618.9 231.0" class="range"/>
<path d="M630.0 223.0L630.0 231.0" class="range"/>
<text x="640.0" y="232.0" class="value">1.85</text>
<text x="136.0" y="262.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 248.0h478.3a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-478.3z"><title>Apache RocketMQ: 1.86 (runs from 1.86 to 1.86)</title></path>
<text x="639.8" y="262.0" class="value">1.86</text>
<path d="M148.0 32.0L148.0 272.0" class="axis"/>
</svg>
</div>
</figure>


<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 280" role="img" aria-label="Messages a second for each CPU the server used, at full speed">
<text x="0.0" y="16.0" class="title">Messages a second for each CPU the server used, at full speed</text>
<text x="136.0" y="52.0" class="name own">Deras</text>
<path class="bar own" d="M148 38.0h458.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-458.0z"><title>Deras: 583 thousand (runs from 564 thousand to 610 thousand)</title></path>
<path d="M593.8 47.0L630.0 47.0" class="range"/>
<path d="M593.8 43.0L593.8 51.0" class="range"/>
<path d="M630.0 43.0L630.0 51.0" class="range"/>
<text x="640.0" y="52.0" class="value">583 thousand</text>
<text x="136.0" y="82.0" class="name">Redpanda</text>
<path class="bar" d="M148 68.0h376.2a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-376.2z"><title>Redpanda: 480 thousand (runs from 399 thousand to 519 thousand)</title></path>
<path d="M463.6 77.0L557.8 77.0" class="range"/>
<path d="M463.6 73.0L463.6 81.0" class="range"/>
<path d="M557.8 73.0L557.8 81.0" class="range"/>
<text x="567.8" y="82.0" class="value">480 thousand</text>
<text x="136.0" y="112.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 98.0h332.8a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-332.8z"><title>Apache Kafka: 425 thousand (runs from 361 thousand to 435 thousand)</title></path>
<path d="M433.5 107.0L491.5 107.0" class="range"/>
<path d="M433.5 103.0L433.5 111.0" class="range"/>
<path d="M491.5 103.0L491.5 111.0" class="range"/>
<text x="501.5" y="112.0" class="value">425 thousand</text>
<text x="136.0" y="142.0" class="name">Apache Iggy</text>
<path class="bar" d="M148 128.0h313.3a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-313.3z"><title>Apache Iggy: 400 thousand (runs from 379 thousand to 436 thousand)</title></path>
<path d="M447.2 137.0L492.1 137.0" class="range"/>
<path d="M447.2 133.0L447.2 141.0" class="range"/>
<path d="M492.1 133.0L492.1 141.0" class="range"/>
<text x="502.1" y="142.0" class="value">400 thousand</text>
<text x="136.0" y="172.0" class="name">Redis Streams</text>
<path class="bar" d="M148 158.0h113.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-113.4z"><title>Redis Streams: 147 thousand (runs from 146 thousand to 264 thousand)</title></path>
<path d="M263.1 167.0L356.2 167.0" class="range"/>
<path d="M263.1 163.0L263.1 171.0" class="range"/>
<path d="M356.2 163.0L356.2 171.0" class="range"/>
<text x="366.2" y="172.0" class="value">147 thousand</text>
<text x="136.0" y="202.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 188.0h90.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-90.5z"><title>Apache Pulsar: 118 thousand (runs from 108 thousand to 129 thousand)</title></path>
<path d="M233.5 197.0L249.6 197.0" class="range"/>
<path d="M233.5 193.0L233.5 201.0" class="range"/>
<path d="M249.6 193.0L249.6 201.0" class="range"/>
<text x="259.6" y="202.0" class="value">118 thousand</text>
<text x="136.0" y="232.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 218.0h41.8a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-41.8z"><title>Apache RocketMQ: 57 thousand (runs from 54 thousand to 63 thousand)</title></path>
<path d="M190.9 227.0L197.5 227.0" class="range"/>
<path d="M190.9 223.0L190.9 231.0" class="range"/>
<path d="M197.5 223.0L197.5 231.0" class="range"/>
<text x="207.5" y="232.0" class="value">57 thousand</text>
<text x="136.0" y="262.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 248.0h8.2a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-8.2z"><title>NATS JetStream: 14 thousand (runs from 14 thousand to 16 thousand)</title></path>
<path d="M159.0 257.0L160.3 257.0" class="range"/>
<path d="M159.0 253.0L159.0 261.0" class="range"/>
<path d="M160.3 253.0L160.3 261.0" class="range"/>
<text x="170.3" y="262.0" class="value">14 thousand</text>
<path d="M148.0 32.0L148.0 272.0" class="axis"/>
</svg>
</div>
</figure>


<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 280" role="img" aria-label="Memory of the server at the end of a run at full speed">
<text x="0.0" y="16.0" class="title">Memory of the server at the end of a run at full speed</text>
<text x="136.0" y="52.0" class="name">Apache Iggy</text>
<path class="bar" d="M148 38.0h15.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-15.4z"><title>Apache Iggy: 141 MiB (runs from 132 MiB to 145 MiB)</title></path>
<path d="M165.3 47.0L167.0 47.0" class="range"/>
<path d="M165.3 43.0L165.3 51.0" class="range"/>
<path d="M167.0 43.0L167.0 51.0" class="range"/>
<text x="177.0" y="52.0" class="value">141 MiB</text>
<text x="136.0" y="82.0" class="name">Redis Streams</text>
<path class="bar" d="M148 68.0h77.3a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-77.3z"><title>Redis Streams: 614 MiB (runs from 614 MiB to 1,230 MiB)</title></path>
<path d="M228.3 77.0L308.9 77.0" class="range"/>
<path d="M228.3 73.0L228.3 81.0" class="range"/>
<path d="M308.9 73.0L308.9 81.0" class="range"/>
<text x="318.9" y="82.0" class="value">614 MiB</text>
<text x="136.0" y="112.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 98.0h107.3a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-107.3z"><title>NATS JetStream: 843 MiB (runs from 840 MiB to 877 MiB)</title></path>
<path d="M257.9 107.0L262.7 107.0" class="range"/>
<path d="M257.9 103.0L257.9 111.0" class="range"/>
<path d="M262.7 103.0L262.7 111.0" class="range"/>
<text x="272.7" y="112.0" class="value">843 MiB</text>
<text x="136.0" y="142.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 128.0h146.7a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-146.7z"><title>Apache Kafka: 1,144 MiB (runs from 1,133 MiB to 1,162 MiB)</title></path>
<path d="M296.2 137.0L300.0 137.0" class="range"/>
<path d="M296.2 133.0L296.2 141.0" class="range"/>
<path d="M300.0 133.0L300.0 141.0" class="range"/>
<text x="310.0" y="142.0" class="value">1,144 MiB</text>
<text x="136.0" y="172.0" class="name own">Deras</text>
<path class="bar own" d="M148 158.0h223.3a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-223.3z"><title>Deras: 1,730 MiB (runs from 1,727 MiB to 1,738 MiB)</title></path>
<path d="M374.0 167.0L375.4 167.0" class="range"/>
<path d="M374.0 163.0L374.0 171.0" class="range"/>
<path d="M375.4 163.0L375.4 171.0" class="range"/>
<text x="385.4" y="172.0" class="value">1,730 MiB</text>
<text x="136.0" y="202.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 188.0h358.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-358.5z"><title>Apache RocketMQ: 2,763 MiB (runs from 2,747 MiB to 2,787 MiB)</title></path>
<path d="M507.4 197.0L512.6 197.0" class="range"/>
<path d="M507.4 193.0L507.4 201.0" class="range"/>
<path d="M512.6 193.0L512.6 201.0" class="range"/>
<text x="522.6" y="202.0" class="value">2,763 MiB</text>
<text x="136.0" y="232.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 218.0h408.6a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-408.6z"><title>Apache Pulsar: 3,146 MiB (runs from 3,142 MiB to 3,172 MiB)</title></path>
<path d="M559.1 227.0L563.0 227.0" class="range"/>
<path d="M559.1 223.0L559.1 231.0" class="range"/>
<path d="M563.0 223.0L563.0 231.0" class="range"/>
<text x="573.0" y="232.0" class="value">3,146 MiB</text>
<text x="136.0" y="262.0" class="name">Redpanda</text>
<path class="bar" d="M148 248.0h478.9a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-478.9z"><title>Redpanda: 3,683 MiB (runs from 3,678 MiB to 3,684 MiB)</title></path>
<text x="640.0" y="262.0" class="value">3,683 MiB</text>
<path d="M148.0 32.0L148.0 272.0" class="axis"/>
</svg>
</div>
</figure>


At 10,000 messages a second, and the memory after the throughput run:

| System | Ack p50 | Ack p99 | Read p50 | Read p99 | CPUs | Memory |
| --- | --- | --- | --- | --- | --- | --- |
| Deras | 0.3 ms | 1.4 ms (1.3 to 2.4) | 0.3 ms | 1.4 ms (1.3 to 2.5) | 0.69 | 1730 MiB |
| Apache Iggy | 4.0 ms | 11 ms (8.9 to 11) | 4.4 ms | 11 ms (9.7 to 12) | 1.85 | 141 MiB |
| Apache Kafka | 4.6 ms | 9.7 ms (7.8 to 9.7) | 4.7 ms | 9.9 ms (7.9 to 9.9) | 0.82 | 1144 MiB |
| Redpanda | 1.0 ms | 5.7 ms (4.9 to 7.6) | 1.2 ms | 6.9 ms (5.4 to 8.4) | 1.81 | 3683 MiB |
| Apache Pulsar | 14 ms | 45 ms (32 to 55) | 20 ms | 50 ms (40 to 59) | 0.80 | 3146 MiB |
| Apache RocketMQ | 1.7 ms | 11 ms (11 to 12) | 2.4 ms | 12 ms | 1.86 | 2763 MiB |
| Redis Streams | 0.7 ms | 5.4 ms (4.9 to 8.2) | 0.7 ms | 6.2 ms (5.2 to 9.7) | 0.45 | 614 MiB |
| NATS JetStream | 0.6 ms | 20 ms (10 to 54) | 0.7 ms | 21 ms (11 to 58) | 1.25 | 843 MiB |

### When more and more comes in

One server after the other gets 10,000 messages a second, then more every 10 seconds, whether it keeps up or not. Latency counts from when a message was due, so a server that stalls cannot hide it. A line ends before the first rate that was too much: less than 99% acknowledged, or consumers more than a second behind.

<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 676" role="img" aria-label="Ack p99 as the rate rises, each system beside Deras">
<text x="0.0" y="16.0" class="title">Ack p99 as the rate rises, each system beside Deras</text>
<text x="0.0" y="34.0" class="unit">Milliseconds over messages of 1 KiB a second. Deras is blue and the other orange, whose first rate that was too much is dotted</text>
<text x="46.0" y="62.0" class="strip">Apache Kafka</text>
<path d="M46.0 220.0L270.0 220.0" class="axis"/>
<text x="41.0" y="224.0" class="tick end">1</text>
<path d="M46.0 182.5L270.0 182.5" class="grid"/>
<text x="41.0" y="186.5" class="tick end">10</text>
<path d="M46.0 145.0L270.0 145.0" class="grid"/>
<text x="41.0" y="149.0" class="tick end">100</text>
<path d="M46.0 107.5L270.0 107.5" class="grid"/>
<text x="41.0" y="111.5" class="tick end">1,000</text>
<path d="M46.0 70.0L270.0 70.0" class="grid"/>
<text x="41.0" y="74.0" class="tick end">10,000</text>
<text x="46.0" y="236.0" class="tick center">10k</text>
<text x="185.8" y="236.0" class="tick center">100k</text>
<text x="252.5" y="236.0" class="tick center">300k</text>
<polyline class="line rival" points="46.0,187.0 101.6,182.1 143.7,185.4 185.8,182.8 210.4,174.7 227.9,157.7 252.5,178.4 270.0,141.2"><title>Apache Kafka</title></polyline>
<circle class="line rival" cx="46.0" cy="187.0" r="3"/>
<circle class="line rival" cx="101.6" cy="182.1" r="3"/>
<circle class="line rival" cx="143.7" cy="185.4" r="3"/>
<circle class="line rival" cx="185.8" cy="182.8" r="3"/>
<circle class="line rival" cx="210.4" cy="174.7" r="3"/>
<circle class="line rival" cx="227.9" cy="157.7" r="3"/>
<circle class="line rival" cx="252.5" cy="178.4" r="3"/>
<circle class="line rival" cx="270.0" cy="141.2" r="3"/>
<polyline class="line own" points="46.0,184.3 101.6,203.5 143.7,188.6 185.8,199.4 210.4,192.4 227.9,159.3 252.5,150.2 270.0,151.5"><title>Deras</title></polyline>
<circle class="line own" cx="46.0" cy="184.3" r="3"/>
<circle class="line own" cx="101.6" cy="203.5" r="3"/>
<circle class="line own" cx="143.7" cy="188.6" r="3"/>
<circle class="line own" cx="185.8" cy="199.4" r="3"/>
<circle class="line own" cx="210.4" cy="192.4" r="3"/>
<circle class="line own" cx="227.9" cy="159.3" r="3"/>
<circle class="line own" cx="252.5" cy="150.2" r="3"/>
<circle class="line own" cx="270.0" cy="151.5" r="3"/>
<text x="318.0" y="62.0" class="strip">Redpanda</text>
<path d="M318.0 220.0L542.0 220.0" class="axis"/>
<text x="313.0" y="224.0" class="tick end">1</text>
<path d="M318.0 182.5L542.0 182.5" class="grid"/>
<text x="313.0" y="186.5" class="tick end">10</text>
<path d="M318.0 145.0L542.0 145.0" class="grid"/>
<text x="313.0" y="149.0" class="tick end">100</text>
<path d="M318.0 107.5L542.0 107.5" class="grid"/>
<text x="313.0" y="111.5" class="tick end">1,000</text>
<path d="M318.0 70.0L542.0 70.0" class="grid"/>
<text x="313.0" y="74.0" class="tick end">10,000</text>
<text x="318.0" y="236.0" class="tick center">10k</text>
<text x="457.8" y="236.0" class="tick center">100k</text>
<text x="524.5" y="236.0" class="tick center">300k</text>
<polyline class="line rival" points="318.0,201.5 373.6,173.1 415.7,175.3 457.8,166.7 482.4,156.7 499.9,157.0 524.5,152.8 542.0,132.8"><title>Redpanda</title></polyline>
<circle class="line rival" cx="318.0" cy="201.5" r="3"/>
<circle class="line rival" cx="373.6" cy="173.1" r="3"/>
<circle class="line rival" cx="415.7" cy="175.3" r="3"/>
<circle class="line rival" cx="457.8" cy="166.7" r="3"/>
<circle class="line rival" cx="482.4" cy="156.7" r="3"/>
<circle class="line rival" cx="499.9" cy="157.0" r="3"/>
<circle class="line rival" cx="524.5" cy="152.8" r="3"/>
<circle class="line rival" cx="542.0" cy="132.8" r="3"/>
<polyline class="line own" points="318.0,184.3 373.6,203.5 415.7,188.6 457.8,199.4 482.4,192.4 499.9,159.3 524.5,150.2 542.0,151.5"><title>Deras</title></polyline>
<circle class="line own" cx="318.0" cy="184.3" r="3"/>
<circle class="line own" cx="373.6" cy="203.5" r="3"/>
<circle class="line own" cx="415.7" cy="188.6" r="3"/>
<circle class="line own" cx="457.8" cy="199.4" r="3"/>
<circle class="line own" cx="482.4" cy="192.4" r="3"/>
<circle class="line own" cx="499.9" cy="159.3" r="3"/>
<circle class="line own" cx="524.5" cy="150.2" r="3"/>
<circle class="line own" cx="542.0" cy="151.5" r="3"/>
<text x="590.0" y="62.0" class="strip">Apache Iggy</text>
<path d="M590.0 220.0L814.0 220.0" class="axis"/>
<text x="585.0" y="224.0" class="tick end">1</text>
<path d="M590.0 182.5L814.0 182.5" class="grid"/>
<text x="585.0" y="186.5" class="tick end">10</text>
<path d="M590.0 145.0L814.0 145.0" class="grid"/>
<text x="585.0" y="149.0" class="tick end">100</text>
<path d="M590.0 107.5L814.0 107.5" class="grid"/>
<text x="585.0" y="111.5" class="tick end">1,000</text>
<path d="M590.0 70.0L814.0 70.0" class="grid"/>
<text x="585.0" y="74.0" class="tick end">10,000</text>
<text x="590.0" y="236.0" class="tick center">10k</text>
<text x="729.8" y="236.0" class="tick center">100k</text>
<text x="796.5" y="236.0" class="tick center">300k</text>
<polyline class="line rival" points="590.0,183.6 645.6,171.6 687.7,182.9 729.8,148.7 754.4,163.0 771.9,166.1 796.5,167.6 814.0,149.2"><title>Apache Iggy</title></polyline>
<circle class="line rival" cx="590.0" cy="183.6" r="3"/>
<circle class="line rival" cx="645.6" cy="171.6" r="3"/>
<circle class="line rival" cx="687.7" cy="182.9" r="3"/>
<circle class="line rival" cx="729.8" cy="148.7" r="3"/>
<circle class="line rival" cx="754.4" cy="163.0" r="3"/>
<circle class="line rival" cx="771.9" cy="166.1" r="3"/>
<circle class="line rival" cx="796.5" cy="167.6" r="3"/>
<circle class="line rival" cx="814.0" cy="149.2" r="3"/>
<polyline class="line own" points="590.0,184.3 645.6,203.5 687.7,188.6 729.8,199.4 754.4,192.4 771.9,159.3 796.5,150.2 814.0,151.5"><title>Deras</title></polyline>
<circle class="line own" cx="590.0" cy="184.3" r="3"/>
<circle class="line own" cx="645.6" cy="203.5" r="3"/>
<circle class="line own" cx="687.7" cy="188.6" r="3"/>
<circle class="line own" cx="729.8" cy="199.4" r="3"/>
<circle class="line own" cx="754.4" cy="192.4" r="3"/>
<circle class="line own" cx="771.9" cy="159.3" r="3"/>
<circle class="line own" cx="796.5" cy="150.2" r="3"/>
<circle class="line own" cx="814.0" cy="151.5" r="3"/>
<text x="46.0" y="270.0" class="strip">NATS JetStream</text>
<path d="M46.0 428.0L270.0 428.0" class="axis"/>
<text x="41.0" y="432.0" class="tick end">1</text>
<path d="M46.0 390.5L270.0 390.5" class="grid"/>
<text x="41.0" y="394.5" class="tick end">10</text>
<path d="M46.0 353.0L270.0 353.0" class="grid"/>
<text x="41.0" y="357.0" class="tick end">100</text>
<path d="M46.0 315.5L270.0 315.5" class="grid"/>
<text x="41.0" y="319.5" class="tick end">1,000</text>
<path d="M46.0 278.0L270.0 278.0" class="grid"/>
<text x="41.0" y="282.0" class="tick end">10,000</text>
<text x="46.0" y="444.0" class="tick center">10k</text>
<text x="185.8" y="444.0" class="tick center">100k</text>
<text x="252.5" y="444.0" class="tick center">300k</text>
<path d="M101.6 278.0L101.6 428.0" class="limit"/>
<polyline class="line rival" points="46.0,409.5"><title>NATS JetStream</title></polyline>
<circle class="line rival" cx="46.0" cy="409.5" r="3"/>
<polyline class="line own" points="46.0,392.3 101.6,411.5 143.7,396.6 185.8,407.4 210.4,400.4 227.9,367.3 252.5,358.2 270.0,359.5"><title>Deras</title></polyline>
<circle class="line own" cx="46.0" cy="392.3" r="3"/>
<circle class="line own" cx="101.6" cy="411.5" r="3"/>
<circle class="line own" cx="143.7" cy="396.6" r="3"/>
<circle class="line own" cx="185.8" cy="407.4" r="3"/>
<circle class="line own" cx="210.4" cy="400.4" r="3"/>
<circle class="line own" cx="227.9" cy="367.3" r="3"/>
<circle class="line own" cx="252.5" cy="358.2" r="3"/>
<circle class="line own" cx="270.0" cy="359.5" r="3"/>
<text x="318.0" y="270.0" class="strip">Apache Pulsar</text>
<path d="M318.0 428.0L542.0 428.0" class="axis"/>
<text x="313.0" y="432.0" class="tick end">1</text>
<path d="M318.0 390.5L542.0 390.5" class="grid"/>
<text x="313.0" y="394.5" class="tick end">10</text>
<path d="M318.0 353.0L542.0 353.0" class="grid"/>
<text x="313.0" y="357.0" class="tick end">100</text>
<path d="M318.0 315.5L542.0 315.5" class="grid"/>
<text x="313.0" y="319.5" class="tick end">1,000</text>
<path d="M318.0 278.0L542.0 278.0" class="grid"/>
<text x="313.0" y="282.0" class="tick end">10,000</text>
<text x="318.0" y="444.0" class="tick center">10k</text>
<text x="457.8" y="444.0" class="tick center">100k</text>
<text x="524.5" y="444.0" class="tick center">300k</text>
<path d="M499.9 278.0L499.9 428.0" class="limit"/>
<polyline class="line rival" points="318.0,356.2 373.6,350.5 415.7,340.8 457.8,345.4 482.4,312.1"><title>Apache Pulsar</title></polyline>
<circle class="line rival" cx="318.0" cy="356.2" r="3"/>
<circle class="line rival" cx="373.6" cy="350.5" r="3"/>
<circle class="line rival" cx="415.7" cy="340.8" r="3"/>
<circle class="line rival" cx="457.8" cy="345.4" r="3"/>
<circle class="line rival" cx="482.4" cy="312.1" r="3"/>
<polyline class="line own" points="318.0,392.3 373.6,411.5 415.7,396.6 457.8,407.4 482.4,400.4 499.9,367.3 524.5,358.2 542.0,359.5"><title>Deras</title></polyline>
<circle class="line own" cx="318.0" cy="392.3" r="3"/>
<circle class="line own" cx="373.6" cy="411.5" r="3"/>
<circle class="line own" cx="415.7" cy="396.6" r="3"/>
<circle class="line own" cx="457.8" cy="407.4" r="3"/>
<circle class="line own" cx="482.4" cy="400.4" r="3"/>
<circle class="line own" cx="499.9" cy="367.3" r="3"/>
<circle class="line own" cx="524.5" cy="358.2" r="3"/>
<circle class="line own" cx="542.0" cy="359.5" r="3"/>
<text x="590.0" y="270.0" class="strip">Apache RocketMQ</text>
<path d="M590.0 428.0L814.0 428.0" class="axis"/>
<text x="585.0" y="432.0" class="tick end">1</text>
<path d="M590.0 390.5L814.0 390.5" class="grid"/>
<text x="585.0" y="394.5" class="tick end">10</text>
<path d="M590.0 353.0L814.0 353.0" class="grid"/>
<text x="585.0" y="357.0" class="tick end">100</text>
<path d="M590.0 315.5L814.0 315.5" class="grid"/>
<text x="585.0" y="319.5" class="tick end">1,000</text>
<path d="M590.0 278.0L814.0 278.0" class="grid"/>
<text x="585.0" y="282.0" class="tick end">10,000</text>
<text x="590.0" y="444.0" class="tick center">10k</text>
<text x="729.8" y="444.0" class="tick center">100k</text>
<text x="796.5" y="444.0" class="tick center">300k</text>
<path d="M771.9 278.0L771.9 428.0" class="limit"/>
<polyline class="line rival" points="590.0,381.8 645.6,352.5 687.7,384.0 729.8,365.8 754.4,313.4"><title>Apache RocketMQ</title></polyline>
<circle class="line rival" cx="590.0" cy="381.8" r="3"/>
<circle class="line rival" cx="645.6" cy="352.5" r="3"/>
<circle class="line rival" cx="687.7" cy="384.0" r="3"/>
<circle class="line rival" cx="729.8" cy="365.8" r="3"/>
<circle class="line rival" cx="754.4" cy="313.4" r="3"/>
<polyline class="line own" points="590.0,392.3 645.6,411.5 687.7,396.6 729.8,407.4 754.4,400.4 771.9,367.3 796.5,358.2 814.0,359.5"><title>Deras</title></polyline>
<circle class="line own" cx="590.0" cy="392.3" r="3"/>
<circle class="line own" cx="645.6" cy="411.5" r="3"/>
<circle class="line own" cx="687.7" cy="396.6" r="3"/>
<circle class="line own" cx="729.8" cy="407.4" r="3"/>
<circle class="line own" cx="754.4" cy="400.4" r="3"/>
<circle class="line own" cx="771.9" cy="367.3" r="3"/>
<circle class="line own" cx="796.5" cy="358.2" r="3"/>
<circle class="line own" cx="814.0" cy="359.5" r="3"/>
<text x="46.0" y="478.0" class="strip">Redis Streams</text>
<path d="M46.0 636.0L270.0 636.0" class="axis"/>
<text x="41.0" y="640.0" class="tick end">1</text>
<path d="M46.0 598.5L270.0 598.5" class="grid"/>
<text x="41.0" y="602.5" class="tick end">10</text>
<path d="M46.0 561.0L270.0 561.0" class="grid"/>
<text x="41.0" y="565.0" class="tick end">100</text>
<path d="M46.0 523.5L270.0 523.5" class="grid"/>
<text x="41.0" y="527.5" class="tick end">1,000</text>
<path d="M46.0 486.0L270.0 486.0" class="grid"/>
<text x="41.0" y="490.0" class="tick end">10,000</text>
<text x="46.0" y="652.0" class="tick center">10k</text>
<text x="185.8" y="652.0" class="tick center">100k</text>
<text x="252.5" y="652.0" class="tick center">300k</text>
<path d="M210.4 486.0L210.4 636.0" class="limit"/>
<polyline class="line rival" points="46.0,596.2 101.6,567.2 143.7,610.7 185.8,528.7"><title>Redis Streams</title></polyline>
<circle class="line rival" cx="46.0" cy="596.2" r="3"/>
<circle class="line rival" cx="101.6" cy="567.2" r="3"/>
<circle class="line rival" cx="143.7" cy="610.7" r="3"/>
<circle class="line rival" cx="185.8" cy="528.7" r="3"/>
<polyline class="line own" points="46.0,600.3 101.6,619.5 143.7,604.6 185.8,615.4 210.4,608.4 227.9,575.3 252.5,566.2 270.0,567.5"><title>Deras</title></polyline>
<circle class="line own" cx="46.0" cy="600.3" r="3"/>
<circle class="line own" cx="101.6" cy="619.5" r="3"/>
<circle class="line own" cx="143.7" cy="604.6" r="3"/>
<circle class="line own" cx="185.8" cy="615.4" r="3"/>
<circle class="line own" cx="210.4" cy="608.4" r="3"/>
<circle class="line own" cx="227.9" cy="575.3" r="3"/>
<circle class="line own" cx="252.5" cy="566.2" r="3"/>
<circle class="line own" cx="270.0" cy="567.5" r="3"/>
</svg>
</div>
</figure>


### Catching up with a backlog

Producers send up to 2 million messages of 1 KiB, or as many as they can in a minute, before the first consumer connects. Then the consumers come, while producers go on at a steady pace. All of it fits into memory, so this is not about reading from the disk.

<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 280" role="img" aria-label="Messages of a backlog read in a second">
<text x="0.0" y="16.0" class="title">Messages of a backlog read in a second</text>
<text x="136.0" y="52.0" class="name own">Deras</text>
<path class="bar own" d="M148 38.0h479.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-479.0z"><title>Deras: 1964 thousand/s (runs from 1964 thousand/s to 1964 thousand/s)</title></path>
<text x="640.0" y="52.0" class="value">1964 thousand/s</text>
<text x="136.0" y="82.0" class="name">Redpanda</text>
<path class="bar" d="M148 68.0h365.9a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-365.9z"><title>Redpanda: 1503 thousand/s (runs from 1503 thousand/s to 1503 thousand/s)</title></path>
<text x="526.9" y="82.0" class="value">1503 thousand/s</text>
<text x="136.0" y="112.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 98.0h282.2a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-282.2z"><title>Apache Kafka: 1162 thousand/s (runs from 1162 thousand/s to 1162 thousand/s)</title></path>
<text x="443.2" y="112.0" class="value">1162 thousand/s</text>
<text x="136.0" y="142.0" class="name">Apache Iggy</text>
<path class="bar" d="M148 128.0h257.3a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-257.3z"><title>Apache Iggy: 1061 thousand/s (runs from 1061 thousand/s to 1061 thousand/s)</title></path>
<text x="418.3" y="142.0" class="value">1061 thousand/s</text>
<text x="136.0" y="172.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 158.0h132.2a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-132.2z"><title>Apache RocketMQ: 551 thousand/s (runs from 551 thousand/s to 551 thousand/s)</title></path>
<text x="293.2" y="172.0" class="value">551 thousand/s</text>
<text x="136.0" y="202.0" class="name">Redis Streams</text>
<path class="bar" d="M148 188.0h78.2a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-78.2z"><title>Redis Streams: 331 thousand/s (runs from 331 thousand/s to 331 thousand/s)</title></path>
<text x="239.2" y="202.0" class="value">331 thousand/s</text>
<text x="136.0" y="232.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 218.0h39.7a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-39.7z"><title>Apache Pulsar: 174 thousand/s (runs from 174 thousand/s to 174 thousand/s)</title></path>
<text x="200.7" y="232.0" class="value">174 thousand/s</text>
<text x="136.0" y="262.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 248.0h36.3a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-36.3z"><title>NATS JetStream: 160 thousand/s (runs from 160 thousand/s to 160 thousand/s)</title></path>
<text x="197.3" y="262.0" class="value">160 thousand/s</text>
<path d="M148.0 32.0L148.0 272.0" class="axis"/>
</svg>
</div>
</figure>

| System | Waiting | Caught up after | Ack p99 before | Ack p99 meanwhile |
| --- | --- | --- | --- | --- |
| Deras | 2.05 million | 1.0 s | 22 ms | 32 ms |
| Apache Kafka | 2.05 million | 1.8 s | 13 ms | 28 ms |
| Redpanda | 2.05 million | 1.4 s | 16 ms | 18 ms |
| Apache Iggy | 2.05 million | 1.9 s | 5.0 ms | 50 ms |
| NATS JetStream | 1.41 million | 9.4 s | 5276 ms | 1100 ms |
| Apache Pulsar | 2.05 million | 12.5 s | 15 ms | 385 ms |
| Apache RocketMQ | 2.05 million | 3.8 s | 6.0 ms | 73 ms |
| Redis Streams | 2.05 million | 6.4 s | 478 ms | 40 ms |

### Killed and started again

The server is killed with `kill -9` under load and started again at once, on the data it left. The clock runs until a new producer has a message acknowledged, so the start of the container and of its runtime counts. Then every message that was acknowledged is looked for. The system keeps what a program wrote before it was killed, so this says nothing about a power cut.

Most of the time of Kafka is a lease. After a kill, its controller takes the broker back once the session of the killed one runs out, after 9 seconds by default (`broker.session.timeout.ms`). In a cluster, other brokers can serve the partitions in that time.

<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 280" role="img" aria-label="Seconds from the kill until a message is acknowledged again">
<text x="0.0" y="16.0" class="title">Seconds from the kill until a message is acknowledged again</text>
<text x="136.0" y="52.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 38.0h6.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-6.5z"><title>NATS JetStream: 0.3 s (runs from 0.3 s to 0.3 s)</title></path>
<text x="167.5" y="52.0" class="value">0.3 s</text>
<text x="136.0" y="82.0" class="name own">Deras</text>
<path class="bar own" d="M148 68.0h7.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-7.4z"><title>Deras: 0.3 s (runs from 0.3 s to 0.3 s)</title></path>
<text x="168.4" y="82.0" class="value">0.3 s</text>
<text x="136.0" y="112.0" class="name">Apache Iggy</text>
<path class="bar" d="M148 98.0h34.3a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-34.3z"><title>Apache Iggy: 1.1 s (runs from 1.1 s to 1.1 s)</title></path>
<text x="195.3" y="112.0" class="value">1.1 s</text>
<text x="136.0" y="142.0" class="name">Redis Streams</text>
<path class="bar" d="M148 128.0h37.6a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-37.6z"><title>Redis Streams: 1.2 s (runs from 1.2 s to 1.2 s)</title></path>
<text x="198.6" y="142.0" class="value">1.2 s</text>
<text x="136.0" y="172.0" class="name">Redpanda</text>
<path class="bar" d="M148 158.0h59.9a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-59.9z"><title>Redpanda: 1.8 s (runs from 1.8 s to 1.8 s)</title></path>
<text x="220.9" y="172.0" class="value">1.8 s</text>
<text x="136.0" y="202.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 188.0h172.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-172.0z"><title>Apache RocketMQ: 5.1 s (runs from 5.1 s to 5.1 s)</title></path>
<text x="333.0" y="202.0" class="value">5.1 s</text>
<text x="136.0" y="232.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 218.0h297.8a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-297.8z"><title>Apache Pulsar: 8.8 s (runs from 8.8 s to 8.8 s)</title></path>
<text x="458.8" y="232.0" class="value">8.8 s</text>
<text x="136.0" y="262.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 248.0h479.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-479.0z"><title>Apache Kafka: 14.1 s (runs from 14.1 s to 14.1 s)</title></path>
<text x="640.0" y="262.0" class="value">14.1 s</text>
<path d="M148.0 32.0L148.0 272.0" class="axis"/>
</svg>
</div>
</figure>

| System | Acknowledges again after | Consumers read again after | Acknowledged | Lost | Came twice |
| --- | --- | --- | --- | --- | --- |
| Deras | 0.3 s | 0.3 s | 201335 | 0 | 0 |
| Apache Kafka | 14.1 s | 13.5 s | 200356 | 0 | 0 |
| Redpanda | 1.8 s | 1.8 s | 200355 | 0 | 0 |
| Apache Iggy | 1.1 s | 0.9 s | 201417 | 0 | 0 |
| NATS JetStream | 0.3 s | 0.3 s | 199670 | 0 | 0 |
| Apache Pulsar | 8.8 s | 8.9 s | 200192 | 0 | 0 |
| Apache RocketMQ | 5.1 s | 5.1 s | 195373 | 0 | 0 |
| Redis Streams | 1.2 s | 0.4 s | 200299 | 0 | 0 |

RabbitMQ Streams is not in these tables, because it cannot sync before it acknowledges.

## Acknowledged before it is on the disk

The server has the message, and a power cut loses the last ones. In a cluster the other copies make up for that, which is why it is the default of several of these.


<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 310" role="img" aria-label="Throughput with 1 KiB messages">
<text x="0.0" y="16.0" class="title">Throughput with 1 KiB messages</text>
<text x="136.0" y="52.0" class="name">Apache Iggy</text>
<path class="bar" d="M148 38.0h403.9a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-403.9z"><title>Apache Iggy: 885 MB/s (runs from 864 MB/s to 924 MB/s)</title></path>
<path d="M545.3 47.0L572.6 47.0" class="range"/>
<path d="M545.3 43.0L545.3 51.0" class="range"/>
<path d="M572.6 43.0L572.6 51.0" class="range"/>
<text x="582.6" y="52.0" class="value">885 MB/s</text>
<text x="136.0" y="82.0" class="name own">Deras</text>
<path class="bar own" d="M148 68.0h396.2a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-396.2z"><title>Deras: 869 MB/s (runs from 672 MB/s to 1049 MB/s)</title></path>
<path d="M456.8 77.0L630.0 77.0" class="range"/>
<path d="M456.8 73.0L456.8 81.0" class="range"/>
<path d="M630.0 73.0L630.0 81.0" class="range"/>
<text x="640.0" y="82.0" class="value">869 MB/s</text>
<text x="136.0" y="112.0" class="name">Redpanda</text>
<path class="bar" d="M148 98.0h321.3a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-321.3z"><title>Redpanda: 706 MB/s † (runs from 654 MB/s to 709 MB/s)</title></path>
<path d="M448.3 107.0L473.8 107.0" class="range"/>
<path d="M448.3 103.0L448.3 111.0" class="range"/>
<path d="M473.8 103.0L473.8 111.0" class="range"/>
<text x="483.8" y="112.0" class="value">706 MB/s †</text>
<text x="136.0" y="142.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 128.0h313.1a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-313.1z"><title>Apache Kafka: 688 MB/s † (runs from 585 MB/s to 763 MB/s)</title></path>
<path d="M416.7 137.0L498.8 137.0" class="range"/>
<path d="M416.7 133.0L416.7 141.0" class="range"/>
<path d="M498.8 133.0L498.8 141.0" class="range"/>
<text x="508.8" y="142.0" class="value">688 MB/s †</text>
<text x="136.0" y="172.0" class="name">RabbitMQ Streams</text>
<path class="bar" d="M148 158.0h137.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-137.5z"><title>RabbitMQ Streams: 306 MB/s (runs from 291 MB/s to 326 MB/s)</title></path>
<path d="M281.9 167.0L297.9 167.0" class="range"/>
<path d="M281.9 163.0L281.9 171.0" class="range"/>
<path d="M297.9 163.0L297.9 171.0" class="range"/>
<text x="307.9" y="172.0" class="value">306 MB/s</text>
<text x="136.0" y="202.0" class="name">Redis Streams</text>
<path class="bar" d="M148 188.0h90.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-90.5z"><title>Redis Streams: 204 MB/s (runs from 188 MB/s to 215 MB/s)</title></path>
<path d="M234.2 197.0L247.0 197.0" class="range"/>
<path d="M234.2 193.0L234.2 201.0" class="range"/>
<path d="M247.0 193.0L247.0 201.0" class="range"/>
<text x="257.0" y="202.0" class="value">204 MB/s</text>
<text x="136.0" y="232.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 218.0h82.7a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-82.7z"><title>Apache RocketMQ: 186 MB/s (runs from 175 MB/s to 190 MB/s)</title></path>
<path d="M228.3 227.0L235.1 227.0" class="range"/>
<path d="M228.3 223.0L228.3 231.0" class="range"/>
<path d="M235.1 223.0L235.1 231.0" class="range"/>
<text x="245.1" y="232.0" class="value">186 MB/s</text>
<text x="136.0" y="262.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 248.0h69.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-69.5z"><title>Apache Pulsar: 158 MB/s † (runs from 144 MB/s to 171 MB/s)</title></path>
<path d="M214.0 257.0L226.4 257.0" class="range"/>
<path d="M214.0 253.0L214.0 261.0" class="range"/>
<path d="M226.4 253.0L226.4 261.0" class="range"/>
<text x="236.4" y="262.0" class="value">158 MB/s †</text>
<text x="136.0" y="292.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 278.0h56.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-56.0z"><title>NATS JetStream: 128 MB/s (runs from 114 MB/s to 131 MB/s)</title></path>
<path d="M200.6 287.0L208.0 287.0" class="range"/>
<path d="M200.6 283.0L200.6 291.0" class="range"/>
<path d="M208.0 283.0L208.0 291.0" class="range"/>
<text x="218.0" y="292.0" class="value">128 MB/s</text>
<path d="M148.0 32.0L148.0 302.0" class="axis"/>
</svg>
</div>
</figure>

| System | 1 KiB messages | 100 byte messages |
| --- | --- | --- |
| Apache Iggy | 885 MB/s (864 to 924) | 2.02 million/s (1.81 to 2.12) † |
| Deras | 869 MB/s (672 to 1049) | 2.15 million/s (2.11 to 2.17) † |
| Redpanda | 706 MB/s (654 to 709) † | 1.45 million/s (1.40 to 1.58) † |
| Apache Kafka | 688 MB/s (585 to 763) † | 1.51 million/s (1.48 to 1.56) † |
| RabbitMQ Streams | 306 MB/s (291 to 326) | 427 thousand/s (421 to 491) † |
| Redis Streams | 204 MB/s (188 to 215) | 440 thousand/s (439 to 478) |
| Apache RocketMQ | 186 MB/s (175 to 190) | 369 thousand/s (351 to 419) |
| Apache Pulsar | 158 MB/s (144 to 171) † | 176 thousand/s (168 to 188) † |
| NATS JetStream | 128 MB/s (114 to 131) | 136 thousand/s (133 to 141) |

† The producers and consumers used all of their CPUs, so the server can do more than this.

<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 618" role="img" aria-label="Every second of every round, one system to a row">
<text x="0.0" y="16.0" class="title">Every second of every round, one system to a row</text>
<text x="156.0" y="38.0" class="measure">Messages read</text>
<text x="156.0" y="53.0" class="unit">thousand/s</text>
<path class="window" d="M188.7 66.0H254.0V110.0H188.7z"/>
<path d="M156.0 110.0L254.0 110.0" class="axis"/>
<text x="151.0" y="114.0" class="tick end">0</text>
<path d="M156.0 95.3L254.0 95.3" class="grid"/>
<path d="M156.0 80.7L254.0 80.7" class="grid"/>
<path d="M156.0 66.0L254.0 66.0" class="grid"/>
<text x="151.0" y="70.0" class="tick end">1,500</text>
<polyline class="line more" points="156.0,107.1 164.2,107.1 172.3,107.1 180.5,107.1 188.7,107.1 196.8,85.8 205.0,86.8 213.2,82.2 221.3,83.2 229.5,83.3 237.6,83.3 245.8,83.0 254.0,84.5"><title>Apache Iggy, round 1, from 07:41:30 UTC</title></polyline>
<polyline class="line more" points="156.0,107.1 164.2,107.1 172.3,107.1 180.5,107.1 188.7,107.1 196.8,88.1 205.0,87.1 213.2,85.3 221.3,83.2 229.5,85.7 237.6,86.4 245.8,83.6 254.0,86.3"><title>Apache Iggy, round 3, from 13:32:09 UTC</title></polyline>
<polyline class="line" points="156.0,107.1 164.2,107.1 172.3,107.1 180.5,107.1 188.8,107.2 196.8,87.0 205.0,85.9 213.1,82.9 221.3,84.8 229.5,85.4 237.6,85.4 245.8,82.9 254.0,86.3"><title>Apache Iggy, round 2, from 12:06:06 UTC</title></polyline>
<path class="window" d="M188.7 126.0H254.0V170.0H188.7z"/>
<path d="M156.0 170.0L254.0 170.0" class="axis"/>
<text x="151.0" y="174.0" class="tick end">0</text>
<path d="M156.0 155.3L254.0 155.3" class="grid"/>
<path d="M156.0 140.7L254.0 140.7" class="grid"/>
<path d="M156.0 126.0L254.0 126.0" class="grid"/>
<text x="151.0" y="130.0" class="tick end">1,500</text>
<polyline class="line own more" points="156.0,167.1 164.2,167.1 172.3,167.2 180.5,167.1 188.7,167.1 196.8,140.8 205.0,137.5 213.2,140.0 221.3,138.1 229.5,139.4 237.7,142.9 245.8,142.2 254.0,142.3"><title>Deras, round 1, from 07:38:51 UTC</title></polyline>
<polyline class="line own more" points="156.0,167.1 164.2,167.1 172.3,167.1 180.5,167.1 188.7,167.1 196.8,151.0 205.0,147.1 213.1,146.6 221.3,148.7 229.5,146.7 237.6,148.0 245.8,161.5 254.0,160.2"><title>Deras, round 2, from 12:03:27 UTC</title></polyline>
<polyline class="line own" points="156.0,167.2 164.2,167.1 172.3,167.1 180.5,167.1 188.7,167.1 196.8,149.2 205.0,146.2 213.1,144.5 221.3,140.3 229.5,144.4 237.7,146.5 245.8,147.6 254.0,145.9"><title>Deras, round 3, from 13:07:23 UTC</title></polyline>
<path class="window" d="M188.7 186.0H254.0V230.0H188.7z"/>
<path d="M156.0 230.0L254.0 230.0" class="axis"/>
<text x="151.0" y="234.0" class="tick end">0</text>
<path d="M156.0 215.3L254.0 215.3" class="grid"/>
<path d="M156.0 200.7L254.0 200.7" class="grid"/>
<path d="M156.0 186.0L254.0 186.0" class="grid"/>
<text x="151.0" y="190.0" class="tick end">1,500</text>
<polyline class="line more" points="156.0,227.1 164.2,227.1 172.3,227.1 180.5,227.1 188.7,227.1 196.8,211.3 205.0,211.2 213.1,208.2 221.3,211.2 229.5,211.0 237.6,206.8 245.8,208.3 254.0,211.4"><title>Redpanda, round 1, from 07:40:38 UTC</title></polyline>
<polyline class="line more" points="156.0,227.1 164.2,227.1 172.3,227.1 180.5,227.1 188.7,227.1 197.0,213.6 205.1,211.1 213.2,209.4 221.3,211.3 229.5,210.8 237.8,211.4 245.9,210.7 254.0,213.5"><title>Redpanda, round 2, from 12:05:14 UTC</title></polyline>
<polyline class="line" points="156.0,227.1 164.2,227.1 172.3,227.1 180.5,227.1 188.8,227.2 196.8,211.1 205.0,211.2 213.2,209.7 221.3,210.1 229.5,208.7 237.6,210.3 245.8,208.5 254.0,210.4"><title>Redpanda, round 3, from 13:31:17 UTC</title></polyline>
<path class="window" d="M188.7 246.0H254.0V290.0H188.7z"/>
<path d="M156.0 290.0L254.0 290.0" class="axis"/>
<text x="151.0" y="294.0" class="tick end">0</text>
<path d="M156.0 275.3L254.0 275.3" class="grid"/>
<path d="M156.0 260.7L254.0 260.7" class="grid"/>
<path d="M156.0 246.0L254.0 246.0" class="grid"/>
<text x="151.0" y="250.0" class="tick end">1,500</text>
<polyline class="line more" points="156.0,287.1 164.2,287.1 172.3,287.1 180.5,287.1 188.7,287.1 196.8,274.6 205.0,271.4 213.2,269.4 221.3,267.9 229.5,266.8 237.6,266.0 245.8,266.7 254.0,264.7"><title>Apache Kafka, round 1, from 07:39:46 UTC</title></polyline>
<polyline class="line more" points="156.0,287.1 164.2,287.1 172.3,287.1 180.5,287.1 188.7,287.1 196.8,274.1 205.0,270.0 213.2,270.7 221.3,272.9 229.5,269.6 237.6,282.5 245.9,276.2 254.0,273.3"><title>Apache Kafka, round 2, from 12:04:22 UTC</title></polyline>
<polyline class="line" points="156.0,287.1 164.2,287.1 172.3,287.1 180.5,287.1 188.7,287.1 196.8,273.4 205.0,270.7 213.3,270.2 221.4,272.0 229.6,272.1 237.7,268.3 245.8,268.3 254.0,271.0"><title>Apache Kafka, round 3, from 13:08:17 UTC</title></polyline>
<path class="window" d="M188.7 306.0H254.0V350.0H188.7z"/>
<path d="M156.0 350.0L254.0 350.0" class="axis"/>
<text x="151.0" y="354.0" class="tick end">0</text>
<path d="M156.0 335.3L254.0 335.3" class="grid"/>
<path d="M156.0 320.7L254.0 320.7" class="grid"/>
<path d="M156.0 306.0L254.0 306.0" class="grid"/>
<text x="151.0" y="310.0" class="tick end">1,500</text>
<polyline class="line more" points="156.0,347.1 164.2,347.1 172.3,347.1 180.5,347.1 188.7,347.1 196.8,345.5 205.0,341.4 213.1,340.2 221.3,340.1 229.5,340.6 237.6,340.8 245.8,340.7 254.0,339.8"><title>RabbitMQ Streams, round 1, from 07:44:06 UTC</title></polyline>
<polyline class="line more" points="156.0,347.1 164.2,347.1 172.3,347.1 180.5,347.1 188.7,347.1 196.8,345.8 205.0,341.4 213.2,342.3 221.3,341.8 229.5,341.8 237.6,342.2 245.8,341.1 254.0,340.7"><title>RabbitMQ Streams, round 2, from 12:08:40 UTC</title></polyline>
<polyline class="line" points="156.0,347.1 164.2,347.1 172.3,347.1 180.5,347.1 188.7,347.1 196.8,345.5 205.0,341.5 213.1,340.4 221.3,340.8 229.5,341.4 237.6,342.0 245.8,341.9 254.0,340.2"><title>RabbitMQ Streams, round 3, from 13:34:45 UTC</title></polyline>
<path class="window" d="M188.7 366.0H254.0V410.0H188.7z"/>
<path d="M156.0 410.0L254.0 410.0" class="axis"/>
<text x="151.0" y="414.0" class="tick end">0</text>
<path d="M156.0 395.3L254.0 395.3" class="grid"/>
<path d="M156.0 380.7L254.0 380.7" class="grid"/>
<path d="M156.0 366.0L254.0 366.0" class="grid"/>
<text x="151.0" y="370.0" class="tick end">1,500</text>
<polyline class="line more" points="156.0,407.1 164.2,407.1 172.3,407.1 180.5,407.1 188.7,407.1 196.8,405.3 205.0,405.5 213.1,404.5 221.3,405.5 229.5,403.0 237.6,404.1 245.8,405.6 254.0,405.4"><title>Redis Streams, round 2, from 12:10:06 UTC</title></polyline>
<polyline class="line more" points="156.0,407.1 164.2,407.1 172.3,407.1 180.5,407.2 188.7,407.1 196.8,405.6 205.0,404.3 213.1,403.1 221.3,402.3 229.5,404.1 237.6,404.8 245.8,405.2 254.0,403.0"><title>Redis Streams, round 3, from 13:36:11 UTC</title></polyline>
<polyline class="line" points="156.0,407.1 164.2,407.1 172.3,407.1 180.5,407.1 188.7,407.1 196.8,405.1 205.0,403.3 213.1,404.0 221.3,403.9 229.5,404.9 237.6,405.3 245.8,404.7 254.0,404.1"><title>Redis Streams, round 1, from 07:45:34 UTC</title></polyline>
<path class="window" d="M188.7 426.0H254.0V470.0H188.7z"/>
<path d="M156.0 470.0L254.0 470.0" class="axis"/>
<text x="151.0" y="474.0" class="tick end">0</text>
<path d="M156.0 455.3L254.0 455.3" class="grid"/>
<path d="M156.0 440.7L254.0 440.7" class="grid"/>
<path d="M156.0 426.0L254.0 426.0" class="grid"/>
<text x="151.0" y="430.0" class="tick end">1,500</text>
<polyline class="line more" points="156.0,467.2 164.2,467.1 172.3,467.1 180.5,467.2 188.7,467.1 196.8,465.6 205.0,465.1 213.1,465.8 221.3,463.7 229.5,462.2 237.6,465.4 245.8,466.1 254.0,466.4"><title>Apache RocketMQ, round 1, from 07:44:54 UTC</title></polyline>
<polyline class="line more" points="156.0,467.4 164.2,467.0 172.3,467.1 180.5,467.5 188.7,466.8 196.8,466.5 205.0,464.3 213.1,464.6 221.3,464.0 229.5,467.0 237.6,467.5 245.8,466.6 254.0,461.9"><title>Apache RocketMQ, round 2, from 12:09:28 UTC</title></polyline>
<polyline class="line" points="156.0,467.2 164.2,467.1 172.3,467.1 180.5,467.2 188.7,467.0 196.8,465.4 205.0,465.2 213.1,465.0 221.3,465.5 229.5,464.9 237.6,463.9 245.8,464.8 254.0,466.3"><title>Apache RocketMQ, round 3, from 13:35:32 UTC</title></polyline>
<path class="window" d="M188.7 486.0H254.0V530.0H188.7z"/>
<path d="M156.0 530.0L254.0 530.0" class="axis"/>
<text x="151.0" y="534.0" class="tick end">0</text>
<path d="M156.0 515.3L254.0 515.3" class="grid"/>
<path d="M156.0 500.7L254.0 500.7" class="grid"/>
<path d="M156.0 486.0L254.0 486.0" class="grid"/>
<text x="151.0" y="490.0" class="tick end">1,500</text>
<polyline class="line more" points="156.0,527.1 164.2,527.1 172.3,527.1 180.5,527.1 188.7,527.1 196.8,524.8 205.0,525.2 213.1,525.3 221.3,525.1 229.5,524.9 237.6,525.4 245.8,525.6 254.0,525.3"><title>Apache Pulsar, round 1, from 07:43:08 UTC</title></polyline>
<polyline class="line more" points="156.0,527.1 164.2,527.1 172.3,527.1 180.5,527.1 188.7,527.1 196.8,526.3 205.0,526.5 213.1,525.7 221.3,525.7 229.5,525.6 237.6,525.9 245.8,526.1 254.0,525.8"><title>Apache Pulsar, round 2, from 12:07:43 UTC</title></polyline>
<polyline class="line" points="156.0,527.1 164.2,527.1 172.3,527.1 180.5,527.1 188.7,527.1 196.8,525.3 205.0,525.8 213.2,526.0 221.3,525.3 229.5,525.7 237.6,525.4 245.8,525.5 254.0,525.5"><title>Apache Pulsar, round 3, from 13:33:46 UTC</title></polyline>
<path class="window" d="M188.7 546.0H254.0V590.0H188.7z"/>
<path d="M156.0 590.0L254.0 590.0" class="axis"/>
<text x="151.0" y="594.0" class="tick end">0</text>
<path d="M156.0 575.3L254.0 575.3" class="grid"/>
<path d="M156.0 560.7L254.0 560.7" class="grid"/>
<path d="M156.0 546.0L254.0 546.0" class="grid"/>
<text x="151.0" y="550.0" class="tick end">1,500</text>
<polyline class="line more" points="156.0,587.1 164.2,587.1 172.3,587.1 180.5,587.1 188.7,587.1 196.8,587.6 205.0,586.1 213.1,586.3 221.3,586.2 229.5,586.3 237.6,586.4 245.8,586.4 254.0,586.4"><title>NATS JetStream, round 1, from 07:42:22 UTC</title></polyline>
<polyline class="line more" points="156.0,587.1 164.2,587.1 172.3,587.1 180.5,587.2 188.7,587.5 196.8,587.4 205.0,586.5 213.1,587.3 221.3,586.5 229.5,586.6 237.6,587.6 245.8,586.1 254.0,587.0"><title>NATS JetStream, round 2, from 12:06:58 UTC</title></polyline>
<polyline class="line" points="156.0,587.1 164.2,587.1 172.3,587.1 180.5,587.1 188.7,587.1 196.8,586.6 205.0,586.7 213.1,586.6 221.3,586.4 229.5,586.5 237.6,586.5 245.8,586.3 254.0,586.8"><title>NATS JetStream, round 3, from 13:33:01 UTC</title></polyline>
<text x="156.0" y="606.0" class="tick">0 s</text>
<text x="254.0" y="606.0" class="tick end">12 s</text>
<text x="296.0" y="38.0" class="measure">Server CPU</text>
<text x="296.0" y="53.0" class="unit">CPUs of 2</text>
<path class="window" d="M328.7 66.0H394.0V110.0H328.7z"/>
<path d="M296.0 110.0L394.0 110.0" class="axis"/>
<text x="291.0" y="114.0" class="tick end">0</text>
<path d="M296.0 88.0L394.0 88.0" class="grid"/>
<path d="M296.0 66.0L394.0 66.0" class="grid"/>
<text x="291.0" y="70.0" class="tick end">2</text>
<polyline class="line more" points="296.0,81.8 304.2,81.8 312.3,81.2 320.5,79.9 328.7,70.4 336.8,74.6 345.0,70.4 353.2,72.4 361.3,72.2 369.5,71.2 377.6,70.6 385.8,72.0 394.0,73.9"><title>Apache Iggy, round 1, from 07:41:30 UTC</title></polyline>
<polyline class="line more" points="296.0,73.3 304.2,73.5 312.3,73.5 320.5,72.4 328.7,71.7 336.8,75.7 345.0,70.4 353.2,72.4 361.3,71.5 369.5,70.2 377.6,71.1 385.8,69.7 394.0,70.2"><title>Apache Iggy, round 3, from 13:32:09 UTC</title></polyline>
<polyline class="line" points="296.0,76.8 304.2,71.9 312.3,70.2 320.5,72.6 328.8,73.5 336.8,72.1 345.0,72.0 353.1,71.9 361.3,70.0 369.5,69.7 377.6,72.0 385.8,70.8 394.0,70.8"><title>Apache Iggy, round 2, from 12:06:06 UTC</title></polyline>
<path class="window" d="M328.7 126.0H394.0V170.0H328.7z"/>
<path d="M296.0 170.0L394.0 170.0" class="axis"/>
<text x="291.0" y="174.0" class="tick end">0</text>
<path d="M296.0 148.0L394.0 148.0" class="grid"/>
<path d="M296.0 126.0L394.0 126.0" class="grid"/>
<text x="291.0" y="130.0" class="tick end">2</text>
<polyline class="line own more" points="296.0,164.9 304.2,165.4 312.3,165.4 320.5,165.2 328.7,165.2 336.8,134.4 345.0,133.0 353.2,136.1 361.3,134.1 369.5,135.2 377.7,138.8 385.8,137.9 394.0,137.6"><title>Deras, round 1, from 07:38:51 UTC</title></polyline>
<polyline class="line own more" points="296.0,163.6 304.2,164.5 312.3,164.3 320.5,163.6 328.7,159.7 336.8,136.6 345.0,137.0 353.1,137.4 361.3,136.8 369.5,137.0 377.6,137.9 385.8,157.5 394.0,152.8"><title>Deras, round 2, from 12:03:27 UTC</title></polyline>
<polyline class="line own" points="296.0,164.7 304.2,164.5 312.3,164.3 320.5,164.5 328.7,164.1 336.8,134.0 345.0,136.8 353.1,136.8 361.3,134.8 369.5,138.7 377.7,138.1 385.8,141.5 394.0,137.9"><title>Deras, round 3, from 13:07:23 UTC</title></polyline>
<path class="window" d="M328.7 186.0H394.0V230.0H328.7z"/>
<path d="M296.0 230.0L394.0 230.0" class="axis"/>
<text x="291.0" y="234.0" class="tick end">0</text>
<path d="M296.0 208.0L394.0 208.0" class="grid"/>
<path d="M296.0 186.0L394.0 186.0" class="grid"/>
<text x="291.0" y="190.0" class="tick end">2</text>
<polyline class="line more" points="296.0,214.8 304.2,215.5 312.3,210.6 320.5,213.9 328.7,216.8 336.8,197.7 345.0,197.5 353.1,195.8 361.3,204.1 369.5,202.2 377.6,194.6 385.8,194.6 394.0,199.6"><title>Redpanda, round 1, from 07:40:38 UTC</title></polyline>
<polyline class="line more" points="296.0,216.1 304.2,216.6 312.3,216.1 320.5,216.8 328.7,214.8 337.0,201.2 345.1,199.6 353.2,198.6 361.3,201.7 369.5,199.4 377.8,200.0 385.9,199.6 394.0,201.6"><title>Redpanda, round 2, from 12:05:14 UTC</title></polyline>
<polyline class="line" points="296.0,214.8 304.2,215.0 312.3,216.8 320.5,217.2 328.8,217.6 336.8,199.5 345.0,200.8 353.2,199.3 361.3,200.3 369.5,199.9 377.6,199.6 385.8,199.3 394.0,201.2"><title>Redpanda, round 3, from 13:31:17 UTC</title></polyline>
<path class="window" d="M328.7 246.0H394.0V290.0H328.7z"/>
<path d="M296.0 290.0L394.0 290.0" class="axis"/>
<text x="291.0" y="294.0" class="tick end">0</text>
<path d="M296.0 268.0L394.0 268.0" class="grid"/>
<path d="M296.0 246.0L394.0 246.0" class="grid"/>
<text x="291.0" y="250.0" class="tick end">2</text>
<polyline class="line more" points="296.0,268.7 304.2,269.1 312.3,272.6 320.5,270.9 328.7,271.7 336.8,260.1 345.0,260.1 353.2,258.5 361.3,264.1 369.5,260.3 377.6,261.6 385.8,259.9 394.0,261.4"><title>Apache Kafka, round 1, from 07:39:46 UTC</title></polyline>
<polyline class="line more" points="296.0,268.7 304.2,270.2 312.3,274.4 320.5,270.4 328.7,268.2 336.8,257.7 345.0,256.2 353.2,256.4 361.3,254.7 369.5,257.1 377.6,250.0 385.9,257.7 394.0,266.4"><title>Apache Kafka, round 2, from 12:04:22 UTC</title></polyline>
<polyline class="line" points="296.0,269.1 304.2,269.8 312.3,268.7 320.5,269.3 328.7,266.0 336.8,257.0 345.0,259.1 353.3,257.2 361.4,253.9 369.6,252.3 377.7,259.7 385.8,255.9 394.0,253.8"><title>Apache Kafka, round 3, from 13:08:17 UTC</title></polyline>
<path class="window" d="M328.7 306.0H394.0V350.0H328.7z"/>
<path d="M296.0 350.0L394.0 350.0" class="axis"/>
<text x="291.0" y="354.0" class="tick end">0</text>
<path d="M296.0 328.0L394.0 328.0" class="grid"/>
<path d="M296.0 306.0L394.0 306.0" class="grid"/>
<text x="291.0" y="310.0" class="tick end">2</text>
<polyline class="line more" points="296.0,306.0 304.2,306.2 312.3,306.2 320.5,306.0 328.7,306.2 336.8,315.9 345.0,306.6 353.1,306.4 361.3,307.1 369.5,307.5 377.6,308.4 385.8,307.3 394.0,306.2"><title>RabbitMQ Streams, round 1, from 07:44:06 UTC</title></polyline>
<polyline class="line more" points="296.0,306.4 304.2,306.4 312.3,306.2 320.5,306.2 328.7,307.1 336.8,313.3 345.0,306.6 353.2,308.4 361.3,307.5 369.5,307.1 377.6,308.4 385.8,306.7 394.0,306.4"><title>RabbitMQ Streams, round 2, from 12:08:40 UTC</title></polyline>
<polyline class="line" points="296.0,306.7 304.2,306.4 312.3,306.7 320.5,306.4 328.7,306.2 336.8,314.4 345.0,306.6 353.1,306.9 361.3,306.9 369.5,307.3 377.6,307.8 385.8,307.1 394.0,306.4"><title>RabbitMQ Streams, round 3, from 13:34:45 UTC</title></polyline>
<path class="window" d="M328.7 366.0H394.0V410.0H328.7z"/>
<path d="M296.0 410.0L394.0 410.0" class="axis"/>
<text x="291.0" y="414.0" class="tick end">0</text>
<path d="M296.0 388.0L394.0 388.0" class="grid"/>
<path d="M296.0 366.0L394.0 366.0" class="grid"/>
<text x="291.0" y="370.0" class="tick end">2</text>
<polyline class="line more" points="296.0,392.6 304.2,393.5 312.3,393.7 320.5,394.2 328.7,393.5 336.8,370.4 345.0,366.4 353.1,366.0 361.3,387.1 369.5,387.8 377.6,387.1 385.8,373.7 394.0,367.1"><title>Redis Streams, round 2, from 12:10:06 UTC</title></polyline>
<polyline class="line more" points="296.0,393.7 304.2,393.9 312.3,394.4 320.5,393.9 328.7,372.2 336.8,366.0 345.0,387.3 353.1,387.6 361.3,387.3 369.5,372.8 377.6,367.3 385.8,366.0 394.0,387.3"><title>Redis Streams, round 3, from 13:36:11 UTC</title></polyline>
<polyline class="line" points="296.0,393.9 304.2,394.2 312.3,394.6 320.5,394.8 328.7,379.9 336.8,367.8 345.0,366.0 353.1,387.6 361.3,387.3 369.5,377.7 377.6,367.3 385.8,366.0 394.0,387.6"><title>Redis Streams, round 1, from 07:45:34 UTC</title></polyline>
<path class="window" d="M328.7 426.0H394.0V470.0H328.7z"/>
<path d="M296.0 470.0L394.0 470.0" class="axis"/>
<text x="291.0" y="474.0" class="tick end">0</text>
<path d="M296.0 448.0L394.0 448.0" class="grid"/>
<path d="M296.0 426.0L394.0 426.0" class="grid"/>
<text x="291.0" y="430.0" class="tick end">2</text>
<polyline class="line more" points="296.0,426.4 304.2,426.2 312.3,426.2 320.5,426.0 328.7,426.4 336.8,426.2 345.0,426.0 353.1,426.0 361.3,426.4 369.5,426.0 377.6,426.2 385.8,426.0 394.0,426.2"><title>Apache RocketMQ, round 1, from 07:44:54 UTC</title></polyline>
<polyline class="line more" points="296.0,426.4 304.2,426.4 312.3,426.0 320.5,426.2 328.7,426.7 336.8,426.0 345.0,426.2 353.1,426.0 361.3,426.2 369.5,426.2 377.6,426.0 385.8,426.2 394.0,426.0"><title>Apache RocketMQ, round 2, from 12:09:28 UTC</title></polyline>
<polyline class="line" points="296.0,426.0 304.2,426.0 312.3,427.1 320.5,426.2 328.7,426.5 336.8,426.0 345.0,426.0 353.1,426.4 361.3,426.0 369.5,426.2 377.6,426.0 385.8,426.0 394.0,426.0"><title>Apache RocketMQ, round 3, from 13:35:32 UTC</title></polyline>
<path class="window" d="M328.7 486.0H394.0V530.0H328.7z"/>
<path d="M296.0 530.0L394.0 530.0" class="axis"/>
<text x="291.0" y="534.0" class="tick end">0</text>
<path d="M296.0 508.0L394.0 508.0" class="grid"/>
<path d="M296.0 486.0L394.0 486.0" class="grid"/>
<text x="291.0" y="490.0" class="tick end">2</text>
<polyline class="line more" points="296.0,509.5 304.2,512.4 312.3,511.5 320.5,507.1 328.7,512.9 336.8,503.6 345.0,503.4 353.1,506.6 361.3,504.9 369.5,507.1 377.6,506.5 385.8,508.2 394.0,506.9"><title>Apache Pulsar, round 1, from 07:43:08 UTC</title></polyline>
<polyline class="line more" points="296.0,501.0 304.2,511.3 312.3,507.6 320.5,506.6 328.7,510.7 336.8,499.4 345.0,509.5 353.1,503.4 361.3,506.5 369.5,500.3 377.6,505.8 385.8,507.1 394.0,509.5"><title>Apache Pulsar, round 2, from 12:07:43 UTC</title></polyline>
<polyline class="line" points="296.0,502.3 304.2,508.4 312.3,508.9 320.5,505.8 328.7,511.1 336.8,495.0 345.0,506.7 353.2,504.5 361.3,505.4 369.5,504.2 377.6,505.6 385.8,508.7 394.0,505.6"><title>Apache Pulsar, round 3, from 13:33:46 UTC</title></polyline>
<path class="window" d="M328.7 546.0H394.0V590.0H328.7z"/>
<path d="M296.0 590.0L394.0 590.0" class="axis"/>
<text x="291.0" y="594.0" class="tick end">0</text>
<path d="M296.0 568.0L394.0 568.0" class="grid"/>
<path d="M296.0 546.0L394.0 546.0" class="grid"/>
<text x="291.0" y="550.0" class="tick end">2</text>
<polyline class="line more" points="296.0,554.8 304.2,554.1 312.3,554.8 320.5,555.7 328.7,554.4 336.8,554.6 345.0,553.9 353.1,553.0 361.3,553.5 369.5,555.7 377.6,553.5 385.8,554.6 394.0,554.6"><title>NATS JetStream, round 1, from 07:42:22 UTC</title></polyline>
<polyline class="line more" points="296.0,555.9 304.2,554.6 312.3,555.9 320.5,553.5 328.7,554.4 336.8,555.7 345.0,555.5 353.1,553.7 361.3,555.0 369.5,554.8 377.6,552.6 385.8,553.2 394.0,555.5"><title>NATS JetStream, round 2, from 12:06:58 UTC</title></polyline>
<polyline class="line" points="296.0,555.7 304.2,553.5 312.3,556.3 320.5,555.7 328.7,554.3 336.8,554.4 345.0,556.8 353.1,556.3 361.3,555.5 369.5,553.5 377.6,553.7 385.8,553.0 394.0,552.6"><title>NATS JetStream, round 3, from 13:33:01 UTC</title></polyline>
<text x="296.0" y="606.0" class="tick">0 s</text>
<text x="394.0" y="606.0" class="tick end">12 s</text>
<text x="436.0" y="38.0" class="measure">Memory</text>
<text x="436.0" y="53.0" class="unit">MiB of its own</text>
<path class="window" d="M468.7 66.0H534.0V110.0H468.7z"/>
<path d="M436.0 110.0L534.0 110.0" class="axis"/>
<text x="431.0" y="114.0" class="tick end">0</text>
<path d="M436.0 99.0L534.0 99.0" class="grid"/>
<path d="M436.0 88.0L534.0 88.0" class="grid"/>
<path d="M436.0 77.0L534.0 77.0" class="grid"/>
<path d="M436.0 66.0L534.0 66.0" class="grid"/>
<text x="431.0" y="70.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,108.4 444.2,108.3 452.3,108.3 460.5,108.3 468.7,108.3 476.8,103.5 485.0,99.6 493.2,107.0 501.3,107.7 509.5,107.5 517.6,107.4 525.8,107.0 534.0,105.3"><title>Apache Iggy, round 1, from 07:41:30 UTC</title></polyline>
<polyline class="line more" points="436.0,108.2 444.2,108.2 452.3,108.1 460.5,108.0 468.7,108.0 476.8,102.8 485.0,98.6 493.2,107.1 501.3,107.6 509.5,107.4 517.6,106.4 525.8,107.5 534.0,106.6"><title>Apache Iggy, round 3, from 13:32:09 UTC</title></polyline>
<polyline class="line" points="436.0,108.2 444.2,108.2 452.3,108.1 460.5,108.1 468.8,108.0 476.8,102.3 485.0,107.5 493.1,105.5 501.3,107.7 509.5,107.4 517.6,106.3 525.8,107.1 534.0,107.7"><title>Apache Iggy, round 2, from 12:06:06 UTC</title></polyline>
<path class="window" d="M468.7 126.0H534.0V170.0H468.7z"/>
<path d="M436.0 170.0L534.0 170.0" class="axis"/>
<text x="431.0" y="174.0" class="tick end">0</text>
<path d="M436.0 159.0L534.0 159.0" class="grid"/>
<path d="M436.0 148.0L534.0 148.0" class="grid"/>
<path d="M436.0 137.0L534.0 137.0" class="grid"/>
<path d="M436.0 126.0L534.0 126.0" class="grid"/>
<text x="431.0" y="130.0" class="tick end">4,000</text>
<polyline class="line own more" points="436.0,157.7 444.2,156.6 452.3,155.5 460.5,154.4 468.7,153.3 476.8,151.3 485.0,151.2 493.2,151.1 501.3,151.0 509.5,151.0 517.7,151.1 525.8,151.1 534.0,151.2"><title>Deras, round 1, from 07:38:51 UTC</title></polyline>
<polyline class="line own more" points="436.0,157.7 444.2,156.6 452.3,155.5 460.5,154.4 468.7,153.2 476.8,151.2 485.0,151.2 493.1,151.2 501.3,150.8 509.5,151.0 517.6,150.8 525.8,150.9 534.0,150.8"><title>Deras, round 2, from 12:03:27 UTC</title></polyline>
<polyline class="line own" points="436.0,157.6 444.2,156.5 452.3,155.5 460.5,154.4 468.7,153.3 476.8,151.2 485.0,151.2 493.1,151.3 501.3,151.1 509.5,151.0 517.7,151.0 525.8,151.0 534.0,151.1"><title>Deras, round 3, from 13:07:23 UTC</title></polyline>
<path class="window" d="M468.7 186.0H534.0V230.0H468.7z"/>
<path d="M436.0 230.0L534.0 230.0" class="axis"/>
<text x="431.0" y="234.0" class="tick end">0</text>
<path d="M436.0 219.0L534.0 219.0" class="grid"/>
<path d="M436.0 208.0L534.0 208.0" class="grid"/>
<path d="M436.0 197.0L534.0 197.0" class="grid"/>
<path d="M436.0 186.0L534.0 186.0" class="grid"/>
<text x="431.0" y="190.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,215.2 444.2,214.1 452.3,210.5 460.5,209.3 468.7,208.2 476.8,200.9 485.0,193.8 493.1,189.6 501.3,189.3 509.5,189.0 517.6,189.0 525.8,189.0 534.0,189.0"><title>Redpanda, round 1, from 07:40:38 UTC</title></polyline>
<polyline class="line more" points="436.0,215.4 444.2,214.1 452.3,212.9 460.5,211.8 468.7,208.2 477.0,201.4 485.1,194.4 493.2,189.7 501.3,189.3 509.5,189.0 517.8,189.0 525.9,189.0 534.0,189.0"><title>Redpanda, round 2, from 12:05:14 UTC</title></polyline>
<polyline class="line" points="436.0,215.4 444.2,212.8 452.3,211.6 460.5,210.5 468.8,208.1 476.8,200.9 485.0,193.8 493.2,189.6 501.3,189.2 509.5,189.0 517.6,189.0 525.8,189.0 534.0,189.0"><title>Redpanda, round 3, from 13:31:17 UTC</title></polyline>
<path class="window" d="M468.7 246.0H534.0V290.0H468.7z"/>
<path d="M436.0 290.0L534.0 290.0" class="axis"/>
<text x="431.0" y="294.0" class="tick end">0</text>
<path d="M436.0 279.0L534.0 279.0" class="grid"/>
<path d="M436.0 268.0L534.0 268.0" class="grid"/>
<path d="M436.0 257.0L534.0 257.0" class="grid"/>
<path d="M436.0 246.0L534.0 246.0" class="grid"/>
<text x="431.0" y="250.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,279.3 444.2,279.3 452.3,279.3 460.5,279.3 468.7,279.3 476.8,277.4 485.0,277.4 493.2,277.4 501.3,277.5 509.5,277.5 517.6,277.5 525.8,277.5 534.0,277.5"><title>Apache Kafka, round 1, from 07:39:46 UTC</title></polyline>
<polyline class="line more" points="436.0,279.4 444.2,278.8 452.3,278.8 460.5,279.0 468.7,278.8 476.8,277.4 485.0,277.4 493.2,277.4 501.3,277.5 509.5,277.5 517.6,277.5 525.9,277.5 534.0,277.5"><title>Apache Kafka, round 2, from 12:04:22 UTC</title></polyline>
<polyline class="line" points="436.0,279.2 444.2,279.1 452.3,278.9 460.5,279.1 468.7,279.0 476.8,277.4 485.0,277.4 493.3,277.4 501.4,277.4 509.6,277.4 517.7,277.4 525.8,277.4 534.0,277.4"><title>Apache Kafka, round 3, from 13:08:17 UTC</title></polyline>
<path class="window" d="M468.7 306.0H534.0V350.0H468.7z"/>
<path d="M436.0 350.0L534.0 350.0" class="axis"/>
<text x="431.0" y="354.0" class="tick end">0</text>
<path d="M436.0 339.0L534.0 339.0" class="grid"/>
<path d="M436.0 328.0L534.0 328.0" class="grid"/>
<path d="M436.0 317.0L534.0 317.0" class="grid"/>
<path d="M436.0 306.0L534.0 306.0" class="grid"/>
<text x="431.0" y="310.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,348.7 444.2,348.7 452.3,348.7 460.5,348.7 468.7,348.7 476.8,348.3 485.0,348.4 493.1,348.4 501.3,348.3 509.5,348.4 517.6,348.4 525.8,348.4 534.0,348.2"><title>RabbitMQ Streams, round 1, from 07:44:06 UTC</title></polyline>
<polyline class="line more" points="436.0,348.7 444.2,348.7 452.3,348.7 460.5,348.7 468.7,348.7 476.8,348.3 485.0,348.3 493.2,348.3 501.3,348.3 509.5,348.3 517.6,348.4 525.8,348.4 534.0,348.4"><title>RabbitMQ Streams, round 2, from 12:08:40 UTC</title></polyline>
<polyline class="line" points="436.0,348.7 444.2,348.7 452.3,348.7 460.5,348.7 468.7,348.7 476.8,348.2 485.0,348.3 493.1,348.3 501.3,348.3 509.5,348.2 517.6,348.3 525.8,348.4 534.0,348.4"><title>RabbitMQ Streams, round 3, from 13:34:45 UTC</title></polyline>
<path class="window" d="M468.7 366.0H534.0V410.0H468.7z"/>
<path d="M436.0 410.0L534.0 410.0" class="axis"/>
<text x="431.0" y="414.0" class="tick end">0</text>
<path d="M436.0 399.0L534.0 399.0" class="grid"/>
<path d="M436.0 388.0L534.0 388.0" class="grid"/>
<path d="M436.0 377.0L534.0 377.0" class="grid"/>
<path d="M436.0 366.0L534.0 366.0" class="grid"/>
<text x="431.0" y="370.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,403.1 444.2,403.1 452.3,403.2 460.5,403.2 468.7,403.2 476.8,396.3 485.0,396.3 493.1,403.2 501.3,403.2 509.5,403.2 517.6,403.2 525.8,396.3 534.0,396.3"><title>Redis Streams, round 2, from 12:10:06 UTC</title></polyline>
<polyline class="line more" points="436.0,403.1 444.2,403.2 452.3,403.2 460.5,396.5 468.7,396.5 476.8,403.1 485.0,403.1 493.1,403.1 501.3,403.1 509.5,396.4 517.6,396.4 525.8,403.2 534.0,403.2"><title>Redis Streams, round 3, from 13:36:11 UTC</title></polyline>
<polyline class="line" points="436.0,403.1 444.2,403.1 452.3,403.1 460.5,403.1 468.7,396.3 476.8,403.2 485.0,403.2 493.1,403.2 501.3,403.2 509.5,396.3 517.6,396.3 525.8,403.2 534.0,403.2"><title>Redis Streams, round 1, from 07:45:34 UTC</title></polyline>
<path class="window" d="M468.7 426.0H534.0V470.0H468.7z"/>
<path d="M436.0 470.0L534.0 470.0" class="axis"/>
<text x="431.0" y="474.0" class="tick end">0</text>
<path d="M436.0 459.0L534.0 459.0" class="grid"/>
<path d="M436.0 448.0L534.0 448.0" class="grid"/>
<path d="M436.0 437.0L534.0 437.0" class="grid"/>
<path d="M436.0 426.0L534.0 426.0" class="grid"/>
<text x="431.0" y="430.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,439.8 444.2,439.7 452.3,439.7 460.5,439.7 468.7,439.7 476.8,439.7 485.0,439.6 493.1,439.6 501.3,439.6 509.5,439.5 517.6,439.6 525.8,439.6 534.0,439.6"><title>Apache RocketMQ, round 1, from 07:44:54 UTC</title></polyline>
<polyline class="line more" points="436.0,439.7 444.2,439.7 452.3,439.7 460.5,439.7 468.7,439.7 476.8,439.6 485.0,439.6 493.1,439.5 501.3,439.5 509.5,439.5 517.6,439.5 525.8,439.5 534.0,439.5"><title>Apache RocketMQ, round 2, from 12:09:28 UTC</title></polyline>
<polyline class="line" points="436.0,439.6 444.2,439.6 452.3,439.5 460.5,439.5 468.7,439.5 476.8,439.5 485.0,439.4 493.1,439.3 501.3,439.3 509.5,439.2 517.6,439.2 525.8,439.2 534.0,439.2"><title>Apache RocketMQ, round 3, from 13:35:32 UTC</title></polyline>
<path class="window" d="M468.7 486.0H534.0V530.0H468.7z"/>
<path d="M436.0 530.0L534.0 530.0" class="axis"/>
<text x="431.0" y="534.0" class="tick end">0</text>
<path d="M436.0 519.0L534.0 519.0" class="grid"/>
<path d="M436.0 508.0L534.0 508.0" class="grid"/>
<path d="M436.0 497.0L534.0 497.0" class="grid"/>
<path d="M436.0 486.0L534.0 486.0" class="grid"/>
<text x="431.0" y="490.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,496.2 444.2,496.2 452.3,496.2 460.5,496.2 468.7,496.1 476.8,495.2 485.0,495.1 493.1,495.0 501.3,494.9 509.5,494.7 517.6,494.6 525.8,494.6 534.0,494.5"><title>Apache Pulsar, round 1, from 07:43:08 UTC</title></polyline>
<polyline class="line more" points="436.0,496.1 444.2,496.1 452.3,496.1 460.5,496.1 468.7,496.1 476.8,495.9 485.0,495.8 493.1,495.6 501.3,495.3 509.5,495.1 517.6,495.4 525.8,495.2 534.0,495.2"><title>Apache Pulsar, round 2, from 12:07:43 UTC</title></polyline>
<polyline class="line" points="436.0,496.3 444.2,496.3 452.3,496.3 460.5,496.2 468.7,496.2 476.8,495.6 485.0,495.4 493.2,495.4 501.3,495.2 509.5,495.1 517.6,495.0 525.8,495.0 534.0,494.9"><title>Apache Pulsar, round 3, from 13:33:46 UTC</title></polyline>
<path class="window" d="M468.7 546.0H534.0V590.0H468.7z"/>
<path d="M436.0 590.0L534.0 590.0" class="axis"/>
<text x="431.0" y="594.0" class="tick end">0</text>
<path d="M436.0 579.0L534.0 579.0" class="grid"/>
<path d="M436.0 568.0L534.0 568.0" class="grid"/>
<path d="M436.0 557.0L534.0 557.0" class="grid"/>
<path d="M436.0 546.0L534.0 546.0" class="grid"/>
<text x="431.0" y="550.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,569.8 444.2,566.6 452.3,564.9 460.5,564.9 468.7,563.3 476.8,561.9 485.0,561.9 493.1,560.7 501.3,560.6 509.5,560.2 517.6,559.0 525.8,558.7 534.0,557.8"><title>NATS JetStream, round 1, from 07:42:22 UTC</title></polyline>
<polyline class="line more" points="436.0,570.2 444.2,565.6 452.3,565.6 460.5,565.6 468.7,562.0 476.8,562.0 485.0,562.0 493.1,561.6 501.3,561.6 509.5,561.4 517.6,559.5 525.8,559.4 534.0,559.4"><title>NATS JetStream, round 2, from 12:06:58 UTC</title></polyline>
<polyline class="line" points="436.0,569.2 444.2,567.7 452.3,567.5 460.5,562.8 468.7,562.1 476.8,562.0 485.0,561.5 493.1,561.2 501.3,561.0 509.5,558.4 517.6,558.4 525.8,557.9 534.0,557.7"><title>NATS JetStream, round 3, from 13:33:01 UTC</title></polyline>
<text x="436.0" y="606.0" class="tick">0 s</text>
<text x="534.0" y="606.0" class="tick end">12 s</text>
<text x="576.0" y="38.0" class="measure">Disk writes</text>
<text x="576.0" y="53.0" class="unit">MB/s</text>
<path class="window" d="M608.7 66.0H674.0V110.0H608.7z"/>
<path d="M576.0 110.0L674.0 110.0" class="axis"/>
<text x="571.0" y="114.0" class="tick end">0</text>
<path d="M576.0 95.3L674.0 95.3" class="grid"/>
<path d="M576.0 80.7L674.0 80.7" class="grid"/>
<path d="M576.0 66.0L674.0 66.0" class="grid"/>
<text x="571.0" y="70.0" class="tick end">1,500</text>
<polyline class="line more" points="576.0,105.6 584.2,105.6 592.3,105.5 600.5,105.5 608.7,105.0 616.8,91.1 625.0,73.9 633.2,79.9 641.3,81.1 649.5,81.6 657.6,80.9 665.8,81.3 674.0,81.6"><title>Apache Iggy, round 1, from 07:41:30 UTC</title></polyline>
<polyline class="line more" points="576.0,105.0 584.2,105.0 592.3,105.0 600.5,105.0 608.7,105.0 616.8,95.0 625.0,72.7 633.2,84.3 641.3,80.1 649.5,84.3 657.6,83.8 665.8,82.2 674.0,85.4"><title>Apache Iggy, round 3, from 13:32:09 UTC</title></polyline>
<polyline class="line" points="576.0,105.3 584.2,105.1 592.3,105.0 600.5,105.0 608.8,104.9 616.8,91.3 625.0,74.1 633.1,83.0 641.3,80.7 649.5,84.1 657.6,82.4 665.8,81.6 674.0,84.3"><title>Apache Iggy, round 2, from 12:06:06 UTC</title></polyline>
<path class="window" d="M608.7 126.0H674.0V170.0H608.7z"/>
<path d="M576.0 170.0L674.0 170.0" class="axis"/>
<text x="571.0" y="174.0" class="tick end">0</text>
<path d="M576.0 155.3L674.0 155.3" class="grid"/>
<path d="M576.0 140.7L674.0 140.7" class="grid"/>
<path d="M576.0 126.0L674.0 126.0" class="grid"/>
<text x="571.0" y="130.0" class="tick end">1,500</text>
<polyline class="line own more" points="576.0,166.9 584.2,166.9 592.3,166.9 600.5,166.9 608.7,166.9 616.8,135.8 625.0,135.5 633.2,138.4 641.3,136.5 649.5,137.6 657.7,140.9 665.8,141.1 674.0,140.6"><title>Deras, round 1, from 07:38:51 UTC</title></polyline>
<polyline class="line own more" points="576.0,166.9 584.2,166.9 592.3,166.9 600.5,166.9 608.7,166.9 616.8,147.1 625.0,145.0 633.1,145.0 641.3,147.6 649.5,145.3 657.6,147.1 665.8,161.4 674.0,158.9"><title>Deras, round 2, from 12:03:27 UTC</title></polyline>
<polyline class="line own" points="576.0,166.9 584.2,166.9 592.3,166.9 600.5,166.9 608.7,166.9 616.8,144.6 625.0,144.7 633.1,143.1 641.3,138.4 649.5,143.6 657.7,144.4 665.8,146.8 674.0,143.6"><title>Deras, round 3, from 13:07:23 UTC</title></polyline>
<path class="window" d="M608.7 186.0H674.0V230.0H608.7z"/>
<path d="M576.0 230.0L674.0 230.0" class="axis"/>
<text x="571.0" y="234.0" class="tick end">0</text>
<path d="M576.0 215.3L674.0 215.3" class="grid"/>
<path d="M576.0 200.7L674.0 200.7" class="grid"/>
<path d="M576.0 186.0L674.0 186.0" class="grid"/>
<text x="571.0" y="190.0" class="tick end">1,500</text>
<polyline class="line more" points="576.0,227.0 584.2,227.0 592.3,227.0 600.5,227.0 608.7,227.0 616.8,210.0 625.0,210.3 633.1,206.9 641.3,211.1 649.5,209.3 657.6,206.4 665.8,207.8 674.0,210.5"><title>Redpanda, round 1, from 07:40:38 UTC</title></polyline>
<polyline class="line more" points="576.0,227.0 584.2,227.0 592.3,227.0 600.5,227.0 608.7,227.0 617.0,211.5 625.1,210.7 633.2,208.2 641.3,211.0 649.5,210.8 657.8,210.5 665.9,210.5 674.0,212.4"><title>Redpanda, round 2, from 12:05:14 UTC</title></polyline>
<polyline class="line" points="576.0,227.0 584.2,227.0 592.3,227.0 600.5,227.0 608.8,226.9 616.8,209.8 625.0,210.5 633.2,208.7 641.3,209.5 649.5,208.0 657.6,208.9 665.8,208.0 674.0,209.7"><title>Redpanda, round 3, from 13:31:17 UTC</title></polyline>
<path class="window" d="M608.7 246.0H674.0V290.0H608.7z"/>
<path d="M576.0 290.0L674.0 290.0" class="axis"/>
<text x="571.0" y="294.0" class="tick end">0</text>
<path d="M576.0 275.3L674.0 275.3" class="grid"/>
<path d="M576.0 260.7L674.0 260.7" class="grid"/>
<path d="M576.0 246.0L674.0 246.0" class="grid"/>
<text x="571.0" y="250.0" class="tick end">1,500</text>
<polyline class="line more" points="576.0,287.0 584.2,287.0 592.3,287.0 600.5,287.0 608.7,287.0 616.8,270.8 625.0,270.5 633.2,269.7 641.3,268.9 649.5,265.0 657.6,264.8 665.8,265.0 674.0,265.5"><title>Apache Kafka, round 1, from 07:39:46 UTC</title></polyline>
<polyline class="line more" points="576.0,287.0 584.2,287.0 592.3,287.0 600.5,287.0 608.7,287.0 616.8,271.3 625.0,269.7 633.2,269.4 641.3,272.8 649.5,268.8 657.6,281.8 665.9,275.6 674.0,273.7"><title>Apache Kafka, round 2, from 12:04:22 UTC</title></polyline>
<polyline class="line" points="576.0,287.0 584.2,287.0 592.3,287.0 600.5,287.0 608.7,286.4 616.8,270.0 625.0,270.9 633.3,270.4 641.4,269.9 649.6,272.0 657.7,269.6 665.8,266.5 674.0,269.1"><title>Apache Kafka, round 3, from 13:08:17 UTC</title></polyline>
<path class="window" d="M608.7 306.0H674.0V350.0H608.7z"/>
<path d="M576.0 350.0L674.0 350.0" class="axis"/>
<text x="571.0" y="354.0" class="tick end">0</text>
<path d="M576.0 335.3L674.0 335.3" class="grid"/>
<path d="M576.0 320.7L674.0 320.7" class="grid"/>
<path d="M576.0 306.0L674.0 306.0" class="grid"/>
<text x="571.0" y="310.0" class="tick end">1,500</text>
<polyline class="line more" points="576.0,347.0 584.2,347.0 592.3,347.0 600.5,347.0 608.7,347.0 616.8,341.4 625.0,341.1 633.1,339.8 641.3,339.7 649.5,340.3 657.6,340.4 665.8,340.3 674.0,339.6"><title>RabbitMQ Streams, round 1, from 07:44:06 UTC</title></polyline>
<polyline class="line more" points="576.0,347.0 584.2,347.0 592.3,347.0 600.5,347.0 608.7,347.0 616.8,341.7 625.0,341.0 633.2,342.1 641.3,341.5 649.5,341.5 657.6,341.8 665.8,340.8 674.0,340.3"><title>RabbitMQ Streams, round 2, from 12:08:40 UTC</title></polyline>
<polyline class="line" points="576.0,347.0 584.2,347.0 592.3,347.0 600.5,347.0 608.7,347.0 616.8,341.3 625.0,341.3 633.1,340.0 641.3,340.4 649.5,341.4 657.6,341.4 665.8,341.6 674.0,339.9"><title>RabbitMQ Streams, round 3, from 13:34:45 UTC</title></polyline>
<path class="window" d="M608.7 366.0H674.0V410.0H608.7z"/>
<path d="M576.0 410.0L674.0 410.0" class="axis"/>
<text x="571.0" y="414.0" class="tick end">0</text>
<path d="M576.0 395.3L674.0 395.3" class="grid"/>
<path d="M576.0 380.7L674.0 380.7" class="grid"/>
<path d="M576.0 366.0L674.0 366.0" class="grid"/>
<text x="571.0" y="370.0" class="tick end">1,500</text>
<polyline class="line more" points="576.0,406.8 584.2,406.8 592.3,406.8 600.5,406.8 608.7,406.8 616.8,397.8 625.0,395.9 633.1,403.8 641.3,404.9 649.5,402.2 657.6,403.3 665.8,398.5 674.0,398.4"><title>Redis Streams, round 2, from 12:10:06 UTC</title></polyline>
<polyline class="line more" points="576.0,406.8 584.2,406.8 592.3,406.8 600.5,406.7 608.7,397.4 616.8,398.6 625.0,403.6 633.1,402.4 641.3,401.4 649.5,399.5 657.6,396.5 665.8,399.9 674.0,402.1"><title>Redis Streams, round 3, from 13:36:11 UTC</title></polyline>
<polyline class="line" points="576.0,406.8 584.2,406.8 592.3,406.8 600.5,406.8 608.7,400.0 616.8,395.1 625.0,402.5 633.1,403.2 641.3,403.1 649.5,399.6 657.6,396.6 665.8,400.9 674.0,403.4"><title>Redis Streams, round 1, from 07:45:34 UTC</title></polyline>
<path class="window" d="M608.7 426.0H674.0V470.0H608.7z"/>
<path d="M576.0 470.0L674.0 470.0" class="axis"/>
<text x="571.0" y="474.0" class="tick end">0</text>
<path d="M576.0 455.3L674.0 455.3" class="grid"/>
<path d="M576.0 440.7L674.0 440.7" class="grid"/>
<path d="M576.0 426.0L674.0 426.0" class="grid"/>
<text x="571.0" y="430.0" class="tick end">1,500</text>
<polyline class="line more" points="576.0,466.7 584.2,466.8 592.3,466.7 600.5,466.8 608.7,466.7 616.8,461.8 625.0,463.3 633.1,465.2 641.3,463.3 649.5,460.7 657.6,464.7 665.8,465.5 674.0,465.8"><title>Apache RocketMQ, round 1, from 07:44:54 UTC</title></polyline>
<polyline class="line more" points="576.0,466.8 584.2,466.7 592.3,466.7 600.5,466.7 608.7,466.7 616.8,463.2 625.0,462.3 633.1,464.5 641.3,462.3 649.5,466.5 657.6,467.2 665.8,466.2 674.0,462.2"><title>Apache RocketMQ, round 2, from 12:09:28 UTC</title></polyline>
<polyline class="line" points="576.0,466.7 584.2,466.7 592.3,466.7 600.5,466.7 608.7,466.7 616.8,464.2 625.0,464.9 633.1,460.9 641.3,464.2 649.5,464.1 657.6,463.1 665.8,464.1 674.0,465.7"><title>Apache RocketMQ, round 3, from 13:35:32 UTC</title></polyline>
<path class="window" d="M608.7 486.0H674.0V530.0H608.7z"/>
<path d="M576.0 530.0L674.0 530.0" class="axis"/>
<text x="571.0" y="534.0" class="tick end">0</text>
<path d="M576.0 515.3L674.0 515.3" class="grid"/>
<path d="M576.0 500.7L674.0 500.7" class="grid"/>
<path d="M576.0 486.0L674.0 486.0" class="grid"/>
<text x="571.0" y="490.0" class="tick end">1,500</text>
<polyline class="line more" points="576.0,519.2 584.2,527.0 592.3,527.0 600.5,519.2 608.7,527.0 616.8,516.6 625.0,525.1 633.1,517.2 641.3,517.2 649.5,524.8 657.6,517.3 665.8,517.3 674.0,524.8"><title>Apache Pulsar, round 1, from 07:43:08 UTC</title></polyline>
<polyline class="line more" points="576.0,519.2 584.2,527.0 592.3,527.0 600.5,519.1 608.7,527.0 616.8,518.2 625.0,526.5 633.1,517.7 641.3,525.4 649.5,517.7 657.6,525.6 665.8,518.0 674.0,525.5"><title>Apache Pulsar, round 2, from 12:07:43 UTC</title></polyline>
<polyline class="line" points="576.0,519.2 584.2,527.1 592.3,527.0 600.5,519.2 608.7,527.0 616.8,517.2 625.0,525.6 633.2,518.0 641.3,525.1 649.5,517.5 657.6,517.2 665.8,525.2 674.0,517.3"><title>Apache Pulsar, round 3, from 13:33:46 UTC</title></polyline>
<path class="window" d="M608.7 546.0H674.0V590.0H608.7z"/>
<path d="M576.0 590.0L674.0 590.0" class="axis"/>
<text x="571.0" y="594.0" class="tick end">0</text>
<path d="M576.0 575.3L674.0 575.3" class="grid"/>
<path d="M576.0 560.7L674.0 560.7" class="grid"/>
<path d="M576.0 546.0L674.0 546.0" class="grid"/>
<text x="571.0" y="550.0" class="tick end">1,500</text>
<polyline class="line more" points="576.0,586.9 584.2,587.0 592.3,587.0 600.5,587.0 608.7,587.0 616.8,586.3 625.0,585.8 633.1,586.3 641.3,586.0 649.5,586.0 657.6,586.3 665.8,586.1 674.0,586.0"><title>NATS JetStream, round 1, from 07:42:22 UTC</title></polyline>
<polyline class="line more" points="576.0,587.0 584.2,587.0 592.3,587.0 600.5,587.0 608.7,587.1 616.8,586.3 625.0,586.4 633.1,586.9 641.3,586.6 649.5,586.3 657.6,587.3 665.8,586.1 674.0,586.6"><title>NATS JetStream, round 2, from 12:06:58 UTC</title></polyline>
<polyline class="line" points="576.0,587.0 584.2,587.0 592.3,587.0 600.5,587.0 608.7,586.9 616.8,585.3 625.0,586.4 633.1,586.4 641.3,586.2 649.5,586.5 657.6,586.2 665.8,585.8 674.0,586.5"><title>NATS JetStream, round 3, from 13:33:01 UTC</title></polyline>
<text x="576.0" y="606.0" class="tick">0 s</text>
<text x="674.0" y="606.0" class="tick end">12 s</text>
<text x="716.0" y="38.0" class="measure">Load CPU</text>
<text x="716.0" y="53.0" class="unit">CPUs of 2</text>
<path class="window" d="M748.7 66.0H814.0V110.0H748.7z"/>
<path d="M716.0 110.0L814.0 110.0" class="axis"/>
<text x="711.0" y="114.0" class="tick end">0</text>
<path d="M716.0 88.0L814.0 88.0" class="grid"/>
<path d="M716.0 66.0L814.0 66.0" class="grid"/>
<text x="711.0" y="70.0" class="tick end">2</text>
<polyline class="line more" points="716.0,90.0 724.2,90.0 732.3,88.9 740.5,88.2 748.7,79.6 756.8,72.4 765.0,74.6 773.2,70.0 781.3,74.6 789.5,73.5 797.6,72.8 805.8,72.2 814.0,74.1"><title>Apache Iggy, round 1, from 07:41:30 UTC</title></polyline>
<polyline class="line more" points="716.0,79.0 724.2,79.6 732.3,79.6 740.5,79.6 748.7,79.4 756.8,74.6 765.0,75.6 773.2,75.1 781.3,73.7 789.5,74.1 797.6,75.0 805.8,69.7 814.0,74.4"><title>Apache Iggy, round 3, from 13:32:09 UTC</title></polyline>
<polyline class="line" points="716.0,85.8 724.2,77.7 732.3,80.1 740.5,79.9 748.8,78.3 756.8,73.0 765.0,73.1 773.1,69.7 781.3,70.0 789.5,71.9 797.6,71.3 805.8,69.5 814.0,73.3"><title>Apache Iggy, round 2, from 12:06:06 UTC</title></polyline>
<path class="window" d="M748.7 126.0H814.0V170.0H748.7z"/>
<path d="M716.0 170.0L814.0 170.0" class="axis"/>
<text x="711.0" y="174.0" class="tick end">0</text>
<path d="M716.0 148.0L814.0 148.0" class="grid"/>
<path d="M716.0 126.0L814.0 126.0" class="grid"/>
<text x="711.0" y="130.0" class="tick end">2</text>
<polyline class="line own more" points="716.0,163.0 724.2,163.2 732.3,163.6 740.5,163.2 748.7,163.2 756.8,130.7 765.0,129.7 773.2,132.6 781.3,130.0 789.5,133.5 797.7,136.2 805.8,134.6 814.0,134.1"><title>Deras, round 1, from 07:38:51 UTC</title></polyline>
<polyline class="line own more" points="716.0,159.9 724.2,161.2 732.3,160.3 740.5,160.5 748.7,159.7 756.8,135.5 765.0,133.3 773.1,135.2 781.3,133.8 789.5,132.3 797.6,133.7 805.8,155.3 814.0,150.9"><title>Deras, round 2, from 12:03:27 UTC</title></polyline>
<polyline class="line own" points="716.0,161.2 724.2,161.4 732.3,161.6 740.5,161.4 748.7,161.0 756.8,131.8 765.0,130.4 773.1,130.8 781.3,130.6 789.5,135.0 797.7,133.7 805.8,137.5 814.0,134.8"><title>Deras, round 3, from 13:07:23 UTC</title></polyline>
<path class="window" d="M748.7 186.0H814.0V230.0H748.7z"/>
<path d="M716.0 230.0L814.0 230.0" class="axis"/>
<text x="711.0" y="234.0" class="tick end">0</text>
<path d="M716.0 208.0L814.0 208.0" class="grid"/>
<path d="M716.0 186.0L814.0 186.0" class="grid"/>
<text x="711.0" y="190.0" class="tick end">2</text>
<polyline class="line more" points="716.0,213.7 724.2,215.9 732.3,214.6 740.5,216.1 748.7,217.7 756.8,188.1 765.0,187.8 773.1,188.5 781.3,188.0 789.5,189.7 797.6,187.6 805.8,188.2 814.0,187.9"><title>Redpanda, round 1, from 07:40:38 UTC</title></polyline>
<polyline class="line more" points="716.0,217.5 724.2,218.1 732.3,217.7 740.5,218.1 748.7,217.5 757.0,188.4 765.1,188.3 773.2,186.6 781.3,190.1 789.5,188.0 797.8,188.4 805.9,188.1 814.0,188.8"><title>Redpanda, round 2, from 12:05:14 UTC</title></polyline>
<polyline class="line" points="716.0,216.6 724.2,217.7 732.3,218.6 740.5,218.8 748.8,218.9 756.8,189.5 765.0,188.5 773.2,188.1 781.3,189.3 789.5,189.3 797.6,188.7 805.8,188.3 814.0,189.3"><title>Redpanda, round 3, from 13:31:17 UTC</title></polyline>
<path class="window" d="M748.7 246.0H814.0V290.0H748.7z"/>
<path d="M716.0 290.0L814.0 290.0" class="axis"/>
<text x="711.0" y="294.0" class="tick end">0</text>
<path d="M716.0 268.0L814.0 268.0" class="grid"/>
<path d="M716.0 246.0L814.0 246.0" class="grid"/>
<text x="711.0" y="250.0" class="tick end">2</text>
<polyline class="line more" points="716.0,278.1 724.2,277.5 732.3,278.1 740.5,278.3 748.7,277.7 756.8,246.5 765.0,246.5 773.2,246.0 781.3,246.0 789.5,246.7 797.6,246.3 805.8,246.0 814.0,246.2"><title>Apache Kafka, round 1, from 07:39:46 UTC</title></polyline>
<polyline class="line more" points="716.0,277.7 724.2,277.0 732.3,277.7 740.5,277.2 748.7,276.8 756.8,247.1 765.0,246.4 773.2,246.4 781.3,246.0 789.5,246.4 797.6,246.5 805.9,246.4 814.0,246.0"><title>Apache Kafka, round 2, from 12:04:22 UTC</title></polyline>
<polyline class="line" points="716.0,276.8 724.2,276.8 732.3,276.4 740.5,276.6 748.7,274.2 756.8,249.1 765.0,246.6 773.3,246.3 781.4,246.3 789.6,246.0 797.7,246.6 805.8,246.0 814.0,246.0"><title>Apache Kafka, round 3, from 13:08:17 UTC</title></polyline>
<path class="window" d="M748.7 306.0H814.0V350.0H748.7z"/>
<path d="M716.0 350.0L814.0 350.0" class="axis"/>
<text x="711.0" y="354.0" class="tick end">0</text>
<path d="M716.0 328.0L814.0 328.0" class="grid"/>
<path d="M716.0 306.0L814.0 306.0" class="grid"/>
<text x="711.0" y="310.0" class="tick end">2</text>
<polyline class="line more" points="716.0,328.4 724.2,328.7 732.3,328.7 740.5,328.4 748.7,328.9 756.8,313.7 765.0,309.7 773.1,308.0 781.3,310.2 789.5,311.1 797.6,310.6 805.8,308.4 814.0,308.4"><title>RabbitMQ Streams, round 1, from 07:44:06 UTC</title></polyline>
<polyline class="line more" points="716.0,326.0 724.2,326.7 732.3,326.0 740.5,327.1 748.7,327.3 756.8,312.0 765.0,308.8 773.2,313.5 781.3,310.8 789.5,312.2 797.6,314.6 805.8,310.4 814.0,307.9"><title>RabbitMQ Streams, round 2, from 12:08:40 UTC</title></polyline>
<polyline class="line" points="716.0,327.6 724.2,326.5 732.3,326.9 740.5,327.1 748.7,326.0 756.8,312.0 765.0,310.4 773.1,309.3 781.3,309.8 789.5,310.6 797.6,311.3 805.8,313.5 814.0,308.0"><title>RabbitMQ Streams, round 3, from 13:34:45 UTC</title></polyline>
<path class="window" d="M748.7 366.0H814.0V410.0H748.7z"/>
<path d="M716.0 410.0L814.0 410.0" class="axis"/>
<text x="711.0" y="414.0" class="tick end">0</text>
<path d="M716.0 388.0L814.0 388.0" class="grid"/>
<path d="M716.0 366.0L814.0 366.0" class="grid"/>
<text x="711.0" y="370.0" class="tick end">2</text>
<polyline class="line more" points="716.0,385.4 724.2,385.4 732.3,384.5 740.5,384.3 748.7,384.7 756.8,383.6 765.0,385.6 773.1,381.4 781.3,386.0 789.5,377.0 797.6,380.1 805.8,386.7 814.0,385.8"><title>Redis Streams, round 2, from 12:10:06 UTC</title></polyline>
<polyline class="line more" points="716.0,386.0 724.2,385.8 732.3,386.5 740.5,386.9 748.7,386.9 756.8,386.7 765.0,383.8 773.1,379.2 781.3,377.0 789.5,382.1 797.6,384.0 805.8,386.1 814.0,377.4"><title>Redis Streams, round 3, from 13:36:11 UTC</title></polyline>
<polyline class="line" points="716.0,384.9 724.2,384.9 732.3,385.1 740.5,385.4 748.7,385.8 756.8,387.3 765.0,380.3 773.1,382.3 781.3,381.6 789.5,386.2 797.6,388.7 805.8,384.9 814.0,382.9"><title>Redis Streams, round 1, from 07:45:34 UTC</title></polyline>
<path class="window" d="M748.7 426.0H814.0V470.0H748.7z"/>
<path d="M716.0 470.0L814.0 470.0" class="axis"/>
<text x="711.0" y="474.0" class="tick end">0</text>
<path d="M716.0 448.0L814.0 448.0" class="grid"/>
<path d="M716.0 426.0L814.0 426.0" class="grid"/>
<text x="711.0" y="430.0" class="tick end">2</text>
<polyline class="line more" points="716.0,458.1 724.2,458.8 732.3,457.9 740.5,458.1 748.7,459.2 756.8,460.5 765.0,461.4 773.1,462.5 781.3,461.2 789.5,458.1 797.6,462.1 805.8,462.3 814.0,462.5"><title>Apache RocketMQ, round 1, from 07:44:54 UTC</title></polyline>
<polyline class="line more" points="716.0,461.2 724.2,458.6 732.3,459.7 740.5,460.3 748.7,459.2 756.8,461.6 765.0,460.5 773.1,461.9 781.3,460.3 789.5,463.8 797.6,463.6 805.8,462.5 814.0,457.7"><title>Apache RocketMQ, round 2, from 12:09:28 UTC</title></polyline>
<polyline class="line" points="716.0,460.8 724.2,458.6 732.3,458.8 740.5,458.6 748.7,459.7 756.8,462.3 765.0,463.0 773.1,460.8 781.3,461.4 789.5,461.4 797.6,460.3 805.8,461.2 814.0,463.8"><title>Apache RocketMQ, round 3, from 13:35:32 UTC</title></polyline>
<path class="window" d="M748.7 486.0H814.0V530.0H748.7z"/>
<path d="M716.0 530.0L814.0 530.0" class="axis"/>
<text x="711.0" y="534.0" class="tick end">0</text>
<path d="M716.0 508.0L814.0 508.0" class="grid"/>
<path d="M716.0 486.0L814.0 486.0" class="grid"/>
<text x="711.0" y="490.0" class="tick end">2</text>
<polyline class="line more" points="716.0,503.6 724.2,503.6 732.3,503.4 740.5,502.7 748.7,503.2 756.8,487.3 765.0,487.8 773.1,487.7 781.3,488.4 789.5,487.3 797.6,487.1 805.8,486.7 814.0,487.3"><title>Apache Pulsar, round 1, from 07:43:08 UTC</title></polyline>
<polyline class="line more" points="716.0,500.5 724.2,500.1 732.3,500.8 740.5,499.2 748.7,499.7 756.8,487.5 765.0,487.3 773.1,487.5 781.3,487.3 789.5,487.1 797.6,487.3 805.8,487.3 814.0,487.3"><title>Apache Pulsar, round 2, from 12:07:43 UTC</title></polyline>
<polyline class="line" points="716.0,500.1 724.2,499.4 732.3,499.6 740.5,499.6 748.7,500.3 756.8,487.8 765.0,487.3 773.2,488.0 781.3,487.8 789.5,487.5 797.6,487.3 805.8,486.9 814.0,487.5"><title>Apache Pulsar, round 3, from 13:33:46 UTC</title></polyline>
<path class="window" d="M748.7 546.0H814.0V590.0H748.7z"/>
<path d="M716.0 590.0L814.0 590.0" class="axis"/>
<text x="711.0" y="594.0" class="tick end">0</text>
<path d="M716.0 568.0L814.0 568.0" class="grid"/>
<path d="M716.0 546.0L814.0 546.0" class="grid"/>
<text x="711.0" y="550.0" class="tick end">2</text>
<polyline class="line more" points="716.0,563.2 724.2,563.8 732.3,564.0 740.5,563.6 748.7,563.8 756.8,563.2 765.0,560.3 773.1,561.8 781.3,560.3 789.5,563.2 797.6,562.7 805.8,561.2 814.0,561.8"><title>NATS JetStream, round 1, from 07:42:22 UTC</title></polyline>
<polyline class="line more" points="716.0,562.7 724.2,563.4 732.3,563.6 740.5,562.5 748.7,562.7 756.8,560.5 765.0,557.4 773.1,561.6 781.3,559.4 789.5,560.3 797.6,562.1 805.8,558.7 814.0,561.8"><title>NATS JetStream, round 2, from 12:06:58 UTC</title></polyline>
<polyline class="line" points="716.0,563.8 724.2,563.6 732.3,563.6 740.5,564.0 748.7,565.1 756.8,560.8 765.0,562.9 773.1,562.7 781.3,561.8 789.5,562.3 797.6,560.7 805.8,559.2 814.0,561.2"><title>NATS JetStream, round 3, from 13:33:01 UTC</title></polyline>
<text x="716.0" y="606.0" class="tick">0 s</text>
<text x="814.0" y="606.0" class="tick end">12 s</text>
<text x="0.0" y="80.0" class="strip">Apache Iggy</text>
<text x="0.0" y="96.0" class="unit">07:41, 12:06, 13:32</text>
<text x="0.0" y="140.0" class="strip">Deras</text>
<text x="0.0" y="156.0" class="unit">07:38, 12:03, 13:07</text>
<text x="0.0" y="200.0" class="strip">Redpanda</text>
<text x="0.0" y="216.0" class="unit">07:40, 12:05, 13:31</text>
<text x="0.0" y="260.0" class="strip">Apache Kafka</text>
<text x="0.0" y="276.0" class="unit">07:39, 12:04, 13:08</text>
<text x="0.0" y="320.0" class="strip">RabbitMQ Streams</text>
<text x="0.0" y="336.0" class="unit">07:44, 12:08, 13:34</text>
<text x="0.0" y="380.0" class="strip">Redis Streams</text>
<text x="0.0" y="396.0" class="unit">07:45, 12:10, 13:36</text>
<text x="0.0" y="440.0" class="strip">Apache RocketMQ</text>
<text x="0.0" y="456.0" class="unit">07:44, 12:09, 13:35</text>
<text x="0.0" y="500.0" class="strip">Apache Pulsar</text>
<text x="0.0" y="516.0" class="unit">07:43, 12:07, 13:33</text>
<text x="0.0" y="560.0" class="strip">NATS JetStream</text>
<text x="0.0" y="576.0" class="unit">07:42, 12:06, 13:33</text>
</svg>
</div>
</figure>

Each line is a round, the middle one drawn strongly, and below each name is when its rounds began (UTC). The shaded part is what the tables measure; before it are the last 4 seconds of the warm-up.

<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 310" role="img" aria-label="Ack p99 at 10,000 messages a second">
<text x="0.0" y="16.0" class="title">Ack p99 at 10,000 messages a second</text>
<text x="136.0" y="52.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 38.0h9.7a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-9.7z"><title>NATS JetStream: 0.51 ms (runs from 0.48 ms to 0.55 ms)</title></path>
<path d="M159.9 47.0L161.6 47.0" class="range"/>
<path d="M159.9 43.0L159.9 51.0" class="range"/>
<path d="M161.6 43.0L161.6 51.0" class="range"/>
<text x="171.6" y="52.0" class="value">0.51 ms</text>
<text x="136.0" y="82.0" class="name">Redis Streams</text>
<path class="bar" d="M148 68.0h10.9a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-10.9z"><title>Redis Streams: 0.56 ms (runs from 0.46 ms to 0.80 ms)</title></path>
<path d="M159.4 77.0L167.8 77.0" class="range"/>
<path d="M159.4 73.0L159.4 81.0" class="range"/>
<path d="M167.8 73.0L167.8 81.0" class="range"/>
<text x="177.8" y="82.0" class="value">0.56 ms</text>
<text x="136.0" y="112.0" class="name">Redpanda</text>
<path class="bar" d="M148 98.0h45.9a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-45.9z"><title>Redpanda: 2.0 ms (runs from 0.88 ms to 3.2 ms)</title></path>
<path d="M169.8 107.0L227.8 107.0" class="range"/>
<path d="M169.8 103.0L169.8 111.0" class="range"/>
<path d="M227.8 103.0L227.8 111.0" class="range"/>
<text x="237.8" y="112.0" class="value">2.0 ms</text>
<text x="136.0" y="142.0" class="name own">Deras</text>
<path class="bar own" d="M148 128.0h57.2a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-57.2z"><title>Deras: 2.4 ms (runs from 1.8 ms to 5.9 ms)</title></path>
<path d="M192.0 137.0L295.6 137.0" class="range"/>
<path d="M192.0 133.0L192.0 141.0" class="range"/>
<path d="M295.6 133.0L295.6 141.0" class="range"/>
<text x="305.6" y="142.0" class="value">2.4 ms</text>
<text x="136.0" y="172.0" class="name">Apache Iggy</text>
<path class="bar" d="M148 158.0h76.1a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-76.1z"><title>Apache Iggy: 3.2 ms (runs from 2.4 ms to 3.2 ms)</title></path>
<path d="M207.4 167.0L227.8 167.0" class="range"/>
<path d="M207.4 163.0L207.4 171.0" class="range"/>
<path d="M227.8 163.0L227.8 171.0" class="range"/>
<text x="237.8" y="172.0" class="value">3.2 ms</text>
<text x="136.0" y="202.0" class="name">RabbitMQ Streams</text>
<path class="bar" d="M148 188.0h102.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-102.4z"><title>RabbitMQ Streams: 4.2 ms (runs from 3.8 ms to 5.0 ms)</title></path>
<path d="M242.5 197.0L272.8 197.0" class="range"/>
<path d="M242.5 193.0L242.5 201.0" class="range"/>
<path d="M272.8 193.0L272.8 201.0" class="range"/>
<text x="282.8" y="202.0" class="value">4.2 ms</text>
<text x="136.0" y="232.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 218.0h106.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-106.4z"><title>Apache Kafka: 4.4 ms (runs from 3.7 ms to 5.5 ms)</title></path>
<path d="M240.3 227.0L285.8 227.0" class="range"/>
<path d="M240.3 223.0L240.3 231.0" class="range"/>
<path d="M285.8 223.0L285.8 231.0" class="range"/>
<text x="295.8" y="232.0" class="value">4.4 ms</text>
<text x="136.0" y="262.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 248.0h189.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-189.0z"><title>Apache RocketMQ: 7.7 ms (runs from 4.3 ms to 10 ms)</title></path>
<path d="M254.1 257.0L405.3 257.0" class="range"/>
<path d="M254.1 253.0L254.1 261.0" class="range"/>
<path d="M405.3 253.0L405.3 261.0" class="range"/>
<text x="415.3" y="262.0" class="value">7.7 ms</text>
<text x="136.0" y="292.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 278.0h429.7a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-429.7z"><title>Apache Pulsar: 17 ms (runs from 17 ms to 19 ms)</title></path>
<path d="M570.9 287.0L630.0 287.0" class="range"/>
<path d="M570.9 283.0L570.9 291.0" class="range"/>
<path d="M630.0 283.0L630.0 291.0" class="range"/>
<text x="640.0" y="292.0" class="value">17 ms</text>
<path d="M148.0 32.0L148.0 302.0" class="axis"/>
</svg>
</div>
</figure>


<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 310" role="img" aria-label="CPUs the server uses at 10,000 messages a second">
<text x="0.0" y="16.0" class="title">CPUs the server uses at 10,000 messages a second</text>
<text x="136.0" y="52.0" class="name">Redis Streams</text>
<path class="bar" d="M148 38.0h109.1a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-109.1z"><title>Redis Streams: 0.44 (runs from 0.44 to 0.46)</title></path>
<path d="M258.9 47.0L263.6 47.0" class="range"/>
<path d="M258.9 43.0L258.9 51.0" class="range"/>
<path d="M263.6 43.0L263.6 51.0" class="range"/>
<text x="273.6" y="52.0" class="value">0.44</text>
<text x="136.0" y="82.0" class="name own">Deras</text>
<path class="bar own" d="M148 68.0h179.8a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-179.8z"><title>Deras: 0.73 (runs from 0.71 to 0.73)</title></path>
<path d="M326.1 77.0L332.0 77.0" class="range"/>
<path d="M326.1 73.0L326.1 81.0" class="range"/>
<path d="M332.0 73.0L332.0 81.0" class="range"/>
<text x="342.0" y="82.0" class="value">0.73</text>
<text x="136.0" y="112.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 98.0h213.1a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-213.1z"><title>Apache Pulsar: 0.86 (runs from 0.81 to 0.89)</title></path>
<path d="M352.5 107.0L373.1 107.0" class="range"/>
<path d="M352.5 103.0L352.5 111.0" class="range"/>
<path d="M373.1 103.0L373.1 111.0" class="range"/>
<text x="383.1" y="112.0" class="value">0.86</text>
<text x="136.0" y="142.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 128.0h264.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-264.5z"><title>NATS JetStream: 1.06 (runs from 1.03 to 1.06)</title></path>
<path d="M407.1 137.0L416.0 137.0" class="range"/>
<path d="M407.1 133.0L407.1 141.0" class="range"/>
<path d="M416.0 133.0L416.0 141.0" class="range"/>
<text x="426.0" y="142.0" class="value">1.06</text>
<text x="136.0" y="172.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 158.0h366.1a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-366.1z"><title>Apache Kafka: 1.46 (runs from 1.46 to 1.48)</title></path>
<path d="M516.8 167.0L520.0 167.0" class="range"/>
<path d="M516.8 163.0L516.8 171.0" class="range"/>
<path d="M520.0 163.0L520.0 171.0" class="range"/>
<text x="530.0" y="172.0" class="value">1.46</text>
<text x="136.0" y="202.0" class="name">Apache Iggy</text>
<path class="bar" d="M148 188.0h392.6a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-392.6z"><title>Apache Iggy: 1.57 (runs from 1.56 to 1.61)</title></path>
<path d="M541.0 197.0L553.4 197.0" class="range"/>
<path d="M541.0 193.0L541.0 201.0" class="range"/>
<path d="M553.4 193.0L553.4 201.0" class="range"/>
<text x="563.4" y="202.0" class="value">1.57</text>
<text x="136.0" y="232.0" class="name">Redpanda</text>
<path class="bar" d="M148 218.0h425.7a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-425.7z"><title>Redpanda: 1.70 (runs from 1.68 to 1.75)</title></path>
<path d="M571.5 227.0L589.2 227.0" class="range"/>
<path d="M571.5 223.0L571.5 231.0" class="range"/>
<path d="M589.2 223.0L589.2 231.0" class="range"/>
<text x="599.2" y="232.0" class="value">1.70</text>
<text x="136.0" y="262.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 248.0h447.6a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-447.6z"><title>Apache RocketMQ: 1.79 (runs from 1.72 to 1.84)</title></path>
<path d="M580.6 257.0L610.5 257.0" class="range"/>
<path d="M580.6 253.0L580.6 261.0" class="range"/>
<path d="M610.5 253.0L610.5 261.0" class="range"/>
<text x="620.5" y="262.0" class="value">1.79</text>
<text x="136.0" y="292.0" class="name">RabbitMQ Streams</text>
<path class="bar" d="M148 278.0h473.3a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-473.3z"><title>RabbitMQ Streams: 1.89 (runs from 1.88 to 1.91)</title></path>
<path d="M620.6 287.0L630.0 287.0" class="range"/>
<path d="M620.6 283.0L620.6 291.0" class="range"/>
<path d="M630.0 283.0L630.0 291.0" class="range"/>
<text x="640.0" y="292.0" class="value">1.89</text>
<path d="M148.0 32.0L148.0 302.0" class="axis"/>
</svg>
</div>
</figure>


<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 310" role="img" aria-label="Messages a second for each CPU the server used, at full speed">
<text x="0.0" y="16.0" class="title">Messages a second for each CPU the server used, at full speed</text>
<text x="136.0" y="52.0" class="name own">Deras</text>
<path class="bar own" d="M148 38.0h413.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-413.5z"><title>Deras: 571 thousand (runs from 509 thousand to 661 thousand)</title></path>
<path d="M519.0 47.0L630.0 47.0" class="range"/>
<path d="M519.0 43.0L519.0 51.0" class="range"/>
<path d="M630.0 43.0L630.0 51.0" class="range"/>
<text x="640.0" y="52.0" class="value">571 thousand</text>
<text x="136.0" y="82.0" class="name">Apache Iggy</text>
<path class="bar" d="M148 68.0h354.2a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-354.2z"><title>Apache Iggy: 490 thousand (runs from 481 thousand to 525 thousand)</title></path>
<path d="M498.8 77.0L530.6 77.0" class="range"/>
<path d="M498.8 73.0L498.8 81.0" class="range"/>
<path d="M530.6 73.0L530.6 81.0" class="range"/>
<text x="540.6" y="82.0" class="value">490 thousand</text>
<text x="136.0" y="112.0" class="name">Redpanda</text>
<path class="bar" d="M148 98.0h347.1a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-347.1z"><title>Redpanda: 480 thousand (runs from 471 thousand to 505 thousand)</title></path>
<path d="M491.6 107.0L516.4 107.0" class="range"/>
<path d="M491.6 103.0L491.6 111.0" class="range"/>
<path d="M516.4 103.0L516.4 111.0" class="range"/>
<text x="526.4" y="112.0" class="value">480 thousand</text>
<text x="136.0" y="142.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 128.0h314.9a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-314.9z"><title>Apache Kafka: 436 thousand (runs from 381 thousand to 561 thousand)</title></path>
<path d="M425.8 137.0L556.9 137.0" class="range"/>
<path d="M425.8 133.0L425.8 141.0" class="range"/>
<path d="M556.9 133.0L556.9 141.0" class="range"/>
<text x="566.9" y="142.0" class="value">436 thousand</text>
<text x="136.0" y="172.0" class="name">Redis Streams</text>
<path class="bar" d="M148 158.0h152.2a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-152.2z"><title>Redis Streams: 213 thousand (runs from 152 thousand to 235 thousand)</title></path>
<path d="M258.6 167.0L319.5 167.0" class="range"/>
<path d="M258.6 163.0L258.6 171.0" class="range"/>
<path d="M319.5 163.0L319.5 171.0" class="range"/>
<text x="329.5" y="172.0" class="value">213 thousand</text>
<text x="136.0" y="202.0" class="name">RabbitMQ Streams</text>
<path class="bar" d="M148 188.0h110.8a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-110.8z"><title>RabbitMQ Streams: 156 thousand (runs from 149 thousand to 168 thousand)</title></path>
<path d="M256.9 197.0L270.3 197.0" class="range"/>
<path d="M256.9 193.0L256.9 201.0" class="range"/>
<path d="M270.3 193.0L270.3 201.0" class="range"/>
<text x="280.3" y="202.0" class="value">156 thousand</text>
<text x="136.0" y="232.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 218.0h93.8a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-93.8z"><title>Apache Pulsar: 133 thousand (runs from 124 thousand to 152 thousand)</title></path>
<path d="M238.7 227.0L258.9 227.0" class="range"/>
<path d="M238.7 223.0L238.7 231.0" class="range"/>
<path d="M258.9 223.0L258.9 231.0" class="range"/>
<text x="268.9" y="232.0" class="value">133 thousand</text>
<text x="136.0" y="262.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 248.0h63.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-63.5z"><title>Apache RocketMQ: 91 thousand (runs from 86 thousand to 93 thousand)</title></path>
<path d="M210.4 257.0L215.7 257.0" class="range"/>
<path d="M210.4 253.0L210.4 261.0" class="range"/>
<path d="M215.7 253.0L215.7 261.0" class="range"/>
<text x="225.7" y="262.0" class="value">91 thousand</text>
<text x="136.0" y="292.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 278.0h53.7a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-53.7z"><title>NATS JetStream: 78 thousand (runs from 69 thousand to 78 thousand)</title></path>
<path d="M198.5 287.0L205.1 287.0" class="range"/>
<path d="M198.5 283.0L198.5 291.0" class="range"/>
<path d="M205.1 283.0L205.1 291.0" class="range"/>
<text x="215.1" y="292.0" class="value">78 thousand</text>
<path d="M148.0 32.0L148.0 302.0" class="axis"/>
</svg>
</div>
</figure>


<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 310" role="img" aria-label="Memory of the server at the end of a run at full speed">
<text x="0.0" y="16.0" class="title">Memory of the server at the end of a run at full speed</text>
<text x="136.0" y="52.0" class="name">RabbitMQ Streams</text>
<path class="bar" d="M148 38.0h16.1a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-16.1z"><title>RabbitMQ Streams: 148 MiB (runs from 147 MiB to 159 MiB)</title></path>
<path d="M167.0 47.0L168.6 47.0" class="range"/>
<path d="M167.0 43.0L167.0 51.0" class="range"/>
<path d="M168.6 43.0L168.6 51.0" class="range"/>
<text x="178.6" y="52.0" class="value">148 MiB</text>
<text x="136.0" y="82.0" class="name">Apache Iggy</text>
<path class="bar" d="M148 68.0h36.7a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-36.7z"><title>Apache Iggy: 307 MiB (runs from 212 MiB to 427 MiB)</title></path>
<path d="M175.4 77.0L203.2 77.0" class="range"/>
<path d="M175.4 73.0L175.4 81.0" class="range"/>
<path d="M203.2 73.0L203.2 81.0" class="range"/>
<text x="213.2" y="82.0" class="value">307 MiB</text>
<text x="136.0" y="112.0" class="name">Redis Streams</text>
<path class="bar" d="M148 98.0h77.2a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-77.2z"><title>Redis Streams: 620 MiB (runs from 614 MiB to 1,241 MiB)</title></path>
<path d="M227.4 107.0L308.5 107.0" class="range"/>
<path d="M227.4 103.0L227.4 111.0" class="range"/>
<path d="M308.5 103.0L308.5 111.0" class="range"/>
<text x="318.5" y="112.0" class="value">620 MiB</text>
<text x="136.0" y="142.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 128.0h144.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-144.0z"><title>Apache Kafka: 1,137 MiB (runs from 1,134 MiB to 1,148 MiB)</title></path>
<path d="M294.6 137.0L296.4 137.0" class="range"/>
<path d="M294.6 133.0L294.6 141.0" class="range"/>
<path d="M296.4 133.0L296.4 141.0" class="range"/>
<text x="306.4" y="142.0" class="value">1,137 MiB</text>
<text x="136.0" y="172.0" class="name own">Deras</text>
<path class="bar own" d="M148 158.0h219.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-219.0z"><title>Deras: 1,717 MiB (runs from 1,710 MiB to 1,742 MiB)</title></path>
<path d="M369.1 167.0L373.2 167.0" class="range"/>
<path d="M369.1 163.0L369.1 171.0" class="range"/>
<path d="M373.2 163.0L373.2 171.0" class="range"/>
<text x="383.2" y="172.0" class="value">1,717 MiB</text>
<text x="136.0" y="202.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 188.0h355.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-355.4z"><title>Apache RocketMQ: 2,772 MiB (runs from 2,766 MiB to 2,799 MiB)</title></path>
<path d="M505.6 197.0L509.9 197.0" class="range"/>
<path d="M505.6 193.0L505.6 201.0" class="range"/>
<path d="M509.9 193.0L509.9 201.0" class="range"/>
<text x="519.9" y="202.0" class="value">2,772 MiB</text>
<text x="136.0" y="232.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 218.0h376.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-376.0z"><title>NATS JetStream: 2,931 MiB (runs from 2,778 MiB to 2,938 MiB)</title></path>
<path d="M507.2 227.0L527.9 227.0" class="range"/>
<path d="M507.2 223.0L507.2 231.0" class="range"/>
<path d="M527.9 223.0L527.9 231.0" class="range"/>
<text x="537.9" y="232.0" class="value">2,931 MiB</text>
<text x="136.0" y="262.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 248.0h409.3a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-409.3z"><title>Apache Pulsar: 3,189 MiB (runs from 3,165 MiB to 3,227 MiB)</title></path>
<path d="M557.2 257.0L565.2 257.0" class="range"/>
<path d="M557.2 253.0L557.2 261.0" class="range"/>
<path d="M565.2 253.0L565.2 261.0" class="range"/>
<text x="575.2" y="262.0" class="value">3,189 MiB</text>
<text x="136.0" y="292.0" class="name">Redpanda</text>
<path class="bar" d="M148 278.0h478.6a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-478.6z"><title>Redpanda: 3,725 MiB (runs from 3,723 MiB to 3,728 MiB)</title></path>
<text x="640.0" y="292.0" class="value">3,725 MiB</text>
<path d="M148.0 32.0L148.0 302.0" class="axis"/>
</svg>
</div>
</figure>


At 10,000 messages a second, and the memory after the throughput run:

| System | Ack p50 | Ack p99 | Read p50 | Read p99 | CPUs | Memory |
| --- | --- | --- | --- | --- | --- | --- |
| Apache Iggy | 0.3 ms | 3.2 ms (2.4 to 3.2) | 0.3 ms | 3.7 ms (2.8 to 4.0) | 1.57 | 307 MiB |
| Deras | 0.3 ms | 2.4 ms (1.8 to 5.9) | 0.3 ms | 2.4 ms (1.8 to 5.9) | 0.73 | 1717 MiB |
| Redpanda | 0.5 ms | 2.0 ms (0.9 to 3.2) | 0.6 ms | 2.8 ms (1.2 to 4.5) | 1.70 | 3725 MiB |
| Apache Kafka | 0.3 ms | 4.4 ms (3.7 to 5.5) | 0.3 ms | 4.8 ms (4.0 to 5.8) | 1.46 | 1137 MiB |
| RabbitMQ Streams | 0.5 ms | 4.2 ms (3.8 to 5.0) | 0.7 ms | 5.3 ms (4.9 to 6.2) | 1.89 | 148 MiB |
| Redis Streams | 0.2 ms | 0.6 ms (0.5 to 0.8) | 0.2 ms | 0.6 ms (0.5 to 0.8) | 0.44 | 620 MiB |
| Apache RocketMQ | 0.4 ms | 7.7 ms (4.3 to 10) | 1.3 ms | 9.9 ms (5.5 to 12) | 1.79 | 2772 MiB |
| Apache Pulsar | 10 ms | 17 ms (17 to 19) | 16 ms | 25 ms (24 to 26) | 0.86 | 3189 MiB |
| NATS JetStream | 0.2 ms | 0.5 ms | 0.2 ms | 0.7 ms (0.6 to 0.7) | 1.06 | 2931 MiB |

### When more and more comes in

One server after the other gets 10,000 messages a second, then more every 10 seconds, whether it keeps up or not. Latency counts from when a message was due, so a server that stalls cannot hide it. A line ends before the first rate that was too much: less than 99% acknowledged, or consumers more than a second behind.

<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 676" role="img" aria-label="Ack p99 as the rate rises, each system beside Deras">
<text x="0.0" y="16.0" class="title">Ack p99 as the rate rises, each system beside Deras</text>
<text x="0.0" y="34.0" class="unit">Milliseconds over messages of 1 KiB a second. Deras is blue and the other orange, whose first rate that was too much is dotted</text>
<text x="46.0" y="62.0" class="strip">Apache Kafka</text>
<path d="M46.0 220.0L270.0 220.0" class="axis"/>
<text x="41.0" y="224.0" class="tick end">0.1</text>
<path d="M46.0 182.5L270.0 182.5" class="grid"/>
<text x="41.0" y="186.5" class="tick end">1</text>
<path d="M46.0 145.0L270.0 145.0" class="grid"/>
<text x="41.0" y="149.0" class="tick end">10</text>
<path d="M46.0 107.5L270.0 107.5" class="grid"/>
<text x="41.0" y="111.5" class="tick end">100</text>
<path d="M46.0 70.0L270.0 70.0" class="grid"/>
<text x="41.0" y="74.0" class="tick end">1,000</text>
<text x="46.0" y="236.0" class="tick center">10k</text>
<text x="185.8" y="236.0" class="tick center">100k</text>
<text x="252.5" y="236.0" class="tick center">300k</text>
<polyline class="line rival" points="46.0,160.5 101.6,142.8 143.7,141.4 185.8,135.3 210.4,133.4 227.9,131.5 252.5,129.0 270.0,125.4"><title>Apache Kafka</title></polyline>
<circle class="line rival" cx="46.0" cy="160.5" r="3"/>
<circle class="line rival" cx="101.6" cy="142.8" r="3"/>
<circle class="line rival" cx="143.7" cy="141.4" r="3"/>
<circle class="line rival" cx="185.8" cy="135.3" r="3"/>
<circle class="line rival" cx="210.4" cy="133.4" r="3"/>
<circle class="line rival" cx="227.9" cy="131.5" r="3"/>
<circle class="line rival" cx="252.5" cy="129.0" r="3"/>
<circle class="line rival" cx="270.0" cy="125.4" r="3"/>
<polyline class="line own" points="46.0,185.9 101.6,172.5 143.7,144.6 185.8,169.1 210.4,132.7 227.9,167.3 252.5,161.4 270.0,118.5"><title>Deras</title></polyline>
<circle class="line own" cx="46.0" cy="185.9" r="3"/>
<circle class="line own" cx="101.6" cy="172.5" r="3"/>
<circle class="line own" cx="143.7" cy="144.6" r="3"/>
<circle class="line own" cx="185.8" cy="169.1" r="3"/>
<circle class="line own" cx="210.4" cy="132.7" r="3"/>
<circle class="line own" cx="227.9" cy="167.3" r="3"/>
<circle class="line own" cx="252.5" cy="161.4" r="3"/>
<circle class="line own" cx="270.0" cy="118.5" r="3"/>
<text x="318.0" y="62.0" class="strip">Redpanda</text>
<path d="M318.0 220.0L542.0 220.0" class="axis"/>
<text x="313.0" y="224.0" class="tick end">0.1</text>
<path d="M318.0 182.5L542.0 182.5" class="grid"/>
<text x="313.0" y="186.5" class="tick end">1</text>
<path d="M318.0 145.0L542.0 145.0" class="grid"/>
<text x="313.0" y="149.0" class="tick end">10</text>
<path d="M318.0 107.5L542.0 107.5" class="grid"/>
<text x="313.0" y="111.5" class="tick end">100</text>
<path d="M318.0 70.0L542.0 70.0" class="grid"/>
<text x="313.0" y="74.0" class="tick end">1,000</text>
<text x="318.0" y="236.0" class="tick center">10k</text>
<text x="457.8" y="236.0" class="tick center">100k</text>
<text x="524.5" y="236.0" class="tick center">300k</text>
<polyline class="line rival" points="318.0,181.9 373.6,168.1 415.7,154.2 457.8,142.8 482.4,133.6 499.9,132.7 524.5,128.9 542.0,115.3"><title>Redpanda</title></polyline>
<circle class="line rival" cx="318.0" cy="181.9" r="3"/>
<circle class="line rival" cx="373.6" cy="168.1" r="3"/>
<circle class="line rival" cx="415.7" cy="154.2" r="3"/>
<circle class="line rival" cx="457.8" cy="142.8" r="3"/>
<circle class="line rival" cx="482.4" cy="133.6" r="3"/>
<circle class="line rival" cx="499.9" cy="132.7" r="3"/>
<circle class="line rival" cx="524.5" cy="128.9" r="3"/>
<circle class="line rival" cx="542.0" cy="115.3" r="3"/>
<polyline class="line own" points="318.0,185.9 373.6,172.5 415.7,144.6 457.8,169.1 482.4,132.7 499.9,167.3 524.5,161.4 542.0,118.5"><title>Deras</title></polyline>
<circle class="line own" cx="318.0" cy="185.9" r="3"/>
<circle class="line own" cx="373.6" cy="172.5" r="3"/>
<circle class="line own" cx="415.7" cy="144.6" r="3"/>
<circle class="line own" cx="457.8" cy="169.1" r="3"/>
<circle class="line own" cx="482.4" cy="132.7" r="3"/>
<circle class="line own" cx="499.9" cy="167.3" r="3"/>
<circle class="line own" cx="524.5" cy="161.4" r="3"/>
<circle class="line own" cx="542.0" cy="118.5" r="3"/>
<text x="590.0" y="62.0" class="strip">Apache Iggy</text>
<path d="M590.0 220.0L814.0 220.0" class="axis"/>
<text x="585.0" y="224.0" class="tick end">0.1</text>
<path d="M590.0 182.5L814.0 182.5" class="grid"/>
<text x="585.0" y="186.5" class="tick end">1</text>
<path d="M590.0 145.0L814.0 145.0" class="grid"/>
<text x="585.0" y="149.0" class="tick end">10</text>
<path d="M590.0 107.5L814.0 107.5" class="grid"/>
<text x="585.0" y="111.5" class="tick end">100</text>
<path d="M590.0 70.0L814.0 70.0" class="grid"/>
<text x="585.0" y="74.0" class="tick end">1,000</text>
<text x="590.0" y="236.0" class="tick center">10k</text>
<text x="729.8" y="236.0" class="tick center">100k</text>
<text x="796.5" y="236.0" class="tick center">300k</text>
<polyline class="line rival" points="590.0,162.0 645.6,149.2 687.7,102.0 729.8,165.7 754.4,162.6 771.9,161.0 796.5,143.2 814.0,94.4"><title>Apache Iggy</title></polyline>
<circle class="line rival" cx="590.0" cy="162.0" r="3"/>
<circle class="line rival" cx="645.6" cy="149.2" r="3"/>
<circle class="line rival" cx="687.7" cy="102.0" r="3"/>
<circle class="line rival" cx="729.8" cy="165.7" r="3"/>
<circle class="line rival" cx="754.4" cy="162.6" r="3"/>
<circle class="line rival" cx="771.9" cy="161.0" r="3"/>
<circle class="line rival" cx="796.5" cy="143.2" r="3"/>
<circle class="line rival" cx="814.0" cy="94.4" r="3"/>
<polyline class="line own" points="590.0,185.9 645.6,172.5 687.7,144.6 729.8,169.1 754.4,132.7 771.9,167.3 796.5,161.4 814.0,118.5"><title>Deras</title></polyline>
<circle class="line own" cx="590.0" cy="185.9" r="3"/>
<circle class="line own" cx="645.6" cy="172.5" r="3"/>
<circle class="line own" cx="687.7" cy="144.6" r="3"/>
<circle class="line own" cx="729.8" cy="169.1" r="3"/>
<circle class="line own" cx="754.4" cy="132.7" r="3"/>
<circle class="line own" cx="771.9" cy="167.3" r="3"/>
<circle class="line own" cx="796.5" cy="161.4" r="3"/>
<circle class="line own" cx="814.0" cy="118.5" r="3"/>
<text x="46.0" y="270.0" class="strip">NATS JetStream</text>
<path d="M46.0 428.0L270.0 428.0" class="axis"/>
<text x="41.0" y="432.0" class="tick end">0.1</text>
<path d="M46.0 390.5L270.0 390.5" class="grid"/>
<text x="41.0" y="394.5" class="tick end">1</text>
<path d="M46.0 353.0L270.0 353.0" class="grid"/>
<text x="41.0" y="357.0" class="tick end">10</text>
<path d="M46.0 315.5L270.0 315.5" class="grid"/>
<text x="41.0" y="319.5" class="tick end">100</text>
<path d="M46.0 278.0L270.0 278.0" class="grid"/>
<text x="41.0" y="282.0" class="tick end">1,000</text>
<text x="46.0" y="444.0" class="tick center">10k</text>
<text x="185.8" y="444.0" class="tick center">100k</text>
<text x="252.5" y="444.0" class="tick center">300k</text>
<path d="M210.4 278.0L210.4 428.0" class="limit"/>
<polyline class="line rival" points="46.0,402.6 101.6,373.9 143.7,371.2 185.8,339.0"><title>NATS JetStream</title></polyline>
<circle class="line rival" cx="46.0" cy="402.6" r="3"/>
<circle class="line rival" cx="101.6" cy="373.9" r="3"/>
<circle class="line rival" cx="143.7" cy="371.2" r="3"/>
<circle class="line rival" cx="185.8" cy="339.0" r="3"/>
<polyline class="line own" points="46.0,393.9 101.6,380.5 143.7,352.6 185.8,377.1 210.4,340.7 227.9,375.3 252.5,369.4 270.0,326.5"><title>Deras</title></polyline>
<circle class="line own" cx="46.0" cy="393.9" r="3"/>
<circle class="line own" cx="101.6" cy="380.5" r="3"/>
<circle class="line own" cx="143.7" cy="352.6" r="3"/>
<circle class="line own" cx="185.8" cy="377.1" r="3"/>
<circle class="line own" cx="210.4" cy="340.7" r="3"/>
<circle class="line own" cx="227.9" cy="375.3" r="3"/>
<circle class="line own" cx="252.5" cy="369.4" r="3"/>
<circle class="line own" cx="270.0" cy="326.5" r="3"/>
<text x="318.0" y="270.0" class="strip">Apache Pulsar</text>
<path d="M318.0 428.0L542.0 428.0" class="axis"/>
<text x="313.0" y="432.0" class="tick end">0.1</text>
<path d="M318.0 390.5L542.0 390.5" class="grid"/>
<text x="313.0" y="394.5" class="tick end">1</text>
<path d="M318.0 353.0L542.0 353.0" class="grid"/>
<text x="313.0" y="357.0" class="tick end">10</text>
<path d="M318.0 315.5L542.0 315.5" class="grid"/>
<text x="313.0" y="319.5" class="tick end">100</text>
<path d="M318.0 278.0L542.0 278.0" class="grid"/>
<text x="313.0" y="282.0" class="tick end">1,000</text>
<text x="318.0" y="444.0" class="tick center">10k</text>
<text x="457.8" y="444.0" class="tick center">100k</text>
<text x="524.5" y="444.0" class="tick center">300k</text>
<path d="M499.9 278.0L499.9 428.0" class="limit"/>
<polyline class="line rival" points="318.0,344.7 373.6,347.0 415.7,341.5 457.8,338.8 482.4,317.4"><title>Apache Pulsar</title></polyline>
<circle class="line rival" cx="318.0" cy="344.7" r="3"/>
<circle class="line rival" cx="373.6" cy="347.0" r="3"/>
<circle class="line rival" cx="415.7" cy="341.5" r="3"/>
<circle class="line rival" cx="457.8" cy="338.8" r="3"/>
<circle class="line rival" cx="482.4" cy="317.4" r="3"/>
<polyline class="line own" points="318.0,393.9 373.6,380.5 415.7,352.6 457.8,377.1 482.4,340.7 499.9,375.3 524.5,369.4 542.0,326.5"><title>Deras</title></polyline>
<circle class="line own" cx="318.0" cy="393.9" r="3"/>
<circle class="line own" cx="373.6" cy="380.5" r="3"/>
<circle class="line own" cx="415.7" cy="352.6" r="3"/>
<circle class="line own" cx="457.8" cy="377.1" r="3"/>
<circle class="line own" cx="482.4" cy="340.7" r="3"/>
<circle class="line own" cx="499.9" cy="375.3" r="3"/>
<circle class="line own" cx="524.5" cy="369.4" r="3"/>
<circle class="line own" cx="542.0" cy="326.5" r="3"/>
<text x="590.0" y="270.0" class="strip">RabbitMQ Streams</text>
<path d="M590.0 428.0L814.0 428.0" class="axis"/>
<text x="585.0" y="432.0" class="tick end">0.1</text>
<path d="M590.0 390.5L814.0 390.5" class="grid"/>
<text x="585.0" y="394.5" class="tick end">1</text>
<path d="M590.0 353.0L814.0 353.0" class="grid"/>
<text x="585.0" y="357.0" class="tick end">10</text>
<path d="M590.0 315.5L814.0 315.5" class="grid"/>
<text x="585.0" y="319.5" class="tick end">100</text>
<path d="M590.0 278.0L814.0 278.0" class="grid"/>
<text x="585.0" y="282.0" class="tick end">1,000</text>
<text x="590.0" y="444.0" class="tick center">10k</text>
<text x="729.8" y="444.0" class="tick center">100k</text>
<text x="796.5" y="444.0" class="tick center">300k</text>
<path d="M814.0 278.0L814.0 428.0" class="limit"/>
<polyline class="line rival" points="590.0,364.8 645.6,360.6 687.7,361.0 729.8,356.7 754.4,355.8 771.9,352.4 796.5,340.7"><title>RabbitMQ Streams</title></polyline>
<circle class="line rival" cx="590.0" cy="364.8" r="3"/>
<circle class="line rival" cx="645.6" cy="360.6" r="3"/>
<circle class="line rival" cx="687.7" cy="361.0" r="3"/>
<circle class="line rival" cx="729.8" cy="356.7" r="3"/>
<circle class="line rival" cx="754.4" cy="355.8" r="3"/>
<circle class="line rival" cx="771.9" cy="352.4" r="3"/>
<circle class="line rival" cx="796.5" cy="340.7" r="3"/>
<polyline class="line own" points="590.0,393.9 645.6,380.5 687.7,352.6 729.8,377.1 754.4,340.7 771.9,375.3 796.5,369.4 814.0,326.5"><title>Deras</title></polyline>
<circle class="line own" cx="590.0" cy="393.9" r="3"/>
<circle class="line own" cx="645.6" cy="380.5" r="3"/>
<circle class="line own" cx="687.7" cy="352.6" r="3"/>
<circle class="line own" cx="729.8" cy="377.1" r="3"/>
<circle class="line own" cx="754.4" cy="340.7" r="3"/>
<circle class="line own" cx="771.9" cy="375.3" r="3"/>
<circle class="line own" cx="796.5" cy="369.4" r="3"/>
<circle class="line own" cx="814.0" cy="326.5" r="3"/>
<text x="46.0" y="478.0" class="strip">Apache RocketMQ</text>
<path d="M46.0 636.0L270.0 636.0" class="axis"/>
<text x="41.0" y="640.0" class="tick end">0.1</text>
<path d="M46.0 598.5L270.0 598.5" class="grid"/>
<text x="41.0" y="602.5" class="tick end">1</text>
<path d="M46.0 561.0L270.0 561.0" class="grid"/>
<text x="41.0" y="565.0" class="tick end">10</text>
<path d="M46.0 523.5L270.0 523.5" class="grid"/>
<text x="41.0" y="527.5" class="tick end">100</text>
<path d="M46.0 486.0L270.0 486.0" class="grid"/>
<text x="41.0" y="490.0" class="tick end">1,000</text>
<text x="46.0" y="652.0" class="tick center">10k</text>
<text x="185.8" y="652.0" class="tick center">100k</text>
<text x="252.5" y="652.0" class="tick center">300k</text>
<path d="M210.4 486.0L210.4 636.0" class="limit"/>
<polyline class="line rival" points="46.0,579.4 101.6,545.7 143.7,548.7 185.8,528.3"><title>Apache RocketMQ</title></polyline>
<circle class="line rival" cx="46.0" cy="579.4" r="3"/>
<circle class="line rival" cx="101.6" cy="545.7" r="3"/>
<circle class="line rival" cx="143.7" cy="548.7" r="3"/>
<circle class="line rival" cx="185.8" cy="528.3" r="3"/>
<polyline class="line own" points="46.0,601.9 101.6,588.5 143.7,560.6 185.8,585.1 210.4,548.7 227.9,583.3 252.5,577.4 270.0,534.5"><title>Deras</title></polyline>
<circle class="line own" cx="46.0" cy="601.9" r="3"/>
<circle class="line own" cx="101.6" cy="588.5" r="3"/>
<circle class="line own" cx="143.7" cy="560.6" r="3"/>
<circle class="line own" cx="185.8" cy="585.1" r="3"/>
<circle class="line own" cx="210.4" cy="548.7" r="3"/>
<circle class="line own" cx="227.9" cy="583.3" r="3"/>
<circle class="line own" cx="252.5" cy="577.4" r="3"/>
<circle class="line own" cx="270.0" cy="534.5" r="3"/>
<text x="318.0" y="478.0" class="strip">Redis Streams</text>
<path d="M318.0 636.0L542.0 636.0" class="axis"/>
<text x="313.0" y="640.0" class="tick end">0.1</text>
<path d="M318.0 598.5L542.0 598.5" class="grid"/>
<text x="313.0" y="602.5" class="tick end">1</text>
<path d="M318.0 561.0L542.0 561.0" class="grid"/>
<text x="313.0" y="565.0" class="tick end">10</text>
<path d="M318.0 523.5L542.0 523.5" class="grid"/>
<text x="313.0" y="527.5" class="tick end">100</text>
<path d="M318.0 486.0L542.0 486.0" class="grid"/>
<text x="313.0" y="490.0" class="tick end">1,000</text>
<text x="318.0" y="652.0" class="tick center">10k</text>
<text x="457.8" y="652.0" class="tick center">100k</text>
<text x="524.5" y="652.0" class="tick center">300k</text>
<path d="M524.5 486.0L524.5 636.0" class="limit"/>
<polyline class="line rival" points="318.0,597.0 373.6,547.1 415.7,587.6 457.8,541.5 482.4,513.1 499.9,496.5"><title>Redis Streams</title></polyline>
<circle class="line rival" cx="318.0" cy="597.0" r="3"/>
<circle class="line rival" cx="373.6" cy="547.1" r="3"/>
<circle class="line rival" cx="415.7" cy="587.6" r="3"/>
<circle class="line rival" cx="457.8" cy="541.5" r="3"/>
<circle class="line rival" cx="482.4" cy="513.1" r="3"/>
<circle class="line rival" cx="499.9" cy="496.5" r="3"/>
<polyline class="line own" points="318.0,601.9 373.6,588.5 415.7,560.6 457.8,585.1 482.4,548.7 499.9,583.3 524.5,577.4 542.0,534.5"><title>Deras</title></polyline>
<circle class="line own" cx="318.0" cy="601.9" r="3"/>
<circle class="line own" cx="373.6" cy="588.5" r="3"/>
<circle class="line own" cx="415.7" cy="560.6" r="3"/>
<circle class="line own" cx="457.8" cy="585.1" r="3"/>
<circle class="line own" cx="482.4" cy="548.7" r="3"/>
<circle class="line own" cx="499.9" cy="583.3" r="3"/>
<circle class="line own" cx="524.5" cy="577.4" r="3"/>
<circle class="line own" cx="542.0" cy="534.5" r="3"/>
</svg>
</div>
</figure>


### Catching up with a backlog

Producers send up to 2 million messages of 1 KiB, or as many as they can in a minute, before the first consumer connects. Then the consumers come, while producers go on at a steady pace. All of it fits into memory, so this is not about reading from the disk.

<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 310" role="img" aria-label="Messages of a backlog read in a second">
<text x="0.0" y="16.0" class="title">Messages of a backlog read in a second</text>
<text x="136.0" y="52.0" class="name own">Deras</text>
<path class="bar own" d="M148 38.0h479.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-479.0z"><title>Deras: 2307 thousand/s (runs from 2307 thousand/s to 2307 thousand/s)</title></path>
<text x="640.0" y="52.0" class="value">2307 thousand/s</text>
<text x="136.0" y="82.0" class="name">Redpanda</text>
<path class="bar" d="M148 68.0h329.3a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-329.3z"><title>Redpanda: 1590 thousand/s (runs from 1590 thousand/s to 1590 thousand/s)</title></path>
<text x="490.3" y="82.0" class="value">1590 thousand/s</text>
<text x="136.0" y="112.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 98.0h261.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-261.0z"><title>Apache Kafka: 1263 thousand/s (runs from 1263 thousand/s to 1263 thousand/s)</title></path>
<text x="422.0" y="112.0" class="value">1263 thousand/s</text>
<text x="136.0" y="142.0" class="name">Apache Iggy</text>
<path class="bar" d="M148 128.0h255.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-255.5z"><title>Apache Iggy: 1238 thousand/s (runs from 1238 thousand/s to 1238 thousand/s)</title></path>
<text x="416.5" y="142.0" class="value">1238 thousand/s</text>
<text x="136.0" y="172.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 158.0h97.1a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-97.1z"><title>NATS JetStream: 479 thousand/s (runs from 479 thousand/s to 479 thousand/s)</title></path>
<text x="258.1" y="172.0" class="value">479 thousand/s</text>
<text x="136.0" y="202.0" class="name">Redis Streams</text>
<path class="bar" d="M148 188.0h91.9a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-91.9z"><title>Redis Streams: 454 thousand/s (runs from 454 thousand/s to 454 thousand/s)</title></path>
<text x="252.9" y="202.0" class="value">454 thousand/s</text>
<text x="136.0" y="232.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 218.0h81.8a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-81.8z"><title>Apache RocketMQ: 406 thousand/s (runs from 406 thousand/s to 406 thousand/s)</title></path>
<text x="242.8" y="232.0" class="value">406 thousand/s</text>
<text x="136.0" y="262.0" class="name">RabbitMQ Streams</text>
<path class="bar" d="M148 248.0h37.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-37.0z"><title>RabbitMQ Streams: 191 thousand/s (runs from 191 thousand/s to 191 thousand/s)</title></path>
<text x="198.0" y="262.0" class="value">191 thousand/s</text>
<text x="136.0" y="292.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 278.0h33.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-33.4z"><title>Apache Pulsar: 174 thousand/s (runs from 174 thousand/s to 174 thousand/s)</title></path>
<text x="194.4" y="292.0" class="value">174 thousand/s</text>
<path d="M148.0 32.0L148.0 302.0" class="axis"/>
</svg>
</div>
</figure>

| System | Waiting | Caught up after | Ack p99 before | Ack p99 meanwhile |
| --- | --- | --- | --- | --- |
| Deras | 2.05 million | 0.9 s | 22 ms | 31 ms |
| Apache Kafka | 2.05 million | 1.6 s | 12 ms | 18 ms |
| Redpanda | 2.05 million | 1.3 s | 11 ms | 14 ms |
| Apache Iggy | 2.05 million | 1.7 s | 0.92 ms | 24 ms |
| NATS JetStream | 2.05 million | 4.4 s | 0.27 ms | 510 ms |
| Apache Pulsar | 2.05 million | 12.5 s | 13 ms | 335 ms |
| RabbitMQ Streams | 2.05 million | 11.3 s | 3.8 ms | 11 ms |
| Apache RocketMQ | 2.05 million | 5.2 s | 178 ms | 358 ms |
| Redis Streams | 2.05 million | 4.6 s | 280 ms | 29 ms |

### Killed and started again

The server is killed with `kill -9` under load and started again at once, on the data it left. The clock runs until a new producer has a message acknowledged, so the start of the container and of its runtime counts. Then every message that was acknowledged is looked for. The system keeps what a program wrote before it was killed, so this says nothing about a power cut.

Most of the time of Kafka is a lease. After a kill, its controller takes the broker back once the session of the killed one runs out, after 9 seconds by default (`broker.session.timeout.ms`). In a cluster, other brokers can serve the partitions in that time.

<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 310" role="img" aria-label="Seconds from the kill until a message is acknowledged again">
<text x="0.0" y="16.0" class="title">Seconds from the kill until a message is acknowledged again</text>
<text x="136.0" y="52.0" class="name own">Deras</text>
<path class="bar own" d="M148 38.0h7.8a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-7.8z"><title>Deras: 0.3 s (runs from 0.3 s to 0.3 s)</title></path>
<text x="168.8" y="52.0" class="value">0.3 s</text>
<text x="136.0" y="82.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 68.0h8.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-8.5z"><title>NATS JetStream: 0.3 s (runs from 0.3 s to 0.3 s)</title></path>
<text x="169.5" y="82.0" class="value">0.3 s</text>
<text x="136.0" y="112.0" class="name">Redis Streams</text>
<path class="bar" d="M148 98.0h38.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-38.5z"><title>Redis Streams: 1.2 s (runs from 1.2 s to 1.2 s)</title></path>
<text x="199.5" y="112.0" class="value">1.2 s</text>
<text x="136.0" y="142.0" class="name">Apache Iggy</text>
<path class="bar" d="M148 128.0h51.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-51.4z"><title>Apache Iggy: 1.6 s (runs from 1.6 s to 1.6 s)</title></path>
<text x="212.4" y="142.0" class="value">1.6 s</text>
<text x="136.0" y="172.0" class="name">Redpanda</text>
<path class="bar" d="M148 158.0h58.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-58.5z"><title>Redpanda: 1.8 s (runs from 1.8 s to 1.8 s)</title></path>
<text x="219.5" y="172.0" class="value">1.8 s</text>
<text x="136.0" y="202.0" class="name">RabbitMQ Streams</text>
<path class="bar" d="M148 188.0h141.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-141.4z"><title>RabbitMQ Streams: 4.3 s (runs from 4.3 s to 4.3 s)</title></path>
<text x="302.4" y="202.0" class="value">4.3 s</text>
<text x="136.0" y="232.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 218.0h176.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-176.5z"><title>Apache RocketMQ: 5.3 s (runs from 5.3 s to 5.3 s)</title></path>
<text x="337.5" y="232.0" class="value">5.3 s</text>
<text x="136.0" y="262.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 248.0h301.9a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-301.9z"><title>Apache Pulsar: 9.1 s (runs from 9.1 s to 9.1 s)</title></path>
<text x="462.9" y="262.0" class="value">9.1 s</text>
<text x="136.0" y="292.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 278.0h479.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-479.0z"><title>Apache Kafka: 14.3 s (runs from 14.3 s to 14.3 s)</title></path>
<text x="640.0" y="292.0" class="value">14.3 s</text>
<path d="M148.0 32.0L148.0 302.0" class="axis"/>
</svg>
</div>
</figure>

| System | Acknowledges again after | Consumers read again after | Acknowledged | Lost | Came twice |
| --- | --- | --- | --- | --- | --- |
| Deras | 0.3 s | 0.3 s | 201532 | 0 | 0 |
| Apache Kafka | 14.3 s | 13.7 s | 200273 | 0 | 0 |
| Redpanda | 1.8 s | 1.8 s | 200350 | 138 | 0 |
| Apache Iggy | 1.6 s | 1.2 s | 205591 | 100272 | 0 |
| NATS JetStream | 0.3 s | 0.3 s | 200323 | 0 | 0 |
| Apache Pulsar | 9.1 s | 9.2 s | 200148 | 0 | 0 |
| RabbitMQ Streams | 4.3 s | 4.3 s | 200325 | 0 | 0 |
| Apache RocketMQ | 5.3 s | 5.3 s | 195717 | 0 | 0 |
| Redis Streams | 1.2 s | 0.5 s | 200425 | 0 | 0 |

## Redis Pub/Sub, which keeps nothing

Pub/Sub passes a message to whoever listens at that moment and forgets it. Nobody can read it later, and a consumer that is too slow is cut off and misses what came meanwhile. So it is not in the tables above, and what got lost is part of its result. Its ack says that Redis has passed the message on.

| Load | Read by consumers | Lost | Ack p99 | Read p99 |
| --- | --- | --- | --- | --- |
| 1 KiB messages, all it takes | 119 MB/s (117 to 133) | 86.47% | | |
| 100 byte messages, all it takes | 743 thousand/s (735 to 854) | none | | |
| 1 KiB messages, 10,000 a second | 10 MB/s | none | 0.3 ms (0.3 to 0.4) | 0.3 ms (0.3 to 0.4) |

## What did better than Deras

On the disk before the ack:

- **CPU at 10,000 messages a second:** Redis Streams.
- **Memory:** Apache Iggy, Apache Kafka, Redis Streams and NATS JetStream.

Acknowledged before it is on the disk:

- **Throughput with 1 KiB messages:** Apache Iggy.
- **Ack p50:** Apache Iggy, Apache Kafka, Redis Streams and NATS JetStream.
- **Ack p99:** Redpanda, Redis Streams and NATS JetStream.
- **Read p50:** Apache Iggy, Redis Streams and NATS JetStream.
- **Read p99:** Redis Streams and NATS JetStream.
- **CPU at 10,000 messages a second:** Redis Streams.
- **Memory:** Apache Iggy, Apache Kafka, RabbitMQ Streams and Redis Streams.

## Publishes that failed

A producer that has too much under way can be refused, or wait for an ack until it gives up. Each run counts those from its first message on, warm-up included. No other system had any.

| System | Acknowledges | Load | Failed in a run |
| --- | --- | --- | --- |
| NATS JetStream | once it is on the disk | 1 KiB messages, all it takes | 0 to 3 |
| Apache RocketMQ | once it is on the disk | 100 byte messages, all it takes | 0 to 21714 |
| Apache RocketMQ | once it is on the disk | 10,000 messages a second | 3664 to 4852 |
| Apache RocketMQ | before it is on the disk | 1 KiB messages, all it takes | 0 to 261 |
| Apache RocketMQ | before it is on the disk | 100 byte messages, all it takes | 0 to 16782 |
| Apache RocketMQ | before it is on the disk | 10,000 messages a second | 1785 to 2594 |

## How each was set up

The newest stable version of each, from its official image. Whatever is not listed is as the image has it, sizes of heaps and caches included.

| System | On the disk before the ack | Acknowledged before |
| --- | --- | --- |
| Deras | `fsync=per-batch`, its default | `fsync=interval:1000` |
| Apache Kafka | `log.flush.interval.messages=1` | its default, which leaves syncing to the system |
| Redpanda | `acks=all` with `write.caching=false`, its default | `write.caching=true` |
| Apache Iggy | `durability=persisted` | `durability=replicated`, its default, which writes 1,024 messages or 1 MiB at a time |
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
| Apache Iggy | `apache/iggy:0.10.0` | its Rust SDK 0.12, direct producers with batches of up to 1,000 messages, consumers that wait for up to 1,000 |
| NATS JetStream | `nats:2.15.4` | async-nats 0.53, asynchronous publishing with 5,000 under way, consumers without acks |
| Apache Pulsar | `apachepulsar/pulsar:4.2.6` | pulsar-rs 6.9, batches of up to 1,000 messages or 128 KiB, 10 ms and 1 ms, readers |
| Apache RocketMQ | `apache/rocketmq:5.5.0` | one written for this, with the protocol of the Java client and batches of 128 KiB |
| Redis Streams | `redis:8.12.2` | redis-rs 1.8, pipelines of 128 `XADD`, `XREAD` of up to 1,000 |
| RabbitMQ Streams | `rabbitmq:4.4.2` | rabbitmq-stream-client 0.11 with its defaults |
| Redis Pub/Sub | `redis:8.12.2` | redis-rs 1.8, pipelines of 128 `PUBLISH` |

Beyond that:

- **Deras** writes past the page cache and keeps the newest messages itself. The builds measured here fill the room for them, 1.5 GiB of the 8 GiB a server gets, and then keep it. So their memory climbs until it is full, however close the consumers are. Newer builds [keep what consumers have yet to read](@/docs/how-it-works/storage.md): with 100,000 messages a second they stayed below 230 MiB for two minutes, where the builds before took 1.6 GiB.
- **Redpanda** gets 4 GiB of memory, takes all of it when it starts, and shares it out by itself. So its memory in the tables is what it was given, not what it needed.
- **Iggy** starts a thread for each CPU it finds and would not go by the CPUs it was given, so it is told to start two (`IGGY_SHARDING_CPU_ALLOCATION=2`).
- **NATS** has streams and no partitions, so each partition is a stream. Its server takes at most 10,000 messages that wait for a stream, so its producers have 5,000 under way, the limit of its client.
- **Redis** keeps its streams in memory, so each is cut to about 32 MiB with `MAXLEN ~`.
- **RocketMQ** refuses what has waited in its queue for 200 ms, so its producers have 512 KiB under way. It hands out 32 messages or 256 KiB at a time by default. Here it may hand out 1,024 or 1 MiB (`maxTransferCountOnMessageInMemory`, `maxTransferBytesOnMessageInMemory`).

## What was the same for all

- **Load:** 8 producers and 8 consumers, each with a connection of its own, and 16 partitions. Values are random bytes, and nothing is compressed.
- **Limits:** a producer has at most 8 MiB or 32,768 messages under way, and waits while consumers are more than 128 MiB behind.
- **Server:** CPUs 0,1 and 8 GiB of memory, page cache included, in a container on the network of the host.
- **What it uses:** read once a second from the control group of the container, the same for all, so every process of a system counts and nothing else does. Memory is what those processes hold, and the page cache is a column of its own. Disk writes are what reached the disk.
- **Runs:** 3 of each, a full round of all systems before the next, each on an empty server. Tables show the middle run, and the lowest and highest in brackets.
- **Warm-up:** at full speed, producers first send 100 MB a second for 15 s, which warms up servers that compile their code as they run. Then they let go, and 15 s are measured, 8 s for 1 KiB messages. The fixed rate runs for 20 s before 15 s are measured.
- **Rest:** another system goes first in each round, and before every run the disk has up to 25 s to put away what the run before wrote. The disk here, like many, takes some gigabytes at 1.4 GB a second and then no more than 445 MB a second. Without a rest a system pays for the one before it, and in a longer run the fastest system would meet that limit first.

## Machine

| | |
| --- | --- |
| CPU | Intel(R) Xeon(R) Processor @ 2.10GHz, 4 of them |
| CPUs of the load | 2,3 |
| Memory | 16087 MiB |
| Kernel | Linux 6.18.44-fc-v5796, Docker 29.10.2 |
| Disk alone | writes 2927 MB/s in sequence, and syncs a block in 42 µs |

## What these numbers do not say

- **Nothing about clusters.** Every system ran as a single node without replicas. Most of them are made to run as a cluster that keeps three copies, and these numbers do not show how they do there. That comparison comes with replication, in M4.
- **Nothing about other machines.** Two CPUs are few. A system that uses many threads or a large heap may gain more from a larger machine than another.
- **Nothing about hours of load.** The runs are short and end before the disk gets slower. Over hours, every system that writes more than the disk can keep up with comes down to what it can.
- **The disk is unusually quick to sync.** On one that takes milliseconds, the first table would look different, most of all for systems that sync more often.
- **Clients differ.** Each has its own way to batch, and the one for RocketMQ was written for this. Another client can give another result.
- **The makers of Deras ran this.** Every setting is above, and one command runs it again. If a system is set up worse than it could be, [say so](https://github.com/deras-io/deras/issues).

## Run it yourself

```sh
cargo xtask compare run --data-root /path/on/the/disk/to/measure
```

It needs Linux with four CPUs, Docker, 40 GB of disk, CMake and `protoc` to build the clients, and three hours. If it stops, the same command goes on where it was. With `--trials` it raises the rate, lets consumers catch up and kills the servers, in another two hours.

[results.json](/benchmarks/comparison/results.json) has the numbers of every run. Beside it are the latency histogram of each, such as [deras-synced-latency-1k-1.hlog](/benchmarks/comparison/deras-synced-latency-1k-1.hlog), and what happened in each second, with its time, such as [deras-synced-throughput-1k-1.csv](/benchmarks/comparison/deras-synced-throughput-1k-1.csv).
