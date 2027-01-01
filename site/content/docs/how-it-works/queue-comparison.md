+++
title = "Work queues compared"
description = "Deras, Kafka share groups, RabbitMQ, NATS, Pulsar, RocketMQ and Redis as a work queue, under the same load on one machine."
weight = 15
+++

<!-- Written by `cargo xtask compare publish`. Run it again instead of editing. -->

64 workers take messages of 1 KiB from one queue and acknowledge each by itself. The same load on the same machine, one system at a time, measured on 2027-01-01 with Deras at commit `8e38c85`. It is a small virtual machine in a shared cloud, whose file system is mounted without write barriers, so a sync ends at the virtual disk. The numbers compare what these systems do on such a machine; runs on dedicated hardware will follow. Rows marked ‡ are from later runs; the ones with rising rates, a backlog and a killed server are not.

**One node each.** Every system ran as a single node without replicas. Most of them are made to run as a cluster that keeps three copies, and these numbers do not show how they do there.

The first number is how many messages the workers finish in a second while producers keep the queue filled, when a message is no work at all, so that it shows the queue and not the workers. The others are at 5,000 messages a second and 1 ms of work for each, but for memory, which is what the programs of the server hold after the first run, without the page cache. An ack is the answer to the producer, and both latencies count from when the message was due to be sent.

## On the disk before the ack

<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 250" role="img" aria-label="Messages the workers finish in a second">
<text x="0.0" y="16.0" class="title">Messages the workers finish in a second</text>
<text x="136.0" y="52.0" class="name own">Deras</text>
<path class="bar own" d="M148 38.0h460.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-460.0z"><title>Deras: 510 thousand/s (runs from 505 thousand/s to 531 thousand/s)</title></path>
<path d="M606.7 47.0L630.0 47.0" class="range"/>
<path d="M606.7 43.0L606.7 51.0" class="range"/>
<path d="M630.0 43.0L630.0 51.0" class="range"/>
<text x="640.0" y="52.0" class="value">510 thousand/s</text>
<text x="136.0" y="82.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 68.0h385.9a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-385.9z"><title>Apache Kafka: 428 thousand/s † (runs from 394 thousand/s to 505 thousand/s)</title></path>
<path d="M506.1 77.0L606.6 77.0" class="range"/>
<path d="M506.1 73.0L506.1 81.0" class="range"/>
<path d="M606.6 73.0L606.6 81.0" class="range"/>
<text x="616.6" y="82.0" class="value">428 thousand/s †</text>
<text x="136.0" y="112.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 98.0h105.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-105.5z"><title>Apache Pulsar: 119 thousand/s (runs from 116 thousand/s to 131 thousand/s)</title></path>
<path d="M252.9 107.0L266.7 107.0" class="range"/>
<path d="M252.9 103.0L252.9 111.0" class="range"/>
<path d="M266.7 103.0L266.7 111.0" class="range"/>
<text x="276.7" y="112.0" class="value">119 thousand/s</text>
<text x="136.0" y="142.0" class="name">Redis Streams</text>
<path class="bar" d="M148 128.0h44.3a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-44.3z"><title>Redis Streams: 52 thousand/s (runs from 48 thousand/s to 56 thousand/s)</title></path>
<path d="M191.9 137.0L198.9 137.0" class="range"/>
<path d="M191.9 133.0L191.9 141.0" class="range"/>
<path d="M198.9 133.0L198.9 141.0" class="range"/>
<text x="208.9" y="142.0" class="value">52 thousand/s</text>
<text x="136.0" y="172.0" class="name">RabbitMQ</text>
<path class="bar" d="M148 158.0h18.3a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-18.3z"><title>RabbitMQ: 23 thousand/s (runs from 23 thousand/s to 24 thousand/s)</title></path>
<path d="M168.6 167.0L170.1 167.0" class="range"/>
<path d="M168.6 163.0L168.6 171.0" class="range"/>
<path d="M170.1 163.0L170.1 171.0" class="range"/>
<text x="180.1" y="172.0" class="value">23 thousand/s</text>
<text x="136.0" y="202.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 188.0h7.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-7.5z"><title>Apache RocketMQ: 12 thousand/s (runs from 9.8 thousand/s to 13 thousand/s)</title></path>
<path d="M156.9 197.0L160.2 197.0" class="range"/>
<path d="M156.9 193.0L156.9 201.0" class="range"/>
<path d="M160.2 193.0L160.2 201.0" class="range"/>
<text x="170.2" y="202.0" class="value">12 thousand/s</text>
<text x="136.0" y="232.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 218.0h0.0a2.6 2.6 0 0 1 2.6 2.6v12.7a2.6 2.6 0 0 1 -2.6 2.6h-0.0z"><title>NATS JetStream: 2.9 thousand/s (runs from 2.9 thousand/s to 3.3 thousand/s)</title></path>
<text x="161.0" y="232.0" class="value">2.9 thousand/s</text>
<path d="M148.0 32.0L148.0 242.0" class="axis"/>
</svg>
</div>
</figure>

| System | Finished by the workers | Ack p50 | Ack p99 | At a worker p50 | At a worker p99 | CPUs | Memory |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Deras ‡ | 510 thousand/s (505 to 531) | 0.52 ms | 4.4 ms | 0.73 ms | 7.0 ms | 1.07 | 1740 MiB |
| Apache Kafka ‡ | 428 thousand/s (394 to 505) † | 6.9 ms | 42 ms | 8.6 ms | 63 ms | 1.86 | 1181 MiB |
| Apache Pulsar | 119 thousand/s (116 to 131) | 4.4 ms | 9.2 ms | 13 ms | 23 ms | 0.82 | 3226 MiB |
| Redis Streams | 52 thousand/s (48 to 56) | 1.0 ms | 6.2 ms | 1.0 ms | 6.3 ms | 0.63 | 620 MiB |
| RabbitMQ | 23 thousand/s (23 to 24) | 1.5 ms | 5.2 ms | 1.5 ms | 5.4 ms | 1.54 | 223 MiB |
| Apache RocketMQ | 12 thousand/s (9.8 to 13) | 6.3 ms | 98 ms | 25 ms | 107 ms | 1.97 | 2760 MiB |
| NATS JetStream | 2.9 thousand/s (2.9 to 3.3) | fell behind | fell behind | fell behind | fell behind | 0.62 | 186 MiB |

† The producers and workers used all of their CPUs, so the server can do more than this.

NATS JetStream did not keep up with 5,000 messages a second, and has no latency to speak of.

‡ Deras and Apache Kafka were measured again later on 2027-01-01, by turns on the same machine and by the same rules, after queues in Deras got faster: this is Deras at commit `9a18e2c`. The runs before had Kafka at 485 thousand messages a second and Deras at 478 thousand, on the disk before the ack.

<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 498" role="img" aria-label="Every second of every round, one system to a row">
<text x="0.0" y="16.0" class="title">Every second of every round, one system to a row</text>
<text x="156.0" y="38.0" class="measure">Messages read</text>
<text x="156.0" y="53.0" class="unit">thousand/s</text>
<path class="window" d="M176.6 66.0H254.0V110.0H176.6z"/>
<path d="M156.0 110.0L254.0 110.0" class="axis"/>
<text x="151.0" y="114.0" class="tick end">0</text>
<path d="M156.0 95.3L254.0 95.3" class="grid"/>
<path d="M156.0 80.7L254.0 80.7" class="grid"/>
<path d="M156.0 66.0L254.0 66.0" class="grid"/>
<text x="151.0" y="70.0" class="tick end">600</text>
<polyline class="line own more" points="156.0,102.9 161.2,102.8 166.3,102.8 171.5,102.9 176.7,102.9 181.8,72.5 186.9,68.0 192.1,70.8 197.2,71.0 202.4,73.6 207.6,70.8 212.7,69.2 217.9,72.0 223.0,75.4 228.2,79.2 233.3,76.0 238.5,76.7 243.6,78.3 248.8,73.8 254.0,71.3"><title>Deras, round 2, from 17:49:10 UTC</title></polyline>
<polyline class="line own more" points="156.0,102.9 161.2,102.9 166.3,102.7 171.5,102.9 176.6,102.8 181.8,71.9 186.9,71.7 192.1,73.8 197.3,69.2 202.4,70.5 207.6,68.4 212.7,72.4 217.9,68.3 223.0,78.6 228.2,69.0 233.3,71.6 238.5,67.2 243.6,70.9 248.8,72.0 254.0,75.5"><title>Deras, round 3, from 17:54:36 UTC</title></polyline>
<polyline class="line own" points="156.0,102.9 161.2,102.8 166.3,102.8 171.5,102.8 176.6,102.9 181.8,72.6 186.9,68.9 192.1,68.4 197.2,69.8 202.4,70.1 207.6,76.1 212.7,74.4 217.9,74.4 223.0,76.6 228.2,72.0 233.3,68.4 238.5,73.2 243.7,75.0 248.8,76.0 254.0,78.0"><title>Deras, round 1, from 17:39:29 UTC</title></polyline>
<path class="window" d="M176.6 126.0H254.0V170.0H176.6z"/>
<path d="M156.0 170.0L254.0 170.0" class="axis"/>
<text x="151.0" y="174.0" class="tick end">0</text>
<path d="M156.0 155.3L254.0 155.3" class="grid"/>
<path d="M156.0 140.7L254.0 140.7" class="grid"/>
<path d="M156.0 126.0L254.0 126.0" class="grid"/>
<text x="151.0" y="130.0" class="tick end">600</text>
<polyline class="line more" points="156.0,163.0 161.2,162.6 166.3,162.9 171.5,162.8 176.6,162.9 181.8,144.9 187.0,141.4 192.1,139.4 197.3,142.1 202.4,143.9 207.6,141.4 212.7,143.2 217.9,136.8 223.1,141.9 228.2,140.3 233.3,139.6 238.5,141.5 243.7,141.3 248.8,141.4 254.0,141.2"><title>Apache Kafka, round 1, from 17:40:31 UTC</title></polyline>
<polyline class="line more" points="156.0,162.9 161.2,162.7 166.3,162.8 171.5,162.9 176.6,162.9 181.8,136.7 187.0,134.3 192.1,137.3 197.3,132.8 202.4,131.5 207.6,131.4 212.7,131.0 217.9,133.0 223.1,129.6 228.3,135.4 233.4,137.7 238.5,131.0 243.7,131.8 248.8,130.2 254.0,135.2"><title>Apache Kafka, round 3, from 17:55:37 UTC</title></polyline>
<polyline class="line" points="156.0,162.9 161.2,162.8 166.3,162.8 171.5,162.8 176.6,162.8 181.8,142.3 187.0,141.4 192.1,140.3 197.3,142.3 202.4,141.1 207.6,142.1 212.7,142.7 217.9,139.1 223.0,140.4 228.2,138.5 233.3,136.5 238.5,134.4 243.7,133.4 248.8,134.5 254.0,134.4"><title>Apache Kafka, round 2, from 17:46:09 UTC</title></polyline>
<path class="window" d="M176.6 186.0H254.0V230.0H176.6z"/>
<path d="M156.0 230.0L254.0 230.0" class="axis"/>
<text x="151.0" y="234.0" class="tick end">0</text>
<path d="M156.0 215.3L254.0 215.3" class="grid"/>
<path d="M156.0 200.7L254.0 200.7" class="grid"/>
<path d="M156.0 186.0L254.0 186.0" class="grid"/>
<text x="151.0" y="190.0" class="tick end">600</text>
<polyline class="line more" points="156.0,223.5 161.2,222.2 166.3,222.8 171.5,222.9 176.6,222.8 181.8,220.7 186.9,220.7 192.1,220.7 197.2,221.0 202.4,220.5 207.6,220.6 212.7,220.6 217.9,221.1 223.0,222.1 228.2,222.2 233.3,222.5 238.5,222.6 243.6,222.2 248.8,222.3 254.0,223.5"><title>Apache Pulsar, round 2, from 12:43:36 UTC</title></polyline>
<polyline class="line more" points="156.0,222.9 161.2,222.7 166.3,222.8 171.5,222.8 176.6,222.8 181.8,220.1 186.9,220.8 192.1,220.7 197.2,220.4 202.4,221.1 207.6,218.4 212.7,220.6 217.9,220.9 223.0,222.1 228.2,219.6 233.3,221.3 238.5,219.1 243.6,221.3 248.8,220.3 254.0,220.7"><title>Apache Pulsar, round 3, from 14:09:41 UTC</title></polyline>
<polyline class="line" points="156.0,222.2 161.2,222.9 166.3,222.7 171.5,223.3 176.6,222.8 181.8,221.7 186.9,221.4 192.1,221.5 197.3,220.9 202.4,220.4 207.6,221.2 212.7,219.0 217.9,220.8 223.0,220.9 228.2,223.0 233.3,220.9 238.5,221.9 243.6,220.4 248.8,222.1 254.0,222.8"><title>Apache Pulsar, round 1, from 08:20:48 UTC</title></polyline>
<path class="window" d="M176.6 246.0H254.0V290.0H176.6z"/>
<path d="M156.0 290.0L254.0 290.0" class="axis"/>
<text x="151.0" y="294.0" class="tick end">0</text>
<path d="M156.0 275.3L254.0 275.3" class="grid"/>
<path d="M156.0 260.7L254.0 260.7" class="grid"/>
<path d="M156.0 246.0L254.0 246.0" class="grid"/>
<text x="151.0" y="250.0" class="tick end">600</text>
<polyline class="line more" points="156.0,286.3 161.2,286.5 166.3,286.9 171.5,286.9 176.6,287.0 181.8,286.3 186.9,286.5 192.1,286.3 197.2,286.4 202.4,286.6 207.6,286.4 212.7,286.3 217.9,286.2 223.0,286.2 228.2,286.6 233.3,286.9 238.5,286.9 243.6,286.7 248.8,286.4 254.0,286.3"><title>Redis Streams, round 1, from 08:22:46 UTC</title></polyline>
<polyline class="line more" points="156.0,286.4 161.2,286.9 166.3,286.7 171.5,286.5 176.6,286.8 181.8,285.9 186.9,286.0 192.1,285.8 197.2,286.1 202.4,285.7 207.6,285.9 212.7,285.5 217.9,285.4 223.0,286.3 228.2,286.3 233.3,287.0 238.5,285.6 243.6,285.9 248.8,285.6 254.0,285.5"><title>Redis Streams, round 3, from 14:11:43 UTC</title></polyline>
<polyline class="line" points="156.0,285.9 161.2,286.7 166.3,286.8 171.5,286.9 176.6,286.3 181.8,285.6 186.9,285.8 192.1,286.1 197.2,286.1 202.4,286.7 207.6,286.1 212.7,286.0 217.9,285.6 223.0,286.5 228.2,286.7 233.3,287.1 238.5,286.1 243.6,286.1 248.8,286.3 254.0,286.2"><title>Redis Streams, round 2, from 12:45:36 UTC</title></polyline>
<path class="window" d="M176.6 306.0H254.0V350.0H176.6z"/>
<path d="M156.0 350.0L254.0 350.0" class="axis"/>
<text x="151.0" y="354.0" class="tick end">0</text>
<path d="M156.0 335.3L254.0 335.3" class="grid"/>
<path d="M156.0 320.7L254.0 320.7" class="grid"/>
<path d="M156.0 306.0L254.0 306.0" class="grid"/>
<text x="151.0" y="310.0" class="tick end">600</text>
<polyline class="line more" points="156.0,348.3 161.2,348.3 166.3,348.2 171.5,348.4 176.6,348.3 181.8,348.3 186.9,348.3 192.1,348.3 197.2,348.3 202.4,348.3 207.6,348.3 212.7,348.4 217.9,348.4 223.0,348.5 228.2,348.4 233.3,348.3 238.5,348.2 243.6,348.4 248.8,348.3 254.0,348.3"><title>RabbitMQ, round 1, from 08:19:10 UTC</title></polyline>
<polyline class="line more" points="156.0,348.4 161.2,348.2 166.3,348.2 171.5,348.2 176.6,348.1 181.8,348.2 186.9,348.2 192.1,348.2 197.2,348.1 202.4,348.3 207.6,348.2 212.7,348.4 217.9,348.1 223.0,348.2 228.2,348.2 233.3,348.1 238.5,348.3 243.6,348.2 248.8,348.2 254.0,348.2"><title>RabbitMQ, round 3, from 14:08:04 UTC</title></polyline>
<polyline class="line" points="156.0,348.3 161.2,348.3 166.3,348.3 171.5,348.2 176.6,348.3 181.8,348.2 186.9,348.3 192.1,348.3 197.2,348.2 202.4,348.3 207.6,348.3 212.7,348.2 217.9,348.3 223.0,348.1 228.2,348.3 233.3,348.3 238.5,348.4 243.7,348.4 248.8,348.4 254.0,348.2"><title>RabbitMQ, round 2, from 12:41:59 UTC</title></polyline>
<path class="window" d="M176.6 366.0H254.0V410.0H176.6z"/>
<path d="M156.0 410.0L254.0 410.0" class="axis"/>
<text x="151.0" y="414.0" class="tick end">0</text>
<path d="M156.0 395.3L254.0 395.3" class="grid"/>
<path d="M156.0 380.7L254.0 380.7" class="grid"/>
<path d="M156.0 366.0L254.0 366.0" class="grid"/>
<text x="151.0" y="370.0" class="tick end">600</text>
<polyline class="line more" points="156.0,409.3 161.2,409.4 166.3,409.4 171.5,409.4 176.6,409.4 181.8,409.3 186.9,409.6 192.1,409.6 197.2,409.5 202.4,409.4 207.6,409.3 212.7,409.3 217.9,409.2 223.0,409.2 228.2,409.3 233.3,409.1 238.5,409.2 243.6,409.1 248.8,409.0 254.0,409.1"><title>Apache RocketMQ, round 1, from 08:21:51 UTC</title></polyline>
<polyline class="line more" points="156.0,409.3 161.2,409.3 166.3,409.3 171.5,409.3 176.6,409.2 181.8,409.2 186.9,409.2 192.1,409.2 197.2,409.0 202.4,409.0 207.6,409.0 212.7,409.0 217.9,408.9 223.0,409.0 228.2,409.1 233.3,409.0 238.5,409.0 243.6,409.0 248.8,408.9 254.0,408.9"><title>Apache RocketMQ, round 3, from 14:10:44 UTC</title></polyline>
<polyline class="line" points="156.0,409.4 161.2,409.3 166.3,409.3 171.5,409.4 176.6,409.4 181.8,409.3 186.9,409.3 192.1,409.3 197.2,409.2 202.4,409.2 207.6,409.2 212.7,409.3 217.9,409.1 223.0,409.1 228.2,409.1 233.3,409.0 238.5,409.1 243.6,409.1 248.8,409.0 254.0,409.0"><title>Apache RocketMQ, round 2, from 12:44:40 UTC</title></polyline>
<path class="window" d="M176.6 426.0H254.0V470.0H176.6z"/>
<path d="M156.0 470.0L254.0 470.0" class="axis"/>
<text x="151.0" y="474.0" class="tick end">0</text>
<path d="M156.0 455.3L254.0 455.3" class="grid"/>
<path d="M156.0 440.7L254.0 440.7" class="grid"/>
<path d="M156.0 426.0L254.0 426.0" class="grid"/>
<text x="151.0" y="430.0" class="tick end">600</text>
<polyline class="line more" points="156.0,470.0 161.2,469.9 166.3,470.0 171.5,469.9 176.6,470.0 181.8,469.9 186.9,470.0 192.1,469.9 197.2,469.9 202.4,470.0 207.6,469.9 212.7,469.9 217.9,469.8 223.0,469.8 228.2,469.8 233.3,469.8 238.5,469.8 243.6,469.8 248.8,469.8 254.0,469.8"><title>NATS JetStream, round 1, from 08:19:45 UTC</title></polyline>
<polyline class="line more" points="156.0,470.0 161.2,469.9 166.3,469.9 171.5,470.0 176.6,469.9 181.8,470.0 186.9,469.9 192.1,470.0 197.2,469.9 202.4,469.8 207.6,469.8 212.7,469.8 217.9,469.8 223.0,469.8 228.2,469.8 233.3,469.8 238.5,469.8 243.6,469.8 248.8,469.8 254.0,469.8"><title>NATS JetStream, round 3, from 14:08:40 UTC</title></polyline>
<polyline class="line" points="156.0,469.9 161.2,469.9 166.3,470.0 171.5,469.9 176.6,469.9 181.8,470.0 186.9,469.9 192.1,469.9 197.2,470.0 202.4,469.8 207.6,469.8 212.7,469.8 217.9,469.8 223.0,469.8 228.2,469.8 233.3,469.8 238.5,469.8 243.6,469.8 248.8,469.8 254.0,469.8"><title>NATS JetStream, round 2, from 12:42:35 UTC</title></polyline>
<text x="156.0" y="486.0" class="tick">0 s</text>
<text x="254.0" y="486.0" class="tick end">19 s</text>
<text x="296.0" y="38.0" class="measure">Server CPU</text>
<text x="296.0" y="53.0" class="unit">CPUs of 2</text>
<path class="window" d="M316.6 66.0H394.0V110.0H316.6z"/>
<path d="M296.0 110.0L394.0 110.0" class="axis"/>
<text x="291.0" y="114.0" class="tick end">0</text>
<path d="M296.0 88.0L394.0 88.0" class="grid"/>
<path d="M296.0 66.0L394.0 66.0" class="grid"/>
<text x="291.0" y="70.0" class="tick end">2</text>
<polyline class="line own more" points="296.0,99.4 301.2,99.0 306.3,99.0 311.5,99.2 316.7,99.1 321.8,77.0 326.9,75.9 332.1,77.2 337.2,75.9 342.4,76.8 347.6,76.8 352.7,77.0 357.9,77.9 363.0,77.9 368.2,81.2 373.3,79.6 378.5,79.6 383.6,79.0 388.8,77.4 394.0,77.0"><title>Deras, round 2, from 17:49:10 UTC</title></polyline>
<polyline class="line own more" points="296.0,99.0 301.2,98.8 306.3,99.4 311.5,99.9 316.6,98.8 321.8,77.0 326.9,75.7 332.1,76.6 337.3,75.9 342.4,75.9 347.6,76.1 352.7,77.9 357.9,75.7 363.0,81.0 368.2,78.3 373.3,78.1 378.5,77.9 383.6,77.4 388.8,79.2 394.0,81.8"><title>Deras, round 3, from 17:54:36 UTC</title></polyline>
<polyline class="line own" points="296.0,99.2 301.2,99.2 306.3,98.8 311.5,98.8 316.6,98.3 321.8,74.6 326.9,76.1 332.1,76.8 337.2,77.2 342.4,77.0 347.6,78.1 352.7,75.2 357.9,75.9 363.0,76.6 368.2,75.9 373.3,75.2 378.5,77.6 383.7,77.2 388.8,79.0 394.0,78.3"><title>Deras, round 1, from 17:39:29 UTC</title></polyline>
<path class="window" d="M316.6 126.0H394.0V170.0H316.6z"/>
<path d="M296.0 170.0L394.0 170.0" class="axis"/>
<text x="291.0" y="174.0" class="tick end">0</text>
<path d="M296.0 148.0L394.0 148.0" class="grid"/>
<path d="M296.0 126.0L394.0 126.0" class="grid"/>
<text x="291.0" y="130.0" class="tick end">2</text>
<polyline class="line more" points="296.0,126.3 301.2,129.0 306.3,127.5 311.5,128.0 316.6,128.2 321.8,128.1 327.0,127.7 332.1,127.9 337.3,127.9 342.4,131.0 347.6,128.2 352.7,127.6 357.9,128.1 363.1,128.3 368.2,129.6 373.3,127.6 378.5,130.6 383.7,129.7 388.8,129.3 394.0,130.9"><title>Apache Kafka, round 1, from 17:40:31 UTC</title></polyline>
<polyline class="line more" points="296.0,126.1 301.2,127.2 306.3,126.2 311.5,126.7 316.6,126.5 321.8,126.3 327.0,126.0 332.1,128.1 337.3,128.9 342.4,126.6 347.6,127.3 352.7,126.5 357.9,128.2 363.1,127.7 368.3,130.7 373.4,128.5 378.5,128.8 383.7,127.6 388.8,129.6 394.0,131.2"><title>Apache Kafka, round 3, from 17:55:37 UTC</title></polyline>
<polyline class="line" points="296.0,126.9 301.2,127.6 306.3,127.1 311.5,127.8 316.6,127.8 321.8,126.4 327.0,128.4 332.1,128.4 337.3,127.8 342.4,128.6 347.6,127.8 352.7,129.5 357.9,129.5 363.0,128.8 368.2,130.8 373.3,126.2 378.5,128.8 383.7,127.8 388.8,129.9 394.0,128.0"><title>Apache Kafka, round 2, from 17:46:09 UTC</title></polyline>
<path class="window" d="M316.6 186.0H394.0V230.0H316.6z"/>
<path d="M296.0 230.0L394.0 230.0" class="axis"/>
<text x="291.0" y="234.0" class="tick end">0</text>
<path d="M296.0 208.0L394.0 208.0" class="grid"/>
<path d="M296.0 186.0L394.0 186.0" class="grid"/>
<text x="291.0" y="190.0" class="tick end">2</text>
<polyline class="line more" points="296.0,192.4 301.2,195.0 306.3,197.2 311.5,196.8 316.6,199.4 321.8,199.2 326.9,197.4 332.1,191.1 337.2,203.4 342.4,199.6 347.6,203.2 352.7,197.2 357.9,201.6 363.0,197.8 368.2,198.1 373.3,201.2 378.5,195.7 383.6,197.2 388.8,193.5 394.0,195.7"><title>Apache Pulsar, round 2, from 12:43:36 UTC</title></polyline>
<polyline class="line more" points="296.0,186.7 301.2,192.8 306.3,195.2 311.5,197.0 316.6,198.3 321.8,196.3 326.9,199.0 332.1,195.4 337.2,202.3 342.4,202.5 347.6,201.1 352.7,202.5 357.9,200.5 363.0,201.0 368.2,204.3 373.3,202.5 378.5,200.1 383.6,202.3 388.8,200.1 394.0,198.1"><title>Apache Pulsar, round 3, from 14:09:41 UTC</title></polyline>
<polyline class="line" points="296.0,187.4 301.2,191.2 306.3,190.2 311.5,191.9 316.6,196.1 321.8,201.2 326.9,199.8 332.1,201.0 337.3,194.4 342.4,199.0 347.6,200.7 352.7,196.6 357.9,198.1 363.0,199.2 368.2,203.8 373.3,200.1 378.5,200.3 383.6,193.5 388.8,193.5 394.0,199.2"><title>Apache Pulsar, round 1, from 08:20:48 UTC</title></polyline>
<path class="window" d="M316.6 246.0H394.0V290.0H316.6z"/>
<path d="M296.0 290.0L394.0 290.0" class="axis"/>
<text x="291.0" y="294.0" class="tick end">0</text>
<path d="M296.0 268.0L394.0 268.0" class="grid"/>
<path d="M296.0 246.0L394.0 246.0" class="grid"/>
<text x="291.0" y="250.0" class="tick end">2</text>
<polyline class="line more" points="296.0,272.6 301.2,272.2 306.3,255.0 311.5,251.5 316.6,246.0 321.8,272.2 326.9,273.3 332.1,272.6 337.2,272.2 342.4,272.2 347.6,272.4 352.7,272.4 357.9,272.6 363.0,272.6 368.2,261.4 373.3,251.1 378.5,246.0 383.6,275.7 388.8,272.4 394.0,272.8"><title>Redis Streams, round 1, from 08:22:46 UTC</title></polyline>
<polyline class="line more" points="296.0,274.4 301.2,273.9 306.3,252.8 311.5,252.4 316.6,246.0 321.8,272.6 326.9,272.4 332.1,272.2 337.2,273.3 342.4,272.4 347.6,272.6 352.7,272.8 357.9,272.4 363.0,259.0 368.2,252.2 373.3,246.0 378.5,272.2 383.6,272.4 388.8,272.6 394.0,272.6"><title>Redis Streams, round 3, from 14:11:43 UTC</title></polyline>
<polyline class="line" points="296.0,272.2 301.2,262.5 306.3,251.5 311.5,246.0 316.6,274.2 321.8,272.4 326.9,272.8 332.1,272.6 337.2,272.8 342.4,274.6 347.6,273.3 352.7,273.1 357.9,272.6 363.0,258.1 368.2,252.8 373.3,246.0 378.5,272.0 383.6,272.8 388.8,272.8 394.0,272.4"><title>Redis Streams, round 2, from 12:45:36 UTC</title></polyline>
<path class="window" d="M316.6 306.0H394.0V350.0H316.6z"/>
<path d="M296.0 350.0L394.0 350.0" class="axis"/>
<text x="291.0" y="354.0" class="tick end">0</text>
<path d="M296.0 328.0L394.0 328.0" class="grid"/>
<path d="M296.0 306.0L394.0 306.0" class="grid"/>
<text x="291.0" y="310.0" class="tick end">2</text>
<polyline class="line more" points="296.0,310.6 301.2,307.8 306.3,309.7 311.5,310.4 316.6,308.7 321.8,310.5 326.9,310.4 332.1,310.2 337.2,309.7 342.4,310.4 347.6,309.9 352.7,309.4 357.9,309.7 363.0,311.5 368.2,309.7 373.3,309.3 378.5,310.6 383.6,310.2 388.8,309.3 394.0,309.7"><title>RabbitMQ, round 1, from 08:19:10 UTC</title></polyline>
<polyline class="line more" points="296.0,310.6 301.2,310.0 306.3,310.0 311.5,309.5 316.6,309.5 321.8,309.7 326.9,309.3 332.1,310.2 337.2,309.3 342.4,308.8 347.6,310.9 352.7,310.6 357.9,309.9 363.0,310.2 368.2,309.3 373.3,309.7 378.5,310.0 383.6,309.5 388.8,308.6 394.0,310.8"><title>RabbitMQ, round 3, from 14:08:04 UTC</title></polyline>
<polyline class="line" points="296.0,310.0 301.2,310.4 306.3,309.7 311.5,309.7 316.6,309.8 321.8,309.3 326.9,310.4 332.1,309.5 337.2,310.2 342.4,309.7 347.6,310.2 352.7,309.3 357.9,309.9 363.0,310.2 368.2,309.7 373.3,309.3 378.5,310.2 383.7,309.5 388.8,310.6 394.0,310.2"><title>RabbitMQ, round 2, from 12:41:59 UTC</title></polyline>
<path class="window" d="M316.6 366.0H394.0V410.0H316.6z"/>
<path d="M296.0 410.0L394.0 410.0" class="axis"/>
<text x="291.0" y="414.0" class="tick end">0</text>
<path d="M296.0 388.0L394.0 388.0" class="grid"/>
<path d="M296.0 366.0L394.0 366.0" class="grid"/>
<text x="291.0" y="370.0" class="tick end">2</text>
<polyline class="line more" points="296.0,367.5 301.2,367.5 306.3,368.0 311.5,368.2 316.6,368.0 321.8,368.4 326.9,367.8 332.1,371.1 337.2,370.0 342.4,368.0 347.6,369.3 352.7,369.1 357.9,368.6 363.0,368.6 368.2,368.2 373.3,369.5 378.5,369.7 383.6,370.4 388.8,370.6 394.0,371.3"><title>Apache RocketMQ, round 1, from 08:21:51 UTC</title></polyline>
<polyline class="line more" points="296.0,367.8 301.2,368.2 306.3,368.0 311.5,367.8 316.6,368.4 321.8,368.6 326.9,368.4 332.1,368.2 337.2,370.0 342.4,370.8 347.6,370.4 352.7,370.6 357.9,370.0 363.0,370.8 368.2,369.7 373.3,372.2 378.5,371.1 383.6,371.1 388.8,371.1 394.0,371.3"><title>Apache RocketMQ, round 3, from 14:10:44 UTC</title></polyline>
<polyline class="line" points="296.0,367.8 301.2,367.8 306.3,367.8 311.5,367.3 316.6,367.5 321.8,367.5 326.9,367.8 332.1,369.1 337.2,368.2 342.4,368.6 347.6,368.6 352.7,368.6 357.9,371.1 363.0,371.3 368.2,371.1 373.3,371.3 378.5,370.2 383.6,371.3 388.8,371.5 394.0,372.2"><title>Apache RocketMQ, round 2, from 12:44:40 UTC</title></polyline>
<path class="window" d="M316.6 426.0H394.0V470.0H316.6z"/>
<path d="M296.0 470.0L394.0 470.0" class="axis"/>
<text x="291.0" y="474.0" class="tick end">0</text>
<path d="M296.0 448.0L394.0 448.0" class="grid"/>
<path d="M296.0 426.0L394.0 426.0" class="grid"/>
<text x="291.0" y="430.0" class="tick end">2</text>
<polyline class="line more" points="296.0,456.8 301.2,456.4 306.3,457.2 311.5,456.6 316.6,456.6 321.8,455.3 326.9,456.1 332.1,455.5 337.2,456.1 342.4,456.4 347.6,455.5 352.7,455.0 357.9,452.8 363.0,452.2 368.2,452.6 373.3,452.8 378.5,453.5 383.6,453.5 388.8,453.1 394.0,453.5"><title>NATS JetStream, round 1, from 08:19:45 UTC</title></polyline>
<polyline class="line more" points="296.0,458.1 301.2,457.2 306.3,456.8 311.5,458.1 316.6,457.5 321.8,458.1 326.9,456.6 332.1,457.9 337.2,456.4 342.4,455.0 347.6,454.6 352.7,455.5 357.9,454.6 363.0,454.6 368.2,454.6 373.3,455.0 378.5,454.6 383.6,454.8 388.8,456.4 394.0,455.0"><title>NATS JetStream, round 3, from 14:08:40 UTC</title></polyline>
<polyline class="line" points="296.0,456.8 301.2,456.6 306.3,457.5 311.5,455.9 316.6,456.6 321.8,456.4 326.9,455.7 332.1,456.8 337.2,456.1 342.4,454.2 347.6,453.1 352.7,453.7 357.9,453.5 363.0,453.7 368.2,454.2 373.3,453.9 378.5,453.5 383.6,454.4 388.8,454.2 394.0,454.6"><title>NATS JetStream, round 2, from 12:42:35 UTC</title></polyline>
<text x="296.0" y="486.0" class="tick">0 s</text>
<text x="394.0" y="486.0" class="tick end">19 s</text>
<text x="436.0" y="38.0" class="measure">Memory</text>
<text x="436.0" y="53.0" class="unit">MiB of its own</text>
<path class="window" d="M456.6 66.0H534.0V110.0H456.6z"/>
<path d="M436.0 110.0L534.0 110.0" class="axis"/>
<text x="431.0" y="114.0" class="tick end">0</text>
<path d="M436.0 99.0L534.0 99.0" class="grid"/>
<path d="M436.0 88.0L534.0 88.0" class="grid"/>
<path d="M436.0 77.0L534.0 77.0" class="grid"/>
<path d="M436.0 66.0L534.0 66.0" class="grid"/>
<text x="431.0" y="70.0" class="tick end">4,000</text>
<polyline class="line own more" points="436.0,96.9 441.2,95.8 446.3,94.7 451.5,93.6 456.7,92.5 461.8,91.0 466.9,90.9 472.1,90.9 477.2,91.0 482.4,91.0 487.6,91.0 492.7,90.9 497.9,90.9 503.0,90.9 508.2,90.9 513.3,90.9 518.5,90.9 523.6,90.9 528.8,90.9 534.0,90.9"><title>Deras, round 2, from 17:49:10 UTC</title></polyline>
<polyline class="line own more" points="436.0,96.9 441.2,95.8 446.3,94.7 451.5,93.6 456.6,92.5 461.8,91.1 466.9,91.1 472.1,91.1 477.3,90.9 482.4,90.9 487.6,90.9 492.7,90.9 497.9,90.9 503.0,90.9 508.2,90.9 513.3,90.9 518.5,90.9 523.6,90.8 528.8,90.9 534.0,90.9"><title>Deras, round 3, from 17:54:36 UTC</title></polyline>
<polyline class="line own" points="436.0,96.8 441.2,95.8 446.3,94.7 451.5,93.6 456.6,92.5 461.8,90.9 466.9,90.9 472.1,90.8 477.2,90.9 482.4,90.9 487.6,90.9 492.7,90.9 497.9,90.9 503.0,90.9 508.2,90.9 513.3,90.8 518.5,90.8 523.7,90.8 528.8,90.8 534.0,90.8"><title>Deras, round 1, from 17:39:29 UTC</title></polyline>
<path class="window" d="M456.6 126.0H534.0V170.0H456.6z"/>
<path d="M436.0 170.0L534.0 170.0" class="axis"/>
<text x="431.0" y="174.0" class="tick end">0</text>
<path d="M436.0 159.0L534.0 159.0" class="grid"/>
<path d="M436.0 148.0L534.0 148.0" class="grid"/>
<path d="M436.0 137.0L534.0 137.0" class="grid"/>
<path d="M436.0 126.0L534.0 126.0" class="grid"/>
<text x="431.0" y="130.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,157.6 441.2,157.2 446.3,157.0 451.5,157.2 456.6,157.2 461.8,157.2 467.0,157.2 472.1,157.1 477.3,157.1 482.4,157.1 487.6,157.1 492.7,157.1 497.9,157.1 503.1,157.0 508.2,157.1 513.3,157.1 518.5,157.0 523.7,157.0 528.8,157.0 534.0,157.0"><title>Apache Kafka, round 1, from 17:40:31 UTC</title></polyline>
<polyline class="line more" points="436.0,157.4 441.2,157.4 446.3,157.4 451.5,157.4 456.6,157.4 461.8,157.3 467.0,157.3 472.1,157.3 477.3,157.2 482.4,157.3 487.6,157.3 492.7,157.3 497.9,157.3 503.1,157.3 508.3,157.3 513.4,157.3 518.5,157.2 523.7,157.2 528.8,157.4 534.0,157.4"><title>Apache Kafka, round 3, from 17:55:37 UTC</title></polyline>
<polyline class="line" points="436.0,157.5 441.2,157.2 446.3,157.1 451.5,157.0 456.6,157.1 461.8,157.1 467.0,157.1 472.1,157.0 477.3,157.0 482.4,157.0 487.6,157.0 492.7,157.0 497.9,157.0 503.0,157.1 508.2,157.0 513.3,157.0 518.5,157.0 523.7,157.0 528.8,157.0 534.0,157.0"><title>Apache Kafka, round 2, from 17:46:09 UTC</title></polyline>
<path class="window" d="M456.6 186.0H534.0V230.0H456.6z"/>
<path d="M436.0 230.0L534.0 230.0" class="axis"/>
<text x="431.0" y="234.0" class="tick end">0</text>
<path d="M436.0 219.0L534.0 219.0" class="grid"/>
<path d="M436.0 208.0L534.0 208.0" class="grid"/>
<path d="M436.0 197.0L534.0 197.0" class="grid"/>
<path d="M436.0 186.0L534.0 186.0" class="grid"/>
<text x="431.0" y="190.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,195.1 441.2,195.0 446.3,194.9 451.5,194.8 456.6,194.7 461.8,194.6 466.9,194.5 472.1,194.5 477.2,194.5 482.4,194.5 487.6,194.5 492.7,194.5 497.9,194.5 503.0,194.5 508.2,194.5 513.3,194.5 518.5,194.5 523.6,194.4 528.8,194.4 534.0,194.4"><title>Apache Pulsar, round 2, from 12:43:36 UTC</title></polyline>
<polyline class="line more" points="436.0,194.6 441.2,194.4 446.3,194.4 451.5,194.3 456.6,194.3 461.8,194.2 466.9,194.4 472.1,194.4 477.2,194.4 482.4,194.3 487.6,194.3 492.7,194.4 497.9,194.4 503.0,194.4 508.2,194.5 513.3,194.4 518.5,194.4 523.6,194.5 528.8,194.5 534.0,194.5"><title>Apache Pulsar, round 3, from 14:09:41 UTC</title></polyline>
<polyline class="line" points="436.0,196.0 441.2,196.0 446.3,195.7 451.5,195.5 456.6,195.3 461.8,195.4 466.9,195.4 472.1,195.4 477.3,195.3 482.4,195.3 487.6,195.2 492.7,195.2 497.9,195.1 503.0,195.1 508.2,195.1 513.3,195.1 518.5,195.0 523.6,195.0 528.8,195.0 534.0,195.0"><title>Apache Pulsar, round 1, from 08:20:48 UTC</title></polyline>
<path class="window" d="M456.6 246.0H534.0V290.0H456.6z"/>
<path d="M436.0 290.0L534.0 290.0" class="axis"/>
<text x="431.0" y="294.0" class="tick end">0</text>
<path d="M436.0 279.0L534.0 279.0" class="grid"/>
<path d="M436.0 268.0L534.0 268.0" class="grid"/>
<path d="M436.0 257.0L534.0 257.0" class="grid"/>
<path d="M436.0 246.0L534.0 246.0" class="grid"/>
<text x="431.0" y="250.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,283.0 441.2,283.0 446.3,276.1 451.5,276.1 456.6,283.1 461.8,283.1 466.9,283.1 472.1,283.1 477.2,283.2 482.4,283.2 487.6,283.2 492.7,283.2 497.9,283.2 503.0,283.2 508.2,276.4 513.3,276.4 518.5,283.2 523.6,283.2 528.8,283.2 534.0,283.2"><title>Redis Streams, round 1, from 08:22:46 UTC</title></polyline>
<polyline class="line more" points="436.0,283.0 441.2,276.0 446.3,276.0 451.5,276.1 456.6,283.1 461.8,283.1 466.9,283.2 472.1,283.2 477.2,283.2 482.4,283.2 487.6,283.2 492.7,283.2 497.9,283.2 503.0,276.4 508.2,276.4 513.3,283.2 518.5,283.2 523.6,283.2 528.8,283.2 534.0,283.2"><title>Redis Streams, round 3, from 14:11:43 UTC</title></polyline>
<polyline class="line" points="436.0,283.0 441.2,276.0 446.3,276.0 451.5,283.1 456.6,283.1 461.8,283.1 466.9,283.2 472.1,283.2 477.2,283.2 482.4,283.2 487.6,283.2 492.7,283.2 497.9,283.2 503.0,276.3 508.2,276.3 513.3,283.2 518.5,283.2 523.6,283.2 528.8,283.2 534.0,283.2"><title>Redis Streams, round 2, from 12:45:36 UTC</title></polyline>
<path class="window" d="M456.6 306.0H534.0V350.0H456.6z"/>
<path d="M436.0 350.0L534.0 350.0" class="axis"/>
<text x="431.0" y="354.0" class="tick end">0</text>
<path d="M436.0 339.0L534.0 339.0" class="grid"/>
<path d="M436.0 328.0L534.0 328.0" class="grid"/>
<path d="M436.0 317.0L534.0 317.0" class="grid"/>
<path d="M436.0 306.0L534.0 306.0" class="grid"/>
<text x="431.0" y="310.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,347.6 441.2,347.7 446.3,347.5 451.5,347.7 456.6,347.5 461.8,347.6 466.9,347.5 472.1,347.6 477.2,347.5 482.4,347.5 487.6,347.5 492.7,347.6 497.9,347.6 503.0,347.7 508.2,347.6 513.3,347.6 518.5,347.6 523.6,347.6 528.8,347.6 534.0,347.6"><title>RabbitMQ, round 1, from 08:19:10 UTC</title></polyline>
<polyline class="line more" points="436.0,347.7 441.2,347.7 446.3,347.7 451.5,347.6 456.6,347.5 461.8,347.7 466.9,347.5 472.1,347.5 477.2,347.5 482.4,347.5 487.6,347.5 492.7,347.5 497.9,347.5 503.0,347.5 508.2,347.5 513.3,347.6 518.5,347.5 523.6,347.5 528.8,347.5 534.0,347.5"><title>RabbitMQ, round 3, from 14:08:04 UTC</title></polyline>
<polyline class="line" points="436.0,347.7 441.2,347.8 446.3,347.6 451.5,347.7 456.6,347.7 461.8,347.6 466.9,347.7 472.1,347.7 477.2,347.7 482.4,347.5 487.6,347.7 492.7,347.7 497.9,347.7 503.0,347.5 508.2,347.5 513.3,347.5 518.5,347.5 523.7,347.5 528.8,347.6 534.0,347.5"><title>RabbitMQ, round 2, from 12:41:59 UTC</title></polyline>
<path class="window" d="M456.6 366.0H534.0V410.0H456.6z"/>
<path d="M436.0 410.0L534.0 410.0" class="axis"/>
<text x="431.0" y="414.0" class="tick end">0</text>
<path d="M436.0 399.0L534.0 399.0" class="grid"/>
<path d="M436.0 388.0L534.0 388.0" class="grid"/>
<path d="M436.0 377.0L534.0 377.0" class="grid"/>
<path d="M436.0 366.0L534.0 366.0" class="grid"/>
<text x="431.0" y="370.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,379.8 441.2,379.8 446.3,379.8 451.5,379.8 456.6,379.8 461.8,379.8 466.9,379.8 472.1,379.7 477.2,379.7 482.4,379.7 487.6,379.7 492.7,379.7 497.9,379.7 503.0,379.7 508.2,379.7 513.3,379.7 518.5,379.7 523.6,379.7 528.8,379.7 534.0,379.7"><title>Apache RocketMQ, round 1, from 08:21:51 UTC</title></polyline>
<polyline class="line more" points="436.0,379.8 441.2,379.8 446.3,379.6 451.5,379.6 456.6,379.6 461.8,379.6 466.9,379.5 472.1,379.5 477.2,379.5 482.4,379.5 487.6,379.5 492.7,379.6 497.9,379.6 503.0,379.6 508.2,379.6 513.3,379.6 518.5,379.6 523.6,379.6 528.8,379.6 534.0,379.6"><title>Apache RocketMQ, round 3, from 14:10:44 UTC</title></polyline>
<polyline class="line" points="436.0,379.7 441.2,379.7 446.3,379.7 451.5,379.7 456.6,379.7 461.8,379.7 466.9,379.7 472.1,379.7 477.2,379.7 482.4,379.6 487.6,379.6 492.7,379.6 497.9,379.6 503.0,379.6 508.2,379.6 513.3,379.6 518.5,379.6 523.6,379.6 528.8,379.6 534.0,379.6"><title>Apache RocketMQ, round 2, from 12:44:40 UTC</title></polyline>
<path class="window" d="M456.6 426.0H534.0V470.0H456.6z"/>
<path d="M436.0 470.0L534.0 470.0" class="axis"/>
<text x="431.0" y="474.0" class="tick end">0</text>
<path d="M436.0 459.0L534.0 459.0" class="grid"/>
<path d="M436.0 448.0L534.0 448.0" class="grid"/>
<path d="M436.0 437.0L534.0 437.0" class="grid"/>
<path d="M436.0 426.0L534.0 426.0" class="grid"/>
<text x="431.0" y="430.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,468.7 441.2,468.6 446.3,468.6 451.5,468.5 456.6,468.5 461.8,468.4 466.9,468.4 472.1,468.4 477.2,468.3 482.4,468.2 487.6,468.1 492.7,468.0 497.9,468.0 503.0,467.9 508.2,467.9 513.3,467.9 518.5,467.9 523.6,467.9 528.8,467.8 534.0,467.8"><title>NATS JetStream, round 1, from 08:19:45 UTC</title></polyline>
<polyline class="line more" points="436.0,468.6 441.2,468.5 446.3,468.4 451.5,468.4 456.6,468.4 461.8,468.3 466.9,468.3 472.1,468.3 477.2,468.3 482.4,468.2 487.6,468.1 492.7,468.1 497.9,468.0 503.0,468.0 508.2,468.0 513.3,468.0 518.5,468.0 523.6,468.0 528.8,468.0 534.0,468.0"><title>NATS JetStream, round 3, from 14:08:40 UTC</title></polyline>
<polyline class="line" points="436.0,468.4 441.2,468.4 446.3,468.4 451.5,468.4 456.6,468.4 461.8,468.3 466.9,468.2 472.1,468.2 477.2,468.2 482.4,468.1 487.6,468.1 492.7,468.1 497.9,468.1 503.0,467.9 508.2,467.9 513.3,467.9 518.5,467.9 523.6,468.0 528.8,468.0 534.0,468.0"><title>NATS JetStream, round 2, from 12:42:35 UTC</title></polyline>
<text x="436.0" y="486.0" class="tick">0 s</text>
<text x="534.0" y="486.0" class="tick end">19 s</text>
<text x="576.0" y="38.0" class="measure">Disk writes</text>
<text x="576.0" y="53.0" class="unit">MB/s</text>
<path class="window" d="M596.6 66.0H674.0V110.0H596.6z"/>
<path d="M576.0 110.0L674.0 110.0" class="axis"/>
<text x="571.0" y="114.0" class="tick end">0</text>
<path d="M576.0 99.0L674.0 99.0" class="grid"/>
<path d="M576.0 88.0L674.0 88.0" class="grid"/>
<path d="M576.0 77.0L674.0 77.0" class="grid"/>
<path d="M576.0 66.0L674.0 66.0" class="grid"/>
<text x="571.0" y="70.0" class="tick end">800</text>
<polyline class="line own more" points="576.0,103.9 581.2,103.9 586.3,103.9 591.5,103.9 596.7,103.9 601.8,75.7 606.9,76.2 612.1,77.8 617.2,77.9 622.4,80.2 627.6,77.9 632.7,76.7 637.9,78.8 643.0,81.8 648.2,84.7 653.3,82.3 658.5,82.8 663.6,83.9 668.8,80.2 674.0,78.6"><title>Deras, round 2, from 17:49:10 UTC</title></polyline>
<polyline class="line own more" points="576.0,103.8 581.2,103.9 586.3,103.9 591.5,103.9 596.6,103.7 601.8,75.3 606.9,78.7 612.1,80.4 617.3,76.6 622.4,77.6 627.6,75.9 632.7,79.2 637.9,75.9 643.0,84.1 648.2,76.6 653.3,78.4 658.5,75.1 663.6,77.9 668.8,78.9 674.0,81.7"><title>Deras, round 3, from 17:54:36 UTC</title></polyline>
<polyline class="line own" points="576.0,103.8 581.2,103.9 586.3,103.8 591.5,103.8 596.6,103.8 601.8,76.0 606.9,76.4 612.1,76.2 617.2,77.5 622.4,77.4 627.6,82.1 632.7,80.8 637.9,80.6 643.0,82.6 648.2,79.1 653.3,76.0 658.5,80.0 663.7,81.2 668.8,82.1 674.0,83.8"><title>Deras, round 1, from 17:39:29 UTC</title></polyline>
<path class="window" d="M596.6 126.0H674.0V170.0H596.6z"/>
<path d="M576.0 170.0L674.0 170.0" class="axis"/>
<text x="571.0" y="174.0" class="tick end">0</text>
<path d="M576.0 159.0L674.0 159.0" class="grid"/>
<path d="M576.0 148.0L674.0 148.0" class="grid"/>
<path d="M576.0 137.0L674.0 137.0" class="grid"/>
<path d="M576.0 126.0L674.0 126.0" class="grid"/>
<text x="571.0" y="130.0" class="tick end">800</text>
<polyline class="line more" points="576.0,164.0 581.2,163.7 586.3,163.9 591.5,163.8 596.6,163.4 601.8,147.4 607.0,147.6 612.1,145.2 617.3,149.3 622.4,148.7 627.6,146.9 632.7,148.6 637.9,144.5 643.1,147.6 648.2,146.3 653.3,146.2 658.5,147.7 663.7,147.8 668.8,146.9 674.0,147.8"><title>Apache Kafka, round 1, from 17:40:31 UTC</title></polyline>
<polyline class="line more" points="576.0,163.8 581.2,163.8 586.3,163.8 591.5,163.8 596.6,163.6 601.8,140.7 607.0,142.1 612.1,144.4 617.3,142.4 622.4,138.9 627.6,140.3 632.7,137.1 637.9,141.6 643.1,138.9 648.3,143.7 653.4,142.6 658.5,140.4 663.7,139.7 668.8,138.6 674.0,142.3"><title>Apache Kafka, round 3, from 17:55:37 UTC</title></polyline>
<polyline class="line" points="576.0,163.8 581.2,163.8 586.3,163.8 591.5,163.8 596.6,163.8 601.8,145.2 607.0,147.8 612.1,146.3 617.3,147.8 622.4,147.6 627.6,148.1 632.7,150.0 637.9,144.6 643.0,145.7 648.2,146.2 653.3,142.7 658.5,141.9 663.7,141.4 668.8,142.8 674.0,141.3"><title>Apache Kafka, round 2, from 17:46:09 UTC</title></polyline>
<path class="window" d="M596.6 186.0H674.0V230.0H596.6z"/>
<path d="M576.0 230.0L674.0 230.0" class="axis"/>
<text x="571.0" y="234.0" class="tick end">0</text>
<path d="M576.0 219.0L674.0 219.0" class="grid"/>
<path d="M576.0 208.0L674.0 208.0" class="grid"/>
<path d="M576.0 197.0L674.0 197.0" class="grid"/>
<path d="M576.0 186.0L674.0 186.0" class="grid"/>
<text x="571.0" y="190.0" class="tick end">800</text>
<polyline class="line more" points="576.0,210.1 581.2,223.8 586.3,224.3 591.5,209.6 596.6,224.3 601.8,207.9 606.9,222.7 612.1,208.0 617.2,222.9 622.4,207.8 627.6,222.6 632.7,207.8 637.9,223.1 643.0,223.8 648.2,209.0 653.3,224.2 658.5,209.5 663.6,223.8 668.8,224.0 674.0,210.2"><title>Apache Pulsar, round 2, from 12:43:36 UTC</title></polyline>
<polyline class="line more" points="576.0,211.4 581.2,222.5 586.3,224.3 591.5,209.5 596.6,224.3 601.8,207.4 606.9,222.8 612.1,207.8 617.2,222.6 622.4,208.2 627.6,221.1 632.7,207.8 637.9,222.8 643.0,209.0 648.2,222.0 653.3,208.4 658.5,221.5 663.6,208.4 668.8,222.4 674.0,207.8"><title>Apache Pulsar, round 3, from 14:09:41 UTC</title></polyline>
<polyline class="line" points="576.0,210.7 581.2,222.8 586.3,224.3 591.5,209.8 596.6,224.3 601.8,216.0 606.9,216.0 612.1,223.2 617.3,208.2 622.4,222.4 627.6,208.3 632.7,221.5 637.9,208.1 643.0,222.7 648.2,209.8 653.3,222.9 658.5,208.8 663.6,222.5 668.8,210.0 674.0,223.4"><title>Apache Pulsar, round 1, from 08:20:48 UTC</title></polyline>
<path class="window" d="M596.6 246.0H674.0V290.0H596.6z"/>
<path d="M576.0 290.0L674.0 290.0" class="axis"/>
<text x="571.0" y="294.0" class="tick end">0</text>
<path d="M576.0 279.0L674.0 279.0" class="grid"/>
<path d="M576.0 268.0L674.0 268.0" class="grid"/>
<path d="M576.0 257.0L674.0 257.0" class="grid"/>
<path d="M576.0 246.0L674.0 246.0" class="grid"/>
<text x="571.0" y="250.0" class="tick end">800</text>
<polyline class="line more" points="576.0,286.0 581.2,286.3 586.3,273.6 591.5,274.5 596.6,281.9 601.8,286.0 606.9,286.3 612.1,286.0 617.2,286.1 622.4,286.3 627.6,286.1 632.7,286.0 637.9,285.9 643.0,285.9 648.2,279.1 653.3,274.6 658.5,275.8 663.6,286.4 668.8,286.1 674.0,286.1"><title>Redis Streams, round 1, from 08:22:46 UTC</title></polyline>
<polyline class="line more" points="576.0,286.1 581.2,286.5 586.3,273.9 591.5,273.0 596.6,282.4 601.8,285.6 606.9,285.8 612.1,285.5 617.2,285.8 622.4,285.4 627.6,285.6 632.7,285.1 637.9,285.1 643.0,275.2 648.2,269.0 653.3,284.5 658.5,285.2 663.6,285.6 668.8,285.3 674.0,285.2"><title>Redis Streams, round 3, from 14:11:43 UTC</title></polyline>
<polyline class="line" points="576.0,285.7 581.2,280.2 586.3,273.3 591.5,275.9 596.6,286.0 601.8,285.3 606.9,285.5 612.1,285.8 617.2,285.9 622.4,286.5 627.6,285.8 632.7,285.7 637.9,285.2 643.0,275.5 648.2,269.8 653.3,284.0 658.5,285.8 663.6,285.8 668.8,286.1 674.0,285.9"><title>Redis Streams, round 2, from 12:45:36 UTC</title></polyline>
<path class="window" d="M596.6 306.0H674.0V350.0H596.6z"/>
<path d="M576.0 350.0L674.0 350.0" class="axis"/>
<text x="571.0" y="354.0" class="tick end">0</text>
<path d="M576.0 339.0L674.0 339.0" class="grid"/>
<path d="M576.0 328.0L674.0 328.0" class="grid"/>
<path d="M576.0 317.0L674.0 317.0" class="grid"/>
<path d="M576.0 306.0L674.0 306.0" class="grid"/>
<text x="571.0" y="310.0" class="tick end">800</text>
<polyline class="line more" points="576.0,348.3 581.2,347.6 586.3,348.2 591.5,348.3 596.6,348.1 601.8,348.3 606.9,348.2 612.1,348.2 617.2,348.2 622.4,348.3 627.6,348.3 632.7,348.3 637.9,348.3 643.0,348.0 648.2,348.4 653.3,348.3 658.5,348.2 663.6,348.2 668.8,348.2 674.0,348.2"><title>RabbitMQ, round 1, from 08:19:10 UTC</title></polyline>
<polyline class="line more" points="576.0,347.7 581.2,348.3 586.3,348.1 591.5,348.0 596.6,348.0 601.8,348.1 606.9,348.0 612.1,348.2 617.2,348.0 622.4,348.1 627.6,347.8 632.7,348.0 637.9,348.0 643.0,348.2 648.2,348.0 653.3,348.1 658.5,348.1 663.6,348.2 668.8,348.1 674.0,348.2"><title>RabbitMQ, round 3, from 14:08:04 UTC</title></polyline>
<polyline class="line" points="576.0,348.2 581.2,347.2 586.3,348.1 591.5,348.1 596.6,348.1 601.8,348.2 606.9,348.1 612.1,348.3 617.2,348.1 622.4,348.2 627.6,348.1 632.7,348.2 637.9,347.4 643.0,348.2 648.2,348.2 653.3,348.1 658.5,348.3 663.7,348.4 668.8,348.3 674.0,348.2"><title>RabbitMQ, round 2, from 12:41:59 UTC</title></polyline>
<path class="window" d="M596.6 366.0H674.0V410.0H596.6z"/>
<path d="M576.0 410.0L674.0 410.0" class="axis"/>
<text x="571.0" y="414.0" class="tick end">0</text>
<path d="M576.0 399.0L674.0 399.0" class="grid"/>
<path d="M576.0 388.0L674.0 388.0" class="grid"/>
<path d="M576.0 377.0L674.0 377.0" class="grid"/>
<path d="M576.0 366.0L674.0 366.0" class="grid"/>
<text x="571.0" y="370.0" class="tick end">800</text>
<polyline class="line more" points="576.0,402.0 581.2,402.5 586.3,402.5 591.5,402.9 596.6,402.8 601.8,401.6 606.9,404.2 612.1,405.3 617.2,403.9 622.4,403.4 627.6,403.0 632.7,402.3 637.9,401.6 643.0,401.1 648.2,401.9 653.3,400.4 658.5,400.8 663.6,399.9 668.8,399.1 674.0,400.2"><title>Apache RocketMQ, round 1, from 08:21:51 UTC</title></polyline>
<polyline class="line more" points="576.0,401.7 581.2,402.1 586.3,401.5 591.5,401.7 596.6,401.0 601.8,400.6 606.9,400.9 612.1,400.5 617.2,399.0 622.4,398.2 627.6,398.5 632.7,398.2 637.9,397.9 643.0,398.4 648.2,399.6 653.3,398.5 658.5,398.5 663.6,399.0 668.8,398.1 674.0,397.6"><title>Apache RocketMQ, round 3, from 14:10:44 UTC</title></polyline>
<polyline class="line" points="576.0,402.5 581.2,401.5 586.3,401.9 591.5,402.7 596.6,402.6 601.8,401.3 606.9,401.3 612.1,401.7 617.2,400.8 622.4,401.6 627.6,400.8 632.7,402.0 637.9,399.6 643.0,399.5 648.2,400.6 653.3,399.2 658.5,399.8 663.6,399.7 668.8,398.2 674.0,399.0"><title>Apache RocketMQ, round 2, from 12:44:40 UTC</title></polyline>
<path class="window" d="M596.6 426.0H674.0V470.0H596.6z"/>
<path d="M576.0 470.0L674.0 470.0" class="axis"/>
<text x="571.0" y="474.0" class="tick end">0</text>
<path d="M576.0 459.0L674.0 459.0" class="grid"/>
<path d="M576.0 448.0L674.0 448.0" class="grid"/>
<path d="M576.0 437.0L674.0 437.0" class="grid"/>
<path d="M576.0 426.0L674.0 426.0" class="grid"/>
<text x="571.0" y="430.0" class="tick end">800</text>
<polyline class="line more" points="576.0,468.5 581.2,468.5 586.3,468.7 591.5,468.5 596.6,468.3 601.8,468.3 606.9,468.4 612.1,468.4 617.2,468.4 622.4,468.5 627.6,468.4 632.7,468.5 637.9,468.5 643.0,468.6 648.2,468.7 653.3,468.5 658.5,468.4 663.6,468.9 668.8,468.6 674.0,468.8"><title>NATS JetStream, round 1, from 08:19:45 UTC</title></polyline>
<polyline class="line more" points="576.0,468.4 581.2,468.3 586.3,468.4 591.5,468.5 596.6,468.3 601.8,468.4 606.9,468.4 612.1,468.5 617.2,468.2 622.4,468.3 627.6,468.6 632.7,468.5 637.9,468.5 643.0,468.5 648.2,468.5 653.3,468.6 658.5,468.6 663.6,468.5 668.8,468.7 674.0,468.4"><title>NATS JetStream, round 3, from 14:08:40 UTC</title></polyline>
<polyline class="line" points="576.0,468.4 581.2,468.3 586.3,468.3 591.5,468.3 596.6,468.3 601.8,468.2 606.9,468.4 612.1,468.3 617.2,468.3 622.4,468.5 627.6,468.7 632.7,468.4 637.9,468.3 643.0,468.6 648.2,468.4 653.3,468.4 658.5,468.4 663.6,468.4 668.8,468.3 674.0,468.5"><title>NATS JetStream, round 2, from 12:42:35 UTC</title></polyline>
<text x="576.0" y="486.0" class="tick">0 s</text>
<text x="674.0" y="486.0" class="tick end">19 s</text>
<text x="716.0" y="38.0" class="measure">Load CPU</text>
<text x="716.0" y="53.0" class="unit">CPUs of 2</text>
<path class="window" d="M736.6 66.0H814.0V110.0H736.6z"/>
<path d="M716.0 110.0L814.0 110.0" class="axis"/>
<text x="711.0" y="114.0" class="tick end">0</text>
<path d="M716.0 88.0L814.0 88.0" class="grid"/>
<path d="M716.0 66.0L814.0 66.0" class="grid"/>
<text x="711.0" y="70.0" class="tick end">2</text>
<polyline class="line own more" points="716.0,97.0 721.2,97.2 726.3,97.0 731.5,96.8 736.7,96.9 741.8,73.5 746.9,71.5 752.1,71.9 757.2,71.3 762.4,72.2 767.6,71.3 772.7,73.2 777.9,72.8 783.0,72.4 788.2,76.6 793.3,74.6 798.5,75.5 803.6,74.4 808.8,72.2 814.0,72.2"><title>Deras, round 2, from 17:49:10 UTC</title></polyline>
<polyline class="line own more" points="716.0,97.2 721.2,97.2 726.3,97.5 731.5,98.6 736.6,96.4 741.8,73.3 746.9,71.3 752.1,72.2 757.3,71.1 762.4,71.3 767.6,71.7 772.7,72.6 777.9,71.3 783.0,77.9 788.2,74.3 793.3,72.8 798.5,72.2 803.6,74.1 808.8,75.0 814.0,77.0"><title>Deras, round 3, from 17:54:36 UTC</title></polyline>
<polyline class="line own" points="716.0,97.2 721.2,97.7 726.3,97.0 731.5,97.2 736.6,97.5 741.8,72.4 746.9,72.2 752.1,73.7 757.2,74.1 762.4,73.3 767.6,74.4 772.7,71.5 777.9,71.1 783.0,73.5 788.2,73.2 793.3,71.1 798.5,73.9 803.7,73.5 808.8,75.7 814.0,74.6"><title>Deras, round 1, from 17:39:29 UTC</title></polyline>
<path class="window" d="M736.6 126.0H814.0V170.0H736.6z"/>
<path d="M716.0 170.0L814.0 170.0" class="axis"/>
<text x="711.0" y="174.0" class="tick end">0</text>
<path d="M716.0 148.0L814.0 148.0" class="grid"/>
<path d="M716.0 126.0L814.0 126.0" class="grid"/>
<text x="711.0" y="130.0" class="tick end">2</text>
<polyline class="line more" points="716.0,140.1 721.2,141.5 726.3,140.7 731.5,147.6 736.6,148.0 741.8,127.7 747.0,126.8 752.1,126.5 757.3,127.9 762.4,127.9 767.6,126.5 772.7,126.9 777.9,126.8 783.1,127.4 788.2,127.4 793.3,126.0 798.5,128.0 803.7,128.4 808.8,127.8 814.0,126.3"><title>Apache Kafka, round 1, from 17:40:31 UTC</title></polyline>
<polyline class="line more" points="716.0,145.8 721.2,150.4 726.3,150.9 731.5,152.4 736.6,150.0 741.8,126.3 747.0,126.0 752.1,127.5 757.3,128.7 762.4,126.0 767.6,127.1 772.7,126.0 777.9,127.8 783.1,127.3 788.3,127.0 793.4,126.0 798.5,127.5 803.7,126.0 808.8,127.4 814.0,127.7"><title>Apache Kafka, round 3, from 17:55:37 UTC</title></polyline>
<polyline class="line" points="716.0,146.0 721.2,147.4 726.3,139.8 731.5,150.0 736.6,150.9 741.8,126.0 747.0,127.1 752.1,126.9 757.3,126.7 762.4,127.7 767.6,126.0 772.7,126.7 777.9,126.4 783.0,126.0 788.2,128.1 793.3,126.0 798.5,127.1 803.7,126.7 808.8,128.4 814.0,126.0"><title>Apache Kafka, round 2, from 17:46:09 UTC</title></polyline>
<path class="window" d="M736.6 186.0H814.0V230.0H736.6z"/>
<path d="M716.0 230.0L814.0 230.0" class="axis"/>
<text x="711.0" y="234.0" class="tick end">0</text>
<path d="M716.0 208.0L814.0 208.0" class="grid"/>
<path d="M716.0 186.0L814.0 186.0" class="grid"/>
<text x="711.0" y="190.0" class="tick end">2</text>
<polyline class="line more" points="716.0,195.9 721.2,193.5 726.3,190.8 731.5,194.1 736.6,192.4 741.8,191.1 746.9,190.2 752.1,188.7 757.2,192.6 762.4,188.9 767.6,192.2 772.7,189.7 777.9,189.8 783.0,189.5 788.2,194.4 793.3,189.1 798.5,192.8 803.6,191.5 808.8,190.6 814.0,196.3"><title>Apache Pulsar, round 2, from 12:43:36 UTC</title></polyline>
<polyline class="line more" points="716.0,193.5 721.2,195.2 726.3,192.6 731.5,193.5 736.6,191.9 741.8,191.3 746.9,189.8 752.1,192.1 757.2,189.5 762.4,192.7 767.6,188.4 772.7,191.3 777.9,188.0 783.0,193.5 788.2,188.0 793.3,193.5 798.5,188.6 803.6,193.7 808.8,188.0 814.0,188.9"><title>Apache Pulsar, round 3, from 14:09:41 UTC</title></polyline>
<polyline class="line" points="716.0,192.0 721.2,194.3 726.3,191.7 731.5,194.1 736.6,189.5 741.8,188.1 746.9,192.3 752.1,188.0 757.3,193.5 762.4,188.4 767.6,192.6 772.7,188.2 777.9,191.9 783.0,188.9 788.2,196.6 793.3,188.4 798.5,195.5 803.6,188.0 808.8,188.4 814.0,192.4"><title>Apache Pulsar, round 1, from 08:20:48 UTC</title></polyline>
<path class="window" d="M736.6 246.0H814.0V290.0H736.6z"/>
<path d="M716.0 290.0L814.0 290.0" class="axis"/>
<text x="711.0" y="294.0" class="tick end">0</text>
<path d="M716.0 268.0L814.0 268.0" class="grid"/>
<path d="M716.0 246.0L814.0 246.0" class="grid"/>
<text x="711.0" y="250.0" class="tick end">2</text>
<polyline class="line more" points="716.0,262.9 721.2,263.2 726.3,268.0 731.5,267.4 736.6,266.9 741.8,262.5 746.9,263.8 752.1,262.5 757.2,262.5 762.4,263.4 767.6,262.5 772.7,262.3 777.9,262.3 783.0,262.7 788.2,265.6 793.3,268.2 798.5,268.9 803.6,266.7 808.8,263.6 814.0,262.5"><title>Redis Streams, round 1, from 08:22:46 UTC</title></polyline>
<polyline class="line more" points="716.0,265.8 721.2,267.8 726.3,267.8 731.5,268.4 736.6,268.7 741.8,263.2 746.9,264.5 752.1,263.6 757.2,264.9 762.4,262.3 767.6,264.0 772.7,261.6 777.9,261.6 783.0,266.9 788.2,268.0 793.3,270.6 798.5,262.3 803.6,263.6 808.8,263.2 814.0,261.6"><title>Redis Streams, round 3, from 14:11:43 UTC</title></polyline>
<polyline class="line" points="716.0,262.1 721.2,266.7 726.3,268.4 731.5,269.1 736.6,265.4 741.8,262.1 746.9,262.9 752.1,263.2 757.2,263.6 762.4,266.7 767.6,263.6 772.7,262.5 777.9,261.4 783.0,268.4 788.2,269.3 793.3,269.5 798.5,262.9 803.6,262.3 808.8,263.6 814.0,263.4"><title>Redis Streams, round 2, from 12:45:36 UTC</title></polyline>
<path class="window" d="M736.6 306.0H814.0V350.0H736.6z"/>
<path d="M716.0 350.0L814.0 350.0" class="axis"/>
<text x="711.0" y="354.0" class="tick end">0</text>
<path d="M716.0 328.0L814.0 328.0" class="grid"/>
<path d="M716.0 306.0L814.0 306.0" class="grid"/>
<text x="711.0" y="310.0" class="tick end">2</text>
<polyline class="line more" points="716.0,322.3 721.2,321.4 726.3,319.2 731.5,322.5 736.6,319.0 741.8,320.9 746.9,321.2 752.1,322.1 757.2,320.5 762.4,321.2 767.6,321.3 772.7,320.5 777.9,319.6 783.0,321.9 788.2,322.5 793.3,320.3 798.5,320.5 803.6,321.6 808.8,321.0 814.0,320.3"><title>RabbitMQ, round 1, from 08:19:10 UTC</title></polyline>
<polyline class="line more" points="716.0,325.1 721.2,322.3 726.3,323.2 731.5,321.8 736.6,320.5 741.8,322.1 746.9,321.2 752.1,323.6 757.2,321.2 762.4,322.8 767.6,323.5 772.7,324.3 777.9,322.1 783.0,323.0 788.2,323.6 793.3,322.3 798.5,322.9 803.6,321.6 808.8,321.4 814.0,323.8"><title>RabbitMQ, round 3, from 14:08:04 UTC</title></polyline>
<polyline class="line" points="716.0,321.4 721.2,323.2 726.3,322.7 731.5,322.7 736.6,323.4 741.8,322.3 746.9,321.6 752.1,320.7 757.2,321.6 762.4,321.6 767.6,322.5 772.7,320.7 777.9,322.4 783.0,321.3 788.2,322.7 793.3,320.1 798.5,322.5 803.7,321.6 808.8,322.3 814.0,321.4"><title>RabbitMQ, round 2, from 12:41:59 UTC</title></polyline>
<path class="window" d="M736.6 366.0H814.0V410.0H736.6z"/>
<path d="M716.0 410.0L814.0 410.0" class="axis"/>
<text x="711.0" y="414.0" class="tick end">0</text>
<path d="M716.0 388.0L814.0 388.0" class="grid"/>
<path d="M716.0 366.0L814.0 366.0" class="grid"/>
<text x="711.0" y="370.0" class="tick end">2</text>
<polyline class="line more" points="716.0,403.6 721.2,403.6 726.3,403.6 731.5,403.8 736.6,403.4 741.8,403.2 746.9,404.5 752.1,404.7 757.2,404.1 762.4,403.8 767.6,403.0 772.7,403.4 777.9,402.7 783.0,402.5 788.2,403.0 793.3,402.5 798.5,402.1 803.6,402.3 808.8,401.4 814.0,402.1"><title>Apache RocketMQ, round 1, from 08:21:51 UTC</title></polyline>
<polyline class="line more" points="716.0,404.5 721.2,404.5 726.3,404.3 731.5,404.9 736.6,403.8 741.8,403.6 746.9,403.6 752.1,403.4 757.2,403.8 762.4,403.6 767.6,403.8 772.7,403.4 777.9,403.2 783.0,403.2 788.2,403.4 793.3,401.6 798.5,403.0 803.6,403.0 808.8,402.7 814.0,402.7"><title>Apache RocketMQ, round 3, from 14:10:44 UTC</title></polyline>
<polyline class="line" points="716.0,404.1 721.2,403.8 726.3,403.6 731.5,404.1 736.6,403.8 741.8,403.2 746.9,403.2 752.1,403.4 757.2,403.2 762.4,403.2 767.6,403.0 772.7,403.4 777.9,402.1 783.0,401.9 788.2,402.5 793.3,401.6 798.5,402.3 803.6,401.9 808.8,401.6 814.0,401.6"><title>Apache RocketMQ, round 2, from 12:44:40 UTC</title></polyline>
<path class="window" d="M736.6 426.0H814.0V470.0H736.6z"/>
<path d="M716.0 470.0L814.0 470.0" class="axis"/>
<text x="711.0" y="474.0" class="tick end">0</text>
<path d="M716.0 448.0L814.0 448.0" class="grid"/>
<path d="M716.0 426.0L814.0 426.0" class="grid"/>
<text x="711.0" y="430.0" class="tick end">2</text>
<polyline class="line more" points="716.0,467.6 721.2,466.5 726.3,467.8 731.5,466.3 736.6,467.6 741.8,466.7 746.9,468.0 752.1,465.2 757.2,466.9 762.4,467.4 767.6,467.4 772.7,465.6 777.9,461.6 783.0,463.0 788.2,461.9 793.3,461.9 798.5,462.1 803.6,462.3 808.8,462.3 814.0,462.5"><title>NATS JetStream, round 1, from 08:19:45 UTC</title></polyline>
<polyline class="line more" points="716.0,467.4 721.2,467.1 726.3,466.3 731.5,467.8 736.6,466.5 741.8,468.0 746.9,466.5 752.1,467.8 757.2,466.9 762.4,465.4 767.6,462.5 772.7,463.0 777.9,462.7 783.0,462.7 788.2,462.7 793.3,462.7 798.5,463.2 803.6,462.7 808.8,463.4 814.0,463.0"><title>NATS JetStream, round 3, from 14:08:40 UTC</title></polyline>
<polyline class="line" points="716.0,466.3 721.2,466.5 726.3,467.8 731.5,466.7 736.6,466.5 741.8,467.6 746.9,466.9 752.1,466.3 757.2,467.6 762.4,463.6 767.6,461.6 772.7,462.5 777.9,462.5 783.0,463.0 788.2,462.3 793.3,463.0 798.5,462.5 803.6,462.7 808.8,462.7 814.0,463.0"><title>NATS JetStream, round 2, from 12:42:35 UTC</title></polyline>
<text x="716.0" y="486.0" class="tick">0 s</text>
<text x="814.0" y="486.0" class="tick end">19 s</text>
<text x="0.0" y="80.0" class="strip">Deras</text>
<text x="0.0" y="96.0" class="unit">17:39, 17:49, 17:54</text>
<text x="0.0" y="140.0" class="strip">Apache Kafka</text>
<text x="0.0" y="156.0" class="unit">17:40, 17:46, 17:55</text>
<text x="0.0" y="200.0" class="strip">Apache Pulsar</text>
<text x="0.0" y="216.0" class="unit">08:20, 12:43, 14:09</text>
<text x="0.0" y="260.0" class="strip">Redis Streams</text>
<text x="0.0" y="276.0" class="unit">08:22, 12:45, 14:11</text>
<text x="0.0" y="320.0" class="strip">RabbitMQ</text>
<text x="0.0" y="336.0" class="unit">08:19, 12:41, 14:08</text>
<text x="0.0" y="380.0" class="strip">Apache RocketMQ</text>
<text x="0.0" y="396.0" class="unit">08:21, 12:44, 14:10</text>
<text x="0.0" y="440.0" class="strip">NATS JetStream</text>
<text x="0.0" y="456.0" class="unit">08:19, 12:42, 14:08</text>
</svg>
</div>
</figure>

Each line is a round, the middle one drawn strongly, and below each name is when its rounds began (UTC). The shaded part is what the tables measure; before it are the last 4 seconds of the warm-up.

<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 250" role="img" aria-label="Ack p99 at 5,000 messages a second">
<text x="0.0" y="16.0" class="title">Ack p99 at 5,000 messages a second</text>
<text x="136.0" y="52.0" class="name own">Deras</text>
<path class="bar own" d="M148 38.0h9.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-9.0z"><title>Deras: 4.4 ms (runs from 1.6 ms to 4.4 ms)</title></path>
<path d="M152.4 47.0L160.1 47.0" class="range"/>
<path d="M152.4 43.0L152.4 51.0" class="range"/>
<path d="M160.1 43.0L160.1 51.0" class="range"/>
<text x="170.1" y="52.0" class="value">4.4 ms</text>
<text x="136.0" y="82.0" class="name">RabbitMQ</text>
<path class="bar" d="M148 68.0h11.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-11.4z"><title>RabbitMQ: 5.2 ms (runs from 4.9 ms to 8.5 ms)</title></path>
<path d="M161.5 77.0L171.5 77.0" class="range"/>
<path d="M161.5 73.0L161.5 81.0" class="range"/>
<path d="M171.5 73.0L171.5 81.0" class="range"/>
<text x="181.5" y="82.0" class="value">5.2 ms</text>
<text x="136.0" y="112.0" class="name">Redis Streams</text>
<path class="bar" d="M148 98.0h14.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-14.0z"><title>Redis Streams: 6.2 ms (runs from 5.0 ms to 6.9 ms)</title></path>
<path d="M161.7 107.0L167.0 107.0" class="range"/>
<path d="M161.7 103.0L161.7 111.0" class="range"/>
<path d="M167.0 103.0L167.0 111.0" class="range"/>
<text x="177.0" y="112.0" class="value">6.2 ms</text>
<text x="136.0" y="142.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 128.0h22.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-22.4z"><title>Apache Pulsar: 9.2 ms (runs from 7.7 ms to 9.8 ms)</title></path>
<path d="M169.3 137.0L175.0 137.0" class="range"/>
<path d="M169.3 133.0L169.3 141.0" class="range"/>
<path d="M175.0 133.0L175.0 141.0" class="range"/>
<text x="185.0" y="142.0" class="value">9.2 ms</text>
<text x="136.0" y="172.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 158.0h111.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-111.5z"><title>Apache Kafka: 42 ms (runs from 21 ms to 52 ms)</title></path>
<path d="M204.6 167.0L290.6 167.0" class="range"/>
<path d="M204.6 163.0L204.6 171.0" class="range"/>
<path d="M290.6 163.0L290.6 171.0" class="range"/>
<text x="300.6" y="172.0" class="value">42 ms</text>
<text x="136.0" y="202.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 188.0h266.7a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-266.7z"><title>Apache RocketMQ: 98 ms (runs from 81 ms to 175 ms)</title></path>
<path d="M371.9 197.0L630.0 197.0" class="range"/>
<path d="M371.9 193.0L371.9 201.0" class="range"/>
<path d="M630.0 193.0L630.0 201.0" class="range"/>
<text x="640.0" y="202.0" class="value">98 ms</text>
<text x="136.0" y="232.0" class="name">NATS JetStream</text>
<text x="150.0" y="232.0" class="none">fell behind</text>
<path d="M148.0 32.0L148.0 242.0" class="axis"/>
</svg>
</div>
</figure>


<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 250" role="img" aria-label="CPUs the server uses at 5,000 messages a second">
<text x="0.0" y="16.0" class="title">CPUs the server uses at 5,000 messages a second</text>
<text x="136.0" y="52.0" class="name">Redis Streams</text>
<path class="bar" d="M148 38.0h149.7a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-149.7z"><title>Redis Streams: 0.63 (runs from 0.63 to 0.63)</title></path>
<path d="M300.7 47.0L302.5 47.0" class="range"/>
<path d="M300.7 43.0L300.7 51.0" class="range"/>
<path d="M302.5 43.0L302.5 51.0" class="range"/>
<text x="312.5" y="52.0" class="value">0.63</text>
<text x="136.0" y="82.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 68.0h197.1a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-197.1z"><title>Apache Pulsar: 0.82 (runs from 0.79 to 0.85)</title></path>
<path d="M341.6 77.0L356.1 77.0" class="range"/>
<path d="M341.6 73.0L341.6 81.0" class="range"/>
<path d="M356.1 73.0L356.1 81.0" class="range"/>
<text x="366.1" y="82.0" class="value">0.82</text>
<text x="136.0" y="112.0" class="name own">Deras</text>
<path class="bar own" d="M148 98.0h257.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-257.4z"><title>Deras: 1.07 (runs from 0.92 to 1.07)</title></path>
<path d="M371.3 107.0L409.6 107.0" class="range"/>
<path d="M371.3 103.0L371.3 111.0" class="range"/>
<path d="M409.6 103.0L409.6 111.0" class="range"/>
<text x="419.6" y="112.0" class="value">1.07</text>
<text x="136.0" y="142.0" class="name">RabbitMQ</text>
<path class="bar" d="M148 128.0h373.1a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-373.1z"><title>RabbitMQ: 1.54 (runs from 1.52 to 1.55)</title></path>
<path d="M518.1 137.0L526.4 137.0" class="range"/>
<path d="M518.1 133.0L518.1 141.0" class="range"/>
<path d="M526.4 133.0L526.4 141.0" class="range"/>
<text x="536.4" y="142.0" class="value">1.54</text>
<text x="136.0" y="172.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 158.0h451.7a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-451.7z"><title>Apache Kafka: 1.86 (runs from 1.82 to 1.90)</title></path>
<path d="M592.6 167.0L612.3 167.0" class="range"/>
<path d="M592.6 163.0L592.6 171.0" class="range"/>
<path d="M612.3 163.0L612.3 171.0" class="range"/>
<text x="622.3" y="172.0" class="value">1.86</text>
<text x="136.0" y="202.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 188.0h477.9a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-477.9z"><title>Apache RocketMQ: 1.97 (runs from 1.96 to 1.98)</title></path>
<path d="M627.2 197.0L630.0 197.0" class="range"/>
<path d="M627.2 193.0L627.2 201.0" class="range"/>
<path d="M630.0 193.0L630.0 201.0" class="range"/>
<text x="640.0" y="202.0" class="value">1.97</text>
<text x="136.0" y="232.0" class="name">NATS JetStream</text>
<text x="150.0" y="232.0" class="none">fell behind</text>
<path d="M148.0 32.0L148.0 242.0" class="axis"/>
</svg>
</div>
</figure>


<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 250" role="img" aria-label="Messages a second for each CPU the server used, at full speed">
<text x="0.0" y="16.0" class="title">Messages a second for each CPU the server used, at full speed</text>
<text x="136.0" y="52.0" class="name own">Deras</text>
<path class="bar own" d="M148 38.0h457.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-457.4z"><title>Deras: 344 thousand (runs from 337 thousand to 361 thousand)</title></path>
<path d="M598.3 47.0L630.0 47.0" class="range"/>
<path d="M598.3 43.0L598.3 51.0" class="range"/>
<path d="M630.0 43.0L630.0 51.0" class="range"/>
<text x="640.0" y="52.0" class="value">344 thousand</text>
<text x="136.0" y="82.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 68.0h300.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-300.0z"><title>Apache Kafka: 227 thousand (runs from 211 thousand to 265 thousand)</title></path>
<path d="M429.6 77.0L502.0 77.0" class="range"/>
<path d="M429.6 73.0L429.6 81.0" class="range"/>
<path d="M502.0 73.0L502.0 81.0" class="range"/>
<text x="512.0" y="82.0" class="value">227 thousand</text>
<text x="136.0" y="112.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 98.0h109.2a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-109.2z"><title>Apache Pulsar: 84 thousand (runs from 80 thousand to 98 thousand)</title></path>
<path d="M254.6 107.0L278.4 107.0" class="range"/>
<path d="M254.6 103.0L254.6 111.0" class="range"/>
<path d="M278.4 103.0L278.4 111.0" class="range"/>
<text x="288.4" y="112.0" class="value">84 thousand</text>
<text x="136.0" y="142.0" class="name">Redis Streams</text>
<path class="bar" d="M148 128.0h88.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-88.5z"><title>Redis Streams: 68 thousand (runs from 62 thousand to 72 thousand)</title></path>
<path d="M231.1 137.0L244.9 137.0" class="range"/>
<path d="M231.1 133.0L231.1 141.0" class="range"/>
<path d="M244.9 133.0L244.9 141.0" class="range"/>
<text x="254.9" y="142.0" class="value">68 thousand</text>
<text x="136.0" y="172.0" class="name">RabbitMQ</text>
<path class="bar" d="M148 158.0h14.2a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-14.2z"><title>RabbitMQ: 13 thousand (runs from 12 thousand to 13 thousand)</title></path>
<path d="M164.7 167.0L165.8 167.0" class="range"/>
<path d="M164.7 163.0L164.7 171.0" class="range"/>
<path d="M165.8 163.0L165.8 171.0" class="range"/>
<text x="175.8" y="172.0" class="value">13 thousand</text>
<text x="136.0" y="202.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 188.0h5.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-5.5z"><title>Apache RocketMQ: 6.3 thousand (runs from 5.3 thousand to 7.4 thousand)</title></path>
<path d="M155.1 197.0L157.9 197.0" class="range"/>
<path d="M155.1 193.0L155.1 201.0" class="range"/>
<path d="M157.9 193.0L157.9 201.0" class="range"/>
<text x="167.9" y="202.0" class="value">6.3 thousand</text>
<text x="136.0" y="232.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 218.0h2.8a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-2.8z"><title>NATS JetStream: 4.4 thousand (runs from 4.1 thousand to 4.6 thousand)</title></path>
<text x="164.2" y="232.0" class="value">4.4 thousand</text>
<path d="M148.0 32.0L148.0 242.0" class="axis"/>
</svg>
</div>
</figure>


<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 250" role="img" aria-label="Memory of the server at the end of a run at full speed">
<text x="0.0" y="16.0" class="title">Memory of the server at the end of a run at full speed</text>
<text x="136.0" y="52.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 38.0h24.7a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-24.7z"><title>NATS JetStream: 186 MiB (runs from 180 MiB to 200 MiB)</title></path>
<path d="M174.8 47.0L177.8 47.0" class="range"/>
<path d="M174.8 43.0L174.8 51.0" class="range"/>
<path d="M177.8 43.0L177.8 51.0" class="range"/>
<text x="187.8" y="52.0" class="value">186 MiB</text>
<text x="136.0" y="82.0" class="name">RabbitMQ</text>
<path class="bar" d="M148 68.0h30.2a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-30.2z"><title>RabbitMQ: 223 MiB (runs from 214 MiB to 229 MiB)</title></path>
<path d="M179.9 77.0L182.1 77.0" class="range"/>
<path d="M179.9 73.0L179.9 81.0" class="range"/>
<path d="M182.1 73.0L182.1 81.0" class="range"/>
<text x="192.1" y="82.0" class="value">223 MiB</text>
<text x="136.0" y="112.0" class="name">Redis Streams</text>
<path class="bar" d="M148 98.0h89.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-89.4z"><title>Redis Streams: 620 MiB (runs from 619 MiB to 620 MiB)</title></path>
<text x="250.4" y="112.0" class="value">620 MiB</text>
<text x="136.0" y="142.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 128.0h173.1a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-173.1z"><title>Apache Kafka: 1,181 MiB (runs from 1,149 MiB to 1,185 MiB)</title></path>
<path d="M319.3 137.0L324.7 137.0" class="range"/>
<path d="M319.3 133.0L319.3 141.0" class="range"/>
<path d="M324.7 133.0L324.7 141.0" class="range"/>
<text x="334.7" y="142.0" class="value">1,181 MiB</text>
<text x="136.0" y="172.0" class="name own">Deras</text>
<path class="bar own" d="M148 158.0h256.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-256.4z"><title>Deras: 1,740 MiB (runs from 1,736 MiB to 1,749 MiB)</title></path>
<path d="M406.8 167.0L408.8 167.0" class="range"/>
<path d="M406.8 163.0L406.8 171.0" class="range"/>
<path d="M408.8 163.0L408.8 171.0" class="range"/>
<text x="418.8" y="172.0" class="value">1,740 MiB</text>
<text x="136.0" y="202.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 188.0h408.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-408.5z"><title>Apache RocketMQ: 2,760 MiB (runs from 2,751 MiB to 2,760 MiB)</title></path>
<path d="M558.1 197.0L559.5 197.0" class="range"/>
<path d="M558.1 193.0L558.1 201.0" class="range"/>
<path d="M559.5 193.0L559.5 201.0" class="range"/>
<text x="569.5" y="202.0" class="value">2,760 MiB</text>
<text x="136.0" y="232.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 218.0h478.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-478.0z"><title>Apache Pulsar: 3,226 MiB (runs from 3,181 MiB to 3,233 MiB)</title></path>
<path d="M622.2 227.0L630.0 227.0" class="range"/>
<path d="M622.2 223.0L622.2 231.0" class="range"/>
<path d="M630.0 223.0L630.0 231.0" class="range"/>
<text x="640.0" y="232.0" class="value">3,226 MiB</text>
<path d="M148.0 32.0L148.0 242.0" class="axis"/>
</svg>
</div>
</figure>


### When more and more comes in

One server after the other gets 10,000 messages a second, then more every 10 seconds, whether it keeps up or not. Latency counts from when a message was due, so a server that stalls cannot hide it. A line ends before the first rate that was too much: less than 99% acknowledged, or consumers more than a second behind.

<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 468" role="img" aria-label="At a worker p99 as the rate rises, each system beside Deras">
<text x="0.0" y="16.0" class="title">At a worker p99 as the rate rises, each system beside Deras</text>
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
<polyline class="line rival" points="46.0,160.0 101.6,163.4 143.7,175.0 185.8,173.9 210.4,154.7 227.9,174.6 252.5,164.1 270.0,151.3"><title>Apache Kafka</title></polyline>
<circle class="line rival" cx="46.0" cy="160.0" r="3"/>
<circle class="line rival" cx="101.6" cy="163.4" r="3"/>
<circle class="line rival" cx="143.7" cy="175.0" r="3"/>
<circle class="line rival" cx="185.8" cy="173.9" r="3"/>
<circle class="line rival" cx="210.4" cy="154.7" r="3"/>
<circle class="line rival" cx="227.9" cy="174.6" r="3"/>
<circle class="line rival" cx="252.5" cy="164.1" r="3"/>
<circle class="line rival" cx="270.0" cy="151.3" r="3"/>
<polyline class="line own" points="46.0,194.7 101.6,188.9 143.7,188.5 185.8,158.4 210.4,182.7 227.9,182.7 252.5,143.1 270.0,132.3"><title>Deras</title></polyline>
<circle class="line own" cx="46.0" cy="194.7" r="3"/>
<circle class="line own" cx="101.6" cy="188.9" r="3"/>
<circle class="line own" cx="143.7" cy="188.5" r="3"/>
<circle class="line own" cx="185.8" cy="158.4" r="3"/>
<circle class="line own" cx="210.4" cy="182.7" r="3"/>
<circle class="line own" cx="227.9" cy="182.7" r="3"/>
<circle class="line own" cx="252.5" cy="143.1" r="3"/>
<circle class="line own" cx="270.0" cy="132.3" r="3"/>
<text x="318.0" y="62.0" class="strip">RabbitMQ</text>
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
<path d="M415.7 70.0L415.7 220.0" class="limit"/>
<polyline class="line rival" points="318.0,161.1 373.6,107.0"><title>RabbitMQ</title></polyline>
<circle class="line rival" cx="318.0" cy="161.1" r="3"/>
<circle class="line rival" cx="373.6" cy="107.0" r="3"/>
<polyline class="line own" points="318.0,194.7 373.6,188.9 415.7,188.5 457.8,158.4 482.4,182.7 499.9,182.7 524.5,143.1 542.0,132.3"><title>Deras</title></polyline>
<circle class="line own" cx="318.0" cy="194.7" r="3"/>
<circle class="line own" cx="373.6" cy="188.9" r="3"/>
<circle class="line own" cx="415.7" cy="188.5" r="3"/>
<circle class="line own" cx="457.8" cy="158.4" r="3"/>
<circle class="line own" cx="482.4" cy="182.7" r="3"/>
<circle class="line own" cx="499.9" cy="182.7" r="3"/>
<circle class="line own" cx="524.5" cy="143.1" r="3"/>
<circle class="line own" cx="542.0" cy="132.3" r="3"/>
<text x="590.0" y="62.0" class="strip">NATS JetStream</text>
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
<path d="M590.0 70.0L590.0 220.0" class="limit"/>
<polyline class="line rival" points=""><title>NATS JetStream</title></polyline>
<polyline class="line own" points="590.0,194.7 645.6,188.9 687.7,188.5 729.8,158.4 754.4,182.7 771.9,182.7 796.5,143.1 814.0,132.3"><title>Deras</title></polyline>
<circle class="line own" cx="590.0" cy="194.7" r="3"/>
<circle class="line own" cx="645.6" cy="188.9" r="3"/>
<circle class="line own" cx="687.7" cy="188.5" r="3"/>
<circle class="line own" cx="729.8" cy="158.4" r="3"/>
<circle class="line own" cx="754.4" cy="182.7" r="3"/>
<circle class="line own" cx="771.9" cy="182.7" r="3"/>
<circle class="line own" cx="796.5" cy="143.1" r="3"/>
<circle class="line own" cx="814.0" cy="132.3" r="3"/>
<text x="46.0" y="270.0" class="strip">Apache Pulsar</text>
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
<path d="M227.9 278.0L227.9 428.0" class="limit"/>
<polyline class="line rival" points="46.0,364.2 101.6,350.3 143.7,346.0 185.8,339.0 210.4,307.3"><title>Apache Pulsar</title></polyline>
<circle class="line rival" cx="46.0" cy="364.2" r="3"/>
<circle class="line rival" cx="101.6" cy="350.3" r="3"/>
<circle class="line rival" cx="143.7" cy="346.0" r="3"/>
<circle class="line rival" cx="185.8" cy="339.0" r="3"/>
<circle class="line rival" cx="210.4" cy="307.3" r="3"/>
<polyline class="line own" points="46.0,402.7 101.6,396.9 143.7,396.5 185.8,366.4 210.4,390.7 227.9,390.7 252.5,351.1 270.0,340.3"><title>Deras</title></polyline>
<circle class="line own" cx="46.0" cy="402.7" r="3"/>
<circle class="line own" cx="101.6" cy="396.9" r="3"/>
<circle class="line own" cx="143.7" cy="396.5" r="3"/>
<circle class="line own" cx="185.8" cy="366.4" r="3"/>
<circle class="line own" cx="210.4" cy="390.7" r="3"/>
<circle class="line own" cx="227.9" cy="390.7" r="3"/>
<circle class="line own" cx="252.5" cy="351.1" r="3"/>
<circle class="line own" cx="270.0" cy="340.3" r="3"/>
<text x="318.0" y="270.0" class="strip">Apache RocketMQ</text>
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
<path d="M318.0 278.0L318.0 428.0" class="limit"/>
<polyline class="line rival" points=""><title>Apache RocketMQ</title></polyline>
<polyline class="line own" points="318.0,402.7 373.6,396.9 415.7,396.5 457.8,366.4 482.4,390.7 499.9,390.7 524.5,351.1 542.0,340.3"><title>Deras</title></polyline>
<circle class="line own" cx="318.0" cy="402.7" r="3"/>
<circle class="line own" cx="373.6" cy="396.9" r="3"/>
<circle class="line own" cx="415.7" cy="396.5" r="3"/>
<circle class="line own" cx="457.8" cy="366.4" r="3"/>
<circle class="line own" cx="482.4" cy="390.7" r="3"/>
<circle class="line own" cx="499.9" cy="390.7" r="3"/>
<circle class="line own" cx="524.5" cy="351.1" r="3"/>
<circle class="line own" cx="542.0" cy="340.3" r="3"/>
<text x="590.0" y="270.0" class="strip">Redis Streams</text>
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
<path d="M729.8 278.0L729.8 428.0" class="limit"/>
<polyline class="line rival" points="590.0,380.4 645.6,357.8 687.7,358.1"><title>Redis Streams</title></polyline>
<circle class="line rival" cx="590.0" cy="380.4" r="3"/>
<circle class="line rival" cx="645.6" cy="357.8" r="3"/>
<circle class="line rival" cx="687.7" cy="358.1" r="3"/>
<polyline class="line own" points="590.0,402.7 645.6,396.9 687.7,396.5 729.8,366.4 754.4,390.7 771.9,390.7 796.5,351.1 814.0,340.3"><title>Deras</title></polyline>
<circle class="line own" cx="590.0" cy="402.7" r="3"/>
<circle class="line own" cx="645.6" cy="396.9" r="3"/>
<circle class="line own" cx="687.7" cy="396.5" r="3"/>
<circle class="line own" cx="729.8" cy="366.4" r="3"/>
<circle class="line own" cx="754.4" cy="390.7" r="3"/>
<circle class="line own" cx="771.9" cy="390.7" r="3"/>
<circle class="line own" cx="796.5" cy="351.1" r="3"/>
<circle class="line own" cx="814.0" cy="340.3" r="3"/>
</svg>
</div>
</figure>


### Catching up with a backlog

Producers send up to 2 million messages of 1 KiB, or as many as they can in a minute, before the first consumer connects. Then the consumers come, while producers go on at a steady pace. All of it fits into memory, so this is not about reading from the disk.

<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 250" role="img" aria-label="Messages of a backlog read in a second">
<text x="0.0" y="16.0" class="title">Messages of a backlog read in a second</text>
<text x="136.0" y="52.0" class="name own">Deras</text>
<path class="bar own" d="M148 38.0h479.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-479.0z"><title>Deras: 731 thousand/s (runs from 731 thousand/s to 731 thousand/s)</title></path>
<text x="640.0" y="52.0" class="value">731 thousand/s</text>
<text x="136.0" y="82.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 68.0h125.2a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-125.2z"><title>Apache Kafka: 195 thousand/s (runs from 195 thousand/s to 195 thousand/s)</title></path>
<text x="286.2" y="82.0" class="value">195 thousand/s</text>
<text x="136.0" y="112.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 98.0h73.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-73.4z"><title>Apache Pulsar: 116 thousand/s (runs from 116 thousand/s to 116 thousand/s)</title></path>
<text x="234.4" y="112.0" class="value">116 thousand/s</text>
<text x="136.0" y="142.0" class="name">Redis Streams</text>
<path class="bar" d="M148 128.0h55.6a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-55.6z"><title>Redis Streams: 89 thousand/s (runs from 89 thousand/s to 89 thousand/s)</title></path>
<text x="216.6" y="142.0" class="value">89 thousand/s</text>
<text x="136.0" y="172.0" class="name">RabbitMQ</text>
<path class="bar" d="M148 158.0h23.3a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-23.3z"><title>RabbitMQ: 40 thousand/s (runs from 40 thousand/s to 40 thousand/s)</title></path>
<text x="184.3" y="172.0" class="value">40 thousand/s</text>
<text x="136.0" y="202.0" class="name">NATS JetStream</text>
<text x="150.0" y="202.0" class="none">did not catch up in 2 minutes</text>
<text x="136.0" y="232.0" class="name">Apache RocketMQ</text>
<text x="150.0" y="232.0" class="none">did not catch up in 2 minutes</text>
<path d="M148.0 32.0L148.0 242.0" class="axis"/>
</svg>
</div>
</figure>

| System | Waiting | Caught up after | Ack p99 before | Ack p99 meanwhile |
| --- | --- | --- | --- | --- |
| Deras | 2.03 million | 2.8 s | 23 ms | 31 ms |
| Apache Kafka | 2.03 million | 10.7 s | 14 ms | 61 ms |
| RabbitMQ | 2.03 million | 58.0 s | 344 ms | 41473 ms |
| NATS JetStream | 389 thousand | never | 301 ms | 29360 ms |
| Apache Pulsar | 2.03 million | 18.2 s | 18 ms | 3343 ms |
| Apache RocketMQ | 2.03 million | never | 4.2 ms | 28 ms |
| Redis Streams | 2.03 million | 23.6 s | 4.3 ms | 8766 ms |

### Killed and started again

The server is killed with `kill -9` under load and started again at once, on the data it left. The clock runs until a new producer has a message acknowledged, so the start of the container and of its runtime counts. Then every message that was acknowledged is looked for. The system keeps what a program wrote before it was killed, so this says nothing about a power cut.

Most of the time of Kafka is a lease. After a kill, its controller takes the broker back once the session of the killed one runs out, after 9 seconds by default (`broker.session.timeout.ms`). In a cluster, other brokers can serve the partitions in that time.

<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 250" role="img" aria-label="Seconds from the kill until a message is acknowledged again">
<text x="0.0" y="16.0" class="title">Seconds from the kill until a message is acknowledged again</text>
<text x="136.0" y="52.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 38.0h7.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-7.5z"><title>NATS JetStream: 0.3 s (runs from 0.3 s to 0.3 s)</title></path>
<text x="168.5" y="52.0" class="value">0.3 s</text>
<text x="136.0" y="82.0" class="name own">Deras</text>
<path class="bar own" d="M148 68.0h7.8a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-7.8z"><title>Deras: 0.3 s (runs from 0.3 s to 0.3 s)</title></path>
<text x="168.8" y="82.0" class="value">0.3 s</text>
<text x="136.0" y="112.0" class="name">Redis Streams</text>
<path class="bar" d="M148 98.0h38.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-38.4z"><title>Redis Streams: 1.2 s (runs from 1.2 s to 1.2 s)</title></path>
<text x="199.4" y="112.0" class="value">1.2 s</text>
<text x="136.0" y="142.0" class="name">RabbitMQ</text>
<path class="bar" d="M148 128.0h127.9a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-127.9z"><title>RabbitMQ: 3.9 s (runs from 3.9 s to 3.9 s)</title></path>
<text x="288.9" y="142.0" class="value">3.9 s</text>
<text x="136.0" y="172.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 158.0h227.6a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-227.6z"><title>Apache RocketMQ: 6.9 s (runs from 6.9 s to 6.9 s)</title></path>
<text x="388.6" y="172.0" class="value">6.9 s</text>
<text x="136.0" y="202.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 188.0h415.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-415.5z"><title>Apache Pulsar: 12.5 s (runs from 12.5 s to 12.5 s)</title></path>
<text x="576.5" y="202.0" class="value">12.5 s</text>
<text x="136.0" y="232.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 218.0h479.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-479.0z"><title>Apache Kafka: 14.4 s (runs from 14.4 s to 14.4 s)</title></path>
<text x="640.0" y="232.0" class="value">14.4 s</text>
<path d="M148.0 32.0L148.0 242.0" class="axis"/>
</svg>
</div>
</figure>

| System | Acknowledges again after | Consumers read again after | Acknowledged | Lost | Came twice |
| --- | --- | --- | --- | --- | --- |
| Deras | 0.3 s | 0.3 s | 100752 | 0 | 14 |
| Apache Kafka | 14.4 s | 13.8 s | 100217 | 0 | 231 |
| RabbitMQ | 3.9 s | 3.9 s | 100193 | 0 | 26 |
| NATS JetStream | 0.3 s | 0.3 s | 98277 | 0 | 15996 |
| Apache Pulsar | 12.5 s | 11.8 s | 100123 | 0 | 4303 |
| Apache RocketMQ | 6.9 s | 6.8 s | 85312 | 0 | 5088 |
| Redis Streams | 1.2 s | 0.4 s | 100238 | 0 | 64 |

## Acknowledged before it is on the disk

A quorum queue of RabbitMQ always syncs first, so it is not in this table.


<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 220" role="img" aria-label="Messages the workers finish in a second">
<text x="0.0" y="16.0" class="title">Messages the workers finish in a second</text>
<text x="136.0" y="52.0" class="name own">Deras</text>
<path class="bar own" d="M148 38.0h468.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-468.4z"><title>Deras: 541 thousand/s (runs from 517 thousand/s to 553 thousand/s)</title></path>
<path d="M598.6 47.0L630.0 47.0" class="range"/>
<path d="M598.6 43.0L598.6 51.0" class="range"/>
<path d="M630.0 43.0L630.0 51.0" class="range"/>
<text x="640.0" y="52.0" class="value">541 thousand/s</text>
<text x="136.0" y="82.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 68.0h432.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-432.5z"><title>Apache Kafka: 500 thousand/s † (runs from 454 thousand/s to 523 thousand/s)</title></path>
<path d="M543.4 77.0L603.4 77.0" class="range"/>
<path d="M543.4 73.0L543.4 81.0" class="range"/>
<path d="M603.4 73.0L603.4 81.0" class="range"/>
<text x="613.4" y="82.0" class="value">500 thousand/s †</text>
<text x="136.0" y="112.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 98.0h118.3a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-118.3z"><title>Apache Pulsar: 139 thousand/s † (runs from 138 thousand/s to 142 thousand/s)</title></path>
<path d="M268.5 107.0L271.7 107.0" class="range"/>
<path d="M268.5 103.0L268.5 111.0" class="range"/>
<path d="M271.7 103.0L271.7 111.0" class="range"/>
<text x="281.7" y="112.0" class="value">139 thousand/s †</text>
<text x="136.0" y="142.0" class="name">Redis Streams</text>
<path class="bar" d="M148 128.0h77.1a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-77.1z"><title>Redis Streams: 92 thousand/s (runs from 85 thousand/s to 102 thousand/s)</title></path>
<path d="M221.8 137.0L236.9 137.0" class="range"/>
<path d="M221.8 133.0L221.8 141.0" class="range"/>
<path d="M236.9 133.0L236.9 141.0" class="range"/>
<text x="246.9" y="142.0" class="value">92 thousand/s</text>
<text x="136.0" y="172.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 158.0h47.8a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-47.8z"><title>NATS JetStream: 58 thousand/s (runs from 58 thousand/s to 58 thousand/s)</title></path>
<text x="208.9" y="172.0" class="value">58 thousand/s</text>
<text x="136.0" y="202.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 188.0h20.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-20.5z"><title>Apache RocketMQ: 27 thousand/s (runs from 26 thousand/s to 28 thousand/s)</title></path>
<path d="M170.7 197.0L172.0 197.0" class="range"/>
<path d="M170.7 193.0L170.7 201.0" class="range"/>
<path d="M172.0 193.0L172.0 201.0" class="range"/>
<text x="182.0" y="202.0" class="value">27 thousand/s</text>
<path d="M148.0 32.0L148.0 212.0" class="axis"/>
</svg>
</div>
</figure>

| System | Finished by the workers | Ack p50 | Ack p99 | At a worker p50 | At a worker p99 | CPUs | Memory |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Deras ‡ | 541 thousand/s (517 to 553) | 0.36 ms | 3.0 ms | 0.47 ms | 4.6 ms | 0.90 | 1726 MiB |
| Apache Kafka ‡ | 500 thousand/s (454 to 523) † | 2.8 ms | 34 ms | 7.1 ms | 53 ms | 1.88 | 1153 MiB |
| Apache Pulsar | 139 thousand/s (138 to 142) † | 3.1 ms | 6.6 ms | 12 ms | 21 ms | 0.76 | 3257 MiB |
| Redis Streams | 92 thousand/s (85 to 102) | 0.28 ms | 1.5 ms | 0.28 ms | 1.5 ms | 0.64 | 625 MiB |
| NATS JetStream | 58 thousand/s | 0.19 ms | 1.2 ms | 0.23 ms | 1.7 ms | 0.86 | 107 MiB |
| Apache RocketMQ | 27 thousand/s (26 to 28) | 8.5 ms | 145 ms | 28 ms | 156 ms | 1.99 | 2791 MiB |

† The producers and workers used all of their CPUs, so the server can do more than this.

‡ Deras and Apache Kafka were measured again later on 2027-01-01, by turns on the same machine and by the same rules, after queues in Deras got faster: this is Deras at commit `9a18e2c`. The runs before had Kafka at 485 thousand messages a second and Deras at 478 thousand, on the disk before the ack.

<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 438" role="img" aria-label="Every second of every round, one system to a row">
<text x="0.0" y="16.0" class="title">Every second of every round, one system to a row</text>
<text x="156.0" y="38.0" class="measure">Messages read</text>
<text x="156.0" y="53.0" class="unit">thousand/s</text>
<path class="window" d="M176.6 66.0H253.9V110.0H176.6z"/>
<path d="M156.0 110.0L254.0 110.0" class="axis"/>
<text x="151.0" y="114.0" class="tick end">0</text>
<path d="M156.0 99.0L254.0 99.0" class="grid"/>
<path d="M156.0 88.0L254.0 88.0" class="grid"/>
<path d="M156.0 77.0L254.0 77.0" class="grid"/>
<path d="M156.0 66.0L254.0 66.0" class="grid"/>
<text x="151.0" y="70.0" class="tick end">800</text>
<polyline class="line own more" points="156.0,104.7 161.2,104.6 166.3,104.6 171.5,104.6 176.6,104.7 181.8,81.7 186.9,80.9 192.1,79.3 197.2,83.2 202.4,82.3 207.6,83.0 212.7,81.3 217.9,77.7 223.0,83.1 228.2,84.3 233.3,82.6 238.5,83.5 243.6,80.2 248.8,80.9 253.9,82.6"><title>Deras, round 1, from 17:41:30 UTC</title></polyline>
<polyline class="line own more" points="156.0,104.6 161.2,104.6 166.3,104.6 171.5,104.6 176.7,104.8 181.8,79.8 186.9,78.0 192.1,74.2 197.2,78.5 202.4,77.5 207.6,79.3 212.7,80.3 217.9,78.2 223.0,83.0 228.2,82.1 233.3,85.0 238.5,79.3 243.6,80.6 248.8,83.0 253.9,78.1"><title>Deras, round 2, from 17:47:08 UTC</title></polyline>
<polyline class="line own" points="156.0,104.6 161.2,104.6 166.3,104.6 171.5,104.7 176.6,104.6 181.8,78.6 186.9,79.8 192.1,79.7 197.3,77.2 202.4,77.7 207.6,78.3 212.7,79.1 217.9,79.8 223.0,79.2 228.2,81.2 233.3,83.6 238.5,86.2 243.6,81.6 248.8,83.8 253.9,81.1"><title>Deras, round 3, from 17:52:34 UTC</title></polyline>
<path class="window" d="M176.6 126.0H253.9V170.0H176.6z"/>
<path d="M156.0 170.0L254.0 170.0" class="axis"/>
<text x="151.0" y="174.0" class="tick end">0</text>
<path d="M156.0 159.0L254.0 159.0" class="grid"/>
<path d="M156.0 148.0L254.0 148.0" class="grid"/>
<path d="M156.0 137.0L254.0 137.0" class="grid"/>
<path d="M156.0 126.0L254.0 126.0" class="grid"/>
<text x="151.0" y="130.0" class="tick end">800</text>
<polyline class="line more" points="156.0,164.5 161.2,164.6 166.3,164.6 171.5,164.6 176.6,164.6 181.8,145.9 186.9,145.9 192.1,144.5 197.3,143.3 202.4,145.1 207.6,144.1 212.9,146.0 217.9,149.9 223.0,145.0 228.2,143.9 233.4,145.3 238.5,144.0 243.7,147.2 248.8,142.8 254.0,145.1"><title>Apache Kafka, round 1, from 17:42:33 UTC</title></polyline>
<polyline class="line more" points="156.0,164.6 161.2,164.6 166.3,164.6 171.5,164.6 176.6,164.6 181.8,141.2 187.0,142.2 192.1,142.1 197.3,139.5 202.5,142.1 207.6,140.8 212.8,142.9 217.9,141.8 223.0,140.3 228.2,139.8 233.4,141.6 238.5,146.6 243.6,141.3 248.8,137.9 254.0,140.9"><title>Apache Kafka, round 3, from 17:53:37 UTC</title></polyline>
<polyline class="line" points="156.0,164.6 161.2,164.6 166.3,164.6 171.5,164.7 176.6,164.7 181.8,144.8 187.0,140.8 192.1,145.3 197.3,143.7 202.4,139.8 207.6,140.8 212.7,142.3 217.9,142.5 223.1,142.6 228.2,141.0 233.4,140.9 238.6,144.3 243.8,145.8 248.8,142.8 254.0,142.5"><title>Apache Kafka, round 2, from 17:48:10 UTC</title></polyline>
<path class="window" d="M176.6 186.0H253.9V230.0H176.6z"/>
<path d="M156.0 230.0L254.0 230.0" class="axis"/>
<text x="151.0" y="234.0" class="tick end">0</text>
<path d="M156.0 219.0L254.0 219.0" class="grid"/>
<path d="M156.0 208.0L254.0 208.0" class="grid"/>
<path d="M156.0 197.0L254.0 197.0" class="grid"/>
<path d="M156.0 186.0L254.0 186.0" class="grid"/>
<text x="151.0" y="190.0" class="tick end">800</text>
<polyline class="line more" points="156.0,224.6 161.2,224.6 166.3,224.6 171.5,224.7 176.6,224.6 181.8,222.5 186.9,222.6 192.1,222.7 197.2,222.0 202.4,222.1 207.6,222.7 212.7,222.1 217.9,221.5 223.0,222.4 228.2,222.4 233.3,222.9 238.5,222.2 243.6,222.7 248.8,223.0 254.0,222.7"><title>Apache Pulsar, round 1, from 08:26:24 UTC</title></polyline>
<polyline class="line more" points="156.0,224.6 161.2,224.6 166.3,224.6 171.5,224.6 176.6,224.6 181.8,222.5 186.9,221.9 192.1,222.3 197.2,221.7 202.4,222.5 207.6,222.4 212.7,222.3 217.9,222.8 223.0,222.1 228.2,222.4 233.3,222.4 238.5,221.8 243.6,222.1 248.8,222.3 253.9,221.7"><title>Apache Pulsar, round 2, from 12:49:13 UTC</title></polyline>
<polyline class="line" points="156.0,224.6 161.2,224.6 166.3,224.6 171.5,224.6 176.6,224.6 181.8,221.7 186.9,222.5 192.1,223.1 197.2,221.6 202.4,224.4 207.6,221.7 212.7,221.7 217.9,222.9 223.0,222.6 228.2,221.8 233.3,222.4 238.5,222.4 243.6,222.1 248.8,222.0 253.9,222.5"><title>Apache Pulsar, round 3, from 14:15:20 UTC</title></polyline>
<path class="window" d="M176.6 246.0H253.9V290.0H176.6z"/>
<path d="M156.0 290.0L254.0 290.0" class="axis"/>
<text x="151.0" y="294.0" class="tick end">0</text>
<path d="M156.0 279.0L254.0 279.0" class="grid"/>
<path d="M156.0 268.0L254.0 268.0" class="grid"/>
<path d="M156.0 257.0L254.0 257.0" class="grid"/>
<path d="M156.0 246.0L254.0 246.0" class="grid"/>
<text x="151.0" y="250.0" class="tick end">800</text>
<polyline class="line more" points="156.0,286.7 161.2,284.4 166.3,285.5 171.5,283.6 176.6,285.2 181.8,284.5 186.9,285.5 192.1,286.0 197.2,286.1 202.4,285.0 207.6,285.7 212.7,285.7 217.9,284.0 223.0,285.3 228.2,285.7 233.3,285.3 238.5,286.1 243.6,286.5 248.8,284.7 253.9,284.6"><title>Redis Streams, round 2, from 12:50:55 UTC</title></polyline>
<polyline class="line more" points="156.0,283.7 161.2,285.0 166.3,285.1 171.5,285.1 176.6,284.1 181.8,285.2 186.9,284.5 192.1,284.5 197.2,284.9 202.4,283.6 207.6,285.6 212.7,284.1 217.9,284.6 223.0,283.7 228.2,284.6 233.3,284.5 238.5,283.6 243.6,283.4 248.8,285.3 253.9,285.6"><title>Redis Streams, round 3, from 14:17:01 UTC</title></polyline>
<polyline class="line" points="156.0,284.3 161.2,284.8 166.3,284.4 171.5,285.0 176.6,284.5 181.8,284.2 186.9,284.6 192.1,285.3 197.2,284.6 202.4,283.9 207.6,284.9 212.7,285.8 217.9,285.1 223.0,284.1 228.2,287.0 233.3,285.4 238.5,284.1 243.6,284.4 248.8,283.9 253.9,287.1"><title>Redis Streams, round 1, from 08:28:06 UTC</title></polyline>
<path class="window" d="M176.6 306.0H253.9V350.0H176.6z"/>
<path d="M156.0 350.0L254.0 350.0" class="axis"/>
<text x="151.0" y="354.0" class="tick end">0</text>
<path d="M156.0 339.0L254.0 339.0" class="grid"/>
<path d="M156.0 328.0L254.0 328.0" class="grid"/>
<path d="M156.0 317.0L254.0 317.0" class="grid"/>
<path d="M156.0 306.0L254.0 306.0" class="grid"/>
<text x="151.0" y="310.0" class="tick end">800</text>
<polyline class="line more" points="156.0,346.8 161.2,346.4 166.3,346.6 171.5,346.7 176.6,346.8 181.8,346.7 186.9,346.6 192.1,346.7 197.2,346.8 202.4,346.8 207.6,347.0 212.7,346.8 217.9,346.7 223.0,347.0 228.2,346.8 233.3,347.1 238.5,346.7 243.6,346.9 248.8,346.9 253.9,346.6"><title>NATS JetStream, round 1, from 08:25:36 UTC</title></polyline>
<polyline class="line more" points="156.0,346.5 161.2,346.6 166.3,346.8 171.5,346.4 176.6,346.5 181.8,347.3 186.9,347.1 192.1,346.8 197.2,346.8 202.4,346.7 207.6,346.9 212.7,346.8 217.9,346.8 223.0,346.6 228.2,346.8 233.3,346.6 238.5,346.6 243.6,346.8 248.8,346.9 254.0,346.6"><title>NATS JetStream, round 3, from 14:14:32 UTC</title></polyline>
<polyline class="line" points="156.0,346.4 161.2,347.0 166.3,347.0 171.5,346.6 176.6,346.7 181.8,346.9 186.9,346.9 192.1,347.0 197.2,346.7 202.4,346.7 207.6,347.0 212.7,347.0 217.9,347.1 223.0,346.7 228.2,347.0 233.3,346.8 238.5,346.5 243.6,346.5 248.8,346.6 253.9,346.6"><title>NATS JetStream, round 2, from 12:48:26 UTC</title></polyline>
<path class="window" d="M176.6 366.0H253.9V410.0H176.6z"/>
<path d="M156.0 410.0L254.0 410.0" class="axis"/>
<text x="151.0" y="414.0" class="tick end">0</text>
<path d="M156.0 399.0L254.0 399.0" class="grid"/>
<path d="M156.0 388.0L254.0 388.0" class="grid"/>
<path d="M156.0 377.0L254.0 377.0" class="grid"/>
<path d="M156.0 366.0L254.0 366.0" class="grid"/>
<text x="151.0" y="370.0" class="tick end">800</text>
<polyline class="line more" points="156.0,408.3 161.2,408.7 166.3,408.8 171.5,408.5 176.6,408.8 181.8,408.4 186.9,408.4 192.1,408.6 197.2,408.6 202.4,408.6 207.6,408.6 212.7,408.7 217.9,408.2 223.0,408.1 228.2,408.4 233.3,408.5 238.5,408.4 243.6,408.4 248.8,408.8 253.9,408.5"><title>Apache RocketMQ, round 1, from 08:27:28 UTC</title></polyline>
<polyline class="line more" points="156.0,408.6 161.2,408.4 166.3,408.4 171.5,408.5 176.6,408.6 181.8,408.8 186.9,408.7 192.1,408.6 197.2,408.6 202.4,408.6 207.6,408.9 212.7,408.4 217.9,408.3 223.0,408.6 228.2,408.5 233.3,408.7 238.5,408.3 243.6,408.4 248.8,408.5 253.9,408.5"><title>Apache RocketMQ, round 2, from 12:50:16 UTC</title></polyline>
<polyline class="line" points="156.0,408.7 161.2,408.7 166.3,408.5 171.5,408.4 176.6,408.4 181.8,408.5 186.9,408.2 192.1,408.5 197.2,408.5 202.4,408.7 207.6,408.2 212.7,408.6 217.9,408.2 223.0,408.3 228.2,408.5 233.3,408.6 238.5,408.8 243.6,408.9 248.8,408.9 253.9,408.5"><title>Apache RocketMQ, round 3, from 14:16:23 UTC</title></polyline>
<text x="156.0" y="426.0" class="tick">0 s</text>
<text x="254.0" y="426.0" class="tick end">19 s</text>
<text x="296.0" y="38.0" class="measure">Server CPU</text>
<text x="296.0" y="53.0" class="unit">CPUs of 2</text>
<path class="window" d="M316.6 66.0H393.9V110.0H316.6z"/>
<path d="M296.0 110.0L394.0 110.0" class="axis"/>
<text x="291.0" y="114.0" class="tick end">0</text>
<path d="M296.0 88.0L394.0 88.0" class="grid"/>
<path d="M296.0 66.0L394.0 66.0" class="grid"/>
<text x="291.0" y="70.0" class="tick end">2</text>
<polyline class="line own more" points="296.0,101.4 301.2,100.8 306.3,101.0 311.5,99.4 316.6,99.4 321.8,77.7 326.9,77.2 332.1,77.4 337.2,78.1 342.4,79.0 347.6,78.8 352.7,78.1 357.9,76.6 363.0,79.0 368.2,80.3 373.3,79.2 378.5,79.2 383.6,77.2 388.8,77.4 393.9,78.8"><title>Deras, round 1, from 17:41:30 UTC</title></polyline>
<polyline class="line own more" points="296.0,100.5 301.2,100.5 306.3,101.0 311.5,101.2 316.7,101.1 321.8,77.1 326.9,77.0 332.1,77.0 337.2,78.1 342.4,76.6 347.6,78.1 352.7,78.4 357.9,77.2 363.0,80.5 368.2,79.4 373.3,82.3 378.5,77.7 383.6,78.1 388.8,79.8 393.9,78.1"><title>Deras, round 2, from 17:47:08 UTC</title></polyline>
<polyline class="line own" points="296.0,101.0 301.2,100.5 306.3,101.0 311.5,101.0 316.6,100.4 321.8,78.4 326.9,79.9 332.1,78.3 337.3,77.5 342.4,77.2 347.6,78.1 352.7,78.1 357.9,77.7 363.0,77.7 368.2,80.0 373.3,80.5 378.5,82.5 383.6,79.0 388.8,81.6 393.9,80.9"><title>Deras, round 3, from 17:52:34 UTC</title></polyline>
<path class="window" d="M316.6 126.0H393.9V170.0H316.6z"/>
<path d="M296.0 170.0L394.0 170.0" class="axis"/>
<text x="291.0" y="174.0" class="tick end">0</text>
<path d="M296.0 148.0L394.0 148.0" class="grid"/>
<path d="M296.0 126.0L394.0 126.0" class="grid"/>
<text x="291.0" y="130.0" class="tick end">2</text>
<polyline class="line more" points="296.0,127.5 301.2,127.8 306.3,126.9 311.5,126.4 316.6,126.0 321.8,126.6 326.9,129.3 332.1,126.8 337.3,127.2 342.4,129.6 347.6,128.0 352.9,129.0 357.9,129.5 363.0,126.9 368.2,128.4 373.4,128.9 378.5,127.4 383.7,129.5 388.8,129.8 394.0,129.6"><title>Apache Kafka, round 1, from 17:42:33 UTC</title></polyline>
<polyline class="line more" points="296.0,126.7 301.2,126.7 306.3,126.9 311.5,127.8 316.6,126.0 321.8,126.5 327.0,128.6 332.1,127.8 337.3,127.2 342.5,128.4 347.6,126.9 352.8,130.7 357.9,126.2 363.0,130.0 368.2,127.5 373.4,128.9 378.5,135.9 383.6,130.9 388.8,129.2 394.0,132.4"><title>Apache Kafka, round 3, from 17:53:37 UTC</title></polyline>
<polyline class="line" points="296.0,126.7 301.2,126.9 306.3,128.2 311.5,127.8 316.6,127.1 321.8,128.5 327.0,126.6 332.1,129.2 337.3,130.8 342.4,128.5 347.6,127.1 352.7,127.7 357.9,129.5 363.1,129.2 368.2,129.3 373.4,127.9 378.6,131.5 383.8,132.3 388.8,131.5 394.0,128.4"><title>Apache Kafka, round 2, from 17:48:10 UTC</title></polyline>
<path class="window" d="M316.6 186.0H393.9V230.0H316.6z"/>
<path d="M296.0 230.0L394.0 230.0" class="axis"/>
<text x="291.0" y="234.0" class="tick end">0</text>
<path d="M296.0 208.0L394.0 208.0" class="grid"/>
<path d="M296.0 186.0L394.0 186.0" class="grid"/>
<text x="291.0" y="190.0" class="tick end">2</text>
<polyline class="line more" points="296.0,187.5 301.2,191.3 306.3,196.3 311.5,196.8 316.6,196.3 321.8,194.6 326.9,199.2 332.1,198.9 337.2,200.3 342.4,198.3 347.6,199.6 352.7,195.9 357.9,196.8 363.0,194.8 368.2,196.8 373.3,201.6 378.5,197.7 383.6,194.0 388.8,195.6 394.0,198.8"><title>Apache Pulsar, round 1, from 08:26:24 UTC</title></polyline>
<polyline class="line more" points="296.0,187.7 301.2,195.0 306.3,199.2 311.5,198.1 316.6,200.6 321.8,198.1 326.9,198.5 332.1,194.8 337.2,201.6 342.4,199.9 347.6,203.6 352.7,200.5 357.9,201.8 363.0,198.3 368.2,197.7 373.3,197.2 378.5,199.0 383.6,203.6 388.8,195.9 393.9,199.2"><title>Apache Pulsar, round 2, from 12:49:13 UTC</title></polyline>
<polyline class="line" points="296.0,190.0 301.2,196.3 306.3,200.3 311.5,194.4 316.6,196.5 321.8,192.6 326.9,202.1 332.1,198.7 337.2,198.1 342.4,201.4 347.6,197.2 352.7,194.4 357.9,201.2 363.0,196.3 368.2,198.1 373.3,199.6 378.5,200.5 383.6,200.5 388.8,194.4 393.9,198.7"><title>Apache Pulsar, round 3, from 14:15:20 UTC</title></polyline>
<path class="window" d="M316.6 246.0H393.9V290.0H316.6z"/>
<path d="M296.0 290.0L394.0 290.0" class="axis"/>
<text x="291.0" y="294.0" class="tick end">0</text>
<path d="M296.0 268.0L394.0 268.0" class="grid"/>
<path d="M296.0 246.0L394.0 246.0" class="grid"/>
<text x="291.0" y="250.0" class="tick end">2</text>
<polyline class="line more" points="296.0,267.6 301.2,269.3 306.3,268.7 311.5,267.3 316.6,271.8 321.8,257.2 326.9,249.1 332.1,246.0 337.2,267.8 342.4,269.8 347.6,267.8 352.7,269.8 357.9,269.8 363.0,270.0 368.2,267.8 373.3,247.1 378.5,248.9 383.6,246.0 388.8,269.5 393.9,268.4"><title>Redis Streams, round 2, from 12:50:55 UTC</title></polyline>
<polyline class="line more" points="296.0,268.7 301.2,255.5 306.3,247.5 311.5,246.0 316.6,269.8 321.8,267.8 326.9,267.6 332.1,267.3 337.2,271.7 342.4,266.0 347.6,248.2 352.7,246.9 357.9,246.0 363.0,267.6 368.2,269.5 373.3,267.6 378.5,269.8 383.6,268.9 388.8,258.8 393.9,246.2"><title>Redis Streams, round 3, from 14:17:01 UTC</title></polyline>
<polyline class="line" points="296.0,268.9 301.2,270.4 306.3,268.4 311.5,268.4 316.6,248.9 321.8,247.8 326.9,246.0 332.1,268.7 337.2,270.4 342.4,267.6 347.6,271.7 352.7,268.0 357.9,267.6 363.0,248.4 368.2,246.0 373.3,246.0 378.5,267.8 383.6,269.3 388.8,269.3 393.9,268.7"><title>Redis Streams, round 1, from 08:28:06 UTC</title></polyline>
<path class="window" d="M316.6 306.0H393.9V350.0H316.6z"/>
<path d="M296.0 350.0L394.0 350.0" class="axis"/>
<text x="291.0" y="354.0" class="tick end">0</text>
<path d="M296.0 328.0L394.0 328.0" class="grid"/>
<path d="M296.0 306.0L394.0 306.0" class="grid"/>
<text x="291.0" y="310.0" class="tick end">2</text>
<polyline class="line more" points="296.0,316.6 301.2,315.0 306.3,315.9 311.5,315.2 316.6,315.9 321.8,315.5 326.9,314.8 332.1,315.3 337.2,316.5 342.4,316.6 347.6,316.1 352.7,315.5 357.9,315.9 363.0,316.1 368.2,315.2 373.3,317.2 378.5,315.4 383.6,316.4 388.8,316.8 393.9,315.5"><title>NATS JetStream, round 1, from 08:25:36 UTC</title></polyline>
<polyline class="line more" points="296.0,316.3 301.2,315.0 306.3,315.5 311.5,316.6 316.6,315.9 321.8,317.0 326.9,317.2 332.1,316.3 337.2,315.5 342.4,316.1 347.6,316.3 352.7,315.7 357.9,316.1 363.0,317.4 368.2,317.2 373.3,316.6 378.5,316.1 383.6,316.6 388.8,317.4 394.0,315.5"><title>NATS JetStream, round 3, from 14:14:32 UTC</title></polyline>
<polyline class="line" points="296.0,317.2 301.2,317.9 306.3,316.3 311.5,316.6 316.6,317.7 321.8,316.3 326.9,317.9 332.1,317.2 337.2,316.6 342.4,316.6 347.6,317.0 352.7,318.5 357.9,317.2 363.0,317.0 368.2,317.4 373.3,317.7 378.5,316.8 383.6,316.1 388.8,317.0 393.9,317.4"><title>NATS JetStream, round 2, from 12:48:26 UTC</title></polyline>
<path class="window" d="M316.6 366.0H393.9V410.0H316.6z"/>
<path d="M296.0 410.0L394.0 410.0" class="axis"/>
<text x="291.0" y="414.0" class="tick end">0</text>
<path d="M296.0 388.0L394.0 388.0" class="grid"/>
<path d="M296.0 366.0L394.0 366.0" class="grid"/>
<text x="291.0" y="370.0" class="tick end">2</text>
<polyline class="line more" points="296.0,366.4 301.2,366.0 306.3,366.2 311.5,366.0 316.6,366.2 321.8,366.0 326.9,366.4 332.1,366.2 337.2,366.4 342.4,366.2 347.6,366.0 352.7,366.2 357.9,366.2 363.0,366.2 368.2,366.4 373.3,366.0 378.5,366.0 383.6,366.2 388.8,366.0 393.9,366.0"><title>Apache RocketMQ, round 1, from 08:27:28 UTC</title></polyline>
<polyline class="line more" points="296.0,366.0 301.2,366.2 306.3,366.0 311.5,366.4 316.6,366.0 321.8,366.4 326.9,366.0 332.1,366.2 337.2,366.2 342.4,366.2 347.6,366.2 352.7,366.2 357.9,366.0 363.0,366.2 368.2,366.0 373.3,366.4 378.5,366.4 383.6,366.7 388.8,366.2 393.9,366.0"><title>Apache RocketMQ, round 2, from 12:50:16 UTC</title></polyline>
<polyline class="line" points="296.0,366.0 301.2,366.0 306.3,366.2 311.5,366.2 316.6,366.0 321.8,366.2 326.9,366.2 332.1,366.0 337.2,366.2 342.4,366.0 347.6,366.0 352.7,366.2 357.9,366.0 363.0,366.0 368.2,366.4 373.3,366.0 378.5,366.2 383.6,366.1 388.8,366.0 393.9,366.2"><title>Apache RocketMQ, round 3, from 14:16:23 UTC</title></polyline>
<text x="296.0" y="426.0" class="tick">0 s</text>
<text x="394.0" y="426.0" class="tick end">19 s</text>
<text x="436.0" y="38.0" class="measure">Memory</text>
<text x="436.0" y="53.0" class="unit">MiB of its own</text>
<path class="window" d="M456.6 66.0H533.9V110.0H456.6z"/>
<path d="M436.0 110.0L534.0 110.0" class="axis"/>
<text x="431.0" y="114.0" class="tick end">0</text>
<path d="M436.0 99.0L534.0 99.0" class="grid"/>
<path d="M436.0 88.0L534.0 88.0" class="grid"/>
<path d="M436.0 77.0L534.0 77.0" class="grid"/>
<path d="M436.0 66.0L534.0 66.0" class="grid"/>
<text x="431.0" y="70.0" class="tick end">4,000</text>
<polyline class="line own more" points="436.0,96.9 441.2,95.8 446.3,94.7 451.5,93.6 456.6,92.4 461.8,91.2 466.9,91.2 472.1,91.1 477.2,91.1 482.4,91.1 487.6,91.0 492.7,91.0 497.9,91.0 503.0,91.0 508.2,91.0 513.3,91.0 518.5,91.0 523.6,91.0 528.8,91.0 533.9,91.0"><title>Deras, round 1, from 17:41:30 UTC</title></polyline>
<polyline class="line own more" points="436.0,96.9 441.2,95.8 446.3,94.7 451.5,93.6 456.7,92.5 461.8,91.1 466.9,91.1 472.1,91.1 477.2,91.0 482.4,91.0 487.6,91.0 492.7,91.0 497.9,91.0 503.0,91.0 508.2,91.0 513.3,91.0 518.5,91.0 523.6,91.0 528.8,91.0 533.9,91.0"><title>Deras, round 2, from 17:47:08 UTC</title></polyline>
<polyline class="line own" points="436.0,96.9 441.2,95.8 446.3,94.7 451.5,93.6 456.6,92.3 461.8,91.1 466.9,91.1 472.1,91.1 477.3,91.0 482.4,91.0 487.6,91.0 492.7,91.0 497.9,91.0 503.0,91.0 508.2,91.0 513.3,90.9 518.5,90.9 523.6,90.9 528.8,90.9 533.9,90.9"><title>Deras, round 3, from 17:52:34 UTC</title></polyline>
<path class="window" d="M456.6 126.0H533.9V170.0H456.6z"/>
<path d="M436.0 170.0L534.0 170.0" class="axis"/>
<text x="431.0" y="174.0" class="tick end">0</text>
<path d="M436.0 159.0L534.0 159.0" class="grid"/>
<path d="M436.0 148.0L534.0 148.0" class="grid"/>
<path d="M436.0 137.0L534.0 137.0" class="grid"/>
<path d="M436.0 126.0L534.0 126.0" class="grid"/>
<text x="431.0" y="130.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,157.5 441.2,157.5 446.3,157.4 451.5,157.5 456.6,157.4 461.8,157.3 466.9,157.3 472.1,157.3 477.3,157.2 482.4,157.3 487.6,157.3 492.9,157.3 497.9,157.3 503.0,157.3 508.2,157.3 513.4,157.3 518.5,157.2 523.7,157.2 528.8,157.3 534.0,157.3"><title>Apache Kafka, round 1, from 17:42:33 UTC</title></polyline>
<polyline class="line more" points="436.0,157.5 441.2,157.4 446.3,157.4 451.5,157.4 456.6,157.3 461.8,157.3 467.0,157.2 472.1,157.2 477.3,157.3 482.5,157.2 487.6,157.2 492.8,157.2 497.9,157.3 503.0,157.3 508.2,157.2 513.4,157.2 518.5,157.2 523.6,157.2 528.8,157.2 534.0,157.2"><title>Apache Kafka, round 3, from 17:53:37 UTC</title></polyline>
<polyline class="line" points="436.0,157.5 441.2,157.5 446.3,157.4 451.5,157.4 456.6,157.4 461.8,157.3 467.0,157.3 472.1,157.3 477.3,157.4 482.4,157.3 487.6,157.3 492.7,157.2 497.9,157.2 503.1,157.5 508.2,157.4 513.4,157.3 518.6,157.3 523.8,157.2 528.8,157.4 534.0,157.3"><title>Apache Kafka, round 2, from 17:48:10 UTC</title></polyline>
<path class="window" d="M456.6 186.0H533.9V230.0H456.6z"/>
<path d="M436.0 230.0L534.0 230.0" class="axis"/>
<text x="431.0" y="234.0" class="tick end">0</text>
<path d="M436.0 219.0L534.0 219.0" class="grid"/>
<path d="M436.0 208.0L534.0 208.0" class="grid"/>
<path d="M436.0 197.0L534.0 197.0" class="grid"/>
<path d="M436.0 186.0L534.0 186.0" class="grid"/>
<text x="431.0" y="190.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,194.8 441.2,194.7 446.3,194.6 451.5,194.5 456.6,194.4 461.8,194.2 466.9,194.3 472.1,194.4 477.2,194.4 482.4,194.4 487.6,194.4 492.7,194.4 497.9,194.4 503.0,194.2 508.2,194.2 513.3,194.3 518.5,194.4 523.6,194.3 528.8,194.3 534.0,194.3"><title>Apache Pulsar, round 1, from 08:26:24 UTC</title></polyline>
<polyline class="line more" points="436.0,194.7 441.2,194.7 446.3,194.6 451.5,194.5 456.6,194.4 461.8,194.2 466.9,194.1 472.1,194.1 477.2,194.0 482.4,194.0 487.6,194.0 492.7,194.0 497.9,194.0 503.0,194.0 508.2,193.9 513.3,193.9 518.5,193.9 523.6,193.9 528.8,193.9 533.9,193.9"><title>Apache Pulsar, round 2, from 12:49:13 UTC</title></polyline>
<polyline class="line" points="436.0,194.8 441.2,194.9 446.3,194.7 451.5,194.4 456.6,194.3 461.8,194.1 466.9,194.3 472.1,194.2 477.2,194.3 482.4,194.3 487.6,194.3 492.7,194.3 497.9,194.3 503.0,194.3 508.2,194.2 513.3,194.2 518.5,194.2 523.6,194.2 528.8,194.2 533.9,194.2"><title>Apache Pulsar, round 3, from 14:15:20 UTC</title></polyline>
<path class="window" d="M456.6 246.0H533.9V290.0H456.6z"/>
<path d="M436.0 290.0L534.0 290.0" class="axis"/>
<text x="431.0" y="294.0" class="tick end">0</text>
<path d="M436.0 279.0L534.0 279.0" class="grid"/>
<path d="M436.0 268.0L534.0 268.0" class="grid"/>
<path d="M436.0 257.0L534.0 257.0" class="grid"/>
<path d="M436.0 246.0L534.0 246.0" class="grid"/>
<text x="431.0" y="250.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,283.0 441.2,283.0 446.3,283.0 451.5,283.1 456.6,283.1 461.8,276.1 466.9,276.2 472.1,283.1 477.2,283.1 482.4,283.2 487.6,283.2 492.7,283.2 497.9,283.1 503.0,283.1 508.2,283.1 513.3,276.2 518.5,276.2 523.6,283.1 528.8,283.1 533.9,283.1"><title>Redis Streams, round 2, from 12:50:55 UTC</title></polyline>
<polyline class="line more" points="436.0,283.0 441.2,276.1 446.3,276.1 451.5,283.1 456.6,283.1 461.8,283.1 466.9,283.1 472.1,283.2 477.2,283.1 482.4,276.3 487.6,276.3 492.7,276.3 497.9,283.2 503.0,283.2 508.2,283.2 513.3,283.2 518.5,283.0 523.6,283.2 528.8,276.3 533.9,276.3"><title>Redis Streams, round 3, from 14:17:01 UTC</title></polyline>
<polyline class="line" points="436.0,283.0 441.2,283.1 446.3,283.1 451.5,283.1 456.6,276.1 461.8,276.1 466.9,283.1 472.1,283.1 477.2,283.1 482.4,283.1 487.6,283.1 492.7,283.1 497.9,276.3 503.0,276.3 508.2,276.2 513.3,283.1 518.5,283.0 523.6,283.1 528.8,283.1 533.9,283.2"><title>Redis Streams, round 1, from 08:28:06 UTC</title></polyline>
<path class="window" d="M456.6 306.0H533.9V350.0H456.6z"/>
<path d="M436.0 350.0L534.0 350.0" class="axis"/>
<text x="431.0" y="354.0" class="tick end">0</text>
<path d="M436.0 339.0L534.0 339.0" class="grid"/>
<path d="M436.0 328.0L534.0 328.0" class="grid"/>
<path d="M436.0 317.0L534.0 317.0" class="grid"/>
<path d="M436.0 306.0L534.0 306.0" class="grid"/>
<text x="431.0" y="310.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,348.8 441.2,348.9 446.3,348.9 451.5,348.9 456.6,348.8 461.8,348.9 466.9,348.9 472.1,348.9 477.2,348.9 482.4,348.8 487.6,348.9 492.7,348.9 497.9,348.9 503.0,348.9 508.2,348.9 513.3,348.9 518.5,348.9 523.6,348.9 528.8,348.9 533.9,348.7"><title>NATS JetStream, round 1, from 08:25:36 UTC</title></polyline>
<polyline class="line more" points="436.0,348.8 441.2,348.9 446.3,348.9 451.5,348.8 456.6,348.8 461.8,348.9 466.9,348.8 472.1,348.9 477.2,348.9 482.4,348.9 487.6,348.8 492.7,348.9 497.9,348.9 503.0,348.9 508.2,348.9 513.3,348.9 518.5,348.9 523.6,348.9 528.8,348.9 534.0,348.8"><title>NATS JetStream, round 3, from 14:14:32 UTC</title></polyline>
<polyline class="line" points="436.0,348.7 441.2,348.8 446.3,348.9 451.5,348.8 456.6,348.8 461.8,348.9 466.9,348.8 472.1,348.9 477.2,348.9 482.4,348.8 487.6,348.9 492.7,348.9 497.9,348.8 503.0,348.9 508.2,348.9 513.3,348.8 518.5,348.9 523.6,348.8 528.8,348.8 533.9,348.9"><title>NATS JetStream, round 2, from 12:48:26 UTC</title></polyline>
<path class="window" d="M456.6 366.0H533.9V410.0H456.6z"/>
<path d="M436.0 410.0L534.0 410.0" class="axis"/>
<text x="431.0" y="414.0" class="tick end">0</text>
<path d="M436.0 399.0L534.0 399.0" class="grid"/>
<path d="M436.0 388.0L534.0 388.0" class="grid"/>
<path d="M436.0 377.0L534.0 377.0" class="grid"/>
<path d="M436.0 366.0L534.0 366.0" class="grid"/>
<text x="431.0" y="370.0" class="tick end">4,000</text>
<polyline class="line more" points="436.0,379.3 441.2,379.3 446.3,379.3 451.5,379.3 456.6,379.3 461.8,379.3 466.9,379.3 472.1,379.3 477.2,379.3 482.4,379.3 487.6,379.3 492.7,379.3 497.9,379.3 503.0,379.2 508.2,379.2 513.3,379.2 518.5,379.2 523.6,379.2 528.8,379.2 533.9,379.2"><title>Apache RocketMQ, round 1, from 08:27:28 UTC</title></polyline>
<polyline class="line more" points="436.0,379.9 441.2,379.9 446.3,379.9 451.5,379.9 456.6,379.9 461.8,379.9 466.9,379.9 472.1,379.8 477.2,379.8 482.4,379.8 487.6,379.8 492.7,379.8 497.9,379.8 503.0,379.8 508.2,379.7 513.3,379.7 518.5,379.7 523.6,379.7 528.8,379.7 533.9,379.7"><title>Apache RocketMQ, round 2, from 12:50:16 UTC</title></polyline>
<polyline class="line" points="436.0,379.5 441.2,379.5 446.3,379.5 451.5,379.5 456.6,379.5 461.8,379.3 466.9,379.3 472.1,379.3 477.2,379.3 482.4,379.3 487.6,379.3 492.7,379.3 497.9,379.3 503.0,379.3 508.2,379.3 513.3,379.3 518.5,379.3 523.6,379.3 528.8,379.3 533.9,379.3"><title>Apache RocketMQ, round 3, from 14:16:23 UTC</title></polyline>
<text x="436.0" y="426.0" class="tick">0 s</text>
<text x="534.0" y="426.0" class="tick end">19 s</text>
<text x="576.0" y="38.0" class="measure">Disk writes</text>
<text x="576.0" y="53.0" class="unit">MB/s</text>
<path class="window" d="M596.6 66.0H673.9V110.0H596.6z"/>
<path d="M576.0 110.0L674.0 110.0" class="axis"/>
<text x="571.0" y="114.0" class="tick end">0</text>
<path d="M576.0 99.0L674.0 99.0" class="grid"/>
<path d="M576.0 88.0L674.0 88.0" class="grid"/>
<path d="M576.0 77.0L674.0 77.0" class="grid"/>
<path d="M576.0 66.0L674.0 66.0" class="grid"/>
<text x="571.0" y="70.0" class="tick end">800</text>
<polyline class="line own more" points="576.0,104.0 581.2,103.9 586.3,104.0 591.5,103.9 596.6,103.8 601.8,76.0 606.9,78.3 612.1,76.5 617.2,80.6 622.4,80.2 627.6,80.8 632.7,78.5 637.9,75.3 643.0,80.4 648.2,82.2 653.3,80.2 658.5,81.1 663.6,77.6 668.8,78.1 673.9,80.4"><title>Deras, round 1, from 17:41:30 UTC</title></polyline>
<polyline class="line own more" points="576.0,104.1 581.2,103.9 586.3,104.0 591.5,104.0 596.7,104.0 601.8,74.0 606.9,75.0 612.1,71.1 617.2,75.9 622.4,74.7 627.6,76.5 632.7,77.6 637.9,75.6 643.0,80.5 648.2,79.9 653.3,82.6 658.5,76.6 663.6,77.8 668.8,80.5 673.9,75.6"><title>Deras, round 2, from 17:47:08 UTC</title></polyline>
<polyline class="line own" points="576.0,104.1 581.2,103.9 586.3,104.0 591.5,104.0 596.6,103.6 601.8,72.8 606.9,77.2 612.1,76.9 617.3,74.4 622.4,74.9 627.6,75.5 632.7,76.3 637.9,77.4 643.0,76.5 648.2,78.7 653.3,81.4 658.5,83.9 663.6,79.0 668.8,81.2 673.9,79.0"><title>Deras, round 3, from 17:52:34 UTC</title></polyline>
<path class="window" d="M596.6 126.0H673.9V170.0H596.6z"/>
<path d="M576.0 170.0L674.0 170.0" class="axis"/>
<text x="571.0" y="174.0" class="tick end">0</text>
<path d="M576.0 159.0L674.0 159.0" class="grid"/>
<path d="M576.0 148.0L674.0 148.0" class="grid"/>
<path d="M576.0 137.0L674.0 137.0" class="grid"/>
<path d="M576.0 126.0L674.0 126.0" class="grid"/>
<text x="571.0" y="130.0" class="tick end">800</text>
<polyline class="line more" points="576.0,164.4 581.2,164.5 586.3,164.4 591.5,164.4 596.6,163.8 601.8,144.3 606.9,145.2 612.1,142.7 617.3,142.7 622.4,143.2 627.6,142.5 632.9,146.1 637.9,150.0 643.0,143.9 648.2,143.6 653.4,144.4 658.5,142.6 663.7,146.5 668.8,142.4 674.0,144.1"><title>Apache Kafka, round 1, from 17:42:33 UTC</title></polyline>
<polyline class="line more" points="576.0,164.4 581.2,164.4 586.3,164.5 591.5,164.4 596.6,163.8 601.8,139.2 607.0,140.6 612.1,141.4 617.3,138.5 622.5,140.4 627.6,139.4 632.8,143.6 637.9,138.1 643.0,141.6 648.2,139.0 653.4,140.0 658.5,145.7 663.6,141.0 668.8,136.4 674.0,141.1"><title>Apache Kafka, round 3, from 17:53:37 UTC</title></polyline>
<polyline class="line" points="576.0,164.5 581.2,164.4 586.3,164.4 591.5,164.4 596.6,163.0 601.8,142.7 607.0,139.0 612.1,144.9 617.3,144.2 622.4,138.7 627.6,140.4 632.7,140.1 637.9,141.9 643.1,142.0 648.2,140.2 653.4,138.9 658.6,143.2 663.8,145.8 668.8,141.6 674.0,141.4"><title>Apache Kafka, round 2, from 17:48:10 UTC</title></polyline>
<path class="window" d="M596.6 186.0H673.9V230.0H596.6z"/>
<path d="M576.0 230.0L674.0 230.0" class="axis"/>
<text x="571.0" y="234.0" class="tick end">0</text>
<path d="M576.0 219.0L674.0 219.0" class="grid"/>
<path d="M576.0 208.0L674.0 208.0" class="grid"/>
<path d="M576.0 197.0L674.0 197.0" class="grid"/>
<path d="M576.0 186.0L674.0 186.0" class="grid"/>
<text x="571.0" y="190.0" class="tick end">800</text>
<polyline class="line more" points="576.0,209.7 581.2,224.4 586.3,224.4 591.5,209.7 596.6,224.4 601.8,210.6 606.9,219.0 612.1,207.7 617.2,221.7 622.4,207.2 627.6,222.4 632.7,207.0 637.9,220.3 643.0,208.3 648.2,211.8 653.3,218.1 658.5,210.5 663.6,219.3 668.8,207.9 674.0,222.5"><title>Apache Pulsar, round 1, from 08:26:24 UTC</title></polyline>
<polyline class="line more" points="576.0,209.7 581.2,224.4 586.3,224.4 591.5,209.7 596.6,224.4 601.8,207.3 606.9,221.6 612.1,207.4 617.2,221.4 622.4,207.5 627.6,222.2 632.7,207.3 637.9,221.8 643.0,207.8 648.2,212.0 653.3,217.5 658.5,206.6 663.6,221.9 668.8,207.4 673.9,221.3"><title>Apache Pulsar, round 2, from 12:49:13 UTC</title></polyline>
<polyline class="line" points="576.0,209.7 581.2,224.4 586.3,224.4 591.5,209.7 596.6,224.4 601.8,206.6 606.9,222.3 612.1,208.1 617.2,221.3 622.4,209.4 627.6,221.5 632.7,206.5 637.9,222.7 643.0,207.6 648.2,221.0 653.3,207.8 658.5,211.9 663.6,217.3 668.8,206.9 673.9,222.3"><title>Apache Pulsar, round 3, from 14:15:20 UTC</title></polyline>
<path class="window" d="M596.6 246.0H673.9V290.0H596.6z"/>
<path d="M576.0 290.0L674.0 290.0" class="axis"/>
<text x="571.0" y="294.0" class="tick end">0</text>
<path d="M576.0 279.0L674.0 279.0" class="grid"/>
<path d="M576.0 268.0L674.0 268.0" class="grid"/>
<path d="M576.0 257.0L674.0 257.0" class="grid"/>
<path d="M576.0 246.0L674.0 246.0" class="grid"/>
<text x="571.0" y="250.0" class="tick end">800</text>
<polyline class="line more" points="576.0,285.5 581.2,282.2 586.3,283.8 591.5,280.8 596.6,283.7 601.8,276.3 606.9,271.4 612.1,272.6 617.2,284.5 622.4,283.1 627.6,283.8 632.7,284.2 637.9,281.7 643.0,283.5 648.2,283.9 653.3,271.3 658.5,272.2 663.6,279.4 668.8,282.6 673.9,282.4"><title>Redis Streams, round 2, from 12:50:55 UTC</title></polyline>
<polyline class="line more" points="576.0,281.4 581.2,274.0 586.3,271.1 591.5,274.1 596.6,281.8 601.8,283.3 606.9,282.4 612.1,282.1 617.2,283.2 622.4,280.1 627.6,271.5 632.7,269.3 637.9,278.2 643.0,281.0 648.2,282.8 653.3,282.3 658.5,281.4 663.6,280.6 668.8,277.9 673.9,272.4"><title>Redis Streams, round 3, from 14:17:01 UTC</title></polyline>
<polyline class="line" points="576.0,281.7 581.2,283.1 586.3,282.2 591.5,282.9 596.6,270.8 601.8,268.1 606.9,278.1 612.1,283.2 617.2,282.7 622.4,281.1 627.6,283.3 632.7,284.2 637.9,282.9 643.0,269.4 648.2,272.9 653.3,279.3 658.5,281.6 663.6,282.5 668.8,281.4 673.9,286.0"><title>Redis Streams, round 1, from 08:28:06 UTC</title></polyline>
<path class="window" d="M596.6 306.0H673.9V350.0H596.6z"/>
<path d="M576.0 350.0L674.0 350.0" class="axis"/>
<text x="571.0" y="354.0" class="tick end">0</text>
<path d="M576.0 339.0L674.0 339.0" class="grid"/>
<path d="M576.0 328.0L674.0 328.0" class="grid"/>
<path d="M576.0 317.0L674.0 317.0" class="grid"/>
<path d="M576.0 306.0L674.0 306.0" class="grid"/>
<text x="571.0" y="310.0" class="tick end">800</text>
<polyline class="line more" points="576.0,343.8 581.2,342.9 586.3,343.1 591.5,343.7 596.6,343.7 601.8,343.3 606.9,343.3 612.1,343.6 617.2,343.4 622.4,343.9 627.6,343.9 632.7,343.6 637.9,343.6 643.0,344.0 648.2,343.7 653.3,344.4 658.5,343.3 663.6,343.8 668.8,343.7 673.9,343.3"><title>NATS JetStream, round 1, from 08:25:36 UTC</title></polyline>
<polyline class="line more" points="576.0,343.1 581.2,343.1 586.3,343.8 591.5,342.7 596.6,343.0 601.8,344.7 606.9,344.2 612.1,343.8 617.2,343.3 622.4,343.5 627.6,343.8 632.7,343.6 637.9,343.6 643.0,343.2 648.2,343.7 653.3,343.0 658.5,343.3 663.6,343.6 668.8,343.7 674.0,343.2"><title>NATS JetStream, round 3, from 14:14:32 UTC</title></polyline>
<polyline class="line" points="576.0,343.0 581.2,343.9 586.3,344.0 591.5,343.2 596.6,343.7 601.8,343.8 606.9,343.7 612.1,344.1 617.2,343.4 622.4,343.4 627.6,344.0 632.7,344.1 637.9,344.2 643.0,343.6 648.2,343.8 653.3,343.6 658.5,343.0 663.6,343.2 668.8,343.2 673.9,343.5"><title>NATS JetStream, round 2, from 12:48:26 UTC</title></polyline>
<path class="window" d="M596.6 366.0H673.9V410.0H596.6z"/>
<path d="M576.0 410.0L674.0 410.0" class="axis"/>
<text x="571.0" y="414.0" class="tick end">0</text>
<path d="M576.0 399.0L674.0 399.0" class="grid"/>
<path d="M576.0 388.0L674.0 388.0" class="grid"/>
<path d="M576.0 377.0L674.0 377.0" class="grid"/>
<path d="M576.0 366.0L674.0 366.0" class="grid"/>
<text x="571.0" y="370.0" class="tick end">800</text>
<polyline class="line more" points="576.0,407.3 581.2,407.7 586.3,408.0 591.5,407.6 596.6,408.0 601.8,407.4 606.9,407.5 612.1,407.4 617.2,407.7 622.4,407.8 627.6,407.7 632.7,407.8 637.9,407.1 643.0,407.0 648.2,407.5 653.3,407.4 658.5,407.6 663.6,407.2 668.8,408.0 673.9,407.7"><title>Apache RocketMQ, round 1, from 08:27:28 UTC</title></polyline>
<polyline class="line more" points="576.0,407.9 581.2,407.4 586.3,407.4 591.5,407.6 596.6,407.5 601.8,408.1 606.9,407.8 612.1,407.7 617.2,407.7 622.4,407.7 627.6,408.1 632.7,407.4 637.9,407.2 643.0,407.8 648.2,407.5 653.3,407.8 658.5,407.2 663.6,407.6 668.8,407.3 673.9,407.6"><title>Apache RocketMQ, round 2, from 12:50:16 UTC</title></polyline>
<polyline class="line" points="576.0,408.0 581.2,407.9 586.3,407.4 591.5,407.4 596.6,407.4 601.8,407.5 606.9,407.1 612.1,407.6 617.2,407.7 622.4,407.6 627.6,407.1 632.7,407.6 637.9,407.1 643.0,407.2 648.2,407.5 653.3,407.6 658.5,408.1 663.6,408.3 668.8,408.0 673.9,407.6"><title>Apache RocketMQ, round 3, from 14:16:23 UTC</title></polyline>
<text x="576.0" y="426.0" class="tick">0 s</text>
<text x="674.0" y="426.0" class="tick end">19 s</text>
<text x="716.0" y="38.0" class="measure">Load CPU</text>
<text x="716.0" y="53.0" class="unit">CPUs of 2</text>
<path class="window" d="M736.6 66.0H813.9V110.0H736.6z"/>
<path d="M716.0 110.0L814.0 110.0" class="axis"/>
<text x="711.0" y="114.0" class="tick end">0</text>
<path d="M716.0 88.0L814.0 88.0" class="grid"/>
<path d="M716.0 66.0L814.0 66.0" class="grid"/>
<text x="711.0" y="70.0" class="tick end">2</text>
<polyline class="line own more" points="716.0,99.0 721.2,97.9 726.3,98.3 731.5,96.1 736.6,95.5 741.8,71.7 746.9,70.2 752.1,70.4 757.2,71.3 762.4,71.1 767.6,70.0 772.7,70.2 777.9,71.3 783.0,72.2 788.2,73.3 793.3,73.2 798.5,72.8 803.6,70.9 808.8,71.3 813.9,71.3"><title>Deras, round 1, from 17:41:30 UTC</title></polyline>
<polyline class="line own more" points="716.0,97.9 721.2,97.5 726.3,97.9 731.5,98.1 736.7,97.6 741.8,72.0 746.9,70.0 752.1,69.5 757.2,70.6 762.4,69.8 767.6,71.0 772.7,71.1 777.9,70.1 783.0,73.7 788.2,72.4 793.3,76.1 798.5,69.7 803.6,70.4 808.8,73.5 813.9,71.3"><title>Deras, round 2, from 17:47:08 UTC</title></polyline>
<polyline class="line own" points="716.0,97.7 721.2,97.5 726.3,97.7 731.5,97.9 736.6,97.3 741.8,71.3 746.9,72.4 752.1,69.5 757.3,70.2 762.4,69.3 767.6,70.2 772.7,70.8 777.9,70.4 783.0,70.4 788.2,71.9 793.3,73.3 798.5,75.3 803.6,71.5 808.8,74.6 813.9,73.2"><title>Deras, round 3, from 17:52:34 UTC</title></polyline>
<path class="window" d="M736.6 126.0H813.9V170.0H736.6z"/>
<path d="M716.0 170.0L814.0 170.0" class="axis"/>
<text x="711.0" y="174.0" class="tick end">0</text>
<path d="M716.0 148.0L814.0 148.0" class="grid"/>
<path d="M716.0 126.0L814.0 126.0" class="grid"/>
<text x="711.0" y="130.0" class="tick end">2</text>
<polyline class="line more" points="716.0,149.8 721.2,149.3 726.3,152.8 731.5,152.6 736.6,150.6 741.8,126.6 746.9,127.8 752.1,126.2 757.3,126.4 762.4,127.0 767.6,126.0 772.9,126.8 777.9,126.3 783.0,126.0 788.2,126.7 793.4,127.1 798.5,126.0 803.7,127.3 808.8,127.2 814.0,126.0"><title>Apache Kafka, round 1, from 17:42:33 UTC</title></polyline>
<polyline class="line more" points="716.0,153.1 721.2,153.7 726.3,151.7 731.5,153.5 736.6,152.4 741.8,127.1 747.0,127.7 752.1,128.0 757.3,126.4 762.5,127.1 767.6,126.0 772.8,128.8 777.9,126.0 783.0,127.8 788.2,126.2 793.4,126.0 798.5,128.7 803.6,126.0 808.8,126.8 814.0,126.2"><title>Apache Kafka, round 3, from 17:53:37 UTC</title></polyline>
<polyline class="line" points="716.0,151.3 721.2,153.7 726.3,153.7 731.5,153.1 736.6,151.4 741.8,127.6 747.0,126.0 752.1,126.7 757.3,127.9 762.4,127.0 767.6,126.0 772.7,126.2 777.9,127.3 783.1,126.3 788.2,126.0 793.4,126.0 798.6,126.2 803.8,127.3 808.8,126.3 814.0,127.7"><title>Apache Kafka, round 2, from 17:48:10 UTC</title></polyline>
<path class="window" d="M736.6 186.0H813.9V230.0H736.6z"/>
<path d="M716.0 230.0L814.0 230.0" class="axis"/>
<text x="711.0" y="234.0" class="tick end">0</text>
<path d="M716.0 208.0L814.0 208.0" class="grid"/>
<path d="M716.0 186.0L814.0 186.0" class="grid"/>
<text x="711.0" y="190.0" class="tick end">2</text>
<polyline class="line more" points="716.0,192.8 721.2,191.9 726.3,191.7 731.5,191.3 736.6,193.4 741.8,188.4 746.9,189.1 752.1,189.5 757.2,187.8 762.4,189.1 767.6,188.4 772.7,188.2 777.9,188.2 783.0,189.1 788.2,188.4 793.3,189.3 798.5,188.0 803.6,189.4 808.8,188.4 814.0,188.7"><title>Apache Pulsar, round 1, from 08:26:24 UTC</title></polyline>
<polyline class="line more" points="716.0,194.6 721.2,193.9 726.3,193.0 731.5,193.3 736.6,192.0 741.8,188.8 746.9,188.0 752.1,188.9 757.2,188.4 762.4,189.3 767.6,188.4 772.7,188.2 777.9,188.2 783.0,189.3 788.2,188.4 793.3,188.6 798.5,188.4 803.6,188.6 808.8,188.4 813.9,188.2"><title>Apache Pulsar, round 2, from 12:49:13 UTC</title></polyline>
<polyline class="line" points="716.0,193.7 721.2,193.7 726.3,193.9 731.5,190.9 736.6,192.6 741.8,188.2 746.9,188.5 752.1,188.4 757.2,188.6 762.4,189.1 767.6,188.9 772.7,188.4 777.9,188.6 783.0,189.3 788.2,188.2 793.3,188.4 798.5,188.4 803.6,188.4 808.8,188.7 813.9,188.2"><title>Apache Pulsar, round 3, from 14:15:20 UTC</title></polyline>
<path class="window" d="M736.6 246.0H813.9V290.0H736.6z"/>
<path d="M716.0 290.0L814.0 290.0" class="axis"/>
<text x="711.0" y="294.0" class="tick end">0</text>
<path d="M716.0 268.0L814.0 268.0" class="grid"/>
<path d="M716.0 246.0L814.0 246.0" class="grid"/>
<text x="711.0" y="250.0" class="tick end">2</text>
<polyline class="line more" points="716.0,262.5 721.2,257.0 726.3,257.4 731.5,254.6 736.6,253.7 741.8,256.1 746.9,257.4 752.1,262.5 757.2,259.6 762.4,254.6 767.6,258.8 772.7,256.8 777.9,254.8 783.0,254.4 788.2,259.6 793.3,260.3 798.5,261.6 803.6,264.7 808.8,255.7 813.9,254.1"><title>Redis Streams, round 2, from 12:50:55 UTC</title></polyline>
<polyline class="line more" points="716.0,254.1 721.2,257.2 726.3,256.3 731.5,257.9 736.6,254.1 741.8,256.6 746.9,254.8 752.1,255.7 757.2,254.6 762.4,255.2 767.6,260.1 772.7,260.1 777.9,257.7 783.0,255.9 788.2,253.7 793.3,255.9 798.5,254.1 803.6,255.5 808.8,259.4 813.9,264.3"><title>Redis Streams, round 3, from 14:17:01 UTC</title></polyline>
<polyline class="line" points="716.0,254.1 721.2,255.0 726.3,254.1 731.5,256.6 736.6,255.0 741.8,256.6 746.9,258.1 752.1,255.9 757.2,254.6 762.4,255.0 767.6,254.6 772.7,259.0 777.9,257.9 783.0,259.0 788.2,268.0 793.3,259.4 798.5,255.2 803.6,254.8 808.8,255.5 813.9,260.8"><title>Redis Streams, round 1, from 08:28:06 UTC</title></polyline>
<path class="window" d="M736.6 306.0H813.9V350.0H736.6z"/>
<path d="M716.0 350.0L814.0 350.0" class="axis"/>
<text x="711.0" y="354.0" class="tick end">0</text>
<path d="M716.0 328.0L814.0 328.0" class="grid"/>
<path d="M716.0 306.0L814.0 306.0" class="grid"/>
<text x="711.0" y="310.0" class="tick end">2</text>
<polyline class="line more" points="716.0,333.9 721.2,332.6 726.3,333.7 731.5,333.3 736.6,333.7 741.8,333.1 746.9,332.8 752.1,332.4 757.2,333.7 762.4,333.1 767.6,332.8 772.7,333.3 777.9,333.9 783.0,332.4 788.2,332.6 793.3,333.3 798.5,332.8 803.6,332.8 808.8,332.4 813.9,332.4"><title>NATS JetStream, round 1, from 08:25:36 UTC</title></polyline>
<polyline class="line more" points="716.0,334.6 721.2,334.2 726.3,333.3 731.5,334.2 736.6,332.8 741.8,333.1 746.9,334.2 752.1,332.6 757.2,333.1 762.4,333.3 767.6,333.7 772.7,333.9 777.9,334.2 783.0,334.8 788.2,334.8 793.3,334.4 798.5,333.9 803.6,334.4 808.8,334.6 814.0,334.0"><title>NATS JetStream, round 3, from 14:14:32 UTC</title></polyline>
<polyline class="line" points="716.0,333.5 721.2,334.2 726.3,332.8 731.5,332.6 736.6,333.1 741.8,332.6 746.9,333.5 752.1,333.3 757.2,333.1 762.4,334.2 767.6,333.5 772.7,333.7 777.9,333.3 783.0,333.3 788.2,333.5 793.3,332.8 798.5,333.3 803.6,333.1 808.8,334.4 813.9,333.5"><title>NATS JetStream, round 2, from 12:48:26 UTC</title></polyline>
<path class="window" d="M736.6 366.0H813.9V410.0H736.6z"/>
<path d="M716.0 410.0L814.0 410.0" class="axis"/>
<text x="711.0" y="414.0" class="tick end">0</text>
<path d="M716.0 388.0L814.0 388.0" class="grid"/>
<path d="M716.0 366.0L814.0 366.0" class="grid"/>
<text x="711.0" y="370.0" class="tick end">2</text>
<polyline class="line more" points="716.0,399.7 721.2,400.5 726.3,401.0 731.5,399.2 736.6,401.4 741.8,399.7 746.9,400.1 752.1,400.1 757.2,399.9 762.4,399.7 767.6,400.1 772.7,400.1 777.9,398.3 783.0,397.7 788.2,399.4 793.3,400.3 798.5,399.7 803.6,399.7 808.8,400.5 813.9,399.7"><title>Apache RocketMQ, round 1, from 08:27:28 UTC</title></polyline>
<polyline class="line more" points="716.0,401.4 721.2,400.5 726.3,400.8 731.5,401.0 736.6,401.2 741.8,401.0 746.9,401.6 752.1,401.2 757.2,400.3 762.4,400.5 767.6,401.2 772.7,399.9 777.9,399.4 783.0,400.3 788.2,399.9 793.3,400.8 798.5,398.8 803.6,399.9 808.8,400.1 813.9,400.1"><title>Apache RocketMQ, round 2, from 12:50:16 UTC</title></polyline>
<polyline class="line" points="716.0,402.1 721.2,402.1 726.3,401.2 731.5,400.8 736.6,401.2 741.8,401.2 746.9,400.1 752.1,401.0 757.2,400.8 762.4,401.4 767.6,399.9 772.7,401.2 777.9,400.1 783.0,400.1 788.2,401.0 793.3,401.2 798.5,402.1 803.6,402.5 808.8,402.5 813.9,401.0"><title>Apache RocketMQ, round 3, from 14:16:23 UTC</title></polyline>
<text x="716.0" y="426.0" class="tick">0 s</text>
<text x="814.0" y="426.0" class="tick end">19 s</text>
<text x="0.0" y="80.0" class="strip">Deras</text>
<text x="0.0" y="96.0" class="unit">17:41, 17:47, 17:52</text>
<text x="0.0" y="140.0" class="strip">Apache Kafka</text>
<text x="0.0" y="156.0" class="unit">17:42, 17:48, 17:53</text>
<text x="0.0" y="200.0" class="strip">Apache Pulsar</text>
<text x="0.0" y="216.0" class="unit">08:26, 12:49, 14:15</text>
<text x="0.0" y="260.0" class="strip">Redis Streams</text>
<text x="0.0" y="276.0" class="unit">08:28, 12:50, 14:17</text>
<text x="0.0" y="320.0" class="strip">NATS JetStream</text>
<text x="0.0" y="336.0" class="unit">08:25, 12:48, 14:14</text>
<text x="0.0" y="380.0" class="strip">Apache RocketMQ</text>
<text x="0.0" y="396.0" class="unit">08:27, 12:50, 14:16</text>
</svg>
</div>
</figure>

Each line is a round, the middle one drawn strongly, and below each name is when its rounds began (UTC). The shaded part is what the tables measure; before it are the last 4 seconds of the warm-up.

<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 220" role="img" aria-label="Ack p99 at 5,000 messages a second">
<text x="0.0" y="16.0" class="title">Ack p99 at 5,000 messages a second</text>
<text x="136.0" y="52.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 38.0h0.2a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-0.2z"><title>NATS JetStream: 1.2 ms (runs from 0.89 ms to 1.2 ms)</title></path>
<text x="161.3" y="52.0" class="value">1.2 ms</text>
<text x="136.0" y="82.0" class="name">Redis Streams</text>
<path class="bar" d="M148 68.0h1.2a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-1.2z"><title>Redis Streams: 1.5 ms (runs from 0.97 ms to 7.7 ms)</title></path>
<path d="M150.7 77.0L169.2 77.0" class="range"/>
<path d="M150.7 73.0L150.7 81.0" class="range"/>
<path d="M169.2 73.0L169.2 81.0" class="range"/>
<text x="179.2" y="82.0" class="value">1.5 ms</text>
<text x="136.0" y="112.0" class="name own">Deras</text>
<path class="bar own" d="M148 98.0h5.3a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-5.3z"><title>Deras: 3.0 ms (runs from 2.0 ms to 3.9 ms)</title></path>
<path d="M153.5 107.0L158.9 107.0" class="range"/>
<path d="M153.5 103.0L153.5 111.0" class="range"/>
<path d="M158.9 103.0L158.9 111.0" class="range"/>
<text x="168.9" y="112.0" class="value">3.0 ms</text>
<text x="136.0" y="142.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 128.0h15.2a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-15.2z"><title>Apache Pulsar: 6.6 ms (runs from 6.0 ms to 7.9 ms)</title></path>
<path d="M164.5 137.0L169.8 137.0" class="range"/>
<path d="M164.5 133.0L164.5 141.0" class="range"/>
<path d="M169.8 133.0L169.8 141.0" class="range"/>
<text x="179.8" y="142.0" class="value">6.6 ms</text>
<text x="136.0" y="172.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 158.0h89.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-89.4z"><title>Apache Kafka: 34 ms (runs from 26 ms to 39 ms)</title></path>
<path d="M219.1 167.0L255.3 167.0" class="range"/>
<path d="M219.1 163.0L219.1 171.0" class="range"/>
<path d="M255.3 163.0L255.3 171.0" class="range"/>
<text x="265.3" y="172.0" class="value">34 ms</text>
<text x="136.0" y="202.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 188.0h394.6a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-394.6z"><title>Apache RocketMQ: 145 ms (runs from 106 ms to 175 ms)</title></path>
<path d="M439.3 197.0L630.0 197.0" class="range"/>
<path d="M439.3 193.0L439.3 201.0" class="range"/>
<path d="M630.0 193.0L630.0 201.0" class="range"/>
<text x="640.0" y="202.0" class="value">145 ms</text>
<path d="M148.0 32.0L148.0 212.0" class="axis"/>
</svg>
</div>
</figure>


<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 220" role="img" aria-label="CPUs the server uses at 5,000 messages a second">
<text x="0.0" y="16.0" class="title">CPUs the server uses at 5,000 messages a second</text>
<text x="136.0" y="52.0" class="name">Redis Streams</text>
<path class="bar" d="M148 38.0h152.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-152.0z"><title>Redis Streams: 0.64 (runs from 0.61 to 0.69)</title></path>
<path d="M295.3 47.0L315.9 47.0" class="range"/>
<path d="M295.3 43.0L295.3 51.0" class="range"/>
<path d="M315.9 43.0L315.9 51.0" class="range"/>
<text x="325.9" y="52.0" class="value">0.64</text>
<text x="136.0" y="82.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 68.0h180.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-180.4z"><title>Apache Pulsar: 0.76 (runs from 0.73 to 0.89)</title></path>
<path d="M325.6 77.0L364.2 77.0" class="range"/>
<path d="M325.6 73.0L325.6 81.0" class="range"/>
<path d="M364.2 73.0L364.2 81.0" class="range"/>
<text x="374.2" y="82.0" class="value">0.76</text>
<text x="136.0" y="112.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 98.0h204.7a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-204.7z"><title>NATS JetStream: 0.86 (runs from 0.80 to 0.89)</title></path>
<path d="M342.1 107.0L362.4 107.0" class="range"/>
<path d="M342.1 103.0L342.1 111.0" class="range"/>
<path d="M362.4 103.0L362.4 111.0" class="range"/>
<text x="372.4" y="112.0" class="value">0.86</text>
<text x="136.0" y="142.0" class="name own">Deras</text>
<path class="bar own" d="M148 128.0h214.2a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-214.2z"><title>Deras: 0.90 (runs from 0.88 to 0.93)</title></path>
<path d="M361.0 137.0L372.9 137.0" class="range"/>
<path d="M361.0 133.0L361.0 141.0" class="range"/>
<path d="M372.9 133.0L372.9 141.0" class="range"/>
<text x="382.9" y="142.0" class="value">0.90</text>
<text x="136.0" y="172.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 158.0h453.2a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-453.2z"><title>Apache Kafka: 1.88 (runs from 1.86 to 1.93)</title></path>
<path d="M598.8 167.0L616.1 167.0" class="range"/>
<path d="M598.8 163.0L598.8 171.0" class="range"/>
<path d="M616.1 163.0L616.1 171.0" class="range"/>
<text x="626.1" y="172.0" class="value">1.88</text>
<text x="136.0" y="202.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 188.0h477.9a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-477.9z"><title>Apache RocketMQ: 1.99 (runs from 1.98 to 1.99)</title></path>
<path d="M627.4 197.0L630.0 197.0" class="range"/>
<path d="M627.4 193.0L627.4 201.0" class="range"/>
<path d="M630.0 193.0L630.0 201.0" class="range"/>
<text x="640.0" y="202.0" class="value">1.99</text>
<path d="M148.0 32.0L148.0 212.0" class="axis"/>
</svg>
</div>
</figure>


<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 220" role="img" aria-label="Messages a second for each CPU the server used, at full speed">
<text x="0.0" y="16.0" class="title">Messages a second for each CPU the server used, at full speed</text>
<text x="136.0" y="52.0" class="name own">Deras</text>
<path class="bar own" d="M148 38.0h477.3a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-477.3z"><title>Deras: 385 thousand (runs from 358 thousand to 386 thousand)</title></path>
<path d="M595.7 47.0L630.0 47.0" class="range"/>
<path d="M595.7 43.0L595.7 51.0" class="range"/>
<path d="M630.0 43.0L630.0 51.0" class="range"/>
<text x="640.0" y="52.0" class="value">385 thousand</text>
<text x="136.0" y="82.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 68.0h333.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-333.4z"><title>Apache Kafka: 269 thousand (runs from 240 thousand to 281 thousand)</title></path>
<path d="M448.0 77.0L499.5 77.0" class="range"/>
<path d="M448.0 73.0L448.0 81.0" class="range"/>
<path d="M499.5 73.0L499.5 81.0" class="range"/>
<text x="509.5" y="82.0" class="value">269 thousand</text>
<text x="136.0" y="112.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 98.0h117.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-117.5z"><title>Apache Pulsar: 97 thousand (runs from 94 thousand to 102 thousand)</title></path>
<path d="M265.0 107.0L275.1 107.0" class="range"/>
<path d="M265.0 103.0L265.0 111.0" class="range"/>
<path d="M275.1 103.0L275.1 111.0" class="range"/>
<text x="285.1" y="112.0" class="value">97 thousand</text>
<text x="136.0" y="142.0" class="name">Redis Streams</text>
<path class="bar" d="M148 128.0h116.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-116.0z"><title>Redis Streams: 95 thousand (runs from 89 thousand to 103 thousand)</title></path>
<path d="M258.8 137.0L276.2 137.0" class="range"/>
<path d="M258.8 133.0L258.8 141.0" class="range"/>
<path d="M276.2 133.0L276.2 141.0" class="range"/>
<text x="286.2" y="142.0" class="value">95 thousand</text>
<text x="136.0" y="172.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 158.0h44.9a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-44.9z"><title>NATS JetStream: 38 thousand (runs from 38 thousand to 39 thousand)</title></path>
<path d="M194.9 167.0L196.7 167.0" class="range"/>
<path d="M194.9 163.0L194.9 171.0" class="range"/>
<path d="M196.7 163.0L196.7 171.0" class="range"/>
<text x="206.7" y="172.0" class="value">38 thousand</text>
<text x="136.0" y="202.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 188.0h13.9a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-13.9z"><title>Apache RocketMQ: 14 thousand (runs from 13 thousand to 14 thousand)</title></path>
<text x="175.3" y="202.0" class="value">14 thousand</text>
<path d="M148.0 32.0L148.0 212.0" class="axis"/>
</svg>
</div>
</figure>


<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 220" role="img" aria-label="Memory of the server at the end of a run at full speed">
<text x="0.0" y="16.0" class="title">Memory of the server at the end of a run at full speed</text>
<text x="136.0" y="52.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 38.0h12.7a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-12.7z"><title>NATS JetStream: 107 MiB (runs from 101 MiB to 122 MiB)</title></path>
<path d="M162.8 47.0L165.9 47.0" class="range"/>
<path d="M162.8 43.0L162.8 51.0" class="range"/>
<path d="M165.9 43.0L165.9 51.0" class="range"/>
<text x="175.9" y="52.0" class="value">107 MiB</text>
<text x="136.0" y="82.0" class="name">Redis Streams</text>
<path class="bar" d="M148 68.0h88.8a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-88.8z"><title>Redis Streams: 625 MiB (runs from 622 MiB to 1,247 MiB)</title></path>
<path d="M239.4 77.0L331.2 77.0" class="range"/>
<path d="M239.4 73.0L239.4 81.0" class="range"/>
<path d="M331.2 73.0L331.2 81.0" class="range"/>
<text x="341.2" y="82.0" class="value">625 MiB</text>
<text x="136.0" y="112.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 98.0h166.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-166.4z"><title>Apache Kafka: 1,153 MiB (runs from 1,151 MiB to 1,159 MiB)</title></path>
<path d="M317.1 107.0L318.3 107.0" class="range"/>
<path d="M317.1 103.0L317.1 111.0" class="range"/>
<path d="M318.3 103.0L318.3 111.0" class="range"/>
<text x="328.3" y="112.0" class="value">1,153 MiB</text>
<text x="136.0" y="142.0" class="name own">Deras</text>
<path class="bar own" d="M148 128.0h250.6a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-250.6z"><title>Deras: 1,726 MiB (runs from 1,723 MiB to 1,735 MiB)</title></path>
<path d="M401.1 137.0L402.9 137.0" class="range"/>
<path d="M401.1 133.0L401.1 141.0" class="range"/>
<path d="M402.9 133.0L402.9 141.0" class="range"/>
<text x="412.9" y="142.0" class="value">1,726 MiB</text>
<text x="136.0" y="172.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 158.0h407.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-407.0z"><title>Apache RocketMQ: 2,791 MiB (runs from 2,756 MiB to 2,803 MiB)</title></path>
<path d="M552.9 167.0L559.8 167.0" class="range"/>
<path d="M552.9 163.0L552.9 171.0" class="range"/>
<path d="M559.8 163.0L559.8 171.0" class="range"/>
<text x="569.8" y="172.0" class="value">2,791 MiB</text>
<text x="136.0" y="202.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 188.0h475.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-475.5z"><title>Apache Pulsar: 3,257 MiB (runs from 3,242 MiB to 3,281 MiB)</title></path>
<path d="M624.3 197.0L630.0 197.0" class="range"/>
<path d="M624.3 193.0L624.3 201.0" class="range"/>
<path d="M630.0 193.0L630.0 201.0" class="range"/>
<text x="640.0" y="202.0" class="value">3,257 MiB</text>
<path d="M148.0 32.0L148.0 212.0" class="axis"/>
</svg>
</div>
</figure>


### When more and more comes in

One server after the other gets 10,000 messages a second, then more every 10 seconds, whether it keeps up or not. Latency counts from when a message was due, so a server that stalls cannot hide it. A line ends before the first rate that was too much: less than 99% acknowledged, or consumers more than a second behind.

<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 468" role="img" aria-label="At a worker p99 as the rate rises, each system beside Deras">
<text x="0.0" y="16.0" class="title">At a worker p99 as the rate rises, each system beside Deras</text>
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
<polyline class="line rival" points="46.0,155.5 101.6,158.0 143.7,158.8 185.8,155.3 210.4,155.1 227.9,151.2 252.5,135.5 270.0,115.1"><title>Apache Kafka</title></polyline>
<circle class="line rival" cx="46.0" cy="155.5" r="3"/>
<circle class="line rival" cx="101.6" cy="158.0" r="3"/>
<circle class="line rival" cx="143.7" cy="158.8" r="3"/>
<circle class="line rival" cx="185.8" cy="155.3" r="3"/>
<circle class="line rival" cx="210.4" cy="155.1" r="3"/>
<circle class="line rival" cx="227.9" cy="151.2" r="3"/>
<circle class="line rival" cx="252.5" cy="135.5" r="3"/>
<circle class="line rival" cx="270.0" cy="115.1" r="3"/>
<polyline class="line own" points="46.0,214.3 101.6,206.7 143.7,202.8 185.8,195.9 210.4,158.4 227.9,193.6 252.5,156.9 270.0,145.7"><title>Deras</title></polyline>
<circle class="line own" cx="46.0" cy="214.3" r="3"/>
<circle class="line own" cx="101.6" cy="206.7" r="3"/>
<circle class="line own" cx="143.7" cy="202.8" r="3"/>
<circle class="line own" cx="185.8" cy="195.9" r="3"/>
<circle class="line own" cx="210.4" cy="158.4" r="3"/>
<circle class="line own" cx="227.9" cy="193.6" r="3"/>
<circle class="line own" cx="252.5" cy="156.9" r="3"/>
<circle class="line own" cx="270.0" cy="145.7" r="3"/>
<text x="318.0" y="62.0" class="strip">NATS JetStream</text>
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
<path d="M457.8 70.0L457.8 220.0" class="limit"/>
<polyline class="line rival" points="318.0,204.5 373.6,183.5 415.7,161.9"><title>NATS JetStream</title></polyline>
<circle class="line rival" cx="318.0" cy="204.5" r="3"/>
<circle class="line rival" cx="373.6" cy="183.5" r="3"/>
<circle class="line rival" cx="415.7" cy="161.9" r="3"/>
<polyline class="line own" points="318.0,214.3 373.6,206.7 415.7,202.8 457.8,195.9 482.4,158.4 499.9,193.6 524.5,156.9 542.0,145.7"><title>Deras</title></polyline>
<circle class="line own" cx="318.0" cy="214.3" r="3"/>
<circle class="line own" cx="373.6" cy="206.7" r="3"/>
<circle class="line own" cx="415.7" cy="202.8" r="3"/>
<circle class="line own" cx="457.8" cy="195.9" r="3"/>
<circle class="line own" cx="482.4" cy="158.4" r="3"/>
<circle class="line own" cx="499.9" cy="193.6" r="3"/>
<circle class="line own" cx="524.5" cy="156.9" r="3"/>
<circle class="line own" cx="542.0" cy="145.7" r="3"/>
<text x="590.0" y="62.0" class="strip">Apache Pulsar</text>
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
<path d="M754.4 70.0L754.4 220.0" class="limit"/>
<polyline class="line rival" points="590.0,173.2 645.6,158.5 687.7,157.4 729.8,142.6"><title>Apache Pulsar</title></polyline>
<circle class="line rival" cx="590.0" cy="173.2" r="3"/>
<circle class="line rival" cx="645.6" cy="158.5" r="3"/>
<circle class="line rival" cx="687.7" cy="157.4" r="3"/>
<circle class="line rival" cx="729.8" cy="142.6" r="3"/>
<polyline class="line own" points="590.0,214.3 645.6,206.7 687.7,202.8 729.8,195.9 754.4,158.4 771.9,193.6 796.5,156.9 814.0,145.7"><title>Deras</title></polyline>
<circle class="line own" cx="590.0" cy="214.3" r="3"/>
<circle class="line own" cx="645.6" cy="206.7" r="3"/>
<circle class="line own" cx="687.7" cy="202.8" r="3"/>
<circle class="line own" cx="729.8" cy="195.9" r="3"/>
<circle class="line own" cx="754.4" cy="158.4" r="3"/>
<circle class="line own" cx="771.9" cy="193.6" r="3"/>
<circle class="line own" cx="796.5" cy="156.9" r="3"/>
<circle class="line own" cx="814.0" cy="145.7" r="3"/>
<text x="46.0" y="270.0" class="strip">Apache RocketMQ</text>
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
<path d="M46.0 278.0L46.0 428.0" class="limit"/>
<polyline class="line rival" points=""><title>Apache RocketMQ</title></polyline>
<polyline class="line own" points="46.0,422.3 101.6,414.7 143.7,410.8 185.8,403.9 210.4,366.4 227.9,401.6 252.5,364.9 270.0,353.7"><title>Deras</title></polyline>
<circle class="line own" cx="46.0" cy="422.3" r="3"/>
<circle class="line own" cx="101.6" cy="414.7" r="3"/>
<circle class="line own" cx="143.7" cy="410.8" r="3"/>
<circle class="line own" cx="185.8" cy="403.9" r="3"/>
<circle class="line own" cx="210.4" cy="366.4" r="3"/>
<circle class="line own" cx="227.9" cy="401.6" r="3"/>
<circle class="line own" cx="252.5" cy="364.9" r="3"/>
<circle class="line own" cx="270.0" cy="353.7" r="3"/>
<text x="318.0" y="270.0" class="strip">Redis Streams</text>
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
<path d="M482.4 278.0L482.4 428.0" class="limit"/>
<polyline class="line rival" points="318.0,382.1 373.6,402.6 415.7,389.2 457.8,302.7"><title>Redis Streams</title></polyline>
<circle class="line rival" cx="318.0" cy="382.1" r="3"/>
<circle class="line rival" cx="373.6" cy="402.6" r="3"/>
<circle class="line rival" cx="415.7" cy="389.2" r="3"/>
<circle class="line rival" cx="457.8" cy="302.7" r="3"/>
<polyline class="line own" points="318.0,422.3 373.6,414.7 415.7,410.8 457.8,403.9 482.4,366.4 499.9,401.6 524.5,364.9 542.0,353.7"><title>Deras</title></polyline>
<circle class="line own" cx="318.0" cy="422.3" r="3"/>
<circle class="line own" cx="373.6" cy="414.7" r="3"/>
<circle class="line own" cx="415.7" cy="410.8" r="3"/>
<circle class="line own" cx="457.8" cy="403.9" r="3"/>
<circle class="line own" cx="482.4" cy="366.4" r="3"/>
<circle class="line own" cx="499.9" cy="401.6" r="3"/>
<circle class="line own" cx="524.5" cy="364.9" r="3"/>
<circle class="line own" cx="542.0" cy="353.7" r="3"/>
</svg>
</div>
</figure>


### Catching up with a backlog

Producers send up to 2 million messages of 1 KiB, or as many as they can in a minute, before the first consumer connects. Then the consumers come, while producers go on at a steady pace. All of it fits into memory, so this is not about reading from the disk.

<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 220" role="img" aria-label="Messages of a backlog read in a second">
<text x="0.0" y="16.0" class="title">Messages of a backlog read in a second</text>
<text x="136.0" y="52.0" class="name own">Deras</text>
<path class="bar own" d="M148 38.0h479.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-479.0z"><title>Deras: 829 thousand/s (runs from 829 thousand/s to 829 thousand/s)</title></path>
<text x="640.0" y="52.0" class="value">829 thousand/s</text>
<text x="136.0" y="82.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 68.0h120.1a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-120.1z"><title>Apache Kafka: 212 thousand/s (runs from 212 thousand/s to 212 thousand/s)</title></path>
<text x="281.1" y="82.0" class="value">212 thousand/s</text>
<text x="136.0" y="112.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 98.0h71.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-71.4z"><title>Apache Pulsar: 128 thousand/s (runs from 128 thousand/s to 128 thousand/s)</title></path>
<text x="232.4" y="112.0" class="value">128 thousand/s</text>
<text x="136.0" y="142.0" class="name">Redis Streams</text>
<path class="bar" d="M148 128.0h54.2a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-54.2z"><title>Redis Streams: 98 thousand/s (runs from 98 thousand/s to 98 thousand/s)</title></path>
<text x="215.2" y="142.0" class="value">98 thousand/s</text>
<text x="136.0" y="172.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 158.0h37.2a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-37.2z"><title>NATS JetStream: 69 thousand/s (runs from 69 thousand/s to 69 thousand/s)</title></path>
<text x="198.2" y="172.0" class="value">69 thousand/s</text>
<text x="136.0" y="202.0" class="name">Apache RocketMQ</text>
<text x="150.0" y="202.0" class="none">did not catch up in 2 minutes</text>
<path d="M148.0 32.0L148.0 212.0" class="axis"/>
</svg>
</div>
</figure>

| System | Waiting | Caught up after | Ack p99 before | Ack p99 meanwhile |
| --- | --- | --- | --- | --- |
| Deras | 2.03 million | 2.5 s | 22 ms | 28 ms |
| Apache Kafka | 2.03 million | 9.8 s | 12 ms | 39 ms |
| NATS JetStream | 2.03 million | 31.6 s | 0.65 ms | 52 ms |
| Apache Pulsar | 2.03 million | 16.5 s | 33 ms | 2179 ms |
| Apache RocketMQ | 2.03 million | never | 87 ms | 564 ms |
| Redis Streams | 2.03 million | 21.2 s | 245 ms | 9790 ms |

### Killed and started again

The server is killed with `kill -9` under load and started again at once, on the data it left. The clock runs until a new producer has a message acknowledged, so the start of the container and of its runtime counts. Then every message that was acknowledged is looked for. The system keeps what a program wrote before it was killed, so this says nothing about a power cut.

Most of the time of Kafka is a lease. After a kill, its controller takes the broker back once the session of the killed one runs out, after 9 seconds by default (`broker.session.timeout.ms`). In a cluster, other brokers can serve the partitions in that time.

<figure class="bench-figure">
<div tabindex="0" role="region" aria-label="Chart">
<svg class="chart" viewBox="0 0 820 220" role="img" aria-label="Seconds from the kill until a message is acknowledged again">
<text x="0.0" y="16.0" class="title">Seconds from the kill until a message is acknowledged again</text>
<text x="136.0" y="52.0" class="name">NATS JetStream</text>
<path class="bar" d="M148 38.0h3.4a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-3.4z"><title>NATS JetStream: 0.2 s (runs from 0.2 s to 0.2 s)</title></path>
<text x="164.4" y="52.0" class="value">0.2 s</text>
<text x="136.0" y="82.0" class="name own">Deras</text>
<path class="bar own" d="M148 68.0h8.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-8.5z"><title>Deras: 0.3 s (runs from 0.3 s to 0.3 s)</title></path>
<text x="169.5" y="82.0" class="value">0.3 s</text>
<text x="136.0" y="112.0" class="name">Redis Streams</text>
<path class="bar" d="M148 98.0h36.9a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-36.9z"><title>Redis Streams: 1.2 s (runs from 1.2 s to 1.2 s)</title></path>
<text x="197.9" y="112.0" class="value">1.2 s</text>
<text x="136.0" y="142.0" class="name">Apache RocketMQ</text>
<path class="bar" d="M148 128.0h187.5a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-187.5z"><title>Apache RocketMQ: 5.7 s (runs from 5.7 s to 5.7 s)</title></path>
<text x="348.5" y="142.0" class="value">5.7 s</text>
<text x="136.0" y="172.0" class="name">Apache Pulsar</text>
<path class="bar" d="M148 158.0h410.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-410.0z"><title>Apache Pulsar: 12.5 s (runs from 12.5 s to 12.5 s)</title></path>
<text x="571.0" y="172.0" class="value">12.5 s</text>
<text x="136.0" y="202.0" class="name">Apache Kafka</text>
<path class="bar" d="M148 188.0h479.0a3.0 3.0 0 0 1 3.0 3.0v12.0a3.0 3.0 0 0 1 -3.0 3.0h-479.0z"><title>Apache Kafka: 14.5 s (runs from 14.5 s to 14.5 s)</title></path>
<text x="640.0" y="202.0" class="value">14.5 s</text>
<path d="M148.0 32.0L148.0 212.0" class="axis"/>
</svg>
</div>
</figure>

| System | Acknowledges again after | Consumers read again after | Acknowledged | Lost | Came twice |
| --- | --- | --- | --- | --- | --- |
| Deras | 0.3 s | 0.3 s | 100854 | 0 | 5 |
| Apache Kafka | 14.5 s | 13.9 s | 100049 | 0 | 169 |
| NATS JetStream | 0.2 s | 0.2 s | 100141 | 0 | 10 |
| Apache Pulsar | 12.5 s | 11.4 s | 100149 | 0 | 4403 |
| Apache RocketMQ | 5.7 s | 5.7 s | 69954 | 0 | 4998 |
| Redis Streams | 1.2 s | 0.3 s | 100204 | 0 | 66 |

## What did better than Deras

On the disk before the ack:

- **At a worker p99:** Redis Streams and RabbitMQ.
- **CPUs:** Apache Pulsar, Redis Streams and NATS JetStream.
- **Memory:** Apache Kafka, Redis Streams, RabbitMQ and NATS JetStream.

Acknowledged before it is on the disk:

- **Ack p50:** Redis Streams and NATS JetStream.
- **Ack p99:** Redis Streams and NATS JetStream.
- **At a worker p50:** Redis Streams and NATS JetStream.
- **At a worker p99:** Redis Streams and NATS JetStream.
- **CPUs:** Apache Pulsar, Redis Streams and NATS JetStream.
- **Memory:** Apache Kafka, Redis Streams and NATS JetStream.

## Messages that came twice, or not at all

Over all runs of a system. Whatever is not listed delivered each message once.

| System | Acknowledges | Came again | Did not come in time | Refused or not answered |
| --- | --- | --- | --- | --- |
| NATS JetStream | once it is on the disk | 0 | 40731 | 0 |
| Apache RocketMQ | once it is on the disk | 0 | 0 | 35423 |
| Apache RocketMQ | before it is on the disk | 0 | 0 | 102813 |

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

Three systems of that comparison are missing here. Redpanda has no queues in the release measured. Apache Iggy keeps one offset for each partition and consumer group, and Redis Pub/Sub keeps nothing, so neither can acknowledge one message by itself.

## What was the same for all

- **Load:** 8 producers and 64 workers, each with a connection of its own. Systems with partitions have 16, and the others one queue, as an application would make it. Values are random bytes, and nothing is compressed.
- **Work:** none where the queue is kept filled. At 5,000 messages a second, a worker waits 1 ms for each. It takes the next one without waiting for the answer to its acknowledgement, and may hold 256 messages, so that it does not wait for the network. The broker of Kafka hands out whole batches of a producer, so its workers may hold more, and that of RocketMQ 32 at a time.
- **Limits:** producers wait while 65,536 messages are in the queue.
- **Server:** CPUs 0,1 and 8 GiB of memory, page cache included, in a container on the network of the host.
- **Runs:** 3 of each, a full round of all systems before the next, each on an empty server. Producers send 100 MB a second for 15 s, or the fixed rate for 20 s, before 15 s are measured. Tables show the middle run, and the lowest and highest in brackets.
- **Rest:** another system goes first in each round, and the disk rests before every run, as [in the comparison of streams](@/docs/how-it-works/comparison.md).

## Machine

| | |
| --- | --- |
| CPU | Intel(R) Xeon(R) Processor @ 2.10GHz, 4 of them |
| CPUs of the load | 2,3 |
| Memory | 16087 MiB |
| Kernel | Linux 6.18.44-fc-v5796, Docker 29.10.2 |
| Disk alone | writes 3033 MB/s in sequence, and syncs a block in 43 µs |

## What these numbers do not say

- **Nothing about clusters.** Every system ran as a single node without replicas. Most of them are made to run as a cluster that keeps three copies, and these numbers do not show how they do there. That comparison comes with replication, in M4.
- **Clients differ,** and with 64 workers on two CPUs they weigh much. Kafka's share consumer in librdkafka is a preview, and the client for RocketMQ was written for this.
- **Deras** writes past the page cache and keeps the newest messages itself. The builds measured here fill the room for them, 1.5 GiB of the 8 GiB a server gets, and then keep it. So their memory climbs until it is full, however close the consumers are. Newer builds [keep what consumers have yet to read](@/docs/how-it-works/storage.md): with 100,000 messages a second they stayed below 230 MiB for two minutes, where the builds before took 1.6 GiB.
- **Nothing about failures.** Every worker finishes what it takes. What Deras does with messages that are handed back is in its [own results](@/docs/how-it-works/benchmarks.md).
- **The makers of Deras ran this.** Every setting is above, and one command runs it again. If a system is set up worse than it could be, [say so](https://github.com/deras-io/deras/issues).

## Run it yourself

```sh
cargo xtask compare run --queues --data-root /path/on/the/disk/to/measure
```

It needs what [the comparison of streams](@/docs/how-it-works/comparison.md) needs, and two hours, or three more with `--trials`. [results.json](/benchmarks/queues/results.json) has the numbers of every run. Beside it are the latency histogram of each, such as [deras-synced-queue-latency-1k-1.hlog](/benchmarks/queues/deras-synced-queue-latency-1k-1.hlog), and what happened in each second, with its time, such as [deras-synced-queue-1k-1.csv](/benchmarks/queues/deras-synced-queue-1k-1.csv).
