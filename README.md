<p align="center">
  <img src="assets/logo.svg" alt="Deras" width="340">
</p>

<p align="center">
  <strong>A native Rust message broker where streams and queues share one log.</strong>
</p>

<p align="center">
  <a href="https://github.com/deras-io/deras/actions/workflows/ci.yml?query=branch%3Amain"><img src="https://github.com/deras-io/deras/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://scorecard.dev/viewer/?uri=github.com/deras-io/deras"><img src="https://api.securityscorecards.dev/projects/github.com/deras-io/deras/badge" alt="OpenSSF Scorecard"></a>
  <img src="https://img.shields.io/badge/native-Rust-E8590C?logo=rust&logoColor=white" alt="Native Rust">
  <img src="https://img.shields.io/badge/license-Apache--2.0-blue" alt="License: Apache-2.0">
  <img src="https://img.shields.io/badge/release-none%20yet-lightgrey" alt="Release: none yet">
</p>

---

Deras is a message broker built from the ground up in Rust. Every message lands in the Deras Log, one durable, partitioned log. On top of it, the same data can be read as an ordered event stream, consumed as a work queue with per-message acknowledgements, or fanned out to live subscribers.

**Where it stands:** Deras runs as a single node today. It has no authentication and no encryption yet, so only let trusted networks reach its port. Replication, the web console, metrics and access control are planned; this page says which milestone brings each.

## Why Deras

- **No acknowledged message is lost.** A write is on the disk before it is acknowledged, a damaged range is reported and never taken for the end of the log, and nothing is dropped without an explicit, counted reason. From M4, the same holds on a majority of replicas.
- **One model for streams and queues.** You do not choose between replayable history and per-message work distribution. A stream can serve both at the same time.
- **Native Rust, top to bottom.** The engine, storage, protocol, CLI and SDK are written in Rust, and consensus and the web console will be. No virtual machine, no garbage collector, no external coordination service.
- **Built for tail latency.** One thread per core, each owning its partitions, memory, and I/O. Nothing on the data path takes a lock.
- **Correctness you can check.** Every core state machine is pure and deterministic, so a node can be simulated under faults and replayed from a seed.
- **Yours to run.** Self-hosted on your servers, VMs, or Kubernetes, with no license key and no paid edition: everything is Apache-2.0. Nothing depends on a service the project runs.
- **Light to run.** One native binary with no runtime underneath, that idles at about 8 MiB. CI checks that on every change; see [Performance](#performance).

## Try it today

Until 0.0.2 is out, build it with Git and [rustup](https://rustup.rs):

```sh
git clone https://github.com/deras-io/deras.git && cd deras
cargo install --locked --path crates/deras-cli
deras dev                      # a node to try things on, until Ctrl-C
```

In a second terminal:

```sh
deras stream create orders --partitions 3
deras produce orders '{"id":7}' --key customer-1
deras consume orders

deras queue create emails      # work that is handed out, acked and retried
deras produce emails '{"to":"ana@example.com"}'
deras queue consume emails
```

The [quickstart](https://deras.aprian1337.dev/docs/get-started/quickstart/) goes on from there. The tutorials cover [streams](https://deras.aprian1337.dev/docs/get-started/first-stream/), [queues](https://deras.aprian1337.dev/docs/get-started/first-queue/), and programs in Rust for [both](https://deras.aprian1337.dev/docs/get-started/rust-program/) [of them](https://deras.aprian1337.dev/docs/get-started/first-worker/). The simulator and the full test suite run from the same clone:

```sh
cargo xtask sim --seeds 1000   # 1000 simulated runs under network faults
cargo xtask sim --seed 7       # replay one run; the trace is the same on every machine
cargo xtask ci                 # format, clippy, tests, and doc tests, as CI runs them
```

```text
seed 7: counter: 2064 steps, trace ec0b91b18817083a
seed 7: partition log: 350 steps, trace e8e12c387d86408e
seed 7: retention: 439 steps, trace fc7e4f7b49e4308a
seed 7: disk full: 665 steps, trace eb3eeb7360b0661c
seed 7: stream catalog: 239 steps, trace 30344f0d23a62be3
seed 7: cold reads: 619 steps, trace 8e30f7f2d58010c5
seed 7: idempotent producer: 286 steps, trace 81c178cb91d568ce
seed 7: serving: 406 steps, trace 1cb9b044674e7b8e
seed 7: share groups: 549 steps, trace 5883bd97d1f18ddd
seed 7: consumer groups: 645 steps, trace 89436f66f6459fc4
seed 7: stream limits: 100 steps, trace c126402673723a8b
seed 7: storage faults (misdirected write): 87 steps, trace a230ab8b5377bf94
all invariants held
```

Every release binary will be signed with Sigstore and carry a GitHub build provenance attestation, so you can check where a download came from before you run it. The pipeline already runs end to end without publishing; the [release docs](https://deras.aprian1337.dev/docs/internals/releases/) show the commands.

## Core concepts

```
Stream                     partitioned log that captures subject patterns
├── Subjects               channels such as orders.eu.created, with * and > wildcards
├── Partitions             ordered, append-only (each replicated with Raft from M4)
└── Subscriptions          each can filter by subject
    ├── Consumer group     ordered reading, partitions assigned, offsets committed
    ├── Share group        queue: ack, redelivery, dead letters
    ├── Key-shared         queue with strict order per key, parallel across keys
    ├── Failover           one active consumer, standby takes over
    ├── Live tail          ephemeral fan-out, no stored state
    └── Push               delivery to an HTTPS endpoint with signed webhooks (M3)
```

**Subjects are the channels.** Producers publish to a subject, streams capture subject patterns, and subscriptions filter by them, so you get as many fine-grained channels as you need without creating thousands of streams. Publishing to a subject no stream captures is rejected, never silently dropped.

A **queue** in Deras is a stream with a share group attached and queue-friendly defaults: messages are removed once every subscriber is done with them, and failed messages move to a dead-letter stream.

## Architecture

The design that Deras is built towards:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/architecture-dark.svg">
  <img src="assets/architecture-light.svg" alt="The architecture of Deras: clients, a cluster of nodes with one thread per core, object storage, and one log read as a stream and as a queue">
</picture>

One node of it runs today, and the [roadmap](#status) says when the rest arrives. What is inside that node:

- **Shards.** Each CPU core runs its own event loop on completion-based I/O (`io_uring` on Linux). A shard owns a set of partitions end to end: sockets, disk, and memory.
- **The Deras Log.** The storage engine: append-only segments with sparse offset and time indexes, caches that Deras manages, group commit for fsync, and recovery that only validates the tail.
- **Queue engine.** Share groups track in-flight messages in a bounded window per partition: acquisition locks, delivery counts, backoff and delayed delivery, all persisted.
- **Sans-I/O core.** Storage and queue logic never touch the clock, the network, or the disk directly. The same code runs in production and in the deterministic simulator.

Two parts are still to come. A control plane on cores of its own will serve the admin API, the HTTP gateway and the web console, so that management traffic never competes with messages (M3). And each partition will be a Raft group whose log is the partition itself, so that data is written once (M4).

The full design lives in [PLAN.md](PLAN.md).

## Features

What works today, on one node:

**Streams and channels**
- Subjects with wildcards, and subscriptions that filter by them
- Replay from any offset or timestamp
- Consumer groups with server-side, incremental assignment
- Idempotent producers, and conditional publish (expected last offset) for event sourcing
- Retention by time and size, and limits for each subject

**Queues**
- Per-message `ack`, `nack`, `release`, `reject`, and `touch` for long-running work
- Shared, key-shared, failover, and exclusive subscription modes
- Visibility timeouts, delivery limits on by default, exponential or per-attempt backoff schedules
- At-least-once dead-lettering with the reason, and redrive
- Overflow that pushes back on producers instead of dropping messages
- Delayed and scheduled delivery, message TTL, pause and purge

**Run and integrate**
- `deras dev` starts a local node in one command, and an embedded mode runs one inside Rust tests
- The `deras` CLI, with JSON output for scripts, and a Rust SDK
- `deras tune` checks and prepares a machine
- One self-contained binary. Install scripts, `.deb` and `.rpm` packages with a sandboxed systemd unit, and a multi-arch container image are built and tested in CI, and are published with the first release

What is planned:

| Milestone | What it brings |
|---|---|
| M3 | Admin API, HTTP gateway with server-sent events and WebSocket, web console with sign-in, metrics and traces, `deras top` and `deras doctor`, diagnosis that names the cause of a problem and an MCP server for AI assistants, priority lanes, ordered message groups, deduplication window, message deferral, routing rules, scheduled publish to streams, signed webhooks, OpenAPI and AsyncAPI documents |
| M4 | Replication and clustering, a balancer, partition splits, compaction by key, a key-value store, Helm chart |
| M5 | TLS, authentication, role-based access control, namespaces and quotas, single sign-on, QUIC, end-to-end payload encryption |
| M6 | Kafka and RabbitMQ clients |
| M7 | Transactions, encryption at rest, audit stream, rolling upgrades with a preflight check |
| M8 | Tiered storage and diskless streams on object storage, MQTT |
| M9 | WebAssembly transforms, schema registry, Kubernetes operator |

## Reliability

- A write is acknowledged once it is on the disk, unless you choose a faster mode for a stream.
- Every batch is checksummed and says which partition and offset it belongs to. A damaged one is reported, and data after it is never deleted because of a local fault. Repair from other copies comes with replication, in M4.
- Producers retry idempotently, consumers acknowledge only after processing succeeds, and dead-lettering never loses the original message.
- Crash-only by design: stopping is crashing and starting is recovering, so a node killed at any instant restarts safely. Invariants are asserted in production builds, and a broken one stops the node instead of corrupting data.
- Tested with deterministic simulation of disk and network faults, and with crashes and power cuts on real file systems. One node still holds the only copy of its data: back up what you cannot produce again.

## Security

**There is no authentication and no encryption yet.** Whoever can connect to a node can read, write and delete everything on it. Let only trusted machines reach the port, by firewall or private network, and send traffic that leaves your network through a tunnel you trust. The [production checklist](https://deras.aprian1337.dev/docs/guides/production-checklist/) has the rest.

What holds today: a node opens no outbound connection and loads no code at run time, the CLI's daily look for a new release can be turned off (`DERAS_NO_UPDATE_CHECK=1`), and the code is fuzzed in CI. The node runs as its own user in the packages and the image. Binaries are signed and carry build provenance from the first release on.

What is planned: console sign-in with local accounts in M3; TLS 1.3, authentication, mutual TLS between nodes, access rules that deny by default, and end-to-end payload encryption in M5; encryption at rest and an audit stream in M7; an external audit before 0.1.0. How to report a problem is in [SECURITY.md](SECURITY.md).

## Observability

Today a node writes a log whose warnings and errors each say what to do, and `deras stream describe`, `deras queue describe` and `deras group describe` show sizes, lag, messages in flight and dead letters, also as JSON.

M3 brings metrics, traces and logs over OTLP, a metrics scrape endpoint, trace context that follows a message from producer to consumer, dashboards, alert rules with runbooks, and `deras doctor`.

## Performance

### Next to other brokers

<!-- comparison: written by `cargo xtask compare publish` -->

The same load on the same machine with 2 CPUs for the server, every message on the disk before it is acknowledged:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="site/public/benchmarks/comparison/throughput-dark.svg">
  <img src="site/public/benchmarks/comparison/throughput-light.svg" alt="Bars: throughput of each system with 1 KiB messages. The table below has the numbers." width="820">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="site/public/benchmarks/comparison/seconds-dark.svg">
  <img src="site/public/benchmarks/comparison/seconds-light.svg" alt="Lines: messages read, CPU, memory and disk writes of Deras and Kafka in each second of every round." width="820">
</picture>

| System | 1 KiB messages | 100 byte messages | Ack p50 at 10,000/s | Ack p99 at 10,000/s | Measured |
|---|---|---|---|---|---|
| Deras | 828 MB/s | 1.83 million/s † | 0.4 ms | 2.3 ms | `c5f60ab`, 2027-01-01 |
| Apache Iggy | 715 MB/s | 1.86 million/s † | 4.0 ms | 11 ms | `0.10.0`, 2027-01-01 |
| Apache Kafka | 675 MB/s † | 1.40 million/s † | 4.6 ms | 9.7 ms | `4.4.0`, 2027-01-01 |
| Redpanda | 653 MB/s † | 1.44 million/s † | 1.0 ms | 5.7 ms | `v26.3.2`, 2027-01-01 |
| Apache Pulsar | 140 MB/s † | 172 thousand/s † | 14 ms | 45 ms | `4.2.6`, 2027-01-01 |
| Apache RocketMQ | 112 MB/s | 326 thousand/s | 1.7 ms | 11 ms | `5.5.0`, 2027-01-01 |
| Redis Streams | 100 MB/s | 301 thousand/s | 0.7 ms | 5.4 ms | `8.12.2`, 2027-01-01 |
| NATS JetStream | 17 MB/s | 21 thousand/s | 0.6 ms | 20 ms | `2.15.4`, 2027-01-01 |

† The producers and consumers used all of their CPUs, so the server can do more than this.

Every system ran as a single node without replicas. Most of them are made to run as a cluster that keeps three copies, and these numbers do not show how they do there. Measured on 2027-01-01 on a small virtual machine. Deras was measured again later than the others, by itself on 2027-01-01 at commit `c5f60ab`, by the same rules. [Compared with other brokers](https://deras.aprian1337.dev/docs/how-it-works/comparison/) has the versions and settings, the results without a sync before the ack, RabbitMQ Streams, Redis Pub/Sub, and what did better than Deras.

<!-- comparison end -->

<!-- queues: written by `cargo xtask compare publish` -->

As a work queue, with 64 workers that acknowledge each message by itself:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="site/public/benchmarks/queues/throughput-dark.svg">
  <img src="site/public/benchmarks/queues/throughput-light.svg" alt="Bars: messages finished by the workers of each system. The table below has the numbers." width="820">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="site/public/benchmarks/queues/seconds-dark.svg">
  <img src="site/public/benchmarks/queues/seconds-light.svg" alt="Lines: messages finished, CPU, memory and disk writes of Deras and Kafka in each second of every round." width="820">
</picture>

| System | Messages finished | At a worker p50 at 5,000/s | At a worker p99 at 5,000/s | Measured |
|---|---|---|---|---|
| Deras | 467.7 thousand/s | 0.69 ms | 5.2 ms | `c5f60ab`, 2027-01-01 |
| Apache Kafka | 428.2 thousand/s † | 8.6 ms | 63 ms | `4.4.0`, 2027-01-01 |
| Apache Pulsar | 119.5 thousand/s | 13 ms | 23 ms | `4.2.6`, 2027-01-01 |
| Redis Streams | 52.1 thousand/s | 1.0 ms | 6.3 ms | `8.12.2`, 2027-01-01 |
| RabbitMQ | 23.4 thousand/s | 1.5 ms | 5.4 ms | `4.4.2`, 2027-01-01 |
| Apache RocketMQ | 11.5 thousand/s | 25 ms | 107 ms | `5.5.0`, 2027-01-01 |
| NATS JetStream | 2.9 thousand/s | fell behind | fell behind | `2.15.4`, 2027-01-01 |

† The producers and workers used all of their CPUs, so the server can do more than this.

NATS JetStream did not keep up with 5,000 messages a second, and has no latency to speak of.

Measured on 2027-01-01 on the same machine, every message on the disk before it is acknowledged. Deras was measured again later than the others, by itself on 2027-01-01 at commit `c5f60ab`, by the same rules. [Work queues compared](https://deras.aprian1337.dev/docs/how-it-works/queue-comparison/) has the settings, the results without that sync, and what did better than Deras.

<!-- queues end -->

### What has been measured

<!-- benchmarks: written by `cargo xtask bench publish` -->

One node with 2 CPUs, every message synced to disk before it is acknowledged:

| Workload | Load it kept up with | Ack p50 | Ack p99 | Produce to consume p99 | Node CPUs | Peak memory |
|---|---|---|---|---|---|---|
| W1: 1 KiB messages, maximum throughput | 570 MB/s | 18 ms | 113 ms | 115 ms | 1.0 | 452 MiB |
| W2: 1 KiB messages, latency at fixed rates | 50 MB/s | 0.98 ms | 3.7 ms | 3.7 ms | 1.4 | 225 MiB |
| W2: 1 KiB messages, latency at fixed rates | 200 MB/s | 2.3 ms | 19 ms | 19 ms | 1.5 | 285 MiB |
| W2: 1 KiB messages, latency at fixed rates | 500 MB/s | 8.2 ms | 139 ms | 139 ms | 1.6 | 350 MiB |
| W3: 100 byte messages, small records | 207 MB/s, 2.1 million/s | 24 ms | 142 ms | 155 ms | 0.6 | 441 MiB |

Measured on 2027-01-01 at commit `99384d499992`: Intel(R) Xeon(R) Processor @ 2.10GHz, 16 GiB of memory, Linux 6.18.44-fc-v5796, with the load on 2 more CPUs of the same machine. It is a small virtual machine in a shared cloud, whose file system is mounted without write barriers, so a sync ends at the virtual disk. The numbers show how a node behaves under load, not how fast it can be; runs on dedicated hardware will replace them.

<!-- benchmarks end -->

[Benchmark results](https://deras.aprian1337.dev/docs/how-it-works/benchmarks/) has every run, its configuration, its raw histograms, and what the numbers do not say. To measure your own disk:

```sh
cargo xtask bench run --data-root /path/on/the/disk/to/measure
```

### Targets

These are what the design aims for. Each one is replaced by a measured value once a published benchmark on reference hardware backs it.

| What | Target |
|---|---|
| Write latency, 3 nodes, every write on disk on a majority | p99 ≤ 5 ms, p99.9 ≤ 10 ms, same zone, at half of peak throughput |
| Produce to consume, same conditions | p99 ≤ 8 ms |
| Small messages (100 B), one node | ≥ 5 million messages/s ingested |
| Queue with an ack per message, 64 consumers, 3 nodes | ≥ 500,000 acknowledged messages/s |
| Idle memory, one node with defaults | ≤ 100 MiB |
| Restart with 1 TiB on disk | Serving within 10 s |

The first report that compares Deras with other brokers, across eleven workloads on fixed hardware, comes with M5. Workloads, fairness rules, and hardware profiles are in [PLAN.md](PLAN.md), sections 8 and 9. CI counts the instructions of hot paths on every pull request and fails a change that makes one more than 2% more expensive.

## Status

The foundations (M0) are done: the workspace, CI, the I/O layer, the deterministic simulator, the release pipeline, and the [documentation site](https://deras.aprian1337.dev). So is M1, the single node: storage, the native protocol, streams, the Rust SDK, the command line, packages and a container image. And so is M2: queues, consumer groups, limits for streams and conditional publish. The first release, 0.0.2, has all of it and is next.

Each milestone from M2 ships as one release on the 0.0 line: M1 and M2 as 0.0.2, then 0.0.3 and onward, with fix releases in between for security and data-loss bugs. While on 0.0.x, formats and APIs can still change between releases, always with upgrade notes, and Deras is not yet recommended for production data. Version 0.1.0 is the first release that promises compatibility, after external reviews and stable formats ([PLAN.md](PLAN.md), section 12).

| Milestone | Scope |
|---|---|
| M0 | Workspace, CI, I/O abstraction, simulator, release pipeline (done, not released) |
| M1 | Single-node storage engine, native protocol, Rust SDK, CLI (done) |
| M2 | Share groups and consumer groups; first release, 0.0.2 (done) |
| M3 | Admin API, HTTP gateway, web console, observability |
| M4 | Replication and clustering: placement, balancing, partition splits, Helm chart |
| M5 | Security, multi-tenancy, first public benchmark report |
| M6 to M9 | Protocol gateways, transactions, object storage, WebAssembly, operator |
| Stability track | External reviews, frozen formats, release candidates, then 0.1.0 |

## Contributing

A first contribution takes a few minutes to set up: clone the repository, run `cargo xtask ci`, and pick an issue labeled [good first issue](https://github.com/deras-io/deras/issues?q=is%3Aissue+is%3Aopen+label%3A%22good+first+issue%22). Each one says what done looks like and where to start. [CONTRIBUTING.md](CONTRIBUTING.md) covers commits and pull requests, and everyone taking part follows the [Code of Conduct](CODE_OF_CONDUCT.md).

## License

Apache-2.0. See [LICENSE](LICENSE).
