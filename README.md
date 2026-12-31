<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg">
    <img src="assets/logo-light.svg" alt="Deras" width="320">
  </picture>
</p>

<p align="center">
  <strong>A native Rust message broker where streams and queues share one log.</strong>
</p>

<p align="center">
  <a href="https://github.com/aprian1337/deras/actions/workflows/ci.yml?query=branch%3Amain"><img src="https://github.com/aprian1337/deras/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://scorecard.dev/viewer/?uri=github.com/aprian1337/deras"><img src="https://api.securityscorecards.dev/projects/github.com/aprian1337/deras/badge" alt="OpenSSF Scorecard"></a>
  <img src="https://img.shields.io/badge/native-Rust-E8590C?logo=rust&logoColor=white" alt="Native Rust">
  <img src="https://img.shields.io/badge/license-Apache--2.0-blue" alt="License: Apache-2.0">
  <img src="https://img.shields.io/badge/release-none%20yet-lightgrey" alt="Release: none yet">
</p>

---

Deras is a message broker built from the ground up in Rust. Every message lands in one durable, replicated, partitioned log. On top of that log, the same data can be read as an ordered event stream, consumed as a work queue with per-message acknowledgements, or fanned out to live subscribers. One binary runs the broker, the API, and a web console.

## Why Deras

- **No acknowledged message is lost.** Acknowledged writes are on disk on a majority of replicas, corrupted disks are repaired from peers instead of truncated, and nothing is ever dropped without an explicit, counted reason.
- **One model for streams and queues.** You do not choose between replayable history and per-message work distribution. A stream can serve both at the same time.
- **Native Rust, top to bottom.** The engine, consensus, storage, protocols, CLI, SDK, and web console are written in Rust. No virtual machine, no garbage collector, no external coordination service.
- **Built for tail latency.** One thread per core, each owning its partitions, memory, and I/O. Nothing on the data path takes a lock.
- **Correctness you can check.** Every core state machine is pure and deterministic, so whole clusters can be simulated under faults and replayed from a seed.
- **Yours to run.** Self-hosted on your servers, VMs, or Kubernetes, with no license key and no paid edition: everything is Apache-2.0. Nothing depends on a service the project runs.
- **Light to run.** One native binary with no runtime underneath, that idles at about 8 MiB. CI checks that on every change; see [Performance](#performance).

## Try it today

Until 0.0.2 is out, build it with Git and [rustup](https://rustup.rs):

```sh
git clone https://github.com/aprian1337/deras.git && cd deras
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
seed 7: share groups: 350 steps, trace 6727ea53f52213a2
seed 7: consumer groups: 645 steps, trace 89436f66f6459fc4
seed 7: stream limits: 100 steps, trace c126402673723a8b
seed 7: storage faults (misdirected write): 87 steps, trace a230ab8b5377bf94
all invariants held
```

Every release binary will be signed with Sigstore and carry a GitHub build provenance attestation, so you can check where a download came from before you run it. The pipeline already runs end to end without publishing; the [release docs](https://deras.aprian1337.dev/docs/internals/releases/) show the commands.

## Core concepts

```
Cluster
└── Namespace              isolation boundary: quotas, access rules, encryption keys
    ├── Subjects           channels such as orders.eu.created, with * and > wildcards
    └── Stream             partitioned, replicated log that captures subject patterns
        ├── Partitions     ordered, append-only, each replicated with Raft
        └── Subscriptions  each can filter by subject
            ├── Consumer group   ordered reading, partitions assigned, offsets committed
            ├── Share group      queue: ack, redelivery, dead letters
            ├── Key-shared       queue with strict order per key, parallel across keys
            ├── Failover         one active consumer, standby takes over
            ├── Live tail        ephemeral fan-out, no stored state
            └── Push             delivery to an HTTPS endpoint with signed webhooks
```

**Subjects are the channels.** Producers publish to a subject, streams capture subject patterns, and subscriptions filter by them, so you get as many fine-grained channels as you need without creating thousands of streams. Publishing to a subject no stream captures is rejected, never silently dropped.

A **queue** in Deras is a stream with a share group attached and queue-friendly defaults: messages are removed once every subscriber is done with them, and failed messages move to a dead-letter stream.

## Architecture

```
                 ┌──────────────────────────── deras node ────────────────────────────┐
                 │  DATA PLANE   one shard per CPU core, shared-nothing                │
 SDK / CLI ────► │  ┌─────────┐ ┌─────────┐ ┌─────────┐          ┌─────────┐          │
                 │  │ shard 0 │ │ shard 1 │ │ shard 2 │   ...    │ shard N │          │
                 │  │ network │ │ network │ │ network │          │ network │          │
                 │  │ raft    │ │ raft    │ │ raft    │          │ raft    │          │
                 │  │ log     │ │ log     │ │ log     │          │ log     │          │
                 │  └────┬────┘ └────┬────┘ └────┬────┘          └────┬────┘          │
                 │       └──────── message passing between shards ─────┘              │
                 │                                                                     │
                 │  CONTROL PLANE   admin API · HTTP gateway · web console             │
 Browser ──────► │                  metrics · traces · cluster metadata (Raft)         │
                 └─────────────────────────────────────────────────────────────────────┘
                              │                                   │
                       peer nodes (Raft)                 object storage (optional)
```

- **Shards.** Each CPU core runs its own event loop on completion-based I/O (`io_uring` on Linux). A shard owns a set of partitions end to end: sockets, replication, disk, and memory.
- **The log is the replication log.** Each partition is its own Raft group, and the partition's segments are the Raft log, so data is written once.
- **Storage engine.** Append-only segments with sparse offset and time indexes, direct I/O with Deras-managed caches, group commit for fsync, and recovery that only validates the tail.
- **Queue engine.** Share groups track in-flight messages in a bounded window per partition: acquisition locks, delivery counts, backoff, delayed delivery, priority lanes, and ordered message groups, all persisted and replicated.
- **Sans-I/O core.** Consensus, storage, and queue logic never touch the clock, the network, or the disk directly. The same code runs in production and in the deterministic simulator.
- **Control plane.** A separate runtime on dedicated cores serves the admin API, the HTTP gateway, and the web console, so management traffic never competes with message traffic.

The full design lives in [PLAN.md](PLAN.md).

## Features

**Streams and channels**
- Subjects with wildcards, subscription filters, and routing rules that copy, move, or remap messages between streams
- Partitioned, replicated streams with replay from any offset or timestamp, and subscription snapshots for rollback
- Conditional publish (expected last offset) for optimistic concurrency and event sourcing
- Built-in key-value store on compacted streams, with compare-and-set and watch
- Consumer groups with server-side, incremental assignment
- Idempotent producers, transactions, compaction by key, retention by time and size

**Queues**
- Per-message `ack`, `nack`, `release`, `reject`, and `touch` for long-running work
- Shared, key-shared, failover, and exclusive subscription modes
- Visibility timeouts, delivery limits on by default, exponential or per-attempt backoff schedules
- At-least-once dead-lettering, dead-letter redrive and auto-forward, message deferral
- Overflow that pushes back on producers instead of dropping messages
- Delayed and scheduled delivery, message TTL, priority lanes
- Ordered message groups: strict order per group, parallel across groups
- Deduplication window

**Platform**
- Native binary protocol over TCP and QUIC, plus HTTP with server-sent events and WebSocket
- Tiered storage and diskless streams on object storage
- Namespaces, quotas, role-based access control, TLS everywhere, encryption at rest
- WebAssembly transforms and server-side subscription filters
- Built-in schema registry
- Web console with sign-in, and single sign-on through Google Workspace, Microsoft Entra ID, or any OpenID Connect provider
- `deras` CLI and `deras top` terminal dashboard
- Rust SDK; any language through the HTTP API until SDKs for other languages arrive

**Run and integrate**
- `deras dev` starts a local broker with the console in one command; an embedded mode runs a broker inside Rust tests
- One self-contained binary, install scripts, a multi-arch container image, and charts for orchestrated clusters
- Nodes join a cluster with a token and discover peers through DNS; rolling restarts drain cleanly
- `.deb` and `.rpm` packages with a sandboxed systemd unit, and `deras tune` to check and prepare a machine
- Add, remove, or replace nodes with one command; a built-in balancer spreads partitions across nodes and across the cores of each node, and partitions split as they grow without breaking per-key order
- The CLI and console tell you when a new release is ready and whether it fixes a security issue; `deras upgrade preflight` checks the cluster first, upgrades roll one node at a time, and new on-disk features stay off until you finalize, so rolling back is always possible before that
- Generated OpenAPI and AsyncAPI documents, CloudEvents in and out, W3C trace context end to end
- Push delivery to any HTTPS endpoint with signed webhooks, retries, and dead letters

## Reliability

- `acks=quorum` by default: a write is acknowledged only after it is on disk on a majority of replicas.
- Every batch is checksummed and self-identifying; corrupted data is repaired from peers, and committed data is never truncated or deleted because of a local fault.
- A replica that may have lost data cannot vote until it has caught up, and leaders are only elected from replicas with every committed message.
- Producers retry idempotently, consumers acknowledge only after processing succeeds, and dead-lettering never loses the original message.
- Crash-only by design: stopping is crashing and starting is recovering, so a node killed at any instant restarts safely. Invariants are asserted in production builds, and a broken one stops the node instead of corrupting data.
- Tested with deterministic simulation of disk and network faults, power-loss file systems, and Jepsen-style histories, with an independent review.

## Security

- Secure by default: authentication required outside dev mode, TLS 1.3, mutual TLS between nodes, default-deny access rules checked on every API call.
- Secrets are write-only; outbound requests follow one egress policy that blocks internal addresses; no dynamic code loading, only sandboxed WebAssembly.
- Optional end-to-end payload encryption in the SDK, encryption at rest, and a tamper-evident audit stream.
- Signed releases with build provenance, SBOMs, continuous fuzzing, and an external audit.

## Observability

- Native OpenTelemetry: metrics, traces, and logs over OTLP to any compatible backend with one setting, plus a standard metrics scrape endpoint.
- Trace context travels inside messages, so one trace follows a message from producer through the broker to the consumer.
- Consumer lag in messages and seconds, end-to-end latency, redelivery and dead-letter rates, replication and disk health.
- Dashboards, alert rules with runbooks, and collector configs ship with every release; `deras doctor` checks a cluster and suggests fixes.

## Performance

### Next to other brokers

<!-- comparison: written by `cargo xtask compare publish` -->

The same load on the same machine with 2 CPUs for the server, every message on the disk before it is acknowledged:

| System | 1 KiB messages | 100 byte messages | Ack p50 at 10,000/s | Ack p99 at 10,000/s |
|---|---|---|---|---|
| Deras | 578 MB/s | 2.04 million/s † | 0.4 ms | 1.6 ms |
| Apache Kafka | 561 MB/s † | 1.50 million/s † | 4.5 ms | 17 ms |
| Redpanda | 518 MB/s † | 1.44 million/s † | 0.7 ms | 4.9 ms |
| Apache Pulsar | 151 MB/s † | 181 thousand/s † | 13 ms | 38 ms |
| Apache RocketMQ | 130 MB/s | 310 thousand/s | 1.1 ms | 7.3 ms |
| Redis Streams | 103 MB/s | 321 thousand/s | 0.7 ms | 19 ms |
| NATS JetStream | 17 MB/s | 21 thousand/s | 0.4 ms | 14 ms |

† The producers and consumers used all of their CPUs, so the server can do more than this.

Where a message may be acknowledged before it is on the disk, Apache Kafka and Redpanda did more than Deras with 1 KiB messages. Every system ran as a single node without replicas. Most of them are made to run as a cluster that keeps three copies, and these numbers do not show how they do there. Measured on 2026-12-25 on a small virtual machine. [Compared with other brokers](https://deras.aprian1337.dev/docs/how-it-works/comparison/) has the versions and settings, the results without a sync before the ack, RabbitMQ Streams, Redis Pub/Sub, and what did better than Deras.

<!-- comparison end -->

<!-- queues: written by `cargo xtask compare publish` -->

As a work queue, with 64 workers that acknowledge each message by itself:

| System | Messages finished | At a worker p50 at 5,000/s | At a worker p99 at 5,000/s |
|---|---|---|---|
| Apache Kafka | 416.7 thousand/s † | 6.8 ms | 15 ms |
| Deras | 275.5 thousand/s | 1.1 ms | 4.9 ms |
| Apache Pulsar | 116.1 thousand/s | 13 ms | 37 ms |
| Redis Streams | 45.3 thousand/s | 1.5 ms | 8.4 ms |
| RabbitMQ | 20.1 thousand/s | 1.9 ms | 21 ms |
| Apache RocketMQ | 10.3 thousand/s | 22 ms | 84 ms |
| NATS JetStream | 3.7 thousand/s | fell behind | fell behind |

† The producers and workers used all of their CPUs, so the server can do more than this.

NATS JetStream did not keep up with 5,000 messages a second, and has no latency to speak of.

Measured on 2026-12-31 on the same machine, every message on the disk before it is acknowledged. [Work queues compared](https://deras.aprian1337.dev/docs/how-it-works/queue-comparison/) has the settings, the results without that sync, and what did better than Deras.

<!-- queues end -->

### What has been measured

<!-- benchmarks: written by `cargo xtask bench publish` -->

One node with 2 CPUs, every message synced to disk before it is acknowledged:

| Workload | Load it kept up with | Ack p50 | Ack p99 | Produce to consume p99 | Node CPUs | Peak memory |
|---|---|---|---|---|---|---|
| W1: 1 KiB messages, maximum throughput | 643 MB/s | 26 ms | 152 ms | 173 ms | 1.2 | 384 MiB |
| W2: 1 KiB messages, latency at fixed rates | 50 MB/s | 3.3 ms | 16 ms | 16 ms | 1.3 | 236 MiB |
| W2: 1 KiB messages, latency at fixed rates | 200 MB/s | 8.3 ms | 32 ms | 35 ms | 1.3 | 289 MiB |
| W2: 1 KiB messages, latency at fixed rates | 500 MB/s | 22 ms | 152 ms | 158 ms | 1.4 | 347 MiB |
| W3: 100 byte messages, small records | 212 MB/s, 2.1 million/s | 129 ms | 442 ms | 728 ms | 0.6 | 398 MiB |

Measured on 2026-12-25 at commit `6e8b8f351557`: Intel(R) Xeon(R) Processor @ 2.10GHz, 16 GiB of memory, Linux 6.18.44-fc-v5705, with the load on 2 more CPUs of the same machine. It is a small virtual machine in a shared cloud, whose file system is mounted without write barriers, so a sync ends at the virtual disk. The numbers show how a node behaves under load, not how fast it can be; runs on dedicated hardware will replace them.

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

A first contribution takes a few minutes to set up: clone the repository, run `cargo xtask ci`, and pick an issue labeled [good first issue](https://github.com/aprian1337/deras/issues?q=is%3Aissue+is%3Aopen+label%3A%22good+first+issue%22). Each one says what done looks like and where to start. [CONTRIBUTING.md](CONTRIBUTING.md) covers commits and pull requests, and everyone taking part follows the [Code of Conduct](CODE_OF_CONDUCT.md).

## License

Apache-2.0. See [LICENSE](LICENSE).
