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
  <img src="https://img.shields.io/badge/native-Rust-E8590C?logo=rust&logoColor=white" alt="Native Rust">
  <img src="https://img.shields.io/badge/license-Apache--2.0-blue" alt="License: Apache-2.0">
  <img src="https://img.shields.io/badge/status-planning-lightgrey" alt="Status: planning">
</p>

---

Deras is a message broker built from the ground up in Rust. Every message lands in one durable, replicated, partitioned log. On top of that log, the same data can be read as an ordered event stream, consumed as a work queue with per-message acknowledgements, or fanned out to live subscribers. One binary runs the broker, the API, and a web console.

## Why Deras

- **No acknowledged message is lost.** Acknowledged writes are on disk on a majority of replicas, corrupted disks are repaired from peers instead of truncated, and nothing is ever dropped without an explicit, counted reason.
- **One model for streams and queues.** You do not choose between replayable history and per-message work distribution. A stream can serve both at the same time.
- **Native Rust, top to bottom.** The engine, consensus, storage, protocols, CLI, SDK, and web console are written in Rust. No virtual machine, no garbage collector, no external coordination service.
- **Built for tail latency.** One thread per core, each owning its partitions, memory, and I/O. Nothing on the data path takes a lock.
- **Correctness you can check.** Every core state machine is pure and deterministic, so whole clusters can be simulated under faults and replayed from a seed.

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
- Web console, `deras` CLI, and `deras top` terminal dashboard
- Rust SDK; any language through the HTTP API until SDKs for other languages arrive

**Run and integrate**
- `deras dev` starts a local broker with the console in one command; an embedded mode runs a broker inside Rust tests
- One self-contained binary, install scripts, a multi-arch container image, and charts for orchestrated clusters
- Nodes join a cluster with a token and discover peers through DNS; rolling restarts drain cleanly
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

Deras treats benchmarks as part of the product. The benchmark suite, workloads, fairness rules, and hardware profiles are defined in [PLAN.md](PLAN.md), section 9. Numbers will be published with the configs and raw histograms needed to reproduce them.

## Status

Deras is in the planning stage. No code has been released yet.

Each milestone from M1 ships as one release on the 0.0 line: M1 as 0.0.2, then 0.0.3 and onward, with fix releases in between for security and data-loss bugs. While on 0.0.x, formats and APIs can still change between releases, always with upgrade notes, and Deras is not yet recommended for production data. Version 0.1.0 is the first release that promises compatibility, after external reviews and stable formats ([PLAN.md](PLAN.md), section 12).

| Milestone | Scope |
|---|---|
| M0 | Workspace, CI, I/O abstraction, simulator skeleton (not released) |
| M1 | Single-node storage engine, native protocol, Rust SDK, CLI; first release, 0.0.2 |
| M2 | Share groups and consumer groups |
| M3 | Admin API, HTTP gateway, web console, observability |
| M4 | Replication and clustering |
| M5 | Security, multi-tenancy, first public benchmark report |
| M6 to M9 | Protocol gateways, transactions, object storage, WebAssembly, operator |
| Stability track | External reviews, frozen formats, release candidates, then 0.1.0 |

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Everyone taking part follows the [Code of Conduct](CODE_OF_CONDUCT.md).

## License

Apache-2.0. See [LICENSE](LICENSE).
