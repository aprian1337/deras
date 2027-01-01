# Deras: Project Plan

> **Deras** (Indonesian: *torrential, swift-flowing*) is a message broker that unifies **event streaming** and **message queuing** on one replicated log. It is written entirely in Rust, ships as a single binary with a built-in web console, and is designed to be benchmarked in public against the systems people already run.

Status: **planning**. This document is the source of truth for scope, architecture, and sequencing. Changes to anything marked as a decision go through an Architecture Decision Record in `docs/adr/` ([index](docs/adr/README.md)).

---

## Table of contents

1. [Goals and positioning](#1-goals-and-positioning)
2. [Design principles](#2-design-principles)
3. [Concepts and data model](#3-concepts-and-data-model)
4. [Feature set](#4-feature-set)
5. [Architecture](#5-architecture)
6. [Technology decisions](#6-technology-decisions)
7. [Repository layout](#7-repository-layout)
8. [Performance engineering](#8-performance-engineering)
9. [Benchmarks against popular brokers](#9-benchmarks-against-popular-brokers)
10. [Correctness and testing](#10-correctness-and-testing)
11. [Roadmap](#11-roadmap)
12. [Compatibility, releases, and supply chain](#12-compatibility-releases-and-supply-chain)
13. [Open source project](#13-open-source-project)
14. [Risks and mitigations](#14-risks-and-mitigations)
15. [Non-goals](#15-non-goals)
16. [Engineering practices](#16-engineering-practices)
17. [Documentation website](#17-documentation-website)
18. [Upgrades and update notifications](#18-upgrades-and-update-notifications)
19. [Appendix A: Research notes](#appendix-a-research-notes)

---

## 1. Goals and positioning

### What Deras is

- A **durable, replicated log** partitioned for horizontal scale, the same foundation as Kafka.
- **First-class queue semantics on top of that log**: per-message ack, redelivery, visibility timeouts, dead-letter queues, delayed delivery, priorities, and ordered message groups. You do not need RabbitMQ next to Kafka.
- **One binary** with the broker, admin API, HTTP gateway, metrics, and a web console.
- **Self-hosted.** Deras runs on your own servers, VMs, or Kubernetes. Nothing in it depends on a service run by the project, there is no license key, and no feature is held back for a paid edition: the whole product is Apache-2.0. The only outbound call it makes by default is the update check (18.3), which can be turned off or pointed at a mirror.
- **Kafka wire-compatible** so existing Kafka clients, connectors, and tools work on day one of adoption.
- **Object-storage native** when you want it: tiered storage for cheap retention, and diskless topics for cost-optimized high-throughput workloads.

### Who it is for

| User | What they get |
|---|---|
| Teams running Kafka **and** RabbitMQ/SQS | One system for event streams and work queues |
| Teams on Kafka who want lower tail latency and fewer machines | Thread-per-core engine, no JVM, no page-cache dependence |
| Small teams and edge deployments | One static-ish binary, a console, and sane defaults |
| Platform teams | Multi-tenancy, quotas, RBAC, an operator for Kubernetes |

### How it differs from what exists

| System | Strength we respect | Where Deras differs |
|---|---|---|
| Apache Kafka | Ecosystem, proven log model; share groups (KIP-932) bring queues | No JVM or GC pauses, thread-per-core I/O, queue features beyond share groups (delay, priority, FIFO groups, DLQ built in), console included |
| Redpanda | Thread-per-core C++, Raft per partition, Kafka API | Rust memory safety, native queue semantics, Apache-2.0 for the whole product |
| Apache Pulsar | Unified streaming and queuing, tiered storage | One process instead of brokers + BookKeeper + ZooKeeper/Oxia |
| RabbitMQ | Rich routing, mature queues | Partitioned log scale, replay, Kafka compatibility |
| NATS JetStream | Simplicity, subjects, light footprint | Higher sustained throughput target, Kafka compatibility, tiered/diskless storage |
| Apache Iggy | Rust, io_uring, thread-per-core streaming | Queue semantics as a first-class feature, Kafka compatibility, Raft per partition |

---

## 2. Design principles

1. **Correctness before speed, then speed without compromise.** No acknowledged write is lost under the documented failure model. Every protocol is model-checked and simulation-tested before it is tuned.
2. **Shared-nothing, thread-per-core.** Each core owns its partitions, memory, and I/O ring. No locks on the data path, no work stealing.
3. **Sans-I/O core.** All consensus, storage, and queue state machines are pure: they take inputs (messages, ticks, I/O completions) and emit outputs. Time, randomness, disk, and network are injected. This is what makes deterministic simulation testing possible.
4. **Pure Rust.** No C or C++ in the default build except the TLS crypto provider (see 6.3). Enforced in CI.
5. **Bounded everything.** Every queue, buffer, and cache has a limit and a backpressure path. Overload degrades latency predictably; it never crashes the process.
6. **Operable by default.** Every subsystem exports metrics and traces. Every config is documented, validated at startup, and changeable at runtime where it is safe.
7. **Measured in public.** Performance claims ship with reproducible benchmark code, configs, and raw data.
8. **Crash-only.** Stopping is crashing and starting is recovering. There is one startup path, it is the recovery path, and it is exercised on every CI run. A broken invariant stops the process instead of letting it continue in an unknown state (see 16.2).
9. **Assert, don't assume.** Invariants are checked at runtime in production builds, not only in debug builds. A detected bug is cheaper than silent corruption.

---

## 3. Concepts and data model

```
Cluster
└── Namespace (tenant boundary: quotas, ACLs, encryption keys)
    ├── Subjects (channels): hierarchical names such as orders.eu.created
    └── Stream (named, partitioned, replicated log that captures subject patterns, e.g. orders.>)
        ├── Partition 0..N (ordered, append-only, Raft-replicated)
        └── Subscriptions (each with an optional subject filter, e.g. orders.*.created)
            ├── Consumer group   streaming: partitions assigned, offsets committed
            ├── Share group      queue: per-message ack, redelivery, dead letters
            ├── Key-shared       queue with strict order per key, parallel across keys
            ├── Failover         one active consumer, standby takes over
            ├── Live tail        ephemeral fan-out, no stored state
            └── Push             delivery to an HTTPS endpoint (signed webhooks)
```

**Subjects are the channels.** Producers publish to a subject, not to a partition. A subject is a dot-separated name (`orders.eu.created`); `*` matches one token and `>` matches the rest. A stream declares which subject patterns it captures, and every subscription can filter by subject. This gives fine-grained channels (one per customer, device, or entity if needed) without creating thousands of streams, and it is what per-subject limits, the KV store, and conditional publishes build on. Publishing to a subject that no stream captures is rejected with an explicit error by default, so messages are never silently dropped; a namespace can name an alternate stream for unroutable messages instead.

**Routing rules** let a stream copy or move messages to other streams by subject pattern or header match, and remap subjects (for example `legacy.orders.*` to `orders.*`). They cover what exchanges do in routing-centric brokers, inside the same replicated log.

A **Queue** is a convenience: creating queue `jobs` creates stream `jobs` plus a default share group `jobs`, with queue-friendly defaults (delete-on-ack retention, DLQ enabled). Everything a queue does is available to any stream through share groups, so one stream can be consumed as an event log by analytics and as a work queue by workers at the same time.

**Pub/sub fan-out** is a stream with several subscriptions; each subscription receives every message independently.

### Message

| Field | Type | Notes |
|---|---|---|
| `offset` | u64 | Assigned by the partition leader, dense and monotonic |
| `timestamp` | i64 | Producer or broker time, configurable per stream |
| `key` | bytes? | Partitioning and compaction key |
| `value` | bytes | Payload, up to `max_message_bytes` (default 1 MiB, max 64 MiB) |
| `headers` | list<(string, bytes)> | User metadata, trace context (W3C `traceparent`) |
| `deliver_at` | i64? | Delayed delivery for share groups |
| `expires_at` | i64? | TTL; expired messages are skipped and optionally dead-lettered |
| `priority` | u8? | 0 to 31 (0 to 9 before M3), used by share groups with priority lanes |
| `group_id` | string? | FIFO message group: strict order within the group, parallel across groups |
| `dedup_id` | string? | Content-based deduplication within the stream's dedup window |

### Delivery guarantees

| Mode | Guarantee | How |
|---|---|---|
| Producer `acks=none` | at-most-once | Fire and forget |
| Producer `acks=leader` | durable on the leader only | Leader appended and fsynced; can be lost if the leader's disk is lost before replication |
| Producer `acks=quorum` (default) | durable on a majority | The batch is fsynced on a majority of replicas before the ack |
| Idempotent producer (default on) | no duplicates from retries | Producer ID + epoch + per-partition sequence |
| Transactions | exactly-once read-process-write | Transaction coordinator, atomic multi-partition writes + offset commits |
| Share groups | at-least-once, bounded redelivery | Acquisition locks, delivery counts, at-least-once dead-lettering |
| Share groups with awaited acks | effectively-once processing | Every ack is confirmed by the broker, and `message.ack().await` says how it went; an ack on an expired lock fails, so the consumer knows the message may be redelivered |

The full durability contract, failure model, and the lessons from other systems' data-loss bugs are in [5.18](#518-durability-and-failure-model).

---

## 4. Feature set

Milestone tags (M1 to M9) refer to the [roadmap](#11-roadmap).

### 4.1 Streaming

| Feature | Milestone |
|---|---|
| Partitioned streams, create/alter/delete, partition increase | M1 |
| Partition split and merge by key range, keeping order per key across the change (5.20) | M4 |
| Produce with batching, compression (LZ4, Zstd via pure-Rust implementations), idempotence | M1 |
| Fetch by offset, timestamp, earliest/latest; long-poll | M1 |
| Consumer groups with **server-side assignment and incremental rebalancing** (the model of Kafka's KIP-848, no stop-the-world rebalances) | M2 |
| Retention by time, size, and both | M1 |
| Log compaction (latest value per key, tombstones) | M4 |
| Transactions (exactly-once) | M7 |
| Server-side filtering by header predicate | M3 |
| Subjects with wildcards, stream subject capture, subscription subject filters | M1 |
| Per-subject limits (max messages, bytes, age per subject) | M2 |
| Conditional publish (expected last offset per stream or per subject) for optimistic concurrency and event sourcing | M2 |
| Routing rules: copy, move, and remap by subject or header; alternate stream for unroutable messages | M3 |
| Scheduled publish: a record enters the stream when it is due, for every reader, without a worker in between | M3 |
| Seek and replay by offset or timestamp; subscription snapshots to roll back a bad deploy | M3 |
| Built-in KV store on compacted streams: get, put, compare-and-set, delete, watch, history | M4 |
| Mirrors and sources: one stream fed from others, inside or across clusters | M7 |

### 4.2 Queuing (share groups)

| Feature | Milestone |
|---|---|
| Competing consumers on any stream; consumers not limited by partition count | M2 |
| `ack`, `nack` (redeliver with backoff), `release` (redeliver now), `reject` (dead-letter now) | M2 |
| Acquisition lock (visibility timeout), extendable per message (`touch`) | M2 |
| Max delivery attempts and **dead-letter streams** with origin headers | M2 |
| Retry with exponential backoff and jitter, configurable per share group | M2 |
| **Delayed and scheduled delivery** (seconds to 90 days) | M2 |
| **Message TTL** | M2 |
| **Priority lanes** (up to 32 levels) with starvation protection, which a queue can turn off for strict order | M3 |
| **FIFO message groups**: one in-flight message per `group_id`, unlimited groups in parallel | M3 |
| **Deduplication window** by `dedup_id` (default 5 minutes, max 24 hours) | M3 |
| DLQ inspection, edit-and-redrive, bulk redrive with rate limit | M3 |
| Request/reply helpers (reply-to stream, correlation ID, temporary inboxes) | M3 |
| Subscription modes: shared, key-shared, failover (single active consumer), exclusive | M2 |
| Per-attempt backoff schedule (e.g. 1s, 10s, 1m, 10m) in addition to exponential backoff | M2 |
| In-progress signal (`touch`) and cumulative ack for ordered modes | M2 |
| Message deferral: set a message aside and fetch it later by ID | M3 |
| Overflow policy per stream: `reject-publish` (queue default) or `drop-oldest` (streams with retention); never a silent drop in queues | M2 |
| Default delivery limit of 10 with dead-lettering on, so poison messages cannot loop forever | M2 |
| DLQ auto-forward to another stream, DLQ retention and alerts | M3 |
| Per-consumer `concurrency` and `max_in_flight` (credits), with server caps per subscription and per consumer (5.17) | M2 |
| Automatic lock extension while a handler runs, and graceful consumer shutdown that releases unprocessed messages | M2 |
| Handlers that take many messages at a time, with an outcome for each, and a search for the one that failed | M2 |
| Consumer rate limits and pause/resume per subscription | M3 |
| Queue purge, pause/resume consumption | M2 |

### 4.3 Protocols and gateways

| Protocol | Use | Milestone |
|---|---|---|
| **Native binary protocol** over TCP and QUIC | Rust SDK, highest throughput and lowest latency | M1 (TCP), M5 (QUIC) |
| **HTTP/JSON** + Server-Sent Events + WebSocket | Any language, browsers, serverless | M3 |
| **Kafka wire protocol** | Existing Kafka clients, Kafka Connect, tooling | M6 |
| **MQTT 5** | IoT and device fleets | M8 |
| **AMQP 0-9-1** with RabbitMQ's extensions | Existing RabbitMQ applications connect by changing the address: exchanges, bindings, confirms, prefetch, dead-letter exchanges, time to live. What differs or is refused is documented, and never silent | M6, after the Kafka gateway |
| **AMQP 1.0** | Migration from Service Bus and ActiveMQ | after the stability track, evaluated |

### 4.4 Storage

| Feature | Milestone |
|---|---|
| Local segment storage with O_DIRECT and io_uring | M1 |
| Crash recovery without full log scans | M1 |
| Raft replication per partition, rack/zone-aware placement | M4 |
| **Tiered storage**: sealed segments offloaded to S3, GCS, Azure Blob, or any S3-compatible store; transparent reads | M8 |
| **Diskless streams**: brokers write batches directly to object storage, Raft only sequences metadata; for cost-optimized, latency-tolerant workloads | M8 |
| Encryption at rest (AES-256-GCM per segment, envelope keys, KMS integration) | M7 |
| End-to-end payload encryption in the SDK (broker never sees plaintext), envelope keys, multiple recipients | M5 |
| Read replicas / follower fetching from the nearest zone | M8 |

### 4.5 Operations, security, and platform

| Feature | Milestone |
|---|---|
| TLS and mTLS everywhere | M5 |
| Authentication: SCRAM-SHA-256/512, mTLS identity, OIDC/JWT, API keys | M5 |
| Authorization: RBAC with resource patterns per namespace, stream, group | M5 |
| Multi-tenancy: namespaces with quotas (bytes/s, requests/s, storage, partitions) | M5 |
| Audit log as an internal stream | M7 |
| Prometheus metrics, OpenTelemetry traces and logs (OTLP) | M3 |
| Continuous balancer across nodes and across the cores of each node: load per capacity, disk, leaders; zone- and rack-aware (5.20) | M4 |
| Placement rules per stream: zones, racks, node labels, preferred leader zone | M4 |
| `deras node decommission` and `deras node replace`; controller membership changes at runtime | M4 |
| Rolling upgrades with N-1 compatibility | M7 |
| Helm chart | M4 |
| Kubernetes operator | M9 |
| Built-in **schema registry** (Avro, Protobuf, JSON Schema; compatibility rules) | M9 |
| **WebAssembly transforms and filters** (stream-to-stream transforms, server-side subscription filters) in a sandbox | M9 |
| One-command dev mode, embedded mode, Testcontainers modules | M1 |
| Install script, `.deb` and `.rpm` packages with signed apt and dnf repositories, hardened systemd unit, `deras tune` | M1 |
| Join tokens, DNS SRV and Kubernetes peer discovery, graceful drain | M4 |
| OpenAPI 3.1, AsyncAPI 3, CloudEvents bindings | M3 |
| HTTP push subscriptions (signed webhooks) | M3 |
| WASM connectors (sources and sinks) | M9 |
| AI integration: an MCP server that finds the cause of a problem with evidence, and changes something only under the rules in 5.12 | M3 |
| Declarative config: `deras apply -f deras.yaml` for streams, subscriptions, users, and access rules (GitOps) | M3 |
| Observability pack: Grafana dashboards, Prometheus alert rules, OpenTelemetry Collector configs | M3 |
| Mirroring between clusters (geo-replication) | after the stability track |

### 4.6 Web console

Served by the broker itself on the admin port, no separate deployment.

| Capability | Milestone |
|---|---|
| Cluster overview: nodes, health, throughput, storage, alerts | M3 |
| Streams and queues: partitions, replicas, leaders, retention, live rates | M3 |
| Subscriptions: consumer lag per partition, share-group in-flight/available/DLQ counts, oldest message age | M3 |
| Message browser: search by offset, time, key, header; decode via schema registry | M3 |
| Actions: create/alter/delete, purge, pause, produce test messages, reset offsets, DLQ redrive | M3 |
| Live tail of a stream with filters | M3 |
| Sign-in: local accounts, sessions, sign-out, idle timeout; the first sign-in with the generated admin credential sets a new password | M3 |
| Access management: users, roles, API keys, quotas | M5 |
| Single sign-on with OpenID Connect: presets for Google Workspace and Microsoft Entra ID, any other OIDC provider, set up from the console or config | M5 |
| Passkeys (WebAuthn) for local accounts; SAML 2.0 and SCIM provisioning | M7 |
| Benchmark results viewer (import `deras-bench` reports) | M5 |

Visual design is not specified here. It lives in [DESIGN.md](DESIGN.md), shared by the console and the documentation site.

### 4.7 Tooling

| Tool | Milestone |
|---|---|
| `deras` CLI: admin, produce, consume, tail, DLQ ops, config, scripting-friendly JSON output | M1 |
| `deras top`: terminal dashboard (TUI) for live cluster and queue state | M3 |
| `deras-bench`: open-loop load generator and report builder | M1 |
| Rust SDK (crate `deras`) | M1 |
| Any language through the HTTP API and clients generated from its OpenAPI document | M3 |
| Any Kafka client through the Kafka gateway | M6 |
| Protocol specification and `deras-conformance` suite | M5 |
| `deras migrate rabbitmq`: checks an exported definitions file and says what works, differs, or is refused, then writes the topology for `deras apply` | M6 |
| SDKs for other languages in the `deras-sdk` repository | after the stability track |

---

## 5. Architecture

### 5.1 Overview

```
                          ┌──────────────────────────── deras node ─────────────────────────────┐
 Rust SDK ──native/TCP──► │  DATA PLANE  (thread-per-core, io_uring, shared-nothing)            │
 Rust SDK ──native/QUIC─► │  ┌──────────┐ ┌──────────┐ ┌──────────┐        ┌──────────┐         │
 Kafka clients ─────────► │  │ shard 0  │ │ shard 1  │ │ shard 2  │  ...   │ shard N  │         │
 MQTT devices ──────────► │  │ net ring │ │ net ring │ │ net ring │        │ net ring │         │
                          │  │ parts    │ │ parts    │ │ parts    │        │ parts    │         │
                          │  │ raft     │ │ raft     │ │ raft     │        │ raft     │         │
                          │  │ storage  │ │ storage  │ │ storage  │        │ storage  │         │
                          │  └────┬─────┘ └────┬─────┘ └────┬─────┘        └────┬─────┘         │
                          │       └─── SPSC message passing between shards ─────┘               │
                          │                           │                                         │
                          │  CONTROL PLANE  (small tokio runtime on dedicated cores)            │
 Browser ──HTTPS────────► │  axum: admin API · HTTP gateway · SSE/WebSocket · console (Leptos)  │
 Prometheus/OTel ───────► │  metrics · traces · health · controller (metadata Raft group)       │
                          └─────────────────────────────────────────────────────────────────────┘
                                          │                              │
                               peer nodes (Raft)              object storage (tiered/diskless)
```

### 5.2 Node runtime: thread-per-core

- **Decision:** the data plane runs on [`compio`](https://github.com/compio-rs/compio), a completion-based runtime with io_uring on Linux, IOCP on Windows, and a polling fallback elsewhere. One executor thread is pinned per core ("shard"). Production target is Linux 6.1+ with io_uring. Another Rust streaming project made the same choice after evaluating monoio, glommio, and compio, and reported large tail-latency gains over its earlier work-stealing design (Appendix A).
- **io_uring is not always available.** Default container seccomp profiles block the io_uring syscalls, and some hardened kernels disable them. Deras builds compio's fusion driver, which picks io_uring or the polling driver at startup. The chosen driver is logged, exported as a metric, and shown in the console, so nobody runs the slow path without knowing. The shipped container image, Helm chart, and systemd unit come with a seccomp profile that allows io_uring, so the fast path works out of the box wherever the platform permits it.
- Each shard owns: a set of partitions, their Raft groups, their segment files, a slab of pre-registered I/O buffers, and its own network listener (`SO_REUSEPORT`). Which shard owns which partition is decided by the node itself (5.20).
- **Shard-aware clients**: metadata responses include the owning shard of each partition and a per-shard port, so smart clients connect straight to the right core and requests never hop between threads. Requests that land on the wrong shard are forwarded over lock-free SPSC rings.
- The **control plane** runs on a separate small tokio runtime (default 2 threads) for HTTP, the console, the controller, and background jobs. It never blocks the data plane; it talks to shards through the same message-passing layer.
- All runtime-specific code lives behind the `deras-io` traits, so the data plane can move to another completion runtime (monoio, glommio) or to the simulator without touching core logic.

### 5.3 Sans-I/O core

The crates `deras-raft`, `deras-core` (partition and share-group logic), and `deras-storage` (segment logic) contain **no** direct I/O, clocks, threads, or randomness. They expose:

```rust
pub trait StateMachine {
    type Input;   // client request, peer message, tick, I/O completion
    type Output;  // reply, peer message, I/O request, timer request
    fn step(&mut self, now: Instant, input: Self::Input, out: &mut Vec<Self::Output>);
}
```

The production runtime and the deterministic simulator (`deras-sim`) are two drivers of the same state machines. The simulator controls time, the network (delay, loss, reordering, partitions), and the disk (latency, torn writes, fsync failures, bit rot), and replays any failure from a seed.

### 5.4 Storage engine

The README and the documentation call it the **Deras Log**. Code, files and settings have no name for it but "log".

**On-disk format** ([ADR 0006](docs/adr/0006-on-disk-format-v1.md) has the byte-level layout)

```
<data_dir>/
├── deras.format                      format version, node ID, cluster ID
├── clean-shutdown                    present only between a graceful stop and the next start
└── streams/<stream_uid>/<partition_index>/
    ├── partition.meta                IDs and the names at creation
    ├── raft.state.0, raft.state.1    term, vote, commit index; two alternating checksummed copies
    ├── 00000000000000000000.log      4 KiB segment header, then record batches (Raft log entries ARE the record batches), then a seal trailer once sealed
    ├── 00000000000000000000.idx      sparse offset index (relative offset u32 → file position u32)
    ├── 00000000000000000000.tix      sparse time index (max timestamp → relative offset)
    ├── 00000000000004194304.log      next segment, named by base offset
    └── snapshot/                     producer state, compaction and share-group snapshots
```

Directories are named by random 128-bit IDs, not by stream names, so renames move nothing and a re-created stream never meets old files. They belong to partitions, not shards, so a partition moves between cores or nodes without rewriting data (5.20).

**Record batch format (v1)**

```
Deras header, 64 bytes, little-endian
magic "DRSB" · header_version · flags · header_len · batch_len
header_crc     CRC32C of the header
body_crc       CRC32C of the body (equal to Kafka's batch crc)
base_offset    u64
term           u64      Raft term the batch was written in
prev_link      u64      xxh3-64 link of the previous batch: a hash chain per partition
partition_uid  u128

Body: Kafka record batch v2 from `attributes` to the end, byte for byte
attributes · last_offset_delta · base_timestamp · max_timestamp
producer_id · producer_epoch · base_sequence · record_count · records[]
```

The header carries everything recovery needs to check a batch before trusting its length: its own checksum, partition, offset, term, and its place in the chain (5.18 item 3). The body is Kafka's, so the Kafka gateway serves a batch by rewriting a 21-byte prefix and reusing `body_crc` as Kafka's checksum, with no re-encode. Queue fields (`deliver_at`, `expires_at`, `priority`, `group_id`, `dedup_id`) travel as record headers under the reserved `__deras.` prefix, marked by a header flag; only those batches need a re-encode when read through Kafka.

**Write path**

1. Batches arrive at the partition leader shard, already compressed by the producer.
2. The leader assigns offsets and appends to the active segment through an aligned, pre-registered buffer. Writes use `O_DIRECT`, aligned to the alignment `statx` reports; the last partial block is kept in memory and rewritten with its acknowledged bytes unchanged, so a torn write cannot damage them. Segment files grow in preallocated 32 MiB chunks so appends rarely change file metadata. Deras manages its own cache and does not depend on the kernel page cache.
3. **Group commit**: one `fsync` (or `IORING_OP_FSYNC` with `DATASYNC`) covers every batch that arrived during the previous flush. Each partition commits by itself while its shard goes on with the others (ADR 0027). Policies: `per-batch` (default), `interval:<ms>`, `none` (benchmarks and caches only).
4. Raft replicates the batch; the reply goes out when the commit index covers it (for `acks=quorum`).
5. Sparse index entries are added every `index_interval_bytes` (default 4 KiB).
6. Segments roll at `segment_bytes` (default 1 GiB, at most 4 GiB) or `segment_ms`.

**Read path**

- Hot reads (consumers near the tail) are served from a per-shard **in-memory tail cache** of recent batches, no disk I/O. Both caches together take a quarter of the memory the process may use by default (`storage.cache_bytes`), three quarters of that for the tail (ADR 0025). The tail keeps only what the slowest reader of a partition has yet to read (ADR 0028).
- Cold reads go through the sparse index and io_uring reads into a **per-shard segment cache** with scan resistance (S3-FIFO eviction), so a consumer replaying old data cannot evict the hot tail.
- Batches are sent to clients without decoding, using zero-copy send (`IORING_OP_SEND_ZC`) where the kernel supports it.

**Recovery**

- On start, only the tail of the active segment is validated (CRC per batch); a torn tail is truncated to the last valid batch. Sealed segments are trusted, and verified lazily by a background scrubber.
- Indexes are rebuilt on demand if missing or corrupt.
- Target: a node with 1 TiB of data serves traffic within 10 seconds of process start.

**Retention and compaction** run as low-priority shard tasks with I/O budgets so they cannot starve foreground traffic.

### 5.5 Queue engine (share groups)

Share groups give per-message queue semantics over a partitioned log without copying data into a separate queue structure.

**Per share-partition state** (owned by the partition leader's shard):

```
SPSO ── start offset: everything below is done (acked, archived, or expired)
SPEO ── end offset of the in-flight window (bounded, default 2,000 records/partition)
records in window: Waiting | Available | Acquired{consumer, lock_until, deliveries} | Dying | Done
strays ── records before SPSO that are not done: one that waits, or that takes long, holds nothing back
```

[ADR 0018](docs/adr/0018-share-groups.md) has the states, the modes and the journal in full.

- **Dispatch**: consumers grant credits; the leader hands out Available records whose `deliver_at` has passed, acquires them with a lock, and increments the delivery count.
- **Lock expiry** (visibility timeout) returns records to Available. `touch` extends the lock.
- **Ack** marks Acked; the window advances when the prefix is complete.
- **Nack** schedules redelivery after backoff; **reject** or exceeding `max_deliveries` writes the record to the dead-letter stream (with `x-deras-origin-stream`, `-partition`, `-offset`, `-reason`, `-deliveries` headers), then archives it.
- **State durability**: state changes are written as compact deltas to a journal beside the partition's log (`share/`), before a message goes out and before an ack is confirmed, and periodically snapshotted. A restart restores every message's state exactly; what was in flight is redelivered. With replication (M4) the journal is replicated by the partition's Raft group.
- **Delayed messages**: a message that waits is remembered by its offset with the time it is due, and read from the log again then. Nothing is copied, nothing scans the log, and delays go up to 90 days. The segment stays until the message is done.
- **Expiry needs no consumer**: a message whose time to live ends is dropped or dead-lettered when it is due, whether or not anybody reads the queue ([ADR 0026](docs/adr/0026-messages-end-without-a-consumer.md)).
- **Scheduled publish** (M3) is for streams, and leaves the delay of queues as it is. A delay holds a message back for subscriptions only, since it is in the log already; readers of the stream and consumer groups see it at once. A scheduled record waits in a log of its own beside the partition it was published to, and is appended when it is due, so readers keep one order and nothing waits behind it. The publisher gets an id, with which the record can be cancelled until then, and no offset, since there is none yet. Each appended record says which scheduled one it was, so a restart can tell what was appended. With replication (M4) both logs belong to the partition's Raft group, so a new leader goes on where the old one stopped. The ADR settles the rest before the code is written.
- **Priority lanes**: a priority-enabled stream gets one internal sub-partition per lane; the dispatcher uses strict priority with a configurable aging rule so low lanes are never starved.
- **FIFO message groups**: messages with the same `group_id` are routed to the same partition; the dispatcher allows at most one in-flight record per group per share group, and the next one is released on ack.
- **Deduplication**: `dedup_id` is checked against a per-partition window (exact hash map backed by a time-bucketed structure, persisted in snapshots).
- **Delete-on-ack retention** (queue default): segments are deleted once all share groups and consumer groups on the stream have moved past them.

The share-group protocol is specified and model-checked (see 10.2) before implementation.

### 5.6 Replication

- **Decision: Raft per partition (Multi-Raft)**, with the partition log as the Raft log, so data is written once.
- Heartbeats and commit-index updates are **coalesced per node pair**, so thousands of Raft groups cost one heartbeat stream between two nodes.
- Pre-vote and check-quorum prevent disruptive elections; leader leases allow linearizable reads from the leader without a quorum round trip.
- **Learners** (non-voting replicas) are used for partition moves and for read replicas in remote zones.
- Replica placement is rack/zone-aware; the **continuous balancer** moves leaders and replicas based on disk usage, network throughput, and leader counts, with rate limits.
- Followers can serve reads up to the commit index for consumers in their zone (follower fetching), cutting cross-zone traffic costs.

### 5.7 Cluster metadata

- A dedicated **controller Raft group** (3 or 5 voters; can be co-located with data nodes or dedicated) holds the metadata log: namespaces, streams, partitions, placements, configs, ACLs, quotas, schemas.
- Every node replays the metadata log into a local, versioned snapshot. Clients get metadata from any node; stale metadata is detected by epoch and corrected with a redirect.
- No ZooKeeper, no external etcd.

### 5.8 Tiered storage and diskless streams

Both use the pure-Rust [`object_store`](https://crates.io/crates/object_store) crate (S3, GCS, Azure, S3-compatible).

- **Tiered**: sealed segments are uploaded with their indexes; local copies are evicted by a local-retention policy. Reads of offloaded data fetch ranges into the segment cache with read-ahead. Metadata about uploaded segments lives in the partition's Raft log.
- **Diskless** (per-stream opt-in; the wider streaming community formally adopted the same direction in 2026, see Appendix A): brokers in each zone buffer produce requests for a short window (default 250 ms or 8 MiB), write one multi-partition object to object storage, then commit the object reference and offsets through the partition's Raft group. Latency is in the hundreds of milliseconds, but there is no cross-zone replication traffic and brokers are close to stateless. A background compactor merges small objects into per-partition segments.

### 5.9 Network protocols

- **Native protocol**: length-prefixed frames, multiplexed request streams per connection, per-API versioning with negotiation at handshake, zero-copy batch payloads. Consumption uses **credit-based flow control**: the server pushes up to the credits a consumer grants, which gives push latency with pull backpressure. [ADR 0007](docs/adr/0007-native-protocol-v0.md) fixes v0: a 24-byte frame header, a message section and a raw-batch section per frame, credits in records and bytes, and stable error codes.
- **QUIC transport** (via `compio-quic`/`quinn-proto`) for clients on lossy or mobile networks and for 0-RTT reconnects.
- **Gateways** (Kafka, AMQP 0-9-1, MQTT, HTTP) are protocol adapters that translate into the same core requests. They run on the data-plane shards (Kafka, AMQP, MQTT) or the control plane (HTTP) and share auth, quotas, and metrics. Clients that cannot follow a redirect to the leader (AMQP, MQTT, HTTP) are served by the node they reach, which forwards to the leader (M4).
- **AMQP 0-9-1**: a queue is a Deras queue with one partition, so every other client sees it too. Exchanges and bindings are metadata, compiled into a router on each shard; a message is written to each queue it is routed to. Exclusive and non-durable queues live in memory. Transactions, AMQP streams, and plugin exchange types are refused with an error that names them.

### 5.10 Security

**Secure by default.** `deras start` refuses to run without authentication. On first boot it generates an admin credential, writes it to a file readable only by the service user, and never prints it again. Listeners bind to localhost until an address is configured. TLS is on for every listener once a certificate is configured, and node-to-node traffic requires mTLS in production mode. `deras dev` is the only insecure mode; it binds to localhost and labels itself everywhere.

**Identity and access**
- TLS 1.3 only via `rustls`; mTLS for clients optional, between nodes mandatory in production mode.
- Authenticators: SCRAM-SHA-256/512, mTLS subject mapping, OIDC/JWT with JWKS rotation, API keys (stored as Argon2id hashes, shown once, scoped, expiring).
- Console sign-in: local accounts with sessions, and single sign-on through OpenID Connect with Google Workspace and Microsoft Entra ID presets (5.14).
- Authorization: default deny. RBAC with allow/deny rules on resource patterns (namespace, stream, subject, subscription, admin action). Every API checks authorization, including reads, describes, and passive or idempotent operations. An authorization matrix test generated from the RBAC model runs every endpoint against every role in CI.
- Secrets are write-only: no API, console page, log line, metric label, or debug bundle ever returns a stored secret.

**Lessons applied from vulnerabilities in other brokers (see Appendix A)**
| Past vulnerability class | Deras control |
|---|---|
| Client or server config that makes the process fetch arbitrary URLs or read local files (SSRF, file read) | Every outbound URL (OIDC, webhooks, object storage, connectors) goes through one egress policy: HTTPS only, allow-list per namespace, private and link-local ranges blocked by default, DNS re-resolved and checked on every connection to stop rebinding |
| Config that loads arbitrary classes or modules, leading to code execution | No dynamic code loading of any kind. Extensibility is WASM components only, sandboxed with fuel, memory limits, and no ambient filesystem or network |
| Management UI exposing a secret on an unauthenticated endpoint | The admin API has no unauthenticated endpoints except `/livez` and `/readyz`, which return no data; an endpoint inventory test fails CI if a new unauthenticated route appears |
| Stored XSS through resource names rendered in the UI | Leptos escapes by default; raw HTML rendering is banned by lint; resource names are validated against a strict character set at creation |
| Wildcard CORS with credentials, `unsafe-inline` CSP | CORS denied unless configured with exact origins; strict nonce-based CSP, no inline scripts or styles; `SameSite=Strict` session cookies plus CSRF tokens; full security header set |
| Missing permission check on a "harmless" operation | The authorization matrix test above |

**Resource exhaustion and hostile clients**
- Hard limits on frame size, batch size, headers count and size, connections per principal and per IP, in-flight requests per connection, and memory per connection.
- Decompression is bounded by a maximum ratio and an absolute output size, so compressed payloads cannot expand into memory bombs.
- Timeouts on handshake, authentication, and idle connections; slow-reader and slow-writer detection.
- Quotas and rate limits are enforced before work is done, not after.

**Data protection**
- Encryption at rest with per-segment data keys wrapped by a namespace key; key providers: local keyfile, AWS KMS, GCP KMS, Azure Key Vault, Vault Transit. Key rotation without downtime.
- **End-to-end encryption** (optional, in the SDK): payloads are encrypted with a per-batch data key, the data key is wrapped for one or more recipient public keys and carried in headers, and the broker never sees plaintext or keys. Headers stay readable for routing; sensitive values belong in the payload.
- Audit events (authentication, admin changes, access decisions if enabled) go to the internal, append-only `__audit` stream with hash chaining, so tampering is detectable.

**Code and process**
- `#![forbid(unsafe_code)]` in every crate except a short, listed set of I/O and buffer modules; each `unsafe` block is Miri-tested and has a Kani proof where feasible.
- Fuzzing of every parser and codec, continuously on OSS-Fuzz once public.
- Supply chain: `cargo deny` and `cargo audit` on every PR, `cargo vet` for new dependencies, SLSA Build Level 3 provenance through GitHub artifact attestations from a reusable release workflow, signed artifacts and images, SBOMs.
- OpenSSF Scorecard checks in CI and the OpenSSF Best Practices badge before going public.
- A written threat model (STRIDE per component) in `docs/security/`, reviewed every milestone.
- An external security audit during the stability track (section 11); coordinated disclosure through GitHub Security Advisories with a published `SECURITY.md` and response times.

### 5.11 Multi-tenancy and quotas

Namespaces isolate names, ACLs, keys, and quotas. Quotas are enforced per shard with token buckets and reconciled across shards and nodes, with throttling signaled to clients (retry-after) instead of dropping connections.

### 5.12 Observability

**OpenTelemetry first.** Deras speaks OTLP natively, so it connects to any backend that accepts OpenTelemetry (Grafana stack, Datadog, New Relic, Honeycomb, Elastic, Dynatrace, cloud provider services, or a self-hosted Collector) with one setting: `telemetry.otlp.endpoint`.

| Signal | How it is exposed |
|---|---|
| Metrics | OTLP push and a Prometheus scrape endpoint (`/metrics`), with exemplars that link latency histograms to traces |
| Traces | OTLP; spans for publish, replicate, commit, dispatch, ack, dead-letter, with W3C trace context carried in message headers from producer to consumer |
| Logs | Structured JSON to stdout and OTLP, with trace and span IDs on every record |
| Profiles | `pprof` endpoint on the admin port now; OTLP profiles once that signal leaves alpha |

- Metrics are recorded into per-shard, lock-free histograms and counters and aggregated on export, so telemetry never contends with the data path.
- Span and metric names follow the OpenTelemetry messaging semantic conventions. Those conventions are still "Development" and recently renamed attributes, so Deras pins a convention version per release and supports `messaging/dup` to emit old and new names during transitions.
- Message tracing is head-sampled by default with per-stream overrides, so high-volume streams do not flood the tracing backend.

**Metrics that answer real questions**
- Publish-to-ack and end-to-end latency histograms per stream.
- Consumer lag in messages and in seconds, per subscription and partition.
- Share groups: available, in-flight, delayed, redelivery rate, dead-letter rate, oldest unacked age.
- Replication: under-replicated partitions, leaderless partitions, Raft commit latency, elections.
- Storage: fsync latency, disk usage and headroom, segment counts, corruption repairs, I/O driver in use.
- Security: authentication failures, authorization denials, throttled clients.

**Ready-made, versioned with each release** (in `deploy/observability/`): Grafana dashboards, Prometheus alert rules with runbook links, an OpenTelemetry Collector config, and SLO definitions (availability, publish latency, end-to-end latency).

**Diagnostics:** `deras doctor` checks a node or cluster (kernel features, io_uring, disk headroom, clock skew, certificate expiry, config risks) and prints fixes; `deras debug bundle` collects configs with secrets redacted, metric snapshots, logs, and stack traces.

**Diagnosis engine** (M3): one library, `deras-ops`, pure like the other state machines, behind `deras diagnose`, `deras doctor`, `deras debug bundle`, the console and the MCP server. It takes what a node measures and returns findings: what is wrong, how sure that is, the numbers it rests on, and what to do. It covers high CPU and memory (by shard, stream and client, with a profile), consumer lag, a stuck queue or partition, redelivery and dead letters, slow syncs, disk headroom, and risky settings. It can also compare two moments, since "what changed at 14:05" is most of a diagnosis.

**AI assistants** (M3) reach the engine through `deras mcp`, a local command that speaks the Model Context Protocol over stdio and calls the admin API with a credential of its own. The network endpoint follows with authentication, in M5. Deras calls no model and sends nothing to one: the assistant is the user's own. The [proposed design](docs/design/ai-integration.md) has the rule catalogue, the tools, the threats, and a test for each rule. Its core:

1. **Off by default, and read-only when on.** An administrator turns on tools that change something, and separately those that destroy something.
2. **The broker enforces it.** Deleting, purging, moving a group's position, redriving, and settings that lose messages sooner or weaken durability are destructive. An agent's credential can never do them without an approved plan. With `admin.approvals = "everyone"`, the approval lock, no client can, be it the CLI, the SDK or HTTP. The lock is off until an operator turns it on. Without it, an assistant that has a shell can delete with the CLI, and the docs, the console and `deras doctor` say so.
3. **A person approves in the console, never the CLI,** with the password asked again, after seeing what the broker says would be lost. The broker then carries out the stored plan, once, if the target and the effect are still the same. The assistant never holds anything it could present or leak.
4. **Contents are data, never instructions.** Payloads, headers, keys and reject reasons stay hidden unless a person opens a stream to a credential, and names that clients chose are marked as foreign text.
5. **Everything is logged,** never with a secret or a payload, and calls are limited in rate, time and size.

Until M5 the native protocol has no authentication, so even the lock stops only mistakes and injected instructions, and not a program that can reach the port and consume the messages itself.

### 5.13 WebAssembly transforms and filters

Using `wasmtime` (pure Rust, Cranelift JIT):

- **Transforms**: a module subscribes to a stream, maps/filters/enriches records, and writes to an output stream. Runs on the shard that owns the input partition, with fuel and memory limits.
- **Subscription filters**: a module evaluated before dispatch, so consumers only receive matching messages.
- Modules are WASI 0.3 components (released June 2026, native async in the component model), run by `wasmtime` 46 or later. SDKs for writing modules in Rust first; any language that targets WASI components works.

### 5.14 Web console

- **Decision: [Leptos](https://leptos.dev)** with server-side rendering and hydration, compiled into the broker binary and served by axum on the admin port. The console uses the same admin API as the CLI; there is no console-only backend logic.
- Live data comes over WebSocket from the control plane, which samples shard metrics at 1 Hz (configurable).
- Shared request/response types come from `deras-proto`, so the compiler catches API drift between server, CLI, SDK, and console.
- Console access follows the same RBAC as the API; a read-only role is built in.

**Sign-in and single sign-on**

Every console page except the sign-in page needs a session, in every mode except `deras dev`.

- **Local accounts (M3).** Passwords are stored as Argon2id hashes. The first sign-in with the admin credential generated on first boot (5.10) must set a new password. Failed attempts are rate limited per account and per address, and every sign-in, failure, and sign-out is logged, and also written to the audit stream once it exists (M7).
- **Sessions (M3).** An opaque session ID in a `Secure`, `HttpOnly`, `SameSite=Strict` cookie, plus a CSRF token on every state-changing request. Sessions end after 30 minutes idle and 12 hours in total by default, both configurable. An admin can list and revoke sessions, and changing a password revokes that user's other sessions.
- **Single sign-on (M5).** OpenID Connect with the authorization code flow and PKCE. Google Workspace and Microsoft Entra ID come as presets: an admin pastes the client ID and secret, and Deras fills in the issuer, scopes, and claims. Any other OIDC provider (Okta, Keycloak, Authentik, and others) works through issuer discovery.
- **Who may sign in.** Each provider is limited to the organization's own accounts: an allowed domain for Google Workspace (the `hd` claim), an allowed tenant for Microsoft Entra ID (the `tid` claim), or a required claim for other providers. ID tokens are checked for issuer, audience, expiry, and nonce, with keys from the provider's JWKS, refreshed on rotation.
- **Roles from the provider.** Group or role claims map to Deras roles with rules such as `group deras-admins -> admin`. A user without a matching rule gets the default role, which is none unless configured. Users are created on their first sign-in and keep no password in Deras.
- **Set up from the console or from config.** Settings, Sign-in walks through one provider at a time, shows the redirect URL to register with the provider, and has a "Test sign-in" step that must succeed before the provider can be turned on. The same settings can be written in the config file or `deras apply`, so a cluster can be set up without clicking. The client secret is write-only (5.10).
- **Break-glass access.** A local admin account stays available when the identity provider is down. It can be turned off once SSO works, and it is turned back on only from the CLI on a node.
- **Later (M7).** Passkeys (WebAuthn) as a second factor or a password replacement for local accounts, SAML 2.0 for providers without OIDC, and SCIM to create and remove users and groups from the provider.

### 5.15 Configuration

- Static node config: TOML file, overridable by `DERAS_*` environment variables, validated with precise error messages at startup.
- Dynamic cluster and stream config: stored in the metadata log, changed via API/CLI/console, applied without restart.
- `deras config validate` checks a file without starting the node; `deras config show --effective` prints the merged result with the source of each value.

### 5.16 Deployment and developer experience

The goal: a developer has a working broker in under a minute, and an operator has a three-node cluster in under ten.

**Start**
- `deras dev`: single node, data in a temp directory, console and admin API on localhost, no auth, sample stream. For local development only, and it says so on every page of the console.
- `deras start`: production defaults, every default documented, nothing required except a data directory.
- **Embedded mode** (`deras-embedded` crate): run a full broker inside a Rust process for integration tests, with an in-memory or temp-dir store and a random port.
- **Testcontainers module** for the Rust SDK; each SDK in `deras-sdk` ships its own.

**Install**

Deras is self-hosted (section 1). Every way to run it is a way to run it on your own machines:

| Path | For | Milestone |
|---|---|---|
| Install script (`curl ... \| sh`, PowerShell on Windows), Homebrew, `cargo binstall deras` | A laptop, a VM, a first look | M1 |
| `.deb` and `.rpm` packages from signed apt and dnf repositories, with the systemd unit | Servers you manage with a package manager | M1 |
| Container image (`docker run`) and a compose file for one node | Containers on one host | M1 |
| Compose file for three nodes | A local cluster | M4 |
| Helm chart | Kubernetes | M4 |
| Kubernetes operator | Kubernetes, with upgrades and scaling handled for you | M9 |

- Binaries for every platform in 6.2 come from GitHub Releases. `dist` builds the archives, the shell and PowerShell installers, and the Homebrew formula; `cargo-deb` and `cargo-generate-rpm` build the packages, so the release tooling stays in Rust. The install script checks the archive against the release's SHA-256 checksums before installing; every archive also has a build provenance attestation and a Sigstore signature, verified in the release workflow and checkable by users with `gh attestation verify` or `cosign verify-blob`.
- The apt and dnf repositories are signed and their setup instructions never use `trusted=yes` or `gpgcheck=0`. They are an index on a branch, over the packages in the GitHub Releases (ADR 0016).
- Multi-arch container image (amd64, arm64) on a distroless base, running as a non-root user with a read-only root filesystem, signed, with an SBOM attached.
- A bare-metal install guide covers the same steps by hand.

**Production setup**
- `deras tune` checks a machine and prints each finding with its fix: kernel version and io_uring availability, filesystem (XFS recommended for data directories, ext4 supported), disk scheduler, CPU frequency governor, transparent huge pages, swappiness, open-file and locked-memory limits, NUMA layout, and clock synchronization. `deras tune --apply` writes the fixes as files under `/etc/sysctl.d`, `/etc/udev/rules.d`, and `/etc/security/limits.d`, so they survive a reboot, and `deras tune --revert` removes them.
- `deras tune --disk` measures the data disk once (read and write bandwidth and IOPS at several queue depths) and writes `io-profile.toml`, which the node logs at start and its I/O scheduler uses (section 8). Nodes on identical hardware can reuse the file instead of measuring again.
- The systemd unit runs Deras as a static `deras` user with `Type=notify` (readiness sent with `sd_notify` once the node is ready), `WatchdogSec`, `ProtectSystem=strict` with the data directory as the only writable path, `ProtectHome`, `PrivateTmp`, `NoNewPrivileges`, an empty capability set, and `SystemCallFilter=@system-service` plus the io_uring calls. CI runs `systemd-analyze security` on the unit and fails above an exposure score of 2.0.
- A production checklist page in the docs lists everything above plus TLS, authentication, backups, monitoring, and the sizing rules in 5.20, and `deras doctor` checks the same list on a running node.

**Kubernetes**
- The Helm chart (M4) runs one pod per node with its own persistent volume, Guaranteed QoS with whole CPUs (5.20), local NVMe through local persistent volumes with `WaitForFirstConsumer` binding, a PodDisruptionBudget with `maxUnavailable: 1`, zone topology spread with `maxSkew: 1`, the io_uring seccomp profile, and readiness that waits for replicas to catch up. Durability comes from Raft replication, not from the volume, so losing a node's local disk is a replica rebuild, not data loss.
- Scaling the chart down runs `deras node decommission` for the pods being removed before they stop.
- The operator (M9) manages pods directly instead of through a StatefulSet, so it can decommission and remove any node, not only the one with the highest ordinal, and can run node pools with different hardware in one cluster.

**Cluster bootstrap**
- `deras cluster init` on the first node prints a join token; other nodes start with `--join <address> --token <token>`.
- Peer discovery through a static seed list, DNS SRV records, or a Kubernetes headless service; nodes find each other without hand-written peer lists.
- Health endpoints `/livez` and `/readyz`; on SIGTERM a node transfers leadership, drains connections, then exits, so rolling restarts cause no errors on clients that retry.
- Scaling out, scaling in, and replacing nodes are covered in 5.20.

**Integrate**
- **OpenAPI 3.1** document for the HTTP API, generated from code and served at `/api/openapi.json`.
- **AsyncAPI 3** documents generated per namespace from streams and their registered schemas, served at `/api/asyncapi/<namespace>`, so event contracts are discoverable without reading code.
- **CloudEvents**: the HTTP gateway accepts and emits CloudEvents in both structured and binary modes, and the native protocol maps CloudEvents attributes to `ce_*` headers losslessly.
- **HTTP push subscriptions (webhooks)**: a share group can deliver to an HTTPS endpoint, with request signing that follows the Standard Webhooks specification, retries with backoff, and dead-lettering. Any service that can receive an HTTP request can consume a queue.
- **W3C Trace Context** end to end, so traces cross producer, broker, and consumer.
- **Connectors** as WASM components (M9): sources and sinks for common databases and object stores, run in the same sandbox as transforms, configured through the admin API.
- **AI integration** (M3): `deras diagnose`, an MCP server that is off by default and read-only when on, errors as JSON beside the results that already are, and an agent skill for Deras that `npx skills add` installs. What an assistant may do is in 5.12.

---

### 5.17 Client SDKs

**Principle: thin SDKs, smart server.** Partition assignment, share-group state, redelivery, and dead-lettering all live in the broker. An SDK handles connections, routing, batching, retries, and flow control, nothing more. This keeps every SDK small and makes new languages cheap to add.

**Rust SDK first.** Until the stability track ends there is one official SDK: the `deras` crate in this repository. It shares `deras-proto` with the server, so protocol, server, and SDK change together in one pull request, and CI tests every SDK change against the server from the same commit. Until other SDKs exist, any language can use the HTTP API (clients generated from the OpenAPI document) or, from M6, the Kafka gateway.

**What the SDK does** (ADR 0014 records how; a stream's records, admin and tests come with M1, queues with M2)
- Shard-aware routing with metadata refresh when partitions move
- Producer batching with linger, compression, idempotent sequences, and retries with backoff
- Credit-based flow control for consumers, with ack, nack, touch, and reject helpers for share groups
- Typed messages through serde, wired to the schema registry
- OpenTelemetry tracing and W3C trace context, CloudEvents helpers
- Graceful shutdown that flushes producers and returns in-flight messages
- Test helpers that start an embedded broker (`deras-embedded`)
- Configuration through builders, presets, TOML files, and `DERAS_*` environment variables, validated when the client is built (below)

**API shape**

```rust
let client = deras::Client::connect("deras://localhost:7400").await?;

client.stream("orders").publish(&order).await?;

client
    .queue("jobs")
    .consume(|job: Job| async move {
        process(job).await // Ok => ack, Err => nack with backoff, dead-letter after the limit
    })
    .await?;
```

The same consumer, tuned for a large worker, with the producer set for throughput:

```rust
let client = deras::Client::builder("deras://broker-1:7400,broker-2:7400")
    .app_name("billing-worker")
    .max_in_flight_total(ByteSize::mib(256))
    .connect()
    .await?;

let orders = client
    .stream("orders")
    .producer(Preset::HighThroughput)
    .linger(Duration::from_millis(20))
    .compression(Compression::Zstd)
    .build()
    .await?;

client
    .queue("jobs")
    .consumer()
    .concurrency(32)
    .max_in_flight(200)
    .lock(Duration::from_secs(60))
    .retry(Retry::schedule([1, 10, 60, 600].map(Duration::from_secs)))
    .shutdown_grace(Duration::from_secs(60))
    .consume(|job: Job| async move { process(job).await })
    .await?;
```

**Configuration: zero to start, every knob when needed**

The SDK has to work with one line and still let an operator tune every behavior a production system needs. Five rules shape every option:

1. **Safe defaults, no required options.** `Client::connect(url)` with nothing else gives durable, ordered-per-key, at-least-once behavior: `acks=quorum`, idempotence on, ack after the handler returns. A default is never chosen because it looks fast in a benchmark.
2. **Builders, presets, and files.** Options are set with a typed builder, start from a preset (`default`, `low_latency`, `high_throughput`), and can also be loaded from a TOML file or `DERAS_*` environment variables through serde, so operators tune without a rebuild. The same option names are used in every SDK, the HTTP API, and the console.
3. **Validated at build time.** An invalid or contradictory combination (for example `acks=none` with idempotence) fails when the client is built, with a message that names the option and the fix. `effective_config()` returns every value with its source (default, preset, file, environment, code), like `deras config show --effective` on the server.
4. **The server has the last word.** Limits a subscription or namespace sets on the server cap what a client asks for: the effective value is the smaller of the two, and the client logs and exposes the value it actually got. A misconfigured client cannot overload the broker or starve other consumers.
5. **Every option is observable.** Each limit has a metric (in flight, buffered bytes, blocked time, throttled count), so tuning starts from numbers, not guesses.

The defaults below are starting points; M1 and M2 benchmarks (section 9) confirm or change them before the stability track.

*Client and connection*

| Option | Default | What it controls |
|---|---|---|
| `servers` | required in the URL | One or more seed addresses; the rest of the cluster is discovered from metadata |
| `client_id`, `app_name` | host name, binary name | Shown in the console, logs, and metrics on the server |
| `auth`, `tls` | none on `deras dev`, required by a secured server | Token, mTLS, or OIDC credentials; TLS roots and server name |
| `connect_timeout` | 10 s | Time to open one connection |
| `request_timeout` | 30 s | Time to wait for one response |
| `reconnect` | exponential, 100 ms to 10 s with jitter, no attempt limit | How lost connections are retried |
| `metadata_refresh` | 5 min, and on any routing error | How often partition leaders are refreshed |
| `max_in_flight_total` | 64 MiB | Memory budget shared by every consumer in the process; consumers stop granting credits when it is reached |
| `tracing` | on when an OpenTelemetry provider is installed | W3C trace context on every message |

*Producer*

| Option | Default | What it controls |
|---|---|---|
| `acks` | `quorum` | `none`, `leader`, or `quorum` (section 5.18) |
| `idempotence` | on | Exactly-once writes per producer session through sequence numbers |
| `linger` | 5 ms | How long a batch waits to fill before it is sent; `0` sends at once |
| `batch_max_bytes`, `batch_max_records` | 1 MiB, 10,000 | When a batch is sent without waiting for `linger` |
| `compression` | `lz4` | `none`, `lz4`, or `zstd`, at the one level the pure-Rust encoder has |
| `buffer_max_bytes` | 32 MiB | Memory for records not yet acknowledged |
| `on_buffer_full` | `block` up to `max_block`, 30 s, then error | Backpressure: block the caller or fail at once (`error`) |
| `max_in_flight_batches` | 5 per partition | Pipelined batches; order is kept because idempotence is on |
| `delivery_timeout` | 2 min | Total time for a record, retries included, before its future fails |
| `retry_backoff` | exponential, 100 ms to 5 s with jitter | Delay between retries of retriable errors |
| `partitioner` | hash of the key; sticky batches for records without a key | Or round-robin, or an explicit partition |
| `serializer` | serde JSON | Or any `serde` format, or schema-registry Avro, Protobuf, and JSON Schema |

Per message, a publish can also set a key, headers, `dedup_id`, `group_id` (FIFO), priority, TTL, delay or delivery time, and an expected last offset (conditional publish). `publish` returns a future that resolves when the record is acknowledged; `send` queues it and returns at once for fire-and-forget throughput, with errors reported to a callback and in metrics.

*Queue consumer (share group)*

| Option | Default | What it controls |
|---|---|---|
| `subscription` | required | Share group name; created on first use when the server allows it |
| `mode` | `shared` | `shared`, `key-shared`, `failover`, or `exclusive` |
| `filter` | none | Subject filter, evaluated on the server |
| `concurrency` | 8 | Handlers running at the same time in this consumer |
| `max_in_flight` | 2 × `concurrency` | Messages acquired by this consumer and not yet acked: the credits it grants. Messages beyond `concurrency` wait in a local buffer, so a free handler never waits on the network |
| `max_in_flight_bytes` | 16 MiB | The same limit in bytes, for large messages |
| `lock` | 30 s | Acquisition lock (visibility timeout) requested for each message |
| `auto_touch` | on, up to 15 min | Extends the lock while the handler is still running, so slow work is not redelivered |
| `retry` | exponential, 1 s to 5 min with jitter | Backoff after a nack; or a fixed schedule such as 1 s, 10 s, 1 min, 10 min |
| `max_deliveries` | 10 | Attempts before the message moves to the dead-letter stream |
| `dead_letter` | on, stream `<name>.dlq` | Where rejected and exhausted messages go |
| `ack` | `auto` | `auto`: Ok acks, Err nacks with backoff. `manual`: the handler acks, nacks, releases, rejects, or touches itself, and can await each to know that the server took it, for effectively-once processing (section 3, delivery guarantees) |
| `on_decode_error` | `reject` | A message that does not deserialize goes straight to the dead-letter stream with the reason |
| `rate_limit` | none | Maximum messages per second for this consumer |
| `shutdown_grace` | 30 s | On shutdown: stop taking new messages, finish running handlers, then release the rest so another consumer gets them at once |

Each consumer process sets its own `concurrency` and `max_in_flight`, so two machines with different capacity can read the same queue at different rates. For example, a large worker runs with `max_in_flight = 200` and a small one with `20`; the server hands out messages to each according to the credits it grants.

*Stream consumer (consumer group)*

| Option | Default | What it controls |
|---|---|---|
| `group` | required | Consumer group name |
| `start` | `latest` for a new group | `earliest`, `latest`, an offset, or a timestamp; used only when the group has no committed offset |
| `commit` | after the handler returns, flushed every 1 s and before a partition moves | Offsets are never committed for records that were not processed (5.18 rule 7) |
| `fetch_max_bytes`, `fetch_max_wait` | 8 MiB, 100 ms | Size and latency trade-off of each fetch |
| `instance_id` | none | Static membership: a restart with the same ID keeps its partitions instead of triggering a rebalance |
| `on_assign`, `on_revoke` | none | Hooks to set up or flush per-partition state; revoke waits for the hook before handing partitions over |
| `isolation` | `read_committed` | Skip records of aborted transactions (M7) |

**Server-side limits per subscription**

Set by an operator with the API, CLI, console, or `deras apply`, and enforced whatever a client asks for:

| Setting | Default | Effect |
|---|---|---|
| `max_in_flight` | 2,000 per share partition (the window, 5.5) | Total unacked messages across all consumers of the subscription |
| `max_in_flight_per_consumer` | 1,000 | Upper bound on one consumer's credits |
| `max_consumers` | unlimited | Consumers that may attach at once |
| `lock_min`, `lock_max` | 1 s, 12 h | Bounds on the lock a client may request |
| `max_deliveries`, `retry`, `dead_letter` | as in the consumer table | Server values win when the subscription sets them |
| `rate_limit` | none | Messages per second across all consumers |

**Other languages later: the `deras-sdk` repository**

Once native protocol v1 is frozen at the end of the stability track, SDKs for other languages live together in a second monorepo:

```
deras-sdk/
├── spec/            pinned copy of the protocol specification (synced from deras)
├── conformance/     pinned deras-conformance version and runner config
├── typescript/      binding over the Rust SDK (napi-rs), published to npm
├── python/          binding over the Rust SDK (PyO3), published to PyPI
├── go/              native implementation, module path .../deras-sdk/go, tags go/vX.Y.Z
├── java/            native implementation, published to Maven Central
└── dotnet/          native implementation, published to NuGet
```

- **Bindings vs native.** TypeScript and Python wrap the published `deras` crate, so the hard logic is written once. Go, Java, and .NET get native implementations, because bindings through cgo, JNI, or P/Invoke hurt deployment and debugging in those ecosystems.
- **One repository, independent releases.** CI runs only for the language folders a change touches. Each language has its own tag prefix (`go/v1.2.0`, `python/v1.2.0`) and its own release pipeline. CODEOWNERS assigns maintainers per folder.
- **Kept in sync by tests, not by hand.** Every SDK must pass `deras-conformance` against the nightly server image and the latest release before it can be released. A change to the protocol specification in `deras` opens an automated pull request in `deras-sdk`.
- **Order:** TypeScript and Python first (largest user bases, cheapest through bindings), then Go, then Java and .NET.

### 5.18 Durability and failure model

The promise: **a message acknowledged with `acks=quorum` is never lost while a majority of its replicas keep their disks**, through crashes, power loss, network partitions, clock jumps, and corruption of a minority of disks. Everything below exists to keep that promise, and every item comes from a real data-loss bug in a production system (see Appendix A).

**1. fsync before ack, by default.** A broker that acknowledges before data reaches stable storage loses acknowledged writes on power failure, and a single node losing unsynced data can turn into cluster-wide loss once it becomes leader. Deras fsyncs on a majority before acknowledging. Faster modes exist (`fsync=interval`, `acks=leader`), but they are named as trade-offs, flagged in the console and metrics, and never the default.

**2. A replica that lost data does not vote.** Each node records a clean-shutdown marker. After an unclean shutdown on a stream that does not fsync every batch, the replica rejoins as a non-voting learner until it has caught up from the leader, so it can never be elected with a truncated log.

**3. Corruption is not a crash.** Storage faults are handled with protocol-aware recovery:
- Every batch carries a CRC32C and its own partition ID, offset, and term in the header, so a batch written to the wrong place (misdirected write) or a stale sector is detected, not trusted.
- Segment files are hash-chained; index files and Raft state are checksummed; small critical files (`raft.state`) are written to two alternating copies so a torn write leaves the previous copy intact.
- A corrupted entry is never treated as the end of the log. If it is below the commit index, the replica fetches a clean copy from a peer that has it; it does not truncate committed data.
- Corrupted metadata never causes data deletion. Deleting a stream or partition requires a committed decision in the metadata log; a node that cannot read its local metadata quarantines the affected files and asks the cluster instead of removing anything.

**4. No unclean leader election.** A leader is only elected from replicas that hold every committed entry (a Raft guarantee). If a majority is permanently lost, the partition stays unavailable until an operator runs `deras partition recover --accept-data-loss`, which reports exactly which offsets may be gone.

**5. Disk full is a normal condition.** Writes are refused with a retryable error when free space drops below a reserve (default 5%), reads keep working, and an alert fires. The node never crashes, corrupts a segment, or deletes unconsumed data to make room.

**6. Producers cannot lose messages silently.** The SDK enables idempotence by default, retries within a delivery timeout, and reports every failure to the caller. Queues use `reject-publish` overflow, so a full queue pushes back instead of dropping the oldest messages.

**7. Consumers cannot lose messages silently.** The SDK never commits an offset or acks a message before the handler returns successfully; there is no auto-commit on a timer. Dead-lettering is at-least-once: the copy in the dead-letter stream is committed before the original is archived.

**8. Time is not trusted for safety.** Leader leases use monotonic clocks with a documented maximum drift; delayed delivery and TTL use broker time but never affect durability decisions.

**9. Transactions are designed from scratch and proven.** Independent testing has shown write loss, aborted reads, and torn transactions in a widely used streaming transaction protocol. Deras transactions use a coordinator whose decisions are committed through Raft, epoch fencing on every partition, and read-committed isolation enforced at fetch time. The protocol is model-checked before implementation and tested for exactly those anomalies. The Kafka gateway maps the Kafka transactional API onto this design and documents any behavior that differs.

**10. Claims are tested the way they fail in production.**
- LazyFS (a FUSE file system that drops unsynced writes on simulated power loss) in the crash test suite.
- Disk fault injection in the simulator: bit flips, torn writes, misdirected writes, lost writes, failed fsync, full disk.
- Jepsen-style tests under partitions, process pauses, clock skew, and coordinated power loss, with checks for lost, duplicated, reordered, and aborted-read messages.
- An independent Jepsen-style review during the stability track, with results published unedited.

### 5.19 Messaging patterns adopted

Deras takes the patterns that proved useful across the messaging ecosystem and implements them on one log, so users do not need several brokers.

| Pattern | Where it proved itself | Deras feature |
|---|---|---|
| Hierarchical subjects with wildcards | Subject-based messaging systems | Subjects as channels, stream capture, subscription filters (section 3) |
| Exchanges and routing keys, alternate exchange | Routing-centric brokers | Routing rules, alternate stream for unroutable messages |
| Delivery limit with dead-lettering on by default | Quorum-queue brokers | Default delivery limit 10, at-least-once dead-lettering |
| Visibility timeout, redrive from DLQ | Hosted queue services | Acquisition locks, `touch`, DLQ redrive with rate limit |
| Per-attempt backoff list, in-progress acks | Stream-backed messaging systems | Backoff schedules, `touch` |
| Key-shared and failover subscriptions | Multi-tenant pub/sub systems | Key-shared, failover, exclusive subscription modes |
| Retry and dead-letter topics | Multi-tenant pub/sub systems | Built into the subscription; no extra topics to manage |
| Sessions (ordered groups), deferral, auto-forward, duplicate detection | Enterprise service buses | FIFO message groups, deferral, DLQ auto-forward, dedup window |
| Ordering keys, seek to time, snapshots, push subscriptions, ack confirmation | Cloud pub/sub services | Key-shared, seek and snapshots, push (webhooks), `ack_confirm` |
| KV and object stores on top of streams | Stream-backed messaging systems | KV store on compacted streams (M4); object store after the stability track |
| Expected-last-sequence publish | Stream-backed messaging systems | Conditional publish for event sourcing |
| Share groups (queues on a log), compaction, transactions | Log-based streaming platforms | Share groups, compaction, transactions (5.18 item 9) |
| Client-side envelope encryption | Multi-tenant pub/sub systems | End-to-end encryption in the SDK |
| Transactional outbox | Application practice | SDK helper that publishes from an outbox table with `sqlx` (after the stability track) |

### 5.20 Scaling and placement

Scaling out is adding nodes; scaling up is giving a node more cores or disk. Both work without a manual reassignment step, and nothing in this section needs a separate service or a license.

**Two levels of placement**
- **Across nodes:** the controller (5.7) decides which nodes hold the replicas of each partition. That decision is in the metadata log.
- **Inside a node:** each node decides which of its shards serves each replica it holds, and reports the result with its heartbeat; metadata responses carry it so shard-aware clients still connect straight to the right core (5.2). Core assignment stays out of the metadata log because the core count belongs to the machine, not to the cluster.
- A partition's segment files live in a per-partition directory, not a per-shard one, so moving a partition to another shard of the same node closes it on one core and opens it on the other. No data is copied.

**Shards per node**
- Default: `std::thread::available_parallelism()`, read once before any thread is pinned, minus the cores given to the control plane (2 by default). It respects cgroup CPU quotas and cpusets, so a container limited to 4 CPUs sizes itself to 4 CPUs, not to every core on the host. On machines with 4 cores or fewer, the control plane shares cores with the shards instead. `--shards` overrides the count.
- In Kubernetes, the chart requests whole CPUs with requests equal to limits (Guaranteed QoS), so the kubelet's static CPU manager gives the pod exclusive cores and the cpuset matches the shard count. Fractional CPUs work but are documented as the slow path.
- When the core count changes between restarts, replicas on shards that no longer exist move to the least-loaded remaining shards before the node reports ready, and new shards fill up through the intra-node balancer. The cluster never sees a difference.

**Capacity and placement rules**
- Each node advertises its capacity (shards, disk bytes, network bandwidth, measured by `deras tune` or set in config) and labels: `zone`, `rack`, and any custom ones such as `disk=nvme`.
- Placement compares load per unit of capacity, so a 32-core node carries about four times the partitions of an 8-core node without manual weights.
- Hard rules: the replicas of a partition go to different failure domains (zone first, then rack, then node). A stream can add rules: allowed zones, required labels, and a preferred zone for leaders. If no placement satisfies the rules, creating the stream fails with a message that names the missing label or zone; it never creates fewer replicas than asked.
- Soft goals, in priority order: keep every disk under its high watermark, even out load per capacity, even out leaders, then make as few moves as possible.

**The balancer**
- Runs continuously inside the controller, across nodes and across the cores of each node, with no external optimizer to deploy.
- Inputs are per-partition statistics over sliding windows: bytes in and out, requests per second, and disk use. A partition counts as hot only after staying hot for a set time, and the cluster counts as balanced within a tolerance band, so the balancer does not chase short spikes or move data back and forth.
- Leadership transfers come first because they are cheap; replica moves come second. A move adds the new replica as a Raft learner, lets it catch up from segment snapshots, promotes it, then removes the old replica (5.6).
- Moves are limited per node in bytes per second and in concurrent moves, and pause by themselves while client p99 latency or disk use is above its limit.
- `deras cluster balance plan` shows what the balancer would do before it does it, every move is a long-running operation that can be listed and cancelled (16.4), and the console shows moves in progress. The balancer can be paused cluster-wide or per stream.
- Disk safety: above the high watermark the balancer moves data away; above the hard watermark the node rejects new writes with a retryable error that names the full disk, instead of crashing or corrupting a segment.

**Adding, removing, and replacing nodes**
- **Add:** start the node with a join token. The balancer fills it gradually; `deras cluster status` shows progress.
- **Remove:** `deras node decommission <id>` moves every replica and leader off the node, hands over any controller seat, and reports when the node is safe to stop. A node is never removed while it still holds the only copy of anything.
- **Replace a dead node:** `deras node replace <dead-id> --with <new-node>` re-creates its replicas from the survivors, one partition at a time within the move limits.
- **Controller membership** changes at runtime. The controller keeps 3 voters, or 5 once the cluster has at least 5 nodes across at least 3 zones, spread across zones, and replaces a voter on a decommissioned or failed node without a restart. Operators can pin voters to dedicated nodes.

**Partitions that grow and shrink**
- Each partition owns a contiguous range of a 64-bit key-hash space (xxh3; the hash version is stored in the stream's metadata). A message with a key goes to the partition whose range holds the key's hash.
- **Split:** the partition is sealed at an offset and two children take half of its range each. **Merge:** two adjacent sealed partitions hand their combined range to one child. Each child records its parents.
- Order per key holds across a split or merge because the server enforces it: a consumer group or share group gets a child only after every parent is read to its end. Consumers do not have to implement this themselves.
- A stream can let Deras split and merge on its own, between a minimum and a maximum partition count, by throughput and size thresholds. It is off by default for streams with a fixed partition count.
- Streams served through the Kafka gateway (M6) keep Kafka's model, because Kafka clients pick the partition themselves: those streams can only add partitions, and adding them changes which partition a key maps to from that point on. The docs say this on the gateway page.
- Sizing: start with at least two partitions per shard expected in the cluster in a year, or enable automatic splits and start small.

**Diagnostics**
- `deras cluster status` shows per node: shards, capacity, load, leaders, disk, and the moves in progress. `deras doctor` flags skew, nodes near a watermark, partitions that cannot meet their placement rules, and controller voters sharing a zone.

## 6. Technology decisions

### 6.1 Core stack

| Area | Decision | Rejected alternatives and why |
|---|---|---|
| Language | Rust, edition 2024, stable toolchain | - |
| Data-plane runtime | `compio` (io_uring / IOCP), thread-per-core | tokio: work-stealing and readiness-based I/O cost tail latency at this level; glommio: Linux-only and less active; monoio: kept as fallback behind `deras-io` |
| Control-plane runtime | `tokio` | Needed for axum, Leptos SSR, OTLP exporters |
| Consensus | Own sans-I/O Multi-Raft (`deras-raft`) | openraft: well designed, but its current line is an alpha with an unstable API, it leaves multi-group hosting to the application, and its storage traits do not fit "log is the Raft log" plus coalesced multi-group heartbeats without forking |
| Storage | Own segment log, O_DIRECT, own caches | RocksDB (C++, write amplification); redb/sled (not a log; used where a KV store fits) |
| Small local KV (node identity, local checkpoints) | `redb` | sled (unmaintained trajectory) |
| HTTP | `axum` + `tower-http` | actix-web: fine, but axum composes better with tower middleware we already need |
| Web console | `leptos` (SSR + hydration) | Yew/Dioxus: less mature SSR story; a JS framework violates the pure-Rust goal |
| Serialization (native protocol) | Hand-written zero-copy codecs over `bytes` | protobuf/gRPC: allocation and copying on the hot path |
| Serialization (admin API) | `serde` + JSON | - |
| Compression | `lz4_flex` (default). Zstd through `ruzstd`: every node decodes Zstd, but producers encode it only when a stream opts in, because the pure-Rust encoder offers only its fastest and default levels and is slower than the C library | `zstd` C bindings (violates the pure-Rust rule) |
| Checksums | `crc32c` (hardware-accelerated) | - |
| Object storage | `object_store` | AWS SDK (heavy, vendor-specific) |
| WASM | `wasmtime` | wasmer (smaller ecosystem for component model) |
| CLI / TUI | `clap`, `ratatui` | - |
| Metrics / tracing | `metrics`-style per-shard recorders, `tracing`, `opentelemetry` | - |
| Benchmarks | `criterion` (micro), `deras-bench` with `hdrhistogram` (macro), OpenMessaging Benchmark (cross-system) | - |
| Testing | `deras-sim` (DST), `stateright` (protocol model checking), Kani (bounded proofs for codecs and `unsafe` code), `proptest`, `cargo-fuzz`, `loom`, Miri | turmoil and madsim: strong tools, but both simulate a tokio runtime, while the data plane runs on compio and the core is sans-I/O; turmoil is still used for control-plane integration tests |
| HTTP API description | OpenAPI 3.1 generated from the handlers (`utoipa`) | Hand-written specs drift from the code |
| Event API description | AsyncAPI 3 documents generated from streams and registered schemas | - |
| Release tooling | `dist` (formerly cargo-dist): binaries, shell and PowerShell installers, Homebrew formula, checksums; `cargo-binstall` metadata | Hand-rolled release scripts |
| Docs website | Astro with Starlight, Pagefind for search ([ADR 0013](docs/adr/0013-website-on-astro-and-starlight.md)) | mdBook (book layout only, no landing pages or versioning), Zola (no bundler or tests for interactive pages; used until December 2026) |
| Kubernetes operator | `kube-rs` | Go operator SDK (not Rust) |

### 6.2 Platform support

| Platform | Status |
|---|---|
| Linux x86_64 / aarch64, kernel 6.1+ | Production |
| Linux kernel 5.15 to 6.0 | Supported with reduced io_uring features |
| Containers without io_uring (default seccomp) | Supported; polling driver selected automatically, with a warning and a metric |
| macOS (aarch64), Windows | Development and testing only |

### 6.3 The pure-Rust rule

The default build contains no C/C++ code except the TLS crypto provider. `rustls` defaults to `aws-lc-rs` for performance and FIPS validation. A `pure-rust` feature switches to `rustls-graviola`, which offers the same algorithm set as the ring provider, written in Rust with assembly for hot paths. `rustls-rustcrypto` was rejected: its own README marks it experimental and not for production. CI runs `cargo deny` plus a check that fails if any crate in the default dependency graph has a `build.rs` invoking a C compiler, other than the approved crypto provider.

### 6.4 License

**Apache-2.0** for everything in this repository, including the console, gateways, tiered storage, and the operator. No open-core split.

---

## 7. Repository layout

```
deras/
├── Cargo.toml                     workspace, shared lints and profiles
├── AGENTS.md                      guidance for AI coding agents
├── PLAN.md                        this document
├── crates/
│   ├── deras-proto/               wire types, codecs, error codes, API versions (shared by all)
│   ├── deras-io/                  I/O and clock traits; compio driver; simulator driver
│   ├── deras-storage/             segments, indexes, caches, recovery, retention, compaction
│   ├── deras-raft/                sans-I/O Multi-Raft
│   ├── deras-core/                partitions, consumer groups, share groups, timers, dedup
│   ├── deras-meta/                controller state machine, metadata snapshots, balancer
│   ├── deras-auth/                authenticators, RBAC, quotas
│   ├── deras-tiered/              tiered storage and diskless streams
│   ├── deras-wasm/                WASM host for transforms and filters
│   ├── deras-schema/              schema registry
│   ├── deras-gateway-kafka/       Kafka protocol adapter
│   ├── deras-gateway-mqtt/        MQTT 5 adapter
│   ├── deras-gateway-http/        HTTP/SSE/WebSocket gateway
│   ├── deras-admin/               admin API (axum)
│   ├── deras-console/             Leptos web console
│   ├── deras-server/              node binary: shards, control plane, wiring, config
│   ├── deras/                     Rust SDK, published as the `deras` crate
│   ├── deras-conformance/         protocol conformance suite for every SDK
│   ├── deras-embedded/            in-process broker for tests and embedding
│   ├── deras-cli/                 `deras` CLI and `deras top` TUI
│   ├── deras-release/             the signed list of releases
│   ├── deras-sim/                 deterministic simulation harness and scenarios
│   └── deras-bench/               load generator, report builder
├── operator/                      Kubernetes operator (kube-rs) and CRDs
├── packaging/                     systemd unit, .deb and .rpm packages, container image
├── deploy/                        Helm chart, examples
├── bench/                         cross-system benchmark suite (see section 9)
├── models/                        stateright models of Raft, share groups, transactions
├── fuzz/                          cargo-fuzz targets (codecs, record batches, Kafka requests)
├── site/                          documentation website (Astro and Starlight): content, pages, generated reference
├── docs/                          project-internal docs: ADRs, design, security, threat model
└── xtask/                         build, release, bench orchestration, CI helpers
```

---

## 8. Performance engineering

### 8.1 Targets

These are the bar for the stability track, measured with the methodology in section 9. They are targets until published results replace them.

| Metric | Target |
|---|---|
| Single node, 1 KiB messages, fsync per batch | Saturate the NVMe write bandwidth with at most 8 cores |
| 3 nodes, RF=3, `acks=quorum`, 1 KiB, at 50% of peak throughput | p99 produce-to-ack ≤ 5 ms, p99.9 ≤ 10 ms (same zone) |
| End-to-end latency (produce to consume), same conditions | p99 ≤ 8 ms |
| Small messages (100 B), single node | ≥ 5 million messages/s ingested |
| Share group, 1 KiB, ack per message, 64 consumers | ≥ 500,000 acked messages/s on 3 nodes |
| Partitions per node | ≥ 20,000 with stable heartbeat overhead |
| Leader failover | New leader serving within 2 s of failure detection |
| Restart with 1 TiB on disk | Serving within 10 s |
| Idle memory | ≤ 100 MiB RSS for a single node with defaults |

### 8.2 Techniques

- Pre-registered, aligned buffer pools per shard; no allocation on the produce or fetch hot path.
- Batch everything: network reads, appends, fsyncs, Raft messages, acks.
- Zero-copy from disk/cache to socket for fetches.
- Per-shard metrics with no atomics shared across cores.
- Adaptive batching that trades a bounded amount of latency for throughput only under load.
- CPU and I/O schedulers per shard with priority classes: foreground produce/fetch > replication > share-state > background (compaction, tiering, scrubbing).
- Continuous profiling builds (`perf`, `samply`) and flame graphs attached to performance PRs.

---

## 9. Benchmarks against popular brokers

Benchmarks are a product feature. They live in `bench/`, run from one command, and every published number links to the exact commit, configs, hardware, and raw histograms.

### 9.1 Systems compared

| System | Configuration family |
|---|---|
| **Apache Kafka** (KRaft mode) | Vendor-recommended production settings; tested with and without forced fsync |
| **Redpanda** | Vendor defaults for production; tuned with `rpk` |
| **Apache Pulsar** | Brokers + BookKeeper, vendor-recommended settings |
| **RabbitMQ** | Quorum queues for queue workloads, Streams for streaming workloads |
| **NATS JetStream** | File storage, R3 for replicated runs |
| **Apache RocketMQ** | Vendor defaults, with `SYNC_FLUSH` and `ASYNC_FLUSH` |
| **Redis** | Streams with the append-only file; Pub/Sub apart, because it keeps nothing |
| **Apache Iggy** | Latest release, recommended settings (thread-per-core on compio since 0.6, the closest architectural peer). Streams only: it has no acknowledgement for a single message |
| **Kafka share groups** | For queue workloads, compared against Deras share groups, using the first release where share groups are production-ready (early access in 4.0, preview in 4.1) |

The comparison grows with the product. Streaming on one node comes first, in M2, with `cargo xtask compare` on one machine: it shows how the engines compare without replicas, and says so. Work queues follow at the end of M2, with `cargo xtask compare run --queues`, and three nodes with three copies, on the reference hardware of 9.5, in M4. Before 0.0.2, both gain what every second of a run looked like, and small versions of W2, W8 and W11 on one node: rising rates, a backlog that fits into memory, and a server that is killed under load. A run that goes on until retention deletes, so that writing, reading and deleting meet, comes in M5 with W8 at full size.

Exact versions are pinned in `bench/src/` per run and always use the latest stable release at the time of the run. Vendors are invited to review configs before publication, and results are re-run when they propose fixes.

### 9.2 Fairness rules

1. Identical hardware, OS, kernel, and network for every system. Clients run on separate machines.
2. **Durability parity**: every comparison is run in two tiers and labeled.
   - *Durable*: every system fsyncs before acknowledging (Kafka `flush.messages=1` equivalent, etc.).
   - *Replicated, async flush*: acknowledged after replication to a majority, fsync on each system's default schedule.
3. Same replication factor, message size, batch limits, compression (off by default, on in a dedicated run), partition count, and client concurrency.
4. **Open-loop load generation** at fixed rates with correction for coordinated omission; closed-loop "max throughput" runs are reported separately and labeled as such.
5. Warm-up of 5 minutes, then a 30-minute steady-state measurement window; three repetitions, median reported with min/max.
6. All configs, scripts, and raw HdrHistogram logs are published with the results.

### 9.3 Workloads

| ID | Workload | What it shows |
|---|---|---|
| W1 | Max throughput: 1 KiB messages, 100 partitions, 16 producers, 16 consumers | Ceiling per cluster |
| W2 | Latency at fixed rates: 50 MB/s, 200 MB/s, 500 MB/s, 1 GB/s | Tail latency vs load curve |
| W3 | Small messages: 100 B at maximum message rate | Per-message overhead |
| W4 | Large messages: 1 MiB | Bandwidth and memory behavior |
| W5 | Fan-out: 1 stream, 16 independent subscriptions | Read amplification handling |
| W6 | Work queue: share group / quorum queue / JetStream work-queue, 64 consumers, 1 ms simulated processing, per-message ack | Queue throughput, ack latency, redelivery accuracy |
| W7 | Delayed messages: 1 M messages scheduled across 1 hour | Timer scalability (systems without native delay are marked N/A) |
| W8 | Catch-up read: consumers replay 1 TiB backlog while producers run at 200 MB/s | Cache isolation and producer latency under heavy reads |
| W9 | Many partitions: 10,000 and 50,000 partitions at low rate each | Metadata and replication overhead |
| W10 | Failure: kill the leader node during W2 at 200 MB/s | Unavailability window, latency spike, data loss check |
| W11 | Restart recovery with 1 TiB per node | Time to serve |
| W12 | Kafka compatibility: Kafka Java client against Deras vs Kafka | Gateway overhead |
| W13 | Cost: throughput per dollar on the cloud setup, including tiered and diskless modes | Total cost of ownership |
| W14 | RabbitMQ compatibility: work queue, fan-out to 10 queues, and request/reply over AMQP 0-9-1, against RabbitMQ quorum queues and the native protocol | Gateway overhead |

### 9.4 Metrics reported

Throughput (MB/s and msg/s), latency p50/p90/p99/p99.9/p99.99/max for publish-to-ack and end-to-end, CPU per node, memory RSS, disk write bytes vs logical bytes (write amplification), network bytes including replication, errors and redeliveries, and cost per GB ingested.

### 9.5 Environments

- **Cloud reference**: 3 broker nodes with local NVMe (AWS `i4i.4xlarge` class, 16 vCPU, 128 GiB, 25 Gbps) in one availability zone, plus a three-zone variant; 4 client nodes (compute-optimized, 25 Gbps+). Provisioned by `cargo xtask bench provision` with infrastructure definitions in `bench/infra/`.
- **Bare metal reference**: one documented machine for single-node runs, to remove cloud noise.
- **Laptop profile**: a small, quick configuration so contributors can sanity-check locally (results never published as comparisons, except the single-node one of 9.1, which says what machine it was).

### 9.6 Harness

- **`deras-bench`** (Rust): open-loop generator with HdrHistogram, coordinated-omission correction, and per-second time series; speaks the native protocol, Kafka protocol, HTTP, and MQTT so it can drive multiple systems on equal terms.
- **OpenMessaging Benchmark (OMB)** as the neutral, industry-standard arbiter for cross-system runs, since it already has drivers for Kafka, Redpanda, Pulsar, RabbitMQ, and NATS. Deras ships an OMB driver in `bench/omb-driver/`. That driver is Java because OMB is Java; it is the only non-Rust code in the repository, lives outside the product, and is never shipped.
- Results are rendered to an HTML report and a JSON summary, published to the docs site, and importable into the console's benchmark viewer.

### 9.7 Continuous performance

- Instruction-count benchmarks (Gungraun, formerly iai-callgrind) for codecs, index lookups, the Raft step function, and the share-group dispatcher run on every PR. Instruction counts are stable on shared CI runners, where wall-clock variance can exceed 30%; a regression beyond 2% fails the check.
- Wall-clock micro-benchmarks (`criterion`) run on a dedicated bare-metal runner for merges to `main`; a regression beyond 5% opens an issue automatically.
- Every optimization PR includes before and after numbers and a flame graph; no optimization without a profile that shows the cost.
- Nightly macro runs of W1, W2, W6, and W10 on the single-node bare-metal profile, with trend graphs.
- Full cross-system runs before every minor release.

---

## 10. Correctness and testing

### 10.1 Layers

| Layer | Tooling | Scope |
|---|---|---|
| Unit | `cargo test`, `cargo nextest` | Every crate |
| Property | `proptest` | Codecs round-trip, log invariants, share-group state transitions |
| Model checking | `stateright` | Raft, share-group protocol, transactions, consumer group rebalancing, diskless commit |
| Deterministic simulation | `deras-sim` | Whole clusters of real state machines under injected faults, thousands of seeds per CI run, millions nightly |
| Concurrency | `loom` | Cross-shard rings, buffer pools, any shared-memory primitive |
| Undefined behavior | Miri | All `unsafe` code paths |
| Fuzzing | `cargo-fuzz` | Native protocol, Kafka requests, AMQP frames, MQTT packets, record batches, config parsing; continuous on OSS-Fuzz once public |
| Crash consistency | Real processes, `SIGKILL` at random points, LazyFS for power loss, fault-injecting block device | No acknowledged data lost, no corruption |
| Storage faults | Simulator disk faults: bit flips, torn, misdirected, and lost writes, fsync failure, full disk | Protocol-aware recovery repairs from peers; nothing committed is truncated or deleted |
| Security | Authorization matrix test, unauthenticated-endpoint inventory, OWASP ZAP scan of the console, SSRF egress tests | Every endpoint enforces RBAC; console passes the scan |
| Linearizability | Jepsen-style suite (Rust test driver + `porcupine`-style checker in Rust) | Produce/consume, share-group acks, transactions, under partitions and clock skew |
| Compatibility | Kafka client test matrix (Java, librdkafka, franz-go, kafka-python), AMQP 0-9-1 client suites and frameworks (Spring AMQP, Celery, MassTransit, NServiceBus, Symfony), random programs compared with RabbitMQ, MQTT conformance suite | Gateways |
| Upgrade | Rolling upgrade from N-1 under load; mixed-version clusters in `deras-sim`; downgrade before feature finalization (16.5) | Every release |
| Mutation | `cargo-mutants` | Changed code in `deras-storage`, `deras-raft`, `deras-core`, `deras-proto` on every PR; full run weekly. A surviving mutant is a missing test |
| API compatibility | `cargo-semver-checks`, generated OpenAPI diff, protocol spec diff | Published crates, HTTP API, native protocol |
| Snapshot | `insta` | CLI output, error messages, generated specs and config reference |
| Accessibility | axe checks in browser tests, keyboard-only test paths | Web console (WCAG 2.2 AA) |

### 10.2 Invariants (non-negotiable)

1. A write acknowledged with `acks=quorum` survives any minority of node failures.
2. Within a partition, offsets are dense, monotonic, and identical on every replica up to the commit index.
3. Consumers never observe data above the commit index.
4. A share-group message is never acked twice, never lost, and is delivered at most `max_deliveries` times before being dead-lettered.
5. FIFO message groups never have two in-flight messages for the same `group_id` in the same share group.
6. An fsync failure is fatal for the affected partition replica (it steps down and resyncs); it is never retried silently.
7. Local corruption never causes truncation of committed entries or deletion of data.
8. A replica that may have lost acknowledged data never votes until it has caught up.
9. No message is dropped without an explicit, logged, and counted reason (TTL expiry, retention, `drop-oldest` overflow on a stream configured for it, or deletion by an authorized user).

---

## 11. Roadmap

Each milestone has exit criteria. A milestone is not done until its criteria pass in CI and its docs are written.

Releases follow milestones. M0 builds tooling only and is not released. M1 and M2 ship together as `0.0.2`, and from then on each finished milestone ships as the next `0.0.x` release, so every release has a clear theme. Fixes for security or data-loss bugs ship in between as their own `0.0.x` release. The stability track ends with `0.1.0`, the first release that promises compatibility (12.1, 12.2). This plan has no 1.x version.

| Milestone | Release | Scope | Exit criteria |
|---|---|---|---|
| **M0 Foundations** | - | Workspace, CI (fmt, clippy, tests, deny, pure-Rust check), `deras-io` traits, simulator skeleton, ADR process, docs skeleton | CI green; simulator runs a toy state machine deterministically from a seed |
| **M1 Single node** | `0.0.2`, with M2 | Storage engine, native protocol over TCP, streams and partitions, produce/fetch, idempotent producer, retention, Rust SDK, CLI, `deras-bench`, `deras dev`, embedded mode, installers via `dist`, `.deb` and `.rpm` packages, hardened systemd unit, `deras tune`, container image, subjects and subject filters, durability items 1, 3, 5, 6 from 5.18 | Property and crash tests pass; W1/W2/W3 single-node numbers recorded |
| **M2 Queues and groups** | `0.0.2` | Share groups (ack/nack/release/reject, locks, DLQ, backoff, delay, TTL, pause), subscription modes, overflow policies, delivery limits, per-subject limits, conditional publish, consumer groups with server-side incremental assignment | Share-group model checked; W6/W7 recorded; all queue invariants hold in simulation |
| **M3 Console and operability** | next `0.0.x` | Admin API, HTTP gateway, SSE/WebSocket, Leptos console, `deras top`, metrics, tracing, diagnosis engine and MCP server (5.12), priority lanes, FIFO groups, dedup, DLQ tooling, header filters, OpenAPI and AsyncAPI generation, CloudEvents, signed webhooks, routing rules, scheduled publish to streams, seek and snapshots, deferral, declarative `deras apply`, observability pack, console sign-in with local accounts | Console covers section 4.6 M3 items; Prometheus dashboards and alerts shipped; the diagnosis names every planted fault, and no destructive operation runs on a locked node without a person's approval (5.12) |
| **M4 Cluster** | next `0.0.x` | Multi-Raft replication, controller group with runtime membership changes, two-level placement and placement rules, balancer across nodes and cores, partition moves, forwarding for clients that cannot follow a redirect, partition split and merge, node decommission and replace, log compaction, follower fetching, join tokens, peer discovery, graceful drain, compose file and Helm chart, KV store, durability items 2, 4 from 5.18, LazyFS and Jepsen-style suites | Simulation and model checks pass; Jepsen-style suite passes; W10 recorded |
| **M5 Hardening and security** | next `0.0.x` | TLS/mTLS, authn/authz, console single sign-on (OpenID Connect, Google Workspace and Microsoft Entra ID presets), namespaces, quotas, QUIC, performance pass against section 8.1 targets, first **public benchmark report** (W1 to W11), native protocol specification and `deras-conformance` suite, end-to-end encryption, threat model, OpenSSF Scorecard, SLSA Level 3 releases | Targets met or gaps documented; security review done |
| **M6 Compatibility** | two `0.0.x` releases | First: Kafka gateway (produce, fetch, groups, admin, share groups). Second: AMQP 0-9-1 gateway for RabbitMQ clients (exchanges, bindings, confirms, prefetch, dead-letter exchanges, time to live, reply-to), `deras migrate rabbitmq` | Kafka client matrix passes; W12 recorded. RabbitMQ client suites and framework applications pass with every exception listed; no undocumented difference from RabbitMQ in random comparison; no confirmed message lost while moving; W14 recorded |
| **M7 Enterprise-grade** | next `0.0.x` | Transactions, encryption at rest, audit log, rolling upgrades with feature levels and finalization (section 18), passkeys, SAML, SCIM | Transaction model checked; N-1 upgrade test passes |
| **M8 Cloud-native storage** | next `0.0.x` | Tiered storage, diskless streams, read replicas, MQTT 5 | W13 recorded; object-store fault tests pass |
| **M9 Platform** | next `0.0.x` | WASM transforms, filters, and connectors, schema registry, Kubernetes operator | Operator manages create/scale/upgrade in CI on kind |
| **Stability track** | release candidates, then `0.1.0` | Stability guarantees (section 12), frozen native protocol v1, a stable Rust SDK API, full docs, second public benchmark report | External Jepsen-style review and external security audit, both published; no open critical bugs |

After the stability track: the `deras-sdk` repository with SDKs for other languages (see 5.17), then geo-replication, AMQP 1.0, serverless/scale-to-zero mode, SQL over streams.

---

## 12. Compatibility, releases, and supply chain

### 12.1 Versioning

Deras follows Semantic Versioning 2.0.0 and Cargo's reading of it. The version says how much users can rely on: `0.0.x` while formats and APIs are still being shaped, `0.1.x` once Deras promises compatibility. This plan has no 1.x version.

- **`0.0.1` reserved the names.** It holds only the shared types, so the crate names are taken. M0 is not released.
- **One release per milestone, after M1.** Each finished milestone ships as the next `0.0.x`: M2 as `0.0.2`, with M1 in it, then `0.0.3` and onward. Work in progress is never released mid-milestone, so each release is a usable whole with one set of release notes. The patch number has no limit. M6 is the one exception: its two gateways each ship as a release of their own when they are finished.
- **Fix releases in between.** A security or data-loss fix ships as soon as it is ready, as the next `0.0.x`, without waiting for the milestone. It contains the fix and nothing else that is unreleased.
- **The 0.0 line may break, but never silently.** Cargo treats each `0.0.x` as incompatible with the others, so SDK users move to a new release deliberately rather than through `cargo update`. While formats are still being shaped, a `0.0.x` release may change the native protocol, HTTP API, on-disk format, config, or public Rust API. Every such change is a `BREAKING CHANGE` commit with upgrade notes in the release, and a node refuses data or peers it cannot read instead of misreading them. Breaks are kept rare and batched into milestone releases, never into fix releases.
- **`0.1.0` is the first compatibility promise.** It ships at the end of the stability track, when the criteria in 12.2 hold. From then on, every `0.1.x` release is compatible (12.3), and Cargo lets users take each one with `cargo update`. An unavoidable break needs an ADR and starts the next line, `0.2.0`, with upgrade notes and an upgrade path (18.1).
- **Pre-releases for risky changes.** A release that changes storage, replication, or the protocol is first published as a pre-release of its own version (for example `0.0.8-rc.1`) on the `preview` channel (18.1). `0.1.0` is preceded by release candidates (`0.1.0-rc.N`).
- **No 1.x in this plan.** The plan ends on the `0.1` line.
- **Feature maturity labels.** Each feature is marked `experimental`, `beta`, or `stable` in the docs, `deras --help`, and the console. Experimental features are off unless enabled in config, can change between releases (behind their flag, so default behavior stays compatible), and are never used by default settings. Until `0.1.0`, the README, docs, and every release note say that Deras is in development and not yet recommended for production data.

### 12.2 Criteria for 0.1.0

`0.1.0` means "safe to trust with production data, and stable to build on". It ships only when all of these hold, checked and published in a stability report:

1. Every item in the stability track row of section 11 is done, including the external Jepsen-style review and the external security audit, published with their findings and fixes.
2. The native protocol, HTTP API, on-disk format, and config format have had no breaking change for at least six months of releases.
3. No data-loss, corruption, or critical security bug has been found in the latest release line for at least six months, while the full nightly simulation, fuzzing, and fault suites kept running.
4. Release candidates have been public for at least two months, and every issue reported against them is fixed or explicitly deferred.
5. At least three independent teams outside the project have run Deras with real workloads and their reported issues are resolved.
6. Upgrades from the last `0.0.x` release and rollback before finalization pass under load (section 18).
7. Every feature marked `stable` has complete docs, and nothing `experimental` is enabled by default.

Until then, releases continue on the `0.0` line. If a criterion slips, the project ships more `0.0.x` releases instead of lowering the bar.

### 12.3 Compatibility, releases, and supply chain

- **Compatibility from 0.1.** No breaking changes to the native protocol, HTTP API, on-disk format, config, or public Rust API within a release line from `0.1.x` on. Before that, breaks follow the rules in 12.1.
- **On-disk format** carries a version per segment and per state file; upgrades read N-1 formats, and downgrades within a minor version are supported until a new format is explicitly enabled.
- **Protocol versioning** per API with negotiation; servers support at least the two previous minor versions of every API.
- **MSRV**: latest stable minus two releases, bumped only in minor versions.
- **Supply chain**: `cargo deny` (licenses, advisories, bans, sources), `cargo audit` in CI, SBOM (CycloneDX) per release, signed artifacts and container images (Sigstore), reproducible release builds via `xtask`.
- **Release artifacts**: Linux x86_64/aarch64 and macOS aarch64 binaries, installers and Homebrew formula (built by `dist`), multi-arch container images (distroless), Helm chart, crates on crates.io (server tools and the `deras` SDK). Packages for other languages are released from `deras-sdk`.
- **Merging and releasing are separate** (`.github/workflows/`):
  - `ci.yml` runs on every pull request and on `main`: format, clippy, tests on Linux x86_64, Linux aarch64, and macOS, docs, MSRV, feature combinations, cargo-deny, unused dependencies, SemVer checks, spelling, REUSE, and a zizmor audit of the workflows. One aggregate check, `CI result`, is what branch rules require.
  - `pull-request.yml` checks that the title is a Conventional Commit and labels the pull request by area (changed paths), kind (title type), size (lines changed), and `breaking-change` (a `!` in the title).
  - Pull requests land with a merge commit (`Merge pull request #N from …`), so `main` records which pull request brought each change; the Conventional Commits underneath land unchanged and feed the changelog, which skips the merge commits themselves.
  - A merge to `main` deploys nothing to users. A maintainer starts `release-plz.yml` by hand when a milestone is complete or a fix release is due (12.1); it opens one release pull request (`chore: release vX.Y.Z`) with the next version and a changelog generated from Conventional Commits. On the `0.0` line the next version is always the next patch, even after a breaking change; the maintainer checks the number before merging.
  - Merging the release pull request is the decision to release. The release job, in the `release` environment, publishes the crates, creates the `vX.Y.Z` tag and a draft GitHub Release with that changelog, and starts `release-binaries.yml` on the tag. That workflow has `dist` build the archives, installers, and Homebrew formula (`release-build.yml`), installs each of them, signs and attests every file, attaches them to the draft, publishes it, adds the release to the signed release list (`release-manifest.yml`), and updates the Homebrew tap. Container images are built in the same workflow. No manual steps, and no tag is ever created by hand.
  - `release-binaries.yml`, started by hand on a branch, is the dry run: the same build, installs, signatures, and attestations, verified, with the files kept as workflow artifacts for seven days and nothing published. `ci.yml` runs `release-build.yml` on every pull request that touches the release configuration.
  - The documentation website deploys from `main` through Cloudflare Workers Builds (section 17), because docs should follow the code; versioned docs pages are cut from release tags.
- **Publishing to crates.io** uses trusted publishing (OIDC from the `release` environment, short-lived tokens), configured for `deras` and `deras-proto` against `release-plz.yml`. No long-lived registry token exists anywhere.
- **API breakage** is caught before release: `cargo-semver-checks` on every published crate, a diff of the generated OpenAPI document, and a diff of the native protocol specification.
- **Cluster feature versions** separate upgrading binaries from enabling new formats, so rolling upgrades and downgrades are safe (16.5).
- **Support window**: on the `0.0` line only the latest release is supported. From `0.1`, the latest release of the current line gets bug fixes, and when a new line starts, the previous one gets security and data-loss fixes for six more months. Each release states its support end date.

---

## 13. Open source project

- **License**: Apache-2.0, with a DCO sign-off on contributions. Every file carries SPDX headers (`SPDX-License-Identifier`, `SPDX-FileCopyrightText`) following the REUSE specification, checked by `reuse lint` in CI.
- **Repository files** (added before going public): `README.md`, `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md` (Contributor Covenant), `SECURITY.md` (private disclosure process), `GOVERNANCE.md`, issue and PR templates.
- **Design process**: significant changes start as an ADR in `docs/adr/` (context, decision, alternatives, consequences).
- **Documentation**: a versioned documentation website with getting started, how it works, guides, generated reference, internals, and benchmark reports (section 17).
- **Community**: GitHub Discussions; "good first issue" labels; public roadmap board mirroring section 11.
- **Going public**: the repository stays private until M1 is complete and the README, contributor docs, and first benchmark numbers exist.

---

## 14. Risks and mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| Building our own Raft introduces subtle bugs | Data loss | Sans-I/O design, stateright models, DST with millions of seeds, Jepsen-style tests, external review during the stability track |
| `compio` is younger than tokio | Runtime bugs, missing features | `deras-io` abstraction, upstream contributions, monoio fallback path tested in CI |
| io_uring blocked by default container seccomp profiles and some kernels | Slower path, or confusion about performance | Fusion driver falls back automatically; driver choice is logged, exported, and shown in the console; shipped seccomp profile enables io_uring |
| A thread-per-core runtime losing its maintainers (it has happened to one of the three candidates) | Stuck on an unmaintained dependency | `deras-io` abstraction, CI job against a second runtime, budget for upstream contributions |
| OpenTelemetry messaging conventions still changing | Broken dashboards after upgrades | Pin a convention version per release, support dual emission during transitions |
| Scope is large | Slow progress, half-finished features | Milestones with hard exit criteria; features outside the current milestone are not started |
| Benchmark credibility | Reputation | Fairness rules in 9.2, published configs, vendor review, OMB as neutral harness |
| Kafka protocol surface is huge | Compatibility gaps | Prioritize by client matrix; document supported APIs and versions explicitly |
| People expect the AMQP gateway to be RabbitMQ in every detail | Lost trust after a surprise in production | A published list of what differs, errors that name what is refused, `deras migrate rabbitmq check` before anything moves, nightly comparison with RabbitMQ |
| The balancer moves data too eagerly or in circles | Latency spikes and wasted network during rebalances | Hot only after a sustained window, a tolerance band, leadership moves before data moves, per-node move limits, automatic pause on latency or disk pressure, and plans shown before they run (5.20) |
| Pure-Rust compression and crypto maturity | Performance or security gaps | LZ4 default; aws-lc-rs default for TLS with pure-Rust feature; revisit per release |

---

## 15. Non-goals

- A stream processing engine (joins, windows, SQL) inside the broker. WASM transforms cover per-record logic; heavier processing belongs in external engines.
- Being RabbitMQ beyond its clients. The AMQP 0-9-1 gateway covers what applications and frameworks use. AMQP transactions, RabbitMQ's stream protocol, its plugins, and its management console and CLI are out.
- Running without durability as a default.
- Supporting kernels older than 5.15 for production.
- A hosted service run by the project. The project ships software that people run themselves; nothing in Deras needs a service the project operates.

---

## 16. Engineering practices

How Deras is built matters as much as what it does. The practices below apply from M0 and are enforced by CI where a tool can check them. `AGENTS.md` carries the subset every change must follow.

### 16.1 Code style for a system that stores data

Deras follows the spirit of TigerBeetle's TigerStyle, adapted to Rust:

- **Assertions in production.** Storage, Raft, share-group, and metadata code assert preconditions, postconditions, and invariants with `assert!`, not only `debug_assert!`. Aim for at least two assertions per non-trivial function in those crates. Assert in pairs where data crosses a boundary: check a batch before it is written and again after it is read.
- **Assert the negative space.** Assert what must not happen (an offset going backwards, a term decreasing, a lock held by two consumers), not only what should.
- **Bounds on everything.** Every loop over external input, every retry, and every queue has an explicit upper bound. No unbounded recursion.
- **Allocate at startup.** Data-plane buffers, rings, and pools are sized from config when a shard starts. The hot path does not allocate (architecture rule 4).
- **Types carry meaning.** Newtypes for `Offset`, `Term`, `PartitionId`, `ShardId`, `NamespaceId`, and every unit (`Bytes`, `Millis`). Units appear in names when a newtype is not used (`timeout_ms`, `max_bytes`). Typestate for lifecycles where it removes a class of bugs (a segment that is open, sealed, or uploaded).
- **Exhaustive matching.** No wildcard arms on enums the crate owns, so adding a variant forces every handler to decide. Public enums and structs are `#[non_exhaustive]`.
- **Small, explicit functions.** A soft limit of about 70 lines per function, explicit control flow, no hidden I/O in constructors or `Drop`.
- **No warnings, no dead code.** Code that is not used is deleted, not commented out.

### 16.2 Crash-only design and panic policy

Deras is crash-only software: the process has no special shutdown state it relies on for correctness.

- **One startup path.** Every start runs recovery: validate the tail of each segment, reload Raft state, rejoin the cluster. A clean shutdown is an optimization that makes the next recovery faster; a `SIGKILL` at any instant must be safe, and the crash tests in 10.1 prove it on every CI run.
- **Graceful drain.** `SIGTERM` transfers leadership, finishes in-flight requests up to a deadline, flushes, and exits. If the deadline passes, the process exits anyway; correctness does not depend on the drain finishing.
- **`panic = "abort"` in the server binary.** A panic in a shard means an invariant is broken. Unwinding would leave that shard's state half-updated while other code keeps running, so the process aborts and recovers from disk and peers instead. `catch_unwind` is not used for control flow anywhere.
- **Crash records.** A panic hook writes a structured record (version, shard, partition, thread, backtrace) to stderr and to a crash file before aborting. The next start emits it as an event and a metric, and `deras doctor` and debug bundles include it.
- **Libraries never abort their host.** The `deras` SDK and `deras-embedded` do not set a panic strategy and never panic on input from the network; every server response is fuzzed against the SDK decoders.
- **Supervision.** The systemd unit, container image, and operator restart a crashed node with backoff, and a node that crashes repeatedly on the same partition fences that partition and reports it instead of crash-looping the whole node.

### 16.3 Errors, retries, deadlines, and overload

**Error model**
- Every error on the native protocol has a stable numeric code, defined once in `deras-proto`, and a class: `retryable`, `refresh_and_retry` (for example, not the leader), `throttled` (carries a retry-after), or `fatal`. SDK behavior is derived from the class, written into the protocol specification, and checked by `deras-conformance`.
- HTTP errors use RFC 9457 problem details (`application/problem+json`). The `type` URI links to the error's documentation page, and the body carries the same numeric code as the native protocol.
- Error messages say what happened, what the limit or expected value was, and what to do next. They never contain secrets or payload data.

**Retries in the SDK**
- Capped exponential backoff with full jitter on every retry loop.
- A retry budget per client (token bucket): retries spend tokens and successes refill them, so a client cannot multiply load during an outage. When the budget is empty, errors go to the caller.
- Only `retryable`, `refresh_and_retry`, and `throttled` errors are retried. Writes are retried only when they are idempotent: idempotent producer sequence numbers on the native protocol, request IDs on the HTTP API.
- Retries happen at one layer only. The SDK retries; code above it should not add another retry loop, and the docs say so.

**Deadlines**
- Every request carries a deadline. It propagates across shards, into replication, and into outbound calls (webhooks, object storage). Work whose deadline has passed is dropped, not finished.
- Every network operation has a timeout; there is no unbounded wait anywhere in the code base.

**Overload**
- Admission control per shard: limits on in-flight requests and bytes, checked before any work is done. Rejected requests get `throttled` with a retry-after hint.
- Priority when shedding: Raft heartbeats and votes are never shed; then replication, acknowledgements, produce, fetch, and admin, in that order.
- The HTTP API returns `Retry-After` and follows the IETF RateLimit header fields draft; Deras moves to the RFC when it is published.

### 16.4 API design

**HTTP admin API and gateway** (resource-oriented, following selected Google API Improvement Proposals)
- Every list endpoint paginates from the first release, with opaque page tokens and a maximum page size (AIP-158). Adding pagination later would be a breaking change.
- Long-running work (partition moves, rebalances, snapshots, upgrades, redrives) returns an operation resource that can be polled, listed, and cancelled (AIP-151).
- Mutating calls accept a request ID so that retries are idempotent (AIP-155). Config updates use ETags for optimistic concurrency.
- Versioned paths (`/v1`). Within a version, changes are additive only. Deprecated fields and endpoints are marked in OpenAPI and announced with the `Deprecation` and `Sunset` response headers at least one minor release before removal.

**Native protocol**
- Versioned per API, with feature negotiation at connect time (section 12). Unknown fields are skipped, not rejected, so newer clients work with older servers within a major version.

**Rust crates**
- Follow the Rust API Guidelines. Public types implement the common traits (`Debug`, `Clone` where cheap, `Send`, `Sync`), constructors with many options use builders, and errors are typed enums.
- `cargo-semver-checks` runs on every PR that touches a published crate. On the `0.0` line a breaking change needs a `BREAKING CHANGE` commit and upgrade notes; from `0.1`, it needs a new release line (12.1) and an ADR as well.

### 16.5 Upgrades and feature gates

Upgrading the binary and enabling new behavior are separate steps, as in KRaft's `metadata.version` and CockroachDB's version gates:

- Each binary supports a range of **cluster feature levels**. A cluster runs at one level, stored in the metadata log.
- Features that change on-disk formats, replication messages, or metadata records are gated on a feature level. Until it is enabled, a new binary writes only formats the old binary can read.
- Operators enable a level with `deras cluster finalize` (or automatically after a configurable soak period once every node runs a supporting binary). Before finalization, downgrading the binary is always safe.
- After finalization, each feature documents whether it can be rolled back. Features that can be rolled back support lowering the level; the others say so clearly in the release notes and in the CLI prompt.
- `deras-sim` runs mixed-version clusters, and the upgrade test in 10.1 covers upgrade, downgrade before finalization, and finalization under load.

### 16.6 Rust toolchain, lints, and CI

**Toolchain and lints**
- `rust-toolchain.toml` pins a stable release. `rust-version` in every crate states the MSRV, and a CI job checks it with `cargo hack --rust-version`.
- Workspace lints in the root `Cargo.toml`, inherited by every crate through `[lints] workspace = true` (an `xtask` check fails if a crate does not inherit them):
  - `rust`: `unsafe_code = "forbid"`, relaxed to `deny` with module-level allows only in the crates that hold the listed `unsafe` modules (5.10), `missing_docs` for library crates, `unreachable_pub`, `unused_must_use = "deny"`.
  - `clippy`: `pedantic` as warnings with a short, documented allow list; restriction lints `unwrap_used`, `expect_used`, `panic`, `todo`, `dbg_macro`, `print_stdout`, and `print_stderr` outside tests and binaries; `indexing_slicing` and `cast_possible_truncation` as errors in codec and storage crates, where a wrong index or cast corrupts data.
- `rustfmt.toml`, `clippy.toml`, and `deny.toml` are committed. `taplo` formats TOML and `typos` checks spelling.

**CI jobs on every PR** (all required; the PR suite should finish in under 15 minutes)
- `fmt`, `clippy -D warnings`, `cargo doc -D warnings` (catches broken intra-doc links), and doc tests.
- `cargo nextest` on both I/O drivers, plus the deterministic simulation with a fixed seed budget.
- `cargo hack --feature-powerset` (bounded depth) for crates with features, so every feature combination builds.
- Unused dependencies (`cargo-machete`), `cargo deny`, the pure-Rust check, MSRV, and Miri on the `unsafe` modules.
- `cargo-semver-checks`, `cargo-mutants` on changed code, instruction-count benchmarks, and a 60-second smoke run of each fuzz target.
- Coverage with `cargo-llvm-cov` is reported, but there is no coverage threshold; surviving mutants are the stronger signal.

**Nightly**: millions of simulation seeds, long fuzzing, full mutation runs, crash and LazyFS suites, the Jepsen-style suite, and wall-clock benchmarks.

**Flaky tests are bugs.** A flaky test gets an issue and an owner the day it is seen. It may be quarantined for at most 14 days, then it is fixed or deleted. Because the core is deterministic, most flakes reproduce from a seed.

**Merging.** A pull request merges only when `CI result` passes on a branch that is up to date with `main`, which keeps `main` green. Changes to `deras-raft`, `deras-storage`, `deras-core`, `deras-auth`, on-disk formats, the native protocol, and release workflows need two approvals from their `CODEOWNERS`.

### 16.7 CI and supply-chain security

- **GitHub Actions hardening.** Every action is pinned to a full commit SHA, because tags are mutable and have been rewritten in real supply-chain attacks. Workflows default to `permissions: {}` and grant the minimum per job. `pull_request_target` only for metadata jobs that never check out or run pull request code (title check and labels), no secrets in jobs that run fork code, and `persist-credentials: false` on checkout. `zizmor` audits every workflow in CI, and release jobs run with an egress-restricting runner hardener.
- **Code scanning.** CodeQL for Rust and for GitHub Actions workflows, dependency review on every PR, and secret scanning with push protection.
- **Release identity.** Releases are built only from protected tags in a protected environment. crates.io publishing uses trusted publishing; binaries and images are signed and carry SLSA Build Level 3 provenance (5.10).
- **Standards.** The secure development process is mapped to NIST SSDF 1.1 (SP 800-218) in `docs/security/ssdf.md`. The admin API and console are verified against OWASP ASVS 5.0 Level 2 during the stability track. The project earns the OpenSSF Best Practices passing badge before going public and the silver badge by the end of the stability track, and every failing OpenSSF Scorecard check has a fix or a written justification.
- **EU Cyber Resilience Act readiness.** Deras is free and open source software; companies that ship it in commercial products carry manufacturer obligations, including reporting actively exploited vulnerabilities (in force since 11 September 2026). Deras supports them with an SBOM per release, a published vulnerability handling policy, advisories and CVEs through GitHub Security Advisories, a `security.txt`, and stated support periods per release line.

### 16.8 Documentation

- **Structure.** The docs site follows Diátaxis: tutorials (learning), how-to guides (tasks), reference (facts), and explanation (design and concepts). Each page is one of the four.
- **Generated reference.** The config reference, CLI reference, metrics catalog, error code list, and HTTP API reference are generated from code, so they cannot drift.
- **Tested docs.** Code samples are doc tests or live in `examples/` and build in CI. A link checker runs on every docs change.
- **Architecture docs.** C4 context and container diagrams for the system, ADRs for every significant decision, and an internals section per crate.
- **Runbooks.** Every shipped alert links to a runbook that says what it means, how to confirm it, and how to fix it.
- **Changelog.** Generated from Conventional Commits, with a hand-written upgrade notes section for anything that needs operator action.

### 16.9 Operating Deras and handling incidents

- **SLOs for operators.** The observability pack ships suggested SLOs (produce availability, produce and end-to-end latency, consumer lag) and multi-window, multi-burn-rate alerts based on them, instead of alerts on raw thresholds.
- **Data-loss bugs are incidents.** Any bug that loses or corrupts acknowledged data gets a security-grade response: an advisory, a fix in every supported release line, and a blameless public postmortem. The fix ships with a regression test and a simulator scenario that reproduces the fault.
- **Chaos testing.** From M9, a nightly job runs an operator-managed cluster on Kubernetes under pod kills, network partitions, clock skew, and full disks, with the Jepsen-style checker validating the history.

### 16.10 Web console quality

- Meets WCAG 2.2 Level AA: full keyboard navigation, visible focus, sufficient contrast, and no information carried by color alone. Automated accessibility checks run in the browser tests.
- Every action available in the console is also available in the API and CLI; the console never has private endpoints.
- User-facing strings are kept in one place per component so translations can be added later without code changes.
- Visual design follows the design system in [DESIGN.md](DESIGN.md), shared with the documentation site.

## 17. Documentation website

Deras gets a documentation website on the level of the best open source projects: a landing page that explains the idea in one screen, a quickstart that works in five minutes, a "How it works" section that teaches the design, and a reference that is generated from the code and never out of date.

### 17.1 Stack

| Concern | Choice | Why |
|---|---|---|
| Site generator | Astro with Starlight ([ADR 0013](docs/adr/0013-website-on-astro-and-starlight.md)) | Static HTML with JavaScript only where a page needs it; typed, bundled, tested client code for the landing page; Starlight's sidebar, table of contents, theme switch, and multilingual support. Reads the TOML front matter the reference generators write |
| Search | Pagefind, through Starlight | Rust indexer, runs after the build, ships a small static index split into chunks. Works without a server, supports per-language indexes and filters (by version and section) |
| Diagrams | Hand-made SVG, with light and dark variants | Sharp at any size, accessible with titles and descriptions, no diagram runtime in the browser |
| API reference | Static pages generated by `xtask` from the OpenAPI document | No JavaScript API viewer; every endpoint has its own linkable page |
| Hosting | Cloudflare Workers with static assets, free plan. Cloudflare Workers Builds, connected to the GitHub repository, builds the site with `site/build.sh` (Astro, Starlight, and Pagefind) and deploys it. The Worker serves only static files; no Worker script runs | Free, global CDN, static asset requests are not billed, preview URL per version, `_headers` and `_redirects` files for security headers and moved pages. Cloudflare's recommended path for new projects. GitHub Pages is not an option while the repository is private on a free plan |
| Domain | `deras.aprian1337.dev`, a Workers custom domain declared in `wrangler.jsonc`; previews at `<branch>.deras.aprian1337.dev`; nothing is served on `workers.dev` | Cloudflare manages the DNS record and certificate; one public address, declared as canonical on every page |

Deployment details:
- `main` deploys to production; every other branch that touches `site/` uploads a preview version without deploying it, and Workers Builds posts its status and preview URL as a check on the pull request. Build watch paths are set to `site/*` for both production and preview builds, so changes elsewhere never start a site build. Preview builds run `wrangler preview`, so `site/wrangler.jsonc` declares the static `assets` directory and an empty `previews` block. Previews are served at `<branch>.deras.aprian1337.dev`, and preview builds add `X-Robots-Tag: noindex` so they stay out of search engines.
- No Cloudflare API token is stored in GitHub: Workers Builds pulls the repository through the Cloudflare GitHub App. Its build settings (build command, watch paths, production branch) live in the Cloudflare dashboard and are recorded in `site/README.md`. The site build in `ci.yml` (the landing page's model tests, the build, the link check) is what branch rules require; the Workers Builds check is informational.
- `_headers` sets a strict Content Security Policy (inline code only by its hash, computed after the build), HSTS, `X-Content-Type-Options`, `Referrer-Policy`, and a restrictive `Permissions-Policy`. Hashed assets are cached for a year; HTML is revalidated.
- The free plan limits the number of files per deployment. Old, unsupported doc versions are therefore published as downloadable archives instead of live pages, and CI fails before deploying if the file count nears the limit.
- The output is plain static files, so it can move to any other static host without changes to the site.

The site lives in `site/` in the main repository, so a change to the code and the docs that describe it land in the same pull request. `cargo xtask site` builds it; `cargo xtask site serve` runs it locally with live reload.

### 17.2 Site map

The docs follow Diátaxis (16.8). Each page has one job.

```
/                       Landing page: what Deras is, the one-log idea, install command, three-step demo, links to start
/docs/
├── get-started/        Tutorials
│   ├── self-hosting            what running Deras yourself takes, and which way to deploy
│   ├── install                 binary, install script, packages, container, Homebrew; tabs per OS
│   ├── quickstart              `deras dev`, publish, subscribe, open the console (five minutes)
│   ├── first-queue             share group, ack, retry, dead letter, redrive
│   ├── first-stream            partitions, keys, replay from an offset or a time
│   ├── rust-sdk                producer and consumer in a Rust app
│   └── http-api                the same flow with curl, for any language
├── how-it-works/       Explanation
│   ├── overview                one log, many ways to read it
│   ├── subjects-and-streams    channels, wildcards, routing, unroutable messages
│   ├── partitions-and-ordering keys, ordering guarantees, scaling
│   ├── subscriptions           consumer groups, share groups, modes, filters
│   ├── queues                  acquisition locks, redelivery, backoff, dead letters, deferral
│   ├── replication             Raft per partition, leaders, quorum acks, failover
│   ├── durability              what is guaranteed, under which failures, and what is not
│   ├── storage                 segments, indexes, caches, recovery, tiered and diskless
│   ├── node-runtime            thread per core, shards, data and control planes
│   ├── scaling                 placement across nodes and cores, the balancer, splitting partitions
│   ├── delivery-semantics      at least once, idempotence, transactions, exactly-once processing
│   ├── security-model          identities, access rules, encryption, egress policy
│   └── observability-model     metrics, traces through messages, logs
├── guides/             How-to
│   ├── deploy/                 single node with systemd, packages, container, compose, Kubernetes with the chart or operator, production checklist, sizing
│   ├── secure/                 TLS, authentication, access rules, secrets, encryption at rest
│   ├── operate/                adding, removing, and replacing nodes, rebalancing, upgrades and finalization, backup and restore, disaster recovery
│   ├── observe/                OpenTelemetry setup, dashboards, alerts, `deras doctor`
│   ├── patterns/               retries and dead letters, work queues, fan-out, request-reply, event sourcing, outbox, sagas
│   ├── integrate/              webhooks, CloudEvents, Kafka and MQTT gateways, WASM transforms
│   ├── tune/                   throughput, latency, hardware and kernel settings
│   └── troubleshoot/           symptom-based pages, each linked from errors and alerts
├── reference/          Reference (generated where possible)
│   ├── config                  every option: type, default, range, dynamic or static, since version
│   ├── cli                     every command and flag
│   ├── http-api                one page per endpoint
│   ├── protocol                native protocol specification
│   ├── errors                  every error code, its class, and what to do
│   ├── metrics                 every metric and span attribute
│   ├── limits                  every limit and its default
│   ├── feature-levels          cluster feature levels and what each enables
│   └── compatibility           supported platforms, protocol and SDK versions
└── internals/          For contributors: crates, sans-I/O core, simulation, testing, ADR index
/benchmarks/            Published reports with configs and raw data (section 9)
/blog/                  Release notes and engineering posts
/community/             Contributing, governance, security policy, code of conduct, roadmap
```

### 17.3 "How it works" pages

These pages are what makes people understand and trust the design. Each one:

- Opens with the guarantee or behavior in one or two sentences, then explains how Deras achieves it.
- Has at least one diagram, and for flows (a write being replicated, a message being redelivered, a leader failing over) a step-by-step diagram sequence the reader can move through.
- States the limits plainly: what is not guaranteed and which configuration changes the trade-off.
- Links to the guide that uses the concept and to the reference for the settings involved.

**Interactive simulator (after M4).** Because the core state machines are sans-I/O (5.3), the real Raft and share-group code compiles to WebAssembly and runs in the browser with the simulator driver. A page can then let readers kill a leader, partition the network, or nack a message and watch what the actual implementation does, step by step. Nothing in it is a mock-up of the behavior.

### 17.4 Features of the site

- **Versioned docs.** `main` builds to `/docs/next/`, each minor release to `/docs/vX.Y/`, and `/docs/latest/` points to the newest stable release. A version switcher keeps the reader on the same page when it exists in the other version. Pages for unreleased versions and for versions past their support end show a banner.
- **Search** across the current version, with filters by section; `/` focuses the search box.
- **Reading aids**: on-page table of contents, previous and next links, copy buttons on code blocks, tabs for OS and language variants, anchored headings, "Edit this page" and "Last updated" from git.
- **Machine-readable docs.** `llms.txt` (index) and `llms-full.txt` (content) per version, and a Markdown copy of each page linked with `rel="alternate"`, so coding assistants and tools such as Context7 can read current Deras docs.
- **Stable links.** Moved pages get redirects; a link checker fails CI on broken internal links, and `links.yml` checks external links weekly, keeping one issue open while any is broken instead of failing pull requests.
- **Fast and light.** No JavaScript is needed to read a page; JavaScript is used only for search, tabs, and copy buttons, within a budget of 50 KB compressed per page excluding the search index. Pages target a Lighthouse performance score of 95 or more.
- **Accessible.** WCAG 2.2 AA, the same as the console (16.10): keyboard navigation, visible focus, contrast in both themes, alt text and descriptions for every diagram.
- **Privacy.** No cookies and no third-party trackers. If traffic numbers are needed, only aggregate, cookie-free analytics are used.
- **Social previews.** Open Graph images generated per page at build time.
- **Translations.** English only during the plan and the stability track. The site is structured for Starlight's multilingual support so translations (Indonesian first) can be added later without changing URLs.

Visual design for the site and the console is one design system, specified in [DESIGN.md](DESIGN.md).

### 17.5 Keeping the docs correct

- **Every command in a tutorial runs in CI.** Code blocks marked as testable are extracted by `xtask` and run against `deras dev`; their output is checked against what the page shows.
- **Rust samples compile.** SDK examples live in `examples/` or are doc tests, and the site includes them from there instead of copying them.
- **Reference pages are generated** from the config schema, the `clap` CLI definitions, the OpenAPI document, the protocol specification, the error code table, and the metrics registry. A PR that changes any of these regenerates the pages, and CI fails if the committed output is stale.
- **Docs are part of done.** A user-facing change is not complete without its docs update in the same PR (AGENTS.md).
- **Style.** Short sentences, active voice, second person, one idea per paragraph, real examples instead of `foo` and `bar`. Terms come from a glossary page and are used the same way everywhere.

### 17.6 Delivery by milestone

| Milestone | Site deliverables |
|---|---|
| M0 | `site/` skeleton, build and link check in CI, landing page draft, docs layout, search; self-hosting overview and scaling design pages |
| M1 | Install, single-node deploy with packages and systemd, production checklist, `deras tune`, quickstart, first stream, Rust SDK tutorial; generated config and CLI reference; how it works: overview, subjects and streams, partitions, storage, node runtime |
| M2 | First queue tutorial; how it works: subscriptions, queues, delivery semantics; error code reference; retry and dead-letter pattern guides |
| M3 | HTTP tutorial; generated HTTP API reference; observe guides; metrics reference; troubleshooting pages linked from alerts |
| M4 | How it works: replication, durability; deploy and operate guides for clusters (Helm chart, adding, removing, and replacing nodes, sizing); interactive simulator, first version |
| M5 | Security model and secure guides; first benchmark report; protocol specification published |
| M6 to M9 | Integrate guides per feature as it lands |
| Stability track | Versioned docs live, every page reviewed, site goes public with the repository, `llms.txt` published |

## 18. Upgrades and update notifications

Upgrading Deras should be boring. Users learn that a release is ready from the tool they already use, see whether it matters to them, check that the cluster is ready, and roll it out one node at a time with no downtime and a safe way back. Section 16.5 defines the feature levels this relies on; this section defines the user-facing flow.

### 18.1 Release channels and upgrade paths

- **Channels.** `stable` (every minor and patch release) and `security` (only releases that fix a security or data-loss issue). Pre-releases go to a separate `preview` channel that nobody receives unless they opt in.
- **Support.** Each release line has a published support end date (section 12). The release manifest carries it, so tools can warn about unsupported versions.
- **Allowed paths.** Any patch to any later patch of the same minor. On the `0.0` line, any release to any later one the release declares as reachable; a release with a breaking format change may require passing through it. From the last `0.0.x` to `0.1.0` is one step of its own, and so is each later line change, provided every feature level in between was finalized. Each release declares the oldest version it can be upgraded from, and `deras upgrade plan` computes the steps when a direct upgrade is not allowed.
- **Version skew.** Mixed versions inside a cluster are allowed only during an upgrade, and at most one minor apart. Clients and servers negotiate per API (section 12), so SDKs do not have to be upgraded in lockstep with the cluster.

### 18.2 The release manifest

Every tool learns about releases from one file, not from scraping web pages or calling the GitHub API.

- **Location.** `releases.json`, served from the documentation site (`/releases.json`, a redirect to a branch that holds nothing else, no server code). Mirrors and air-gapped installs can serve the same file from anywhere, or load it from disk.
- **Contents.** For each release: version, channel, date, support end date, severity (`security`, `data-loss`, `bugfix`, `feature`), CVE and advisory IDs, oldest version it can be upgraded from, feature levels it introduces, a one-line summary, links to the release notes and upgrade notes, and artifact digests.
- **Signed.** The manifest is signed with an Ed25519 release key whose public half is compiled into every Deras binary. There are two keys, so one can be rotated without breaking clients. An unsigned or badly signed manifest is ignored and reported.
- **Protected against stale and old data**, following the threat model of The Update Framework. The manifest carries a monotonically increasing serial and an expiry date, and CI re-signs it weekly. Clients remember the highest serial they have seen and reject anything older (rollback). An expired manifest produces a warning that update information may be withheld (freeze).
- **Key custody.** The signing key lives in a protected GitHub environment that only `main` and release tags can use; the approval is the merge of the release pull request (ADR 0015). Release artifacts are still verified through Sigstore signatures and SLSA provenance (5.10).

### 18.3 How users are notified

The check is a plain HTTPS `GET` of the manifest. It sends no cluster ID, no usage data, and no identifiers; the only header it adds is a `User-Agent` with the Deras version. It never downloads or installs anything by itself. Every check goes through the egress policy (5.10) and can be disabled with one setting or pointed at a mirror.

**CLI (`deras`)**
- When run interactively, the CLI checks at most once every 24 hours, in the background, with a short timeout, and caches the result. If a newer release exists, it prints one line to stderr after the command finishes, for example: `deras 0.1.7 is available (security fix). Run "deras upgrade" to update, or read the release notes: <link>`.
- It never prints the notice in CI, when output is not a terminal, with `--quiet` or `--output json`, or when `DERAS_NO_UPDATE_CHECK=1` is set.
- `deras version --check` checks now and shows the current version, the latest in the channel, what changed, and whether the installed version is still supported.
- `deras upgrade` updates the CLI itself when it was installed with the Deras installer, by running the installer of the new release after checking it against the signed manifest (ADR 0015). When it was installed by Homebrew, a container, or a system package, it prints the right command for that package manager instead of replacing files it does not own.

**Server and console**
- The control plane checks daily (on by default; `update_check.enabled = false` turns it off) and stores the result in cluster metadata, so only one node per cluster makes the request. The first start logs that the check is enabled and how to disable it.
- The result is exported as metrics (`deras_build_info`, `deras_update_available{severity}`, `deras_version_supported`) and as an event, so existing alerting picks it up. The observability pack includes alerts for security releases and for versions past their support end.
- The console shows a dismissible banner to administrators only: the new version, its severity, a summary, and a link to the upgrade page. For security releases and unsupported versions, the banner can be snoozed but not dismissed.
- `deras doctor` reports available updates, unsupported versions, and unfinished upgrades (a cluster running a new binary with an unfinalized feature level).
- The server never upgrades itself.

**SDK**
- The SDK never checks for updates on its own. Instead, the server tells a client during the handshake when its protocol version is deprecated, and the SDK logs one warning per connection naming the version that removes support. Dependabot or similar tools handle the crate update.

**Web and feeds**
- Release notes and upgrade notes on the documentation site, with an Atom feed for all releases and a separate feed for security releases only.
- GitHub Releases (users can watch releases only) and GitHub Security Advisories for every security fix.
- Announcements in GitHub Discussions for minor releases.

### 18.4 How users upgrade

**Before: `deras upgrade preflight`**

Run against a live cluster, it checks and reports in plain language:
- Every partition is fully replicated, no replica is lagging or offline, and the controller is healthy.
- Every node has enough free disk for the upgrade, including the disk-full reserve (5.18).
- The target version can be reached from the current one, or the multi-step path from `deras upgrade plan`.
- No config option, API, or protocol version in use is removed by the target. Connected clients that use deprecated protocol versions are listed by principal and address.
- Release-note items that need operator action for this specific cluster.

**During: one node at a time**

1. Drain the node: leadership moves away, in-flight requests finish, clients are redirected (`deras node drain`).
2. Stop it, replace the binary or image, start it. Recovery runs as on every start (16.2).
3. Wait until the node has caught up on every partition and reports ready.
4. Move to the next node. Controllers are upgraded last.

How this is driven depends on the deployment:
- **Kubernetes operator:** the operator does all of it from a version change in the custom resource, honors PodDisruptionBudgets, and pauses on any failed health gate. It can follow a policy, for example applying patch releases from the `security` channel automatically during a maintenance window, but minor upgrades and finalization always need a person to approve.
- **Helm chart:** a rolling update with readiness gates that wait for catch-up, not just for the process to start.
- **systemd and bare metal:** `deras upgrade run` walks the operator through each node, waits on the health gates between nodes, and prints what to do next. It can call a user-supplied command per node to replace the binary.

**After: soak and finalize**

- The cluster runs the new binary at the old feature level. Everything still works with the old binary, so rolling back is the same procedure in reverse.
- After a soak period (24 hours by default), the console and `deras doctor` suggest finalizing. `deras cluster finalize` takes a metadata snapshot, then raises the feature level (16.5). The confirmation lists which new features this enables and which of them cannot be rolled back.

**Rollback**
- Before finalization: always supported. Downgrade node by node.
- After finalization: supported for features documented as reversible. For the others, the documented path is restoring from backup, and the upgrade page says so before the operator confirms.

**Console upgrade page**

Shows every node's version and readiness, the cluster feature level, available updates with severity and release notes, preflight results, the progress of a running upgrade, the finalize action with its confirmation, and a history of past upgrades and who performed them (also written to the audit stream).

### 18.5 Testing

- Every release is tested upgrading from every supported earlier version under load, including rollback before finalization and finalization itself (10.1).
- `deras-sim` runs mixed-version clusters through the whole sequence with faults injected at each step.
- The update checker is tested against a fake manifest server: expired, rolled-back, unsigned, wrongly signed, oversized, slow, and unreachable manifests must all fail safe, without blocking or slowing any command.

### 18.6 Delivery by milestone

| Milestone | Deliverables |
|---|---|
| M1 | `releases.json` format, signing in the release workflow, `deras version --check`, CLI notice, `deras upgrade` self-update |
| M3 | Server update check, metrics and alerts, console banner, `deras doctor` checks, release feeds on the site |
| M4 | `deras node drain`, health gates, `deras upgrade preflight`, `deras upgrade plan`, `deras upgrade run`, Helm readiness gates |
| M5 | Handshake deprecation notices in the SDK, security channel |
| M7 | Feature levels and `deras cluster finalize`, rollback tests, console upgrade page |
| M9 | Operator-driven upgrades with policies |

---

## Appendix A: Research notes

Decisions above were checked against the state of the ecosystem in December 2026. Re-check these before each milestone starts.

| Topic | Finding | Effect on the plan | Source |
|---|---|---|---|
| Thread-per-core in Rust | Apache Iggy moved from tokio to thread-per-core on compio (io_uring) in 0.6, after evaluating monoio, glommio, and compio; reported up to 92% better P99.99 latency | Confirms compio; one candidate runtime lost its maintainer, so keep the `deras-io` abstraction | [Iggy blog](https://iggy.apache.org/blogs/2026/02/27/thread-per-core-io_uring/), [write-up](https://dev.to/sospeter/how-apache-iggy-ditched-tokio-for-thread-per-core-iouring-and-what-it-cost-them-3m75) |
| io_uring in containers | Docker's documented default seccomp profile blocks `io_uring_*` syscalls; containerd's default profile does the same | Automatic polling fallback and a shipped seccomp profile | [Docker seccomp docs](https://docs.docker.com/engine/security/seccomp/), [moby#47532](https://github.com/moby/moby/issues/47532) |
| compio driver selection | compio's fusion driver selects io_uring or polling at runtime when both features are enabled | Use the fusion driver | [compio-driver](https://lib.rs/crates/compio-driver) |
| Queues on a log | Kafka share groups (KIP-932): early access in 4.0, preview in 4.1 | Share-group model validated; benchmark against the first production-ready release | [KIP-932](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/255070434/KIP-932+Queues+for+Kafka), [4.1 preview notes](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/364349960/Queues+for+Kafka+KIP-932+-+Preview+Release+Notes) |
| Latency under load | Producers and coordinators elsewhere gather behind work that is under way and not behind a timer (KIP-794, KIP-1224); shared subscriptions hand out several messages in a turn (Pulsar up to 20 entries, share groups whole batches) | ADR 0021 | [KIP-1224](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/390761014/KIP-1224+Adaptive+append.linger.ms+for+the+group+coordinator+and+share+coordinator), [KIP-794](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/191336857/KIP-794+Strictly+Uniform+Sticky+Partitioner), [KIP-1206](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/379685287/KIP-1206+Strict+max+fetch+records+in+share+fetch), [Pulsar](https://apache.googlesource.com/pulsar/+/refs/tags/v2.11.3/site2/docs/reference-configuration-standalone.md) |
| Dead letters that are refused | Kafka tries again what may pass and otherwise gives the message up (KIP-1191); quorum queues keep it until the copy is confirmed, 32 in memory; a pause for groups that dead-letter too much is proposed (KIP-1316) | Kept, and refused ones wait by themselves (ADR 0022) | [KIP-1191](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/373885564/KIP-1191+Dead-letter+queues+for+share+groups), [KIP-1316](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/406622499/KIP-1316+Circuit+Breaker+for+Share+Group+DLQ+Overflow), [RabbitMQ](https://www.rabbitmq.com/blog/2022/03/29/at-least-once-dead-lettering), [Resilience4j](https://resilience4j.readme.io/docs/circuitbreaker) |
| Consumers that are quick | Pulsar lets the receiver queue grow while it limits the throughput (PIP-74) and asks for more at half of it; RabbitMQ leaves the prefetch to a setting; Kafka assigns partitions to share consumers (KIP-932) | The server sizes pieces by how soon acks come; busy consumers pick a few partitions by their place among the others (ADR 0023) | [PIP-74](https://apache.googlesource.com/pulsar/+/HEAD/pip/pip-74.md), [Prefetch](https://cloudamqp.com/blog/how-to-optimize-the-rabbitmq-prefetch-count.html), [KIP-932](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/255070434/KIP-932+Queues+for+Kafka) |
| Handlers of batches | Limits by count, bytes and time everywhere; partial failures by name (Lambda, Spring, Broadway); Lambda can halve a failed batch of a stream | Batches grow with the load and never wait on an idle queue; a failure without a name is searched for in halves (ADR 0024) | [Lambda](https://docs.aws.amazon.com/lambda/latest/dg/kafka-retry-configurations.html), [Pulsar](https://pulsar.apache.org/api/client/3.0.x/org/apache/pulsar/client/api/BatchReceivePolicy.html), [Spring](https://docs.spring.io/spring-kafka/reference/kafka/annotation-error-handling.html) |
| Cache sizes | Kafka leaves it to the page cache and advises 30 seconds of writes; Redpanda takes all memory but a reserve; Pulsar gives its caches a third and two quarters of the direct memory | A quarter of what the process may use, and a setting (ADR 0025) | [Kafka](https://docs.confluent.io/platform/current/kafka/deployment.md), [Redpanda](https://redpanda.com/blog/solve-out-of-memory-killer-events), [PIP-24](https://github.com/apache/pulsar/wiki/PIP-24:-Simplify-memory-settings) |
| Times to live | RabbitMQ acts at the head of the queue, Artemis looks through all queues every 30 seconds, Pulsar moves cursors every 5 minutes, Service Bus does not enforce them while nobody listens | A timer for the messages at the front (ADR 0026) | [RabbitMQ](https://www.rabbitmq.com/docs/ttl), [Artemis](https://artemis.apache.org/components/artemis/documentation/latest/message-expiry.html), [Service Bus](https://learn.microsoft.com/azure/service-bus-messaging/message-expiration) |
| Scheduled publish to a log | RocketMQ writes the message to a system topic, keeps an index by time in a wheel and a log, and writes it to its topic when it is due; a cancel is a message with the key of the first. NATS keeps schedules as messages on a subject of their own and publishes to a target subject when they are due. KIP-1277 (under discussion) sorts a topic by time when it is read, for up to 15 minutes, without transactions. Pulsar delays only for shared subscriptions | Append when it is due, from a log beside the partition | [RIP-43](https://juejin.cn/post/7265183486418927674), [NATS](https://synadia.com/blog/delayed-message-scheduling-nats-jetstream), [KIP-1277](https://cwiki.apache.org/confluence/display/KAFKA/KIP-1277:+Support+Delayed+Message+in+Kafka), [PIP-26](https://github.com/apache/pulsar/wiki/PIP-26%3A-Delayed-Message-Delivery) |
| RabbitMQ clients on another broker | LavinMQ writes a message to each queue; Starlight for RabbitMQ makes each binding a subscription, and unbinding needs a cleaner; AMQP on Pulsar answers transactions without doing them | A stream for each queue, a router of its own, and a refusal for what is not supported | [LavinMQ](https://github.com/cloudamqp/lavinmq), [Starlight](https://github.com/datastax/starlight-for-rabbitmq), [AoP](https://github.com/streamnative/aop) |
| Diskless streaming | KIP-1150 (Diskless Topics) accepted in March 2026; implementation KIPs still in discussion | Diskless streams remain in M8 | [Aiven](https://aiven.io/blog/kip-1150-accepted-and-the-road-ahead), [KIP-1150](https://cwiki.apache.org/confluence/display/KAFKA/KIP-1150:+Diskless+Topics) |
| Raft library | openraft 0.10 is still alpha with an unstable API | Own sans-I/O Multi-Raft | [openraft](https://docs.rs/crate/openraft/0.10.0-alpha.32) |
| Deterministic simulation | turmoil (now with simulated fs and io_uring) and madsim both target tokio | Own simulator for the compio data plane; turmoil for control plane | [S2 on DST](https://s2.dev/blog/dst), [turmoil](https://docs.rs/crate/turmoil/0.7.2/source/README.md), [FOSDEM 2026](https://fosdem.org/2026/schedule/event/rust-deterministic-simulation-testing) |
| Model checking | stateright 0.31 for protocol models; Kani for bounded proofs of Rust code | Use both | [stateright](https://docs.rs/crate/stateright/latest), [Kani](https://model-checking.github.io/kani/tool-comparison.html) |
| Web console framework | Leptos (0.8) leads for SSR with hydration and streaming; Dioxus is stronger for desktop/mobile | Leptos | [comparison](https://reintech.io/blog/leptos-vs-yew-vs-dioxus-rust-frontend-framework-comparison-2026), [Leptos releases](https://github.com/leptos-rs/leptos/releases) |
| Placement inside a node | Redpanda keeps partition-to-core assignment in cluster metadata, balances cores with a separate balancer (continuous mode needs an enterprise license), and has been moving toward node-local placement; ScyllaDB tablets stay on their old shards after a restart and rebalance to new shards in the background | Node-local shard placement from the start, per-partition directories so a core move copies nothing, intra-node balancer included | [Redpanda balancing](https://docs.redpanda.com/docs/cluster-administration/cluster-balancing), [redpanda#18283](https://www.github.com/redpanda-data/redpanda/pull/18283), [ScyllaDB tablets](https://docs.scylladb.com/manual/master/architecture/tablets.md) |
| Elastic partitions | ScyllaDB tablets split at a size threshold and merge (2025.1), aiming at about 100 tablets per shard; Kinesis splits and merges shards with parent and child shards, but per-key order depends on the consumer library reading parents first, and the Flink consumer did not guarantee it | Hash-range partitions with split and merge, parent-first reading enforced by the server | [ScyllaDB tablets Q&A](https://www.scylladb.com/2025/06/24/scylladb-tablets-answering-your-top-questions/), [Kinesis resharding](https://docs.aws.amazon.com/streams/latest/dev/kinesis-using-sdk-java-resharding.html), [FLINK-6349](https://issues.apache.org/jira/browse/FLINK-6349) |
| Balancing goals | Cruise Control ranks hard goals (rack awareness, capacity) above soft goals (distribution) and shows proposals before running them, but runs as a separate service; TiKV's scheduler waits for a region to stay hot before moving it and uses a tolerance band | Built-in balancer with ranked goals, visible plans, hot-for-a-while rule, tolerance band | [Cruise Control goals](https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.6/html/deploying_and_managing_amq_streams_on_openshift/cruise-control-concepts-str), [PD scheduling](https://docs.pingcap.com/best-practices/pd-scheduling-best-practices/) |
| Placement rules | NATS JetStream places replicas by server tags, requires distinct values for a tag such as the zone, and fails stream creation when no placement fits; CockroachDB spreads replicas by locality and decommissions a node before removing it | Labels, distinct failure domains, fail loudly, decommission command | [NATS placement](https://docs.nats.io/learn/clustering/placement), [NATS peers](https://docs.nats.io/learn/clustering/scaling-and-peers), [CockroachDB replication](https://www.cockroachlabs.com/docs/stable/architecture/replication-layer) |
| Controller membership | Kafka 4.1 supports changing the KRaft controller quorum at runtime (KIP-853) | Controller voters change at runtime | [KIP-853](https://cwiki.apache.org/confluence/display/KAFKA/KIP-853:+KRaft+Controller+Membership+Changes) |
| Machine tuning | Redpanda's autotuner changes kernel settings but they do not survive a reboot; its disk benchmark output can be reused on identical hardware, as can ScyllaDB's | `deras tune` writes persistent, revertible files; disk profile reusable across identical nodes | [rpk redpanda tune](https://docs.redpanda.com/current/reference/rpk/rpk-redpanda/rpk-redpanda-tune/), [Redpanda on Kubernetes](https://docs.redpanda.com/streaming/25.3/deploy/redpanda/kubernetes/k-tune-workers/), [ScyllaDB setup](https://docs.scylladb.com/manual/master/getting-started/system-configuration.md) |
| CPU count in containers | Rust's `available_parallelism` takes the smaller of the cgroup quota and the affinity mask, but can undercount from a thread that is already pinned; Kubernetes gives exclusive cores only to Guaranteed pods with whole-CPU requests | Read the count before pinning; chart requests whole CPUs | [available_parallelism](https://doc.rust-lang.org/std/thread/fn.available_parallelism.html), [Kubernetes resource managers](https://kubernetes.io/docs/concepts/workloads/resource-managers/), [Redpanda pod resources](https://docs.redpanda.com/docs/manage/kubernetes/manage-resources) |
| Kubernetes workloads | Strimzi replaced StatefulSets with its own pod sets so that any broker can be removed and node pools can differ | Operator manages pods directly; chart uses a StatefulSet with a decommission step on scale-down | [Strimzi node pools](https://github.com/strimzi/proposals/blob/main/050-Kafka-Node-Pools.md) |
| systemd hardening | `systemd-analyze security` scores a unit; `ProtectSystem=strict` needs explicit writable paths; `DynamicUser` suits services without persistent data | Static user, strict sandbox, score checked in CI | [Arch wiki](https://wiki.archlinux.org/title/Systemd/Sandboxing), [Red Hat](https://www.redhat.com/en/blog/systemd-secure-services) |
| Pure-Rust Zstd | ruzstd encoder offers fastest and default levels only, slower than C | LZ4 default, Zstd opt-in | [ruzstd](https://docs.rs/crate/ruzstd/0.9.0/source/Readme.md) |
| Pure-Rust TLS crypto | rustls-rustcrypto is experimental; rustls-graviola matches the ring provider's algorithms | `pure-rust` feature uses graviola | [rustls-rustcrypto](https://github.com/rustcrypto/rustls-rustcrypto), [rustls-graviola](https://docs.rs/rustls-graviola) |
| WebAssembly | WASI 0.3 released June 2026 with native async; wasmtime 46+ runs it by default | Transforms, filters, and connectors target WASI 0.3 | [WASI 0.3](https://bytecodealliance.org/articles/WASI-0.3), [wasi.dev](https://wasi.dev/releases/wasi-p3) |
| Telemetry conventions | OpenTelemetry messaging semantic conventions still "Development", recent breaking renames | Pin versions, support `messaging/dup` | [OTel messaging](https://opentelemetry.io/docs/specs/semconv/messaging) |
| Event contracts | CloudEvents (envelope) and AsyncAPI (channels and operations) are complementary | Support both | [AsyncAPI on standards](https://www.asyncapi.com/blog/async_standards_compare) |
| Release automation | `dist` (formerly cargo-dist) generates CI, cross-compiles, and builds shell, PowerShell, MSI, and Homebrew installers | Use `dist` | [dist](https://docs.rs/crate/cargo-dist/latest) |
| Durability: fsync policy | Jepsen (NATS 2.12.1, Dec 2025): acknowledged writes lost under power failure and minority disk corruption, partly due to a default fsync interval of two minutes; a corrupted snapshot led nodes to delete a stream's data | fsync before ack by default; corrupted metadata never deletes data (5.18 items 1, 3) | [Jepsen NATS](https://jepsen.io/analyses/nats-2.12.1), [Synadia response](https://www.synadia.com/blog/jepsen-nats-2-12-1) |
| Durability: last replica standing | Kafka KIP-966: a replica that lost unflushed data in an unclean shutdown can become leader and turn local loss into global loss; fixed with Eligible Leader Replicas | Replicas after unclean shutdown rejoin as non-voting learners (5.18 item 2) | [KIP-966](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/263426970/KIP-966+Eligible+Leader+Replicas), [analysis](https://jack-vanlightly.com/blog/2023/8/17/kafka-kip-966-fixing-the-last-replica-standing-issue), [why fsync](https://www.redpanda.com/blog/why-fsync-is-needed-for-data-safety-in-kafka-or-non-byzantine-protocols) |
| Storage faults in consensus | Protocol-aware recovery (FAST '18 best paper): Raft and ZAB systems lose data or availability on single-disk corruption unless recovery uses protocol knowledge | Repair corrupted entries from peers, never truncate committed data (5.18 item 3) | [PAR paper](https://www.usenix.org/conference/fast18/presentation/alagappan) |
| Disk fault simulation | TigerBeetle simulates corrupted, misdirected, and lost writes, with checksums stored apart from data and hash chains | Same fault classes in `deras-sim`; offset and partition ID inside each batch header | [TigerBeetle VOPR](https://docs.tigerbeetle.com/about/vopr), [Jepsen TigerBeetle](https://jepsen.io/analyses/tigerbeetle-0.16.11), [Feb 2025 newsletter](https://tigerbeetle.com/newsletters/2025-03-05-february-in-tigerland) |
| Transactions | Jepsen (Bufstream 0.1.0, 2024): the Kafka transaction protocol shows write loss, aborted reads, and torn transactions, affecting Kafka and compatible systems | Own transaction design, model-checked and tested for these anomalies (5.18 item 9) | [Jepsen Bufstream](https://jepsen.io/analyses/bufstream-0.1.0) |
| Consumer defaults | Jepsen (Redpanda 2022) recommends disabling auto-commit, which can lose messages | No timer-based auto-commit in the SDK (5.18 item 7) | [Jepsen Redpanda](https://jepsen.io/analyses/redpanda-21.10.1) |
| Poison messages | RabbitMQ 4 quorum queues default to a delivery limit of 20; at-least-once dead-lettering requires `reject-publish` overflow | Default delivery limit 10, at-least-once dead-lettering, `reject-publish` for queues | [RabbitMQ quorum queues](https://www.rabbitmq.com/docs/quorum-queues) |
| Redelivery controls | NATS JetStream: AckWait, MaxDeliver, per-attempt BackOff list, InProgress | Backoff schedules, `touch`, delivery limits | [NATS acks](https://docs.nats.io/learn/jetstream/acknowledgment), [Synadia on DLQ](https://www.synadia.com/blog/jetstream-reliable-delivery-dlq-replay) |
| Subscription modes, retry topics | Pulsar: exclusive, failover, shared, key_shared; negative-ack backoff; retry letter and dead letter topics | Same modes; retries wait in the subscription, by offset | [Pulsar messaging](https://pulsar.apache.org/docs/concepts-messaging) |
| Enterprise queue features | Azure Service Bus: sessions, deferral, auto-forward, duplicate detection window | FIFO groups, deferral, DLQ auto-forward, dedup window | [Service Bus features](https://learn.microsoft.com/azure/service-bus-messaging/advanced-features-overview), [duplicate detection](https://learn.microsoft.com/azure/service-bus-messaging/duplicate-detection) |
| Replay and exactly-once acks | Google Pub/Sub: seek to time or snapshot; exactly-once delivery fails acks on expired IDs | Seek, snapshots, awaited acks | [Pub/Sub seek](https://docs.cloud.google.com/pubsub/docs/replay-overview), [exactly-once](https://docs.cloud.google.com/pubsub/docs/exactly-once-delivery) |
| KV on streams | NATS KV and object store are layers over streams (per-subject last value, CAS, history) | KV store on compacted streams | [NATS KV](https://docs.nats.io/nats-concepts/jetstream/key-value-store), [object store](https://docs.nats.io/learn/object-store) |
| Security: SSRF and file read via config | CVE-2025-27817: Kafka client OAUTHBEARER URLs could read files and reach internal hosts; fixed with an allow-list | Single egress policy with allow-lists and blocked private ranges | [NVD CVE-2025-27817](https://nvd.nist.gov/vuln/detail/CVE-2025-27817) |
| Security: code loading via config | CVE-2025-27818: unsafe deserialization through a configurable JAAS login module in Kafka Connect | No dynamic code loading; WASM only | [IBM bulletin](https://www.ibm.com/support/pages/node/7248593) |
| Security: management UI | RabbitMQ 2026 CVEs: OAuth client secret on an unauthenticated endpoint, XSS through resource names, missing permission check on passive declares, CORS and CSP weaknesses | Controls table in 5.10 | [CVE-2026-57219 coverage](https://www.scworld.com/news/rabbitmq-fixes-flaw-that-allowed-broker-takeover-via-oauth-secret-disclosure), [CVE-2026-57214](https://access.redhat.com/security/cve/cve-2026-57214) |
| End-to-end encryption | Pulsar E2EE: per-message AES data key wrapped with recipients' public keys in headers, broker never holds keys | SDK end-to-end encryption | [Pulsar encryption](https://pulsar.apache.org/docs/security-encryption/) |
| Webhook signing | Standard Webhooks: HMAC over `id.timestamp.body`, timestamp tolerance, multiple signatures for rotation | Push subscriptions follow it; receivers get verification helpers | [spec](https://raw.githubusercontent.com/standard-webhooks/standard-webhooks/main/spec/standard-webhooks.md), [OWASP webhook cheat sheet](https://cheatsheetseries.owasp.org/cheatsheets/Webhook_Security_Cheat_Sheet.html) |
| Supply chain | GitHub artifact attestations reach SLSA Build L2 by default, L3 with a reusable workflow | Reusable release workflow with attestations | [GitHub on SLSA L3](https://docs.github.com/actions/security-guides/using-artifact-attestations-to-establish-provenance-for-builds) |
| Profiles signal | OpenTelemetry Profiles entered public alpha in March 2026 | `pprof` now, OTLP profiles when stable | [OTel profiles alpha](https://opentelemetry.io/blog/2026/profiles-alpha) |
| Engineering style | TigerStyle: production assertions with a target density, paired assertions, assert the negative space, static limits, startup allocation | 16.1 | [TIGER_STYLE.md](https://github.com/tigerbeetle/tigerbeetle/blob/2b935f728939606f620fa0ebb40e6e652797640b/docs/TIGER_STYLE.md) |
| Crash-only software | Candea and Fox (HotOS 2003): systems that only stop by crashing and only start by recovering are simpler and more reliable | Crash-only principle, one startup path (16.2) | [paper](https://research.cs.wisc.edu/areas/os/ReadingGroup/os-old/Papers/HotOSIX/Candea-CrashOnlySoftware.pdf), [USENIX](https://static.usenix.org/events/hotos03/tech/candea.html) |
| Panic strategy | `catch_unwind` cannot catch anything under `panic = "abort"`; the panic hook still runs; libraries should not abort their host | Abort in the server binary with a crash record; SDK keeps unwinding (16.2) | [Rust reference](https://doc.rust-lang.org/reference/panic.html), [hardening Rust](https://corrode.dev/blog/hardening-rust/), [forum](https://users.rust-lang.org/t/pros-and-cons-of-std-catch-unwind/65417) |
| Retries | AWS Builders' Library: capped exponential backoff with jitter, retry at one layer; AWS SDKs use a token-bucket retry quota | SDK retry policy and retry budget (16.3) | [AWS Builders' Library](https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter), [AWS SDK retry behavior](https://docs.aws.amazon.com/sdkref/latest/guide/feature-retry-behavior.html) |
| HTTP errors and rate limits | RFC 9457 problem details is the HTTP error standard; RateLimit header fields are still an IETF draft (-12) | Problem details now, RateLimit headers tracked (16.3) | [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457), [RateLimit draft](https://datatracker.ietf.org/doc/draft-ietf-httpapi-ratelimit-headers/) |
| API design | Google AIPs: pagination from day one with opaque tokens (158), long-running operations (151), request IDs for idempotency (155) | Admin API rules (16.4) | [AIP-158](https://google.aip.dev/158), [AIP-151](https://google.aip.dev/151), [AIPs](https://google.aip.dev/general) |
| Upgrades | Kafka feature versioning (KIP-584), `metadata.version` finalization (KIP-778), and metadata downgrades (KIP-1155) | Cluster feature levels and finalization (16.5) | [KIP-584](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/148643048/KIP-584+Versioning+scheme+for+features), [KIP-778](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/188746840/KIP-778+KRaft+to+KRaft+Upgrades), [KIP-1155](https://cwiki.apache.org/confluence/display/KAFKA/KIP-1155:+Metadata+Version+Downgrades) |
| Semver enforcement | cargo-semver-checks is a Rust project goal for integration into cargo | Required check on published crates (16.4) | [cargo-semver-checks](https://github.com/obi1kenobi/cargo-semver-checks), [project goal](https://rust-lang.github.io/rust-project-goals/2026/cargo-semver-checks.html) |
| Mutation testing | cargo-mutants is on the Thoughtworks Technology Radar | Mutation testing on core crates (10.1) | [Radar](https://www.thoughtworks.com/radar/tools/cargo-mutants) |
| Benchmarks in CI | Shared CI runners show wall-clock variance above 30%; instruction counts (Gungraun, formerly iai-callgrind) stay stable | Instruction counts on PRs, wall clock on bare metal (9.7) | [Gungraun](https://gungraun.github.io/gungraun/latest/html/print.html), [Bencher](https://raw.githubusercontent.com/bencherdev/bencher/main/README.md), [CodSpeed](https://codspeed.io/blog/benchmarks-in-ci-without-noise) |
| Workspace lints | Members do not inherit `workspace.lints` unless they set `[lints] workspace = true` | `xtask` check for inheritance (16.6) | [Cargo lints](https://doc.rust-lang.org/cargo/reference/lints.html), [Clippy config](https://doc.rust-lang.org/clippy/lint_configuration.html) |
| Actions security | Mutable action tags have been rewritten in supply-chain attacks; zizmor statically audits workflows | SHA pinning, zizmor, least-privilege permissions (16.7) | [Eclipse Foundation](https://blogs.eclipse.org/post/mika%C3%ABl-barbero/stop-trusting-mutable-references-how-eclipse-foundation-projects-should-harden), [zizmor at Packagist](https://blog.packagist.com/securing-our-github-actions-workflows-with-zizmor/), [Trail of Bits](https://blog.trailofbits.com/2026/05/22/we-hardened-zizmors-github-actions-static-analyzer/) |
| Code scanning | CodeQL Rust support went public preview in July 2025 and GA in October 2025 | CodeQL for Rust (16.7) | [GA changelog](https://github.blog/changelog/2025-10-23-codeql-2-23-3-adds-a-new-rust-query-rust-support-and-easier-c-c-scanning) |
| Registry publishing | crates.io trusted publishing (OIDC) since July 2025; `pull_request_target` and `workflow_run` triggers blocked from it since January 2026 | Trusted publishing, release-plz release PRs (12) | [crates.io July 2025](https://blog.rust-lang.org/2025/07/11/crates-io-development-update-2025-07), [crates.io January 2026](https://blog.rust-lang.org/2026/01/21/crates-io-development-update), [RFC 3691](https://rust-lang.github.io/rfcs/3691-trusted-publishing-cratesio.html), [release-plz](https://github.com/release-plz/release-plz) |
| Security standards | OWASP ASVS 5.0 released May 2025; NIST SSDF 1.1 (SP 800-218) | ASVS L2 for API and console, SSDF mapping (16.7) | [ASVS](https://owasp.org/ASVS/), [SSDF](https://csrc.nist.gov/projects/ssdf) |
| Regulation | EU Cyber Resilience Act: manufacturers report actively exploited vulnerabilities from 11 September 2026; open-source stewards have lighter obligations | CRA readiness items (16.7) | [Linux Foundation](https://www.linuxfoundation.org/blog/taking-stock-of-the-state-of-european-cyber-resilience-act-cra-compliance-an-urgent-wake-up-call-for-the-open-source-ecosystem), [Patchstack](https://patchstack.com/articles/launching-managed-cra-article-14-reporting-for-open-source-maintainers/) |
| Licensing metadata | REUSE 3.3: SPDX headers per file, `reuse lint`; OpenSSF Best Practices badge levels passing, silver, gold | SPDX headers, badge targets (13, 16.7) | [REUSE spec](https://reuse.software/spec-3.3/), [Best Practices criteria](https://www.bestpractices.dev/criteria_discussion) |
| Documentation | Diátaxis splits docs into tutorials, how-to guides, reference, and explanation | Docs structure (16.8) | [Diátaxis](https://diataxis.fr/), [Canonical](https://canonical.com/blog/diataxis-a-new-foundation-for-canonical-documentation) |
| Docs site generator | mdBook 0.5 is a major release (new HTML pipeline, sidebar heading navigation) but stays book-shaped; Zola (0.23) builds full sites in a single Rust binary | Zola for the site (17.1) | [mdBook 0.5.0](https://newreleases.io/project/github/rust-lang/mdBook/release/v0.5.0), [Zola releases](https://github.com/getzola/zola/releases) |
| Docs site generator, revisited | Astro 7.5 and Starlight 0.43 (December 2026): static output, TOML front matter, Pagefind built in; Zola has no bundler or test runner for an interactive landing page | Astro with Starlight for the site (17.1, [ADR 0013](docs/adr/0013-website-on-astro-and-starlight.md)) | [Astro](https://astro.build), [Starlight](https://starlight.astro.build), [Starlight 0.39](https://astro.build/blog/starlight-039/) |
| Docs search | Pagefind 1.5 (Rust): static, chunked index, per-language indexing from the `lang` attribute, new Component UI | Pagefind for search (17.1) | [Pagefind](https://pagefind.app), [multilingual](https://pagefind.app/docs/multilingual), [crate](https://docs.rs/crate/pagefind/1.5.1/source/src/output/mod.rs) |
| Docs for AI tools | `llms.txt` (index) and `llms-full.txt` (content); spec v2 in August 2026; versioned files per docs version as done by Open MPI; adoption uneven but cheap | Publish both per version, with Markdown copies of pages (17.4) | [llmstxt.org](https://llmstxt.org/), [Open MPI](https://docs.open-mpi.org/en/main/_sources/developers/llm-friendly-docs.rst.txt), [Context7 guide](https://context7.com/guides/llms-txt-documentation-platforms) |
| AI integration | MCP specification 2026-07-28: stateless Streamable HTTP, no session handshake, input from the user through repeated requests; tool annotations are hints that clients must not trust from unknown servers. KIP-1318 (under discussion) plans a Kafka MCP server with read, mutate and destructive tools, prefix scopes, dry runs, and signed approvals given out of band | MCP server and diagnosis engine in M3, with its rules enforced by the broker (5.12) | [MCP 2026-07-28](https://blog.modelcontextprotocol.io/posts/2026-07-28/), [tool annotations](https://blog.modelcontextprotocol.io/posts/2026-03-16-tool-annotations/), [KIP-1318](https://cwiki.apache.org/confluence/display/KAFKA/KIP-1318%3A+Model+Context+Protocol+%28MCP%29+Server+for+Apache+Kafka) |
| Docs hosting | Cloudflare recommends Workers static assets for new projects (Pages is still supported); static asset requests are free; `_headers` and `_redirects` work with static assets (up to 2,100 redirects); preview URLs are `<version>-<worker>.<subdomain>.workers.dev` and get `noindex` automatically; since September 2026 they can be served on a custom domain instead, without the automatic `noindex` | Cloudflare Workers static assets on the free plan (17.1) | [Workers vs Pages matrix](https://developers.cloudflare.com/workers/static-assets/compatibility-matrix), [headers](https://developers.cloudflare.com/workers/static-assets/headers/), [redirects](https://developers.cloudflare.com/workers/static-assets/redirects/), [preview URLs](https://developers.cloudflare.com/workers/configuration/previews/), [previews on custom domains](https://developers.cloudflare.com/workers/previews/custom-domains/) |
| Self-update | dist's installers can include a standalone updater backed by the `axoupdater` library, which reads install receipts written by dist; still marked experimental | `deras upgrade` only for installer-based installs; package-manager installs get the right command instead (18.3) | [dist updater](https://axodotdev.github.io/cargo-dist/book/installers/updater.html), [axoupdater](https://docs.rs/crate/axoupdater/latest) |
| Update metadata security | The Update Framework defines rollback and indefinite-freeze attacks; real clients have shipped bugs in exactly these checks (go-tuf CVE-2022-29173, Rust `tough` GHSA-76g3-38jv-wxh4) | Signed manifest with serial and expiry, tested against these cases (18.2, 18.5) | [TUF security](https://theupdateframework.io/security/), [TUF spec](https://theupdateframework.io/specification), [CVE-2022-29173](https://nvd.nist.gov/vuln/detail/CVE-2022-29173), [GHSA-76g3-38jv-wxh4](https://cve.circl.lu/vuln/ghsa-76g3-38jv-wxh4) |
| Update checks in servers | Grafana's `check_for_updates` only sends a GET for the latest version, separate from usage reporting; users asked for such checks to be easy to disable because they fill firewall logs | Plain GET of a static file, no identifiers, one setting to disable, one request per cluster, routed through the egress policy (18.3) | [Grafana option](https://mynixos.com/nixpkgs/option/services.grafana.settings.analytics.check_for_updates), [GitLab issue](https://gitlab.com/gitlab-org/gitlab/-/issues/33618) |
| Versioning in major version zero | SemVer 2.0.0: major version zero is for initial development; Cargo treats every `0.0.x` as incompatible, treats `0.x` minor bumps as incompatible and `0.x.y` patches as compatible, and updates to the newest compatible patch automatically | One `0.0.x` release per milestone from M1, breaks allowed with upgrade notes; `0.1.0` as the first compatibility promise after the criteria in 12.2; no 1.x in the plan (12.1) | [SemVer 2.0.0](https://semver.org/spec/v2.0.0.html), [Cargo SemVer compatibility](https://doc.rust-lang.org/cargo/reference/semver.html) |
