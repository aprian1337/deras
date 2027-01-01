# M1 targets, practices, and gaps

What milestone M1 (a single node, which ships with M2 as `0.0.2`) has to reach before it ships, how each number is measured so anyone can repeat it, what the closest comparable systems do in each area, and where Deras stands today. It was written on 2026-12-15 against `main` at `9f7b66d`.

[PLAN.md 8.1](../../PLAN.md#81-targets) sets the targets for the stability track, most of them for three nodes. M1 ships one node and its exit criteria only ask for W1, W2, and W3 numbers to be recorded. This file sets the bar those numbers have to clear. `deras-bench` (#187) measures them. The results so far are from a small virtual machine with two CPUs for the node and are published with their configuration and raw histograms on the [benchmark page](../../site/content/docs/how-it-works/benchmarks.md); a bar counts as met or missed only once the reference machine has run it.

## Targets

One node with default settings: `fsync=per-batch`, `acks=leader` (on one node the same as `quorum`), compression off unless a row says otherwise. Workloads are the ones in [PLAN 9.3](../../PLAN.md#93-workloads).

| Metric | M1 bar | Stability target (PLAN 8.1) | On `main` today | Measured by |
|---|---|---|---|---|
| Write throughput, W1 (1 KiB, 100 partitions, 16 producers, 16 consumers) | At least 80% of the disk's sequential write bandwidth (fio baseline below), with at most 8 shards, consumers keeping up | Saturates the disk with at most 8 cores | 570 MB/s, a quarter of what the disk writes by itself (2,575 MB/s), with 2 shards at 1.0 of their 2 CPUs and the load on the other 2; consumers keep up | `cargo xtask bench` (#187) |
| Small messages, W3 (100 B) | At least 2.5 million messages/s ingested | At least 5 million | 2.1 million messages/s with 2 shards at 0.6 CPUs; the load generator's 2 CPUs are the limit | `cargo xtask bench` (#187) |
| Produce-to-ack latency, W2, at every rate up to 50% of W1 peak | p50 at most the disk's fio sync p50 plus 0.3 ms; p99 at most 3 ms; p99.9 at most 6 ms; p99.99 at most 20 ms | Three nodes: p99 at most 5 ms, p99.9 at most 10 ms | At 50 MB/s p50 0.98 ms, p99 3.7 ms, p99.9 20 ms; at 200 MB/s 2.3, 19 and 44 ms | `cargo xtask bench` (#187); #197 for the gap |
| End-to-end latency (produce to consume), same conditions | p99 at most 5 ms | Three nodes: p99 at most 8 ms | p99 3.7 ms at 50 MB/s and 19 ms at 200 MB/s | `cargo xtask bench` (#187); #197 for the gap |
| Restart after `SIGKILL` under load, 1 TiB in 1,000 partitions | Serving within 10 s; recovery reads at most 1 MiB per partition plus its index files | Serving within 10 s | Recovery reads only the active segment past its last recovery point: at most 670 KiB measured, bound 704 KiB, plus index files (ADR 0010, ADR 0017) | #80, #160, #161 |
| Restart after a clean stop, same data | Serving within 2 s | | No batch read: 7.4 KiB to 27.7 KiB of headers and trailers (ADR 0010), checked through the server (#160) | #80, #160 |
| Acknowledged writes lost in crash and power-loss runs | None | None | None in the simulator (torn writes and failed fsync; a lost or misdirected write is reported as damage unless it was the last one before the crash, ADR 0017) in kill and LazyFS power-loss runs of the partition log on ext4 and XFS, both drivers (`deras-crash`, #183), nor in those of a whole node with clients of the SDK, which now also take back directory changes that were not synced (#184) | #79, #80, #121, #161, #183, #184 |
| Idle memory, defaults | At most 100 MiB RSS | At most 100 MiB RSS | 3.0 to 3.3 MiB with 4 shards, no storage loaded; checked on every pull request by Resource budgets | #123 |
| Memory under W1 | Peak RSS within the configured cache and buffer limits plus 10% | | 452 MiB at the highest rate consumers keep up with, against limits of 3,840 MiB, which it nears only while consumers are far behind; checked after each merge | `cargo xtask bench run --check-memory`, after each merge (#187) |
| Time to ready, empty data directory | At most 200 ms from exec | | About 3 ms; checked on every pull request by Resource budgets | #123 |
| Write amplification at W1 (bytes written to disk / logical bytes) | At most 1.2; reported for every W2 rate | | 1.05; at W2 3.3, 1.5 and 1.1 for 50, 200 and 500 MB/s | `cargo xtask bench` (#187) |
| Allocations per produce or fetch, steady state | Zero | Zero (architecture rule 4) | Zero on every pull request, by DHAT in the Instruction counts check: a connection's round (`deras-server` `connection`), a shard's produce, commit and fetch with filters (`engine`), the partition log's append, commit and tail read (`deras-storage` `hot_path`), checking a batch with each codec (`deras-proto` `batch`), and applying a subject filter (`deras-core` `subject`) | #183 |
| Polling driver, W1 | At least 60% of the io_uring throughput; same p99 bar at 50 MB/s | | 651 MB/s at W1, no slower than io_uring, with the same CPU; p99 4.1 ms at 50 MB/s with 8% more CPU | `cargo xtask bench` (#187) |
| Instruction counts of hot paths | No pull request raises one by more than 2% | Same | Enforced in CI | Instruction counts check |

### Why these numbers

- **Throughput is set against the disk, not in MB/s.** Absolute numbers depend on the device: in Confluent's 2020 OpenMessaging Benchmark run, the disks themselves topped out near 655 MB/s per node and Kafka peaked at 605 MB/s, without fsync. A bar relative to a fio baseline on the same machine is reproducible anywhere and still shows whether the broker wastes the disk. Apache Iggy, the closest architectural peer, reports about 1 GB/s per node with an fsync per batch.
- **The latency floor is the disk's own sync time.** A broker that syncs before acknowledging cannot answer faster than `fdatasync` returns, so p50 is bounded by the measured sync latency plus a fixed software budget. Redpanda delays writes "a couple of milliseconds" to share one flush, and BookKeeper waits up to 2 ms by default to group journal writes. Deras groups whatever arrived during the previous flush and adds no wait (#79), which is why 0.3 ms of software time is enough.
- **p99 at most 3 ms on one node** leaves the replication round trip room under the three-node target of 5 ms. Iggy's own numbers show what a missing bar hides: before its rewrite, with 16 producers at 1 GB/s, p99 was 3.01 ms but p99.99 was 86 ms, so the table bounds p99.99 too.
- **W3 is half the stability target** because the performance pass against PLAN 8.1 is scheduled for M5. As a budget: 5 million 100-byte messages per second on 8 shards is 625,000 per shard, so everything a message costs end to end (network, decode, append, sync share, fetch) has to fit in 1.6 µs of one core.
- **Memory.** Redpanda requires at least 2 GB of memory per core. Deras keeps its own caches with explicit limits (PLAN 5.4), so idle memory stays small and memory under load is the sum of configured limits.
- **Recovery must not grow with data.** Kafka's KIP-831 notes that log recovery after an unclean shutdown "might take hours or days" on a broker with many logs. Deras validates only what can be torn (PLAN 5.4); the bar measures bytes read, so a regression shows as a number and not only as a slower start.
- **Write amplification.** With `O_DIRECT`, the last partial block is rewritten on every sync (PLAN 5.4). At a low rate with small batches, a sync can rewrite a 4 KiB block to add 1 KiB of data, so amplification near 4 is expected at the lowest W2 rates. Under load, group commit should bring it close to 1; the bar applies at W1, and the low rates are reported.

## How to measure

Every published number follows [PLAN 9.2](../../PLAN.md#92-fairness-rules). For M1, which compares Deras with its own targets and not with other systems yet:

1. **Machine.** The single-node reference from [PLAN 9.5](../../PLAN.md#95-environments): the documented bare-metal machine or one `i4i.4xlarge`-class instance with local NVMe. Record the CPU model, core count, memory, kernel, file system and mount options, disk model and firmware, the output of `deras tune` and its `io-profile.toml`, and the I/O driver the node chose.
2. **Disk baseline**, on the data directory's file system, before every run:

   ```sh
   # Sequential write ceiling
   fio --name=seq --filename="$DATA_DIR/fio.test" --size=32G --rw=write --bs=1M \
       --direct=1 --ioengine=io_uring --iodepth=32 --runtime=120 --time_based
   # Sync latency: report the sync p50 and p99
   fio --name=sync --filename="$DATA_DIR/fio.test" --size=4G --rw=write --bs=4k \
       --direct=1 --ioengine=psync --fdatasync=1 --runtime=60 --time_based
   ```

3. **Load.** Open loop at fixed rates, latency measured from each message's intended send time so coordinated omission cannot hide a stall (wrk2 shows a 1.4 s server pause reported as a 6 ms p99 when it is not corrected). HDR histograms with 3 significant digits, plus a per-second time series. Clients run on a separate machine; the laptop profile pins them to separate cores and is never published as a comparison.
4. **Run shape.** 5 minutes of warm-up, a 30-minute window, three repetitions, median reported with minimum and maximum. The laptop profile uses 30 s and 2 minutes.
5. **Peak throughput** is the highest producer rate at which consumer lag stays bounded over the window. Closed-loop maximums are reported separately and labeled.
6. **Memory** is read from `VmRSS` and `VmHWM` in `/proc/<pid>/status`. **Recovery** is the time from exec to the `ready` line and `read_bytes` from `/proc/<pid>/io`, after `SIGKILL` during W1 at 200 MB/s.
7. **Report** everything in [PLAN 9.4](../../PLAN.md#94-metrics-reported) (throughput, every latency percentile up to max, CPU per node, RSS, write amplification, network bytes, errors), plus the two fio baselines, `deras config show --effective`, the commit, and the raw histogram logs.

Runs start from one command, `cargo xtask bench run W1`, which measures the disk first (a sequential write, and a block with a sync, both past the page cache, as `deras tune --disk` does). On the machine above, fio agreed on the sync, 41 µs against 43, and wrote 1,975 MB/s in sequence against 2,575, on a disk whose speed varies that much between runs. Then `cargo xtask bench publish DIR` writes the page and the README from the results.

## Practices by area

Each practice names the system it comes from, and where Deras stands: **done**, an open issue, or a gap filed by this review.

### Storage format and crash recovery

| Practice | Evidence | Deras |
|---|---|---|
| Every batch carries a checksum and its own partition, offset, and term, so misdirected and stale writes are detected | TigerBeetle stores checksums apart from data and hash-chains them; protocol-aware recovery (FAST '18) | Done: ADR 0006, #77 |
| A sealed segment records where it ends | A cut at a batch boundary is otherwise invisible | #112 (PR #113, ADR 0008) |
| Recovery validates only what can be torn, so start time does not grow with data | Kafka KIP-831: recovery can take hours or days | Done: ADR 0010, #80 |
| A new or renamed file is followed by a sync of its directory | ALICE (OSDI '14) found 60 crash vulnerabilities in 11 applications, many in exactly these steps | Done: ADR 0006; checked by the simulator, and on real file systems by the power-loss runs, which take back every directory change no sync covered. A run with the directory syncs removed must fail (#184) |
| Corruption is never read as the end of the log | Jepsen NATS 2.12.1: corrupted files made nodes delete a stream | Done: ADR 0010, #80. Damaged ranges are reported and refused; the scrubber finds them early |

### Durability and fsync

| Practice | Evidence | Deras |
|---|---|---|
| Sync before acknowledging, by default | Redpanda can only run with `acks=all` and an fsync after every batch; BookKeeper defaults to `journalSyncData=true`. Kafka never flushes by default (`log.flush.interval.messages` is Long.MAX_VALUE) and relies on replication; NATS syncs every two minutes and lost 131,418 of 930,005 acknowledged messages in a simulated power failure | Done: `per-batch` default (#79) |
| Group commit without an added wait | Redpanda debounces writes for a couple of milliseconds; BookKeeper waits up to 2 ms | Done: batches that arrive during a flush share the next one (#79) |
| A failed fsync is fatal for the replica | PLAN 5.18 item 1 | Done: the log is poisoned until reopened (#79) |
| A full disk refuses writes and keeps serving reads | PLAN 5.18 item 5. etcd raises a `NOSPACE` alarm and accepts only reads and deletes until space is freed; Kafka marks a log directory offline on an `IOException` and the broker stops when every directory is offline | Done in storage (#81): writes stop under a 5% reserve, or when the file system refuses one, with a retryable error naming the disk; the unflushed batch is discarded and the segment stays whole. Server wiring, metrics and the `storage_full` code: #155, after #85 and #88 |
| Tested against power loss on a real file system | LazyFS (VLDB '24) found lost and torn writes in etcd, ZooKeeper, LevelDB, and Redis | Met for the partition log: `deras-crash` under LazyFS, lost and torn writes, ext4 and XFS, on every storage pull request and nightly (#183); a run with the data syncs removed must fail. The same for a whole node (#184) |

### Subject matching

| Practice | Evidence | Deras |
|---|---|---|
| Dot-separated tokens, `*` for one token and `>` for the rest, matched in a trie | NATS subjects and its sublist | Done: #84, with byte and token limits |
| Matching cost measured, not guessed | | Done: checking 32 subjects costs 8,153 instructions (Gungraun). A match cache only if a profile asks for it |

### Batching and compression

| Practice | Evidence | Deras |
|---|---|---|
| Producers batch with a short linger by default | Kafka 4.0 changed `linger.ms` from 0 to 5 ms (KIP-1030), because a zero linger sends one message per batch under load | Done: the SDK's defaults are 5 ms and 1 MiB (#184) |
| Compress on the producer, store as sent, never recompress on the broker | Kafka record batch v2 | Done: #77; LZ4 by default, Zstd opt-in |
| Bound decompression before doing it | Decompression bombs | Done: ratio limit in #77 |

### Protocol

| Practice | Evidence | Deras |
|---|---|---|
| Requests reach the core that owns the partition, with no hop between threads | Redpanda and ScyllaDB shard-per-core | #88 |
| Version negotiation at the handshake, a version table per API, fuzzed decoders | Kafka ApiVersions | #87: `Hello` negotiates versions, the [protocol reference](../../site/content/docs/reference/protocol.md) lists each API's versions, and the `decode` and `message` fuzz targets cover frames and every message |
| Credit-based flow control, a deadline on every request, overload refused with a retryable error | PLAN 16.3 | Done: #88, and in the SDK #184: a slow consumer holds no more than its budget |
| Stored batches sent without decoding, zero-copy where the kernel allows | Kafka sendfile | #88 |

### Command line and terminal output

| Practice | Evidence | Deras |
|---|---|---|
| Results on stdout, everything else on stderr; `--output json` for scripts | Command Line Interface Guidelines (clig.dev) | Done: #185, with the real binary's output pinned by snapshots |
| Color only on a terminal and never with `NO_COLOR`; errors say what happened and how to fix it; distinct exit codes; help leads with examples | clig.dev, no-color.org | Done: [terminal output conventions](../terminal-output.md), implemented by `deras-term` (#127) |

### Configuration

| Practice | Evidence | Deras |
|---|---|---|
| One option table drives the file, environment, flags, validation, and reference docs | | Done: #89 |
| Every problem listed with its fix; nothing touched on invalid configuration | | Done: exit 78 |
| The parser is fuzzed | PLAN 10.1 | Done: the `config` fuzz target covers the file, the environment, and the command line in Fuzz smoke (#126) |
| The disk is measured once and the profile reused on identical hardware | Redpanda `rpk iotune`, ScyllaDB | Done: `deras tune --disk` (#185); nothing limits I/O by it yet |

### Packaging and releases

| Practice | Evidence | Deras |
|---|---|---|
| Signed archives with provenance, an SBOM, checksums checked by the installer | SLSA, Sigstore | Done: #95; an SBOM for each archive and for the image (#186) |
| Signed package repositories, never `trusted=yes` | | Done: ADR 0016 (#186) |
| Updates announced from one signed list that cannot be rolled back; nothing upgrades by itself | The Update Framework, rustup | Done: ADR 0015 (#185) |
| A hardened service unit with its exposure score checked | `systemd-analyze security` | Done: #98 |
| Reproducible release builds | PLAN 12.3 | Gap: #128 (M5) |

### Benchmarks

| Practice | Evidence | Deras |
|---|---|---|
| Open-loop load, corrected for coordinated omission | wrk2, HdrHistogram | Done (#187) |
| Configurations, versions, hardware, and raw histograms published with every number; durability tiers labeled | Vendor benchmarks are hard to compare: Confluent's 2020 run did not sync, and Redpanda's 2023 run compared different node counts | Done: PLAN 9.2, #187 |
| Targets relative to the hardware's own baseline | | This file |

### Testing

| Practice | Evidence | Deras |
|---|---|---|
| Deterministic simulation of the real state machines, with long runs every night | FoundationDB runs tens of thousands of simulations nightly; TigerBeetle VOPR | Done: 256 seeds per pull request, and 1.2 million new seeds every night (`nightly.yml`) |
| Continuous fuzzing | OSS-Fuzz | Fuzz smoke on pull requests; 30 minutes per target every night, with a corpus that grows between nights; applying to OSS-Fuzz is a maintainer step |
| Mutation testing | | Done on each diff, and every mutant of the storage, core, and protocol crates weekly |
| Crash and power-loss tests against real processes and file systems | ALICE, LazyFS | Done: runs of the partition log (#183) and of a whole node through the SDK (#184), on every pull request that can change them and nightly |
| The no-allocation rule is checked by a test | TigerBeetle static allocation | Done: DHAT in the Instruction counts check (#183) |
| Memory and start-up budgets are checked | | Done: `docs/quality/budgets.toml`, Resource budgets in CI, for an empty node, each empty partition, and a node under W1 (#187) |

## Gaps

| Gap | Why it matters | Where |
|---|---|---|
| A disk that confirms the last write before a crash and loses it | That write, though acknowledged, goes missing on one node with no more than a line that says how much was cut | Replication (M4), ADR 0017 |
| Release archives are not reproducible | Nobody can check a binary against its source | #128 |
| No reference machine for W1 to W3 yet | Results on shared CI runners vary by more than 30% (PLAN 9.7) | A maintainer decision |

## Exit check

Taken on 2026-12-25, with the numbers of the [published run](../../site/content/docs/how-it-works/benchmarks.md): a virtual machine with two CPUs for the node, not the reference machine.

| Bar | Result |
|---|---|
| Property, crash and simulator suites pass on `main` | Met |
| No acknowledged write lost in kill and power-loss runs | Met |
| Memory: idle, under W1, and time to ready | Met, and held in CI |
| Write amplification at W1, allocations, instruction counts | Met, the last two held in CI |
| Polling driver at W1 and at 50 MB/s | Throughput met; p99 missed like the bar for `io_uring` |
| W1 throughput against the disk | Open: two shards take a quarter of this disk. It needs the reference machine with 8 shards |
| W3, 2.5 million messages/s | Open: 2.1 million, where the load generator's two CPUs were full and the node's were not |
| W2 latency, p99 at most 3 ms | Missed: 3.7 ms at 50 MB/s and 19 ms at 200 MB/s. #197 has what the profile showed |

The roadmap asks M1 to record W1, W2 and W3, not to meet these bars, so 0.0.2 ships with the last three open. The numbers and what they do not say are on the site for anyone who decides by them. #197 closes the latency gap before the performance pass of M5.

## Order of the remaining M1 work

On 2026-12-24 the open issues were combined into six, each done in one pull request before the next starts:

| Issue | Holds | State |
|---|---|---|
| #183 | Storage on a running node (#121 storage half, #125, #155, #168) | Done |
| #184 | Rust SDK, embedded broker, crash tests of a node (#90, #91, #93, #121 server half) | Done |
| #185 | `deras` command line (#92, #99, #100) | Done |
| #186 | Linux packages and container image (#96, #97) | Done |
| #187 | Benchmarks and memory (#94, #134, #157) | Done |
| #188 | M1 documentation and exit criteria (#101, #102) | Done; a maintainer releases 0.0.2 with M2 |

Reproducible archives (#128) are in M5.

## Sources

- Confluent, [Benchmarking Apache Kafka, Apache Pulsar, and RabbitMQ](https://www.confluent.io/blog/kafka-fastest-messaging-system/) (2020): hardware, disk ceiling, 605 MB/s, p99 at 200 MB/s, OpenMessaging Benchmark method
- Redpanda, [Kafka with KRaft vs Redpanda](https://www.redpanda.com/blog/kafka-kraft-vs-redpanda-performance-2023) (2023) and [Fast and safe](https://redpanda.com/blog/fast-and-safe): fsync after every batch, write debouncing
- Redpanda, [Requirements and recommendations](https://docs.redpanda.com/current/deploy/redpanda/manual/production/requirements/): 2 GB of memory per core
- Apache Iggy, [Migration to thread-per-core with io_uring](https://iggy.apache.org/blogs/2026/02/27/thread-per-core-io_uring/) (2026): throughput and percentiles before and after, fsync mode
- Apache Kafka, [KIP-1030](https://cwiki.apache.org/confluence/display/KAFKA/KIP-1030:+Change+constraints+and+default+values+for+various+configurations) (`linger.ms` default), [KIP-831](https://cwiki.apache.org/confluence/display/KAFKA/KIP-831:+Add+metric+for+log+recovery+progress) (recovery time), [broker configuration](https://kafka.apache.org/42/configuration/broker-configs/) (flush defaults)
- Apache BookKeeper, [configuration reference](https://bookkeeper.apache.org/docs/reference/config): `journalSyncData`, `journalMaxGroupWaitMSec`
- Jepsen, [NATS 2.12.1](https://jepsen.io/analyses/nats-2.12.1) (2025): two-minute fsync default, lost writes, deleted streams
- Ramos et al., [LazyFS](https://www.vldb.org/pvldb/vol17/p3017-ramos.pdf) (VLDB 2024)
- Pillai et al., [All File Systems Are Not Created Equal](https://www.usenix.org/conference/osdi14/technical-sessions/presentation/pillai) (OSDI 2014)
- FoundationDB, [Simulation and testing](https://apple.github.io/foundationdb/testing.html)
- Gil Tene, [wrk2](https://raw.githubusercontent.com/giltene/wrk2/master/README.md): coordinated omission
- [Command Line Interface Guidelines](https://clig.dev/)
