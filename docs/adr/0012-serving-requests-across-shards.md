# 0012. Serving requests across shards: sessions ask, shards answer over bounded rings

- Status: Proposed
- Date: 2026-12-24
- Issue: #88
- Amends: the produce path in [0007](0007-native-protocol-v0.md), which now changes a produced body in one case, and the subject filter of 0007, whose syntax this ADR fixes

## Context

A node runs one shard per core, each a single-threaded runtime (ADR 0003). Every shard accepts connections on a port all shards share, so the kernel hands a client to any shard, and on a port of its own, for clients that route to the shard serving a partition (ADR 0007). Each partition is served by exactly one shard, which owns its log, caches and waiting requests. The node's streams live in one metadata log (ADR 0009).

So a request often reaches a shard that does not serve what it names: a client on the shared port, a client whose metadata is stale, or a `Fetch` across partitions on several shards. And a stream change made on one shard must reach every other shard before the client is told it is done.

Facts this decision relies on:

- Rule 2 of `CLAUDE.md`: no locks and no `tokio` in the data plane; shards talk by message passing only. Rule 5: every queue is bounded and has a backpressure path. Rule 4: no allocation on the produce and fetch hot path.
- The session code that parses frames and builds answers is sans-I/O (ADR 0002), so the simulator can run it. What it needs done must therefore come out of it as values, not as calls into a runtime.
- ScyllaDB and Redpanda, both thread-per-core on Seastar, forward a request to the owning core over per-core-pair queues and answer the client from the core it reached (Seastar's `smp::submit_to`). Redpanda bounds each queue and refuses past it.
- `Subscribe` holds a stream of pushes open for a long time. Forwarding each push would put every pushed byte on a ring and keep two shards busy for one consumer.

## Decision

**A connection's session never touches a partition. It emits work, each piece naming the shard that serves it; the shard it runs on hands the work to its own storage task or puts it on a bounded ring to the shard that serves it, and the answer comes back the same way. Stream changes run one at a time on shard 0.**

### Work and answers

- The session (`deras-server::conn`) turns each request into pieces of work: one per partition for `Produce` and `Fetch`, one for each change. Each carries a reference to its slot, so an answer that arrives after a deadline or cancel finds its slot gone and is dropped.
- Each shard runs a storage task that owns its partitions (`engine::Partitions`), the metadata task on shard 0 owns the node's streams (`engine::Meta`), and a third task takes what the rings bring. All three are sans-I/O engines driven by small loops, so the in-process `engine::Local`, the simulator and the tests run the same code without rings.
- A shard keeps a mailbox per connection. Answers go there, from its own storage task or from the rings, and the connection hands them to its session.
- A connection that finds its next read or write ready at once, and the storage task after a round that leaves work, let the shard's other tasks run before they go on. On the polling driver a read or write the socket can take finishes at once, so without this a busy client would keep its shard from everything else, the watchdog's heartbeat included.

### Rings

- Every ordered pair of shards has two lock-free rings: a call lane and a return lane. A ring's slots shrink as shards grow (`8192 / shards`, from 32 to 1024).
- A shard keeps no more answered calls in flight to another shard than a ring holds. Every answer therefore fits on the return lane; finding it full is a bug, asserted. A call past that, or onto a full call lane, is refused at once with `server_busy` and `retry_after_ms`. Nothing waits without a bound.
- A request is forwarded at most once: the shard that receives it serves the partition. The answer carries `shard_hint`, so a smart client connects to the right shard next time.
- `Subscribe` is not forwarded. On the wrong shard it is refused with `wrong_shard` and `shard_hint`, and the SDK reconnects to the shard's own port. Pushes never cross a ring.
- A `Fetch` that waits cancels its watches on every shard once one fires. A cancelled watch is answered at once, so every watch is answered exactly once and the count of calls in flight stays exact.

### Stream changes

- Shard 0 makes one change at a time: it writes the metadata log, has each shard open, reopen or close its partitions and waits for each to acknowledge, then gives every shard the new view, and only then answers. A client that hears its stream was created can produce to it on any shard; one that hears it was deleted finds no shard still serving it.
- A view is an immutable snapshot shared by reference between shards. The offsets it publishes per partition are atomics written only by the serving shard.
- At startup shard 0 opens the metadata log and tells every other shard what it serves. Every shard opens its partitions before the node reports ready.

### Time and buffers

- Every shard counts time from one epoch, set before the shards start, so a deadline or a watch carried to another shard means the same instant there.
- A shard's sessions and storage task share one pool of buffers. A buffer handed to another shard comes back with its answer, so pools stay balanced. Only a forwarded call allocates: its envelope on the ring.

### Produce and fetch

- `acks=leader` and `acks=quorum` both answer once the batch is synced; on one node the quorum is the leader. `acks=none` answers nothing and must set `no_reply`.
- For a stream whose `timestamp_type` is `append`, the node stamps each produced batch with its time: it sets the log-append-time attribute and `max_timestamp` in the body, then recomputes `body_crc` and `header_crc`. This is the one change Deras makes to a produced body; ADR 0007 said the body is never touched. Records are not re-encoded.
- A subject filter is one or more subject patterns separated by commas, such as `orders.eu.*,orders.us.>`, each with the rules of `deras_proto::subject`, at most the limit of `SubjectFilter`.
- A push holds the whole batches that the record credit covers, and always at least one, as ADR 0007 allows: a push may overshoot by one batch.

## Alternatives

- **Hand the connection to the shard that serves its partition**, by passing the socket. One hop fewer per request. Rejected because a connection names many partitions, often on several shards, and a socket cannot be split between them.
- **Forward subscriptions too.** Simpler for clients. Rejected because every push would cross a ring and keep two shards busy for one consumer, for the life of the subscription.
- **A lock around each partition, shared by all shards.** No rings. Rejected by rule 2, and because contention on a hot partition would grow with the core count.
- **A copy of the metadata on every shard, changed by each.** No change ever waits for shard 0. Rejected because a change then needs agreement between shards, which is what the metadata log on shard 0 already gives for free on one node, and what the controller does in M4.
- **Unbounded channels between shards.** Never refuse. Rejected by rule 5: a slow shard would grow every other shard's memory.
- **Leave produced bodies untouched and keep the append time beside the batch.** Keeps ADR 0007 as written. Rejected because a Kafka client reads the timestamp from the body, and a second place for it would need a new format.

## Consequences

- A request on the wrong shard costs one hop each way and one small allocation, and its answer names the right shard. A client that follows the hints pays it once.
- Work past a shard's queue or a ring's slots is refused with a retryable error, and the SDK backs off (PLAN 16.3). The node holds no unbounded queue.
- A stream change waits for every shard, so a stuck shard delays changes. The metadata task waits at most about 5 seconds for room on a ring, then refuses the open or close it could not send.
- The `deras-sim` scenario runs clients against a node built from the same engines under network faults, and `crates/deras-server/tests/serve.rs` runs every M1 API against the real binary.
- Revisit when M4 places replicas on several nodes: forwarding then also crosses the network, and shard 0's role moves to the controller.
