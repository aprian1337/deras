# 0014. The Rust SDK runs on tokio, sends each partition from one queue, and is tested against an embedded node

- Status: Accepted
- Date: 2026-12-25
- Issue: #184

## Context

PLAN 5.17 says what the SDK does and lists its options. It leaves open what it runs on, how it keeps its promises when connections break, and how it is tested. Three things about the server decide much of the answer:

- A node has a port that every shard shares and a port for each shard (ADR [0012](0012-serving-requests-across-shards.md)). A client that reaches a shard directly saves a hop. Behind a container's port mapping or a load balancer only the shared port may be reachable.
- A partition remembers the last 5 batches of each producer (ADR [0011](0011-idempotent-producer.md)). A batch sent again is recognized only while the server still has it, and only if it carries the sequence it had.
- A subscription gets batches as long as it has credits, in records and in bytes (ADR [0007](0007-native-protocol-v0.md)).

## Decision

**The SDK runs on tokio.** Applications that would use it already do, and a library that brought a runtime of its own would run a second one beside theirs. The rule that the data plane stays off tokio is about the server; the SDK shares `deras-proto` with it and no runtime code.

**One connection per shard, found through metadata, with the shared port as the way out.** Requests go to the port of the shard that owns the partition. If that port cannot be reached, the client uses the shared port, and the server forwards what arrives at the wrong shard. A subscription is not forwarded, so the client opens connections to the shared port until one lands on the right shard. Some systems, macOS among them, give every connection to one shard, so after 32 in a row to another shard the client stops, and tries the shard's own port again. Every error that says a partition moved, and every failure to reach a node, makes the client read the metadata again.

**Every partition a producer writes to has one queue and one task.** The task owns the partition's order: which batches are full, which are on their way (at most 5), and what sequence each has. Its rules are a state machine without I/O, checked by a property test against a model of the server that loses, repeats and reorders requests and answers:

- A batch keeps its sequence while it may have been written. It gets a new one only when the server's answer proves that it was not.
- A batch that arrived before the one it follows is refused with a gap. It is sent again as it was, and the gap is an error only if the batch was sent after everything before it had been confirmed.
- Once a batch is given up, the producer cannot know whether it was written. It asks for a new identity, and what follows starts at sequence 0 of that.

**A record's fate always reaches the caller.** `publish` waits for it, `enqueue` returns a future of it, and what `send` loses goes to a callback, to the next `flush`, and into the metrics. Retries stop at the record's delivery timeout, never later.

**A consumer grants what it has room for.** Each partition's credit is what the consumer may hold, less what it holds and what is on its way, so memory is bounded by the budget whatever the application does. The budget of a client is shared among its consumers in proportion to what each asks for. The position is that of the last record the application took, and a lost connection continues from there. Storing it is the application's part until consumer groups arrive in M2.

**The embedded node is the server's own code, started another way.** `deras-embedded` runs the same shards on threads of the host process. What a process of its own may do and a guest may not is left out: no signal handlers, no pinning, no panic hook, no output. It keeps its streams in memory with the storage tests' file system, or in a directory. The SDK's tests and every example in its documentation run against it, so an example that stops working fails the build.

**The crash tests of a node use the SDK.** `deras-crash server` publishes with it through kills and power losses, and reads everything back after each one. Directory changes that no sync covered are taken back after a power loss, which LazyFS does not do, so a missing directory sync is found too.

## Alternatives

- **A runtime-independent SDK.** It would need its own traits for sockets, timers and tasks, and every user would have to choose. It can come later if someone needs it; the producer's rules and the decoding already have no I/O in them.
- **One queue per connection instead of per partition.** Fewer tasks, but one slow partition holds up the others on its shard, and moving a partition means taking its batches out of the middle of a queue.
- **Always the shared port.** Simpler, at the price of a hop between shards each way for most requests (ADR 0012).
- **A mock server for the SDK's tests.** Faster by a few milliseconds, and it would agree with whatever the SDK believes about the server.

## Consequences

- The SDK depends on tokio 1. The server does not.
- `deras-embedded` cannot be published while the server's crates are not, so tests outside this repository depend on it by its Git address, or use `deras-testcontainers`.
- A request can outlive the producer's patience: a batch that was given up may still be written later, by a server that was only slow. The caller was told that its fate is unknown. If it publishes the record again, there can be two. Raising the producer's epoch on the server before going on would close this, and is left to the transactions work in M7.
- A batch is at most 16 MiB less its frame, the protocol's default limit, although a stream's `max_message_bytes` can be set higher.
