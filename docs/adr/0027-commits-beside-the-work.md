# 0027. Commits run beside the shard's work

- Status: Accepted
- Date: 2027-01-01
- Issue: #229

## Context

A shard worked in steps: take what arrived, append it, write and sync every partition that was appended to, answer. The writes of a step went out side by side, but the step waited for the slowest of them, and the shard did nothing else meanwhile.

With a queue filled as fast as 8 producers could, 1 KiB messages and every message synced, a shard's thread used 58 to 60 % of its CPU. The rest of the time it waited for the disk, while messages for other partitions, acknowledgements and consumers with room waited for it. On a file system in memory, where nothing waits, the same build took a fifth more messages.

### How others do it

- Databases with [group commit](https://wiki.postgresql.org/wiki/Group_commit) let one flush cover all the transactions that wait for it. What arrives while it runs is covered by the next one, so the slower the disk, the larger the groups.
- [NuRaft](https://github.com/eBay/NuRaft/blob/master/docs/parallel_log_appending.md) can append to the leader's disk while it replicates the same entries. It asks that the write does not block the thread and that the log store says up to where it is durable.
- A [study of io_uring in databases](https://arxiv.org/html/2512.04859v1) found that the gain comes from work that overlaps with the I/O, and that larger batches past a point only add latency.

## Decision

**A partition leaves with its commit, and the shard goes on with the others.**

- When a partition has something to write, the shard moves it, with its log and its share groups, into a future of its own that writes and syncs it. The future hands it back when it is done. Nobody else can reach the partition meanwhile, so nothing needs a lock, and the borrow checker proves it.
- Work that arrives for a partition that is away waits in a queue of that partition, in order. Once it is back, its answers and pushes go out first, then the work that waited is done, and the next commit covers all of it. This is group commit for each partition by itself.
- The queues count against the limit on queued operations, so a slow disk still makes the node take in less, not grow.
- At most 32 partitions of a shard are away at once. When more are due, they take turns.
- What concerns all partitions waits until all are back: a change of the metadata, opening and closing partitions, and stopping. Retention and the scrubber come back to a partition that is away.
- Nothing is answered or handed to a consumer before it is written, as before.

On the same machine, in pairs of runs one after the other, the full queue went from 465,000 to 520,000 messages a second to 565,000 to 572,000. Latency at 5,000 and 10,000 messages a second stayed within the spread of the runs.

## Alternatives

- **Two steps at a time per partition**, one that writes and one that collects. Consumers could read a partition while it writes. Rejected for now, because the log and its share groups would need two views of their state, and the partitions that wait are few once commits are apart.
- **A thread for the disk.** The shard would never wait, but each write would cross threads twice, and `io_uring` already does this work without one.
- **Larger batches from the clients.** It hides the wait behind more latency.

## Consequences

- A shard makes more and smaller steps. At low rates, where the disk answers before anything else arrives, it uses up to a fifth more CPU than with a commit for all.
- A commit allocates its future and its entry, two small allocations for each write to the disk, and none for a message.
- The simulator can make syncs slow (`slow_syncs`), so that clients, crashes and other partitions meet a partition that is away.
- If reads of a partition that is busy writing turn out to wait too long, two views of a partition are the next thing to look at.
