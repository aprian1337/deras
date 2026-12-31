# 0018. Share groups: a journal of settlements beside each partition

- Status: Accepted
- Date: 2026-12-25
- Issue: #198
- Amends: the directory layout in [0006](0006-on-disk-format-v1.md), which gains a `share/` directory in each partition that has subscriptions; the metadata records of [0009](0009-node-metadata-log.md) and the API table of [0007](0007-native-protocol-v0.md), which gain subscriptions

## Context

A queue on Deras is a stream with a share group: any number of consumers take messages one by one, settle each one, and get back what was not settled in time (PLAN 4.2, 5.5). The log already holds the messages. What is missing is, per group and partition, which messages are done, which are out with a consumer, and which wait for another try, kept so that a crash neither loses a message nor hands out one that was acked.

Invariants 4 and 9 of PLAN 10.2 say what has to hold: a message is never acked twice, never lost, delivered at most `max_deliveries` times before it is dead-lettered, and never dropped without a counted reason.

Facts this decision relies on:

- Kafka's share groups (KIP-932) keep a window between a start and an end offset. A record that takes long holds the start in place, and once the window is full nothing after it is delivered. Its delivery count is written when a record is acknowledged, not when it is acquired, so a broker that crashes can deliver more often than the limit says.
- Hosted queues with a visibility timeout accept a delete with an old receipt as long as nobody else received the message since. Refusing it helps nobody: the work is done, and the message would only be done again.
- Quorum-queue brokers count a message given back by a consumer that shuts down as a failed delivery, which dead-letters healthy messages during a rolling restart. Later versions had to separate the two.
- Pulsar tracks delayed messages in memory per subscription, and the ledger that holds one cannot be deleted until it was delivered.
- An `fdatasync` on a data center SSD takes tens of microseconds, and one covers every partition's writes of a step that go out side by side (PLAN 5.4).

## Decision

**Each partition of a stream with subscriptions has a journal, a small log in `share/`, that records every step of every message for every group. The engine changes its state, writes the change, and only once it is durable does anything leave the node: a delivery, or a confirmed settlement.**

### The states of a message

| State | Meaning |
|---|---|
| Waiting | Not before a time: delayed by its producer, or by a retry's backoff |
| Available | Ready for any consumer |
| Acquired | Out with a consumer, under a lock that ends at a time |
| Dying | Rejected or out of deliveries; its copy is on its way to the dead-letter stream |
| Done | Acked, or archived with a reason that was counted |

Each message carries two counts: `attempt`, how often it was acquired, and how many of those were given back unused. Their difference is its **deliveries**, which the limit applies to.

| What happens | From | To |
|---|---|---|
| Acquire | Available | Acquired; `attempt` + 1 |
| `ack` | Acquired, or Available after its lock ran out | Done |
| `nack` | same | Waiting until its backoff ends, or Dying at the limit |
| `release` | same | Available; the delivery does not count |
| `reject` | same | Dying |
| `touch` | Acquired | Acquired, with a new lock |
| The lock runs out | Acquired | Available, or Dying at the limit |
| The copy in the dead-letter stream is durable | Dying | Done |
| Its time to live ends | Waiting, Available | Done, or Dying if the subscription keeps expired messages |
| The node restarts | Acquired | Available, or Dying at the limit |

A settlement names the message and the `attempt` it was handed out with. It counts if that is still the newest attempt and nothing else settled it, whether or not the lock has run out. Otherwise it is refused with `lock_lost`. So an ack that succeeds means that nobody will get the message again, and one that fails means that somebody may. That is what PLAN's `ack_confirm` promises, and it is why a consumer needs no other proof of ownership: a consumer that reconnects settles what it holds.

A message is delivered at most `max_deliveries` times, across crashes, because the acquire is durable before the delivery leaves. What a crash can cost is a delivery that was counted and never sent.

### Window and strays

- The **window** is a dense run of offsets from the group's start to where it has looked, one slot per message. A slot at the front that is Done moves the start.
- A **stray** is a message that is not Done and is kept on its own, by offset. A message becomes one when it has to wait for a time, and when it sits at the front of a full window. So neither a delayed message nor one that takes an hour holds back the messages behind it.
- At most `max_in_flight` messages are Acquired per partition (2,000 by default), and at most 100,000 are strays. A group at the second limit stops looking further until some are done, which its backlog shows.
- Messages that wait are delivered by reading them again from the log by offset, as a redelivery is. Nothing is copied to delay a message, and nothing scans the log for the ones due.

This replaces the timer stream of PLAN 5.5, for delays of any length up to 90 days. The price is that a segment stays on disk while a message in it waits. Retention can move the few live messages of an old segment to the end of the log when that begins to cost space (#201).

### Modes

- **`shared`**: any consumer gets any message. Those with room take turns, in an order that each partition draws for itself: with the same one everywhere, the next message of every partition would go to one consumer.
- **`key-shared`**: messages with the same key form a lane. A message is handed out only when every earlier one of its lane is done, or is out with the same consumer. When one goes back, the later ones of its lane that are out go back with it, uncounted, and settling them is refused. So no consumer works on a message of a key before the earlier ones are done with. A free lane goes to any consumer with room; there are no hash ranges to move when consumers come and go. Messages without a key are each a lane of their own.
- **`failover`**: the whole partition is one lane, and one consumer is active, the one attached longest. The others stand by.
- **`exclusive`**: as `failover`, and a second consumer is refused with `subscription_in_use`.
- `failover` and `exclusive` also take a cumulative ack, which acks everything out with the consumer up to an offset.

A dying message leaves its lane at once, since its fate is decided.

### Consumers and credits

A consumer attaches to one partition of a group with a request that stays open, as `Subscribe` does, on the shard that serves the partition. It says how many messages and bytes it can hold there. That is a capacity and not a sum of grants: the node knows what is out with each consumer, so nothing can leak, and the consumer may raise or lower it at any time. A message with no room is not pushed, but the consumer is told that some wait, so an SDK can move its capacity between partitions.

A consumer whose connection breaks keeps its locks, because it may still be working. One that closes in order releases what it holds.

### The journal

```
<partition directory>/
├── <the partition's segments>
└── share/                      a partition log (ADR 0006) with the same partition_uid
```

The journal is an ordinary partition log with 8 MiB segments and the stream's fsync policy, so it has the same recovery, checksums, and answers to a full disk. Each step of the engine appends one batch with one record, whose value is a list of changes:

```
Change: a tag (varint), then its fields. A range is the distance of its first
offset from the end of the range before (zigzag varint) and its length less one
(varint). A reason is 0 for none or its code plus 1, a text its length plus 1
and its bytes, or 0.

tag  name      fields                              effect
  1  group     subscription UID, 16 bytes          the changes after it are this group's
  2  create    start offset                        the group begins there
  3  delete                                        the group is gone
  4  acquire   range                               attempt + 1; Acquired
  5  ack       range                               Done
  6  put back  range, uncounted, due (ms or 0)     Available, or Waiting until due
  7  bury      range, reason, text                 Dying
  8  drop      range, reason                       Done, and counted under the reason
  9  start     offset                              everything below is Done but the messages listed
 10  snapshot                                      everything before it is replaced by what follows
 11  message   range, state, attempt, returned,    one message or a run of equal ones
               due, key, expires, reason, text
 12  about     range of one, key, expires          what a restart has to know of a message,
                                                   before anything else happens to it
```

- Locks are not written: a restart ends them all.
- The journal goes out side by side with the partition's own data, so a step still costs one round of syncs.
- When the journal starts a new segment, the engine appends a snapshot of every group in one batch and removes the segments that end before it. Opening reads from the last snapshot on, or from the start if there is none.
- A journal that cannot be read is an error that names it. The node serves the partition and refuses its subscriptions; it never starts a group over.
- A new journal is made in `share.new/` and renamed once it is on disk, so a crash leaves either no journal or a whole one. A `share/` without files is damage, not a new group.
- After a failed write the groups are read back from the journal, and what was about to leave is dropped. Consumers see locks run out.
- Reasons are `acked`, `rejected`, `max_deliveries`, `expired`, `removed` (retention took the message), and `purged` (somebody purged the subscription).

### Dead letters

A dying message is written to the dead-letter stream with the original key, value, headers and subject, and with `x-deras-origin-stream`, `-partition`, `-offset`, `-subscription`, `-deliveries`, `-reason`, and `-reason-text` when the consumer gave one. Only when that write is durable does the engine drop the message. A crash between the two writes it twice, never zero times. If the stream cannot take it, the engine tries again with a backoff, and the message stays Dying.

Creating a subscription creates its dead-letter stream, `<stream>.dlq` with one partition, if there is none. That stream captures no subject: only the node writes to it.

### Subscriptions in the metadata log

A subscription is an entry of its stream in the metadata log: a UID never used again, a name, a mode, a filter, where it starts, and settings. Creating one is answered once every partition has the group in its journal. A partition that finds a subscription its journal does not know creates the group; one that finds a group with no subscription deletes it. The mode never changes. Settings, the filter, and whether it is paused do, and a new filter applies to messages not yet looked at.

### Retention

Two stream settings join those of retention:

- `keep_unread` (default `true`): no limit removes a segment that a group still needs. With `false`, the limits win, and the messages lost to a group are counted as `removed`.
- `delete_acked` (default `false`, `true` for a queue): a sealed segment goes once every group is past it, whatever the limits say.

### Protocol

Eight APIs join the table of ADR 0007: `CreateSubscription` (13), `AlterSubscription` (14), `DeleteSubscription` (15), `DescribeSubscription` (16), `ListSubscriptions` (17), `Consume` (18), which attaches and is answered with pushes, and `Settle` (19), which settles ranges, changes a consumer's capacity, and is answered only if it asks to be, and `PurgeSubscription` (20), which drops a group's messages before a point of one partition, whether they wait or are out, and leaves the stream as it is. A push carries the ranges handed out, each with its attempt and deliveries, the time left on their lock, and batches cut to those messages.

## Alternatives

- **Write the state only when a message is settled**, as KIP-932 does. Saves the sync before a delivery. Rejected because a restart forgets the deliveries under way, so a message that crashes the node or its consumer comes back forever, which is what the limit is for.
- **A window without strays**, as KIP-932. Less code. Rejected because one message with a 12-hour lock, or 2,000 delayed ones, stops the partition.
- **A timer stream that stores delayed messages again and publishes them when due** (PLAN 5.5). Frees the segment. Rejected for now: it writes each delayed message three times, needs an exactly-once handover between two logs, and gives readers of the stream a second copy to skip. Moving live messages out of old segments gets the space back only where it matters.
- **One journal per group.** Simpler snapshots. Rejected because each group would add files and syncs to every partition.
- **One journal per shard.** Fewest syncs. Rejected because the state would not move with its partition, and one damaged file would stop every queue of the shard.
- **State in the partition's own log.** One log. Rejected because readers of the stream would have to skip it, and the partition log is the Raft log: offsets would have gaps.
- **Key ranges assigned to consumers**, as Pulsar's key-shared. Keeps a key on one consumer over time. Rejected because every join or leave moves ranges and has to wait for what is out, and a busy range cannot use a free consumer.
- **Sum-of-credits flow control**, as `Subscribe`. Rejected because a credit is lost with each message whose settlement is lost.

## Consequences

- A delivery costs one more sync than a push to a stream consumer. Syncs of all partitions of a shard run side by side and cover every message of a step, so the cost is latency, not throughput.
- A group's memory is about 48 bytes per message in its window and about 100 per stray, at most 100 KiB and 10 MiB per partition. A group that nobody uses takes less than 1 KiB, which a benchmark holds it to.
- Delays keep segments. The limits on strays and `max_in_flight` are what a group can fall behind by; its backlog and the age of its oldest message are reported.
- An ack after its lock ran out succeeds if nobody got the message since. A handler that is slower than its lock causes no second delivery on an idle queue.
- When clustering arrives, the journal is replicated by the Raft group of its partition, as PLAN 5.5 plans with `__share_state`, and its record value becomes a versioned format of its own.
- The model in `models/` explores the table above with crashes, lost and repeated settlements, and lock expiry; the engine is tested against it, and the `share-groups` simulation checks invariants 4 and 9 on the real one.
