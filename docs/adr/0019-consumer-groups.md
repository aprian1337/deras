# 0019. Consumer groups: the first partition coordinates, each partition keeps its offset

- Status: Accepted
- Date: 2026-12-25
- Issue: #200
- Amends: the modes and the journal of [0018](0018-share-groups.md), and the API table of [0007](0007-native-protocol-v0.md)

## Context

A consumer group reads a stream in order with several members. Each partition belongs to one member at a time, the group remembers how far it got, and when members come and go the partitions move. It is for work that needs the order of a partition and the speed of a stream; a share group ([ADR 0018](0018-share-groups.md)) is for work that needs neither.

What others learned:

- Kafka's first protocol lets one member compute the assignment and stops all of them for each change. A slow member holds up the group, and two members can disagree about who leads.
- KIP-848 moves the assignment to the broker and hands partitions over one by one. Members learn of changes from the answers to heartbeats, so each step of a handover waits for the next one, 5 seconds by default.
- Kafka keeps offsets and members of all groups in one internal topic. A commit goes to another broker than the data it is about, a hot partition of that topic slows every group on it, and retention of the data knows nothing of the offsets.
- An offset that is committed by a member that lost its partition sets the group back. Every system fences this with a number that goes up.
- NATS JetStream has no groups on a stream; people build them from filtered consumers and get no handover. Pulsar's failover subscription has the partition's order, and one consumer more than partitions stands idle in each.

## Decision

### A mode of a subscription

A consumer group is a subscription with the mode `group`. It has the name, filter, settings, pause, catalog entry and administration of any subscription, and a stream's subscriptions of all modes share their names. What differs is how messages go out: as a stream of whole batches to the partition's owner, as `Subscribe` sends them, with one committed offset per partition instead of a state per message.

It is created when its first member joins, if that member asks for it, or by hand.

### Who does what

- **The first partition of the stream coordinates its groups.** It knows the members, decides who owns what, and keeps the little of that which has to survive in its own journal. Groups of different streams are spread over the shards as their streams are. When partitions are replicated (M4) the coordinator moves with its leader.
- **Each partition keeps its own committed offset and owner**, in the journal that its share groups use. A commit goes where the data is, retention sees it without asking anybody, and a commit and a write to the same partition can become one transaction later (M7).

### Joining

A member connects to the shard of the first partition and sends `JoinGroup`, which stays open. It brings a member ID that it made up, 16 random bytes, and optionally an instance ID that stays the same when it is started again. The coordinator answers with a push that has the member's whole assignment: partitions, each with an **epoch**. It pushes again whenever the assignment changes, so nobody waits for a heartbeat to learn of it.

The member tells the coordinator what it holds with `GroupHeartbeat`: when it has taken or given up partitions, and otherwise every third of the session timeout.

A member is gone when it says so, when it was silent for `session_timeout_ms` (30 seconds), or when its connection ended and it did not come back within 10 seconds. A member with an instance ID gets the whole session timeout in every case, also when it closes in order, so that a restart moves nothing; the next one with that ID takes its place and its partitions.

### Epochs

The group has one counter. Each time a partition is given to a member, it gets the next number, so the epochs of a partition only go up.

- The owner attaches to the partition with `Subscribe`, the group and the epoch. The partition notes the epoch in its journal before it answers. From then on it refuses anything with a lower one with `member_fenced`, ends the push of the owner before, and starts at the committed offset.
- A commit carries the epoch, and counts only if it is the one of the current owner.

So whatever the coordinator and the members believe, a partition has one owner per epoch, and an owner that was replaced can neither read on nor commit. The coordinator only has to never use a number twice. It reserves 1,000 at a time in the journal of the first partition and starts after the reserved ones when the node restarts.

### Moving partitions

The coordinator computes a target: every member has as many partitions as the others, give or take one, and as many as possible stay where they are. It is a function of the members, the partitions, and who has them now.

It then moves toward the target one partition at a time:

| Partition is | Target says | What happens |
|---|---|---|
| Free | A | A's assignment gets it, with a new epoch |
| A's | A | Nothing; A does not notice that others move |
| A's | B | A's assignment loses it. It is free once A says it gave it up, or is gone, or `rebalance_timeout_ms` (60 seconds) is over |

While A gives a partition up, it finishes the records it is at work on, commits, and calls its `on_revoke`. B begins where A committed. The members whose partitions stay are not told anything.

After a restart of the node the coordinator knows no members. Members join again and say what they hold, with the epochs. For the first 10 seconds, or until everything is claimed, it gives each its own partitions back and nobody else anything. So a restart of the node moves nothing either. A member may claim a partition that it had lost before the restart without knowing it. The partition refuses its epoch, and it joins again without that claim.

### Committed offsets

`Commit` names the partition, the group, the epoch, and the offset to read next. The node answers when it is in the journal, under the stream's `fsync` policy. A committed offset never goes down by a commit: a lower one is answered with the one that stands. One past the end of the log is refused.

`SeekSubscription` sets the offset of a partition to a start, an offset or a time, down as well as up, and only while nobody reads the partition; otherwise it answers `subscription_in_use`. It also takes an epoch, so that a member from before cannot commit over it. With `dry_run` it only says where the offset would be.

For retention, what a group has not committed is unread, as with every subscription. So `keep_unread` and `delete_acked` mean the same for all of them. A group that has had no member for `expire_after_ms` (7 days) is deleted, so that one nobody runs any more does not hold a stream forever; `-1` keeps it. Only this mode has the setting: a queue keeps its messages whether or not anybody works on it.

### The journal

The changes of ADR 0018 get four more, for groups of this mode:

```
tag  name      fields                 effect
 13  committed offset                 the group reads on from there
 14  owner     epoch                  nothing below this epoch counts any more
 15  reserved  epoch                  the first partition only: epochs below this may be in use
 16  idle      time (ms) or 0         the first partition only: no member since then, or some now
```

### Protocol

`JoinGroup` (21), `GroupHeartbeat` (22), `Commit` (23) and `SeekSubscription` (24) join the table of ADR 0007, and `Subscribe` gets the group and epoch as an optional field. `DescribeSubscription` lists a group's members with what they own. Two codes are new: `member_fenced` (65), a newer owner has the partition or a newer instance the member's place; and `unknown_member` (66), the coordinator does not know the member, which has to join again.

### The SDK

`stream.consumer().group("billing")` builds a `GroupConsumer`. It takes the partitions it is given, and `recv` returns their records. What was handled is committed:

- `consume(handler)` handles the records of a partition one after the other, and the partitions side by side. It commits after the handler returned, together for all partitions once a second, when a partition is given up, and at the end. A record whose handler has not returned is never committed. One whose handler fails is tried again, and its partition waits.
- With `recv`, `consumer.commit()` commits everything that was returned, and `commit_through(&record)` one partition up to a record. Nothing is committed without it.
- `on_assign` and `on_revoke` are called with the partitions before the first and after the last record of each. A partition is not given up before `on_revoke` returned. With `recv`, the call after a record says that the application is done with it.
- When a partition was lost rather than given up, `on_revoke` says so, and its last records may be handled twice.

It is a type of its own rather than a `Consumer`, so that what makes no sense in a group, such as choosing partitions or positions, does not compile.

## Alternatives

- **An internal stream of offsets**, as Kafka. One log to replicate and compact. Rejected because a commit would go to another shard than the data, retention would have to ask, and exactly-once would need two partitions for every step.
- **Offsets in the metadata log.** Simplest. Rejected because every commit would wait behind the metadata of the node, on one shard.
- **A coordinator on the metadata shard.** One place to look. Rejected because it makes that shard the limit of every group and needs its own replication in M4.
- **Assignment by a member**, as the classic protocol. Lets an application choose. Rejected because it stops the group and trusts every client; an assignor on the server can get options later.
- **Heartbeats only**, as KIP-848. One kind of request less. Rejected because each step of a handover waits for a heartbeat, and shorter ones cost more than an open request.
- **A lease per partition and no coordinator**: members race for free partitions. Rejected because it neither balances nor hands over in order.
- **A separate kind of object beside subscriptions.** Rejected because it would have its own names, settings, commands, retention rules and docs for what is the same thing to a user.

## Consequences

- A rebalance takes one round trip to the member that gives a partition up and one to the member that gets it, not a heartbeat interval.
- One member that hangs keeps its own partitions for at most the rebalance timeout, and nobody else's.
- The first partition's shard does the work of the stream's groups: per member a heartbeat every 10 seconds, and per change a sort of the partitions.
- Members connect to one more shard than they read from.
- A stream with fewer partitions than members leaves some idle, as in every such system. A share group has no such limit.
- The coordinator is a pure state machine in `deras-core`. A model in `models/` explores joins, leaves, lost messages, restarts and slow members; the engine is tested against it, and the `consumer-groups` simulation checks that no partition has two owners in an epoch, that every partition gets one, and that no committed offset goes back or past what was handled.
