+++
title = "Consumer groups"
description = "How the members of a group share the partitions of a stream, what happens when one joins, leaves, crashes or hangs, and how to look after a group."
weight = 11
+++

A consumer group works through a stream in order, with as many processes as you like. The node gives each partition to one member, moves partitions when members come and go, and keeps how far the group got on each. `deras consume STREAM --group NAME` is a member, and so is every consumer that a program builds with [`group`](@/docs/guides/rust-sdk.md#share-a-stream-between-processes).

![A stream with six partitions. Member a has 0, 1 and 2, member b has 3, 4 and 5. When member c joins, only partitions 2 and 5 move to it, and the others are read without a pause.](@/diagrams/groups-join.svg)

The group is created when its first member joins. It then starts with the next message, unless the member says otherwise. From there it is a [subscription](@/docs/how-it-works/subscriptions.md) like any other: a stream can have several, each group gets every message, and the stream keeps what a group has not read.

## Who has which partition

Every member has as many partitions as the others, give or take one. With more members than partitions, some have none and stand by.

The node decides, not the members. When somebody joins or leaves, it works out the split that moves the fewest partitions, and moves only those:

1. The member that has to give a partition up is told so. It finishes the message it is at work on, commits, runs its `on_revoke` hook, and says that it is done.
2. The partition goes to its new member, which starts at the committed offset.

Nobody else notices. There is no moment at which the whole group stops, and a member that is slow to give up a partition holds up that partition only, for at most `rebalance_timeout_ms` (60 seconds).

## When a member is gone

| What happens | When its partitions move |
|---|---|
| It stops in order | At once |
| It crashes, or its connection ends | After 10 seconds, unless it is back by then |
| It hangs, or its machine is gone | After `session_timeout_ms` (30 seconds) |
| It has an instance ID, whatever happens | After `session_timeout_ms` |
| The node restarts | Never. Members come back and keep what they had |

An **instance ID** is a name that a member keeps through every restart, such as its host name. A deployment that restarts ten named members one after the other then moves nothing, as long as each is back within its session. Two processes with one name do not work side by side: the newer one takes the place of the other, which ends with `member_fenced`.

## Why two members never work on one partition

A member can believe that it still has a partition while the node has given it to somebody else, for example after its machine was frozen for a minute. So every time a partition is given out, it gets a new number, its **epoch**, which only goes up.

The partition itself notes the epoch of the member that reads it, on disk. It refuses to send anything to a member with a lower one, and it refuses its commits, with `member_fenced`.

![Member a reads partition 3 with epoch 4 and is then frozen for a minute. The partition goes to member b with epoch 5, which reads on from offset 90. When member a wakes up and commits with epoch 4, the partition refuses it with member_fenced. The commit of member b counts.](@/diagrams/groups-fence.svg)

The member then stops its work on the partition, and its `on_revoke` hook hears that the partition was lost. A record that was being handled at that moment can be handled twice, and nothing can go back or be skipped.

## Committed offsets

What a group has done is one number per partition: the offset of the next message to read. It is stored with the partition, in the same journal as the state of its queues, and an answered commit survives a crash.

A handler's work is committed once a second (`consumer.commit_interval_ms`), and always before a partition moves. A program with a loop of its own commits when it wants to. Committing after every message works, and costs a disk write each time.

A group with a filter passes over what does not match without a word from the members, so the lag it shows is real work.

## Look after a group

```sh
deras group list orders
deras group describe orders billing
```

`describe` shows the members, the partitions each has, and per partition the committed offset, the end, and the **lag** between them. A lag that grows on every partition means that the group is too slow: start more members, up to the number of partitions. One that grows on a single partition points at one key with most of the messages, or at a message that cannot be handled.

A handler that fails is called again with the same message until it succeeds, and the partition waits. When that can never work, stop the group, move it past the message, and start it again:

```sh
deras group reset orders billing --partition 3 --to 1201
```

`reset` takes an offset, a time, `earliest` or `latest`, for all partitions or some. With `--dry-run` it only says how many messages would be skipped or handled again. It is refused while a member reads the partition.

A group that has had no member for 7 days (`expire_after_ms`) is deleted, so that one nobody runs any more does not keep messages on the disk forever. Set it to `-1` to keep a group for good.

## Compared with a queue

A consumer group commits a position, so one message that fails holds up what is behind it. In exchange it costs the node almost nothing per message, and order is kept. A [queue](@/docs/how-it-works/queues.md) knows about every message: failed ones are retried later, given up on, and kept as dead letters, while the rest goes on. The settings of both are in the [subscriptions reference](@/docs/reference/subscriptions.md), and the design with its alternatives is in ADR 0019 in the repository.
