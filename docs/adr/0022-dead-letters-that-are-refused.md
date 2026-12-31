# 0022. A dead letter that is refused holds back no other

- Status: Accepted
- Date: 2027-01-01
- Issue: #218

## Context

A message that a consumer rejects, or that is out of deliveries, is copied to the dead-letter stream before it is dropped (ADR 0018). Up to 100 of them went in one batch. The node did not look at why a batch was refused: it waited and sent the same batch again.

So one message was able to stop all dead letters of a partition for good. That happened in #218, where the batch became larger than any partition takes. It still happened in two more cases:

- The dead-letter stream has limits of its own. With `max_messages=50`, a batch of 100 is refused each time, although each message alone would fit.
- The stream has a limit on subjects, and the subject of one message is one too many.

Nothing said so. The number of dying messages grew, and neither the description of the subscription nor the log had the reason.

A related problem comes before that one. If what a consumer needs is down, every message fails, one after another uses up its deliveries, and all of them become dead letters that somebody has to publish again.

### How others do it

| System | What it does | Source |
|---|---|---|
| Kafka, share groups | Errors that may pass, such as a change of the leader, are tried again. For any other error the broker logs it, and the message is given up without a copy. Three metrics count copies, writes and failed writes | [KIP-1191](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/373885564/KIP-1191+Dead-letter+queues+for+share+groups) |
| Kafka, proposal | Off by default. A group is paused when 20% of what it finished in a minute, and at least 100 messages, became dead letters. An operator starts it again, or a timer does. A copy that takes longer than 30 seconds is given up. A draft when we read it | [KIP-1316](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/406622499/KIP-1316+Circuit+Breaker+for+Share+Group+DLQ+Overflow) |
| RabbitMQ, quorum queues | A message stays in its queue until every target confirmed it, and one without a target is tried again every 3 minutes. At most 32 are in memory. Dead letters that are not taken pile up in the queue, whose limit then stops publishers | [At-least-once dead lettering](https://www.rabbitmq.com/blog/2022/03/29/at-least-once-dead-lettering) |
| Resilience4j, a library for calls to other services | Looks at the last 100 calls, stops at a share of failures for 60 seconds, and then lets 10 calls through to decide | [CircuitBreaker](https://resilience4j.readme.io/docs/circuitbreaker) |

All of them tell errors that may pass from those that do not. They differ on what comes next: one gives the message up, the other keeps it. Deras promises that no message is dropped without a counted reason, and an operator can repair both cases above by changing a limit. So it keeps it.

## Decision

**The node looks at why a copy was refused.**

- *The error is about what was sent* (too large, too many subjects, not valid): each message of the batch goes alone at once. The one that is refused alone waits by itself and is tried again every minute. Such messages take turns with the batches of the others.
- *Any other error* (full, missing, busy, a disk): all dead letters of the subscription on that partition wait, for 1 second at first and twice as long each time, up to a minute.

A message that cannot be read from the log waits by itself too. Before, it held back those after it.

**What is wrong is told.** `DescribeSubscription` has a field with the partitions where something is wrong: the last error, how many messages are refused alone, and until when nothing is handed out. It takes no byte when all is well. The CLI shows it as `Problems`. The node logs each change once, with the stream, the subscription and the error, and never with what is in the message.

**A subscription can stop by itself.** `pause_at_failures` is off by default. At that many failures among the last 100 deliveries of a partition, it hands nothing out for a minute, then tries 10 messages, and goes on or waits again. A node that restarts begins to count anew.

**Copies are bounded and fast.** A batch has up to 1,000 messages or 1 MiB, and a shard has 16 of them under way at most. A batch of the log is read once for all of its dying messages, and not once for each.

## Alternatives

- **Give up on what is refused for good, and count it.** It needs no memory. It loses the message for an error that an operator can repair.
- **Halve the batch until the message at fault is found.** It takes 10 more writes for a batch of 1,000 where one message is at fault, instead of 1,000. It takes more if many are, and the simple way costs a second at most, in a case that is rare.
- **Copy a message that is too large without its content.** We do that where only the headers with its origin make it too large for any partition (#218), since nothing can be changed about that. A limit of the stream can be changed.
- **Count dead letters for the pause, and not failures.** With the default of 10 deliveries and waits that double, the first dead letter comes 4 to 9 minutes after the trouble began. By then every message that arrived has used up most of its deliveries. Failures show at once.
- **A time window for the pause.** It needs a lower limit on the number as well, and does little on a slow queue. The last 100 deliveries work at any rate.
- **Pause until an operator resumes.** Most outages end by themselves, and a queue that waits for a person at night is an outage of its own. `deras queue pause` is there for that.

## Consequences

Measured with 100-byte messages that all became dead letters at once, on one partition, with 2 CPUs for the server: 11,000 a second before, and 326,000 after. Reading a batch once makes it 8 times as fast, and the larger batches of copies make that almost 4 times as fast again.

- A dying message takes about 100 bytes of memory while it waits, and its content stays in the log. A shard gives 64 MiB to all that waits. Once that is used up, its subscriptions read no further until something is done, so a dead-letter stream that takes nothing for long does stop them after some 600,000 messages. The other choice would be to lose messages.
- The pause is for each partition by itself. A partition with few messages takes longer to notice than one with many.
- There is no endpoint for metrics yet. When it comes (M3), it gets the numbers of this field, and the finding `queue.dead_letter_blocked` of the diagnosis has its cause.
- We look at this again if a minute turns out to be wrong for the pause, or if messages that are refused alone become many.
