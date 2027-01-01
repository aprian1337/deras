# 0021. Messages travel together once they come at a rate

- Status: Accepted
- Date: 2027-01-01
- Issue: #229

## Context

The latency of a queue rose with its load long before the server had enough to do. With 8 producers and 64 workers, 16 partitions, 1 KiB messages, and every message synced, half of the messages took 1.1 ms from a producer to a worker at 10,000 a second and 11.7 ms at 25,000. The server used 1.1 of its 2 CPUs, a step of a shard took 0.2 to 0.7 ms, and the disk answered a write in 0.07 ms at the median. The clients were full: 1.8 of 2 CPUs.

What filled them was the number of requests, and not of messages. At 25,000 messages a second there were 25,000 pushes to workers, each with one message, and 47,000 settle requests, half of which only moved room between partitions. Each request costs a client about as much as hundreds of records in one batch do: system calls, wake-ups, and a turn in the runtime.

Three places decide how many messages travel together:

1. The producer, when it lets a batch go.
2. The share group, when it chooses who gets the next messages.
3. The queue consumer, when it divides what it may hold among the partitions.

### How others do it

| System | What it does | Source |
|---|---|---|
| Kafka, producer | Records without a key stay on a partition until it got `batch.size` bytes. Moving on with each new batch gave small batches to every partition when `linger.ms` is 0 | [KIP-794](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/191336857/KIP-794+Strictly+Uniform+Sticky+Partitioner) |
| Kafka, coordinators | A flush goes to the back of the queue of work instead of on a timer: at once with little to do, and with all that came before it under load. Offset commits went from the 5 ms of the timer to under 1 ms | [KIP-1224](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/390761014/KIP-1224+Adaptive+append.linger.ms+for+the+group+coordinator+and+share+coordinator) |
| Kafka, share groups | A consumer gets whole batches, more than it asked for if need be. A strict limit exists for handlers that are slow. With more consumers than partitions, each consumer reads one partition | [KIP-1206](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/379685287/KIP-1206+Strict+max+fetch+records+in+share+fetch), [KIP-932](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/255070434/KIP-932+Queues+for+Kafka) |
| Pulsar | A shared subscription hands a consumer up to 20 entries in its turn | [Configuration](https://apache.googlesource.com/pulsar/+/refs/tags/v2.11.3/site2/docs/reference-configuration-standalone.md) |

They agree on two things: work gathers behind work that is under way and not behind a clock, and one consumer gets several messages in a turn. They differ on who pays for it. Whole batches are unfair to slow handlers, whose messages then wait for each other while other consumers are idle.

## Decision

**A message that comes alone leaves at once. Messages that come at a rate share requests, in each of the three places, by rules that need no setting.**

- **Producer.** Records without a key stay on a partition until it got 16 KiB. A batch that is not full waits until 1 ms after the one before it, but only if that one is still on its way and the batch was begun within 0.5 ms of it. A producer that publishes less often than that, or waits for each answer, never waits for this.
- **Share group.** A consumer gets up to 8 messages in its turn although there are fewer for each consumer, as long as no more than half of what it may hold is out. A consumer holds twice what it handles at the same time unless it says otherwise, so none of these messages waits for another.
- **Queue consumer.** Room stays divided evenly among the partitions unless messages have waited for room for 100 ms. Then it moves if the consumer has room to spare elsewhere, or if there is a backlog, which takes less work in larger pieces. With less than 8 messages for each partition it moves at once, as before. The server no longer counts messages as waiting that consumers have room for.

## Alternatives

- **A linger by default for every batch.** It takes the same work off the clients and costs every message that comes alone its whole length. The producer keeps `linger_ms` for whoever wants that.
- **Only one batch under way for each partition.** It gathers more the slower the disk is, without a clock. A batch that just missed the one before it then waits a whole round trip, which over a long distance is far more than a millisecond.
- **Whole batches to one consumer.** It takes the least work. With handlers that take long, the batch decides who waits, and the number of messages a producer had at hand is no measure of that.
- **Each consumer on some of the partitions only.** This takes most off a group with many more consumers than partitions, whose 64 consumers now attach to 16 partitions each. It needs an assignment and moves it when consumers come and go. It stays possible on top of this decision, for the server knows every attachment. The rate at which latency still rises, about 200,000 messages a second on this machine, is where it would help. [ADR 0023](0023-quick-consumers-on-fewer-partitions.md) does this, without an assignment.

## Consequences

Measured with the load of the comparison (`bench/`) on one machine with 4 CPUs, one run of 8 seconds for each rate. Half of the messages reached a worker within, and 99% within:

| Messages a second | Before | After |
|---:|---:|---:|
| 10,000 | 1.1 ms, 4.4 ms | 0.9 ms, 5.0 ms |
| 25,000 | 11.7 ms, 87 ms | 2.0 ms, 6.3 ms |
| 50,000 | 16 ms, 41 ms | 2.6 ms, 11 ms |
| 100,000 | 17 ms, 44 ms | 3.6 ms, 16 ms |
| 150,000 | 17 ms, 120 ms | 5.9 ms, 24 ms |
| 200,000 | 22 ms, 185 ms | 30 ms, 230 ms |
| 300,000 | fell behind | 34 ms, 300 ms |

The clients use 1.1 to 1.4 CPUs up to 100,000 messages a second, where they used 1.8. The most messages a second stayed about the same, 440,000 to 460,000.

- A producer that sends few records without a key leaves them on one partition for longer. Whoever needs an even spread of few messages asks for `RoundRobin`.
- Two consumers with idle handlers may get 8 messages and none, where each got 4 before.
- We look at this again if a consumer waits for messages that another one holds and has not begun, or when consumers are assigned to partitions.
