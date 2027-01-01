# 0023. Consumers that are quick get larger pieces from fewer partitions

- Status: Accepted
- Date: 2027-01-01
- Issue: #229

## Context

[ADR 0021](0021-messages-travel-together.md) kept the latency of a queue low up to about 150,000 messages a second. Past that it rose to 30 ms and more, and no two runs agreed. With 64 workers, 16 partitions, 8 producers, 1 KiB messages, and every message synced, the server had a quarter of its CPUs to spare and the clients none. We measured where the time went, on both sides:

- **A partition that fell behind stayed behind.** A step of a shard read the log only until there was one message to hand out, which is one batch. Consumers with room for hundreds got the 7 messages of that batch, and the next step began again. After a hiccup of some 10 ms the queue was as long as before, for seconds.
- **Each round trip costs a client as much as 40 messages.** A push and its ack take about 31 µs of CPU, and a message in them 0.8 µs. At 200,000 messages a second the clients got 28,000 pushes of 7 messages each.
- **Room wandered.** Each consumer divides what it may hold among all partitions. As soon as messages waited somewhere, it moved room there, which took up to 17,000 more requests a second, at the moment there was least time for them.

### How others do it

| System | What it does | Source |
|---|---|---|
| Pulsar, pieces | A consumer's receiver queue starts small and grows while its size is what limits the throughput, as long as the client has memory for it | [PIP-74](https://apache.googlesource.com/pulsar/+/HEAD/pip/pip-74.md) |
| Pulsar, room | A consumer tells the broker of new room once half of its queue is free, and not for each message | [Client](https://apache.googlesource.com/pulsar/+/refs/tags/v2.10.4/pulsar-client-cpp/lib/ConsumerImpl.cc) |
| RabbitMQ | The prefetch is a setting. The advice is many at once if the work is short next to the round trip, and one if it is long, so that no message waits behind a slow one | [Prefetch](https://cloudamqp.com/blog/how-to-optimize-the-rabbitmq-prefetch-count.html) |
| Kafka, share groups | The coordinator assigns partitions to members. With more members than partitions, each has one partition, and several members share it. Acks travel with the next fetch | [KIP-932](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/255070434/KIP-932+Queues+for+Kafka) |

They agree that the right size of a piece follows from how long the work takes, that room is worth a message only in pieces, and that a consumer should not talk to every partition. They differ on who knows how long the work takes: a person with a setting, or the client, which sees only how fast its own queue empties. An assignment by a coordinator takes a round of agreement each time a consumer comes or goes.

## Decision

**The server measures how quick each consumer is and sizes its pieces by that. Consumers that are busy look after a few partitions each, which they pick without talking to each other. A step of the server reads as much as the consumers have room for.**

- **Reading.** A step that looks at the log goes on until the group knows as many ready messages as its consumers can take, within the 1 MiB that a step may read.
- **Pace.** A consumer begins with pieces of 8 messages. Each time it has acked four pieces in a row within 250 µs for each message, and within 50 ms of when they left, its pieces double, up to 64. One message that fails, is released, or takes longer brings it back to 8. A consumer with larger pieces gets the next one once half of its room is free, or 50 ms after the last one. Handlers that take long never get more than 8 in a piece, as before.
- **Place.** A consumer draws a number and sends it with its attachments. With each push the server says how many consumers of the partition did that, and how many have a smaller number. All partitions have the same consumers, so they all say the same.
- **Focus.** A consumer that gets 1,000 messages a second or more puts its room on its own partitions: with 8 consumers for each partition, and no fewer than 2 partitions for each consumer, its place says which. It does this only if at least half of a fair share comes from them. It looks at all partitions again one second after it was last busy. Every consumer stays attached everywhere.
- **Help.** If messages have waited elsewhere for a whole second while the consumer has room and nothing waits at home, half of its room goes there until that is over.

The number and the place are tagged fields of the protocol. A client or a server that does not know them works as before.

## Alternatives

- **An assignment by the server.** It gives each partition exactly the consumers it should have. It needs state that outlives a connection, an epoch for each change, and an answer for the consumer that is slow to give up a partition. Nothing here depends on two consumers agreeing, since any of them may get any message: a wrong place costs some requests for a moment.
- **Only some partitions, from the start.** A queue with few messages would wait for the one consumer that looks after a partition, which may be busy. Below 1,000 messages a second the requests cost nothing worth saving.
- **A setting for the size of a piece.** `max_in_flight` bounds what a consumer holds and stays. The size within that depends on how long handlers take, which changes while the program runs.
- **Each consumer hears only of its part of the waiting messages.** It calmed the room, and the most messages a second fell from 460,000 to between 320,000 and 370,000.
- **Larger pieces alone.** With that and the reading, but consumers on all partitions, half of the messages took 48 ms at 300,000 a second. With fewer partitions but pieces of 8 it was 9 ms, with peaks past 100 ms.
- **A larger cache of the newest messages.** It changed nothing once the reading kept up.

## Consequences

Measured with the load of the comparison (`bench/`) on one machine with 4 CPUs, two for the server, in runs of 6 to 8 seconds for each rate. Half of the messages reached a worker within, and 99% within:

| Messages a second | Before | After | After, second run |
|---:|---:|---:|---:|
| 150,000 | 4.3 ms, 14 ms | 2.9 ms, 6.5 ms | 3.2 ms, 11 ms |
| 200,000 | 7 to 30 ms, 21 to 260 ms | 4.4 ms, 70 ms | 4.0 ms, 11 ms |
| 300,000 | 34 to 58 ms, 120 to 230 ms | 5.8 ms, 12 ms | 5.9 ms, 11 ms |

- At 200,000 messages a second the clients use 1.24 CPUs, where they used 1.78. As fast as they can, they now handle about 500,000 to 524,000 a second, where it was 460,000 to 490,000.
- With 300,000 new messages a second, a queue that is 400,000 messages behind has caught up after about 3 seconds. Before, it fell further behind.
- One run still had a peak of 70 ms at 200,000. Producers saw it as well, so it came from the disk or the machine and not from how messages are handed out.
- Messages are handed out less evenly among consumers that are quick, by up to one piece of 64. A consumer that turns slow may hold one such piece when it does, and its locks return the messages like any others.
- We look at this again if a subscription has consumers of very different speeds on the same partitions, or when partitions move between nodes of a cluster, where a place may differ from node to node for a moment.
