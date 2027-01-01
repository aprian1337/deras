# 0026. A message's time to live ends without a consumer

- Status: Accepted
- Date: 2027-01-01
- Issue: #245

## Context

A share group looked at the log only for a consumer with room (ADR 0018). So the time to live of a message ended when a consumer came to take it, and not before. On a queue that nobody reads, or whose subscription is paused:

- with `dead_letter_expired=true`, no copy reached the dead-letter stream;
- the messages counted toward `max_messages` and `max_bytes`, so a full queue refused its producers although all it held was out of date;
- their segments stayed on the disk.

A queue without a consumer is how work is put off elsewhere: messages wait there for their time to live, and the dead letters go to the queue that handles them. Clients of RabbitMQ do that (M6), and it needs a broker that acts on time by itself.

### How others do it

| System | When an expired message goes | Source |
|---|---|---|
| RabbitMQ | When it reaches the head of its queue, with or without a consumer. One that ends sooner waits behind those that end later, and counts until then | [Time-to-live](https://www.rabbitmq.com/docs/ttl) |
| ActiveMQ Artemis | A thread looks through all queues every 30 seconds | [Message expiry](https://artemis.apache.org/components/artemis/documentation/latest/message-expiry.html) |
| Apache Pulsar | A monitor moves the cursor of each durable subscription forward, by default every 5 minutes. The time is the same for a whole topic or namespace | [Retention and expiry](https://pulsar.apache.org/docs/cookbooks-retention-expiry/) |
| Azure Service Bus | The time is not enforced while no client listens, and the broker may remove the message later | [Message expiration](https://learn.microsoft.com/azure/service-bus-messaging/message-expiration) |

Looking through everything costs the more the more there is, and is late by half its period on average. The head of the queue is exact and costs nothing while it waits, but one message that stays holds back all behind it.

## Decision

**A group knows the messages at its front, and a timer waits for the one that ends next.** It knows as many as two times `max_in_flight` and 64 more, 4,064 by default, whether or not anybody takes them. Those with a time to live are kept in order of when it ends. The partition sleeps until then, like it does for locks and waits, so a message goes within milliseconds, wherever it is among those.

Behind that many messages that stay, one goes when its turn comes. Where all have the same time to live, the first ends first, and so each goes on time however many there are.

**A message that is out with a consumer does not end.** If it comes back, it ends then. One that waits for its delivery time or for another try does end.

**A queue that uses no time to live does nothing for this.** The header of a batch already says whether a message in it has queue fields. The node remembers the last such batch of each partition since it opened it, and a group without a consumer reads the log only up to there. For what was there before, it looks at the batches once.

**A step has a limit.** At most 1,000 messages of a group end in one step, and then the other partitions of the shard have their turn. At most 1,000 wait to be copied to the dead-letter stream, so one that takes nothing does not fill the memory with them.

## Alternatives

- **Only the head of the queue.** It needs no list. A queue with different times to live would keep what is over, for as long as the message in front stays.
- **Look through the log now and then.** It reads the same data again and again for a few messages, and is late.
- **Know every message of the partition.** Each would be on time. It takes about 100 bytes of memory for each of them, and a queue can have hundreds of millions.
- **An index of times on the disk.** It would be on time for any number, and is one more thing to write for each message and to recover. We have no case that needs it: those behind 4,000 messages that stay are waiting for a consumer more than for their time.

## Consequences

Measured on a small virtual machine with a million messages of 100 bytes in one partition that all end in the same second, without a consumer:

| | Until all are gone | Ack p99 of another partition on the same shard |
|---|---|---|
| Nothing ends | | 8.0 ms |
| They are dropped | 0.8 seconds | 9.4 ms |
| They go to the dead-letter stream | 3.3 seconds | 12.2 ms |

- A subscription with a filter passes over messages it does not take, and knows as many that it does take.
- The number of messages that ended is counted as before, with the reason `expired`.
- We look at this again if somebody needs many messages with different times to live, far apart in one queue, without a consumer.
