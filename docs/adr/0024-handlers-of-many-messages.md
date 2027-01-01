# 0024. A handler can take many messages at a time

- Status: Accepted
- Date: 2027-01-01
- Issue: #229

## Context

A consumer of a queue holds many messages, but its handler gets one. That is right for an email, and wasteful for an insert into a database, where a transaction costs about as much for 500 rows as for one. Applications that want more in one call have to collect messages with `recv`, and then settle each of them by themselves.

The goal: **work that costs as much for many as for one becomes much cheaper, and no message that went well is handled again because of another one.** The second half is where systems differ, and where it goes wrong most often: one bad row fails the whole insert, all 500 come again, and after ten rounds all 500 are dead letters.

### How others do it

| System | What closes a batch | If a part fails | Source |
|---|---|---|---|
| Pulsar, `batchReceive` | A count, bytes, or a time; 10 MB or 100 ms by default | The application acks each message, or the batch | [BatchReceivePolicy](https://pulsar.apache.org/api/client/3.0.x/org/apache/pulsar/client/api/BatchReceivePolicy.html) |
| AWS Lambda with SQS | A count, 6 MB, or a window, which is 0 by default: what is there goes at once | All of them come again, unless the function names those that failed. With a FIFO queue it should stop at the first and return the rest | [Event sources](https://docs.aws.amazon.com/lambda/latest/dg/invocation-eventsourcemapping.html), [Partial batches](https://docs.aws.amazon.com/prescriptive-guidance/latest/lambda-event-filtering-partial-batch-responses-for-sqs/best-practices-partial-batch-responses.html) |
| AWS Lambda with Kinesis or Kafka | The same | Optionally, a batch that failed is split in two and each half tried again, which isolates a bad record | [Retries](https://docs.aws.amazon.com/lambda/latest/dg/kafka-retry-configurations.html), [Partial batches](https://docs.aws.amazon.com/lambda/latest/dg/services-kinesis-batchfailurereporting.html) |
| Cloudflare Queues | 10 messages or 5 seconds by default | All come again but those that were acked one by one | [Batching](https://developers.cloudflare.com/queues/reference/batching-retries/) |
| Spring for Kafka | One poll | The listener can throw which record failed: those before it are done, and it is tried again with the rest. Without that, the whole batch is tried again, and in the end every record of it is given up | [Error handling](https://docs.spring.io/spring-kafka/reference/kafka/annotation-error-handling.html) |
| Broadway (Elixir) | 100 messages or 1 second by default | Each message can be marked as failed. A crash fails them all | [Broadway](https://broadway.hexdocs.pm/Broadway.html) |

They agree on three limits (count, bytes, time), and on a way to name the messages that failed. Two things are left to the application in most of them: a fixed time costs latency whenever there is little to do, and a failure without a name makes the good messages pay.

## Decision

**`consume_batch` gives a handler all that waits, up to a limit. What the handler says about a message counts for that message. If it only says that something failed, the SDK finds out which message it was.**

It is work of the SDK alone: the server hands out and settles messages as before.

- **What closes a batch.** A handler with nothing to do gets what there is at once, if only one message. While it works, more gather behind it, as commits gather behind a sync. Another handler begins beside it, up to `queue.concurrency`, when there are enough for a full batch (`queue.batch_messages`, which has to be set, and `queue.batch_bytes`, 4 MiB), or when a message has waited for 10 ms (`queue.batch_wait_ms`). So batches are as large as the load makes them, and an idle queue has no wait.
- **A handler that knows.** It returns `Outcomes`: all are acked but those it names, each with its own outcome. Or it returns one `Outcome` for all, such as `Nack` if the database cannot be reached.
- **A handler that does not know.** An error or a panic means that any of them may have done it. The handler gets the first of them by itself. If that goes well, it works, and it gets the others in halves, until a message fails by itself. That one is nacked, and the others are acked as their halves go well. It is all done at once, and one bad message among 500 takes at most 20 calls.
- **When it is not a message.** If two messages fail by themselves before any went well, the cause is most likely what the handler needs. The search ends after three calls, two of them with a single message, and all of them are nacked and wait as the subscription's `retry` says.
- **The last delivery.** A message that is out for the last time it may be comes in a batch of its own. So none becomes a dead letter because of another one: not after a search that ended early, and not after a message that kills the whole process each time. With `max_deliveries=1` there are no batches, and the SDK says so in the log.
- **Order.** With `key-shared` the messages of a key share a batch in their order, and the rest of the key waits for it. The halves keep a key together, and within a key the search goes from the first to the last. What comes after a message that failed goes back with it, as it does without batches, and comes again even if the handler did it. `failover` and `exclusive` do the same for a partition.
- **Locks.** They are renewed for as long as a message is held, up to `queue.auto_touch_max_ms` from when the handler first got it.

## Alternatives

- **Smaller batches with each delivery.** A message that failed in a batch of 500 comes again in one of 63, then 8, then alone. It needs no state and keeps to the waits. But after an outage every message that waited comes alone, when there is the most to catch up with, and the good neighbors of a bad message wait for seconds. What is left of it is the rule about the last delivery.
- **A batch that is always full or timed out.** Simple, and the usual way. Every message of a quiet queue pays the whole time.
- **The whole batch again.** It leaves the work of finding the bad message to each application, and punishes the others until somebody does it.
- **A search that always goes on to the end.** With a database that is down, a batch of 500 would be 999 failed calls.
- **Both halves before it gives up, without a single message first.** It was the first version. With one bad message in a thousand, two of them were often in different halves of a batch of 500. Then both halves failed, and the good ones waited as if the database were down: 12,000 messages in a run of 200,000, where it is 900 now.
- **Waits between the calls of a search.** They would protect a database that is busy. The calls come one after the other, at most 20 for one bad message among 500, and end after three if nothing goes well.

## Consequences

Measured with rows of three columns from a queue of 4 partitions into PostgreSQL 18 with its default settings, one transaction for each call, 8 handlers, the node and the database on two CPUs and the consumer on two others. Rows a second, median of three runs:

| Messages in a batch | All are good | One in 1,000 violates a constraint |
|---:|---:|---:|
| 1, with `consume` | 9,400 | 9,700 |
| 100 | 198,000 | 179,000 |
| 500 | 237,000 | 87,000 |

With 1,000 messages a second and one handler, a batch had 29 on average, without a setting for it. Every good row was stored once, and only the bad ones became dead letters.

- A handler that returns an error should have done nothing, such as after a rollback. One that did a part does it again, up to ten times for a message beside a bad one of 500. That is the price of an error that says nothing; `Outcomes` and `Outcome::Nack` avoid it. The guide says so first.
- The calls of a search are one delivery. A message that went well in the end has `deliveries` 1, and its handler saw it several times.
- A consumer of batches holds more: twice `concurrency` full batches, unless `queue.max_in_flight` says otherwise. Others get less while it works on them.
- We look at this again if handlers want to see the limits of a transaction themselves, such as a batch for each tenant.
