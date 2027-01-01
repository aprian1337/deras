+++
title = "Publish only if nothing changed"
description = "Write a decision only if nobody else wrote since you read, for event sourcing, unique names, and several writers of one entity."
weight = 5
+++

A program reads the events of an account, sees a balance of 50, and publishes a withdrawal of 40. If another program did the same a moment earlier, the account is overdrawn. A conditional publish prevents that: the message says which one it expects to be the last, and the node writes it only if that is so. It checks and writes in one step, so of any number of programs that expect the same message, one gets through.

![Two programs read account 42 up to its last event, at offset 1, and both want to withdraw 40 of 50. Each publishes on the condition that 1 is still the last. The first is written at offset 2. The second is refused because 2 is the last now, and reads that one first.](@/diagrams/conditional-publish.svg)

## Try it

The node has to know the last message of each subject:

```sh
deras stream create accounts --subjects 'accounts.>' --set subject_index=true
```

```text
created stream accounts with 1 partition
```

The first event of an account expects none before it:

```sh
deras produce accounts opened --subject accounts.42 --expect-last-of-subject none
deras produce accounts 'deposited 50' --subject accounts.42 --expect-last-of-subject 0
deras produce accounts 'opened again' --subject accounts.42 --expect-last-of-subject none || true
```

```text
wrote 1 record to accounts
wrote 1 record to accounts
error: the message was not written to partition 0 of stream accounts: the last message is at offset 1, not where it expects it (records written before it: 0)
  fix: read what came since, and decide again; `deras stream describe` shows the next offset
```

The last one was refused, and the answer says how far the account is now. Another account is not in its way:

```sh
deras produce accounts opened --subject accounts.43 --expect-last-of-subject none
```

```text
wrote 1 record to accounts
```

The history of account 42 has two events, and nobody opened it twice:

```sh
deras consume accounts --filter accounts.42
```

```text
opened
deposited 50
read 2 records from accounts
```

## In a program

Give each entity a subject, and a key so that it has one partition. Keep the offset of the last event you read, and expect it:

```rust
use deras::{Error, Message, Offset, Producer};

/// Withdraws, going by the events up to `read_to`. Returns the offset of the new
/// event, or `None` if there are newer ones to read first.
async fn withdraw(
    accounts: &Producer,
    account: &str,
    amount: u32,
    read_to: Option<Offset>,
) -> Result<Option<Offset>, Error> {
    let event = Message::new(format!("withdrew {amount}"))
        .subject(format!("accounts.{account}"))
        .key(account.to_owned())
        .expect_last_of_subject(read_to);
    match accounts.publish(event).await {
        Ok(receipt) => Ok(receipt.offset()),
        Err(Error::WrongLastOffset { .. }) => Ok(None),
        Err(error) => Err(error),
    }
}
```

When it returns `None`, read the events since `read_to`, decide again, and publish with the new offset. Somebody else got through each time that happens, so the programs together always make progress.

A lost answer is not a lost race. The producer sends the message again, the node sees that it has it, and the answer is where it was written the first time.

## Of the partition, or of the subject

- **`expect_last_of_subject`** is for entities. Only messages with the same subject count, so accounts do not get in each other's way. The stream needs `subject_index=true`, which takes about 100 bytes of memory for each subject.
- **`expect_last`** is for a partition as a whole, such as a log with a single writer that must notice a second one. It needs no setting.

Offsets belong to a partition. A stream with several therefore has to know which one is meant: set the message's key or its partition. Without either, the SDK refuses the message.

## Unique names

`None` means that there must be no message. Publishing `users.ada` with `expect_last_of_subject(None)` takes the name, and whoever comes second is refused. Purging the subject gives the name back.

## What it costs

Such a message travels in a batch of its own, so a producer writes fewer of them than of others. Waiting for each answer is what the pattern asks for anyway, and different entities do not wait for each other.
