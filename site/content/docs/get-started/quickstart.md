+++
title = "Quickstart"
description = "Start a node on your machine, write a few messages, and read them back. It takes five minutes."
weight = 2
+++

You need the `deras` program and two terminals. [Install](@/docs/get-started/install.md) has every way to get it.

## Start a node

```sh
deras dev
```

```text
warning: this node is for development: anyone who can reach it can read and change everything
  fix: use `deras start` for data you need
ready on deras://127.0.0.1:7400; Ctrl-C stops it
  read:   deras tail sample
  write:  deras produce sample hello
```

`deras dev` runs a whole node, but it listens on your own machine only, and what it stores is gone when it stops. Leave it running and open the second terminal.

## Create a stream

Messages are kept in streams. Create one with three partitions, so that up to three readers can share its work:

```sh
deras stream create orders --partitions 3
```

```text
created stream orders with 3 partitions
```

## Write

```sh
deras produce orders '{"id":7,"total":1250}' --key customer-1
```

```text
wrote 1 record to orders
```

The command returns once the message is on disk. The key decides the partition: everything written with the key `customer-1` stays in one partition, in the order it was written.

Without a value, `deras produce` reads lines, and each line becomes a message:

```sh
printf '{"id":8}\n{"id":9}\n' | deras produce orders --key customer-2
```

```text
wrote 2 records to orders
```

## Read

```sh
deras consume orders
```

```text
{"id":7,"total":1250}
{"id":8}
{"id":9}
read 3 records from orders
```

Reading takes nothing away. Run it again and the same messages are there, for this reader and for every other one, until the stream's retention removes them.

`deras tail orders` prints the last messages and then every new one as it arrives. Start it, write from another terminal, and watch. Add `-v` to see each message's partition, offset, time and key.

## Use it from a script

Every command takes `--output json` and prints one JSON document on each line:

```sh
deras stream list --output json
```

```text
{"kind":"stream_list","schema":1,"streams":[{"name":"orders","id":"9f0ede42cd5ad2cae3a3909e3e5049c2","partitions":3,"subjects":["orders","orders.>"]},{"name":"sample","id":"fc972bfdbab258d96e8b710a8f6e183b","partitions":1,"subjects":["sample","sample.>"]}]}
```

Problems go to standard error, and the [exit status](@/docs/reference/command-output.md) says what kind of problem it was.

## Where to go next

- [Your first stream](@/docs/get-started/first-stream.md): what partitions, keys and offsets do, and how to read history again.
- [Your first queue](@/docs/get-started/first-queue.md): work that is handed out, acked and retried.
- [Your first Rust program](@/docs/get-started/rust-program.md): the same from code.
- [Deploy one node](@/docs/guides/single-node.md): a node that keeps its data and starts with the machine.
