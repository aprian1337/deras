+++
title = "Deras documentation"
description = "What Deras is, how it works, and how to build, run and test it."
+++

Deras is an open source message broker written in Rust. Every message is written once to a durable, partitioned log, and streams, consumer groups and queues all read that same log. Today it runs as a single node with streams, queues, a Rust SDK and a command line. Consumer groups are next, in M2.

These docs grow with the code. A page that describes something not built yet says so at the top and names the milestone that builds it.

## Where to start

- **You want to see it work.** The [Quickstart](@/docs/get-started/quickstart.md) starts a node on your machine and writes and reads messages in five minutes. [Your first queue](@/docs/get-started/first-queue.md) hands out work message by message, and [Your first Rust program](@/docs/get-started/rust-program.md) does it from code.
- **You are deciding whether it fits.** [Architecture overview](@/docs/how-it-works/overview.md) explains the log and the ways to read it, and [Delivery semantics](@/docs/how-it-works/delivery-semantics.md) says what Deras guarantees about each message.
- **You want to run it.** [Deploy one node](@/docs/guides/single-node.md) goes from a package or a container to a node that starts with the machine, and the [Production checklist](@/docs/guides/production-checklist.md) says what to settle first.
- **You are looking something up.** [Commands](@/docs/reference/commands.md), [Configuration](@/docs/reference/configuration.md), [Native protocol](@/docs/reference/protocol.md) and [Streams](@/docs/reference/streams.md) are generated from the code, so they always match it.
- **You want to contribute.** [Crates](@/docs/internals/crates.md) maps the workspace, and [Testing](@/docs/internals/testing.md) lists the checks a pull request has to pass.
