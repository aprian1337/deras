+++
title = "Deras documentation"
description = "What Deras is, how it works, and how to build, run and test it."
+++

Deras is an open source message broker written in Rust. Every message is written once to a durable, partitioned log, and streams, consumer groups and queues all read that same log. There is no release yet: milestone M0 built the foundations, and the first release, 0.0.2, ships with milestone M1 as a single node you can run.

These docs grow with the code. A page that describes something not built yet says so at the top and names the milestone that builds it.

## Where to start

- **You want to see it work.** [Run from source](@/docs/get-started/try-it.md) clones the repository, runs a node to write to and read from, and replays a simulated cluster under faults. You need Git and Rust, nothing else.
- **You are deciding whether it fits.** [Architecture overview](@/docs/how-it-works/overview.md) explains the log and the ways to read it, and [Delivery semantics](@/docs/how-it-works/delivery-semantics.md) says what Deras guarantees about each message.
- **You are looking something up.** [Commands](@/docs/reference/commands.md), [Configuration](@/docs/reference/configuration.md), [Native protocol](@/docs/reference/protocol.md) and [Streams](@/docs/reference/streams.md) are generated from the code, so they always match it.
- **You want to contribute.** [Crates](@/docs/internals/crates.md) maps the workspace, and [Testing](@/docs/internals/testing.md) lists the checks a pull request has to pass.
