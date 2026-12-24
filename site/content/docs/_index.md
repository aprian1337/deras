+++
title = "Deras documentation"
description = "What Deras is, how it works, and how to build, run and test it."
+++

Deras is an open source message broker written in Rust. Every message is written once to a durable, partitioned log, and streams, consumer groups and queues all read that same log. There is no release yet: milestone M0 built the foundations, and the first release, 0.0.2, ships with milestone M1 as a single node you can run.

These docs grow with the code. A page that describes something not built yet says so at the top, and names the milestone that builds it.

## Where to start

- **Try it today.** [Run from source](@/docs/get-started/try-it.md) clones the repository, replays a simulated cluster under faults, and runs the checks CI runs, with nothing to install but Git and Rust.
- **Understand the design.** [Architecture overview](@/docs/how-it-works/overview.md) explains the log and the ways to read it, and [Delivery semantics](@/docs/how-it-works/delivery-semantics.md) explains what Deras guarantees about each message.
- **Look something up.** [Configuration](@/docs/reference/configuration.md), [Native protocol](@/docs/reference/protocol.md) and [Streams](@/docs/reference/streams.md) are generated from the code, so they always match it.
- **Contribute.** [Crates](@/docs/internals/crates.md) maps the workspace, and [Testing](@/docs/internals/testing.md) lists the checks a pull request has to pass.

## Sections

- **[Getting started](@/docs/get-started/_index.md):** running Deras, from source today and from a release from 0.0.2.
- **[How it works](@/docs/how-it-works/_index.md):** the design, guarantee by guarantee, with its limits.
- **[Guides](@/docs/guides/_index.md):** one task per page, arriving with the features they cover.
- **[Reference](@/docs/reference/_index.md):** every setting, command, message and error, generated from the code.
- **[For contributors](@/docs/internals/_index.md):** the crates, the simulator, the test tooling and how releases are made.
