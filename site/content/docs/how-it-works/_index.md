+++
title = "Concepts"
weight = 2
description = "The design: what Deras guarantees, how it gets there, and where the limits are."
+++

Each page opens with the guarantee or behavior, then explains how Deras achieves it and where its limits are.

Read the [Architecture overview](@/docs/how-it-works/overview.md) first. [Subjects and streams](@/docs/how-it-works/subjects-and-streams.md) and [Partitions and ordering](@/docs/how-it-works/partitions-and-ordering.md) are what you design with, and [Delivery semantics](@/docs/how-it-works/delivery-semantics.md) is what you can count on. [Queues](@/docs/how-it-works/queues.md) explains how messages are handed out one by one, and what an ack promises. [What a stream keeps](@/docs/how-it-works/limits.md) is about limits and what happens at them. [Storage](@/docs/how-it-works/storage.md) and [Node runtime](@/docs/how-it-works/node-runtime.md) explain what happens inside a node, [Performance](@/docs/how-it-works/performance.md) what it is built to reach and what has been measured, and [Scaling and placement](@/docs/how-it-works/scaling.md) how partitions will spread over nodes. Consumer groups and replication get their pages with the milestones that build them.
