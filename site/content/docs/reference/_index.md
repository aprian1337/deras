+++
title = "Reference"
weight = 4
description = "Every setting, command, endpoint, and error."
+++

Reference pages are generated from the code, so they cannot drift from it. [Configuration](@/docs/reference/configuration.md) lists every setting of the node. [Commands](@/docs/reference/commands.md) lists every command of `deras` with its options and JSON output. [Command output](@/docs/reference/command-output.md) covers what every command writes to the terminal: streams, color, errors, JSON, and exit statuses. [Native protocol](@/docs/reference/protocol.md) gives the wire format clients speak: framing, every API and message, and the protocol's error codes. [Streams](@/docs/reference/streams.md) lists the settings a stream takes and says how keys find their partition and what each change does on disk. [Subscriptions](@/docs/reference/subscriptions.md) lists the modes and settings of a subscription and the headers of a dead letter. [SDK options](@/docs/reference/sdk-options.md) lists every option of the Rust SDK. The error codes arrive with M2, and the HTTP API and metrics with M3.
