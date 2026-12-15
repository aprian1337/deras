+++
title = "Reference"
template = "docs-section.html"
page_template = "docs-page.html"
sort_by = "weight"
weight = 4
description = "Every setting, command, endpoint, and error."
+++

Reference pages are generated from the code, so they cannot drift from it. [Configuration](@/docs/reference/configuration.md) lists every setting of the node. [Command output](@/docs/reference/command-output.md) covers what every command writes to the terminal: streams, color, errors, JSON, and exit statuses. [Native protocol](@/docs/reference/protocol.md) gives the wire format clients speak: framing, every API and message, and the protocol's error codes. [Streams](@/docs/reference/streams.md) lists the settings a stream takes and says how keys find their partition and what each change does on disk. The CLI reference arrives later in M1, the error codes with M2, and the HTTP API and metrics with M3.
