+++
title = "Documentation"
template = "docs-section.html"
sort_by = "weight"
description = "What Deras is, how it works, and how to build and test it."
+++

Deras is a message broker written in Rust where streams and queues read the same log. It has no release yet: milestone M0 built the foundations, and the first release, 0.0.2, ships with milestone M1.

The docs grow with the code. Each section below says what it holds today and what arrives with which milestone.

- **[Get started](@/docs/get-started/_index.md)** walks you from install to a working setup. It fills in with M1.
- **[How it works](@/docs/how-it-works/_index.md)** explains the design: what Deras guarantees and how.
- **[Guides](@/docs/guides/_index.md)** cover one task each, such as deploying, securing, or tuning a cluster.
- **[Reference](@/docs/reference/_index.md)** lists every setting, command, endpoint, and error, generated from the code.
- **[Internals](@/docs/internals/_index.md)** is for contributors: the crates, the simulator, and the test tooling.
