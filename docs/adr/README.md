# Architecture Decision Records

Significant decisions are recorded here, one file per decision, numbered in order. A decision marked as such in `PLAN.md` changes only through a new ADR that supersedes the old one.

## Process

1. Copy `template.md` to `NNNN-short-title.md` with the next free number.
2. Open a pull request with status `Proposed`, linked to its issue.
3. On merge, the status becomes `Accepted`. An ADR is never rewritten after that; a later ADR supersedes it, and both link to each other.

## Index

| ADR | Title | Status |
|---|---|---|
| [0001](0001-record-architecture-decisions.md) | Record architecture decisions | Accepted |
| [0002](0002-sans-io-state-machines.md) | Sans-I/O state machines | Accepted |
| [0003](0003-compio-fusion-driver.md) | compio with the fusion driver for the data plane | Accepted |
| [0004](0004-pure-rust-rule.md) | The pure-Rust rule | Accepted |
| [0005](0005-own-multi-raft.md) | Our own sans-I/O Multi-Raft | Accepted |
| [0006](0006-on-disk-format-v1.md) | On-disk format v1 | Accepted |
| [0007](0007-native-protocol-v0.md) | Native protocol v0 | Accepted |
| [0008](0008-seal-trailer.md) | A seal trailer ends every sealed log | Accepted |
| [0009](0009-node-metadata-log.md) | A mirrored metadata log on each node | Accepted |
| [0010](0010-crash-recovery-and-storage-faults.md) | Recover from a recovery point, and report damage instead of cutting it | Accepted |
| [0011](0011-idempotent-producer.md) | Idempotent producers: state per partition, IDs from the metadata log | Accepted |
| [0012](0012-serving-requests-across-shards.md) | Serving requests across shards: sessions ask, shards answer over bounded rings | Accepted |
| [0013](0013-website-on-astro-and-starlight.md) | Build the website with Astro and Starlight | Accepted |
| [0014](0014-rust-sdk-and-embedded-node.md) | The Rust SDK runs on tokio, sends each partition from one queue, and is tested against an embedded node | Accepted |
| [0015](0015-release-list-and-self-update.md) | One signed list tells every tool about releases, and `deras upgrade` runs the release's own installer | Accepted |
| [0016](0016-packages-and-container-image.md) | The package repositories are an index over the GitHub Releases, and the image only packs their binaries | Accepted |
| [0017](0017-damage-past-the-recovery-point.md) | A batch says that everything before it was synced | Accepted |
| [0018](0018-share-groups.md) | Share groups: a journal of settlements beside each partition | Accepted |
| [0019](0019-consumer-groups.md) | Consumer groups: the first partition coordinates, each partition keeps its offset | Accepted |
| [0020](0020-limits-and-conditional-publish.md) | Limits, purges and conditional publish: a cut beside the log says what is there | Accepted |
| [0021](0021-messages-travel-together.md) | Messages travel together once they come at a rate | Accepted |
| [0022](0022-dead-letters-that-are-refused.md) | A dead letter that is refused holds back no other | Accepted |
| [0023](0023-quick-consumers-on-fewer-partitions.md) | Consumers that are quick get larger pieces from fewer partitions | Accepted |
| [0024](0024-handlers-of-many-messages.md) | A handler can take many messages at a time | Accepted |
| [0025](0025-caches-by-the-memory-there-is.md) | Caches take a part of the memory there is | Accepted |
| [0026](0026-messages-end-without-a-consumer.md) | A message's time to live ends without a consumer | Accepted |
| [0027](0027-commits-beside-the-work.md) | Commits run beside the shard's work | Accepted |
| [0028](0028-a-cache-as-large-as-its-readers-need.md) | The tail cache is as large as its readers need | Accepted |
