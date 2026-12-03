# 0005. Our own sans-I/O Multi-Raft

- Status: Accepted
- Date: 2026-12-03
- Issue: #21

## Context

Every partition is replicated by its own Raft group, and one node hosts thousands of groups. Per-group heartbeats must be coalesced, the partition log must be the Raft log (no second copy), and the implementation must run inside the deterministic simulator (ADR 0002).

## Decision

Write `deras-raft`, a sans-I/O Multi-Raft library: leader election with pre-vote and check-quorum, log replication with pipelining, joint consensus membership changes, snapshots, leadership transfer, and coalesced heartbeats across groups. It is model-checked with `stateright` and tested in the simulator before it is tuned.

## Alternatives

- **openraft.** Well designed, but its current line is an alpha with an unstable API, it leaves multi-group hosting to the application, and its storage traits do not fit "the log is the Raft log" or coalesced heartbeats without forking.
- **raft-rs.** Proven in production, but it is a single-group library whose storage and message model would need heavy adaptation, and it brings a protobuf toolchain.

## Consequences

- We own the hardest correctness surface in the project, so it gets the most verification: model checking, simulation, Jepsen-style tests, and an external review before 1.0.
- The log, replication, and storage are designed together, which removes a copy and a translation layer on the hot path.
