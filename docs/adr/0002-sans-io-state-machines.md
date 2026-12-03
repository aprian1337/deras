# 0002. Sans-I/O state machines

- Status: Accepted
- Date: 2026-12-03
- Issue: #21

## Context

Consensus, storage, and queue logic must be correct under crashes, partitions, and slow disks. Those failures are rare and timing-dependent in real systems, so bugs in them are found late and are hard to reproduce. Deterministic simulation testing finds them early, but only if the logic under test does no I/O of its own: no clocks, threads, sockets, files, or randomness.

## Decision

`deras-raft`, `deras-core`, and `deras-storage` are written as sans-I/O state machines that implement one trait:

```rust
pub trait StateMachine {
    type Input;
    type Output;
    fn step(&mut self, now: Instant, input: Self::Input, out: &mut Vec<Self::Output>);
}
```

- Inputs are client requests, peer messages, ticks, and I/O completions. Outputs are replies, peer messages, I/O requests, and timer requests.
- Time is passed in as `now`; randomness is seeded and owned by the state machine; I/O is requested as an output and its result comes back as an input.
- The trait and the time types live in `deras-io`, whose default build has no runtime dependency. The compio driver sits behind a feature, so a sans-I/O crate cannot reach it.
- Two drivers run the same state machines: the production shard runtime and the simulator in `deras-sim`.

## Alternatives

- **Async code on a runtime, tested with a simulated runtime** (as turmoil and madsim do for tokio). Works well for tokio code, but our data plane runs on compio, and simulating a runtime still leaves scheduling nondeterminism inside the code under test.
- **Mocks injected behind traits inside the logic.** Gives control over I/O but not over interleavings, and the logic stays coupled to async control flow.

## Consequences

- Any failure found in simulation replays exactly from its seed.
- State machines are plain synchronous code, easy to test and benchmark by counting instructions.
- Drivers carry the I/O complexity: they translate outputs into real I/O and completions back into inputs.
- Writing logic as explicit state machines is more verbose than async code. We accept that cost for the core crates only; the control plane stays async.
