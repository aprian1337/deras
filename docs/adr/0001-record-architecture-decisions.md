# 0001. Record architecture decisions

- Status: Accepted
- Date: 2026-12-03
- Issue: #21

## Context

Deras is a storage system that will be maintained for years by people who were not present when its foundations were laid. Decisions such as the runtime, the consensus implementation, and the on-disk format are expensive to reverse, and the reasons behind them are easily lost. `PLAN.md` states the decisions but is edited continuously, so it cannot also serve as their history.

## Decision

Record every significant decision as an Architecture Decision Record in `docs/adr/`, following the process in `docs/adr/README.md`. A decision is significant if it changes an invariant in `CLAUDE.md`, a decision row in `PLAN.md`, a public API, the wire protocol, or an on-disk format.

## Alternatives

- **Decisions only in `PLAN.md`.** Keeps one document, but loses the alternatives and the reasoning once the plan is edited.
- **Design documents in issues or discussions.** Easy to write, hard to find later, and not versioned with the code.

## Consequences

- Reviewers can ask "where is the ADR?" for changes that touch invariants.
- Superseding an ADR is cheap, which keeps decisions revisable without losing history.
- ADRs add a little process to significant changes; small changes need none.
