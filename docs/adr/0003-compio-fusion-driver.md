# 0003. compio with the fusion driver for the data plane

- Status: Accepted
- Date: 2026-12-03
- Issue: #21

## Context

The data plane is thread-per-core and shared-nothing (PLAN 5.2). It needs completion-based I/O (io_uring) for low tail latency, but io_uring is blocked by default container seccomp profiles and disabled on some hardened kernels, so a fallback is required.

## Decision

Use `compio` for the data plane with its fusion driver, which selects io_uring when the kernel allows it and the polling driver otherwise. One compio executor runs per core. The selected driver is logged at startup, exported as a metric, and shown in the console. All compio-specific code lives in the `compio` feature of `deras-io`.

## Alternatives

- **tokio.** Mature and the default for the ecosystem, but work stealing and readiness-based I/O cost tail latency on the hot path. Kept for the control plane.
- **glommio.** Thread-per-core with io_uring, but Linux-only and less active.
- **monoio.** A good fit and kept as the fallback; compio has the broader platform support (IOCP on Windows, polling elsewhere) we want for development.

## Consequences

- Production on Linux 6.1+ uses io_uring; containers without it still run, visibly on the slower path.
- CI runs the driver contract tests on both io_uring and polling.
- Changing runtimes later touches only `deras-io`, because state machines never see the runtime (ADR 0002).
