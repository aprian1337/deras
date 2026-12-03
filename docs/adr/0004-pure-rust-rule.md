# 0004. The pure-Rust rule

- Status: Accepted
- Date: 2026-12-03
- Issue: #21

## Context

C and C++ dependencies complicate cross-compilation, reproducible builds, static binaries, and supply-chain review, and bring memory-safety risk into a system whose job is to keep data intact.

## Decision

The default build contains no C or C++ code, with one exception: the TLS crypto provider. `rustls` uses `aws-lc-rs` by default for performance and FIPS validation; the `pure-rust` feature switches to `rustls-graviola`. CI fails if any crate in the default dependency graph compiles C or C++ code or links a native library, other than the approved crypto provider.

## Alternatives

- **Allow C libraries case by case** (for example zstd or RocksDB). Faster to start, but each exception erodes the build and review story, and the exceptions accumulate.
- **No exception for crypto.** `rustls-rustcrypto` marks itself experimental and not for production, so a fully pure-Rust TLS stack is not yet a responsible default.

## Consequences

- Some features cost more: Zstd encoding uses `ruzstd`, which offers fewer levels than the C library.
- Static, cross-compiled binaries and reproducible builds stay simple.
- The exception list lives in one place and is checked by CI, not by review.
