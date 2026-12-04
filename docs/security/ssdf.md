# NIST SSDF mapping

How Deras meets the practices of the [Secure Software Development Framework 1.1](https://csrc.nist.gov/pubs/sp/800/218/final) (NIST SP 800-218). Each row names the SSDF practice, what the project does, and where it happens, so a reviewer can check it. **Planned** marks practices that do not exist yet, with the milestone or issue that adds them. Review this file at the end of every milestone, together with the [threat model](threat-model.md).

CI jobs are named as they appear on a pull request; `ci.yml` is [.github/workflows/ci.yml](../../.github/workflows/ci.yml) and `security.yml` is [.github/workflows/security.yml](../../.github/workflows/security.yml).

## PO: Prepare the organization

| Practice | What Deras does | Where |
|---|---|---|
| PO.1 Define security requirements | Security requirements are part of the plan: secure defaults, authentication, limits, data protection, and lessons from other brokers' vulnerabilities | [PLAN.md](../../PLAN.md) 5.10, 16.7 |
| PO.2 Roles and responsibilities | Code owners review every change; maintainers handle reports | [CODEOWNERS](../../.github/CODEOWNERS), [SECURITY.md](../../SECURITY.md) |
| PO.3 Supporting toolchains | Pinned Rust toolchain; CI tools installed at fixed versions; actions pinned to commit SHAs | [rust-toolchain.toml](../../rust-toolchain.toml), `ci.yml` |
| PO.4 Criteria for security checks | A pull request merges only when the `CI result` check passes, which requires every job below; the ruleset makes it mandatory | [.github/rulesets](../../.github/rulesets), `ci.yml` job `CI result` |
| PO.5 Secure environments | Workflows default to `permissions: {}`, grant the minimum per job, and do not persist checkout credentials; secrets live only in the protected release environment | `ci.yml`, [release-plz.yml](../../.github/workflows/release-plz.yml) |

## PS: Protect the software

| Practice | What Deras does | Where |
|---|---|---|
| PS.1 Protect code from unauthorized change | Protected `main` (pull requests only, required checks, up-to-date branches); protected release tags; secret scanning with push protection | [.github/rulesets](../../.github/rulesets); push protection tracked in #27 |
| PS.2 Let users verify releases | crates.io trusted publishing with no long-lived token; signed binaries and build provenance attestation are **planned** | [release-plz.yml](../../.github/workflows/release-plz.yml); signing in #25 |
| PS.3 Archive and protect each release | release-plz tags each version and writes its changelog from the commits; SBOM per release is **planned** | [release-plz.toml](../../release-plz.toml); SBOM in M1 (`dist`) |

## PW: Produce well-secured software

| Practice | What Deras does | Where |
|---|---|---|
| PW.1 Design to meet security requirements | STRIDE threat model per component; sans-I/O state machines so failure handling is testable | [threat-model.md](threat-model.md), [ADR 0002](../adr/0002-sans-io-state-machines.md) |
| PW.2 Review the design | Significant decisions go through ADRs in review; the threat model is reviewed every milestone | [docs/adr](../adr/README.md) |
| PW.4 Reuse well-secured software | Dependency policy: licenses, advisories, bans, and sources checked; unused dependencies rejected; native code only for the crypto provider; dependency review on every pull request | [deny.toml](../../deny.toml), `ci.yml` job `Dependencies`, `security.yml` job `Dependency review`, [ADR 0004](../adr/0004-pure-rust-rule.md) |
| PW.5 Secure coding practices | `unsafe_code` forbidden workspace-wide; clippy pedantic with `unwrap`, `expect`, and `panic` warned and denied in CI; crash-only design | [Cargo.toml](../../Cargo.toml) lints, `ci.yml` job `Clippy`, and `cargo xtask lints` in job `Dependencies`, [CLAUDE.md](../../CLAUDE.md) |
| PW.6 Configure the build | Warnings are errors in CI; release builds abort on panic; reproducible lockfile builds | `ci.yml` (`RUSTFLAGS: -D warnings`), [Cargo.toml](../../Cargo.toml) profile |
| PW.7 Review and analyze code | Every change is reviewed by a code owner; CodeQL for Rust and workflows; `zizmor` for workflow security; OpenSSF Scorecard | `security.yml` jobs `CodeQL` and `OpenSSF Scorecard`, `ci.yml` job `Spelling, licenses, and workflows` |
| PW.8 Test executable code | Unit, property, and integration tests on Linux and macOS; deterministic simulation with fault injection; mutation testing on changed code; fuzzing of decoders; Miri on buffer-handling crates | `ci.yml` jobs `Test`, `Mutation testing`, `Fuzz smoke`, `Miri`; `cargo xtask sim` |
| PW.9 Secure default settings | Authentication required, localhost binding until configured, TLS on once a certificate exists; only `deras dev` is insecure and labels itself. **Planned** for M1 and M5 | [PLAN.md](../../PLAN.md) 5.10 |

## RV: Respond to vulnerabilities

| Practice | What Deras does | Where |
|---|---|---|
| RV.1 Identify vulnerabilities | Private vulnerability reporting; advisories database checked on every pull request; Dependabot updates | [SECURITY.md](../../SECURITY.md), `ci.yml` job `Dependencies`, [dependabot.yml](../../.github/dependabot.yml) |
| RV.2 Assess, prioritize, and fix | Acknowledgement within 3 working days, assessment within 7; fixes ship with a GitHub Security Advisory and a CVE where applicable | [SECURITY.md](../../SECURITY.md) |
| RV.3 Find root causes | A fix lands with a regression test; a bug found by simulation lands with the seed that reproduces it, and a fuzz crash with its input as a test. The threat model records the class of bug and its control | [CLAUDE.md](../../CLAUDE.md) testing rules, [CONTRIBUTING.md](../../CONTRIBUTING.md), [threat-model.md](threat-model.md) |
