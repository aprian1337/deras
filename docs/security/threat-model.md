# Threat model

Status: skeleton, written in M0. Most controls below are planned; the **When** column says which milestone delivers each, and **in place** marks the ones that exist today. Review this file at the end of every milestone (PLAN.md 5.10).

## Scope and assumptions

Deras is a message broker run by an operator on hosts they control. Assets, most valuable first:

1. **Acknowledged messages.** Once Deras acknowledges a write, losing, corrupting, or reordering it is a data-loss bug, handled with the same urgency as a vulnerability (SECURITY.md).
2. **Confidentiality of messages and metadata** across namespaces and tenants.
3. **Credentials and keys**: admin credentials, API keys, SCRAM verifiers, TLS keys, encryption keys.
4. **Availability** of the cluster to well-behaved clients while others misbehave.
5. **Integrity of what users install**: crates, binaries, images, and update notices.

Assumptions: the operating system, kernel, and the operator's root account are trusted. Disks can fail, tear writes, and lie about fsync; that is a correctness concern covered by simulation and recovery tests (PLAN.md 10), and listed here only where an attacker can trigger it. The network between clients and nodes and between nodes is hostile.

## Trust boundaries

| Boundary | Crosses it | Authenticated by |
|---|---|---|
| Client to node | Native protocol, gateway protocols (Kafka, MQTT, HTTP) | SCRAM, mTLS, OIDC/JWT, or API key (M5) |
| Operator to node | Admin API, web console, CLI | Same authenticators, admin roles |
| Node to node | Raft replication, metadata, forwarding | mTLS, mandatory in production mode (M5) |
| Node to outside services | Object storage, OIDC discovery, KMS, webhooks | TLS with the egress policy (M5) |
| Node to user code | WASM transforms and filters | Sandbox limits (M9) |
| Maintainers to users | Source, crates, binaries, images, update manifest | Protected branches and tags, trusted publishing, signatures, provenance |

## STRIDE by component

Columns: S for spoofing, T for tampering, R for repudiation, I for information disclosure, D for denial of service, E for elevation of privilege. Component names follow the repository layout in PLAN.md section 7.

### Native protocol and listeners (`deras-proto`, `deras-server`)

| | Threat | Control | When |
|---|---|---|---|
| S | Client claims another principal | Authentication before any request is served; default deny | M5 |
| T | Frames altered on the wire | TLS 1.3 via rustls on every listener once a certificate is configured | M5 |
| R | Client denies having produced a message | Producer principal recorded with the batch; audit stream for admin actions | M5, M7 |
| I | Traffic read on the wire | TLS 1.3; listeners bind to localhost until an address is configured | M5 |
| D | Oversized length field makes the reader buffer gigabytes | Frame length checked against a limit from the first four bytes, before buffering | **in place** (`deras_proto::frame`) |
| D | Malformed frames crash the node | Decoder never panics; fuzzed on every pull request | **in place** (`fuzz/`, CI `Fuzz smoke`) |
| D | Slow or idle clients hold connections and memory | Handshake, auth, and idle timeouts; per-connection memory and in-flight limits; slow-reader detection | M1, M5 |
| D | Compressed batch expands into a memory bomb | Bounded decompression ratio and absolute output size | M1 |
| E | Request reaches an API the principal may not call | Authorization on every API, including reads and idempotent calls; authorization matrix test in CI | M5 |

### Storage (`deras-storage`)

| | Threat | Control | When |
|---|---|---|---|
| T | Records changed on disk outside Deras | Checksums on every record and index entry, verified on read and recovery | M1 |
| T | Torn write after a crash passes as valid data | Recovery truncates at the first bad checksum; tested with power-loss file systems in simulation | M1 |
| I | Disk or backup copied off the host | Encryption at rest with per-segment data keys wrapped by a namespace key | M7 |
| D | One tenant fills the disk | Retention, per-namespace storage quotas, disk-full fencing | M1, M5 |

### Replication and metadata (`deras-raft`, `deras-meta`)

| | Threat | Control | When |
|---|---|---|---|
| S | Rogue process joins the cluster as a node | mTLS between nodes in production mode; node ids issued by the controller, never reused | M5 |
| T | Replication traffic altered or replayed | mTLS; Raft term and index checks reject stale messages | M4, M5 |
| D | Node floods peers or the controller | Per-peer flow control and bounded queues; overload sheds before it accepts work | M4 |
| E | Compromised node rewrites cluster metadata | Metadata changes go through the controller's Raft log with authorization on the admin path; audit stream | M4, M5, M7 |

### Authentication and authorization (`deras-auth`)

| | Threat | Control | When |
|---|---|---|---|
| S | Credential stuffing or brute force | SCRAM with per-user salt and iteration count; rate limits per principal and IP | M5 |
| I | Stored secrets leak through APIs, logs, or debug bundles | Secrets are write-only; API keys stored as Argon2id hashes and shown once | M5 |
| E | Missing check on a "harmless" operation | Generated authorization matrix test runs every endpoint against every role | M5 |
| E | Token from the wrong issuer accepted | OIDC issuer and audience pinned per namespace; JWKS rotation with bounded cache | M5 |

### Admin API and console (`deras-admin`, `deras-console`)

| | Threat | Control | When |
|---|---|---|---|
| S | Cross-site request forgery from another origin | `SameSite=Strict` session cookies plus CSRF tokens; CORS denied unless configured with exact origins | M3, M5 |
| I | Unauthenticated endpoint exposes data | Only `/livez` and `/readyz` are unauthenticated and return no data; endpoint inventory test fails on a new one | M3, M5 |
| T | Stored XSS through resource names | Leptos escaping; raw HTML banned by lint; names validated against a strict character set; nonce-based CSP | M3 |
| R | Admin denies a destructive change | Hash-chained `__audit` stream | M7 |

### Gateways (`deras-gateway-kafka`, `deras-gateway-mqtt`, `deras-gateway-http`)

| | Threat | Control | When |
|---|---|---|---|
| D | Parser bugs in a foreign protocol crash the node | Each decoder fuzzed; same frame and batch limits as the native protocol | M3, M6, M8 |
| E | Gateway maps a client to broader rights than the native path | Gateways call the same authorization layer; conformance tests compare both paths | M3, M6, M8 |

### Outbound connections (`deras-tiered`, OIDC, KMS, webhooks)

| | Threat | Control | When |
|---|---|---|---|
| I | Config makes the node fetch internal URLs (SSRF) | One egress policy: HTTPS only, allow-list per namespace, private and link-local ranges blocked, DNS re-checked on every connection | M5 |
| T | Object store returns altered segments | Segment checksums verified after download; manifest signed | M8 |

### User code (`deras-wasm`)

| | Threat | Control | When |
|---|---|---|---|
| E | Transform escapes to the host | WASM components only, no dynamic native code; no ambient filesystem or network | M9 |
| D | Transform loops or allocates without bound | Fuel and memory limits per invocation | M9 |

### SDK and CLI (`deras`, `deras-cli`)

| | Threat | Control | When |
|---|---|---|---|
| S | Client connects to an impostor broker | TLS with certificate verification on by default; no option silently disables it | M1, M5 |
| I | Broker operator reads payloads | Optional end-to-end encryption in the SDK; broker never sees keys | M5 |
| I | CLI leaks credentials into shell history or logs | Credentials from files or the environment, never echoed | M1 |

### Supply chain, releases, and updates

| | Threat | Control | When |
|---|---|---|---|
| T | Compromised dependency | `cargo deny` (advisories, licenses, bans, sources) and dependency review on every pull request; Dependabot | **in place** (CI `Dependencies`, `Dependency review`) |
| T | Malicious or vulnerable code merged | Protected `main` with required checks; CodeQL; clippy with `unsafe_code` forbidden; mutation, fuzz, and Miri jobs | **in place** (rulesets, CI) |
| T | Compromised CI action | Actions pinned to commit SHAs; `permissions: {}` by default; `zizmor` audits workflows | **in place** (CI `Spelling, licenses, and workflows`) |
| S | Forged release artifacts | crates.io trusted publishing; signed binaries and images with build provenance | trusted publishing **in place**; signing and provenance #25 |
| T | Rollback or freeze of update notices | Update manifest with serial and expiry, signed, checked by clients (PLAN.md 18) | M7 |

## Open questions

- Which node-to-node channels need mTLS outside production mode, if any.
- Whether audit events for reads are on by default, given their volume.
- The key hierarchy for encryption at rest when a namespace moves between clusters.
