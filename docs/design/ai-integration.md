<!--
SPDX-FileCopyrightText: 2026 The Deras Authors
SPDX-License-Identifier: Apache-2.0
-->

# AI integration: diagnosis, assistants, and safe actions

- Status: Proposed design, for review. Nothing in here is built.
- Date: 2026-12-31, against `main` at `5c80d19`
- Milestone: M3, with parts in M5 and M7 (section 9). PLAN.md 5.12 has the summary.
- Becomes, when the work starts: an ADR for the decisions in section 2, changes to PLAN.md 5.10, and a new component in `docs/security/threat-model.md`
- Decided: the lock of 5.3 is off until an operator turns it on (section 10)

Text marked **(inferred)** is our reasoning and not something a source says. Thresholds in section 6 are starting values, to be set by the planted-fault tests of 6.6.

## 1. Summary

An assistant connected to Deras should answer "why is this queue stuck?" with the cause and the evidence, and should never be able to lose data by itself.

1. **The broker finds causes, the model explains them.** A deterministic rule engine inside Deras correlates what the node measures and returns findings. On public benchmarks, models that search raw telemetry on their own find the full root cause in a minority of cases [1][2]. No broker offering we read does this correlation for the broker itself.
2. **One engine, four doors.** `deras diagnose`, the console, the admin API and MCP return the same findings. MCP is an adapter, not the feature.
3. **The broker enforces safety, not the MCP server.** The adapter runs on the agent's side, so nothing in it can be trusted.
4. **A person approves a plan in the console, and the broker carries it out.** The model never receives a token, a code or anything else it could present, replay or leak.
5. **Honest limit in M3.** The native protocol has no authentication until M5, and anyone who can connect can read, write and delete [3]. Agents that use MCP always need an approval. The lock that asks for one from every client is off until an operator turns it on, so without it a shell can still delete a stream. Even with it, M3 does not stop a program with network access that consumes and acknowledges messages directly. Section 5.4 says exactly what holds when.

Deras itself never calls a model and sends nothing to one.

### What changed from the first proposal

| First proposal | Now | Why |
|---|---|---|
| A person approves destructive actions through the CLI | Only in the console, with a fresh proof of identity. The CLI can list and refuse plans, never approve them | An agent with a shell can run any command the person can, and can drive a terminal prompt |
| The gate belongs to the MCP server | The gate is in the broker. Agents always pass it; with the lock on, so do the CLI, the SDK, the native protocol and HTTP | A gate in the MCP server could be left out by whoever runs it. The lock closes the way around through `deras stream delete orders --yes` |
| An MCP endpoint in M3 | `deras mcp`, a local command over stdio, in M3. The network endpoint follows in M5 | A network endpoint needs TLS and OAuth, which are M5 |
| Delete, purge and position reset are destructive | Also: redrive, shorter retention, weaker `fsync`, turning off dead letters, lower delivery limits, more partitions | Each loses messages, repeats work or cannot be undone |
| Payloads are hidden | Also hidden or marked: headers, keys, subjects, reject reasons, consumer names | All of them are written by producers and consumers, so all can carry instructions |
| Every action is logged | The same, but in a local log in M3, because the `__audit` stream is M7 | The M7 stream comes too late for M3 |
| JSON output on every command, as a new feature | It exists. What is missing is errors as JSON and an exit status for "a person has to approve" | `docs/terminal-output.md` |

## 2. Decisions

| # | Decision | Main alternative, and why not |
|---|---|---|
| D1 | A new crate `deras-ops` holds the rules as pure functions: measurements in, findings out. No I/O, clock or randomness, like the other state machine crates | Rules inside the MCP server: the console and CLI would not have them, and the simulator could not test them |
| D2 | `deras mcp` is a subcommand that speaks MCP on stdio and calls the admin API with an agent credential | An endpoint inside the broker from the start. KIP-1318 rejects embedding because it couples AI tooling to the broker's stability and widens its attack surface [4]. We agree for M3 and revisit in M5 with authentication in place |
| D3 | Use the official Rust SDK, `rmcp` | Our own implementation. The protocol changed a lot in July 2026 [5], and the SDK passes the conformance suites of both current versions [6] |
| D4 | Speak protocol versions 2026-07-28 and 2025-11-25, with the core tools feature only | Relying on elicitation, tasks, apps or skills over MCP: support differs per client [7] |
| D5 | Approval means that the broker executes a stored plan when a person approves it | A signed approval token that the client presents, as in KIP-1318 [4]. It passes through the agent's process, so it has to be bound, expired and protected from replay, and it can still leak |
| D6 | Tools are split by class, and a tool of a class that is off is not listed | One tool with an `action` argument for reads and writes: clients decide by per-tool hints, so they could not tell the two apart |
| D7 | No tool publishes messages | A publish triggers work in other systems and is a way out for stolen data **(inferred)** |

## 3. What others offer

| Offering | What it has | Where it stops |
|---|---|---|
| KIP-1318, Kafka [4] | Under discussion. A wide admin surface, a taint guard, approval tokens for destructive tools, dry runs, redaction, an audit topic | The guard is "best-effort, not a complete defense". `mcp.readonly` defaults to `false`, and the page gives two different defaults for which tools are on. Lag is a number per partition; "AI-driven operations (lag remediation, DLQ analysis)" is listed as a possible future extension |
| Confluent, local server [8] | Tools for topics, groups and lag, with read-only and destructive hints. Helpers that explain why a tool is missing | `read_only` is an option that defaults to off. Diagnosis covers connectors and Flink statements |
| Confluent, managed servers [9] | Almost all read-only, with summaries and fix suggestions for connectors | Asks the client to confirm changes, "but the client decides whether to show that prompt" |
| Amazon MQ's RabbitMQ server [10] | Changing tools are off by default, 31 or 61 tools, health checks, 16 skills | Returns raw management data. Its docs say that going from 61 to 31 tools cut idle descriptions from about 2,300 to 900 tokens |
| StreamNative [11] | Kafka and Pulsar admin tools, split into read and write tools | `--read-only` has to be asked for. Speaks protocol versions up to 2025-11-25 |
| Redpanda [12] | A gateway that hosts and proxies MCP servers | The pages we read describe no diagnosis of the broker |
| Postgres MCP Pro [13] | Database health checks and index tuning with established algorithms, then the model explains | Its quick start shows unrestricted access. Its network transports have no authentication |
| Elasticsearch health report [14] | Not an AI feature, and the best model for ours: each problem has a symptom, impacts, a cause, an action, affected resources and a help link | One moment in time. The full analysis is costly, so automated polling should turn it off |
| LinkedIn Burrow [15] | Judges a consumer over a sliding window: is it committing, does the lag grow | Consumers only. Its lesson: "Setting thresholds for lag is a losing proposition" |

Not covered: Solace (its repository could not be cloned from here) and NATS (a search showed only community servers, which we did not read).

**What makes Deras better, not equal (inferred):**

- Causes instead of numbers, for the broker itself, with the causes that were ruled out.
- The approval is enforced where the data is, and one setting extends it to every client.
- One binary. There is no separate package that someone could imitate, as happened with a fake Postmark server on npm [16].
- Quality is measured in public: planted faults, with the hit rate per rule in the docs.

## 4. MCP: what to build on

### 4.1 The protocol today

The current version is 2026-07-28 [5]. What matters for Deras:

- There are no sessions and no handshake. Each request carries its version and the client's capabilities.
- A server no longer sends requests. To ask for input it returns `input_required`, and the client calls again with the answer.
- Roots, sampling and logging are deprecated, so we use none of them.
- Tasks are an extension. A plan's ID, polled with `get_plan`, does the same with every client, and the specification suggests such explicit handles.
- `ttlMs` and a stable order of tools are required or recommended, and help prompt caching.
- Tool annotations are hints. Clients must not trust them, and "every property is a hint" [17]. We set them truthfully and rely on none of them.

### 4.2 What clients support

| Feature | State | What we do |
|---|---|---|
| Tools over stdio | The common ground of every client we checked | M3 |
| Bearer token or OAuth over HTTP | Codex reads a token from an environment variable or uses OAuth [18] | M5 |
| Elicitation | Claude shows forms and links in interactive sessions; not in `claude -p` or unattended runs. A link must be `https` [19] | A convenience that opens the approval page, where the client offers it. Never the approval |
| Tasks, Skills, Events over MCP | Some hosts, by the official matrix [7]. Events are in beta | Later |
| MCP Apps | Many chat hosts, not Claude Code [7] | Later, for charts only. Never for approval, because the agent's side renders them |

**Elicitation is not a human approval.** A Claude Code hook can answer one with `action: accept` before any dialog appears [20], and Codex is reported to approve all of them when its approvals are bypassed [21]. The answer comes from the client, and the client belongs to the agent.

### 4.3 The Rust SDK

Checked on 2026-12-31 with `rmcp` 3.17.1:

| Question | Result |
|---|---|
| License, advisories, sources | Passes this repository's `deny.toml` (`advisories ok, bans ok, licenses ok, sources ok`) |
| C or C++ | None. The only crate in the tree that declares `links` is `wasm-bindgen-shared`, which is for WebAssembly targets |
| Size | 13 crates that `Cargo.lock` does not have yet, with stdio, HTTP server, request state and elicitation on. Stdio alone needs fewer |
| `unsafe` | Three small `libc` calls in its stdio and child process transports. None in our code |
| Rust version | Needs 1.88; the workspace has 1.98 |
| Conformance | Its roadmap reports 100% for 2025-11-25 and 2026-07-28 [6] |

- It needs `tokio`, so only `deras-cli` depends on it, never a data-plane crate. Default features are off.
- For M5: its HTTP server accepts only loopback hosts by default, but **does not check `Origin` unless told to**. The specification requires that check. Turn it on with `enforce_origin_validation` and test it.
- It moves fast (3.0 in July, 3.17 in December), so an update is a reviewed change with the conformance tests.

## 5. Safety

### 5.1 Threats, and what stops each

| Attack | Seen in the wild | Control | Rule |
|---|---|---|---|
| Instructions inside a message, read by the assistant | Supabase, July 2025: a support ticket made an assistant read a secret table and post it back [22] | Contents hidden by default. After reading them the model still has no authority to destroy or publish. Marking data as untrusted "reduced risk but did not eliminate it" [23], so it is a help and not the control | S3, S4 |
| The same through names, headers, subjects, reject reasons | **(inferred)** | Own words and foreign text never share a field. Foreign text is cut, escaped and labelled. Reject reasons and headers count as contents | S4 |
| Confused deputy: the assistant uses rights the person did not mean to lend | GitHub MCP server, May 2025: a broad token plus an issue with instructions [16] | A credential of its own for each agent, with a ceiling that no role can raise | S2 |
| Token passthrough | Forbidden by the specification [24] | `deras mcp` sends only its own credential. In M5 the endpoint accepts only tokens issued for it | S10 |
| DNS rebinding against a server on localhost | CVE-2025-66414 in the TypeScript SDK; stdio is not affected [25] | Stdio in M3. In M5: exact `Host` and `Origin` lists, and authentication on localhost too | S10 |
| An endpoint without authentication | nginx-ui, March 2026, CVSS 9.8 [16] | The inventory test that PLAN 5.10 has already covers `/mcp` | S10 |
| Tool poisoning, or a tool list that changes later | Invariant Labs, April 2025 [16] | Descriptions are constants in the binary, with a snapshot test. Nothing from the broker's data goes into them | S5 |
| Command injection in the MCP server | The most common entry in the ledger we read [26] | No tool starts a process, takes a path or opens an address | S6 |
| An agent destroys data by mistake | Nine incidents from June 2025 to July 2026 [27]. In one, a two-person rule did not apply because the agent used the engineer's own role | The plan, the lock and the trash below, and an identity of its own | S1, S7, S8 |
| A person approves without reading | OWASP lists it as human-agent trust exploitation [28] | The page shows what the broker worked out, larger than the agent's reason. The person types the name of the target. At most 5 plans wait at once | S7 |

### 5.2 Classes

- **Read:** changes nothing. Always on when AI access is on.
- **Change:** can be set back, and removes nothing. Off until an administrator turns it on.
- **Destructive:** loses messages or positions, makes consumers repeat or skip work, weakens durability, or cannot be undone. Off until an administrator turns it on, and then only as a plan.

The class follows from **the effect of the arguments**, not from the name of the command. Raising `retention_ms` is a change; lowering it is destructive. The broker decides with one table over every setting:

| Destructive | Why |
|---|---|
| Delete a stream or subscription, purge a stream or subscription | Messages or state are gone |
| Move a group's position | Work is repeated or skipped |
| Redrive dead letters | Consumers do the work again, with effects outside Deras |
| Lower `retention_ms`, `retention_bytes`, `max_messages`, `max_bytes`; any change of `subject_limits` or `timestamp_type` | Messages may go sooner |
| `delete_acked=true`, `keep_unread=false`, `overflow=drop-oldest` | Messages may go sooner |
| A weaker `fsync` | An acknowledged write could be lost |
| `dead_letter=false`, `dead_letter_expired=false`, a lower `max_deliveries` or `expire_after_ms` | Failed messages or groups vanish sooner |
| More partitions | Keys move, and partitions cannot be merged before M4 |
| A setting the table does not know | Fails closed |

### 5.3 The approval

```text
 agent ── propose ──► broker: works out the effect, stores the plan, answers with its code
   │                    │
   │ tells the person   │ shows the plan, from the broker's own data
   ▼                    ▼
 person ── signs in to the console, types the target's name, proves who they are
                        │
                        ▼
                      broker: checks again, executes, logs ──► agent sees "done" with get_plan
```

**A plan holds** the action, the target's UID and epoch, the arguments, who asked and with which credential, the reason in the agent's words, the effect as counts (messages, bytes, subscriptions, consumers attached now, publishes in the last hour), whether it can be undone, and an end 15 minutes later.

**On approval the broker checks again:**

1. The approver is a person's account with the right to do it, and not the one that proposed. A credential of kind agent can never approve, whatever role it has.
2. The proof is fresh, made for this plan: the password in M3, a passkey from M5. A session cookie is not enough.
3. The target has the same UID and epoch. A stream that was deleted and created again under the same name is another stream.
4. The effect did not grow by more than 10%, and no new consumer attached. Otherwise the plan fails and has to be proposed again.

Then the broker executes it once. A plan is approved, refused, withdrawn, expired or failed, and never waits again.

**Who needs a plan.** `admin.approvals` in the configuration has two values:

- `"agents"`, the default: a credential of kind agent always needs an approved plan. Everyone else deletes and purges as today, with the question on the terminal or `--yes`.
- `"everyone"`: **the lock.** The broker refuses the operations of 5.2 from every client without an approved plan.

Deleting stays direct unless an operator asks for more (decided 2027-01-01). The price is that the default does not stop an agent with a shell from running `deras stream delete orders --yes`. So the "Connect an assistant" page and the node's `overview` say whether the lock is on, `deras doctor` suggests it when an agent credential exists, and the trash below is always on.

The lock covers `DeleteStream`, `PurgeStream`, `DeleteSubscription`, `PurgeSubscription`, `SeekSubscription` without `dry_run`, and the listed changes in `AlterStream` and `AlterSubscription`, on the native protocol and on HTTP.

- With the lock on, `deras stream delete orders` files a plan, prints its effect and the address of the page, and ends with exit status 3. `--wait` waits for the person.
- The setting is in the configuration file only, which root owns in the packages. No API changes it.
- `deras dev`, the embedded node and Testcontainers ignore it.
- For automation, a person can allow a credential in the console to do one kind of action on matching names, such as deleting `ci-*`, with an end date and a rate. Agent credentials cannot get this.
- Redrive has to become one operation of the broker. Today the client consumes the dead letters and publishes them again, which the broker cannot tell from ordinary work.

**The trash.** A deleted stream leaves the names at once and refuses clients, but its files stay for 72 hours, and `deras stream restore` brings it back with its subscriptions. When the disk reaches its limit, the oldest trash goes first, logged and counted. Erasing at once is its own choice in the plan. A move of a position records the old one, so it can be moved back. A purge cannot be undone, and the plan says so.

### 5.4 When the agent has a shell on the same machine

This was the hole in the first proposal. An approval only means something if the agent cannot make it. What holds depends on where the agent runs:

| The agent has | In M3 | From M5 |
|---|---|---|
| Only the MCP tools | Holds | Holds |
| A shell as a user other than the node's, and the native port in reach | **By default nothing stops it:** the CLI deletes with `--yes`. With the lock on, the operations of 5.3 hold, **but the data itself does not:** the agent can read any stream, and can consume and acknowledge a queue until it is empty | Holds, with or without the lock, if that user has no credential for the data or for administration. The native protocol asks for one |
| A shell as the person who approves, with their browser signed in | A stolen session is not enough, because the password is asked again. A program that logs keys or alters the browser can still get through | A passkey that requires user verification needs the person's finger, face or PIN. An altered page could still show one plan and approve another. Approving from a second device closes that |
| The node's own user, root, `sudo`, or the Docker socket | **Nothing in Deras holds.** It can delete the files | The same. Only separation by the operating system, backups and replicas on other machines help |
| `deras dev` | Not protected, by design. It says so | The same |

A software authenticator can fake user verification for a passkey registered with it [29]. So registering a passkey needs the password and is logged, and an administrator can see every registered key.

What Deras does about the rest:

- The packages and the image already run the node as its own user [3].
- `deras doctor` warns when the person running it can write to the data directory, can use the Docker socket next to a containerized node, or when an agent credential and an administrator's credential are readable by the same user.
- The "Connect an assistant" page in the console and the docs show the table above in plain words, before the first token is made.

### 5.5 The rules, and the test that proves each

| # | Rule | Test |
|---|---|---|
| S1 | Without an approved plan, no destructive operation runs for an agent credential on any node, nor for any client on a locked node | A table of every API, setting and direction runs on the native protocol, HTTP, SDK, CLI and MCP, with the lock off and on. Each destructive row that needs a plan is refused, and the data is byte for byte the same. A new API or setting without a row fails the build |
| S2 | An agent credential cannot approve, make or change credentials, open contents, or change the lock, whatever role it gets | A property test gives it random role sets and calls every endpoint |
| S3 | Contents, headers, keys and reject reasons leave only for a stream that a person opened to that credential, for a limited time, and only through `peek_messages`. Peeking consumes nothing | Canary strings in every such field; every tool, error, event and log is searched for them. The subscription's state is the same after a peek |
| S4 | Foreign text only appears in fields named for it, at most 128 characters, with control, direction, zero-width and tag characters escaped. `summary`, `cause`, `impact` and `next_steps` are our words | Fuzzing of every name and text field; a snapshot test on the shape of every answer; a lint that sentences take foreign text only through one type |
| S5 | Tool names, descriptions and schemas are constants | A snapshot of `tools/list` per configuration, equal before and after hostile resource names are created |
| S6 | No tool runs a command, takes a path or opens an address | A test over the schemas for such parameters, and the process runs under a system call filter without `execve` in the test |
| S7 | A plan runs at most once, for the target and effect shown, after a fresh proof by another identity, before it ends | A model of the plan's states in `models/`, plus tests for a recreated stream, a grown effect, two approvals at once, a crash between approval and execution, and an ended plan |
| S8 | A deleted stream can be restored for 72 hours, or until the disk needs the room, and early removal is logged and counted | A crash test restores after a kill at every step; a simulation fills the disk |
| S9 | Every call by an agent and every plan is in the admin log with who, what, when and the result, without contents or secrets. Agents cannot remove entries | The number of calls equals the number of entries; entries are chained by hash, and an edited file is reported |
| S10 | From M5: the endpoint refuses a foreign `Host` or `Origin`, a missing token, and a token for another audience, and never forwards the caller's token | One test for each, on localhost too |
| S11 | An agent cannot slow the node: at most 60 calls a minute, 2 at once, one profile at a time, answers of at most 32 KiB, each with a deadline | A client that floods every tool while the benchmark runs; throughput stays within the run-to-run spread |
| S12 | Secrets never appear in an answer | Canary values in every secret of the configuration and every credential; every answer, log and debug bundle is searched for them (the rule is PLAN 5.10's) |

S1 and S2 are the two that matter most. The others limit the damage when a model is misled.

## 6. Diagnosis

### 6.1 Why rules and not only a model

ORCA-bench gave agents metrics, logs, traces and source code for injected faults. The best model named every root cause in 25.3% of the medium tasks and 10.0% of the hard ones; agents went for the loudest symptom, and between 26% and 40% of telemetry queries failed or came back empty [1]. A survey of 2026 results names the same failures: an early guess kept, silence read as health, and data that was never collected [2].

So the broker does the parts that models are weak at: it keeps the baseline, joins the signals, checks the causes that look alike and says what it could not check. The model does what it is good at: understanding the question, reading the finding next to the user's own code and logs, and explaining.

### 6.2 Signals

Per shard, all of them plain counters that only the shard writes:

| Signal | Used for |
|---|---|
| Busy time by activity: connections, produce, fetch, deliver, settle, journal, commit, retention, scrub, recovery, metadata, forwarding between shards, compression | High CPU, by cause and not by guess |
| Longest time one step held the loop | Stalls. The Seastar project lowered its default for reporting one from 200 ms to 25 ms [30] |
| Batches, records and bytes, in and out, per partition | Hot streams, small batches |
| Requests that reached the wrong shard, refused, throttled | Routing, overload |
| Write and `fdatasync` time, queue depth, bytes per sync | Slow disk |
| Memory by owner: caches, buffers, queue windows, strays, subject index, partitions, connections | Memory growth |
| Per subscription: deliveries, acks, nacks, releases, rejects, expired locks, handling time, dying, strays, free consumer capacity, blocked key lanes | Everything about queues |
| Per group: commits, joins, leaves, rebalances | Lag |

From the system, once a second, outside the shards: resident memory, CPU time stolen or throttled, disk use, open files, and Linux pressure stall information, which gives the share of time that tasks waited for CPU, memory or I/O over 10, 60 and 300 seconds, per cgroup too [31].

From the node: configuration changes, starts, crash records (they exist today in `crashes/`), storage notices, the I/O driver in use, watchdog stalls, and the disk's own measured speed in `io-profile.toml`.

### 6.3 History

Finding a cause needs "since when" and "compared with what", so the node keeps a short history of its own:

- 1 second for 10 minutes, 10 seconds for 2 hours, 1 minute for 24 hours: 2,760 points, about 11 KiB per series at 4 bytes a point.
- About 300 series for the node, and 10 for each of the 50 busiest resources in the two coarser steps: about 7.5 MiB. The limit is 16 MiB, set in the configuration, and the finest step goes first when it is reached.
- The last 10 minutes are also written to a file of at most 1 MiB every 10 seconds, so a crash report comes with what happened before the crash.

Long-term metrics stay in the user's own monitoring.

### 6.4 The catalogue

A rule fires only when its condition held for the time given, or for 60 seconds when none is given. "Told apart by" is what the finding lists under causes ruled out.

| Rule | Fires when | Told apart by | First next step |
|---|---|---|---|
| `cpu.busy_shard` | A shard is busy over 85% | The activity that explains at least 60% of the increase: small batches, compression, redelivery, filters, scrub, recovery, connections coming and going, forwarding. Then the streams and clients behind it | Depends on the activity: batch in the producer, fix the consumer, add partitions |
| `cpu.starved` | Steal, cgroup throttling or CPU pressure is high while work per second does not grow | `cpu.busy_shard`: there the work grows | Whole cores, or a higher CPU limit |
| `cpu.stall` | One step held a shard for over 25 ms | Starved CPU, a slow disk in a blocking call, one large request | Report it with the bundle: a stall without an outside cause is a bug |
| `cpu.slow_driver` | The polling driver is in use on Linux and a shard is busy | | Allow `io_uring` |
| `memory.accounted` | Memory grows and an owner explains it | Which owner: strays, subject index, connections, caches still filling up to their limit (normal) | The setting that bounds that owner |
| `memory.unexplained` | Resident memory less every owner grows for 30 minutes | Memory the allocator keeps after a peak, which stays flat | Bundle and report: possible leak |
| `memory.pressure` | Memory pressure or kills in the cgroup | The node's own growth | Raise the limit to the ceiling that the node logs at start |
| `disk.slow_sync` | The p99 of a sync is over 5 times the measured speed of this disk | Own load (queue depth), other programs on the disk (I/O pressure while our own bytes are low), many partitions syncing few bytes each, a disk almost full | Name the other load, or fewer partitions, or the disk |
| `disk.filling` | At the present rate the disk reaches its limit within 24 hours | Who holds the space: retention, a subscription that does not read, delayed messages, dead letters, trash, journals | The subscription or setting that holds it |
| `disk.damaged` | A checksum failed, a sync failed, or a range cannot be read | A tail cut after a crash, which is normal | Check the disk now. Damage is never repaired by a tool |
| `lag.falling_behind` | Over a sliding window the lag grows and commits advance | Traffic peak that is draining (no finding, with the time until it is done), one partition only, broker-side limits | More members up to the partition count, or faster handling |
| `lag.stopped` | There is lag and no commit advances | No members, members that joined and do not commit, a paused group | The member that went silent, and since when |
| `lag.one_partition` | One partition holds over half of the lag | A hot key, a record that fails again and again, a slow member | The offset where it stands |
| `lag.rebalance_loop` | 3 or more rebalances in 10 minutes | A deployment (each member leaves once), a session timeout shorter than the handling time | `session_timeout_ms`, or the member that comes and goes |
| `queue.no_takers` | Messages are ready and none goes out | No consumers, paused, no free capacity, all in flight, a blocked key lane, a standby waiting for a silent active consumer, 100,000 strays | The one that applies |
| `queue.held` | In flight stands at the limit and settlements stopped | Long work that extends its locks | The consumers that hold messages |
| `queue.redelivery_loop` | Over 20% of deliveries are repeats | Expired locks (handling time over the lock), nacks, disconnects, releases during a deployment | Longer lock, `touch`, or fix the handler |
| `queue.poison_message` | A few messages cause over half of the redeliveries | A failing dependency, which hits all messages alike | Look at that message. Rejecting it needs a person |
| `queue.dead_letters` | Dead letters come faster than the baseline | By reason: rejected, too many deliveries, expired | By reason |
| `queue.dead_letter_blocked` | Dying messages grow | The dead-letter stream refuses writes, because it or the disk is full | Room for the dead-letter stream |
| `stream.hot_partition` | One partition gets over 3 times the median and its shard is busy | A hot key or subject, a producer that names the partition | A better key. Splitting comes in M4 |
| `producer.refused` | Publishes are refused | `stream_full` and who holds it, `storage_full`, two producers with one name fencing each other, too large | By error code |
| `node.limits` | Over 80% of open files, connections, partitions or a queue between shards | | Which limit, and where to set it |
| `node.crashed` | There is a new crash record | One crash or a loop, the same place in the code each time, out of memory instead of a panic | The bundle. The number of the known issue, from M5 |
| `node.bug` | An internal error, a shard stuck at the watchdog, or a counter that contradicts another, such as more settled than delivered | Everything above | The bundle |
| `change.correlated` | A finding began within 10 minutes after a setting, version, start or set of consumers changed | It is attached to the other finding, and never a cause by itself | Compare before and after |

Severity comes from the effect: critical when data is at risk or work stands still, warning when it will if nothing changes, info otherwise.

### 6.5 What a finding contains

```json
{
  "id": "f_7Q2M",
  "rule": "queue.poison_message",
  "severity": "warning",
  "confidence": "confirmed",
  "since": "2027-02-03T08:52:10Z",
  "where": { "stream": "orders", "subscription": "billing", "partition": 3 },
  "summary": "One message causes 94% of the redeliveries of this queue.",
  "cause": "The consumer gives the message at offset 88121 back at every attempt. It was delivered 9 of 10 times.",
  "impact": "It blocks nothing else. At the next failure it goes to the dead-letter stream.",
  "evidence": [
    { "metric": "redeliveries", "value": 412, "unit": "1/15m", "baseline": 3 },
    { "metric": "redeliveries_of_top_message_share", "value": 0.94 },
    { "metric": "acks", "value": 18230, "unit": "1/15m", "baseline": 18100 }
  ],
  "ruled_out": [
    { "cause": "lock too short", "because": "the median handling time is 40 ms and the lock 30 s" },
    { "cause": "consumers restarting", "because": "no consumer left in the window" }
  ],
  "next_steps": [
    { "class": "read", "tool": "describe", "arguments": { "scope": "subscription:orders/billing" }, "why": "see the attempts of the message" }
  ],
  "help_url": "https://deras.aprian1337.dev/docs/diagnosis/queue-poison-message/"
}
```

- **Confidence** has three levels with a fixed meaning. `confirmed`: the numbers add up to the effect, or an invariant is broken. `likely`: two independent signals agree and the causes that look alike are ruled out. `possible`: they only happened together.
- **`not_checked`** in the answer lists each rule that could not run and why, so nobody reads silence as health. `healthy` lists the areas that were checked and are fine.
- One cause gives one finding. Its effects point to it with `caused_by`, so a slow disk does not come back as eight findings.
- **Small by default.** The finding above, in an answer of its own, is 1.3 KB, about 320 tokens at 4 bytes a token. `concise` returns at most 10 findings and 5 affected resources each, and says how many more there are. Anthropic's guide measured a concise answer at about a third of a detailed one, and Claude Code cuts a tool's answer at 25,000 tokens by default [32]. Our hard limit is 32 KiB, about 8,000.

### 6.6 How good it is, measured

1. **Planted faults.** Each rule has at least one scenario that must fire it and one look-alike that must not. Disk, clock and crash faults come from `deras-sim`, where time and the disk are simulated and a seed repeats a run. Consumers that misbehave, CPU limits and full disks run against a real node.
2. **Healthy runs.** The benchmark workloads W1 to W7, a rolling restart of consumers and a traffic peak that drains must produce no warning.
3. **Two faults at once.** At least 20 pairs, because naming only one of several causes is where agents fail most [1].
4. **Bars for M3.** The right cause on top in at least 95% of single faults, both causes in at least 80% of pairs, no warning in healthy runs, and found within 2 minutes of the condition. The table with the result of each rule is generated into the docs.
5. **With a model, by hand.** A script asks an assistant that the person running it already has the questions behind 20 of the scenarios, with the tools and without. It is never part of CI, because the project pays for no AI.

### 6.7 What it costs the hot path

We measured the building blocks in a small Rust program, best of 7 runs, on a shared 2.1 GHz Xeon cloud machine. This is not Deras, only an estimate:

| Work | Time |
|---|---|
| Six counters that one thread writes | 2.5 ns |
| One histogram record | 3.0 ns |
| Reading the clock | 25 ns |
| All of a step: two clock reads, two histograms, six counters, one partition's counters | 71 ns |
| The 10 busiest of 20,000 partitions | 10 µs |

The clock is most of it, so the rules for the code are:

- Read the clock once per step of the event loop and never per message. At 10,000 steps a second, 71 ns is 0.07% of a core. At 400,000 steps a second it would be 3%, which is too much, so time between activities is taken only when the activity changes.
- Per message at most one counter per outcome.
- No allocation, no shared atomics, and no lock. Shards send their numbers to the control plane once a second, which PLAN 5.14 plans already. The rules run there.
- Checked by the existing gates: zero allocations, at most 2% more instructions per hot path, and a W1, W3 and W6 run with and without it that differ by no more than two equal runs do.

## 7. The tools

Fields common to all: `readOnlyHint`, `destructiveHint` and `idempotentHint` set truthfully, `openWorldHint: false`, strict schemas, and an output schema. Errors carry the same code, class and fix as the CLI.

| Tool | Class | What it does | Listed |
|---|---|---|---|
| `overview` | read | Health, load, disk, memory, counts, open findings | M3 |
| `diagnose` | read | Runs the rules for a node, stream or subscription | M3 |
| `explain_finding` | read | The series, the baseline, what was ruled out, the runbook | M3 |
| `list_resources` | read | Streams, subscriptions, clients, plans, crashes; sorted by rate, lag, size or redeliveries | M3 |
| `describe` | read | One resource, never its contents | M3 |
| `query_metrics` | read | At most 8 metrics with 60 points. An empty answer says zero, unknown or not recorded | M3 |
| `events` | read | What changed, by whom, in order of time | M3 |
| `crash_report` | read | The record, the frames, and the minutes before | M3 |
| `profile_cpu` | read | Functions by samples, for at most 30 s, one at a time | M3 if a pure-Rust sampler passes review (section 10), else M5 |
| `get_plan` | read | State of a plan and what it did | M3 |
| `peek_messages` | read, contents | Up to 20 messages without consuming them | M3, only for streams that a person opened |
| `create_stream` | change | An empty stream | M3, when changes are on |
| `create_subscription` | change | Starts at the end of the stream. The answer warns that an unread subscription keeps segments on disk | M3, when changes are on |
| `set_paused` | change | Pauses or resumes a subscription | M3, when changes are on |
| `change_settings` | change | Only values that remove nothing (5.2). Anything else is refused with a pointer to `propose` | M3, when changes are on |
| `propose` | destructive | Files a plan: `delete_stream`, `purge_stream`, `delete_subscription`, `purge_subscription`, `move_position`, `redrive_dead_letters`, `change_settings`, `add_partitions`. Runs nothing | M3, when destructive actions are on |
| `cancel_plan` | change | Withdraws a plan that waits | M3, with `propose` |

- By default a model sees 10 tools. Drafts of their definitions take 5.6 KB, about 1,400 tokens at 4 bytes a token. All 17 take 9.6 KB, about 2,400.
- There is no tool to publish, to approve, to manage credentials or accounts, to change the lock, or to run a query or command of the model's own.
- `propose` runs nothing, but is marked destructive so that clients ask before they call it.

## 8. Beside MCP

| What | Verdict |
|---|---|
| `deras diagnose [SCOPE]` | **Yes, M3.** The same engine for people, scripts and agents with a shell. Two published comparisons found MCP and a CLI about equal, with the CLI better for loops and batches in one [33] and neither a better default in the other [34] |
| `deras doctor`, already in PLAN 5.12 | **Yes, M3,** on the same rules, for the machine and the configuration |
| Errors as JSON | **Yes, M3.** With `--output json`, failures before a result are text today. Add a document of kind `error` with the code, class, message and fix |
| Exit status | **Yes, M3.** 3: a person has to approve, nothing was changed. 4: a check found problems (`diagnose`, `doctor`). Existing codes keep their meaning |
| A Deras skill | **Yes, M3.** `skills/deras/SKILL.md` in the repository: how to investigate, what the classes mean, never to go around a refusal, and to treat contents as data. At most 5,000 tokens, with details in `references/`, as the format advises [35]. Installed with `npx skills add aprian1337/deras`; check then that the project's own contributor skills are not offered with it |
| Console: diagnosis page | **Yes, M3.** Findings with charts, for people who use no assistant |
| Console: approvals and "Connect an assistant" | **Yes, M3.** Required by section 5 |
| `llms.txt` | **Yes, move to M3.** PLAN 17.4 has it at the stability track. It is generated and cheap |
| Alerts to assistants over MCP Events | **Later.** The extension is in beta [7] |
| A chat inside the console | **No.** Deras would have to call a model |

## 9. Milestones

**M3**, after the admin API, metrics and console sign-in, as three pull requests:

1. **Diagnosis:** signals, history, `deras-ops` with its catalogue, admin API, `deras diagnose`, the console page, planted-fault tests, generated docs.
2. **Safe actions:** plans, the lock on every protocol, the approval page, automation rules, the trash, redrive as an operation, the admin log, exit status 3.
3. **Assistants:** agent credentials, `deras mcp`, the "Connect an assistant" page, the skill, `llms.txt`, and the safety tests S1 to S9, S11 and S12.

M3 needs one thing that PLAN has in M5: credentials for the admin API with a kind (person, automation, agent) and three fixed roles. They are stored as hashes. The full role model stays in M5.

**M5:** authentication on the native protocol, which closes the gap of 5.4; `/mcp` over HTTP with OAuth and S10; roles per stream; passkeys for approvals, moved from M7; crash signatures matched against the signed release list, without sending anything.

**M4 and M7:** M4 adds the rules for clusters, such as replicas behind, elections and balance. M7 moves the admin log into the `__audit` stream and lets a plan require two people.

**The claim.** The README and the site say "AI integrated" when M3 is released and not before. Until M5 they say next to it what 5.4 says about the native port.

### Acceptance criteria for the M3 issue

- [ ] `deras diagnose`, the console, `GET /v1/diagnosis` and the MCP tool return the same findings for the same moment.
- [ ] Every rule of 6.4 has a scenario that fires it, a look-alike that does not, and a page in the docs. The bars of 6.6 are met, and the results are published.
- [ ] Each answer names the rules that could not run.
- [ ] No allocation is added to the hot path, no instruction count rises by more than 2%, and W1, W3 and W6 stay within the run-to-run spread.
- [ ] The history stays within its limit with 20,000 partitions, and the idle memory budget holds.
- [ ] A fresh node has AI access off. Turned on, it lists only read tools.
- [ ] The lock is off by default. An agent credential needs a plan for every destructive operation anyway. With the lock on, every client does, on every protocol (S1), and the class table covers every API and setting or the build fails.
- [ ] An agent credential can never approve (S2), and no CLI command, API token or MCP answer can.
- [ ] An approval asks for the password again and types the target's name; the plan runs once, for the same target and effect (S7).
- [ ] A deleted stream can be restored with its subscriptions, also after a crash (S8).
- [ ] Contents, headers, keys and reject reasons do not appear anywhere without a grant (S3), and hostile names change neither the tool list nor our sentences (S4, S5).
- [ ] Every agent call and plan is in the admin log (S9).
- [ ] `deras mcp` passes the MCP conformance suites for 2025-11-25 and 2026-07-28, and is tried by hand with at least three clients.
- [ ] `cargo xtask pure-rust` and `cargo deny check` pass, and only `deras-cli` depends on `rmcp`.
- [ ] The docs show the table of 5.4, and `docs/security/threat-model.md` has the new component.

## 10. Open choices

| Choice | Recommendation | What it costs |
|---|---|---|
| ~~Is the lock on by default for `deras start`, also for people?~~ | **Decided on 2027-01-01: no, an operator turns it on.** Agents need a plan in any case (5.3) | Until it is on, an agent with a shell can delete with the CLI. The docs, the console and `deras doctor` say so |
| Passkeys in M5 instead of M7 | Yes. The password is the weak point of 5.4. `webauthn-rs` 0.6.3 brings no OpenSSL and its tree has no C code; its license, MPL-2.0, is allowed | Some work moves forward |
| How long the trash keeps a stream | 72 hours, so that a mistake on a Friday is found on Monday | Deleting frees disk space later, unless one erases at once |
| Destructive actions for agents in M3, or only from M5 | In M3, off until turned on. They always need a plan. What a plan does not cover, an agent can reach without MCP as well | The docs have to be plain about 5.4 |
| CPU profiles | Activity times first. A sampler uses signals and `unsafe` inside a dependency, so it needs an ADR of its own | Function names may come only in M5 |
| Changes for agents without a plan | Yes, for the four tools of section 7, once turned on | A paused subscription stops work until someone resumes it. The event log shows who did it |

## 11. Sources

Read on 2026-12-31. Web pages were read as extracts, and some of those were stored copies from earlier in December, so check a quote at its source before publishing it. Repositories were read as clones.

1. ORCA-bench: How Ready Are Language Model Agents for Oncall? <https://arxiv.org/html/2607.28545>
2. AIOps in 2026, a survey of benchmark results, marked archived by its author. <https://www.ajayk.sh/blog/aiops-2026-incident-response-agents-mttr/>. It also reports OpenRCA 2.0, a paper we could not open.
3. Deras, production checklist, `site/content/docs/guides/production-checklist.md`, and the API table in `crates/deras-proto/src/api/mod.rs`
4. KIP-1318: MCP Server for Apache Kafka, under discussion. <https://cwiki.apache.org/confluence/display/KAFKA/KIP-1318:+Model+Context+Protocol+(MCP)+Server+for+Apache+Kafka>
5. MCP specification 2026-07-28: changelog, tools, transports, multi round-trip requests, elicitation. <https://github.com/modelcontextprotocol/modelcontextprotocol>, `docs/specification/2026-07-28`; announcement: <https://blog.modelcontextprotocol.io/posts/2026-07-28/>
6. MCP Rust SDK, `ROADMAP.md`, `CHANGELOG.md`, `Cargo.toml` and the HTTP server's source at 3.17.1. <https://github.com/modelcontextprotocol/rust-sdk>
7. MCP extensions: support matrix, tasks, skills, apps, events. The same repository as [5], `docs/extensions`
8. Confluent's open source server, README and source. <https://github.com/confluentinc/mcp-confluent>; general availability: <https://confluent.io/blog/ai-developer-tools-mcp-server-agent-skills-ga/>
9. Confluent's managed servers. <https://docs.confluent.io/cloud/current/ai/ai-tools/managed-mcp-server.md>
10. Amazon MQ, MCP server for RabbitMQ, README. <https://github.com/amazon-mq/mcp-server-rabbitmq>
11. StreamNative MCP Server, README. <https://github.com/streamnative/streamnative-mcp-server>; <https://docs.streamnative.io/agent-engine/mcp/local-mcp-server.md>
12. Redpanda, MCP overview and configuration. <https://docs.redpanda.com/cloud-data-platform/ai-agents/mcp/overview.md>, <https://docs.redpanda.com/cloud-data-platform/ai-agents/mcp/configuration.md>
13. Postgres MCP Pro, README. <https://github.com/crystaldba/postgres-mcp>
14. Elasticsearch, health report API. <https://www.elastic.co/docs/api/elasticsearch/operation/operation-health-report>
15. LinkedIn, Burrow: Kafka Consumer Monitoring Reinvented. <https://engineering.linkedin.com/apache-kafka/burrow-kafka-consumer-monitoring-reinvented>
16. AuthZed, A Timeline of MCP Security Breaches. <https://authzed.com/blog/timeline-mcp-breaches>
17. MCP blog on tool annotations. <https://blog.modelcontextprotocol.io/posts/2026-03-16-tool-annotations/>
18. Codex, Model Context Protocol. <https://learn.chatgpt.com/docs/extend/mcp.md?surface=cli>
19. Claude, elicitation for connectors. <https://claude.com/docs/connectors/building/elicitation.md>
20. Claude Code, hooks reference, decision control. <https://code.claude.com/docs/en/hooks.md>
21. MCP elicitation in Codex CLI, a third-party article. <https://codex.danielvaughan.com/2026/04/10/mcp-elicitation-codex-cli/>
22. General Analysis on the Supabase MCP demonstration. <https://generalanalysis.com/blog/supabase-mcp-blog>
23. Supabase, Defense in Depth for MCP Servers. <https://supabase.com/blog/defense-in-depth-mcp>
24. MCP specification 2026-07-28, authorization, and its security best practices. The same repository as [5]
25. CVE-2025-66414. <https://osv.dev/vulnerability/CVE-2025-66414>
26. The MCP Security Incident Ledger. <https://www.digitalapplied.com/blog/mcp-security-incident-ledger>
27. Adversa AI, 9 AI coding agent incidents. <https://adversa.ai/blog/ai-coding-agent-incidents/>
28. OWASP Top 10 for Agentic Applications, ASI09. <https://genai.owasp.org/agentic-applications-2026/asi09-human-agent-trust-exploitation/>
29. Can an AI Agent Complete a Passkey Ceremony? <https://mojoauth.com/blog/can-an-ai-agent-complete-a-passkey-ceremony>
30. Seastar, default of the stall detector. <https://groups.google.com/g/seastar-dev/c/SaRrzSvsrYA>
31. Linux, Pressure Stall Information. <https://docs.kernel.org/7.0/accounting/psi.html>
32. Anthropic, Writing effective tools for agents. <https://www.anthropic.com/research/writing-tools-for-agents>
33. MCP vs CLI for AI agents, 70 runs. <https://hackernoon.com/mcp-vs-cli-for-ai-agents-what-70-claude-code-runs-actually-showed>
34. Scale Labs, MCP vs CLI. <https://labs.scale.com/blog/mcp-vs-cli>
35. Agent Skills specification. <https://agentskills.io/specification.md>
