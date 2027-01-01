+++
title = "Configuration"
description = "Every option of the node configuration: what it does, its default, and how to set it."
weight = 1
+++

<!-- Generated from crates/deras-server/src/config/options.rs by `cargo run -p deras-server -- config reference`. Do not edit by hand. -->

A node reads its static configuration once, at start. Cluster and stream settings live in the metadata log instead and change without a restart.

## How a value is chosen

Every option has a default, so a node starts with no configuration at all. Each of these overrides the one before it:

1. The TOML file given with `--config PATH` or the `DERAS_CONFIG` environment variable. There is no default path: without either, no file is read.
2. The option's environment variable: `DERAS_` followed by the key in upper case, with `_` in place of `.`. `runtime.shards` is `DERAS_RUNTIME_SHARDS`.
3. The option's command-line flag, for the options that have one.

The node checks the whole configuration before it touches the data directory. If anything is wrong, it lists every problem, each with the option, where the bad value came from, and how to fix it, then exits with status 78 without creating or writing a file. Unknown keys in the file are errors, and so is a quoted key with a dot, such as `"runtime.shards"`: TOML reads it as one key, not as `shards` in the table `runtime`. An unknown `DERAS_*` variable only gets a warning, since other tools may share the prefix.

```sh
# Check the file, without starting the node.
deras config validate --config deras.toml
# Print every value and where it came from.
deras config show --effective --config deras.toml
# The same for a script, as one line of JSON.
deras config show --effective --config deras.toml --output json
```

## JSON output

With `--output json`, both commands print one JSON document on one line, following the [command output](@/docs/reference/command-output.md) rules. A `source` is an object whose `type` is `default`, `file` (with `path` and `line`), `environment`, or `flag` (both with `name`), or `null` when a problem has no single source.

`config show` prints a document of kind `config`: `file` (the configuration file, or `null`), `effective`, and `options`, each with `key`, `value` (a string or a number, as in the file), `source`, and `note` (why the value is what it is, such as how `"auto"` sized the shards, or `null`).

`config validate` prints a document of kind `config_validation`: `valid`, `file`, and the lists `errors` and `warnings`, each problem with `option` (its key, or `null`), `source`, `message`, and `fix`. An invalid configuration still exits with status 78. `config show` prints the same document, instead of its own, when the configuration is invalid.

```json
{"kind":"config_validation","schema":1,"valid":false,"file":"deras.toml","errors":[{"option":"runtime.shards","source":{"type":"file","path":"deras.toml","line":3},"message":"`0` is not accepted","fix":"set it to \"auto\" or a whole number from 1 to 1024"}],"warnings":[]}
```

## Example

Every option at its default:

```toml
data_dir = "deras-data"

[listen]
native = "127.0.0.1:7400"

[runtime]
shards = "auto"
control_plane_cores = 2
driver = "auto"
drain_timeout_ms = 5000

[storage]
disk_reserve_percent = 5
disk_check_interval_ms = 1000
cache_bytes = "auto"
scrub_bytes_per_sec = 8388608
```

## `data_dir`

Directory that holds the node's data and its crash records. The node creates it at start if it does not exist, after the whole configuration has been checked. A relative path is resolved against the working directory of the process.

| | |
|---|---|
| Type | string |
| Default | `"deras-data"` |
| Accepts | the path of a directory |
| Environment | `DERAS_DATA_DIR` |
| Flag | `--data-dir PATH` |

## `listen.native`

Address where clients reach the native protocol. Every shard accepts on this port, and the operating system spreads new connections across them. Shard *i* also listens on this port plus one plus *i*, which Metadata gives to clients that route each partition to its shard, so this port plus the shard count must fit in 65535. Port 0 picks a free shared port and a free port for each shard. The default keeps the node reachable from this machine only.

| | |
|---|---|
| Type | string |
| Default | `"127.0.0.1:7400"` |
| Accepts | an IP address and port, such as "0.0.0.0:7400" or "[::]:7400" |
| Environment | `DERAS_LISTEN_NATIVE` |
| Flag | `--listen ADDR` |

## `runtime.shards`

Number of shards: data-plane threads, each pinned to one CPU core. `"auto"` counts the CPUs the process may use, which respects cgroup quotas and cpusets, and keeps `runtime.control_plane_cores` of them for the control plane; on machines with 4 CPUs or fewer, shards and the control plane share every core instead. The count is read once, before any thread is pinned, and is never more than 1024.

| | |
|---|---|
| Type | integer or "auto" |
| Default | `"auto"` |
| Accepts | "auto" or a whole number from 1 to 1024 |
| Environment | `DERAS_RUNTIME_SHARDS` |
| Flag | `--shards N` |

## `runtime.control_plane_cores`

CPUs kept for the control plane (HTTP, console, background jobs) when `runtime.shards` is `"auto"` on a machine with more than 4 CPUs. The node always runs at least one shard. Has no effect when `runtime.shards` is a number.

| | |
|---|---|
| Type | integer |
| Default | `2` |
| Accepts | a whole number from 0 to 64 |
| Environment | `DERAS_RUNTIME_CONTROL_PLANE_CORES` |
| Flag | none |

## `runtime.driver`

I/O driver of the shards. `"auto"` uses io_uring where the kernel and the seccomp profile allow it and the polling driver otherwise, and logs which one it picked. `"io_uring"` refuses to start without io_uring. `"polling"` always uses the polling driver.

| | |
|---|---|
| Type | string |
| Default | `"auto"` |
| Accepts | "auto", "io_uring", or "polling" |
| Environment | `DERAS_RUNTIME_DRIVER` |
| Flag | `--driver NAME` |

## `runtime.drain_timeout_ms`

How long SIGTERM waits for open connections to finish before the node exits anyway. Correctness never depends on the drain finishing: the next start recovers from disk either way.

| | |
|---|---|
| Type | integer |
| Default | `5000` |
| Accepts | a whole number of milliseconds from 0 to 600000 |
| Environment | `DERAS_RUNTIME_DRAIN_TIMEOUT_MS` |
| Flag | `--drain-timeout MS` |

## `storage.disk_reserve_percent`

Share of the data disk, in percent, kept free. When free space falls under it, the node refuses produces with the throttled error `storage_full`, which names the disk and the free space needed to resume, and goes on serving reads. Writes resume once free space is one percent above the reserve, so a disk at the line does not flap. Only retention frees space. `0` keeps no reserve: writes stop only when the file system refuses one.

| | |
|---|---|
| Type | integer |
| Default | `5` |
| Accepts | a whole number of percent from 0 to 50 |
| Environment | `DERAS_STORAGE_DISK_RESERVE_PERCENT` |
| Flag | none |

## `storage.disk_check_interval_ms`

Longest time between two readings of the data disk's free space. Each shard also reads it sooner when the bytes it wrote since the last reading may have used a share of the room above the reserve, and on every produce while the disk is full, so a fast writer cannot run past the reserve between readings.

| | |
|---|---|
| Type | integer |
| Default | `1000` |
| Accepts | a whole number of milliseconds from 1 to 3600000 |
| Environment | `DERAS_STORAGE_DISK_CHECK_INTERVAL_MS` |
| Flag | none |

## `storage.cache_bytes`

Memory that holds messages for consumers, for all shards together. Three quarters of it hold the newest messages, so consumers that are close to the end of a stream read nothing from the disk, and a quarter holds what was read of older ones. `"auto"` takes a quarter of the memory the process may use, which respects cgroup limits, or 128 MiB for each shard where the system does not say how much that is. Give a machine that runs nothing else more, such as half of its memory. It is the most they take: each shard keeps its newest 64 MiB, and beyond that only what a consumer has yet to read. The node writes and reads past the page cache of the system, so this is all the memory its messages take once they are on the disk.

| | |
|---|---|
| Type | integer or "auto" |
| Default | `"auto"` |
| Accepts | "auto" or a whole number of bytes, at least 16 MiB for each shard |
| Environment | `DERAS_STORAGE_CACHE_BYTES` |
| Flag | none |

## `storage.scrub_bytes_per_sec`

How much the node reads each second to check the data on its disk against its checksums, 8 MiB by default. A pass reads every segment once, 1 TiB in about 36 hours, and the next begins a day after the last one did at the earliest. The reads come after client requests and wait while the disk is busy or full. Damage found is logged, and reads of the damaged records fail with `data_damaged`. `0` turns the checks off; damage is then found when a client reads the records.

| | |
|---|---|
| Type | integer |
| Default | `8388608` |
| Accepts | a whole number of bytes from 0 to 10737418240 |
| Environment | `DERAS_STORAGE_SCRUB_BYTES_PER_SEC` |
| Flag | none |

## Limits

At most 1024 shards, 64 control-plane cores, and a drain of 600000 ms. Up to 4 CPUs, shards and the control plane share every core. A configuration file may be at most 1048576 bytes.
