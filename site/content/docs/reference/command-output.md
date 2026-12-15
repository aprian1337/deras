+++
title = "Command output"
description = "How every Deras command writes to the terminal: streams, color, errors, JSON, and exit statuses."
weight = 2
+++

<!-- Generated from crates/deras-term by `DERAS_UPDATE_REFERENCE=1 cargo test -p deras-term`. Do not edit by hand. -->

Every Deras command, the node included, follows the same rules, so a script written against one works the same way against the others.

## Streams

The result of a command goes to stdout. Progress, warnings, and errors go to stderr, so piping a command into another program passes only the result along. Log lines of a running node are not command output: they go to stderr too.

With `--output json`, stdout holds one JSON document per line and nothing else, also when the command fails after it has a result to report, such as a list of configuration problems.

## Color

A command colors a stream only when that stream is a terminal. These turn color off or on, the first that applies winning:

1. `--color never` or `--color always`.
2. `NO_COLOR` set to anything but an empty value turns color off.
3. `CLICOLOR_FORCE` set to anything but an empty value or `0` turns color on, even when the output is piped.
4. `CLICOLOR=0`, `TERM=dumb`, or no `TERM` at all turns color off.

Color is never the only signal: errors start with `error:`, warnings with `warning:`, and the text reads the same without color. Names, paths, and values from outside the program are shown with control characters escaped (`\u{1b}`), so they cannot change the terminal or forge a line of output.

## Errors

A problem reads as what happened, then what to do about it:

```text
error: runtime.shards (flag --shards): `0` is not accepted
  fix: set it to `auto` or a whole number from 1 to 1024
```

When a command finds several problems it lists them all, warnings first and errors last, then one line saying what it did about them. Messages never hold secrets or message payloads.

## JSON output

Every document is one object on one line. It starts with `kind`, which names what it describes, and `schema`, a number that goes up only when a field is removed or changes meaning. New fields can appear without a new `schema`, so ignore the fields you do not know. Field names are `snake_case`. A missing value is `null`, not an absent field.

## Exit status

| Status | Meaning |
|---|---|
| `0` | Success |
| `1` | The command or the node failed; stderr says why |
| `2` | The command line is wrong; nothing was done |
| `78` | The configuration is invalid; nothing was started and no data was touched |

A status is never reused or given a new meaning. Status 78 is `EX_CONFIG` from sysexits.h, so a service manager can tell a bad configuration from a crash and stop restarting.
