<!--
SPDX-FileCopyrightText: 2026 The Deras Authors
SPDX-License-Identifier: Apache-2.0
-->

# Terminal output

Every Deras binary that prints to a terminal follows these rules: `deras` with all its commands, the node included, the `deras-sim` simulator, and `deras-bench` (#187). The crate `deras-term` implements them, so a command gets them by using it rather than by reimplementing them. Users read the same rules on the site's [command output reference](../site/content/docs/reference/command-output.md), which is generated from that crate.

The rules follow the [Command Line Interface Guidelines](https://clig.dev/), [no-color.org](https://no-color.org/), and the `CLICOLOR` convention honored by cargo, ripgrep, and gh. Where they leave a choice open, this document makes it.

## Streams

| What | Where |
|---|---|
| The result of the command | stdout |
| Progress, warnings, errors, the closing summary | stderr |
| Log lines of a running node | stderr, uncolored, in the log format (tracing from M1) |

- With `--output json`, stdout holds one JSON document per line and nothing else. When a command fails after it has a result to report, such as the list of problems in a configuration, that result is the document and the exit status says it failed. Failures that come before any result, such as a bad command line, stay text on stderr.
- `deras consume` and `deras tail` write the value of a record to a pipe as it is, byte for byte, with a line feed after it, because that is what was asked for. On a terminal it is escaped like any other text from outside.
- A closed or full stdout is a failure (exit 1): whoever asked for the output did not get it. Write it with `deras_term::write_stdout`, which reports this.
- Every output is written in one locked write, so lines from two threads never interleave.

## Color

`deras_term::Terminal::detect` decides color for stdout and stderr separately, the first rule that applies winning:

1. `--color always` or `--color never`. Every command accepts `--color WHEN`.
2. `NO_COLOR` set and not empty: off.
3. `CLICOLOR_FORCE` set, not empty, and not `0`: on, even when piped. `NO_COLOR` wins over it, because the person who opted out should not be overruled by a variable a tool set.
4. `CLICOLOR=0`, `TERM=dumb`, or no `TERM`: off.
5. Otherwise, on when the stream is a terminal.

Styles are `deras_term::Style`, and each is one of the eight basic ANSI colors, so it follows the terminal's theme. Use them for meaning, never decoration:

| Style | Use | Looks |
|---|---|---|
| `Error`, `Warning`, `Fix` | The labels of a problem | bold red, bold yellow, bold cyan |
| `Heading` | Section headings in help text | bold, underlined |
| `Literal` | Something to type: a command, a flag; also a closing summary | bold |
| `Muted` | Secondary detail, such as where a value came from | dim |
| `Success` | A finished step, such as `ready` | bold green |

Color is never the only signal. Without it, the output must say the same thing in the same words.

## Text from outside the program

Paths, names, values from a configuration file, and anything else the program did not write itself go through `deras_term::sanitize`, which `Painter` and `Report` apply to everything they write. It escapes control characters and Unicode direction overrides (`\u{1b}`), so a file named with an escape sequence cannot clear the screen, recolor the terminal, or forge a line of output. JSON output escapes them by its own rules.

## Problems

A problem is a `deras_term::Diagnostic`: what happened, then what to do about it.

```text
warning: DERAS_LISTEN is not a configuration option, so it is ignored
  fix: rename it to DERAS_LISTEN_NATIVE, or unset it
error: runtime.shards (flag --shards): `0` is not accepted
  fix: set it to "auto" or a whole number from 1 to 1024
the configuration is invalid (1 problem); nothing was started and the data directory was not touched
```

- `what` names the thing at fault, where its value came from, and the value or limit involved. `fix` is an instruction the reader can follow: what to set, rename, remove, or run. Every problem has a fix.
- A command that can find several problems reports all of them in one run, in a `deras_term::Report`: warnings first, errors last, then one summary line saying what the command did about them (nothing started, nothing written). The most important line is the last one, next to the prompt.
- Messages never hold secrets or message payloads. Quote a bad value only when it is the user's own input, cut to 80 characters.
- A bad command line gets one error with a fix that names the right form or points to `--help`, and exit status 2. It does not print the whole help text: the error would scroll out of sight.
- Suggest the likely name for a typo ("did you mean `--shards`?"), never run it.

## Exit status

One table for every binary, `deras_term::Exit`:

| Status | Meaning |
|---|---|
| 0 | Success |
| 1 | The command or the node failed; stderr says why |
| 2 | The command line is wrong; nothing was done |
| 78 | The configuration is invalid; nothing was started and no data was touched (`EX_CONFIG`) |

A status is never reused or given a new meaning. A new one is added to `Exit` with a line in its `meaning`, which updates the help text and the site reference. Pick the next free code that clashes neither with sysexits.h nor with the shell's own (126 and up).

## JSON

Use `deras_term::json::document`.

- One object per line. The first two fields are `kind`, naming what it describes (`config_validation`), and `schema`, a whole number.
- `schema` goes up only when a field is removed, renamed, or changes meaning. Adding a field keeps it. Readers ignore fields they do not know.
- Field names are `snake_case`. A missing value is `null`, never an absent field, so every document of one kind has the same fields.
- Numbers are numbers and strings are strings: `"shards": 6`, not `"6"`. Durations and sizes carry their unit in the name (`drain_timeout_ms`).
- The fields of every document are listed in the generated reference of its command, and an insta snapshot pins them.

## Help text

Help goes to stdout with exit status 0. In order:

1. One sentence on what the command does.
2. `Usage:`, one line per form.
3. `Examples:`, the two or three commands people run most, each with a short comment.
4. `Commands:` and `Arguments:`, where there are any.
5. `Options:`, an aligned table: the flag with its value placeholder, then what it does. What several commands share comes last, under a heading of its own.
6. Anything that applies to every option, such as the order of precedence.
7. `Exit status:`, from `Exit`, in the help of the program as a whole.

Headings are `Heading`, flags are `Literal`. Write placeholders in upper case (`PATH`, `N`, `MS`).

## Quiet, verbose, progress

- `-q`, `--quiet` drops output a script does not need, such as "the configuration is valid". It never drops warnings or errors. It does not combine with `--output json`, which is already quiet.
- Extra detail for debugging goes behind `-v`, `--verbose`; nothing in the default output is for developers only.
- A command shows something within 100 ms. Work that can take more than a second shows progress on stderr when stderr is a terminal and stays silent otherwise, so logs and pipes get no progress bars.
- A command that sets something up ends with the next command to run, such as `deras dev` printing how to produce and consume.

## Wording

- Plain words and whole sentences, lower case after the label. No emoji, banners, ASCII art, marketing words, or exclamation marks.
- Say what happened and what it means for the reader, not how the code got there. "port 65535 plus 4 shards needs ports up to 65538" beats "port overflow".
- Name things the way the user typed them: the option key, the flag, the variable.
- Write values to type in backticks or in the syntax of the place they go (`"auto"` in TOML).

## Tests

Output is pinned with [insta](https://insta.rs) snapshots, reviewed like code:

- each problem and summary with color off, and once with color on, which differs only by escape codes;
- every JSON document, parsed back as well;
- the real binary: stdout and stderr kept apart, the exit status, `NO_COLOR`, and a pipe, which is never a terminal.
