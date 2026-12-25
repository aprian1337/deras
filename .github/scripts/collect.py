# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

"""Run a check, or read its output, and record what it found as findings.

Every CI job reports through this script, so that each finding carries a level,
a location, how to reproduce it and how to fix it, instead of being guessed
from a log later. The rules that map a tool's output to a level live in the
parsers below and are documented in CONTRIBUTING.md, "The CI verdict"; tests
in .github/scripts/tests pin them.

    collect.py --check Clippy --parser cargo -- cargo clippy ... --message-format=json
    collect.py --check Fuzz --parser fuzz --input fuzz-logs

With a command after `--`, the command runs here and its output streams to
the log as it would without this script. The findings are appended to
--out (default $RUNNER_TEMP/findings.json). The exit code is 1 when anything
new blocks the merge, and 0 otherwise, so a job fails exactly when it found a
Critical or Must fix problem, or when the tool failed in a way no parser
understood (that case is always treated as blocking).
"""

import argparse
import json
import os
import re
import shlex
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

import findings as F

ROOT = Path.cwd()
MAX_DETAIL_LINES = 40


# Small helpers.


def strip(text):
    return F.ANSI.sub("", text)


def relative(path):
    """A path relative to the repository root, if it is inside it."""
    if not path:
        return None
    raw = RUNNER_WORKSPACE.sub("", str(path).strip())
    workspace = os.environ.get("GITHUB_WORKSPACE")
    for root in filter(None, [workspace, str(ROOT)]):
        if raw.startswith(root.rstrip("/") + "/"):
            raw = raw[len(root.rstrip("/")) + 1 :]
    return F.safe_path(raw)


RUNNER_WORKSPACE = re.compile(r"^/home/runner/work/[^/]+/[^/]+/")


def tail(lines, count=MAX_DETAIL_LINES):
    lines = [strip(line).rstrip() for line in lines]
    while lines and not lines[-1]:
        lines.pop()
    return "\n".join(lines[-count:])


ERROR_LINE = re.compile(
    r"^(error(\[E\d+\])?:|\s*--> |thread '.*'( \(\d+\))? panicked|test .* FAILED|##\[error\]|"
    r"ERROR[: ]|FAIL[: ]|FAILED|\s*left:|\s*right:|fatal:|Error:)"
)


def error_lines(text, count=MAX_DETAIL_LINES):
    picked = []
    for line in strip(text).splitlines():
        if ERROR_LINE.match(line) and line.strip() not in picked:
            picked.append(line.rstrip())
        if len(picked) >= count:
            break
    return "\n".join(picked)


class Result:
    """What a parser made of a tool's output."""

    def __init__(self, found=None, understood=False, improvements=None):
        self.found = found or []
        self.improvements = improvements or []
        # True when a non-zero exit code is explained by the findings, such as
        # typos exiting 2 because it found typos. A failure nobody understood
        # always becomes a blocking finding.
        self.understood = understood


# Parsers. Each takes the check name, the output text, the exit code and the
# options, and returns a Result.


LINT_CODE = re.compile(r"^(clippy::)?[a-z][a-z0-9_]*(::[a-z0-9_]+)*$")
HACK_RUNNING = re.compile(r"^info: running `(?P<cmd>[^`]+)` on (?P<krate>\S+)")


def parse_cargo(check, text, code, opts):
    """Compiler and Clippy messages from `--message-format=json-diagnostic-rendered-ansi`.

    A lint (Clippy or rustc, denied by -D warnings) is Must fix. Any other error
    means the code does not compile, which is Critical, except under MSRV,
    where code that compiles on stable but not on the minimum version is Must
    fix. Plain warnings are Suggestions.
    """
    found, context = [], None
    for raw in text.splitlines():
        hack = HACK_RUNNING.match(strip(raw))
        if hack:
            context = f"{hack['cmd']} on {hack['krate']}"
            continue
        if not raw.startswith("{"):
            continue
        try:
            event = json.loads(raw)
        except json.JSONDecodeError:
            continue
        if event.get("reason") != "compiler-message":
            continue
        message = event.get("message") or {}
        severity = message.get("level")
        text_ = message.get("message") or ""
        if severity not in ("error", "warning") or text_.startswith(("aborting due to", "could not compile")):
            continue
        if re.match(r"^\d+ warnings? emitted", text_) or text_.startswith("`-D warnings`"):
            continue
        lint = ((message.get("code") or {}).get("code")) or ""
        span = next((s for s in message.get("spans") or [] if s.get("is_primary")), None)
        path = relative(span.get("file_name")) if span else None
        line = span.get("line_start") if span else None
        is_lint = bool(LINT_CODE.match(lint)) and not lint.startswith("E")
        if severity == "warning":
            level, rule = "suggestion", lint or "warning"
        elif check.startswith("MSRV"):
            level, rule = "must-fix", "msrv"
        elif check.startswith("Feature"):
            level, rule = "must-fix", "feature-combination"
        elif is_lint:
            level, rule = "must-fix", lint
        else:
            level, rule = "critical", "compile-error"
        title = text_ if not is_lint else f"{text_} ({lint})"
        detail = strip(message.get("rendered") or text_)
        if context:
            detail = f"While running: {context}\n\n{detail}"
        fix = {
            "msrv": "Use only what the minimum supported Rust version in Cargo.toml offers, or raise it with a reason.",
            "compile-error": "Fix this error first; later errors and other failing checks often follow from it.",
            "feature-combination": "A crate does not build with this combination of its features; run the command shown to reproduce it.",
        }.get(rule, f"Fix the code, or allow `{lint}` on the item with a comment saying why." if is_lint else None)
        found.append(
            F.make(check, level, title, rule=rule, path=path, line=line, detail=detail,
                   reproduce=opts.command_text, fix=fix)
        )
    return Result(found, understood=bool(found))


FMT_DIFF = re.compile(r"^Diff in (?P<path>.+?)(?: at line |:)(?P<line>\d+):?\s*$")
TAPLO_FILE = re.compile(r'not properly formatted.*?path="?(?P<path>[^"\s]+)')


def parse_fmt(check, text, code, opts):
    """rustfmt and taplo: one Must fix finding per file that is not formatted."""
    found, current, lines_of = {}, None, {}
    for raw in strip(text).splitlines():
        match = FMT_DIFF.match(raw)
        if match:
            current = relative(match["path"]) or match["path"]
            if current not in found:
                found[current] = int(match["line"])
                lines_of[current] = []
            continue
        taplo = TAPLO_FILE.search(raw)
        if taplo:
            path = relative(taplo["path"]) or taplo["path"]
            found.setdefault(path, None)
            lines_of.setdefault(path, [])
            current = None
            continue
        if current and len(lines_of[current]) < 30:
            lines_of[current].append(raw)
    results = []
    for path, line in found.items():
        toml = path.endswith(".toml")
        results.append(
            F.make(
                check, "must-fix", f"{path} is not formatted",
                rule="taplo-fmt" if toml else "rustfmt", path=path, line=line,
                detail="\n".join(lines_of.get(path) or []) or None,
                reproduce="taplo fmt --check --diff" if toml else "cargo fmt --all --check",
                fix="Run `taplo fmt` and commit the result." if toml else "Run `cargo fmt --all` and commit the result.",
            )
        )
    return Result(results, understood=bool(results))


PANIC_AT = re.compile(r"panicked at (?P<path>[^:\s]+\.rs):(?P<line>\d+):\d+:?")


def panic_location(text):
    match = PANIC_AT.search(text or "")
    if not match:
        return None, None
    return relative(match["path"]), int(match["line"])


def panic_block(output):
    """The first panic and its message, which is what a reader needs; the rest is noise."""
    lines = strip(output or "").splitlines()
    for i, raw in enumerate(lines):
        if " panicked at " in raw:
            block = [raw]
            for follow in lines[i + 1 : i + 30]:
                if follow.startswith("note: run with `RUST_BACKTRACE") or not follow.strip():
                    break
                block.append(follow)
            return "\n".join(block)
    return tail(lines, 25)


def crate_dir(path):
    match = re.match(r"^(crates/[^/]+|fuzz|xtask)/", path or "")
    return match[1] if match else None


def changed_paths(opts):
    """The paths this pull request changes, or None when no list was given (a push to main)."""
    if not opts.changed or not Path(opts.changed).is_file():
        return None
    return {line.strip() for line in Path(opts.changed).read_text().splitlines() if line.strip()}


def changed_crates(opts):
    return {crate_dir(path) for path in changed_paths(opts) or ()} - {None}


def file_origin(path, opts):
    """"main" for a finding in a file this pull request leaves as it is on the base branch.

    Checks that read every file of the tree (spelling, licenses, workflows) report the base
    branch's problems on every pull request too; those are not the pull request's to fix.
    """
    changed = changed_paths(opts)
    if changed is None or not path:
        return "new"
    return "new" if path in changed else "main"


def parse_junit(check, text, code, opts):
    """nextest's JUnit report. A test that fails every attempt is Critical; one
    that fails and then passes on a retry is flaky, which is Must fix: it is a
    race or an order dependency in the test or the code, and re-running CI
    until it passes hides it."""
    found = []
    for name in opts.inputs:
        path = Path(name)
        if not path.is_file():
            continue
        try:
            tree = ET.parse(path)
        except ET.ParseError:
            continue
        for suite in tree.getroot().iter("testsuite"):
            binary = suite.get("name") or "tests"
            krate = binary.split("::", 1)[0]
            for case in suite.iter("testcase"):
                test = case.get("name") or "?"
                failed = case.find("failure") if case.find("failure") is not None else case.find("error")
                flaky = case.findall("flakyFailure")
                if failed is None and not flaky:
                    continue
                element = failed if failed is not None else flaky[0]
                output = "\n".join(
                    filter(None, [
                        element.text,
                        (element.findtext("system-err") or ""),
                        (case.findtext("system-err") or ""),
                        (element.findtext("system-out") or ""),
                        (case.findtext("system-out") or ""),
                    ])
                )
                where, line = panic_location(output)
                reproduce = f"cargo nextest run -p {krate} -E 'test(={test})'"
                if failed is not None:
                    attempts = 1 + len(case.findall("rerunFailure"))
                    title = f"{binary}: {test} failed" + (f" in all {attempts} attempts" if attempts > 1 else "")
                    level, rule = "critical", "test-failure"
                    fix = "Run it with the command above and fix the cause the panic points to."
                else:
                    title = f"{binary}: {test} is flaky: it failed, then passed on a retry"
                    # Flaky in a crate this pull request changes: the change may be the cause, so it
                    # blocks. Elsewhere it is reported but does not hold up an unrelated change.
                    touched = crate_dir(where) in changed_crates(opts)
                    level, rule = ("must-fix" if touched else "suggestion"), "flaky-test"
                    fix = ("Find the race or order dependency; run it in a loop with "
                           f"`cargo nextest run -p {krate} --retries 0 --stress-count 200 -E 'test(={test})'`.")
                found.append(
                    F.make(check, level, title, rule=rule, path=where, line=line,
                           detail=panic_block(output), reproduce=reproduce, fix=fix)
                )
    return Result(found, understood=bool(found))


DOCTEST_FAILED = re.compile(r"^\s+(?P<path>\S+\.rs) - (?P<item>.+) \(line (?P<line>\d+)\)\s*$")


def parse_doctest(check, text, code, opts):
    """`cargo test --doc`: each failing doc test is Critical, like any failing test."""
    found, in_list = [], False
    lines = strip(text).splitlines()
    for raw in lines:
        if raw.strip() == "failures:":
            in_list = True
            continue
        if in_list:
            match = DOCTEST_FAILED.match(raw)
            if match:
                block = section_for(lines, f"---- {match['path']} - {match['item']} (line {match['line']}) stdout ----")
                krate = re.match(r"^crates/([^/]+)/", match["path"])
                package = f" -p {krate[1]}" if krate else ""
                found.append(
                    F.make(check, "critical", f"Doc test for {match['item']} failed", rule="doctest",
                           path=relative(match["path"]), line=int(match["line"]),
                           detail=panic_block(block) if "panicked" in block else block,
                           reproduce=f"cargo test{package} --doc -- {shell_quote(match['item'])}",
                           fix="Fix the example in the doc comment, or the code it shows.")
                )
            elif raw.startswith("test result:"):
                in_list = False
    return Result(found, understood=bool(found))


def section_for(lines, header):
    out, inside = [], False
    for raw in lines:
        if raw.strip() == header:
            inside = True
            continue
        if inside and (raw.startswith("---- ") or raw.strip() == "failures:"):
            break
        if inside:
            out.append(raw)
    return tail(out)


def lock_packages(path):
    """(name, version) pairs from a Cargo.lock."""
    if not path or not Path(path).is_file():
        return None
    packages, name = set(), None
    for raw in Path(path).read_text(encoding="utf-8", errors="replace").splitlines():
        if raw.startswith("name = "):
            name = raw.split('"')[1]
        elif raw.startswith("version = ") and name:
            packages.add((name, raw.split('"')[1]))
            name = None
    return packages


ADVISORY_CRITICAL = {"vulnerability", "unsound"}


def parse_deny(check, text, code, opts):
    """cargo-deny's JSON diagnostics.

    A vulnerability or unsoundness advisory is Critical; any other advisory, a
    yanked crate, a license, a ban or a source that is not allowed is Must fix.
    An advisory for a crate version the base branch already locks is reported
    with origin main: it is real, but this pull request did not bring it in,
    so it does not block (a scheduled check keeps an issue open for main).
    """
    base = lock_packages(opts.base_lock)
    found = []
    for raw in text.splitlines():
        if not raw.startswith("{"):
            continue
        try:
            event = json.loads(raw)
        except json.JSONDecodeError:
            continue
        if event.get("type") != "diagnostic":
            continue
        fields = event.get("fields") or {}
        severity = fields.get("severity")
        rule = fields.get("code") or "deny"
        if severity not in ("error", "warning"):
            continue
        advisory = fields.get("advisory") or {}
        krate = graph_crate(fields)
        message = fields.get("message") or rule
        if advisory:
            title = f"{krate[0]} {krate[1]}: {advisory.get('title') or message} ({advisory.get('id')})" if krate else message
        else:
            title = f"{message}" + (f": {krate[0]} {krate[1]}" if krate else "")
        if severity == "warning":
            level = "suggestion"
        elif rule in ADVISORY_CRITICAL:
            level = "critical"
        else:
            level = "must-fix"
        # The base branch locks this exact crate version, so this pull request did not bring it in.
        origin = "main" if krate and base is not None and krate in base else "new"
        if advisory:
            fix = f"Update the crate (`cargo update -p {krate[0] if krate else '<crate>'}`) to a version the advisory lists as patched; with no patched version, replace it or ignore the advisory in deny.toml with a reason."
        elif rule.startswith(("rejected", "unlicensed", "license")):
            fix = "Use a crate under a license that deny.toml allows, or allow the license there if it is compatible with Apache-2.0."
        elif rule == "duplicate":
            fix = "Align the versions with `cargo update`, or skip the crate in deny.toml if two versions are unavoidable."
        else:
            fix = "Fix the dependency, or change deny.toml with a reason."
        url = f"https://rustsec.org/advisories/{advisory['id']}" if advisory.get("id") else None
        labels = "\n".join(f"{l.get('message') or ''}: {l.get('span') or ''}" for l in fields.get("labels") or [])
        detail = "\n".join(filter(None, [labels, url]))
        found.append(
            F.make(check, level, title, rule=rule, path="Cargo.lock" if krate else None, detail=detail,
                   reproduce="cargo deny --locked check", fix=fix, origin=origin)
        )
    return Result(found, understood=bool(found))


def graph_crate(fields):
    for graph in fields.get("graphs") or []:
        krate = graph.get("Krate") or {}
        if krate.get("name"):
            return (krate["name"], krate.get("version") or "")
    return None


MACHETE_CRATE = re.compile(r"^(?P<crate>\S+) -- (?P<path>\S+Cargo\.toml):?$")


def parse_machete(check, text, code, opts):
    """cargo-machete: each unused dependency is Must fix."""
    found, manifest = [], None
    for raw in strip(text).splitlines():
        match = MACHETE_CRATE.match(raw.strip())
        if match:
            manifest = relative(match["path"]) or F.safe_path(match["path"])
            continue
        if manifest and raw.startswith(("\t", "    ")) and raw.strip() and " " not in raw.strip():
            dep = raw.strip()
            found.append(
                F.make(check, "must-fix", f"{dep} is an unused dependency", rule="unused-dependency",
                       path=manifest, reproduce="cargo machete",
                       fix=f"Remove {dep} from {manifest}; if it is used in a way cargo-machete cannot see, "
                           "list it under [package.metadata.cargo-machete] ignored.")
            )
        elif not raw.strip():
            manifest = None
    return Result(found, understood=bool(found))


MISSED_LINE = re.compile(r"^(?P<path>[^:\s]+):(?P<line>\d+):(?P<column>\d+): (?P<what>.+)$")


def mutant_diffs(directory):
    """The diff of each missed or timed-out mutant, by the mutant's name."""
    try:
        data = json.loads((directory / "outcomes.json").read_text(encoding="utf-8", errors="replace"))
    except (OSError, json.JSONDecodeError):
        return {}
    diffs = {}
    for outcome in data.get("outcomes") or []:
        scenario = outcome.get("scenario")
        if not isinstance(scenario, dict) or outcome.get("summary") not in ("MissedMutant", "Timeout"):
            continue
        name = (scenario.get("Mutant") or {}).get("name")
        diff_path = F.safe_path(outcome.get("diff_path"))
        if not (name and diff_path):
            continue
        try:
            diffs[name] = (directory / diff_path).read_text(encoding="utf-8", errors="replace")
        except OSError:
            pass
    return diffs


def shell_quote(text):
    """Quoting a person can read: double quotes when that is safe, shlex otherwise."""
    if "'" in text and not re.search(r'["$`!]|\\[$`"\\\n]', text):
        return f'"{text}"'
    return shlex.quote(text)


REGEX_SPECIAL = re.compile(r"([.^$*+?()\[\]{}|\\])")


def short_diff(diff):
    if not diff:
        return None
    rows = [r for r in diff.splitlines() if not r.startswith(("---", "+++", "@@"))]
    changed = [i for i, r in enumerate(rows) if r.startswith(("-", "+"))]
    if not changed:
        return None
    first, last = max(0, changed[0] - 2), min(len(rows), changed[-1] + 3)
    return "\n".join(rows[first:last][:16])


def parse_mutants(check, text, code, opts):
    """cargo-mutants results, from one or more mutants.out directories (one per shard).

    A surviving (missed) mutant is Must fix: a changed line can break without
    any test noticing. A mutant that made the tests hang is caught, but worth a
    look, so it is a Suggestion.
    """
    found = []
    if code == 4:
        found.append(F.make(check, "must-fix", "The tests fail before any mutation, so mutation testing could not run",
                            rule="mutants-baseline", detail=error_lines(text), reproduce=opts.command_text,
                            fix="Make the tests pass first; the Test check shows why they fail."))
    for name in opts.inputs:
        directory = Path(name)
        diffs = mutant_diffs(directory)
        for kind, level in (("missed", "must-fix"), ("timeout", "suggestion")):
            listing = directory / f"{kind}.txt"
            if not listing.is_file():
                continue
            for raw in listing.read_text(encoding="utf-8", errors="replace").splitlines():
                match = MISSED_LINE.match(raw.strip())
                if not match:
                    continue
                path, line = match["path"], int(match["line"])
                diff = diffs.get(raw.strip())
                what = match["what"]
                if kind == "missed":
                    title = f"No test fails if `{what}`"
                    fix = ("Add or sharpen a test that fails with this change. If the mutant truly cannot be "
                           "caught, add it to exclude_re in .cargo/mutants.toml with a comment saying why.")
                else:
                    title = f"`{what}` made the tests hang (counted as caught)"
                    fix = "A test that hangs instead of failing is slow to diagnose; consider a timeout or an assertion that fails fast."
                # Kept out of the f-string below: Python 3.10, the system Python on the
                # ubuntu-22.04 release runners, refuses a backslash inside one.
                pattern = REGEX_SPECIAL.sub(r"\\\1", what)
                found.append(
                    F.make(check, level, title, rule=f"mutant-{kind}", path=path, line=line,
                           detail=short_diff(diff), fix=fix,
                           reproduce=f"cargo mutants --file {shell_quote(path)} --re {shell_quote(pattern)}")
                )
    # 2 means mutants survived and 3 that some timed out; either must come with the results to read.
    return Result(found, understood=code in (0, 4) or (code in (2, 3) and bool(found)))


BENCH_NAME = re.compile(r"^(?P<name>[A-Za-z_][\w]*(?:::[\w]+)+)(?: (?P<id>[^:\s]+):.*)?$")
BENCH_INSTR = re.compile(r"^\s*Instructions:\s+(?P<new>\d+)\|(?P<old>\d+|N/A)\s*\((?P<change>[^)]*)\)")
# A DHAT hard limit on allocations, which a benchmark sets on a path that must not allocate.
BENCH_ALLOCATES = re.compile(r"^\s*Performance has regressed: Total blocks \((?P<blocks>\d+)\) exceeds limit")


def parse_bench(check, text, code, opts):
    """Gungraun instruction counts against the base branch, and allocation limits.

    Instruction counts barely move between runs on the same machine, so there
    is no noise to model: over the limit (2%) is Must fix, unless the pull
    request description accepts it, which makes it a Suggestion. A rise of
    0.5% or more is a Suggestion. Drops of 2% or more are reported as
    improvements in the verdict. A benchmark that DHAT finds allocating past
    its hard limit, which marks a path that must not allocate, is Must fix,
    whatever the description says.
    """
    found, name = [], None
    improvements = []
    for raw in strip(text).splitlines():
        match = BENCH_NAME.match(raw.strip())
        if match and "Instructions" not in raw:
            name = match["name"] + (f" {match['id']}" if match["id"] else "")
            continue
        allocates = BENCH_ALLOCATES.match(raw)
        if allocates and name:
            # The hot path must not allocate (CLAUDE.md), so no description accepts this.
            blocks = int(allocates["blocks"])
            found.append(
                F.make(check, "must-fix", f"{name}: allocates on a path that must not",
                       rule="bench-allocates",
                       detail=f"{blocks:,} heap allocation{'s' if blocks != 1 else ''} where the limit is 0",
                       reproduce="cargo bench --workspace --exclude xtask  # DHAT's report is under target/gungraun",
                       fix="Reuse a buffer the caller owns, or one the session keeps, instead of allocating "
                           "per request; DHAT's report names where each block was allocated."))
            continue
        instr = BENCH_INSTR.match(raw)
        if not (instr and name):
            continue
        if instr["old"] == "N/A":
            continue
        new, old = int(instr["new"]), int(instr["old"])
        pct = (new - old) * 100.0 / old if old else 0.0
        summary = f"{old:,} → {new:,} instructions ({pct:+.2f}%)"
        if pct > opts.limit:
            level = "suggestion" if opts.accepted else "must-fix"
            rule = "bench-over-limit"
            title = f"{name}: instruction count over the {opts.limit:g}% limit" + (
                " (accepted in the pull request description)" if opts.accepted else "")
            fix = ("Find what made this path slower, or, if the cost is worth it, add a line starting "
                   "`Accepted regression:` and the reason to the pull request description, then re-run this check.")
        elif pct >= opts.notable:
            level, rule, title = "suggestion", "bench-up", f"{name}: instruction count up"
            fix = "Within the limit, so it does not block; worth a look if the change was not meant to touch this path."
        else:
            if pct <= -opts.limit:
                improvements.append(f"{name}: {pct:+.2f}%")
            continue
        found.append(
            F.make(check, level, title, rule=rule, detail=summary,
                   reproduce="cargo bench --workspace --exclude xtask  # compare with main: see CONTRIBUTING.md, Benchmarks",
                   fix=fix)
        )
    over = any(f["rule"] in ("bench-over-limit", "bench-allocates") for f in found)
    return Result(found, understood=code == 0 or over, improvements=improvements)


FUZZ_PANIC = re.compile(r"panicked at (?P<path>[^:\s]+\.rs):(?P<line>\d+):\d+:\s*$")


def parse_fuzz(check, text, code, opts):
    """One log per fuzz target in the --input directory, as fuzz-smoke.sh writes them.

    A crash, a panic, a sanitizer report or running out of memory is Critical;
    an input that runs into the per-input time limit is Must fix (every loop
    over input must be bounded). A crash that also happens on the base branch
    is reported with origin main, and one that does not happen again on a
    second run is a Suggestion: a fuzz target must be deterministic.
    """
    found = []
    directory = Path(opts.inputs[0]) if opts.inputs else None
    if not directory or not directory.is_dir():
        return Result()
    verdicts = {}
    verdict_file = directory / "reproduced.tsv"
    if verdict_file.is_file():
        for row in verdict_file.read_text().splitlines():
            parts = row.split("\t")
            if len(parts) == 3:
                verdicts[parts[0]] = (parts[1], parts[2])
    for log in sorted(directory.glob("*.log")):
        target = log.stem
        lines = strip(log.read_text(encoding="utf-8", errors="replace")).splitlines()
        kind = None
        for raw in lines:
            if "ERROR: libFuzzer: timeout" in raw:
                kind = "timeout"
            elif "ERROR: libFuzzer: out-of-memory" in raw:
                kind = "oom"
            elif "ERROR: libFuzzer:" in raw or "ERROR: AddressSanitizer" in raw or "panicked at" in raw:
                kind = kind or "crash"
        if not kind:
            continue
        artifact = next((r.split("Test unit written to ", 1)[1].strip() for r in lines if "Test unit written to " in r), None)
        artifact_rel = relative(artifact) if artifact else None
        message, path, line = None, None, None
        for i, raw in enumerate(lines):
            match = FUZZ_PANIC.search(raw)
            if match:
                path = relative("fuzz/" + match["path"]) if not match["path"].startswith(("fuzz/", "crates/", "/")) else relative(match["path"])
                line = int(match["line"])
                message = lines[i + 1].strip() if i + 1 < len(lines) else None
                break
        if not message:
            message = next((r.split("ERROR: ", 1)[1] for r in lines if "ERROR: " in r), "crashed")
        b64 = next((r.split("Base64: ", 1)[1].strip() for r in lines if r.startswith("Base64: ")), None)
        crash_name = Path(artifact).name if artifact else None
        on_head, on_base = verdicts.get(crash_name, ("yes", "no"))
        level = {"timeout": "must-fix"}.get(kind, "critical")
        origin = "new"
        if on_head == "no":
            level, title = "suggestion", f"Fuzz target {target} crashed once, but the input does not crash it again"
        else:
            where = f" at {path}:{line}" if path else ""
            title = {
                "crash": f"Fuzz target {target} panicked{where}" if path else f"Fuzz target {target} crashed",
                "oom": f"Fuzz target {target} ran out of memory",
                "timeout": f"Fuzz target {target} hit the per-input time limit",
            }[kind]
            if on_base == "yes":
                origin = "main"
        input_ref = artifact_rel or (f"fuzz/artifacts/{target}/{crash_name}" if crash_name else None)
        detail = "\n".join(filter(None, [
            message,
            None if b64 else ("The input is in the fuzz-crashes artifact of this run." if crash_name else None),
            "The same input also crashes the base branch." if origin == "main" else None,
        ]))
        reproduce = (f"cargo +nightly fuzz run {target} {input_ref}" if input_ref else f"cargo +nightly fuzz run {target}")
        if b64 and input_ref:
            reproduce = f"mkdir -p {Path(input_ref).parent} && echo '{b64}' | base64 -d > {input_ref} && {reproduce}"
        found.append(
            F.make(check, level, title, rule=f"fuzz-{kind}", path=path, line=line, detail=detail,
                   reproduce=reproduce, origin=origin,
                   fix="Fix the bug, add a unit test with this input, and add the input to "
                       f"fuzz/corpus/{target}/ if it reaches code the seeds did not.")
        )
    return Result(found, understood=bool(found))


MIRI_UB = re.compile(r"^error: (?P<what>(Undefined Behavior|unsupported operation|memory leaked).*)$")
LOCATION = re.compile(r"^\s*--> (?P<path>[^:\s]+):(?P<line>\d+):\d+")


def parse_miri(check, text, code, opts):
    """Miri: undefined behavior, a leak, or a test that fails under the interpreter. All Critical."""
    found, lines = [], strip(text).splitlines()
    for i, raw in enumerate(lines):
        match = MIRI_UB.match(raw)
        if not match:
            continue
        path, line = None, None
        for follow in lines[i + 1 : i + 12]:
            loc = LOCATION.match(follow)
            if loc:
                path, line = relative(loc["path"]), int(loc["line"])
                break
        found.append(
            F.make(check, "critical", match["what"], rule="miri", path=path, line=line,
                   detail="\n".join(lines[i : i + 25]), reproduce=opts.command_text,
                   fix="Miri found undefined behavior: fix the unsafe code or the access it points to; never silence it.")
        )
    for raw in lines:
        failed = re.match(r"^test (?P<name>\S+) \.\.\. FAILED", raw)
        if failed:
            found.append(
                F.make(check, "critical", f"{failed['name']} fails under Miri", rule="miri-test",
                       reproduce=opts.command_text, detail=error_lines(text),
                       fix="The test passes natively but not under Miri; this usually means undefined behavior or a platform assumption.")
            )
    return Result(found, understood=bool(found))


SEMVER_FAILURE = re.compile(r"^--- failure (?P<id>[\w-]+): (?P<what>.+?) ---$")
SEMVER_PLACE = re.compile(r" in (?:file )?(?P<path>[^:\s]+\.rs):(?P<line>\d+)\s*$")


def parse_semver(check, text, code, opts):
    """cargo-semver-checks: each breaking change to a published API is Must fix."""
    found, lines = [], strip(text).splitlines()
    for i, raw in enumerate(lines):
        match = SEMVER_FAILURE.match(raw.strip())
        if not match:
            continue
        block = []
        for follow in lines[i + 1 :]:
            if follow.startswith("--- ") or follow.startswith("     Summary"):
                break
            block.append(follow)
        place = next((SEMVER_PLACE.search(b) for b in block if SEMVER_PLACE.search(b)), None)
        found.append(
            F.make(check, "must-fix", f"Breaking API change: {match['what']}", rule=f"semver/{match['id']}",
                   path=relative(place["path"]) if place else None, line=int(place["line"]) if place else None,
                   detail=tail(block, 25), reproduce="cargo semver-checks --workspace --exclude xtask",
                   fix="Keep the old API, or mark the change as breaking (`!` in the commit type and a "
                       "BREAKING CHANGE trailer with upgrade notes).")
        )
    return Result(found, understood=bool(found))


def parse_typos(check, text, code, opts):
    """typos: each misspelling is a Suggestion; it never blocks."""
    found = []
    for raw in text.splitlines():
        if not raw.startswith("{"):
            continue
        try:
            event = json.loads(raw)
        except json.JSONDecodeError:
            continue
        if event.get("type") != "typo":
            continue
        typo = event.get("typo") or "?"
        corrections = event.get("corrections") or []
        better = " or ".join(f"`{c}`" for c in corrections[:3]) or "a correct spelling"
        path = relative(event.get("path"))
        found.append(
            F.make(check, "suggestion", f"`{typo}` should be {better}", rule="typo",
                   path=path, line=event.get("line_num"), origin=file_origin(path, opts),
                   reproduce="typos", fix="Fix it with `typos --write-changes`, or add the word to _typos.toml if it is right.")
        )
    return Result(found, understood=bool(found) and code in (0, 2))


def json_in(text, opener):
    """The first JSON value that starts a line with `opener`, or None.

    A tool's log is read along with its output, and comes first: zizmor colours its log
    even without a terminal, so its escape codes hold "[" long before the JSON starts."""
    for start in re.finditer("^" + re.escape(opener), text, re.MULTILINE):
        try:
            return json.JSONDecoder().raw_decode(text, start.start())[0]
        except json.JSONDecodeError:
            continue
    return None


# Split so that REUSE itself does not read this text as the script's own header.
REUSE_FIX = ("Start the file with `SPDX-" "FileCopyrightText: 2026 The Deras Authors` and `SPDX-"
             "License-Identifier: Apache-2.0` comments, or cover it in REUSE.toml.")


def parse_reuse(check, text, code, opts):
    """reuse lint: a file without SPDX license or copyright information is Must fix."""
    data = json_in(text, "{")
    if data is None:
        return Result()
    problems = data.get("non_compliant") or {}
    missing = {}
    for kind in ("missing_licensing_info", "missing_copyright_info"):
        for path in problems.get(kind) or []:
            missing.setdefault(relative(path) or F.safe_path(path), []).append(kind)
    found = []
    for path, kinds in missing.items():
        what = " and ".join(sorted({"license" if "licensing" in k else "copyright" for k in kinds}))
        found.append(
            F.make(check, "must-fix", f"{path} has no SPDX {what} header", rule="reuse", path=path, line=1,
                   reproduce="reuse lint", origin=file_origin(path, opts),
                   fix=REUSE_FIX)
        )
    for kind in ("bad_licenses", "deprecated_licenses", "licenses_without_extension", "missing_licenses", "unused_licenses", "read_errors"):
        values = problems.get(kind) or []
        if isinstance(values, dict):
            values = list(values)
        for value in values[:10]:
            found.append(F.make(check, "must-fix", f"REUSE: {kind.replace('_', ' ')}: {value}", rule="reuse",
                                reproduce="reuse lint", fix="See `reuse lint` for the fix."))
    return Result(found, understood=bool(found))


ZIZMOR_LEVEL = {"High": "critical", "Medium": "must-fix"}


def parse_zizmor(check, text, code, opts):
    """zizmor: High severity is Critical, Medium is Must fix, Low and Informational are
    Suggestions. A Low confidence finding is one level lower, because zizmor says
    it may be a false positive."""
    data = json_in(text, "[")
    if data is None:
        return Result()
    found = []
    for item in data if isinstance(data, list) else []:
        determinations = item.get("determinations") or {}
        level = ZIZMOR_LEVEL.get(determinations.get("severity"), "suggestion")
        if determinations.get("confidence") == "Low" and level != "suggestion":
            level = F.LEVELS[F.LEVELS.index(level) + 1]
        location = next((l for l in item.get("locations") or [] if (l.get("symbolic") or {}).get("kind") == "Primary"),
                        (item.get("locations") or [None])[0]) or {}
        key = ((location.get("symbolic") or {}).get("key") or {}).get("Local") or {}
        path = relative(key.get("verbatim_path") or key.get("given_path"))
        start_point = ((location.get("concrete") or {}).get("location") or {}).get("start_point") or {}
        line = start_point.get("row", -1) + 1 or None
        annotation = (location.get("symbolic") or {}).get("annotation")
        ident = item.get("ident") or "zizmor"
        found.append(
            F.make(check, level, f"{item.get('desc') or ident}" + (f": {annotation}" if annotation else ""),
                   rule=f"zizmor/{ident}", path=path, line=line, origin=file_origin(path, opts),
                   detail="\n".join(((location.get("concrete") or {}).get("feature") or "").splitlines()[:12]) or None,
                   reproduce="zizmor --persona=pedantic .github/workflows",
                   fix=f"See {item.get('url') or 'https://docs.zizmor.sh/audits/'} for the fix, or add a "
                       f"`# zizmor: ignore[{ident}]` comment that says why it is safe.")
        )
    return Result(found, understood=code in (0, 10, 11, 12, 13, 14))


CONVENTIONAL = re.compile(r"^(feat|fix|perf|refactor|docs|test|build|ci|chore|revert)(\([a-z0-9._/-]+\))?!?: [^A-Z].+$")


def parse_commits(check, text, code, opts):
    """Commit messages between --base and --head.

    Every commit lands on main as it is, so a subject that is not a lowercase
    Conventional Commit, or is longer than 72 characters, is Must fix. A commit
    without a `Refs:`, `Closes:` or `Fixes:` trailer is a Suggestion.
    """
    if not (opts.base and opts.head):
        return Result()
    log = subprocess.run(
        ["git", "log", "--no-merges", "--format=%H%x1f%s%x1f%b%x1e", f"{opts.base}..{opts.head}"],
        capture_output=True, text=True, check=False,
    )
    if log.returncode != 0:
        return Result([F.make(check, "must-fix", "Could not read the commits of this pull request", rule="commits",
                              detail=log.stderr, reproduce="git log origin/main..HEAD")], understood=True)
    found, long_subjects, no_issue = [], [], []
    for entry in filter(None, (e.strip() for e in log.stdout.split("\x1e"))):
        sha, subject, body = (entry.split("\x1f") + ["", ""])[:3]
        short = sha[:12]
        if not CONVENTIONAL.match(subject):
            found.append(F.make(check, "must-fix", f"{short} is not a Conventional Commit: {subject}", rule="conventional-commit",
                                reproduce=f"git rebase -i {opts.base[:12]}",
                                fix="Reword it as `type(scope): summary` in lowercase, for example "
                                    "`fix(storage): repair torn tail on recovery`, with one of the types feat, fix, perf, "
                                    "refactor, docs, test, build, ci, chore or revert, then force-push."))
        if len(subject) > 72:
            long_subjects.append(f"{short} ({len(subject)} characters)")
        if not re.search(r"^(Refs|Closes|Fixes): #\d+", body, re.MULTILINE):
            no_issue.append(short)
    # Style rules from CONTRIBUTING.md that CI did not enforce before: one suggestion each, listing the commits.
    if long_subjects:
        found.append(F.make(check, "suggestion", f"{plural(len(long_subjects), 'commit subject')} over 72 characters",
                            rule="commit-subject-length", detail="\n".join(long_subjects),
                            fix="Shorten the subject and move the detail to the body."))
    if no_issue:
        found.append(F.make(check, "suggestion", f"{plural(len(no_issue), 'commit')} without a `Refs:`, `Closes:` or `Fixes:` trailer",
                            rule="commit-trailer", detail=" ".join(no_issue),
                            fix="Add `Refs: #N` to each commit, and `Closes: #N` to the one that completes the issue."))
    return Result(found, understood=True)


BUDGET_MEASURES = (
    # key in the report, budget in the report or None, what it is called, how to show a value
    ("time_to_ready_us", "time_to_ready", "Time to ready", lambda us: f"{us / 1000:.1f} ms"),
    ("idle_rss_kib", "idle_memory", "Idle memory", lambda kib: f"{kib / 1024:.1f} MiB"),
    ("partition_memory_bytes", "partition_memory", "Memory per empty partition", lambda b: f"{b / 1024:.1f} KiB"),
    ("peak_rss_kib", None, "Peak memory", lambda kib: f"{kib / 1024:.1f} MiB"),
)


def budget_report(path):
    """The JSON report `cargo xtask budgets --report` wrote, or None if it is missing or not one."""
    try:
        report = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(report, dict) or report.get("schema") != 1:
        return None
    budgets, series = report.get("budgets"), report.get("series")
    if not isinstance(budgets, dict) or not isinstance(series, list):
        return None
    for name in ("time_to_ready", "idle_memory", "partition_memory"):
        budget = budgets.get(name)
        if not isinstance(budget, dict) or not all(
                isinstance(budget.get(k), int) and budget.get(k) > 0 for k in ("limit", "notable_percent", "notable_min")):
            return None
    return report


def spread(series, key):
    value = series.get(key) if series else None
    if isinstance(value, dict) and all(isinstance(value.get(k), int) for k in ("min", "median", "max")):
        return value
    return None


def parse_budgets(check, text, code, opts):
    """`cargo xtask budgets`: time to ready and memory against docs/quality/budgets.toml.

    A node that does not become ready, or stops while idle, is Critical. A median over its
    budget is Must fix. Against the base branch, measured on the same runner in turns: a
    median that rose by at least the budget's notable_percent and notable_min, with no run
    of the pull request as low as the base branch's highest, is a Suggestion; the same fall
    is listed as an improvement. Requiring the two ranges not to overlap is what keeps
    noise on a shared runner from ever reporting a change. A problem the base branch has
    too is shown with origin main and does not block.
    """
    report = budget_report(opts.inputs[0]) if opts.inputs else None
    if report is None:
        return Result()
    budgets, runs = report["budgets"], report.get("runs")
    by_role = {"candidate": {}, "baseline": {}}
    for series in report["series"]:
        if isinstance(series, dict) and series.get("role") in by_role and isinstance(series.get("driver"), str):
            by_role[series["role"]][series["driver"]] = series
    found, improvements = [], []
    reproduce = "cargo xtask budgets --driver {driver}"

    def span(value, show):
        low, high = show(value["min"]), show(value["max"])
        return low if low == high else f"{low} to {high}"

    for driver, mine in sorted(by_role["candidate"].items()):
        base = by_role["baseline"].get(driver)
        base_failed = bool(base and base.get("error"))
        error = mine.get("error")
        if error:
            message = str(error.get("message") if isinstance(error, dict) else error)
            log = error.get("log") if isinstance(error, dict) else None
            found.append(F.make(
                check, "critical", f"deras does not run on the {driver} driver",
                rule="budget-no-start", path="docs/quality/budgets.toml",
                detail="\n".join(filter(None, [message, "The base branch fails the same way." if base_failed else None,
                                                f"End of the node's log:\n{log}" if log else None])),
                reproduce=reproduce.format(driver=driver), origin="main" if base_failed else "new",
                fix="Run the command, read the node's log, and fix what stops the node from starting with default settings."))
            continue
        if base_failed:
            found.append(F.make(
                check, "suggestion", f"The base branch could not be measured on the {driver} driver",
                rule="budget-no-baseline", origin="main",
                detail=str(base["error"].get("message") if isinstance(base["error"], dict) else base["error"]),
                fix="Nothing to do in this pull request; the numbers are held against the budgets only."))
            base = None
        risen = set()
        for key, budget_name, label, show in BUDGET_MEASURES:
            value = spread(mine, key)
            if value is None:
                continue
            notable = budgets["idle_memory" if budget_name is None else budget_name]
            if budget_name:
                budget = budgets[budget_name]
                if value["median"] > budget["limit"]:
                    base_value = spread(base, key)
                    over_on_main = bool(base_value and base_value["median"] > budget["limit"])
                    found.append(F.make(
                        check, "must-fix", f"{label} on the {driver} driver is over its budget",
                        rule=f"budget-{budget_name}", path="docs/quality/budgets.toml",
                        detail=(f"Median {show(value['median'])} over {plural(1 if key == 'partition_memory_bytes' else runs, 'start')}"
                                + ("" if span(value, show) == show(value["median"]) else f" ({span(value, show)})")
                                + f"; the budget is {show(budget['limit'])}. "
                                f"{budget.get('reason') or ''}").strip()
                               + (f" The base branch is over it too, at {show(base_value['median'])}." if over_on_main else ""),
                        reproduce=reproduce.format(driver=driver), origin="main" if over_on_main else "new",
                        fix="Find what grew (a cache or buffer allocated up front, work done before ready) and make it "
                            "lazy or bounded. Raising the budget takes a pull request that says why in docs/quality/budgets.toml."))
                    risen.add(key)
                    continue
            base_value = spread(base, key)
            if base_value is None:
                continue
            change = value["median"] - base_value["median"]
            threshold = max(base_value["median"] * notable["notable_percent"] / 100, notable["notable_min"])
            percent = change * 100.0 / base_value["median"] if base_value["median"] else 0.0
            summary = f"{label}, {driver}: {show(base_value['median'])} → {show(value['median'])} ({percent:+.0f}%)"
            if change >= threshold and value["min"] > base_value["max"]:
                risen.add(key)
                if key == "peak_rss_kib" and "idle_rss_kib" in risen:
                    continue  # the same memory, already reported as idle memory
                found.append(F.make(
                    check, "suggestion", f"{label} on the {driver} driver is up from the base branch",
                    rule=f"budget-up-{key}",
                    detail=(f"{summary}. Every start of this pull request ({span(value, show)}) "
                            f"is above every start of the base branch ({span(base_value, show)})."),
                    reproduce="cargo xtask budgets --driver " + driver + " --baseline <deras built from the base branch>",
                    fix="Within the budget, so it does not block; worth a look if the change was not meant to cost this."))
            elif -change >= threshold and value["max"] < base_value["min"]:
                improvements.append(summary)
    return Result(found, understood=True, improvements=improvements)


def plural(count, word):
    return f"{count} {word}{'' if count == 1 else 's'}"


CRASH_CYCLE = re.compile(r"^deras-crash: cycle (?P<cycle>\d+) (?P<kind>failed|could not run); (?P<point>.+)$")
CRASH_REPLAY = re.compile(r"^\s+replay: (?P<command>.+)$")
CRASH_LINE = re.compile(r"^deras-crash: (?P<message>.+)$")


def parse_crash(check, text, code, opts):
    """deras-crash: a cycle that lost or corrupted acknowledged data, or a run expected to lose
    data that lost none, is Critical; a run that could not go on is a broken check, Must fix."""
    if code == 0:
        return Result()
    lines = strip(text).splitlines()
    messages = [m["message"] for m in map(CRASH_LINE.match, lines) if m]
    cycle = next((m for m in map(CRASH_CYCLE.match, lines) if m), None)
    replay = next((m["command"] for m in map(CRASH_REPLAY.match, lines) if m), None)
    message = messages[-1] if messages else None
    if message is None:
        return Result()
    if cycle is None and "was expected to lose acknowledged data" in message:
        return Result([F.make(check, "critical", message, rule="crash-proof", reproduce=opts.command_text,
                              fix="The run with data syncs removed must lose data, or the crash tests cannot "
                                  "see a missing sync: check that the power-loss runs still drop unsynced writes.")],
                      understood=True)
    if cycle is None or cycle["kind"] == "could not run":
        where = f"cycle {cycle['cycle']}: " if cycle else ""
        return Result([F.make(check, "must-fix", f"The crash tests could not run: {where}{message}",
                              rule="crash-harness", reproduce=replay or opts.command_text,
                              detail="\n".join(lines[-12:]),
                              fix="The test setup broke, not the storage code: fix what the message names.")],
                      understood=True)
    return Result([F.make(check, "critical", f"Crash cycle {cycle['cycle']} lost or corrupted data: {message}",
                          rule="crash-loss", reproduce=replay or opts.command_text,
                          detail="\n".join([cycle.string, *lines[-12:]]),
                          fix="Run the replay command on Linux (with LazyFS for a power-loss run) and read the "
                              "log kept in the crash-logs artifact. The bug is in what the storage code writes "
                              "or syncs before it acknowledges a batch; never loosen the check.")],
                  understood=True)


def parse_generic(check, text, code, opts):
    return Result()


PARSERS = {
    "cargo": parse_cargo,
    "fmt": parse_fmt,
    "junit": parse_junit,
    "doctest": parse_doctest,
    "deny": parse_deny,
    "machete": parse_machete,
    "mutants": parse_mutants,
    "bench": parse_bench,
    "fuzz": parse_fuzz,
    "miri": parse_miri,
    "semver": parse_semver,
    "typos": parse_typos,
    "reuse": parse_reuse,
    "zizmor": parse_zizmor,
    "commits": parse_commits,
    "budgets": parse_budgets,
    "crash": parse_crash,
    "generic": parse_generic,
}


# Running and reporting.


def rendered(raw):
    """What a cargo JSON line looks like to a person reading the log."""
    try:
        event = json.loads(raw)
    except json.JSONDecodeError:
        return raw
    if event.get("reason") == "compiler-message":
        return (event.get("message") or {}).get("rendered") or ""
    if event.get("reason") in ("compiler-artifact", "build-script-executed", "build-finished"):
        return None
    if event.get("type") == "diagnostic":
        fields = event.get("fields") or {}
        return f"{fields.get('severity')}[{fields.get('code')}]: {fields.get('message')}"
    return None


def run(command, quiet_json):
    try:
        process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                                   errors="replace", bufsize=1)
    except OSError as error:
        # A missing tool is a broken check, reported like any failure nobody understood.
        message = f"could not start {command[0]}: {error.strerror}\n"
        sys.stdout.write(message)
        return 127, message
    captured = []
    with process:
        for raw in process.stdout:
            captured.append(raw)
            line = raw.rstrip("\n")
            if quiet_json and line.startswith("{"):
                shown = rendered(line)
                if shown:
                    sys.stdout.write(shown if shown.endswith("\n") else shown + "\n")
            else:
                sys.stdout.write(raw)
            sys.stdout.flush()
    return process.returncode, "".join(captured)


def escape_data(text):
    return text.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")


def escape_property(text):
    return escape_data(text).replace(":", "%3A").replace(",", "%2C")


def annotate(found):
    """GitHub annotations, so each finding also shows in the job and on the diff."""
    for finding in found[:20]:
        kind = "error" if F.blocks(finding) else ("notice" if finding["origin"] == "main" else "warning")
        props = [f"title={escape_property(F.LEVEL_NAMES[finding['level']] + ': ' + finding['check'])}"]
        if finding["path"]:
            props.insert(0, f"file={escape_property(finding['path'])}")
            if finding["line"]:
                props.insert(1, f"line={finding['line']}")
        text = finding["title"] + (f" Fix: {finding['fix']}" if finding["fix"] else "")
        print(f"::{kind} {','.join(props)}::{escape_data(text)}")


def append(out, check, job, found, command, code, improvements=()):
    path = Path(out)
    try:
        report = json.loads(path.read_text()) if path.is_file() else {}
    except json.JSONDecodeError:
        report = {}
    report.setdefault("schema", F.SCHEMA)
    report["check"] = check
    report["job"] = job
    report.setdefault("findings", []).extend(found)
    report.setdefault("runs", []).append({"command": command, "exit": code})
    if improvements:
        report.setdefault("improvements", []).extend(improvements)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(F.dumps(report))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--check", required=True, help="the check's name, as the job is named")
    parser.add_argument("--parser", required=True, action="append", choices=sorted(PARSERS),
                        help="how to read the output; give it more than once to combine, e.g. junit and cargo")
    parser.add_argument("--level", default="must-fix", choices=F.LEVELS,
                        help="the level of a failure that no parser understood")
    parser.add_argument("--input", action="append", default=[], dest="inputs", help="a file or directory to read")
    parser.add_argument("--out", default=os.path.join(os.environ.get("RUNNER_TEMP", "."), "findings.json"))
    parser.add_argument("--base-lock", help="the base branch's Cargo.lock, to tell new advisories from old ones")
    parser.add_argument("--base", help="base commit, for commit checks")
    parser.add_argument("--head", help="head commit, for commit checks")
    parser.add_argument("--limit", type=float, default=2.0, help="benchmark regression limit in percent")
    parser.add_argument("--notable", type=float, default=0.5, help="benchmark change worth a suggestion, in percent")
    parser.add_argument("--accepted", action="store_true", help="the pull request accepts a benchmark regression")
    parser.add_argument("--fix", help="how to fix a failure that no parser understood")
    parser.add_argument("--step", help="the step that ran, named in a failure that no parser understood "
                                       "instead of the command, for a step run through its script file")
    parser.add_argument("--changed", help="a file listing the paths this pull request changes")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    opts = parser.parse_args(argv)
    command = opts.command[1:] if opts.command[:1] == ["--"] else opts.command
    opts.command_text = " ".join(command) if command else None

    if command:
        code, text = run(command, quiet_json=bool({"cargo", "deny", "typos"} & set(opts.parser)))
    else:
        code, text = 0, ""
        for name in opts.inputs:
            path = Path(name)
            if path.is_file() and not {"junit", "mutants", "fuzz", "budgets"} & set(opts.parser):
                text += path.read_text(encoding="utf-8", errors="replace")

    results = [PARSERS[name](opts.check, text, code, opts) for name in opts.parser]
    found = [f for result in results for f in result.found]
    improvements = [i for result in results for i in result.improvements]
    if code != 0 and not any(result.understood for result in results):
        if opts.step:
            title, reproduce = f"{opts.check} failed at: {opts.step}", None
        else:
            title = f"{opts.check} failed" + (f": `{opts.command_text[:120]}` exited {code}" if command else "")
            reproduce = opts.command_text
        found.append(
            F.make(opts.check, opts.level, title, rule="check-failed",
                   detail=error_lines(text) or tail(text.splitlines(), 25), reproduce=reproduce, fix=opts.fix)
        )
    found = F.dedupe(found)
    annotate(found)
    append(opts.out, opts.check, os.environ.get("GITHUB_JOB", ""), found, opts.command_text, code, improvements)
    blocking = [f for f in found if F.blocks(f)]
    if found:
        counts = ", ".join(f"{sum(1 for f in found if f['level'] == level)} {F.LEVEL_NAMES[level].lower()}"
                           for level in F.LEVELS if any(f["level"] == level for f in found))
        print(f"{opts.check}: {counts}" + ("" if blocking else " (nothing blocks)"))
    return 1 if blocking else 0


if __name__ == "__main__":
    sys.exit(main())
