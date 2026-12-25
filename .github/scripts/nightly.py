# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

"""The nightly long runs: simulation seeds, long fuzzing, and full mutation testing.

nightly.yml calls one subcommand per job:

    nightly.py plan            decide tonight's seed range, fuzz targets and mutant shards
    nightly.py sim             run a range of seeds, after replaying the seeds of open issues
    nightly.py fuzz            fuzz one target, after replaying the inputs of open issues
    nightly.py mutants-result  turn a cargo-mutants output directory into a result
    nightly.py crash           kill-and-recover and power-loss runs of one file system and driver
    nightly.py report          open, update, or close one issue per failure

Each check job writes a result file. The report job reads them all and keeps one
issue per distinct failure: opened the first night it fails, updated (not
commented on) every night it fails again, and closed on the first night the
check runs to the end and the failure is gone. "Gone" is proven, not assumed:
the seeds and crash inputs of every open issue are run again before the new
work, so a night that simply did not hit the same seed never closes an issue.
A check that does not finish gets an issue of its own, so a broken nightly
cannot look like a quiet one.

Each issue keeps its state (the seeds or inputs to replay) in a hidden comment
in its body. Only issues opened by github-actions[bot] are read, and the state
is checked field by field before use, because anyone with triage rights can
edit an issue.
"""

import argparse
import base64
import binascii
import datetime as dt
import hashlib
import json
import math
import os
import re
import subprocess
import sys
import tempfile
import tomllib
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import collect
import findings as F

SCHEMA = 1
BOT = "github-actions[bot]"
ROOT = Path(__file__).resolve().parents[2]

# The crates whose every mutant runs weekly (PLAN 10.1): the state machines and codecs.
MUTANT_CRATES = ("deras-storage", "deras-core", "deras-proto")

# Bounds on everything that goes into an issue, so one bad night cannot make a
# body GitHub refuses (65,536 characters) or a replay that runs for hours.
MAX_SEEDS = 20  # failing seeds kept and replayed per issue
MAX_INPUTS = 3  # crash inputs kept and replayed per fuzz failure
MAX_INPUT_BYTES = 16 * 1024  # larger inputs stay in the run's artifact only
MAX_REPLAYS = 25  # new crash files run again to find out what they are
MAX_MUTANTS = 100  # surviving mutants listed per crate
MAX_BODY = 60_000

KEY = re.compile(r"^(sim|fuzz/[a-z0-9_-]{1,64}/[0-9a-f]{12}|mutants/[a-z0-9-]{1,64}|crash/(ext4|xfs)-(io_uring|polling)"
                 r"|broken/[a-z0-9_-]{1,80})$")
STATE = re.compile(r"<!-- deras-nightly (\{.*?\}) -->", re.DOTALL)
SIM_FAILED = re.compile(r"^seed (?P<seed>\d+) FAILED (?P<what>.*)$")
SIM_ONE_FAILED = re.compile(r"^FAILED (?P<what>.*)$")
SIM_TOTAL = re.compile(r"^(?P<seeds>\d+) seeds, (?P<steps>\d+) steps, (?P<failed>\d+) failed$")
FUZZ_PROGRESS = re.compile(r"^#(?P<runs>\d+)[:\s]")
FUZZ_DONE = re.compile(r"^Done (?P<runs>\d+) runs in (?P<seconds>\d+) second")
FUZZ_KINDS = ("crash", "timeout", "out of memory", "oom", "leak", "slow-unit")
TARGET = re.compile(r"^[a-z0-9_-]{1,64}$")
DIGITS = re.compile(r"\d+")
# The crash-test cells (#121): every file system with every compio driver.
CRASH_CELLS = tuple(f"{fs}-{driver}" for fs in ("ext4", "xfs") for driver in ("io_uring", "polling"))
CRASH_MODES = ("kill", "power-loss", "server-kill", "server-power-loss")
CRASH_PASSED = re.compile(r"^deras-crash: (?P<cycles>\d+) cycles passed: (?P<acks>\d+) (?:batches|records) acknowledged, "
                          r"(?P<checked>\d+) checked after recovery, (?P<opening>\d+) kills while opening, "
                          r"(?P<torn>\d+) torn writes")
CRASH_SEED = re.compile(r"--seed (?P<seed>\d+) --cycles (?P<cycles>\d+)")
MAX_CRASH_ITEMS = 8


# ---------------------------------------------------------------------------
# Small helpers


def today():
    return dt.datetime.now(dt.UTC).date()


def write_json(path, data):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text(json.dumps(data, indent=1, sort_keys=True) + "\n", encoding="utf-8")


def output(name, value):
    """Set a step output, or print it when not on a runner."""
    line = f"{name}={value if isinstance(value, str) else json.dumps(value, separators=(',', ':'))}"
    target = os.environ.get("GITHUB_OUTPUT")
    if target:
        with open(target, "a", encoding="utf-8") as out:
            out.write(line + "\n")
    else:
        print(line)


def b64(data):
    return base64.b64encode(data).decode("ascii")


def unb64(text):
    try:
        return base64.b64decode(text, validate=True)
    except (binascii.Error, ValueError):
        return None


def duration(seconds):
    return f"{seconds // 60} min" if seconds >= 120 else f"{seconds} s"


def cell(text, limit=300):
    """Text that is safe inside a Markdown table cell and a code span."""
    text = F.one_line(text, limit) or ""
    return text.replace("`", "'").replace("|", "\\|")


def fenced(text, limit=4000):
    text = (F.clean(text, limit) or "").replace("```", "'''")
    return f"```text\n{text}\n```"


def plural(count, word, many=None):
    return f"{count:,} {word if count == 1 else (many or word + 's')}"


def run(command, timeout, cwd=None):
    """Run a command; return (exit code, combined output). A time-out is exit code 124."""
    try:
        done = subprocess.run(command, cwd=cwd, capture_output=True, text=True, errors="replace",
                              timeout=timeout, check=False)
    except subprocess.TimeoutExpired as expired:
        text = (expired.stdout or "") + (expired.stderr or "")
        return 124, text if isinstance(text, str) else text.decode(errors="replace")
    return done.returncode, done.stdout + done.stderr


# ---------------------------------------------------------------------------
# Issue state


def family(key):
    """The check a failure key belongs to: sim, fuzz/<target>, or mutants."""
    if key.startswith("broken/"):
        return key.removeprefix("broken/").replace("fuzz-", "fuzz/", 1)
    if key.startswith("fuzz/"):
        return "/".join(key.split("/")[:2])
    return key.split("/", 1)[0]


def broken_key(fam):
    return "broken/" + fam.replace("/", "-")


def valid_item(key, item):
    """An item (a seed, an input, or a mutant) as stored in an issue, or None if it is not one."""
    if not isinstance(item, dict):
        return None
    what = F.one_line(item.get("what"), 500)
    if key == "sim":
        seed = item.get("seed")
        if isinstance(seed, int) and not isinstance(seed, bool) and 0 <= seed < 2**64:
            return {"seed": seed, "what": what}
        return None
    if key.startswith("fuzz/"):
        name = item.get("name")
        data = item.get("input")
        if not (isinstance(name, str) and re.fullmatch(r"(crash|oom|timeout|leak|slow-unit)-[0-9a-f]{8,64}", name)):
            return None
        clean = {"name": name, "what": what, "location": F.one_line(item.get("location"), 300)}
        if item.get("kind") in FUZZ_KINDS:
            clean["kind"] = item["kind"]
        size = item.get("size")
        if isinstance(size, int) and not isinstance(size, bool) and 0 <= size < 2**40:
            clean["size"] = size
        if isinstance(data, str) and len(data) <= MAX_INPUT_BYTES * 2 and unb64(data) is not None:
            clean["input"] = data
        return clean
    if key.startswith("mutants/"):
        name = F.one_line(item.get("name"), 500)
        return {"name": name} if name and collect.MISSED_LINE.match(name) else None
    if key.startswith("crash/"):
        seed, cycles, mode = item.get("seed"), item.get("cycles"), item.get("mode")
        if (isinstance(seed, int) and not isinstance(seed, bool) and 0 <= seed < 2**64
                and isinstance(cycles, int) and not isinstance(cycles, bool) and 0 < cycles <= 10**7
                and mode in CRASH_MODES):
            return {"seed": seed, "cycles": cycles, "mode": mode, "what": what}
        return None
    if key.startswith("broken/"):
        return {"what": what} if what else None
    return None


def parse_state(issue):
    """The state of an issue this workflow opened, or None for any other issue."""
    if (issue.get("user") or {}).get("login") != BOT or issue.get("pull_request"):
        return None
    match = STATE.search(issue.get("body") or "")
    if not match:
        return None
    try:
        raw = json.loads(match.group(1))
    except json.JSONDecodeError:
        return None
    key = raw.get("key") if isinstance(raw, dict) else None
    if not isinstance(key, str) or not KEY.match(key):
        return None
    items = [i for i in (valid_item(key, x) for x in (raw.get("items") or [])[:MAX_MUTANTS]) if i]
    first = raw.get("first_seen")
    nights = raw.get("nights")
    return {
        "key": key,
        "number": issue["number"],
        "title": issue.get("title") or "",
        "items": items,
        "first_seen": first if isinstance(first, str) and re.fullmatch(r"\d{4}-\d\d-\d\d", first) else None,
        "first_run": raw.get("first_run") if _run_url(raw.get("first_run")) else None,
        "nights": nights if isinstance(nights, int) and 0 < nights < 100_000 else 1,
    }


def _run_url(url):
    return isinstance(url, str) and re.fullmatch(r"https://[A-Za-z0-9.-]+/[\w.-]+/[\w.-]+/actions/runs/\d+(/attempts/\d+)?", url)


def known_failures(issues):
    """Open issues by key. If two share a key, the oldest wins; the other is left alone."""
    known = {}
    for issue in sorted(issues, key=lambda i: i["number"]):
        state = parse_state(issue)
        if state and state["key"] not in known:
            known[state["key"]] = state
    return known


# ---------------------------------------------------------------------------
# GitHub


class GitHub:
    """The few REST calls the report needs, with the job's token."""

    def __init__(self, repository, token, api=None):
        self.repository = repository
        self.token = token
        self.api = (api or os.environ.get("GITHUB_API_URL") or "https://api.github.com").rstrip("/")

    def request(self, method, path, body=None):
        data = None if body is None else json.dumps(body).encode()
        request = urllib.request.Request(
            f"{self.api}/repos/{self.repository}/{path}", data=data, method=method,
            headers={"Authorization": f"Bearer {self.token}", "Accept": "application/vnd.github+json",
                     "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "deras-nightly"},
        )
        with urllib.request.urlopen(request, timeout=60) as response:  # noqa: S310 (fixed https API)
            text = response.read().decode()
        return json.loads(text) if text else None

    def open_issues(self):
        issues = []
        creator = urllib.parse.quote(BOT)
        for page in range(1, 11):  # 1,000 issues is far past anything this workflow opens
            batch = self.request("GET", f"issues?state=open&creator={creator}&per_page=100&page={page}")
            issues += [i for i in batch if not i.get("pull_request")]
            if len(batch) < 100:
                break
        return issues

    def create(self, title, body, labels):
        return self.request("POST", "issues", {"title": title, "body": body, "labels": labels})["number"]

    def update(self, number, **fields):
        self.request("PATCH", f"issues/{number}", fields)

    def comment(self, number, body):
        self.request("POST", f"issues/{number}/comments", {"body": body})


def github_from_env():
    token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
    repository = os.environ.get("GITHUB_REPOSITORY")
    if not (token and repository):
        return None
    return GitHub(repository, token)


# ---------------------------------------------------------------------------
# plan


def fuzz_targets(manifest):
    data = tomllib.loads(Path(manifest).read_text(encoding="utf-8"))
    return sorted(b["name"] for b in data.get("bin", []) if TARGET.match(str(b.get("name", ""))))


def split(start, count, parts):
    """`parts` contiguous ranges covering [start, start + count), as even as possible."""
    parts = max(1, min(parts, count)) if count else 1
    ranges, begin = [], start
    for index in range(parts):
        size = count // parts + (1 if index < count % parts else 0)
        ranges.append({"shard": index + 1, "from": begin, "count": size})
        begin += size
    return ranges


def cmd_plan(opts):
    day = opts.today or today()
    # Every night gets its own range, so the nights together cover ever more seeds, and a
    # range can be run again from its number alone.
    start = opts.seed_from if opts.seed_from is not None else (day - dt.date(1970, 1, 1)).days * opts.seeds
    if start + opts.seeds > 2**64:
        start = 0
    sim = split(start, opts.seeds, opts.sim_shards)
    targets = fuzz_targets(opts.fuzz_manifest)
    weekly = day.isoweekday() == opts.mutants_weekday
    mutants = opts.mutants == "always" or (opts.mutants == "auto" and weekly)
    shards = 0
    if mutants:
        shards = max(1, min(opts.max_mutant_shards, math.ceil(opts.mutant_count / opts.mutants_per_shard)))
    # Each crash cell runs its own seed, derived from the date, so a night can be run again.
    crash = [{"cell": cell, "seed": (day - dt.date(1970, 1, 1)).days * 16 + i}
             for i, cell in enumerate(CRASH_CELLS)]
    plan = {
        "schema": SCHEMA,
        "date": day.isoformat(),
        "sim": sim,
        "crash": crash,
        "fuzz": targets,
        "fuzz_seconds": opts.fuzz_seconds,
        "mutants": list(range(1, shards + 1)),
        "mutant_count": opts.mutant_count if mutants else 0,
    }
    known = {}
    gh = github_from_env()
    if gh:
        known = known_failures(gh.open_issues())
    write_json(opts.out, plan)
    write_json(opts.known, {"schema": SCHEMA, "failures": list(known.values())})
    output("sim", sim)
    output("crash", crash)
    output("fuzz", targets)
    output("mutants", plan["mutants"])
    output("fuzz_seconds", str(opts.fuzz_seconds))
    print(f"{plural(opts.seeds, 'seed')} from {start:,} in {len(sim)} shards; "
          f"{len(targets)} fuzz targets for {opts.fuzz_seconds} s each; "
          + (f"{opts.mutant_count:,} mutants in {shards} shards; " if mutants else "no mutation run tonight; ")
          + f"{plural(len(known), 'open nightly issue')} to replay")
    return 0


def load_known(path, full=False):
    """The failures of open issues, as the plan wrote them. With `full`, also their history."""
    if not path or not Path(path).is_file():
        return {}
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    known = {}
    for raw in data.get("failures") or []:
        key = raw.get("key") if isinstance(raw, dict) else None
        if isinstance(key, str) and KEY.match(key):
            items = [i for i in (valid_item(key, x) for x in raw.get("items") or []) if i]
            known[key] = {"key": key, "items": items}
            if full:
                nights = raw.get("nights")
                known[key].update(
                    number=raw.get("number") if isinstance(raw.get("number"), int) else None,
                    first_seen=raw.get("first_seen") if isinstance(raw.get("first_seen"), str) else None,
                    first_run=raw.get("first_run") if _run_url(raw.get("first_run")) else None,
                    nights=nights if isinstance(nights, int) and nights > 0 else 1)
    return known


def result(check, unit, complete, counts, failures):
    return {"schema": SCHEMA, "check": check, "unit": unit, "complete": complete,
            "counts": counts, "failures": failures}


# ---------------------------------------------------------------------------
# sim


def sim_range(binary, start, count, jobs):
    """Run [start, start + count) in `jobs` processes. Returns (complete, seeds, steps, failures, log)."""
    ranges = [r for r in split(start, count, jobs) if r["count"]]
    procs = [
        subprocess.Popen([binary, "--seeds", str(r["count"]), "--from", str(r["from"])],  # noqa: S603
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace")
        for r in ranges
    ]
    complete, seeds, steps, failures, log = True, 0, 0, [], []
    for proc in procs:
        text, _ = proc.communicate()
        log.append(text)
        total = None
        for line in text.splitlines():
            if match := SIM_FAILED.match(line.strip()):
                failures.append({"seed": int(match["seed"]), "what": F.one_line(match["what"], 500)})
            elif match := SIM_TOTAL.match(line.strip()):
                total = match
        # 0: every seed held; 1: a seed failed and the summary says so. Anything else, or no
        # summary, means the simulator itself broke.
        if total is None or proc.returncode not in (0, 1):
            complete = False
            continue
        seeds += int(total["seeds"])
        steps += int(total["steps"])
    return complete, seeds, steps, failures, "".join(log)


def sim_replay(binary, seeds, timeout=600):
    """Run each seed alone. Returns (seed, what) for those that still fail, and whether all ran."""
    failing, complete = [], True
    for seed in seeds:
        code, text = run([binary, "--seed", str(seed)], timeout)
        if code == 0:
            continue
        match = next((m for m in map(SIM_ONE_FAILED.match, text.splitlines()) if m), None)
        if code == 1 and match:
            failing.append({"seed": seed, "what": F.one_line(match["what"], 500), "replayed": True})
        else:
            complete = False
    return failing, complete


def cmd_sim(opts):
    known = load_known(opts.known)
    failures, complete = [], True
    replayed = 0
    if opts.replay and "sim" in known:
        seeds = [i["seed"] for i in known["sim"]["items"]][:MAX_SEEDS]
        failing, complete = sim_replay(opts.binary, seeds)
        replayed = len(seeds)
        failures += failing
        print(f"replayed {plural(len(seeds), 'seed')} of the open issue: {len(failing)} still fail")
    done, seeds, steps, found, log = sim_range(opts.binary, opts.seed_from, opts.count, opts.jobs)
    print(log, end="")
    complete = complete and done and seeds == opts.count
    already = {f["seed"] for f in failures}
    failures += [f for f in found if f["seed"] not in already]
    counts = {"seeds": seeds, "steps": steps, "from": opts.seed_from, "to": opts.seed_from + opts.count - 1,
              "replayed": replayed}
    items = sorted(failures, key=lambda f: f["seed"])
    data = result("sim", f"shard {opts.shard}", complete, counts,
                  [{"key": "sim", "items": items, "total": len(items)}] if items else [])
    write_json(opts.out, data)
    print(f"shard {opts.shard}: {plural(seeds, 'seed')} ({opts.seed_from:,} to {opts.seed_from + opts.count - 1:,}), "
          f"{plural(steps, 'step')}, {len(items)} failed" + ("" if complete else "; the simulator did not finish"))
    return 1 if items or not complete else 0


# ---------------------------------------------------------------------------
# crash


def crash_command(binary, mode, work, driver, seed, cycles, lazyfs, server):
    """The deras-crash command of one run."""
    target = "server" if mode.startswith("server-") else "run"
    command = [binary, target, "--work", str(work), "--driver", driver, "--seed", str(seed), "--cycles", str(cycles)]
    if mode.endswith("power-loss"):
        command += ["--lazyfs", lazyfs]
    elif target == "server":
        command += ["--server", server]
    return command


def crash_run(command, mode, seed, cycles, timeout):
    """One deras-crash run. Returns (complete, passed cycles, failure item or None, log)."""
    code, text = run(command, timeout)
    lines = text.splitlines()
    if code == 0:
        passed = next((m for m in map(CRASH_PASSED.match, lines) if m), None)
        return passed is not None, int(passed["cycles"]) if passed else 0, None, text
    cycle = next((m for m in map(collect.CRASH_CYCLE.match, lines) if m), None)
    messages = [m["message"] for m in map(collect.CRASH_LINE.match, lines) if m]
    if code != 1 or cycle is None or cycle["kind"] != "failed" or not messages:
        # 2 is a run that could not go on; anything else, the tool itself broke.
        return False, 0, None, text
    found = CRASH_SEED.search(text)
    item = {"seed": int(found["seed"]) if found else seed, "cycles": int(found["cycles"]) if found else cycles,
            "mode": mode, "what": F.one_line(messages[-1], 500)}
    return True, int(cycle["cycle"]), item, text


def cmd_crash(opts):
    known = load_known(opts.known)
    key = f"crash/{opts.cell}"
    driver = opts.cell.split("-", 1)[1]
    work = Path(opts.work)
    failures, complete, cycles, replayed = [], True, 0, 0
    runs = []
    # The runs of the open issue first. A crash depends on timing as well as the seed, so a
    # replay that passes proves less than a simulation seed does; tonight's new runs follow.
    for item in (known.get(key) or {}).get("items", [])[:MAX_CRASH_ITEMS]:
        runs.append((item["mode"], item["seed"], item["cycles"], True))
    runs.append(("kill", opts.seed, opts.kill_cycles, False))
    runs.append(("power-loss", opts.seed, opts.power_loss_cycles, False))
    # A node reads all its records back after every crash, so several shorter runs cover more
    # than a long one in the same time.
    for i in range(opts.server_runs):
        runs.append(("server-kill", opts.seed + i, opts.server_kill_cycles, False))
        runs.append(("server-power-loss", opts.seed + i, opts.server_power_loss_cycles, False))
    for index, (mode, seed, count, replay) in enumerate(runs):
        command = crash_command(opts.binary, mode, work / f"{index}-{mode}", driver, seed, count, opts.lazyfs,
                                opts.server)
        done, passed, item, log = crash_run(command, mode, seed, count, opts.timeout)
        print(log, end="")
        complete = complete and done
        cycles += passed
        replayed += 1 if replay else 0
        if item:
            failures.append(dict(item, replayed=True) if replay else item)
    counts = {"cycles": cycles, "replayed": replayed}
    data = result("crash", opts.cell, complete, counts,
                  [{"key": key, "items": failures[:MAX_CRASH_ITEMS], "total": len(failures)}] if failures else [])
    write_json(opts.out, data)
    print(f"{opts.cell}: {plural(cycles, 'cycle')}, {len(failures)} failed"
          + ("" if complete else "; a run did not finish"))
    return 1 if failures or not complete else 0


# ---------------------------------------------------------------------------
# fuzz


def fuzz_failure(target, text, name):
    """What a crash log says: (kind, location, message), from one run of one input."""
    lines = collect.strip(text).splitlines()
    kind = None
    for raw in lines:
        if "ERROR: libFuzzer: timeout" in raw:
            kind = "timeout"
        elif "ERROR: libFuzzer: out-of-memory" in raw:
            kind = "out of memory"
        elif "ERROR: libFuzzer:" in raw or "ERROR: AddressSanitizer" in raw or "panicked at" in raw:
            kind = kind or "crash"
    location, message = None, None
    for i, raw in enumerate(lines):
        if match := collect.FUZZ_PANIC.search(raw):
            path = match["path"]
            if not path.startswith(("fuzz/", "crates/", "/")):
                path = "fuzz/" + path
            location = f"{collect.relative(path) or path}:{match['line']}"
            message = lines[i + 1].strip() if i + 1 < len(lines) else None
            break
    if kind and not message:
        message = next((r.split("ERROR: ", 1)[1].strip() for r in lines if "ERROR: " in r), "crashed")
    if not kind:
        kind = name.split("-", 1)[0] if name else "crash"
    return kind, location, F.one_line(message, 500)


def fuzz_key(target, location, message):
    """One key per distinct bug: the place and the message with its numbers taken out, so a
    line that moves or a different value in the message does not open a second issue."""
    place = (location or "").rsplit(":", 1)[0]
    raw = "\n".join([target, place, DIGITS.sub("#", message or "")])
    return f"fuzz/{target}/{hashlib.sha256(raw.encode()).hexdigest()[:12]}"


class Fuzzer:
    """Runs single inputs against one fuzz target."""

    def __init__(self, target, toolchain, triple, cwd):
        self.target, self.toolchain, self.triple, self.cwd = target, toolchain, triple, cwd

    def command(self, *args):
        return ["cargo", f"+{self.toolchain}", "fuzz", *args[:1], "--target", self.triple, self.target, *args[1:]]

    def replay(self, path, timeout=300):
        """Run one input once. Returns None if it passes, else (kind, location, message)."""
        code, text = run(self.command("run", str(path), "--", "-runs=1", "-timeout=10"), timeout, cwd=self.cwd)
        if code == 0:
            return None
        return fuzz_failure(self.target, text, path.name)


def crash_files(directory):
    directory = Path(directory)
    if not directory.is_dir():
        return []
    files = [p for p in directory.iterdir() if p.is_file() and re.match(r"(crash|oom|timeout|leak|slow-unit)-", p.name)]
    return sorted(files, key=lambda p: (p.stat().st_size, p.name))


def fuzz_progress(text):
    """How many inputs libFuzzer ran: the largest count it reported."""
    runs = 0
    for line in collect.strip(text).splitlines():
        if match := FUZZ_DONE.match(line) or FUZZ_PROGRESS.match(line):
            runs = max(runs, int(match["runs"]))
    return runs


def item_for(path, kind, location, message):
    data = path.read_bytes()
    item = {"name": path.name, "what": message or kind, "location": location, "kind": kind, "size": len(data)}
    if len(data) <= MAX_INPUT_BYTES:
        item["input"] = b64(data)
    return item


def cmd_fuzz(opts):
    target = opts.target
    if not TARGET.match(target):
        raise SystemExit(f"not a fuzz target name: {target!r}")
    fuzzer = Fuzzer(target, opts.toolchain, opts.triple, opts.cwd)
    known = load_known(opts.known)
    failures = {}

    def add(key, item):
        entry = failures.setdefault(key, {"key": key, "items": [], "total": 0})
        entry["total"] += 1
        if len(entry["items"]) < MAX_INPUTS:
            entry["items"].append(item)

    # 1. The inputs of open issues, first: an issue closes only when its input passes.
    replayed = 0
    with tempfile.TemporaryDirectory() as scratch:
        for key, state in known.items():
            if not key.startswith(f"fuzz/{target}/"):
                continue
            for item in state["items"][:MAX_INPUTS]:
                data = unb64(item.get("input") or "")
                if data is None:
                    continue
                path = Path(scratch) / item["name"]
                path.write_bytes(data)
                replayed += 1
                failed = fuzzer.replay(path)
                if failed:
                    kind, location, message = failed
                    add(key, {**item_for(path, kind, location, message), "replayed": True})

    # 2. The long run. Fork mode uses every core; crashes, time-outs and running out of
    # memory are written to the artifacts directory and the run goes on, so one shallow
    # bug cannot hide the rest of the night.
    corpus = Path(opts.corpus)
    corpus.mkdir(parents=True, exist_ok=True)
    seeds = Path(opts.cwd) / "fuzz" / "corpus" / target
    before = sum(1 for p in corpus.iterdir() if p.is_file())
    args = [f"-max_total_time={opts.seconds}", f"-fork={opts.jobs}", "-ignore_crashes=1", "-ignore_timeouts=1",
            "-ignore_ooms=1", "-timeout=10", "-print_final_stats=1"]
    command = ["cargo", f"+{opts.toolchain}", "fuzz", "run", "--target", opts.triple, target, str(corpus)]
    if seeds.is_dir():
        command.append(str(seeds))
    log = Path(opts.log)
    log.parent.mkdir(parents=True, exist_ok=True)
    with log.open("w", encoding="utf-8", errors="replace") as out:
        proc = subprocess.Popen([*command, "--", *args], cwd=opts.cwd, stdout=subprocess.PIPE,  # noqa: S603
                                stderr=subprocess.STDOUT, text=True, errors="replace")
        for line in proc.stdout:
            out.write(line)
            sys.stdout.write(line)
        proc.wait(timeout=opts.seconds + 1800)
    text = log.read_text(encoding="utf-8", errors="replace")
    runs = fuzz_progress(text)
    # The build failing, or libFuzzer stopping without a progress line, is a broken check.
    complete = proc.returncode == 0 and runs > 0

    # 3. Keep the corpus small: only inputs that add coverage go on to the next night.
    if complete:
        code, text = run(fuzzer.command("cmin", str(corpus)), 900, cwd=opts.cwd)
        if code != 0:
            print(f"corpus minimization failed (exit code {code}); keeping the corpus as it is")
            print(text[-2000:])

    # 4. Every new crash file, run again to learn where it fails, grouped by bug.
    files = crash_files(Path(opts.cwd) / "fuzz" / "artifacts" / target)
    for path in files[:MAX_REPLAYS]:
        failed = fuzzer.replay(path)
        if failed:
            kind, location, message = failed
        else:
            kind, location, message = path.name.split("-", 1)[0], None, (
                "failed once during fuzzing but not when run again on its own; the target may not be deterministic")
        add(fuzz_key(target, location, message), item_for(path, kind, location, message))
    after = sum(1 for p in corpus.iterdir() if p.is_file())
    counts = {"inputs": runs, "seconds": opts.seconds, "jobs": opts.jobs, "corpus_before": before,
              "corpus_after": after, "crash_files": len(files), "replayed": replayed}
    data = result(f"fuzz/{target}", target, complete, counts, sorted(failures.values(), key=lambda f: f["key"]))
    write_json(opts.out, data)
    print(f"{target}: {plural(runs, 'input')} in {opts.seconds} s on {plural(opts.jobs, 'core')}, corpus "
          f"{before:,} -> {after:,}, {plural(len(failures), 'distinct failure')}"
          + ("" if complete else "; the fuzzer did not finish"))
    return 1 if failures or not complete else 0


# ---------------------------------------------------------------------------
# mutants


def crate_of(path):
    match = re.match(r"^crates/(?P<crate>[a-z0-9-]+)/", path or "")
    return match["crate"] if match else None


def cmd_mutants_result(opts):
    directory = Path(opts.input)
    try:
        outcomes = json.loads((directory / "outcomes.json").read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        outcomes = None
    counts = {k: (outcomes or {}).get(k, 0) for k in ("total_mutants", "caught", "missed", "timeout", "unviable")}
    # cargo-mutants exits 0 (all caught), 2 (some missed) or 3 (some timed out, which counts
    # as caught). 4 means the tests failed before any mutation: main is broken, not untested.
    complete = outcomes is not None and opts.exit_code in (0, 2, 3)
    by_crate = {}
    missed = directory / "missed.txt"
    if missed.is_file():
        for raw in missed.read_text(encoding="utf-8", errors="replace").splitlines():
            match = collect.MISSED_LINE.match(raw.strip())
            crate = crate_of(match["path"]) if match else None
            if crate:
                by_crate.setdefault(crate, []).append({"name": raw.strip()})
    failures = [{"key": f"mutants/{c}", "items": items[:MAX_MUTANTS], "total": len(items)}
                for c, items in sorted(by_crate.items())]
    write_json(opts.out, result("mutants", f"shard {opts.shard}", complete, counts, failures))
    print(f"shard {opts.shard}: {counts['total_mutants']:,} mutants, {counts['caught']:,} caught, "
          f"{counts['missed']:,} missed, {counts['timeout']:,} timed out, {counts['unviable']:,} unviable"
          + ("" if complete else f"; cargo-mutants did not finish (exit code {opts.exit_code})"))
    return 0


# ---------------------------------------------------------------------------
# report


def load_results(directory):
    results = []
    for path in sorted(Path(directory).rglob("*.json")):
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if not isinstance(data, dict) or data.get("schema") != SCHEMA:
            continue
        check = data.get("check")
        if not (isinstance(check, str) and (check in ("sim", "mutants", "crash")
                                            or re.fullmatch(r"fuzz/[a-z0-9_-]{1,64}", check))):
            continue
        failures = []
        for f in data.get("failures") or []:
            key = f.get("key") if isinstance(f, dict) else None
            if isinstance(key, str) and KEY.match(key) and family(key) == check:
                items = [i for i in (valid_item(key, x) for x in f.get("items") or []) if i]
                total = f.get("total") if isinstance(f.get("total"), int) else len(items)
                failures.append({"key": key, "items": items, "total": max(total, len(items))})
        counts = data.get("counts") if isinstance(data.get("counts"), dict) else {}
        counts = {k: v for k, v in counts.items() if isinstance(k, str) and isinstance(v, int) and not isinstance(v, bool)}
        results.append({"check": check, "unit": F.one_line(data.get("unit"), 100) or "", "complete": data.get("complete") is True,
                        "counts": counts, "failures": failures})
    return results


def merge_failures(results):
    merged = {}
    for res in results:
        for f in res["failures"]:
            entry = merged.setdefault(f["key"], {"key": f["key"], "items": [], "total": 0})
            seen = {json.dumps(i, sort_keys=True) for i in entry["items"]}
            entry["items"] += [i for i in f["items"] if json.dumps(i, sort_keys=True) not in seen]
            entry["total"] += f["total"]
    for entry in merged.values():
        if entry["key"] == "sim":
            entry["items"] = sorted(entry["items"], key=lambda i: i["seed"])[:MAX_SEEDS]
        entry["total"] = max(entry["total"], len(entry["items"]))
    return merged


def planned_families(plan):
    # The plan itself is a step that can break; without it nothing else ran.
    fams = {"plan": 1}
    if plan.get("sim"):
        fams["sim"] = len(plan["sim"])
    for target in plan.get("fuzz") or []:
        fams[f"fuzz/{target}"] = 1
    if plan.get("mutants"):
        fams["mutants"] = len(plan["mutants"])
    if plan.get("crash"):
        fams["crash"] = len(plan["crash"])
    return fams


def completeness(plan, results):
    """For each check planned tonight: did every unit of it finish?"""
    done = {"plan": 1} if plan.get("schema") == SCHEMA else {}
    for res in results:
        if res["complete"]:
            done[res["check"]] = done.get(res["check"], 0) + 1
    return {fam: done.get(fam, 0) >= units for fam, units in planned_families(plan).items()}


FAMILY_NAMES = {"sim": "simulation", "mutants": "mutation testing", "crash": "crash tests", "plan": "planning step"}


def family_name(fam):
    if fam.startswith("fuzz/"):
        return f"fuzzing of {fam.removeprefix('fuzz/')}"
    return FAMILY_NAMES.get(fam, fam)


LABELS = {"sim": "area/simulation", "fuzz": "area/fuzz", "mutants": "area/testing", "crash": "area/storage"}


def labels_for(key):
    if key.startswith("broken/"):
        return ["area/ci", "kind/maintenance"]
    return ["bug", LABELS[family(key).split("/", 1)[0]]]


def title_for(key, items):
    if key == "sim":
        return "Nightly simulation: seeds break an invariant"
    if key.startswith("fuzz/"):
        target = key.split("/")[1]
        item = items[0] if items else {}
        location = (item.get("location") or "").rsplit(":", 1)[0]
        kind = item.get("kind") or "crash"
        what = {"timeout": "hits the time limit", "out of memory": "runs out of memory", "oom": "runs out of memory",
                "leak": "leaks memory", "slow-unit": "runs slowly"}.get(kind, "panics" if location else "crashes")
        return f"Nightly fuzzing: {target} {what}" + (f" in {location}" if location else "")
    if key.startswith("mutants/"):
        return f"Nightly mutation testing: mutants in {key.removeprefix('mutants/')} survive the tests"
    if key.startswith("crash/"):
        fs, driver = key.removeprefix("crash/").split("-", 1)
        return f"Nightly crash tests: acknowledged data lost on {fs} with the {driver} driver"
    return f"Nightly {family_name(family(key))} did not finish"


def body_for(key, entry, history, run_url):
    items = entry["items"]
    nights = history["nights"]
    guide = f"[Nightly runs]({run_url.split('/actions/')[0]}/blob/main/CONTRIBUTING.md#nightly-runs)"
    lines = []
    seen = f"First seen on {history['first_seen']}"
    if history.get("first_run"):
        seen += f" ([run]({history['first_run']}))"
    if nights > 1:
        seen += f", last seen on {history['last_seen']} ([run]({run_url})), {plural(nights, 'night')} in a row."
    else:
        seen += "."
    if key == "sim":
        shown = items[:MAX_SEEDS]
        lines += [
            f"The nightly simulation found {plural(entry['total'], 'seed')} that break an invariant. {seen}",
            "",
            "Replay the first one:",
            "",
            "```sh",
            f"cargo xtask sim --seed {shown[0]['seed']}" if shown else "cargo xtask sim --seed SEED",
            "```",
            "",
            "| Seed | What broke |",
            "| ---: | --- |",
            *[f"| {i['seed']} | `{cell(i.get('what'))}` |" for i in shown],
            "",
            "**To fix it:** replay the seed, find the cause, and fix it together with a regression test that runs "
            f"this seed in `crates/deras-sim/tests/` ({guide}). This issue closes itself on the first night every "
            "seed above passes.",
        ]
    elif key.startswith("fuzz/"):
        target = key.split("/")[1]
        first = items[0] if items else {}
        lines += [f"Nightly fuzzing of `{target}` found an input that fails. {seen}", ""]
        if first.get("location"):
            lines += [f"It fails at `{first['location']}`:", ""]
        lines += [fenced(first.get("what") or "crashed", 1500), ""]
        if first.get("input"):
            name = first["name"]
            lines += [
                "Reproduce it with the input itself:",
                "",
                "```sh",
                f"mkdir -p fuzz/artifacts/{target}",
                f"echo '{first['input']}' | base64 -d > fuzz/artifacts/{target}/{name}",
                f"cargo +nightly fuzz run {target} fuzz/artifacts/{target}/{name}",
                "```",
            ]
        else:
            lines += [f"The input ({plural(first.get('size', 0), 'byte')}) is too large for this issue; it is in "
                      f"the `nightly-fuzz-{target}` artifact of the [run]({run_url}), kept for 30 days."]
        if entry["total"] > 1:
            lines += ["", f"{plural(entry['total'], 'input')} failed the same way tonight; the smallest "
                      f"{len(items)} are kept and run again every night."]
        lines += [
            "",
            f"**To fix it:** fix the bug, add a unit test with this input, and add the input to `fuzz/corpus/{target}/` "
            f"({guide}). This issue closes itself on the first night the kept inputs pass.",
        ]
    elif key.startswith("mutants/"):
        crate = key.removeprefix("mutants/")
        lines += [
            f"The weekly full mutation run found {plural(entry['total'], 'mutant')} in `{crate}` that no test "
            f"catches: the code can change this way and every test still passes. {seen}",
            "",
        ]
        for item in items[:MAX_MUTANTS]:
            match = collect.MISSED_LINE.match(item["name"])
            what = match["what"] if match else item["name"]
            regex = collect.REGEX_SPECIAL.sub(r"\\\1", what)
            lines.append(f"- `{cell(item['name'], 400)}`  \n  `cargo mutants --file {collect.shell_quote(match['path']) if match else '?'} "
                         f"--re {collect.shell_quote(regex)}`".replace("|", "\\|"))
        if entry["total"] > len(items):
            lines.append(f"- and {plural(entry['total'] - len(items), 'more')}; see the run.")
        lines += [
            "",
            "**To fix it:** add or sharpen a test that fails under each mutant. If one truly cannot be caught, add it "
            "to `exclude_re` in `.cargo/mutants.toml` with a comment saying why. This issue closes itself after the "
            "first weekly run in which every mutant of the crate is caught.",
        ]
    elif key.startswith("crash/"):
        pair = key.removeprefix("crash/")
        fs, driver = pair.split("-", 1)
        shown = items[:MAX_CRASH_ITEMS]
        first = shown[0] if shown else {"seed": 0, "cycles": 1, "mode": "kill"}
        lazyfs = first["mode"].endswith("power-loss")
        command = " ".join(crash_command("target/release/deras-crash", first["mode"], "/mnt/crash/replay", driver,
                                         first["seed"], first["cycles"], "lazyfs/lazyfs/build/lazyfs",
                                         "target/release/deras-server"))
        lines += [
            f"The nightly crash tests lost or corrupted acknowledged data after a crash on {fs} with the "
            f"{driver} driver. {seen}",
            "",
            "Run the same cycles again on a Linux machine, in an empty directory on that file system"
            + (" (`.github/scripts/crash-setup.sh` builds LazyFS at the commit CI uses)" if lazyfs else "") + ":",
            "",
            "```sh",
            "cargo build --release -p deras-crash -p deras-server",
            command,
            "```",
            "",
            "| Mode | Seed | Cycles | What failed |",
            "| --- | ---: | ---: | --- |",
            *[f"| {i['mode']} | {i['seed']} | {i['cycles']} | `{cell(i.get('what'))}` |" for i in shown],
            "",
            "A crash depends on timing as well as on the seed, so a replay may need a few tries. The log and the "
            f"acknowledgements of the failing run are in the `nightly-crash-{pair}` artifact of the [run]({run_url}), "
            "kept for 30 days.",
            "",
            "**To fix it:** the bug is in what the storage code writes or syncs before it acknowledges a batch, or in "
            f"how it recovers ({guide}); never loosen the check. This issue closes itself on the first night these "
            "runs and tonight's new ones pass.",
        ]
    else:
        fam = family(key)
        lines += [
            f"The nightly {family_name(fam)} did not run to the end, so it could not say whether anything is wrong. {seen}",
            "",
            *[f"- {cell(i.get('what'), 300)}" for i in items],
            "",
            f"**To fix it:** open the [run]({run_url}) and read the failing job's log. A tool or toolchain change is "
            "the usual cause. This issue closes itself on the first night the check finishes.",
        ]
    state = {"key": key, "items": items, "first_seen": history["first_seen"], "first_run": history.get("first_run"),
             "nights": nights}
    # The state must not end the comment early: escape '>' inside JSON strings.
    encoded = json.dumps(state, sort_keys=True, separators=(",", ":")).replace(">", "\\u003e").replace("<", "\\u003c")
    body = "\n".join(lines)
    if len(body) > MAX_BODY - len(encoded) - 40:
        body = body[: MAX_BODY - len(encoded) - 80].rstrip() + "\n\n(cut to fit; the run has the rest)"
    return f"{body}\n\n<!-- deras-nightly {encoded} -->\n"


def report_actions(plan, results, needs, known, date, run_url):
    """What to do with issues tonight: a list of (action, key, details)."""
    complete = completeness(plan, results)
    failures = merge_failures(results)
    # A check that did not finish gets a failure of its own, keyed by the check.
    for fam, ok in complete.items():
        if ok:
            continue
        units = {r["unit"] for r in results if r["check"] == fam and r["complete"]}
        jobs = ", ".join(f"{name}: {data.get('result')}" for name, data in sorted(needs.items())
                         if isinstance(data, dict) and data.get("result") not in (None, "success", "skipped"))
        what = f"{family_name(fam).capitalize()} finished {len(units)} of {planned_families(plan)[fam]} parts"
        failures[broken_key(fam)] = {"key": broken_key(fam), "total": 1,
                                     "items": [{"what": what + (f" (jobs: {jobs})" if jobs else "") + "."}]}
    actions = []
    for key, entry in sorted(failures.items()):
        old = known.get(key)
        history = {"first_seen": old["first_seen"] if old and old["first_seen"] else date,
                   "first_run": old["first_run"] if old and old["first_seen"] else run_url,
                   "nights": (old["nights"] + 1) if old else 1, "last_seen": date}
        if key.startswith("fuzz/") and old:
            # Keep inputs from earlier nights that were not run again tonight (none, normally).
            names = {i["name"] for i in entry["items"]}
            entry["items"] += [i for i in old["items"] if i["name"] not in names][: max(0, MAX_INPUTS - len(entry["items"]))]
        actions.append(("update" if old else "open", key, {
            "number": old["number"] if old else None, "title": title_for(key, entry["items"]),
            "body": body_for(key, entry, history, run_url), "labels": labels_for(key)}))
    for key, old in sorted(known.items()):
        if key in failures:
            continue
        fam = family(key)
        if complete.get(fam):
            if key.startswith("broken/"):
                why = f"The nightly {family_name(fam)} finished again ([run]({run_url}))."
            elif key == "sim":
                why = f"Every seed of this issue passes again, and so do tonight's seeds ([run]({run_url}))."
            elif key.startswith("fuzz/"):
                why = f"The kept inputs no longer fail, and tonight's fuzzing found nothing like them ([run]({run_url}))."
            elif key.startswith("crash/"):
                why = f"The runs of this issue pass again, and so do tonight's crash runs ([run]({run_url}))."
            else:
                why = f"The weekly mutation run caught every mutant of this crate ([run]({run_url}))."
            actions.append(("close", key, {"number": old["number"], "comment": f"{why} Closing."}))
        else:
            actions.append(("keep", key, {"number": old["number"], "why": f"{family_name(fam)} did not run to the end tonight"
                                          if fam in complete else f"{family_name(fam)} did not run tonight"}))
    return actions, complete, failures


def summary(plan, results, complete, actions, run_url):
    """The job summary: what ran, how much, and what happened to issues."""
    rows = []
    sim = [r for r in results if r["check"] == "sim"]
    if plan.get("sim"):
        seeds = sum(r["counts"].get("seeds", 0) for r in sim)
        steps = sum(r["counts"].get("steps", 0) for r in sim)
        first = plan["sim"][0]["from"]
        last = plan["sim"][-1]["from"] + plan["sim"][-1]["count"] - 1
        rows.append(("Simulation", f"{seeds:,} seeds ({first:,} to {last:,}), {steps:,} steps", complete.get("sim")))
    for target in plan.get("fuzz") or []:
        res = next((r for r in results if r["check"] == f"fuzz/{target}"), None)
        c = res["counts"] if res else {}
        detail = (f"{c.get('inputs', 0):,} inputs in {duration(c.get('seconds', 0))}, corpus "
                  f"{c.get('corpus_before', 0):,} → {c.get('corpus_after', 0):,}") if res else "no result"
        rows.append((f"Fuzz `{target}`", detail, complete.get(f"fuzz/{target}")))
    if plan.get("mutants"):
        mut = [r for r in results if r["check"] == "mutants"]
        total = {k: sum(r["counts"].get(k, 0) for r in mut) for k in ("total_mutants", "caught", "missed", "timeout", "unviable")}
        rows.append(("Mutation testing", f"{total['total_mutants']:,} mutants: {total['caught']:,} caught, {total['missed']:,} missed, "
                     f"{total['timeout']:,} timed out, {total['unviable']:,} unviable", complete.get("mutants")))
    if plan.get("crash"):
        crash = [r for r in results if r["check"] == "crash"]
        cycles = sum(r["counts"].get("cycles", 0) for r in crash)
        rows.append(("Crash tests", f"{cycles:,} kill and power-loss cycles over {len(crash)} of "
                     f"{len(plan['crash'])} file system and driver pairs", complete.get("crash")))
    lines = ["## Nightly long runs", "", "| Check | Ran | Finished |", "| --- | --- | --- |"]
    lines += [f"| {name} | {detail} | {'yes' if ok else 'no'} |" for name, detail, ok in rows]
    verbs = {"open": "Opened", "update": "Updated", "close": "Closed", "keep": "Left open"}
    issue_lines = []
    for action, key, data in actions:
        number = data.get("number")
        ref = f"#{number}" if number else data.get("title", key)
        extra = f" ({data['why']})" if action == "keep" else ""
        issue_lines.append(f"- {verbs[action]} {ref}: `{key}`{extra}")
    lines += ["", "### Issues", "", *(issue_lines or ["- Nothing failed and no nightly issue was open."]), "",
              f"[This run]({run_url})"]
    return "\n".join(lines) + "\n"


def reconcile(gh, plan, results, needs, run_url, known=None):
    """Open, update, and close issues for tonight's results. With gh None, change nothing."""
    if known is None:
        known = known_failures(gh.open_issues()) if gh else {}
    date = plan.get("date") or today().isoformat()
    actions, complete, failures = report_actions(plan, results, needs, known, date, run_url)
    for action, key, data in actions:
        if action == "open":
            if gh:
                data["number"] = gh.create(data["title"], data["body"], data["labels"])
            print(f"opened {('#' + str(data['number'])) if data['number'] else data['title']} for {key}")
        elif action == "update":
            if gh:
                gh.update(data["number"], title=data["title"], body=data["body"])
            print(f"updated #{data['number']} for {key}")
        elif action == "close":
            if gh:
                gh.comment(data["number"], data["comment"])
                gh.update(data["number"], state="closed", state_reason="completed")
            print(f"closed #{data['number']} ({key})")
        else:
            print(f"left #{data['number']} open ({key}): {data['why']}")
    return actions, complete, failures


def cmd_report(opts):
    try:
        plan = json.loads(Path(opts.plan).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        plan = {}  # the plan job failed: report that, and nothing else
    results = load_results(opts.results)
    needs = json.loads(opts.needs or "{}")
    gh = None if opts.dry_run else github_from_env()
    if not (gh or opts.dry_run):
        raise SystemExit("set GH_TOKEN and GITHUB_REPOSITORY, or pass --dry-run")
    known = {k: dict(v, number=v.get("number")) for k, v in load_known(opts.known, full=True).items()} \
        if opts.dry_run else None
    actions, complete, failures = reconcile(gh, plan, results, needs, opts.run_url, known)
    text = summary(plan, results, complete, actions, opts.run_url)
    if opts.summary:
        with open(opts.summary, "a", encoding="utf-8") as out:
            out.write(text)
    else:
        print(text)
    # The report job fails when tonight found something, so the run shows red in the
    # Actions list; the issues say what.
    return 1 if failures else 0


# ---------------------------------------------------------------------------


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("plan")
    p.add_argument("--seeds", type=int, default=4_000_000)
    p.add_argument("--from", dest="seed_from", type=int)
    p.add_argument("--sim-shards", type=int, default=4)
    p.add_argument("--fuzz-manifest", default=str(ROOT / "fuzz" / "Cargo.toml"))
    p.add_argument("--fuzz-seconds", type=int, default=1800)
    p.add_argument("--mutants", choices=("auto", "always", "never"), default="auto")
    p.add_argument("--mutants-weekday", type=int, default=7, help="ISO weekday of the weekly run (7 = Sunday)")
    p.add_argument("--mutant-count", type=int, default=0)
    p.add_argument("--mutants-per-shard", type=int, default=250)
    p.add_argument("--max-mutant-shards", type=int, default=8)
    p.add_argument("--today", type=dt.date.fromisoformat)
    p.add_argument("--out", required=True)
    p.add_argument("--known", required=True)

    p = sub.add_parser("sim")
    p.add_argument("--binary", required=True)
    p.add_argument("--from", dest="seed_from", type=int, required=True)
    p.add_argument("--count", type=int, required=True)
    p.add_argument("--shard", type=int, default=1)
    p.add_argument("--jobs", type=int, default=os.cpu_count() or 1)
    p.add_argument("--known")
    p.add_argument("--replay", action="store_true", help="replay the seeds of the open issue first")
    p.add_argument("--out", required=True)

    p = sub.add_parser("fuzz")
    p.add_argument("--target", required=True)
    p.add_argument("--seconds", type=int, default=1800)
    p.add_argument("--jobs", type=int, default=os.cpu_count() or 1)
    p.add_argument("--corpus", required=True)
    p.add_argument("--known")
    p.add_argument("--toolchain", default=os.environ.get("NIGHTLY", "nightly"))
    p.add_argument("--triple", default="x86_64-unknown-linux-gnu")
    p.add_argument("--cwd", default=str(ROOT))
    p.add_argument("--log", required=True)
    p.add_argument("--out", required=True)

    p = sub.add_parser("mutants-result")
    p.add_argument("--input", required=True)
    p.add_argument("--exit-code", type=int, required=True)
    p.add_argument("--shard", type=int, default=1)
    p.add_argument("--out", required=True)

    p = sub.add_parser("crash")
    p.add_argument("--binary", required=True)
    p.add_argument("--cell", required=True, choices=CRASH_CELLS)
    p.add_argument("--seed", type=int, required=True)
    p.add_argument("--work", required=True, help="an empty directory on the cell's file system")
    p.add_argument("--lazyfs", required=True, help="the LazyFS binary, for the power-loss runs")
    p.add_argument("--server", required=True, help="the deras-server binary, for the kill runs of a node")
    p.add_argument("--kill-cycles", type=int, default=5000)
    p.add_argument("--power-loss-cycles", type=int, default=2000)
    p.add_argument("--server-runs", type=int, default=5, help="runs of each kind that crash a whole node")
    p.add_argument("--server-kill-cycles", type=int, default=400)
    p.add_argument("--server-power-loss-cycles", type=int, default=200)
    p.add_argument("--timeout", type=int, default=3600, help="seconds each run may take")
    p.add_argument("--known")
    p.add_argument("--out", required=True)

    p = sub.add_parser("report")
    p.add_argument("--plan", required=True)
    p.add_argument("--results", required=True)
    p.add_argument("--needs", default=os.environ.get("NEEDS"))
    p.add_argument("--run-url", default=os.environ.get("RUN_URL", ""))
    p.add_argument("--summary", default=os.environ.get("GITHUB_STEP_SUMMARY"))
    p.add_argument("--dry-run", action="store_true", help="change no issue; print what would change")
    p.add_argument("--known", help="with --dry-run: the known failures the plan wrote")

    opts = parser.parse_args(argv)
    handler = {"plan": cmd_plan, "sim": cmd_sim, "fuzz": cmd_fuzz, "crash": cmd_crash,
               "mutants-result": cmd_mutants_result, "report": cmd_report}[opts.command]
    return handler(opts)


if __name__ == "__main__":
    sys.exit(main())
