# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

"""Tests of the nightly long runs script (.github/scripts/nightly.py).

Run with `python3 -m unittest discover -s .github/scripts/tests`.
"""

import contextlib
import io
import json
import os
import re
import stat
import sys
import tempfile
import textwrap
import unittest
import unittest.mock
from pathlib import Path

HERE = Path(__file__).resolve().parent
FIXTURES = HERE / "fixtures"
ROOT = HERE.parents[2]
sys.path.insert(0, str(HERE.parent))

import nightly as N

RUN = "https://github.com/aprian1337/deras/actions/runs/{}"


def quiet(function, *args, **kwargs):
    with contextlib.redirect_stdout(io.StringIO()):
        return function(*args, **kwargs)


class FakeGitHub:
    """The REST calls the report makes, kept in memory."""

    def __init__(self):
        self.issues = {}
        self.comments = []
        self.next = 100

    def open_issues(self):
        return [i for i in self.issues.values() if i["state"] == "open"]

    def create(self, title, body, labels):
        self.next += 1
        self.issues[self.next] = {"number": self.next, "title": title, "body": body, "labels": labels,
                                  "state": "open", "user": {"login": N.BOT}}
        return self.next

    def update(self, number, **fields):
        self.issues[number].update(fields)

    def comment(self, number, body):
        self.comments.append((number, body))


def plan(sim=2, fuzz=("decode",), mutants=0, date="2026-12-16"):
    return {"schema": 1, "date": date,
            "sim": [{"shard": i + 1, "from": i * 100, "count": 100} for i in range(sim)],
            "fuzz": list(fuzz), "fuzz_seconds": 60, "mutants": list(range(1, mutants + 1))}


def sim_result(shard, seeds=(), complete=True):
    failures = [{"key": "sim", "total": len(seeds),
                 "items": [{"seed": s, "what": f"at 1s: n1 believes n2 counted {s}"} for s in seeds]}] if seeds else []
    return {"schema": 1, "check": "sim", "unit": f"shard {shard}", "complete": complete,
            "counts": {"seeds": 100, "steps": 1000}, "failures": failures}


def fuzz_result(target="decode", failures=(), complete=True):
    return {"schema": 1, "check": f"fuzz/{target}", "unit": target, "complete": complete,
            "counts": {"inputs": 5000, "seconds": 60, "corpus_before": 3, "corpus_after": 9},
            "failures": list(failures)}


def crash(target="decode", line=21, size=3):
    item = {"name": f"crash-{'a' * 39}{size}", "what": f"planted crash for {size} bytes",
            "location": f"fuzz/fuzz_targets/{target}.rs:{line}", "kind": "crash", "size": size,
            "input": "q81p"}
    return {"key": N.fuzz_key(target, item["location"], item["what"]), "total": 1, "items": [item]}


def night(gh, the_plan, results, run=1, needs=None):
    """One report run against the fake; returns the actions taken."""
    actions, _, _ = quiet(N.reconcile, gh, the_plan, N_results(results), needs or {}, RUN.format(run))
    return actions


def N_results(results):
    with tempfile.TemporaryDirectory() as directory:
        for i, res in enumerate(results):
            (Path(directory) / f"r{i}.json").write_text(json.dumps(res))
        return N.load_results(directory)


class Plan(unittest.TestCase):
    def planned(self, *argv):
        with tempfile.TemporaryDirectory() as directory:
            out, known = Path(directory) / "plan.json", Path(directory) / "known.json"
            env = {k: v for k, v in os.environ.items() if k not in ("GH_TOKEN", "GITHUB_TOKEN", "GITHUB_OUTPUT")}
            with unittest.mock.patch.dict(os.environ, env, clear=True):
                self.assertEqual(quiet(N.main, ["plan", "--out", str(out), "--known", str(known), *argv]), 0)
            return json.loads(out.read_text())

    def test_each_night_gets_its_own_seed_range_split_evenly(self):
        monday = self.planned("--today", "2026-12-14", "--seeds", "1000003", "--sim-shards", "4")
        tuesday = self.planned("--today", "2026-12-15", "--seeds", "1000003", "--sim-shards", "4")
        self.assertEqual(sum(s["count"] for s in monday["sim"]), 1000003)
        self.assertEqual([s["count"] for s in monday["sim"]], [250001, 250001, 250001, 250000])
        for a, b in zip(monday["sim"], monday["sim"][1:]):
            self.assertEqual(a["from"] + a["count"], b["from"])
        first, last = monday["sim"][-1], tuesday["sim"][0]
        self.assertEqual(first["from"] + first["count"], last["from"])

    def test_a_given_start_wins(self):
        self.assertEqual(self.planned("--from", "42", "--seeds", "10", "--sim-shards", "1")["sim"],
                         [{"shard": 1, "from": 42, "count": 10}])

    def test_fuzz_targets_come_from_the_manifest(self):
        manifest = ROOT / "fuzz" / "Cargo.toml"
        names = re.findall(r'^name = "([a-z0-9_-]+)"$', manifest.read_text(), re.MULTILINE)
        self.assertEqual(self.planned()["fuzz"], sorted(n for n in names if n != "deras-fuzz"))

    def test_mutants_run_weekly_unless_asked(self):
        sunday, monday = "2026-12-20", "2026-12-21"
        self.assertEqual(self.planned("--today", sunday, "--mutant-count", "1000")["mutants"], [1, 2, 3, 4])
        self.assertEqual(self.planned("--today", monday, "--mutant-count", "1000")["mutants"], [])
        self.assertEqual(self.planned("--today", monday, "--mutants", "always", "--mutant-count", "10")["mutants"], [1])
        self.assertEqual(self.planned("--today", sunday, "--mutants", "never")["mutants"], [])
        self.assertEqual(self.planned("--today", sunday, "--mutant-count", "99999")["mutants"], list(range(1, 9)))


FAKE_SIM = textwrap.dedent("""\
    #!/usr/bin/env python3
    import sys
    args = dict(zip(sys.argv[1::2], sys.argv[2::2]))
    bad = lambda s: s % 1000 == 7
    if "--seed" in args:
        s = int(args["--seed"])
        print(f"seed {s}: 10 steps, trace 00")
        print(f"FAILED at 1s: planted {s}" if bad(s) else "all invariants held")
        sys.exit(1 if bad(s) else 0)
    start, count = int(args["--from"]), int(args["--seeds"])
    if start < 0 or "BROKEN" in sys.argv[0]:
        sys.exit(101)
    failed = [s for s in range(start, start + count) if bad(s)]
    for s in failed:
        print(f"seed {s} FAILED at 1s: planted {s}")
    print(f"{count} seeds, {count * 10} steps, {len(failed)} failed")
    sys.exit(1 if failed else 0)
    """)


class Sim(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.dir = Path(self.directory.name)
        self.binary = self.dir / "deras-sim"
        self.binary.write_text(FAKE_SIM)
        self.binary.chmod(self.binary.stat().st_mode | stat.S_IEXEC)

    def tearDown(self):
        self.directory.cleanup()

    def sim(self, *argv, binary=None):
        out = self.dir / "result.json"
        code = quiet(N.main, ["sim", "--binary", str(binary or self.binary), "--out", str(out), *argv])
        return code, json.loads(out.read_text())

    def test_failing_seeds_are_found_across_processes(self):
        code, res = self.sim("--from", "0", "--count", "2500", "--jobs", "3")
        self.assertEqual(code, 1)
        self.assertTrue(res["complete"])
        self.assertEqual(res["counts"]["seeds"], 2500)
        self.assertEqual([i["seed"] for i in res["failures"][0]["items"]], [7, 1007, 2007])

    def test_seeds_of_the_open_issue_are_replayed_first(self):
        known = self.dir / "known.json"
        known.write_text(json.dumps({"failures": [{"key": "sim", "items": [{"seed": 5007}, {"seed": 6000}]}]}))
        code, res = self.sim("--from", "0", "--count", "10", "--known", str(known), "--replay")
        self.assertEqual(code, 1)
        self.assertEqual(res["counts"]["replayed"], 2)
        self.assertEqual([i["seed"] for i in res["failures"][0]["items"]], [7, 5007])

    def test_a_simulator_that_breaks_is_not_a_clean_night(self):
        broken = self.dir / "BROKEN-sim"
        broken.write_text(FAKE_SIM)
        broken.chmod(0o755)
        code, res = self.sim("--from", "0", "--count", "10", binary=broken)
        self.assertEqual(code, 1)
        self.assertFalse(res["complete"])


FAKE_CRASH = textwrap.dedent("""\
    #!/usr/bin/env python3
    import sys
    args = dict(zip(sys.argv[2::2], sys.argv[3::2]))
    seed, cycles = int(args["--seed"]), int(args["--cycles"])
    mode = "power-loss" if "--lazyfs" in args else "kill"
    server = sys.argv[1] == "server"
    if server and mode == "kill" and args.get("--server") != "deras-server":
        sys.exit("a kill run of a node needs its binary")
    print(f"deras-crash: {cycles} {mode} cycles on the polling driver, seed {seed}, in {args['--work']}", file=sys.stderr)
    if seed == 666:
        print("deras-crash: LazyFS did not mount in 30s", file=sys.stderr)
        sys.exit(2)
    if server and seed % 100 == 42 and mode == "kill":
        print(f"deras-crash: cycle 8 failed; seed {seed}, kill point after 3 acknowledgements and 7 µs", file=sys.stderr)
        print(f"  replay: deras-crash server --work <empty dir> --driver polling --seed {seed} --cycles 9", file=sys.stderr)
        print("deras-crash: record 7 of `kept` is lost", file=sys.stderr)
        sys.exit(1)
    if not server and seed % 100 == 13 and mode == "power-loss":
        print(f"deras-crash: cycle 4 failed; seed {seed}, kill point after 3 acknowledgements and 7 µs", file=sys.stderr)
        print(f"  replay: deras-crash run --work <empty dir> --driver polling --seed {seed} --cycles 5 --lazyfs x", file=sys.stderr)
        print("deras-crash: acknowledged batch at offsets 32 to 35 is lost: the log recovered to offset 0", file=sys.stderr)
        sys.exit(1)
    print(f"deras-crash: {cycles} cycles passed: 9 {'records' if server else 'batches'} acknowledged, 9 checked after recovery, "
          "1 kills while opening, 2 torn writes, 2 processes stopped by the file system; log starts at 0", file=sys.stderr)
    """)


class Crash(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.dir = Path(self.directory.name)
        self.binary = self.dir / "deras-crash"
        self.binary.write_text(FAKE_CRASH)
        self.binary.chmod(self.binary.stat().st_mode | stat.S_IEXEC)

    def tearDown(self):
        self.directory.cleanup()

    def crash(self, seed, *argv):
        out = self.dir / "result.json"
        code = quiet(N.main, ["crash", "--binary", str(self.binary), "--cell", "ext4-polling", "--seed", str(seed),
                              "--work", str(self.dir / "work"), "--lazyfs", "lazyfs", "--server", "deras-server",
                              "--kill-cycles", "50", "--power-loss-cycles", "20", "--server-runs", "2",
                              "--server-kill-cycles", "10", "--server-power-loss-cycles", "5",
                              "--out", str(out), *argv])
        return code, json.loads(out.read_text())

    def test_a_clean_night_counts_every_cycle(self):
        code, res = self.crash(1)
        self.assertEqual(code, 0)
        self.assertTrue(res["complete"])
        self.assertEqual(res["counts"]["cycles"], 100)
        self.assertEqual(res["failures"], [])

    def test_lost_data_is_a_failure_with_its_replay(self):
        code, res = self.crash(113)
        self.assertEqual(code, 1)
        self.assertTrue(res["complete"])
        self.assertEqual(res["failures"][0]["key"], "crash/ext4-polling")
        self.assertEqual(res["failures"][0]["items"],
                         [{"seed": 113, "cycles": 5, "mode": "power-loss",
                           "what": "acknowledged batch at offsets 32 to 35 is lost: the log recovered to offset 0"}])

    def test_a_node_that_lost_data_is_a_failure_of_its_own_mode(self):
        # The second of the two runs of a node has the next seed.
        code, res = self.crash(41)
        self.assertEqual(code, 1)
        self.assertEqual(res["failures"][0]["items"],
                         [{"seed": 42, "cycles": 9, "mode": "server-kill", "what": "record 7 of `kept` is lost"}])
        known = self.dir / "known.json"
        known.write_text(json.dumps({"failures": res["failures"]}))
        code, res = self.crash(1, "--known", str(known))
        self.assertEqual(code, 1)
        self.assertEqual(res["counts"]["replayed"], 1)

    def test_the_command_of_every_mode(self):
        command = {mode: " ".join(N.crash_command("deras-crash", mode, "w", "polling", 7, 9, "lazyfs", "deras-server"))
                   for mode in N.CRASH_MODES}
        common = "--work w --driver polling --seed 7 --cycles 9"
        self.assertEqual(command, {
            "kill": f"deras-crash run {common}",
            "power-loss": f"deras-crash run {common} --lazyfs lazyfs",
            "server-kill": f"deras-crash server {common} --server deras-server",
            "server-power-loss": f"deras-crash server {common} --lazyfs lazyfs",
        })

    def test_a_run_that_could_not_go_on_is_not_a_clean_night(self):
        code, res = self.crash(666)
        self.assertEqual(code, 1)
        self.assertFalse(res["complete"])
        self.assertEqual(res["failures"], [])

    def test_the_runs_of_the_open_issue_go_first(self):
        known = self.dir / "known.json"
        known.write_text(json.dumps({"failures": [{"key": "crash/ext4-polling",
                                                    "items": [{"seed": 213, "cycles": 5, "mode": "power-loss"}]}]}))
        code, res = self.crash(1, "--known", str(known))
        self.assertEqual(code, 1)
        self.assertEqual(res["counts"]["replayed"], 1)
        self.assertEqual([i["seed"] for i in res["failures"][0]["items"]], [213])

    def test_a_crash_failure_opens_an_issue_with_the_replay(self):
        gh = FakeGitHub()
        failure = {"key": "crash/xfs-io_uring", "total": 1,
                   "items": [{"seed": 9, "cycles": 31, "mode": "power-loss", "what": "acknowledged batch lost"}]}
        crash_plan = plan() | {"crash": [{"cell": c, "seed": i} for i, c in enumerate(N.CRASH_CELLS)]}
        cells = [{"schema": 1, "check": "crash", "unit": c, "complete": True, "counts": {"cycles": 7},
                  "failures": [failure] if c == "xfs-io_uring" else []} for c in N.CRASH_CELLS]
        night(gh, crash_plan, [sim_result(1), sim_result(2), fuzz_result(), *cells])
        self.assertEqual(len(gh.issues), 1)
        issue = gh.issues[101]
        self.assertEqual(issue["title"], "Nightly crash tests: acknowledged data lost on xfs with the io_uring driver")
        self.assertEqual(issue["labels"], ["bug", "area/storage"])
        self.assertIn("--driver io_uring --seed 9 --cycles 31 --lazyfs", issue["body"])
        # A night where every cell passes closes it; one where a cell did not finish keeps it.
        night(gh, crash_plan, [sim_result(1), sim_result(2), fuzz_result(), *cells[:3]])
        self.assertEqual(gh.issues[101]["state"], "open")
        clean = [c | {"failures": []} for c in cells]
        night(gh, crash_plan, [sim_result(1), sim_result(2), fuzz_result(), *clean])
        self.assertEqual(gh.issues[101]["state"], "closed")

    def test_every_night_plans_every_cell(self):
        with tempfile.TemporaryDirectory() as directory:
            out, known = Path(directory) / "plan.json", Path(directory) / "known.json"
            env = {k: v for k, v in os.environ.items() if k not in ("GH_TOKEN", "GITHUB_TOKEN", "GITHUB_OUTPUT")}
            with unittest.mock.patch.dict(os.environ, env, clear=True):
                quiet(N.main, ["plan", "--out", str(out), "--known", str(known), "--today", "2026-12-24"])
            cells = json.loads(out.read_text())["crash"]
        self.assertEqual([c["cell"] for c in cells], ["ext4-io_uring", "ext4-polling", "xfs-io_uring", "xfs-polling"])
        self.assertEqual(len({c["seed"] for c in cells}), 4)


class Fuzz(unittest.TestCase):
    def test_a_crash_log_gives_the_place_and_message(self):
        text = (FIXTURES / "fuzz" / "segment.log").read_text()
        kind, location, message = N.fuzz_failure("segment", text, "crash-4c2744d9")
        self.assertEqual(kind, "crash")
        self.assertEqual(location, "fuzz/fuzz_targets/segment.rs:145")
        self.assertTrue(message)

    def test_one_bug_keeps_one_key_when_lines_move_or_values_change(self):
        a = N.fuzz_key("decode", "fuzz/fuzz_targets/decode.rs:21", "planted crash for 3 bytes")
        b = N.fuzz_key("decode", "fuzz/fuzz_targets/decode.rs:40", "planted crash for 517 bytes")
        c = N.fuzz_key("decode", "crates/deras-proto/src/frame.rs:21", "planted crash for 3 bytes")
        self.assertEqual(a, b)
        self.assertNotEqual(a, c)
        self.assertRegex(a, N.KEY)

    def test_progress_counts_every_input(self):
        text = "#95889: cov: 1560 ft: 1605 corp: 4 exec/s: 47944 oom/timeout/crash: 0/0/0 time: 2s\n" \
               "#1322413: cov: 2330 ft: 4448 corp: 412 exec/s: 2975 oom/timeout/crash: 0/0/1 time: 32s\n" \
               "INFO: fuzzed for 32 seconds, wrapping up soon\n"
        self.assertEqual(N.fuzz_progress(text), 1322413)
        self.assertEqual(N.fuzz_progress("Done 4096 runs in 2 second(s)\n"), 4096)


class Mutants(unittest.TestCase):
    def test_survivors_are_grouped_by_crate(self):
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory) / "r.json"
            quiet(N.main, ["mutants-result", "--input", str(FIXTURES / "mutants.out"), "--exit-code", "2", "--out", str(out)])
            res = json.loads(out.read_text())
        self.assertTrue(res["complete"])
        self.assertEqual(res["counts"]["missed"], 2)
        self.assertEqual([f["key"] for f in res["failures"]], ["mutants/deras-proto"])
        self.assertEqual(len(res["failures"][0]["items"]), 2)

    def test_failing_tests_before_mutation_are_a_broken_run(self):
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory) / "r.json"
            quiet(N.main, ["mutants-result", "--input", str(FIXTURES / "mutants.out"), "--exit-code", "4", "--out", str(out)])
            self.assertFalse(json.loads(out.read_text())["complete"])


class Report(unittest.TestCase):
    def test_a_failure_opens_one_issue_then_updates_it_then_closes_it(self):
        gh = FakeGitHub()
        night(gh, plan(), [sim_result(1, [7]), sim_result(2), fuzz_result()], run=1)
        self.assertEqual(len(gh.issues), 1)
        issue = gh.issues[101]
        self.assertEqual(issue["title"], "Nightly simulation: seeds break an invariant")
        self.assertIn("cargo xtask sim --seed 7", issue["body"])
        self.assertEqual(issue["labels"], ["bug", "area/simulation"])
        self.assertIn("https://github.com/aprian1337/deras/blob/main/CONTRIBUTING.md#nightly-runs", issue["body"])

        # The same seed fails again (replayed) and a new one turns up: same issue, updated.
        night(gh, plan(date="2026-12-17"), [sim_result(1, [7, 107]), sim_result(2), fuzz_result()], run=2)
        self.assertEqual(len(gh.issues), 1)
        state = N.parse_state(gh.issues[101])
        self.assertEqual(state["nights"], 2)
        self.assertEqual([i["seed"] for i in state["items"]], [7, 107])
        self.assertIn("2 nights in a row", gh.issues[101]["body"])
        self.assertIn(RUN.format(1), gh.issues[101]["body"])
        self.assertEqual(gh.comments, [])

        # Every seed passes: closed, with one comment.
        night(gh, plan(date="2026-12-18"), [sim_result(1), sim_result(2), fuzz_result()], run=3)
        self.assertEqual(gh.issues[101]["state"], "closed")
        self.assertEqual(len(gh.comments), 1)

    def test_an_issue_stays_open_when_its_check_did_not_finish(self):
        gh = FakeGitHub()
        night(gh, plan(), [sim_result(1, [7]), sim_result(2), fuzz_result()])
        actions = night(gh, plan(), [sim_result(1), fuzz_result()], needs={"sim": {"result": "failure"}})
        self.assertEqual(gh.issues[101]["state"], "open")
        self.assertIn(("keep", "sim"), [(a, k) for a, k, _ in actions])
        broken = [i for i in gh.issues.values() if i["title"] == "Nightly simulation did not finish"]
        self.assertEqual(len(broken), 1)
        self.assertIn("sim: failure", broken[0]["body"])
        self.assertEqual(broken[0]["labels"], ["area/ci", "kind/maintenance"])
        # It finishes the next night: the broken issue closes; the seed passes, so that closes too.
        night(gh, plan(), [sim_result(1), sim_result(2), fuzz_result()])
        self.assertTrue(all(i["state"] == "closed" for i in gh.issues.values()))

    def test_distinct_fuzz_bugs_get_their_own_issues(self):
        gh = FakeGitHub()
        night(gh, plan(), [sim_result(1), sim_result(2), fuzz_result(failures=[crash(line=21), crash(line=90, size=7)])])
        # Lines differ but the place and message are the same bug: one issue.
        self.assertEqual(len(gh.issues), 1)
        night(gh, plan(), [sim_result(1), sim_result(2),
                           fuzz_result(failures=[crash(line=21), crash(target="decode", line=5) | {"key": "fuzz/decode/0123456789ab"}])])
        self.assertEqual(len(gh.issues), 2)
        title = gh.issues[101]["title"]
        self.assertEqual(title, "Nightly fuzzing: decode panics in fuzz/fuzz_targets/decode.rs")
        self.assertIn("base64 -d", gh.issues[101]["body"])
        self.assertIn("CONTRIBUTING.md#nightly-runs", gh.issues[101]["body"])

    def test_mutant_issues_wait_for_the_weekly_run(self):
        gh = FakeGitHub()
        missed = {"key": "mutants/deras-core", "total": 1,
                  "items": [{"name": "crates/deras-core/src/a.rs:3:5: replace f -> bool with true"}]}
        mutants = {"schema": 1, "check": "mutants", "unit": "shard 1", "complete": True, "counts": {}, "failures": [missed]}
        night(gh, plan(mutants=1), [sim_result(1), sim_result(2), fuzz_result(), mutants])
        self.assertEqual(len(gh.issues), 1)
        night(gh, plan(), [sim_result(1), sim_result(2), fuzz_result()])
        self.assertEqual(gh.issues[101]["state"], "open")
        night(gh, plan(mutants=1), [sim_result(1), sim_result(2), fuzz_result(), mutants | {"failures": []}])
        self.assertEqual(gh.issues[101]["state"], "closed")

    def test_only_this_workflow_issues_are_read_and_their_state_is_checked(self):
        body = N.body_for("sim", {"items": [{"seed": 7, "what": "x --> y"}], "total": 1},
                          {"first_seen": "2026-12-16", "first_run": RUN.format(1), "nights": 1, "last_seen": "2026-12-16"},
                          RUN.format(1))
        # A '-->' inside the state must not end the hidden comment.
        self.assertEqual(body.count("-->"), 1 + body.count("x --> y"))
        own = {"number": 1, "title": "t", "body": body, "user": {"login": N.BOT}}
        self.assertEqual(N.parse_state(own)["items"], [{"seed": 7, "what": "x --> y"}])
        self.assertIsNone(N.parse_state(own | {"user": {"login": "someone"}}))
        tampered = body.replace('"seed":7', '"seed":"7; rm -rf /"')
        self.assertEqual(N.parse_state(own | {"body": tampered})["items"], [])
        self.assertIsNone(N.parse_state(own | {"body": body.replace('"key":"sim"', '"key":"../../x"')}))

    def test_the_summary_says_what_ran(self):
        the_plan = plan(mutants=1)
        results = N_results([sim_result(1), sim_result(2), fuzz_result(),
                             {"schema": 1, "check": "mutants", "unit": "shard 1", "complete": True,
                              "counts": {"total_mutants": 9, "caught": 9}, "failures": []}])
        actions, complete, _ = quiet(N.reconcile, FakeGitHub(), the_plan, results, {}, RUN.format(1))
        text = N.summary(the_plan, results, complete, actions, RUN.format(1))
        self.assertIn("200 seeds (0 to 199)", text)
        self.assertIn("5,000 inputs in 60 s, corpus 3 → 9", text)
        self.assertIn("9 mutants: 9 caught", text)
        self.assertIn("Nothing failed", text)


class Workflow(unittest.TestCase):
    def test_nightly_uses_the_same_nightly_toolchain_as_ci(self):
        pin = re.compile(r"^\s*NIGHTLY: (\S+)$", re.MULTILINE)
        workflows = ROOT / ".github" / "workflows"
        ci = pin.search((workflows / "ci.yml").read_text())[1]
        self.assertEqual(pin.search((workflows / "nightly.yml").read_text())[1], ci)

    def test_mutant_crates_match_the_workflow(self):
        text = (ROOT / ".github" / "workflows" / "nightly.yml").read_text()
        self.assertTrue(all(f"-p {crate}" in text for crate in N.MUTANT_CRATES))


if __name__ == "__main__":
    unittest.main()
