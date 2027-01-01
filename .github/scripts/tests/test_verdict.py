# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

"""Tests of the CI verdict scripts, against real tool output kept in fixtures/.

Run with `python3 -m unittest discover -s .github/scripts/tests`.
"""

import contextlib
import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
FIXTURES = HERE / "fixtures"
sys.path.insert(0, str(HERE.parent))

import collect  # noqa: E402
import findings as F  # noqa: E402
import render  # noqa: E402
import review  # noqa: E402
import verdict  # noqa: E402


def collected(*argv, job="test"):
    """Run collect.py on the arguments and return (exit code, findings, report)."""
    with tempfile.TemporaryDirectory() as directory:
        out = Path(directory) / "findings.json"
        os.environ["GITHUB_JOB"] = job
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                code = collect.main(["--out", str(out), *argv])
        finally:
            del os.environ["GITHUB_JOB"]
        report = json.loads(out.read_text())
    return code, report["findings"], report


def fixture(name):
    return str(FIXTURES / name)


def by_level(found):
    return {level: [f for f in found if f["level"] == level] for level in F.LEVELS}


class Parsers(unittest.TestCase):
    def test_clippy_lints_are_must_fix_with_their_place(self):
        code, found, _ = collected("--check", "Clippy", "--parser", "cargo", "--input", fixture("clippy.json"))
        self.assertEqual(code, 1)
        self.assertEqual({f["rule"] for f in found},
                         {"clippy::must_use_candidate", "clippy::ptr_arg", "clippy::let_and_return", "clippy::clone_on_copy"})
        self.assertTrue(all(f["level"] == "must-fix" and f["path"] and f["line"] for f in found))

    def test_rustfmt_diff_is_one_finding_per_file_with_a_relative_path(self):
        code, found, _ = collected("--check", "Format", "--parser", "fmt", "--input", fixture("rustfmt.txt"))
        self.assertEqual(code, 1)
        self.assertEqual(len(found), 1)
        self.assertEqual(found[0]["path"], "crates/deras-proto/src/frame.rs")
        self.assertEqual(found[0]["line"], 131)
        self.assertIn("cargo fmt", found[0]["fix"])

    def test_junit_tells_a_failing_test_from_a_flaky_one(self):
        code, found, _ = collected("--check", "Test (ubuntu-latest)", "--parser", "junit", "--level", "critical",
                                   "--input", fixture("junit.xml"))
        levels = by_level(found)
        self.assertEqual(code, 1)
        self.assertEqual(len(levels["critical"]), 1)
        self.assertIn("always_fails", levels["critical"][0]["title"])
        self.assertIn("all 3 attempts", levels["critical"][0]["title"])
        self.assertIn("-E 'test(=", levels["critical"][0]["reproduce"])
        flaky = [f for f in found if "flaky" in f["title"].lower()]
        self.assertEqual(len(flaky), 1)
        # The flaky test's crate is not in a changed list, so it does not block.
        self.assertEqual(flaky[0]["level"], "suggestion")

    def test_a_flaky_test_in_a_changed_crate_blocks(self):
        with tempfile.NamedTemporaryFile("w", suffix=".txt", delete=False) as changed:
            crates = {f["path"].split("/src/")[0] for f in collected(
                "--check", "Test", "--parser", "junit", "--input", fixture("junit.xml"))[1] if f["path"]}
            changed.write("\n".join(f"{c}/src/lib.rs" for c in crates) + "\n")
        try:
            _, found, _ = collected("--check", "Test", "--parser", "junit", "--input", fixture("junit.xml"),
                                    "--changed", changed.name)
        finally:
            os.unlink(changed.name)
        flaky = [f for f in found if "flaky" in f["title"].lower()]
        self.assertEqual([f["level"] for f in flaky], ["must-fix"])

    def test_doctest_failure_names_the_item_and_how_to_run_it(self):
        code, found, _ = collected("--check", "Test", "--parser", "doctest", "--level", "critical",
                                   "--input", fixture("doctest.txt"))
        self.assertEqual(code, 1)
        self.assertEqual(len(found), 1)
        self.assertEqual(found[0]["level"], "critical")
        self.assertIn("--doc", found[0]["reproduce"])
        self.assertIn("encoded_len", found[0]["reproduce"])

    def test_advisory_new_in_the_pull_request_is_critical(self):
        code, found, _ = collected("--check", "Dependencies", "--parser", "deny", "--input", fixture("deny/advisory.json"))
        self.assertEqual(code, 1)
        self.assertEqual(found[0]["level"], "critical")
        self.assertEqual(found[0]["origin"], "new")
        self.assertIn("RUSTSEC-2021-0003", found[0]["title"] + found[0]["detail"])

    def test_advisory_already_on_main_does_not_block(self):
        code, found, _ = collected("--check", "Dependencies", "--parser", "deny", "--input", fixture("deny/advisory.json"),
                                   "--base-lock", fixture("deny/base.lock"))
        self.assertEqual(code, 0)
        self.assertEqual(found[0]["origin"], "main")

    def test_duplicate_versions_are_suggestions(self):
        code, found, _ = collected("--check", "Dependencies", "--parser", "deny", "--input", fixture("deny/duplicates.json"))
        self.assertEqual(code, 0)
        self.assertEqual(len(found), 2)
        self.assertTrue(all(f["level"] == "suggestion" for f in found))

    def test_unused_dependency_is_must_fix(self):
        code, found, _ = collected("--check", "Dependencies", "--parser", "machete", "--input", fixture("machete.txt"))
        self.assertEqual(code, 1)
        self.assertEqual(len(found), 1)
        self.assertIn("itoa", found[0]["title"])

    def test_missed_mutants_block_and_timeouts_do_not(self):
        code, found, _ = collected("--check", "Mutation testing", "--parser", "mutants", "--input", fixture("mutants.out"))
        levels = by_level(found)
        self.assertEqual(code, 1)
        self.assertEqual(len(levels["must-fix"]), 2)
        self.assertEqual(len(levels["suggestion"]), 1)
        for finding in levels["must-fix"]:
            self.assertTrue(finding["title"].startswith("No test fails if `"))
            self.assertIn("has_no_payload", finding["detail"])
            self.assertTrue(finding["reproduce"].startswith("cargo mutants --file crates/deras-proto/src/frame.rs"))
        # Two mutants on the same line each show their own change.
        self.assertNotEqual(levels["must-fix"][0]["detail"], levels["must-fix"][1]["detail"])

    def test_bench_over_the_limit_blocks_unless_accepted(self):
        code, found, report = collected("--check", "Instruction counts", "--parser", "bench", "--input", fixture("bench.log"))
        over = [f for f in found if f["rule"] == "bench-over-limit"]
        up = [f for f in found if f["rule"] == "bench-up"]
        self.assertEqual(code, 1)
        self.assertEqual(len(over), 1)
        self.assertIn("nodes_8", over[0]["title"])
        self.assertNotIn("3.0", over[0]["title"], "the key must not change with the number")
        self.assertEqual(len(up), 1)
        self.assertEqual(len(report["improvements"]), 1)
        code, found, _ = collected("--check", "Instruction counts", "--parser", "bench", "--accepted",
                                   "--input", fixture("bench.log"))
        self.assertEqual(code, 0)
        self.assertEqual([f["level"] for f in found if f["rule"] == "bench-over-limit"], ["suggestion"])

    def test_bench_allocating_on_the_hot_path_blocks_even_when_accepted(self):
        for accepted in ([], ["--accepted"]):
            code, found, _ = collected("--check", "Instruction counts", "--parser", "bench", *accepted,
                                       "--input", fixture("bench-allocates.log"))
            self.assertEqual(code, 1)
            self.assertEqual([(f["rule"], f["level"]) for f in found], [("bench-allocates", "must-fix")])
            self.assertIn("answer_read ping", found[0]["title"])
            self.assertEqual(found[0]["detail"], "1 heap allocation where the limit is 0")

    def test_fuzz_crash_is_critical_with_a_reproducer(self):
        with tempfile.TemporaryDirectory() as logs:
            Path(logs, "segment.log").write_text(Path(fixture("fuzz/segment.log")).read_text())
            code, found, _ = collected("--check", "Fuzz smoke", "--parser", "fuzz", "--input", logs)
            self.assertEqual(code, 1)
            self.assertEqual(found[0]["level"], "critical")
            self.assertEqual(found[0]["origin"], "new")
            self.assertIn("cargo +nightly fuzz run segment", found[0]["reproduce"])
            name = Path(found[0]["reproduce"].split("fuzz run segment ")[1].split()[0]).name
            # The same crash on the base branch is shown, but does not block.
            Path(logs, "reproduced.tsv").write_text(f"{name}\tyes\tyes\n")
            code, found, _ = collected("--check", "Fuzz smoke", "--parser", "fuzz", "--input", logs)
            self.assertEqual((code, found[0]["origin"]), (0, "main"))
            # A crash that does not happen again is a Suggestion.
            Path(logs, "reproduced.tsv").write_text(f"{name}\tno\tno\n")
            code, found, _ = collected("--check", "Fuzz smoke", "--parser", "fuzz", "--input", logs)
            self.assertEqual((code, found[0]["level"]), (0, "suggestion"))

    def budgets_case(self, change):
        """collect.py on the budgets fixture after `change` edits it: (exit code, findings, report)."""
        report = json.loads(Path(fixture("budgets.json")).read_text())
        series = {(s["role"], s["driver"]): s for s in report["series"]}
        change(report, series)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory, "budgets.json")
            path.write_text(json.dumps(report))
            return collected("--check", "Resource budgets", "--parser", "budgets", "--input", str(path))

    def test_budgets_within_limits_and_like_main_find_nothing(self):
        code, found, report = self.budgets_case(lambda report, series: None)
        self.assertEqual((code, found, report.get("improvements", [])), (0, [], []))

    def test_a_node_that_does_not_start_is_critical_unless_main_fails_too(self):
        def broken(report, series):
            series[("candidate", "polling")].update(
                error={"message": "the node exited (exit status: 78) before it was ready", "log": "[main] bad"},
                samples=[], time_to_ready_us=None, idle_rss_kib=None, peak_rss_kib=None)
        code, found, _ = self.budgets_case(broken)
        self.assertEqual(code, 1)
        self.assertEqual([(f["level"], f["origin"]) for f in found], [("critical", "new")])
        self.assertIn("polling", found[0]["title"])
        self.assertIn("[main] bad", found[0]["detail"])
        self.assertEqual(found[0]["reproduce"], "cargo xtask budgets --driver polling")

        def both(report, series):
            broken(report, series)
            series[("baseline", "polling")]["error"] = {"message": "also broken", "log": ""}
        code, found, _ = self.budgets_case(both)
        self.assertEqual((code, found[0]["origin"]), (0, "main"))

    def test_over_budget_is_must_fix_and_the_key_ignores_the_number(self):
        def slow(factor):
            def change(report, series):
                spread = series[("candidate", "io_uring")]["time_to_ready_us"]
                for k in spread:
                    spread[k] = 200_000 + factor * 1000 + {"min": 0, "median": 1, "max": 2}[k]
            return change
        code, found, _ = self.budgets_case(slow(1))
        over = [f for f in found if f["rule"] == "budget-time_to_ready"]
        self.assertEqual(code, 1)
        self.assertEqual([(f["level"], f["origin"]) for f in over], [("must-fix", "new")])
        self.assertIn("201.0 ms", over[0]["detail"])
        self.assertIn("the budget is 200.0 ms", over[0]["detail"])
        _, again, _ = self.budgets_case(slow(50))
        self.assertEqual(over[0]["key"], [f for f in again if f["rule"] == "budget-time_to_ready"][0]["key"])
        # The limit itself is within the budget.
        def at_limit(report, series):
            series[("candidate", "io_uring")]["idle_rss_kib"]["median"] = report["budgets"]["idle_memory"]["limit"]
        code, found, _ = self.budgets_case(at_limit)
        self.assertEqual([f["rule"] for f in found if f["level"] == "must-fix"], [])

    def test_a_heavy_empty_partition_is_over_its_budget(self):
        def heavy(report, series):
            series[("candidate", "polling")]["partition_memory_bytes"] = {"min": 9000, "median": 9000, "max": 9000}
        code, found, _ = self.budgets_case(heavy)
        self.assertEqual(code, 1)
        self.assertEqual([(f["level"], f["rule"]) for f in found], [("must-fix", "budget-partition_memory")])
        self.assertIn("Median 8.8 KiB over 1 start; the budget is 8.0 KiB", found[0]["detail"])

    def test_over_budget_on_main_too_does_not_block(self):
        def both(report, series):
            for role in ("candidate", "baseline"):
                series[(role, "polling")]["idle_rss_kib"].update(min=200_000, median=200_000, max=200_000)
        code, found, _ = self.budgets_case(both)
        self.assertEqual(code, 0)
        self.assertEqual([(f["rule"], f["origin"]) for f in found], [("budget-idle_memory", "main")])

    def test_a_rise_from_main_is_a_suggestion_only_when_the_ranges_do_not_overlap(self):
        def rise(report, series):
            base = series[("baseline", "io_uring")]["idle_rss_kib"]
            series[("candidate", "io_uring")]["idle_rss_kib"].update(
                min=base["max"] + 1024, median=base["median"] + 2048, max=base["max"] + 4096)
        code, found, _ = self.budgets_case(rise)
        self.assertEqual(code, 0)
        self.assertEqual([(f["level"], f["rule"]) for f in found], [("suggestion", "budget-up-idle_rss_kib")])
        self.assertIn("Idle memory", found[0]["title"])
        # One start as low as main's highest means the rise may be noise: nothing is reported.
        def overlap(report, series):
            rise(report, series)
            base = series[("baseline", "io_uring")]["idle_rss_kib"]
            series[("candidate", "io_uring")]["idle_rss_kib"]["min"] = base["max"]
        _, found, _ = self.budgets_case(overlap)
        self.assertEqual(found, [])
        # A rise under the notable minimum (1 MiB here) is not reported either.
        def small(report, series):
            base = series[("baseline", "io_uring")]["idle_rss_kib"]
            series[("candidate", "io_uring")]["idle_rss_kib"].update(
                min=base["max"] + 1, median=base["median"] + 512, max=base["max"] + 600)
        _, found, _ = self.budgets_case(small)
        self.assertEqual(found, [])

    def test_a_clear_fall_from_main_is_an_improvement(self):
        def faster(report, series):
            series[("candidate", "polling")]["time_to_ready_us"].update(min=100, median=200, max=300)
            series[("baseline", "polling")]["time_to_ready_us"].update(min=40_000, median=50_000, max=60_000)
        code, found, report = self.budgets_case(faster)
        self.assertEqual((code, found), (0, []))
        self.assertEqual(report["improvements"], ["Time to ready, polling: 50.0 ms → 0.2 ms (-100%)"])

    def test_a_missing_budgets_report_is_a_failure_nobody_understood(self):
        with tempfile.TemporaryDirectory() as directory:
            code, found, _ = collected("--check", "Resource budgets", "--parser", "budgets", "--input",
                                       str(Path(directory, "missing.json")), "--", sys.executable, "-c",
                                       "import sys; print('error: could not build'); sys.exit(1)")
        self.assertEqual(code, 1)
        self.assertEqual([(f["rule"], f["level"]) for f in found], [("check-failed", "must-fix")])

    def test_typos_never_block(self):
        code, found, _ = collected("--check", "Spelling", "--parser", "typos", "--input", fixture("typos.json"))
        self.assertEqual(code, 0)
        self.assertEqual({f["title"].split("`")[3] for f in found}, {"receive", "the"})

    def test_typos_in_files_the_pull_request_leaves_alone_are_mains(self):
        # Spelling reads the whole tree, so a typo already on main shows on every pull
        # request; it is reported as main's, not blamed on the change (as on #111).
        with tempfile.TemporaryDirectory() as directory:
            changed = Path(directory) / "changed.txt"
            changed.write_text("crates/other.rs\n")
            _, found, _ = collected("--check", "Spelling", "--parser", "typos", "--input", fixture("typos.json"),
                                    "--changed", str(changed))
            self.assertEqual({f["origin"] for f in found}, {"main"})
            changed.write_text("docs-typo.md\n")
            _, found, _ = collected("--check", "Spelling", "--parser", "typos", "--input", fixture("typos.json"),
                                    "--changed", str(changed))
            self.assertEqual({f["origin"] for f in found}, {"new"})
        # A push to main has no list: everything counts.
        _, found, _ = collected("--check", "Spelling", "--parser", "typos", "--input", fixture("typos.json"))
        self.assertEqual({f["origin"] for f in found}, {"new"})

    def test_a_missing_license_header_on_main_does_not_block_a_pull_request(self):
        with tempfile.TemporaryDirectory() as directory:
            changed = Path(directory) / "changed.txt"
            changed.write_text("README.md\n")
            code, found, _ = collected("--check", "Licenses", "--parser", "reuse", "--input", fixture("reuse.json"),
                                       "--changed", str(changed))
        self.assertEqual(code, 0)
        self.assertEqual(found[0]["origin"], "main")

    def test_reuse_missing_header_is_must_fix(self):
        code, found, _ = collected("--check", "Licenses", "--parser", "reuse", "--input", fixture("reuse.json"))
        self.assertEqual(code, 1)
        self.assertEqual(found[0]["path"], "docs/notes.txt")

    def test_zizmor_levels_follow_severity_and_confidence(self):
        _, found, _ = collected("--check", "Workflows", "--parser", "zizmor", "--input", fixture("zizmor.json"))
        self.assertEqual(len(found), 8)
        self.assertTrue(any(f["level"] == "critical" for f in found))
        self.assertTrue(all(f["path"].endswith("bad.yml") for f in found))

    def test_zizmor_findings_are_read_after_its_coloured_log(self):
        # zizmor logs to stderr, which collect.py reads with stdout, and colours its log even
        # without a terminal: the escape codes hold "[" before the JSON starts.
        log = "\x1b[32m INFO\x1b[0m \x1b[2mzizmor\x1b[0m: completed .github/workflows/ci.yml\n"
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "zizmor.out"
            path.write_text(log + Path(fixture("zizmor.json")).read_text())
            _, found, _ = collected("--check", "Workflows", "--parser", "zizmor", "--input", str(path))
        self.assertEqual(len(found), 8)
        self.assertTrue(all(f["rule"].startswith("zizmor/") for f in found))

    def crash_run(self, name, exit_code):
        script = f"import sys; sys.stdout.write(open({fixture(name)!r}).read()); sys.exit({exit_code})"
        return collected("--check", "Crash tests", "--parser", "crash", "--", sys.executable, "-c", script)

    def test_a_crash_cycle_that_lost_data_is_critical_with_its_replay(self):
        code, found, _ = self.crash_run("crash-loss.txt", 1)
        self.assertEqual(code, 1)
        self.assertEqual(len(found), 1)
        self.assertEqual(found[0]["level"], "critical")
        self.assertEqual(found[0]["rule"], "crash-loss")
        self.assertIn("Crash cycle 17", found[0]["title"])
        self.assertIn("offsets 32 to 35 is lost", found[0]["title"])
        self.assertTrue(found[0]["reproduce"].startswith("deras-crash run "))
        self.assertIn("--seed 5028404937097724941 --cycles 18", found[0]["reproduce"])

    def test_a_crash_run_that_could_not_start_is_a_broken_check(self):
        code, found, _ = self.crash_run("crash-harness.txt", 2)
        self.assertEqual(code, 1)
        self.assertEqual(found[0]["level"], "must-fix")
        self.assertEqual(found[0]["rule"], "crash-harness")
        self.assertIn("LazyFS did not mount", found[0]["title"])

    def test_a_crash_proof_that_lost_nothing_is_critical(self):
        code, found, _ = self.crash_run("crash-proof.txt", 1)
        self.assertEqual(code, 1)
        self.assertEqual(found[0]["level"], "critical")
        self.assertEqual(found[0]["rule"], "crash-proof")

    def test_a_crash_run_that_passed_finds_nothing(self):
        code, found, _ = self.crash_run("crash-proof.txt", 0)
        self.assertEqual((code, found), (0, []))

    def test_a_failure_no_parser_understands_still_blocks(self):
        code, found, _ = collected("--check", "Documentation site", "--parser", "generic",
                                   "--fix", "Run the site check.", "--", sys.executable, "-c",
                                   "import sys; print('error: broken link'); sys.exit(3)")
        self.assertEqual(code, 1)
        self.assertEqual(found[0]["rule"], "check-failed")
        self.assertIn("broken link", found[0]["detail"])
        self.assertEqual(found[0]["fix"], "Run the site check.")

    def test_a_failed_step_is_named_instead_of_its_script(self):
        code, found, _ = collected("--check", "Release build", "--parser", "generic",
                                   "--step", "Install with cargo binstall", "--fix", "Check the metadata.",
                                   "--", sys.executable, "-c",
                                   "print('noise'); print(\"thread 'main' (7) panicked at src/x.rs:1:2:\"); "
                                   "print('error: boom'); raise SystemExit(1)")
        self.assertEqual(code, 1)
        self.assertEqual(found[0]["title"], "Release build failed at: Install with cargo binstall")
        self.assertIsNone(found[0]["reproduce"])
        # Rust names the thread's id in a panic line; it is still an error line.
        self.assertIn("panicked at src/x.rs", found[0]["detail"])
        self.assertNotIn("noise", found[0]["detail"])

    def test_a_tool_that_is_missing_blocks(self):
        code, found, _ = collected("--check", "Docs", "--parser", "cargo", "--", "deras-no-such-tool")
        self.assertEqual(code, 1)
        self.assertEqual(found[0]["rule"], "check-failed")
        self.assertIn("could not start", found[0]["detail"])

    def test_a_passing_command_finds_nothing(self):
        code, found, _ = collected("--check", "Docs", "--parser", "cargo", "--", sys.executable, "-c", "pass")
        self.assertEqual((code, found), (0, []))


class Findings(unittest.TestCase):
    def test_the_key_ignores_the_line_and_the_matrix_leg(self):
        a = F.make("Test (ubuntu-latest)", "critical", "x fails", rule="r", path="a.rs", line=3)
        b = F.make("Test (macos-latest)", "critical", "x fails", rule="r", path="a.rs", line=9)
        self.assertEqual(a["key"], b["key"])

    def test_validate_drops_bad_fields_and_unsafe_paths(self):
        raw = F.make("Clippy", "must-fix", "t", path="a.rs", line=1)
        raw["level"] = "fatal"
        self.assertIsNone(F.validate(raw))
        raw = F.make("Clippy", "must-fix", "t", path="../../etc/passwd", line=1)
        self.assertIsNone(F.validate(raw)["path"])

    def test_text_is_capped(self):
        f = F.make("C", "suggestion", "x" * 5000, detail="y" * 100000)
        self.assertLessEqual(len(f["title"]), F.MAX_TITLE)
        self.assertLessEqual(len(f["detail"]), F.MAX_DETAIL)


class Verdict(unittest.TestCase):
    NAMES = {"test": "Test", "site": "Documentation site", "fmt": "Format"}

    def report(self, job, *found):
        return ({"job": job, "improvements": []}, [F.validate(f) for f in found])

    def test_matrix_legs_merge_into_one_finding(self):
        reports = [self.report("test", F.make(f"Test ({os})", "critical", "x fails", path="a.rs", line=1))
                   for os in ("ubuntu-latest", "macos-latest")]
        result = verdict.decide({"test": {"result": "failure"}}, reports, self.NAMES)
        self.assertFalse(result["passed"])
        self.assertEqual(len(result["findings"]), 1)
        self.assertEqual(len(result["findings"][0]["checks"]), 2)

    def test_a_failed_job_with_no_finding_blocks(self):
        result = verdict.decide({"site": {"result": "failure"}, "fmt": {"result": "success"}}, [], self.NAMES)
        self.assertFalse(result["passed"])
        self.assertEqual(result["findings"][0]["rule"], "job-failed")
        self.assertIn("Documentation site", result["findings"][0]["title"])

    def test_only_suggestions_and_old_findings_pass(self):
        old = F.make("Test", "critical", "already broken", origin="main")
        tip = F.make("Test", "suggestion", "a tip")
        result = verdict.decide({"test": {"result": "success"}}, [self.report("test", old, tip)], self.NAMES)
        self.assertTrue(result["passed"])
        self.assertEqual(result["counts"]["main"]["critical"], 1)

    def test_the_verdict_says_when_the_slow_checks_were_left_out(self):
        def left_out(needs):
            return verdict.decide(needs, [], self.NAMES)["without_slow"]
        self.assertTrue(left_out({"mode": {"result": "success", "outputs": {"full": "false"}}}))
        self.assertFalse(left_out({"mode": {"result": "success", "outputs": {"full": "true"}}}))
        self.assertFalse(left_out({"fmt": {"result": "success"}}))

    def test_job_names_strip_matrix_expressions(self):
        names = verdict.job_names(HERE.parent.parent / "workflows" / "ci.yml")
        self.assertEqual(names["test"], "Test")
        self.assertEqual(names["mutants"], "Mutation testing")
        self.assertEqual(names["result"], "CI result")


class Render(unittest.TestCase):
    def verdict(self, *found, passed=None):
        found = [F.validate(f) for f in found]
        blocking = any(F.blocks(f) for f in found)
        return {"schema": 1, "passed": not blocking if passed is None else passed, "findings": found,
                "improvements": [], "jobs": [{"id": "fmt", "name": "Format", "result": "success"}],
                "counts": {}}

    def test_the_slow_checks_that_were_left_out_are_named(self):
        skipped = self.verdict() | {"without_slow": True}
        skipped["jobs"] = skipped["jobs"] + [{"id": "miri", "name": "Miri", "result": "skipped"}]
        said = "these checks run on main after the merge: Miri."
        self.assertIn(said, render.render(skipped, "o/r", "a" * 40))
        self.assertNotIn("after the merge", render.render(self.verdict(), "o/r", "a" * 40))

    def test_untrusted_text_cannot_ping_or_inject_markup(self):
        body = render.render(self.verdict(F.make("Clippy", "must-fix", "@everyone <img src=x> **bold** [x](y)")),
                             "o/r", "a" * 40)
        self.assertNotIn("@everyone", body)
        self.assertNotIn("<img", body)
        self.assertNotIn("**bold**", body)

    def test_backticks_in_code_cannot_break_out(self):
        body = render.render(self.verdict(F.make("Clippy", "must-fix", "t", detail="```\n@x <b>\n```")), "o/r", "a" * 40)
        self.assertIn("````", body)

    def test_headline_reads_the_result(self):
        self.assertIn("Changes needed", render.render(self.verdict(F.make("Test", "critical", "x")), "o/r", "a" * 40))
        self.assertIn("Ready to merge", render.render(self.verdict(F.make("Test", "suggestion", "x")), "o/r", "a" * 40))

    def test_the_comment_carries_the_marker_and_stays_under_the_limit(self):
        many = [F.make("Clippy", "must-fix", f"lint {i}", path="a.rs", line=i, detail="x" * 5000) for i in range(1, 200)]
        body = render.render(self.verdict(*many), "o/r", "a" * 40)
        self.assertTrue(body.startswith(render.MARKER) or render.MARKER in body)
        self.assertLessEqual(len(body), 65536)

    def test_no_dashes_or_emoji_in_the_template(self):
        body = render.render(self.verdict(F.make("Test", "critical", "x")), "o/r", "a" * 40)
        self.assertNotIn("—", body)
        self.assertFalse(any(ord(ch) > 0x2FFF for ch in body))


class ReviewPlan(unittest.TestCase):
    SHA = "b" * 40

    def verdict(self, findings, jobs=None):
        return {"findings": [F.validate(f) for f in findings],
                "jobs": jobs or [{"id": "clippy", "name": "Clippy", "result": "failure"}]}

    def test_comments_only_on_changed_lines_and_only_once(self):
        on = F.make("Clippy", "must-fix", "lint", path="a.rs", line=3)
        off = F.make("Clippy", "must-fix", "other lint", path="a.rs", line=99)
        tip = F.make("Clippy", "suggestion", "tip", path="a.rs", line=3)
        review_body, _, _ = review.plan(self.verdict([on, off, tip]), self.SHA, {"a.rs": {3}}, [])
        self.assertEqual([c["line"] for c in review_body["comments"]], [3])
        threads = [{"key": F.validate(on)["key"], "resolved": False}]
        review_body, resolve, _ = review.plan(self.verdict([on]), self.SHA, {"a.rs": {3}}, threads)
        self.assertIsNone(review_body)
        self.assertEqual(resolve, [])

    def test_fixed_findings_resolve_their_thread(self):
        threads = [{"key": "0" * 16, "resolved": False}]
        _, resolve, _ = review.plan(self.verdict([]), self.SHA, {}, threads)
        self.assertEqual(resolve, threads)

    def test_nothing_resolves_after_a_job_that_did_not_finish(self):
        threads = [{"key": "0" * 16, "resolved": False}]
        jobs = [{"id": "clippy", "name": "Clippy", "result": "cancelled"}]
        self.assertEqual(review.plan(self.verdict([], jobs), self.SHA, {}, threads)[1], [])
        broken = F.make("Clippy", "must-fix", "Clippy failed without a finding", rule="job-failed")
        self.assertEqual(review.plan(self.verdict([broken]), self.SHA, {}, threads)[1], [])

    def test_threads_of_the_old_mutation_review_count(self):
        mutant = F.make("Mutation testing", "must-fix", "No test fails if `replace f -> bool with true`",
                        rule="mutant-missed", path="a.rs", line=3)
        legacy = review.legacy_key(F.validate(mutant))
        threads = [{"key": legacy, "resolved": False}]
        review_body, resolve, _ = review.plan(self.verdict([mutant]), self.SHA, {"a.rs": {3}}, threads)
        self.assertIsNone(review_body)
        self.assertEqual(resolve, [])

    THREADS = ({"id": "T1", "comment": 11, "key": "1" * 16, "resolved": False},
               {"id": "T2", "comment": 22, "key": "2" * 16, "resolved": False})

    def calls(self, refuse=()):
        made = []

        def call(*args, input_json=None):
            made.append(args)
            if any(word in arg for arg in args for word in refuse):
                raise review.GitHubError(f"gh api {args[0]}: Resource not accessible by integration")
            return b"{}"
        return made, call

    def test_a_thread_is_resolved_before_its_reply(self):
        made, call = self.calls()
        self.assertEqual(review.resolve_threads("o/r", 7, self.SHA, self.THREADS, call), [])
        self.assertEqual([args[0] for args in made],
                         ["graphql", "repos/o/r/pulls/7/comments/11/replies",
                          "graphql", "repos/o/r/pulls/7/comments/22/replies"])
        self.assertIn("id=T1", made[0])

    def test_a_refused_thread_gets_no_reply_and_the_rest_still_resolve(self):
        made, call = self.calls(refuse=("id=T1",))
        failed = review.resolve_threads("o/r", 7, self.SHA, self.THREADS, call)
        self.assertEqual(len(failed), 1)
        self.assertIn("comment 11", failed[0])
        self.assertIn("Resource not accessible by integration", failed[0])
        self.assertNotIn(("repos/o/r/pulls/7/comments/11/replies",), [args[:1] for args in made])
        self.assertIn("id=T2", made[1])
        self.assertEqual(made[2][0], "repos/o/r/pulls/7/comments/22/replies")

    def test_a_refused_reply_still_counts_the_thread_as_resolved(self):
        _, call = self.calls(refuse=("/replies",))
        with contextlib.redirect_stdout(io.StringIO()) as out:
            failed = review.resolve_threads("o/r", 7, self.SHA, self.THREADS, call)
        self.assertEqual(failed, [])
        self.assertIn("::warning::thread on comment 11 resolved without its reply", out.getvalue())

    def test_a_refused_call_carries_the_reason_on_one_line(self):
        fake = Path(tempfile.mkdtemp()) / "gh"
        fake.write_text("#!/bin/sh\nprintf 'HTTP 403: no\\n::set-env name=X::y\\n' >&2\nexit 1\n")
        fake.chmod(0o755)
        path = os.environ["PATH"]
        os.environ["PATH"] = f"{fake.parent}{os.pathsep}{path}"
        try:
            with self.assertRaises(review.GitHubError) as caught:
                review.gh("graphql", "-f", "query=x")
        finally:
            os.environ["PATH"] = path
        self.assertEqual(str(caught.exception), "gh api graphql: HTTP 403: no ::set-env name=X::y")

    def test_the_job_fails_after_posting_the_verdict_when_a_thread_stays_open(self):
        from unittest import mock
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as raw:
            json.dump(self.verdict([], [{"id": "clippy", "name": "Clippy", "result": "success"}]) | {"schema": 1}, raw)
        env = {"REPOSITORY": "o/r", "HEAD_SHA": self.SHA, "PR_NUMBER": "7", "VERDICT_FILE": raw.name}
        posted = []
        for failed, code in (([], 0), (["thread on comment 11 not resolved: no"], 1)):
            with mock.patch.dict(os.environ, env), \
                    mock.patch.object(review, "load_verdict", lambda v: {**v, "passed": True}), \
                    mock.patch.object(review, "commentable_lines", lambda *a: {}), \
                    mock.patch.object(review, "bot_threads", lambda *a: list(self.THREADS[:1])), \
                    mock.patch.object(review, "sticky", lambda *a: None), \
                    mock.patch.object(review, "gh", lambda *a, **k: posted.append(a)), \
                    mock.patch.object(review, "resolve_threads", lambda *a, failed=failed: failed), \
                    contextlib.redirect_stdout(io.StringIO()) as out:
                self.assertEqual(review.main(), code)
            self.assertEqual(posted.pop()[0], "repos/o/r/issues/7/comments")
            self.assertEqual("::error::thread on comment 11" in out.getvalue(), bool(failed))

    def test_a_broken_verdict_file_is_rejected(self):
        self.assertIsNone(review.load_verdict('{"schema": 99}'))
        self.assertIsNone(review.load_verdict("not json"))

    def test_only_true_says_that_slow_checks_were_left_out(self):
        for value in (True, "true", 1, None):
            self.assertEqual(review.load_verdict({"schema": 1, "without_slow": value})["without_slow"], value is True)


if __name__ == "__main__":
    unittest.main()
