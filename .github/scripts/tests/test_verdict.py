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

    def test_typos_never_block(self):
        code, found, _ = collected("--check", "Spelling", "--parser", "typos", "--input", fixture("typos.json"))
        self.assertEqual(code, 0)
        self.assertEqual({f["title"].split("`")[3] for f in found}, {"receive", "the"})

    def test_reuse_missing_header_is_must_fix(self):
        code, found, _ = collected("--check", "Licenses", "--parser", "reuse", "--input", fixture("reuse.json"))
        self.assertEqual(code, 1)
        self.assertEqual(found[0]["path"], "docs/notes.txt")

    def test_zizmor_levels_follow_severity_and_confidence(self):
        _, found, _ = collected("--check", "Workflows", "--parser", "zizmor", "--input", fixture("zizmor.json"))
        self.assertEqual(len(found), 8)
        self.assertTrue(any(f["level"] == "critical" for f in found))
        self.assertTrue(all(f["path"].endswith("bad.yml") for f in found))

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

    def test_a_broken_verdict_file_is_rejected(self):
        self.assertIsNone(review.load_verdict('{"schema": 99}'))
        self.assertIsNone(review.load_verdict("not json"))


if __name__ == "__main__":
    unittest.main()
