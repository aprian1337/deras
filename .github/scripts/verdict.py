# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

"""Decide whether CI passes, from what every job found.

Run by the "CI result" job, the one check that branch protection requires. It
reads the findings each job uploaded and the result of each job, and fails
only when something new in this pull request is Critical or Must fix. A job
that failed without reporting a blocking finding (it crashed, timed out, or
broke before its check ran) counts as Must fix, so a failure is never lost.

    verdict.py --findings DIR --ci .github/workflows/ci.yml --out verdict.json

Environment: NEEDS (the `needs` context as JSON), and optionally HEAD_SHA,
REPOSITORY, RUN_URL and GITHUB_STEP_SUMMARY.
"""

import argparse
import json
import os
import re
import sys
from pathlib import Path

import findings as F
import render

JOB_NAME = re.compile(r"^  (?P<id>[a-z][a-z0-9_-]*):\n    name: (?P<name>.+)$", re.MULTILINE)


def job_names(ci_yml):
    """Job ids to the names people see, read from the workflow file."""
    try:
        text = Path(ci_yml).read_text(encoding="utf-8")
    except OSError:
        return {}
    names = {}
    for match in JOB_NAME.finditer(text):
        name = match["name"].strip().strip("'\"")
        if "${{" in name:
            # A matrix job's name carries its leg, as in "Test (${{ matrix.os }})": the
            # family of checks is the part before it.
            name = re.split(r" \(|\$\{\{", name, maxsplit=1)[0]
        names[match["id"]] = name.strip()
    return names


def read_reports(directory):
    """Every findings file under the directory, as (report, findings)."""
    reports = []
    for path in sorted(Path(directory).rglob("*.json")) if directory else []:
        try:
            raw = json.loads(path.read_text(encoding="utf-8", errors="replace"))
        except (OSError, json.JSONDecodeError):
            continue
        if not isinstance(raw, dict) or raw.get("schema") != F.SCHEMA:
            continue
        reports.append((raw, F.load_list(raw.get("findings"))))
    return reports


def family(check):
    return check.split(" (", 1)[0]


def merge(found):
    """One finding per key: matrix legs that report the same thing are shown once."""
    merged = {}
    for finding in found:
        identity = (finding["key"], finding["line"])
        if identity in merged:
            kept = merged[identity]
            if finding["check"] not in kept["checks"]:
                kept["checks"].append(finding["check"])
            if F.LEVELS.index(finding["level"]) < F.LEVELS.index(kept["level"]):
                kept["level"] = finding["level"]
            if finding["origin"] == "new":
                kept["origin"] = "new"
        else:
            merged[identity] = dict(finding, checks=[finding["check"]])
    return sorted(merged.values(), key=F.sort_key)


def light_until(mode):
    """When light mode ends, if this run is in it: only a UTC time counts."""
    until = mode.get("light_until") or ""
    return until if mode.get("full") == "false" and F.UTC_TIME.fullmatch(until) else ""


def decide(needs, reports, names):
    found, improvements, reported_jobs = [], [], {}
    for report, items in reports:
        found += items
        improvements += [F.one_line(i, 200) for i in report.get("improvements") or [] if isinstance(i, str)][:20]
        job = report.get("job") if isinstance(report.get("job"), str) else ""
        reported_jobs.setdefault(job, []).extend(items)
        for finding in items:
            reported_jobs.setdefault(family(finding["check"]), []).append(finding)

    jobs = []
    for job_id, info in sorted(needs.items()):
        result = (info or {}).get("result", "unknown")
        name = names.get(job_id, job_id)
        jobs.append({"id": job_id, "name": name, "result": result})
        if result in ("success", "skipped"):
            continue
        explained = reported_jobs.get(job_id, []) + reported_jobs.get(family(name), [])
        if any(F.blocks(f) for f in explained):
            continue
        # Nothing explains this failure, so it blocks: better a vague verdict than a wrong pass.
        what = "was cancelled or timed out" if result == "cancelled" else "failed without a finding"
        found.append(F.make(name, "must-fix", f"{name} {what}", rule="job-failed",
                            fix="Open the job's log from the run. If it ends with the runner shutting down, a "
                                "process ran out of memory: look for a loop that can grow without end. If the job "
                                "broke before its check ran for another reason, re-run it once, and open an issue "
                                "if it fails the same way again."))
    mode = ((needs.get("mode") or {}).get("outputs") or {}) if isinstance(needs.get("mode"), dict) else {}
    found = merge(found)
    blocking = [f for f in found if F.blocks(f)]
    return {
        "schema": F.SCHEMA,
        "passed": not blocking,
        "counts": {
            origin: {level: sum(1 for f in found if f["origin"] == origin and f["level"] == level) for level in F.LEVELS}
            for origin in F.ORIGINS
        },
        "findings": found,
        "improvements": improvements,
        "jobs": jobs,
        "light_until": light_until(mode),
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--findings", help="directory with the jobs' findings files")
    parser.add_argument("--ci", default=".github/workflows/ci.yml")
    parser.add_argument("--out", default="verdict.json")
    opts = parser.parse_args(argv)

    try:
        needs = json.loads(os.environ.get("NEEDS") or "{}")
    except json.JSONDecodeError:
        needs = {}
    verdict = decide(needs if isinstance(needs, dict) else {}, read_reports(opts.findings), job_names(opts.ci))
    verdict["head_sha"] = os.environ.get("HEAD_SHA", "")
    Path(opts.out).write_text(F.dumps(verdict))

    body = render.render(verdict, os.environ.get("REPOSITORY"), verdict["head_sha"], os.environ.get("RUN_URL"))
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as out:
            out.write(body.replace(render.MARKER, "", 1).lstrip() + "\n")
    else:
        print(body)
    new = verdict["counts"]["new"]
    print(f"CI verdict: {'pass' if verdict['passed'] else 'blocked'}; "
          + ", ".join(f"{new[level]} {F.LEVEL_NAMES[level].lower()}" for level in F.LEVELS)
          + f"; {sum(verdict['counts']['main'].values())} already on main")
    for finding in verdict["findings"]:
        if F.blocks(finding):
            print(f"{F.LEVEL_NAMES[finding['level']]}: {finding['check']}: {finding['title']}")
    return 0 if verdict["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
