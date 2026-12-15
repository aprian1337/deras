# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

"""Summarize a finished CI run in one comment on its pull request.

Run by .github/workflows/ci-summary.yml after CI completes. It reads job
results and logs through the GitHub API and never runs code from the pull
request. Log text is untrusted, so it only ever lands inside code blocks.

Environment: GH_TOKEN, REPOSITORY, RUN_ID, HEAD_SHA, HEAD_OWNER, HEAD_BRANCH.
Set DRY_RUN=1 to print the comment instead of posting it.
"""

import json
import os
import re
import subprocess
import sys

MARKER = "<!-- deras-ci-summary -->"
AGGREGATE = "CI result"
MAX_ERROR_LINES = 12
MAX_LINE = 200

# Fix hints, matched against the start of a job name.
HINTS = {
    "Format": "Run `cargo fmt --all` and `taplo fmt`, then commit the result.",
    "Clippy": "Run `cargo clippy --workspace --all-targets --all-features -- -D warnings` and fix each warning.",
    "Test": "Run `cargo nextest run --workspace --all-features`, or `cargo xtask ci`, and fix the failing test.",
    "MSRV": "The code uses something newer than the minimum supported Rust version in `Cargo.toml`.",
    "Docs": "Run `cargo doc --workspace --no-deps --all-features` with `RUSTDOCFLAGS=-D warnings`.",
    "Feature combinations": "A crate fails to build with some combination of its features; the log names the combination.",
    "Dependencies": "`cargo deny check` found an advisory, a license, or a source that is not allowed.",
    "SemVer": "A public API changed in a way that needs a version bump; see the report in the log.",
    "Spelling, licenses, and workflows": "Fix the spelling, add the SPDX header (`reuse lint`), or fix the workflow finding (zizmor).",
    "Commit messages": "Each commit subject must be a lowercase Conventional Commit of at most 72 characters, for example `fix(server): handle --help`, with one of the types feat, fix, perf, refactor, docs, test, build, ci, chore, or revert. Reword with `git rebase -i` and force-push.",
    "Mutation testing": "A changed line can be broken without any test failing. Each surviving mutant gets a review comment on its line; add a test that fails for it.",
    "Instruction counts": "A benchmark needs more than 2% more instructions than the base branch. If that is worth it, add `Accepted regression:` with the reason to the pull request description.",
    "Fuzz smoke": "A fuzz target crashed; the log has the input. Reproduce with `cargo +nightly fuzz run <target> <input>`.",
    "Miri": "Miri found undefined behavior or an out-of-bounds access; the log shows where.",
    "Documentation site": "Run `cargo xtask site check` to find the broken link or template error.",
}

ERROR_PATTERNS = re.compile(
    r"^(error(\[E\d+\])?:|\s*--> |warning: unused|thread '.*' panicked|test .* FAILED|"
    r"MISSED|Diff in |##\[error\]|ERROR |FAIL |\s*left:|\s*right:)"
)
TIMESTAMP = re.compile(r"^\d{4}-\d{2}-\d{2}T[\d:.]+Z ")
ANSI = re.compile(r"\x1b\[[0-9;]*m")


def gh(*args, input_json=None):
    cmd = ["gh", "api", *args]
    data = json.dumps(input_json).encode() if input_json is not None else None
    if data is not None:
        cmd += ["--input", "-"]
    out = subprocess.run(cmd, input=data, capture_output=True, check=True)
    return out.stdout


def gh_json(*args, input_json=None):
    return json.loads(gh(*args, input_json=input_json) or b"null")


def jobs(repo, run_id):
    found, page = [], 1
    while True:
        batch = gh_json(f"repos/{repo}/actions/runs/{run_id}/jobs?filter=latest&per_page=100&page={page}")
        found += batch["jobs"]
        if len(batch["jobs"]) < 100:
            return found
        page += 1


def error_lines(repo, job_id):
    try:
        raw = gh(f"repos/{repo}/actions/jobs/{job_id}/logs").decode("utf-8", "replace")
    except subprocess.CalledProcessError:
        return []
    picked = []
    for line in raw.splitlines():
        line = ANSI.sub("", TIMESTAMP.sub("", line)).replace("##[error]", "").rstrip()
        if "Process completed with exit code" in line or line.startswith("error: command `"):
            continue
        if ERROR_PATTERNS.match(line) and line not in picked:
            picked.append(line[:MAX_LINE])
        if len(picked) >= MAX_ERROR_LINES:
            break
    return picked


def failing_step(job):
    for step in job.get("steps") or []:
        if step.get("conclusion") == "failure":
            return step["name"]
    return None


COMPILE_ERROR = re.compile(r"^(error\[E\d+\]|error: could not compile)")


def hint(name, lines):
    if any(COMPILE_ERROR.match(line) for line in lines):
        return "The code does not compile. Fix the first error below; the other checks fail for the same reason."
    for prefix, text in HINTS.items():
        if name.startswith(prefix):
            return text
    return None


def code_block(lines):
    text = "\n".join(lines).replace("```", "'''")
    return f"```text\n{text}\n```"


def render(repo, sha, run, all_jobs):
    checks = [j for j in all_jobs if j["name"] != AGGREGATE]
    failed = [j for j in checks if j["conclusion"] in ("failure", "timed_out")]
    cancelled = [j for j in checks if j["conclusion"] == "cancelled"]
    passed = [j for j in checks if j["conclusion"] in ("success", "skipped", "neutral")]
    short = sha[:7]
    run_link = run["html_url"]

    out = [MARKER]
    if not failed:
        out.append(f"### CI passed\n\nAll {len(passed)} checks passed on `{short}`. [Run details]({run_link})")
        if cancelled:
            out.append(f"\n{len(cancelled)} checks were cancelled: " + ", ".join(j["name"] for j in cancelled))
        return "\n".join(out)

    out.append(f"### CI failed: {len(failed)} of {len(checks)} checks\n")
    out.append(f"On `{short}`. [Run details]({run_link})\n")
    out.append("| Check | Failed step |\n|---|---|")
    for job in failed:
        step = failing_step(job) or "see log"
        out.append(f"| [{job['name']}]({job['html_url']}) | {step} |")
    # Checks that fail with the same error lines are shown once.
    groups = {}
    for job in failed:
        lines = tuple(error_lines(repo, job["id"]))
        groups.setdefault(lines, []).append(job)
    for lines, group in groups.items():
        names = ", ".join(j["name"] for j in group)
        out.append(f"\n#### {names}\n")
        tip = hint(group[0]["name"], lines)
        if tip:
            out.append(f"{tip}\n")
        if lines:
            out.append(code_block(list(lines)))
        else:
            out.append(f"No error lines found; open [the log]({group[0]['html_url']}).")
    if cancelled:
        out.append("\nCancelled because another check failed first: " + ", ".join(j["name"] for j in cancelled))
    out.append(f"\n<details><summary>{len(passed)} checks passed</summary>\n\n" + ", ".join(j["name"] for j in passed) + "\n</details>")
    return "\n".join(out)


def pull_request(repo, owner, branch, sha):
    pulls = gh_json(f"repos/{repo}/pulls?state=open&head={owner}:{branch}&per_page=10")
    for pr in pulls or []:
        if pr["head"]["sha"] == sha:
            return pr["number"]
    return None


def upsert(repo, number, body):
    page = 1
    while True:
        comments = gh_json(f"repos/{repo}/issues/{number}/comments?per_page=100&page={page}")
        for c in comments:
            if c["user"]["login"] == "github-actions[bot]" and c["body"].startswith(MARKER):
                gh(f"repos/{repo}/issues/comments/{c['id']}", "-X", "PATCH", input_json={"body": body})
                return
        if len(comments) < 100:
            break
        page += 1
    gh(f"repos/{repo}/issues/{number}/comments", "-X", "POST", input_json={"body": body})


def main():
    repo = os.environ["REPOSITORY"]
    run_id = os.environ["RUN_ID"]
    sha = os.environ["HEAD_SHA"]
    run = gh_json(f"repos/{repo}/actions/runs/{run_id}")
    body = render(repo, sha, run, jobs(repo, run_id))
    if os.environ.get("DRY_RUN"):
        print(body)
        return 0
    number = pull_request(repo, os.environ["HEAD_OWNER"], os.environ["HEAD_BRANCH"], sha)
    if number is None:
        print("no open pull request has this commit as its head; nothing to do")
        return 0
    upsert(repo, number, body)
    print(f"summary posted on #{number}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
