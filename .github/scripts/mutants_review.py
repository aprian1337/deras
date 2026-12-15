# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

"""Review a pull request with one inline comment per surviving mutant.

Run by .github/workflows/mutants-review.yml after CI completes. It reads the
cargo-mutants results that the Mutation testing job uploaded, and comments on
each changed line where a mutant survived: what was changed, the mutated code,
and how to fix it. It never runs code from the pull request. Mutant names and
diffs come from the pull request's code, so they are untrusted and only ever
land inside code spans and code blocks.

Environment: GH_TOKEN, REPOSITORY, RUN_ID, RUN_URL, HEAD_SHA, HEAD_OWNER,
HEAD_BRANCH. For a local try, set RESULTS_DIR to a mutants.out directory and
PR_NUMBER to the pull request; set DRY_RUN=1 to print the review instead of
posting it.
"""

import hashlib
import io
import json
import os
import re
import subprocess
import sys
import zipfile

ARTIFACT = "mutation-testing"
REVIEW_MARKER = "<!-- deras-mutation-review -->"
MUTANT_MARKER = "<!-- deras-mutant {key} -->"
MAX_COMMENTS = 30
MAX_DIFF_LINES = 16
MAX_NAME = 200

MISSED_LINE = re.compile(r"^(?P<path>[^:\s]+):(?P<line>\d+):(?P<column>\d+): (?P<what>.+)$")
LOCATION_PREFIX = re.compile(r"^[^:\s]+:\d+:\d+: ")
SAFE_PATH = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_./-]*\.rs$")
HUNK = re.compile(r"^@@ -\d+(?:,\d+)? \+(?P<start>\d+)(?:,\d+)? @@")


def gh(*args, input_json=None):
    cmd = ["gh", "api", *args]
    data = json.dumps(input_json).encode() if input_json is not None else None
    if data is not None:
        cmd += ["--input", "-"]
    return subprocess.run(cmd, input=data, capture_output=True, check=True).stdout


def gh_json(*args, input_json=None):
    return json.loads(gh(*args, input_json=input_json) or b"null")


def paged(endpoint):
    found, page = [], 1
    sep = "&" if "?" in endpoint else "?"
    while True:
        batch = gh_json(f"{endpoint}{sep}per_page=100&page={page}")
        found += batch
        if len(batch) < 100:
            return found
        page += 1


def results_from_artifact(repo, run_id):
    """The result files by name, read in memory: nothing is written to disk."""
    listing = gh_json(f"repos/{repo}/actions/runs/{run_id}/artifacts?name={ARTIFACT}")
    artifacts = [a for a in listing["artifacts"] if not a["expired"]]
    if not artifacts:
        return None
    raw = gh(f"repos/{repo}/actions/artifacts/{artifacts[0]['id']}/zip")
    files = {}
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        for info in archive.infolist():
            name = info.filename.removeprefix("mutants.out/")
            if info.file_size <= 1 << 20 and (name in ("missed.txt", "outcomes.json") or name.startswith("diff/")):
                files[name] = archive.read(info).decode("utf-8", "replace")
    return files


def results_from_dir(path):
    files = {}
    for root, _, names in os.walk(path):
        for name in names:
            full = os.path.join(root, name)
            rel = os.path.relpath(full, path).replace(os.sep, "/")
            if rel in ("missed.txt", "outcomes.json") or rel.startswith("diff/"):
                with open(full, encoding="utf-8", errors="replace") as f:
                    files[rel] = f.read()
    return files


def survivors(files):
    """Each surviving mutant as (path, line, what, diff or None)."""
    diffs = {}
    try:
        outcomes = json.loads(files.get("outcomes.json") or "{}").get("outcomes", [])
    except (json.JSONDecodeError, AttributeError):
        outcomes = []
    for outcome in outcomes:
        scenario = outcome.get("scenario")
        if outcome.get("summary") != "MissedMutant" or not isinstance(scenario, dict):
            continue
        mutant = scenario.get("Mutant") or {}
        start = (mutant.get("span") or {}).get("start") or {}
        key = (mutant.get("file"), start.get("line"), start.get("column"))
        diffs[key] = files.get(outcome.get("diff_path") or "")
    found = []
    for raw in (files.get("missed.txt") or "").splitlines():
        match = MISSED_LINE.match(raw.strip())
        if not match:
            continue
        path, line, column = match["path"], int(match["line"]), int(match["column"])
        found.append((path, line, match["what"], diffs.get((path, line, column))))
    return found


def commentable_lines(repo, number):
    """For each file the pull request changes, the new-side lines a comment can go on."""
    lines = {}
    for change in paged(f"repos/{repo}/pulls/{number}/files"):
        allowed, current = set(), None
        for row in (change.get("patch") or "").splitlines():
            hunk = HUNK.match(row)
            if hunk:
                current = int(hunk["start"])
            elif current is not None and not row.startswith("-") and not row.startswith("\\"):
                allowed.add(current)
                current += 1
        lines[change["filename"]] = allowed
    return lines


def code_span(text):
    text = " ".join(text.split())[:MAX_NAME].replace("`", "'")
    return f"`{text}`"


def code_block(text, language):
    longest = max((len(run) for run in re.findall(r"`+", text)), default=0)
    fence = "`" * max(3, longest + 1)
    return f"{fence}{language}\n{text}\n{fence}"


def short_diff(diff):
    """The changed lines of a cargo-mutants diff, with a little context."""
    rows = [r for r in diff.splitlines() if not r.startswith(("---", "+++", "@@"))]
    changed = [i for i, r in enumerate(rows) if r.startswith(("-", "+"))]
    if not changed:
        return None
    first, last = max(0, changed[0] - 2), min(len(rows), changed[-1] + 3)
    return "\n".join(rows[first:last][:MAX_DIFF_LINES])


def mutant_key(path, what):
    return hashlib.sha256(f"{path}\n{what}".encode()).hexdigest()[:16]


def comment_body(path, what, diff):
    parts = [
        MUTANT_MARKER.format(key=mutant_key(path, what)),
        "**No test notices if this line breaks.** Mutation testing made this change and "
        "the whole test suite still passed:",
        "",
        code_span(what),
    ]
    snippet = short_diff(diff) if diff else None
    if snippet:
        parts += ["", code_block(snippet, "diff")]
    parts += [
        "",
        "Add or sharpen a test so that it fails with this change. If the mutant truly "
        "cannot be caught, or catching it is not worth a test, add it to `exclude_re` in "
        "`.cargo/mutants.toml` with a comment saying why "
        '(CONTRIBUTING.md, "Mutation testing").',
    ]
    return "\n".join(parts)


def already_open(repo, number):
    """Keys of mutant comments that are still on a current line of the pull request."""
    keys = set()
    pattern = re.compile(r"<!-- deras-mutant ([0-9a-f]{16}) -->")
    for comment in paged(f"repos/{repo}/pulls/{number}/comments"):
        if comment["user"]["login"] != "github-actions[bot]" or comment.get("line") is None:
            continue
        match = pattern.match(comment["body"])
        if match:
            keys.add(match[1])
    return keys


def build_review(sha, run_url, found, lines, open_keys):
    comments, elsewhere, repeated = [], [], 0
    for path, line, what, diff in found:
        if mutant_key(path, what) in open_keys:
            repeated += 1
            continue
        placeable = SAFE_PATH.match(path) and ".." not in path and line in lines.get(path, ())
        if placeable and len(comments) < MAX_COMMENTS:
            comments.append({"path": path, "line": line, "side": "RIGHT", "body": comment_body(path, what, diff)})
        else:
            elsewhere.append(f"- {code_span(f'{path}:{line}: {what}')}")
    if not comments and not elsewhere:
        return None
    total = len(found)
    body = [
        REVIEW_MARKER,
        f"### Mutation testing: {total} {'mutant' if total == 1 else 'mutants'} survived on `{sha[:7]}`",
        "",
        "Each comment marks a changed line where the code was altered on purpose and no "
        f"test failed, so a real bug there would go unnoticed. [Run details]({run_url})",
    ]
    if repeated:
        body.append(f"\n{repeated} of them already have a comment from an earlier run.")
    if elsewhere:
        body += ["", "These could not be placed on a line of the diff:", *elsewhere]
    return {"commit_id": sha, "event": "COMMENT", "body": "\n".join(body), "comments": comments}


def pull_request(repo, owner, branch, sha):
    pulls = gh_json(f"repos/{repo}/pulls?state=open&head={owner}:{branch}&per_page=10")
    for pr in pulls or []:
        if pr["head"]["sha"] == sha:
            return pr["number"]
    return None


def main():
    repo = os.environ["REPOSITORY"]
    sha = os.environ["HEAD_SHA"]
    run_url = os.environ.get("RUN_URL", "")
    if os.environ.get("RESULTS_DIR"):
        files = results_from_dir(os.environ["RESULTS_DIR"])
    else:
        files = results_from_artifact(repo, os.environ["RUN_ID"])
    found = survivors(files or {})
    if not found:
        print("no surviving mutants; nothing to review")
        return 0
    number = os.environ.get("PR_NUMBER") or pull_request(repo, os.environ["HEAD_OWNER"], os.environ["HEAD_BRANCH"], sha)
    if not number:
        print("no open pull request has this commit as its head; nothing to do")
        return 0
    review = build_review(sha, run_url, found, commentable_lines(repo, number), already_open(repo, number))
    if review is None:
        print("every surviving mutant already has a comment")
        return 0
    if os.environ.get("DRY_RUN"):
        print(json.dumps(review, indent=2))
        return 0
    try:
        gh(f"repos/{repo}/pulls/{number}/reviews", "-X", "POST", input_json=review)
    except subprocess.CalledProcessError as error:
        # A comment GitHub cannot place rejects the whole review; post the list instead.
        print(error.stderr.decode("utf-8", "replace"), file=sys.stderr)
        listed = [f"- {code_span(c['path'] + ':' + str(c['line']))}" for c in review["comments"]]
        review["body"] += "\n\nInline comments could not be posted; the mutants are on:\n" + "\n".join(listed)
        review["comments"] = []
        gh(f"repos/{repo}/pulls/{number}/reviews", "-X", "POST", input_json=review)
    print(f"review posted on #{number} with {len(review['comments'])} inline comments")
    return 0


if __name__ == "__main__":
    sys.exit(main())
