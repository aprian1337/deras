# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

"""Show a CI verdict on its pull request.

Run by .github/workflows/ci-review.yml from main, so it works for pull
requests from forks, whose own token cannot write. It never runs code from
the pull request: it reads the verdict the "CI result" job uploaded, checks
every field of it, and then

- writes the verdict into one comment that it edits on every run, and marks
  that comment as out of date as soon as a newer run starts;
- puts each blocking finding that has a changed line as an inline review
  comment on that line, once, however many times CI runs;
- resolves its own review threads whose finding is gone, then replies naming
  the commit that fixed it, so fixed findings stop holding up the merge
  (the ruleset requires every review thread to be resolved). A thread it
  cannot resolve is reported with GitHub's reason, and the job fails after
  the verdict is posted, so a merge held up by it is never a mystery.

Environment: GH_TOKEN, REPOSITORY, RUN_ID, RUN_URL, HEAD_SHA, HEAD_OWNER,
HEAD_BRANCH, ACTION (requested or completed), CONCLUSION, and optionally
PR_NUMBER. For a local try, set VERDICT_FILE to a verdict.json and DRY_RUN=1
to print what would be posted.
"""

import hashlib
import io
import json
import os
import re
import subprocess
import sys
import zipfile

import findings as F
import render

ARTIFACT = "ci-verdict"
BOT = "github-actions[bot]"
FINDING_MARKER = "<!-- deras-finding {key} -->"
REVIEW_MARKER = "<!-- deras-ci-review -->"
KEY_IN_BODY = re.compile(r"<!-- deras-(?:finding|mutant) ([0-9a-f]{16}) -->")
RUNNING_NOTE = re.compile(r"\n> \[!NOTE\]\n> CI is running on [^\n]*\n")
HUNK = re.compile(r"^@@ -\d+(?:,\d+)? \+(?P<start>\d+)(?:,\d+)? @@")
MUTANT_TITLE = re.compile(r"^No test fails if `(?P<what>.+)`$")
MAX_INLINE = 30


class GitHubError(Exception):
    """A call GitHub refused, with the reason it gave."""


def gh(*args, input_json=None):
    cmd = ["gh", "api", *args]
    data = json.dumps(input_json).encode() if input_json is not None else None
    if data is not None:
        cmd += ["--input", "-"]
    done = subprocess.run(cmd, input=data, capture_output=True, check=False)
    if done.returncode != 0:
        # One line, so the reason cannot start a workflow command of its own in the log.
        reason = " ".join((done.stderr or done.stdout).decode("utf-8", "replace").split()) or f"exit status {done.returncode}"
        raise GitHubError(f"gh api {args[0]}: {reason}")
    return done.stdout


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


def load_verdict(raw):
    """A verdict rebuilt from untrusted JSON: only checked fields survive."""
    if not isinstance(raw, dict) or raw.get("schema") != F.SCHEMA:
        return None
    jobs = []
    for job in raw.get("jobs") or []:
        if isinstance(job, dict) and isinstance(job.get("name"), str):
            result = job.get("result") if job.get("result") in ("success", "failure", "cancelled", "skipped") else "failure"
            jobs.append({"id": F.one_line(job.get("id"), 60) or "", "name": F.one_line(job["name"], 100) or "?", "result": result})
    found = F.load_list(raw.get("findings"))
    until = raw.get("light_until")
    improvements = [F.one_line(i, 200) for i in (raw.get("improvements") or [])[:20] if isinstance(i, str)]
    return {
        "schema": F.SCHEMA,
        "passed": not any(F.blocks(f) for f in found),
        "findings": sorted(found, key=F.sort_key),
        "improvements": [i for i in improvements if i],
        "jobs": jobs[:60],
        "light_until": until if isinstance(until, str) and F.UTC_TIME.fullmatch(until) else "",
    }


def verdict_from_artifact(repo, run_id):
    listing = gh_json(f"repos/{repo}/actions/runs/{run_id}/artifacts?name={ARTIFACT}")
    artifacts = [a for a in (listing or {}).get("artifacts", []) if not a["expired"]]
    if not artifacts:
        return None
    raw = gh(f"repos/{repo}/actions/artifacts/{artifacts[0]['id']}/zip")
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        info = next((i for i in archive.infolist() if i.filename == "verdict.json"), None)
        if info is None or info.file_size > 4 << 20:
            return None
        try:
            return load_verdict(json.loads(archive.read(info).decode("utf-8", "replace")))
        except json.JSONDecodeError:
            return None


def broken_verdict(conclusion):
    """When CI ended without a verdict, say so instead of staying silent."""
    finding = F.make("CI", "must-fix", f"CI ended ({conclusion}) before it could reach a verdict", rule="no-verdict",
                     fix="Open the run; a job that did not start (for example a workflow error) leaves no findings.")
    return {"schema": F.SCHEMA, "passed": False, "findings": [finding], "improvements": [], "jobs": []}


def pull_request(repo, owner, branch, sha):
    for pr in gh_json(f"repos/{repo}/pulls?state=open&head={owner}:{branch}&per_page=10") or []:
        if pr["head"]["sha"] == sha:
            return pr["number"]
    return None


def sticky(repo, number):
    for comment in paged(f"repos/{repo}/issues/{number}/comments"):
        if comment["user"]["login"] == BOT and comment["body"].startswith(render.MARKER):
            return comment
    return None


def mark_running(body, sha):
    """The old verdict, with a note on top that a newer run is under way."""
    body = RUNNING_NOTE.sub("\n", body)
    head, _, rest = body.partition("\n\n")
    note = f"> [!NOTE]\n> CI is running on `{sha[:7]}`. This verdict is for an earlier commit and will be replaced."
    return f"{head}\n\n{note}\n\n{rest}"


def commentable_lines(repo, number):
    """For each file the pull request changes, the new-side lines a comment can go on."""
    lines = {}
    for change in paged(f"repos/{repo}/pulls/{number}/files"):
        allowed, current = set(), None
        for row in (change.get("patch") or "").splitlines():
            hunk = HUNK.match(row)
            if hunk:
                current = int(hunk["start"])
            elif current is not None and not row.startswith(("-", "\\")):
                allowed.add(current)
                current += 1
        lines[change["filename"]] = allowed
    return lines


def legacy_key(finding):
    """The key the old mutation review used, so its threads resolve too."""
    match = MUTANT_TITLE.match(finding["title"]) if finding["rule"] == "mutant-missed" else None
    if not match:
        return None
    return hashlib.sha256(f"{finding['path']}\n{match['what']}".encode()).hexdigest()[:16]


def live_keys(verdict):
    keys = set()
    for finding in verdict["findings"]:
        keys.add(finding["key"])
        legacy = legacy_key(finding)
        if legacy:
            keys.add(legacy)
    return keys


def inline_body(finding):
    level = F.LEVEL_NAMES[finding["level"]]
    parts = [FINDING_MARKER.format(key=finding["key"]),
             f"**{level}** · {render.where(finding)}", "", render.inline(finding["title"])]
    if finding["detail"]:
        language = "diff" if (finding["rule"] or "").startswith("mutant") else "text"
        parts += ["", render.fence(finding["detail"], language)]
    if finding["reproduce"]:
        parts += ["", "Reproduce:", "", render.fence(finding["reproduce"], "sh")]
    if finding["fix"]:
        parts += ["", "Fix: " + render.inline(finding["fix"])]
    return "\n".join(parts)


def bot_threads(repo, number):
    """The bot's review threads: id, resolved, first comment's id, its key, and its path and line."""
    owner, name = repo.split("/", 1)
    query = """
    query($owner: String!, $name: String!, $number: Int!, $after: String) {
      repository(owner: $owner, name: $name) {
        pullRequest(number: $number) {
          reviewThreads(first: 100, after: $after) {
            pageInfo { hasNextPage endCursor }
            nodes {
              id isResolved
              comments(first: 1) { nodes { databaseId body author { login } } }
            }
          }
        }
      }
    }"""
    threads, after = [], None
    while True:
        args = ["graphql", "-f", f"query={query}", "-F", f"owner={owner}", "-F", f"name={name}", "-F", f"number={number}"]
        if after:
            args += ["-F", f"after={after}"]
        page = gh_json(*args)["data"]["repository"]["pullRequest"]["reviewThreads"]
        for node in page["nodes"]:
            first = (node["comments"]["nodes"] or [None])[0]
            if not first or (first.get("author") or {}).get("login") not in ("github-actions", BOT):
                continue
            match = KEY_IN_BODY.search(first.get("body") or "")
            if match:
                threads.append({"id": node["id"], "resolved": node["isResolved"], "comment": first["databaseId"], "key": match[1]})
        if not page["pageInfo"]["hasNextPage"]:
            return threads
        after = page["pageInfo"]["endCursor"]


def plan(verdict, sha, lines, threads):
    """What to post and what to resolve. Pure, so the tests can check it."""
    keys = live_keys(verdict)
    open_keys = {t["key"] for t in threads if not t["resolved"]}
    known = {t["key"] for t in threads}
    comments = []
    for finding in verdict["findings"]:
        if not F.blocks(finding) or finding["key"] in known or legacy_key(finding) in known:
            continue
        if finding["path"] and finding["line"] and finding["line"] in lines.get(finding["path"], ()):
            if len(comments) < MAX_INLINE and all(c["key"] != finding["key"] for c in comments):
                comments.append({"key": finding["key"], "path": finding["path"], "line": finding["line"],
                                 "side": "RIGHT", "body": inline_body(finding)})
    # A finding counts as gone only if every job ran to the end: a cancelled job reports nothing.
    # A job that broke before its check ran reports nothing either, which reads as "job-failed".
    complete = (bool(verdict["jobs"])
                and all(j["result"] in ("success", "failure") for j in verdict["jobs"] if j["result"] != "skipped")
                and not any(f.get("rule") == "job-failed" for f in verdict["findings"]))
    resolve = [t for t in threads if not t["resolved"] and t["key"] not in keys] if complete else []
    review = None
    if comments:
        review = {
            "commit_id": sha,
            "event": "COMMENT",
            "body": f"{REVIEW_MARKER}\n{render.plural(len(comments), 'finding')} on changed lines from CI on `{sha[:7]}`. "
                    "The full verdict is in the CI comment; these threads resolve themselves once CI stops reporting them.",
            "comments": [{k: c[k] for k in ("path", "line", "side", "body")} for c in comments],
        }
    return review, resolve, open_keys


def resolve_threads(repo, number, sha, threads, call=None):
    """Resolve each thread, then say which commit fixed it. Returns the reasons for the threads it could not resolve.

    The reply comes only after the thread is resolved: a thread that stays open is tried again on the
    next run, and replying first would repeat the reply on every run. One refused thread does not stop
    the others.
    """
    call = call or gh
    mutation = "mutation($id: ID!) { resolveReviewThread(input: {threadId: $id}) { thread { isResolved } } }"
    failed = []
    for thread in threads:
        try:
            call("graphql", "-f", f"query={mutation}", "-F", f"id={thread['id']}")
        except GitHubError as error:
            failed.append(f"thread on comment {thread['comment']} not resolved: {error}")
            continue
        try:
            call(f"repos/{repo}/pulls/{number}/comments/{thread['comment']}/replies", "-X", "POST",
                 input_json={"body": f"Fixed: CI no longer reports this on `{sha[:7]}`."})
        except GitHubError as error:
            # The thread is resolved, which is what the merge needs; only the note is missing.
            print(f"::warning::thread on comment {thread['comment']} resolved without its reply: {error}")
    return failed


def main():
    repo = os.environ["REPOSITORY"]
    sha = os.environ["HEAD_SHA"]
    action = os.environ.get("ACTION", "completed")
    dry = bool(os.environ.get("DRY_RUN"))
    number = os.environ.get("PR_NUMBER") or pull_request(repo, os.environ["HEAD_OWNER"], os.environ["HEAD_BRANCH"], sha)
    if not number:
        print("no open pull request has this commit as its head; nothing to do")
        return 0

    if action == "requested":
        comment = sticky(repo, number)
        if comment is None:
            print("no verdict yet; nothing to mark")
            return 0
        body = mark_running(comment["body"], sha)
        if dry:
            print(body)
        else:
            gh(f"repos/{repo}/issues/comments/{comment['id']}", "-X", "PATCH", input_json={"body": body})
        return 0

    if os.environ.get("VERDICT_FILE"):
        with open(os.environ["VERDICT_FILE"], encoding="utf-8") as raw:
            verdict = load_verdict(json.load(raw))
    else:
        verdict = verdict_from_artifact(repo, os.environ["RUN_ID"])
    if verdict is None:
        conclusion = os.environ.get("CONCLUSION", "failure")
        if conclusion in ("cancelled", "skipped"):
            print("the run was cancelled, so a newer run will post the verdict")
            return 0
        verdict = broken_verdict(conclusion)

    body = render.render(verdict, repo, sha, os.environ.get("RUN_URL"))
    review, resolve, _ = plan(verdict, sha, commentable_lines(repo, number), bot_threads(repo, number))
    if dry:
        print(body)
        print(json.dumps({"review": review, "resolve": resolve}, indent=1))
        return 0

    comment = sticky(repo, number)
    if comment:
        gh(f"repos/{repo}/issues/comments/{comment['id']}", "-X", "PATCH", input_json={"body": body})
    else:
        gh(f"repos/{repo}/issues/{number}/comments", "-X", "POST", input_json={"body": body})
    if review:
        try:
            gh(f"repos/{repo}/pulls/{number}/reviews", "-X", "POST", input_json=review)
        except GitHubError as error:
            # One comment GitHub cannot place rejects the whole review; the verdict comment has them all.
            print(f"::warning::inline comments not posted: {error}")
    failed = resolve_threads(repo, number, sha, resolve)
    for reason in failed:
        print(f"::error::{reason}")
    print(f"verdict on #{number}: {'pass' if verdict['passed'] else 'blocked'}, "
          f"{len(review['comments']) if review else 0} inline, {len(resolve) - len(failed)} of {len(resolve)} resolved")
    # The verdict is posted; a thread left open still blocks the merge, so the job says so.
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
