# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

"""Turn a CI verdict into Markdown: the job summary and the pull request comment.

Every string in a verdict can come from a pull request's code, so nothing here
trusts it: text outside code spans is escaped, HTML and @-mentions are
neutralized, code goes in fences longer than any run of backticks inside it,
and links are only built from validated paths.
"""

import re

import findings as F

MARKER = "<!-- deras-ci-summary -->"
MAX_FULL = 8  # findings per level shown with their details
MAX_BODY = 60_000  # GitHub allows 65,536 characters in a comment

MARKDOWN_SPECIAL = re.compile(r"([\\*_\[\]#|~>])")


def escape(text):
    """Plain text that GitHub shows as written: no formatting, no HTML, no mentions."""
    text = MARKDOWN_SPECIAL.sub(r"\\\1", text)
    return text.replace("&", "&amp;").replace("<", "&lt;").replace("@", "&#64;")


def code_span(text):
    text = " ".join(text.split())
    longest = max((len(run) for run in re.findall(r"`+", text)), default=0)
    ticks = "`" * (longest + 1)
    pad = " " if text.startswith("`") or text.endswith("`") else ""
    return f"{ticks}{pad}{text}{pad}{ticks}"


def inline(text):
    """Text where `backticked` parts become code spans and the rest is escaped."""
    parts = re.split(r"`([^`]+)`", text or "")
    return "".join(code_span(part) if i % 2 else escape(part) for i, part in enumerate(parts))


def fence(text, language=""):
    longest = max((len(run) for run in re.findall(r"`{3,}", text)), default=0)
    ticks = "`" * max(3, longest + 1)
    return f"{ticks}{language}\n{text}\n{ticks}"


def plural(count, word, many=None):
    return f"{count} {word if count == 1 else (many or word + 's')}"


def level_count(count, level):
    return {
        "critical": plural(count, "critical finding"),
        "must-fix": plural(count, "must-fix finding"),
        "suggestion": plural(count, "suggestion"),
    }[level]


def location(finding, repo, sha):
    path, line = finding["path"], finding["line"]
    if not path:
        return None
    label = f"{path}:{line}" if line else path
    if repo and sha:
        anchor = f"#L{line}" if line else ""
        return f"[{code_span(label)}](https://github.com/{repo}/blob/{sha}/{path}{anchor})"
    return code_span(label)


def where(finding):
    """The checks that reported it: several matrix legs collapse into one name."""
    checks = finding.get("checks") or [finding["check"]]
    if len(checks) == 1:
        return escape(checks[0])
    family = checks[0].split(" (", 1)[0]
    legs = [c.split(" (", 1)[1].rstrip(")") for c in checks if " (" in c]
    if len(legs) == len(checks) and all(c.startswith(family + " (") for c in checks):
        return escape(f"{family} ({', '.join(legs)})")
    return escape(", ".join(checks))


def finding_block(finding, repo, sha):
    head = [f"**{where(finding)}**"]
    place = location(finding, repo, sha)
    if place:
        head.append(place)
    lines = [" · ".join(head) + "  ", inline(finding["title"])]
    body = []
    if finding["detail"]:
        language = "diff" if finding["rule"] and finding["rule"].startswith("mutant") else "text"
        body.append(fence(finding["detail"], language))
    if finding["reproduce"]:
        body.append("Reproduce:\n\n" + fence(finding["reproduce"], "sh"))
    if finding["fix"]:
        body.append("Fix: " + inline(finding["fix"]))
    if body:
        lines += ["", "<details><summary>Details</summary>", "", "\n\n".join(body), "", "</details>"]
    return "\n".join(lines)


def short_line(finding, repo, sha):
    place = location(finding, repo, sha)
    return f"- {where(finding)}" + (f" · {place}" if place else "") + f": {inline(finding['title'])}"


def section(title, items, repo, sha):
    if not items:
        return []
    out = [f"#### {title}", ""]
    for finding in items[:MAX_FULL]:
        out += [finding_block(finding, repo, sha), ""]
    rest = items[MAX_FULL:]
    if rest:
        out += [f"<details><summary>{len(rest)} more</summary>", ""]
        out += [short_line(f, repo, sha) for f in rest]
        out += ["", "</details>", ""]
    return out


def headline(verdict):
    new = [f for f in verdict["findings"] if f["origin"] == "new"]
    blocking = [f for f in new if F.blocks(f)]
    counts = {level: sum(1 for f in new if f["level"] == level) for level in F.LEVELS}
    if blocking:
        parts = [level_count(counts[level], level) for level in F.BLOCKING if counts[level]]
        lead = f"**Not ready to merge:** {' and '.join(parts)}"
        if counts["suggestion"]:
            lead += f", plus {plural(counts['suggestion'], 'suggestion')}"
        return "Changes needed", "CAUTION", lead + "."
    if counts["suggestion"]:
        return ("Ready to merge", "TIP",
                f"**Nothing blocks the merge.** {plural(counts['suggestion'], 'suggestion')} below "
                f"{'is' if counts['suggestion'] == 1 else 'are'} worth a look but optional.")
    return "Ready to merge", "TIP", "**Nothing blocks the merge.** Every check passed with no findings."


def render(verdict, repo=None, sha=None, run_url=None, running_sha=None):
    """The comment for a pull request. `running_sha` marks it as being replaced by a newer run."""
    sha = sha or verdict.get("head_sha")
    short = (sha or "")[:7]
    title, alert, lead = headline(verdict)
    jobs = verdict.get("jobs") or []
    ran = [j for j in jobs if j["result"] != "skipped"]
    passed = [j for j in ran if j["result"] == "success"]
    out = [MARKER, f"### CI verdict: {title}", ""]
    if running_sha:
        out += [
            "> [!NOTE]",
            f"> CI is running on `{running_sha[:7]}`. This verdict is for `{short}` and will be replaced.",
            "",
        ]
    commit = f"`{short}`" if short else "this commit"
    run = f" · [run]({run_url})" if run_url else ""
    out += [f"> [!{alert}]", f"> {lead}", f"> {len(passed)} of {plural(len(ran), 'check')} passed on {commit}{run}", ""]

    if verdict.get("light_until"):
        left_out = ", ".join(escape(j["name"]) for j in jobs if j["result"] == "skipped")
        out += [
            "> [!NOTE]",
            f"> Light mode until {verdict['light_until']}: these checks did not run, and Test ran on one system only. "
            f"Run them before merging, or on main afterwards: {left_out or 'none'}.",
            "",
        ]

    new = [f for f in verdict["findings"] if f["origin"] == "new"]
    for level, name in (("critical", "Critical"), ("must-fix", "Must fix"), ("suggestion", "Suggestions")):
        out += section(name, [f for f in new if f["level"] == level], repo, sha)

    improved = verdict.get("improvements") or []
    if improved:
        out += ["#### Faster than main", ""]
        out += [f"- {inline(item)} instructions" for item in improved[:10]]
        out += [""]

    old = [f for f in verdict["findings"] if f["origin"] == "main"]
    if old:
        out += [
            f"<details><summary>Already failing on main: {plural(len(old), 'finding')}, not blocking</summary>",
            "",
            "These are on the base branch too, so this pull request did not cause them. "
            "They are tracked on main and do not count against this change.",
            "",
        ]
        out += [short_line(f, repo, sha) for f in old[:30]]
        out += ["", "</details>", ""]

    if jobs:
        failed = [j for j in ran if j["result"] != "success"]
        names = ", ".join(escape(j["name"]) + ("" if j["result"] == "success" else f" ({j['result']})") for j in ran)
        label = f"Checks: {len(passed)} passed" + (f", {len(failed)} did not" if failed else "")
        out += [f"<details><summary>{label}</summary>", "", names, "", "</details>", ""]

    rules = (f"[the CI verdict rules](https://github.com/{repo}/blob/main/CONTRIBUTING.md#the-ci-verdict)"
             if repo else "the CI verdict rules in CONTRIBUTING.md")
    out.append(f"<sub>Critical and Must fix block the merge; suggestions never do. See {rules}.</sub>")
    body = "\n".join(out)
    if len(body) > MAX_BODY:
        body = body[: MAX_BODY - 200].rsplit("\n", 1)[0] + "\n\n…the rest is in the run's summary."
    return body
