# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

"""The finding model shared by every CI script.

A finding is one thing a check reports: a failing test, a lint, a surviving
mutant, a benchmark that got slower. Each has a level, and the level alone
decides whether it blocks the merge (CONTRIBUTING.md, "The CI verdict"):

- critical:   the code is wrong or unsafe. Blocks.
- must-fix:   the code breaks a rule the project enforces. Blocks.
- suggestion: worth a look; never blocks.

A finding also has an origin. "new" means this pull request introduced it;
"main" means the base branch already has it, so it is shown but never blocks:
a pull request is judged on what it changes.

Findings travel between jobs and workflows as JSON. Everything in them can
come from code in a pull request, so `load` checks every field and caps every
length before anything else reads them.
"""

import hashlib
import json
import re

SCHEMA = 1
LEVELS = ("critical", "must-fix", "suggestion")
BLOCKING = ("critical", "must-fix")
ORIGINS = ("new", "main")

LEVEL_NAMES = {"critical": "Critical", "must-fix": "Must fix", "suggestion": "Suggestion"}

MAX_TITLE = 300
MAX_DETAIL = 6000
MAX_COMMAND = 500
MAX_FIX = 600
MAX_FINDINGS = 500

SAFE_PATH = re.compile(r"^[A-Za-z0-9_.][A-Za-z0-9_./@+-]*$")
SAFE_RULE = re.compile(r"^[A-Za-z0-9_.:/@+-]{1,100}$")
ANSI = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")
UTC_TIME = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z")
CONTROL = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")


def clean(text, limit):
    """Text without terminal escapes or control characters, at most `limit` characters."""
    if text is None:
        return None
    # Leading spaces stay: the first line of a diff or a code block needs them.
    text = re.sub(r"^(?:[ \t]*\n)+", "", CONTROL.sub("", ANSI.sub("", str(text)))).rstrip()
    if len(text) > limit:
        text = text[: limit - 1].rstrip() + "…"
    return text or None


def one_line(text, limit):
    text = clean(text, limit * 2)
    return None if text is None else clean(" ".join(text.split()), limit)


def safe_path(path):
    """A repository-relative path, or None if it is anything else."""
    if not path:
        return None
    path = str(path).strip().replace("\\", "/").removeprefix("./")
    if not SAFE_PATH.match(path) or ".." in path.split("/") or len(path) > 300:
        return None
    return path


def finding_key(check, rule, path, title):
    """Stable identity across pushes: the line is left out, so a finding that moves keeps its key."""
    family = check.split(" (", 1)[0]
    raw = "\n".join([family, rule or "", path or "", " ".join((title or "").split())])
    return hashlib.sha256(raw.encode()).hexdigest()[:16]


def make(check, level, title, *, rule=None, path=None, line=None, detail=None,
         reproduce=None, fix=None, origin="new"):
    """A finding, checked and trimmed. Raises ValueError on a level or origin that does not exist."""
    if level not in LEVELS:
        raise ValueError(f"unknown level {level!r}")
    if origin not in ORIGINS:
        raise ValueError(f"unknown origin {origin!r}")
    check = one_line(check, 100) or "CI"
    title = one_line(title, MAX_TITLE) or f"{check} failed"
    rule = rule if rule and SAFE_RULE.match(str(rule)) else None
    path = safe_path(path)
    line = line if isinstance(line, int) and not isinstance(line, bool) and 0 < line < 10_000_000 and path else None
    return {
        "check": check,
        "level": level,
        "origin": origin,
        "rule": rule,
        "title": title,
        "path": path,
        "line": line,
        "detail": clean(detail, MAX_DETAIL),
        "reproduce": clean(reproduce, MAX_COMMAND),
        "fix": one_line(fix, MAX_FIX),
        "key": finding_key(check, rule, path, title),
    }


def blocks(finding):
    return finding["level"] in BLOCKING and finding["origin"] == "new"


def validate(raw):
    """A finding rebuilt from untrusted JSON, or None if it is not one."""
    if not isinstance(raw, dict):
        return None
    try:
        finding = make(
            raw.get("check"),
            raw.get("level"),
            raw.get("title"),
            rule=raw.get("rule"),
            path=raw.get("path"),
            line=raw.get("line"),
            detail=raw.get("detail"),
            reproduce=raw.get("reproduce"),
            fix=raw.get("fix"),
            origin=raw.get("origin", "new"),
        )
    except (ValueError, TypeError):
        return None
    checks = raw.get("checks")
    if isinstance(checks, list):
        names = [one_line(c, 100) for c in checks[:12] if isinstance(c, str)]
        finding["checks"] = [n for n in names if n] or [finding["check"]]
    return finding


def load_list(raw):
    items = raw if isinstance(raw, list) else []
    found = [f for f in (validate(item) for item in items[:MAX_FINDINGS]) if f]
    return dedupe(found)


def dedupe(found):
    seen, unique = set(), []
    for finding in found:
        identity = (finding["check"], finding["key"], finding["line"])
        if identity not in seen:
            seen.add(identity)
            unique.append(finding)
    return unique


def sort_key(finding):
    return (
        ORIGINS.index(finding["origin"]),
        LEVELS.index(finding["level"]),
        finding["check"],
        finding["path"] or "~",
        finding["line"] or 0,
        finding["title"],
    )


def dumps(payload):
    return json.dumps(payload, indent=1, sort_keys=True, ensure_ascii=False)
