// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The agent skills: `AGENTS.md` names every one that is there, and nothing
//! that is not.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use serde_json::Value;

const DIRECTORY: &str = ".claude/skills";

/// The table in `AGENTS.md`, the directory and the lock file name the same
/// skills, and the links of `AGENTS.md` lead somewhere.
pub(crate) fn check() -> Result<(), String> {
    let read = |path: &str| fs::read_to_string(path).map_err(|e| format!("{path}: {e}"));
    let guide = read("AGENTS.md")?;
    let lock = read("skills-lock.json")?;
    let entries = fs::read_dir(DIRECTORY).map_err(|e| format!("{DIRECTORY}: {e}"))?;
    let mut there = BTreeSet::new();
    for entry in entries {
        let entry = entry.map_err(|e| format!("{DIRECTORY}: {e}"))?;
        there.insert(entry.file_name().to_string_lossy().into_owned());
    }
    let mut wrong = differences(&guide, &locked(&lock)?, &there);
    let leads_nowhere = |link: &&str| !Path::new(link).exists();
    wrong.extend(
        links(&guide)
            .filter(leads_nowhere)
            .map(|link| format!("AGENTS.md links to {link}, which is not there")),
    );
    if wrong.is_empty() {
        return Ok(());
    }
    Err(wrong.join("\n"))
}

fn locked(lock: &str) -> Result<BTreeSet<String>, String> {
    let lock: Value = serde_json::from_str(lock).map_err(|e| format!("skills-lock.json: {e}"))?;
    let skills = lock.get("skills").and_then(Value::as_object);
    let skills = skills.ok_or("skills-lock.json has no skills")?;
    Ok(skills.keys().cloned().collect())
}

fn differences(guide: &str, locked: &BTreeSet<String>, there: &BTreeSet<String>) -> Vec<String> {
    let named: BTreeSet<String> = links(guide)
        .filter_map(|link| link.strip_prefix(DIRECTORY)?.strip_prefix('/'))
        .filter_map(|link| Some(link.strip_suffix("/SKILL.md")?.to_owned()))
        .collect();
    let lacks = |set: &BTreeSet<String>, skill: &String, what: &str| {
        (!set.contains(skill)).then(|| format!("skill {skill} is not in {what}"))
    };
    let all = there.union(locked).chain(named.difference(there));
    let all: BTreeSet<_> = all.collect();
    all.into_iter()
        .flat_map(|skill| {
            [
                lacks(there, skill, DIRECTORY),
                lacks(locked, skill, "skills-lock.json"),
                lacks(&named, skill, "the skills table of AGENTS.md"),
            ]
        })
        .flatten()
        .collect()
}

/// Where the links of a Markdown text go in the repository.
fn links(text: &str) -> impl Iterator<Item = &str> {
    let targets = text.split("](").skip(1);
    let targets = targets.filter_map(|rest| rest.split_once(')').map(|(target, _)| target));
    targets
        .filter(|target| !target.contains("://"))
        .filter_map(|target| target.split('#').next())
        .filter(|path| !path.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|&name| name.to_owned()).collect()
    }

    #[test]
    fn every_skill_is_named_everywhere() {
        let guide =
            "| [`a`](.claude/skills/a/SKILL.md) | x |\n[plan](PLAN.md#4) [w](https://x.org)";
        assert_eq!(
            links(guide).collect::<Vec<_>>(),
            [".claude/skills/a/SKILL.md", "PLAN.md"]
        );
        let none: [String; 0] = [];
        assert_eq!(differences(guide, &set(&["a"]), &set(&["a"])), none);
        assert_eq!(
            differences(guide, &set(&["b"]), &set(&["c"])),
            [
                "skill a is not in .claude/skills",
                "skill a is not in skills-lock.json",
                "skill b is not in .claude/skills",
                "skill b is not in the skills table of AGENTS.md",
                "skill c is not in skills-lock.json",
                "skill c is not in the skills table of AGENTS.md",
            ]
        );
    }

    #[test]
    fn the_lock_file_names_its_skills() {
        let lock = r#"{"skills": {"a": {"commit": "1"}, "b": {}}, "version": 1}"#;
        assert_eq!(locked(lock), Ok(set(&["a", "b"])));
        assert!(locked("{}").is_err());
    }
}
