// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The agent skills: `AGENTS.md` names every one that is there, and nothing
//! that is not. They come from other repositories, and can be updated from
//! there.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::process::Command;

use serde_json::Value;

const DIRECTORY: &str = ".claude/skills";
const LOCK: &str = "skills-lock.json";
/// The tool that installs them (needs Node.js).
const TOOL: &str = "skills@1.13.1";

/// Brings every installed skill to the newest version of where it came from,
/// and says what changed. It adds and removes none, and commits nothing:
/// agents do what a skill says, so a person reads the change first.
pub(crate) fn update() -> Result<(), String> {
    let lock = || fs::read_to_string(LOCK).map_err(|e| format!("{LOCK}: {e}"));
    let before = sources(&lock()?)?;
    let mut tool = Command::new("npx");
    tool.args(["--yes", TOOL, "update", "--project", "--yes"]);
    run(tool.env("DISABLE_TELEMETRY", "1"))?;
    let changed = changes(&before, &sources(&lock()?)?);
    if changed.is_empty() {
        println!("Every skill is at its newest version.");
        return Ok(());
    }
    println!("{}\n", changed.join("\n"));
    run(Command::new("git").args(["--no-pager", "diff", "--stat", "--", DIRECTORY, LOCK]))?;
    println!("\nNothing is committed. Read the change first: git diff -- {DIRECTORY}");
    check()
}

fn run(command: &mut Command) -> Result<(), String> {
    let name = command.get_program().to_string_lossy().into_owned();
    let status = command.status().map_err(|e| format!("{name}: {e}"))?;
    status
        .success()
        .then_some(())
        .ok_or_else(|| format!("{name} failed: {status}"))
}

/// Where a skill came from, at which commit.
type Sources = BTreeMap<String, (String, String)>;

fn sources(lock: &str) -> Result<Sources, String> {
    let lock: Value = serde_json::from_str(lock).map_err(|e| format!("{LOCK}: {e}"))?;
    let skills = lock.get("skills").and_then(Value::as_object);
    let skills = skills.ok_or_else(|| format!("{LOCK} has no skills"))?;
    let text = |skill: &Value, key| {
        let text = skill.get(key).and_then(Value::as_str);
        text.unwrap_or_default().to_owned()
    };
    let source = |skill: &Value| (text(skill, "source"), text(skill, "commit"));
    Ok(skills
        .iter()
        .map(|(name, skill)| (name.clone(), source(skill)))
        .collect())
}

/// A line for each skill that is at another commit than before.
fn changes(before: &Sources, now: &Sources) -> Vec<String> {
    let names: BTreeSet<_> = before.keys().chain(now.keys()).collect();
    let short = |commit: &str| commit.get(..7).unwrap_or(commit).to_owned();
    let line = |name: &String| match (before.get(name), now.get(name)) {
        (Some(old), Some(new)) if old != new => Some(format!(
            "{name}: {} to {} of {}",
            short(&old.1),
            short(&new.1),
            new.0
        )),
        (Some(old), None) => Some(format!("{name}: gone from {}", old.0)),
        (None, Some(new)) => Some(format!("{name}: new, {} of {}", short(&new.1), new.0)),
        _ => None,
    };
    names.into_iter().filter_map(line).collect()
}

/// The table in `AGENTS.md`, the directory and the lock file name the same
/// skills, and the links of `AGENTS.md` lead somewhere.
pub(crate) fn check() -> Result<(), String> {
    let read = |path: &str| fs::read_to_string(path).map_err(|e| format!("{path}: {e}"));
    let guide = read("AGENTS.md")?;
    let lock = read(LOCK)?;
    let entries = fs::read_dir(DIRECTORY).map_err(|e| format!("{DIRECTORY}: {e}"))?;
    let mut there = BTreeSet::new();
    for entry in entries {
        let entry = entry.map_err(|e| format!("{DIRECTORY}: {e}"))?;
        there.insert(entry.file_name().to_string_lossy().into_owned());
    }
    let mut wrong = differences(&guide, &sources(&lock)?.into_keys().collect(), &there);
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
                lacks(locked, skill, LOCK),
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
        let lock = r#"{"skills": {"a": {"commit": "1", "source": "x/y"}, "b": {}}, "version": 1}"#;
        let skills = sources(lock).unwrap();
        assert_eq!(skills["a"], ("x/y".to_owned(), "1".to_owned()));
        assert_eq!(
            skills.into_keys().collect::<BTreeSet<_>>(),
            set(&["a", "b"])
        );
        assert!(sources("{}").is_err());
    }

    #[test]
    fn an_update_says_what_changed() {
        let skills = |skills: &[(&str, &str)]| -> Sources {
            let of = |&(name, commit): &(&str, &str)| {
                (name.to_owned(), ("x/y".to_owned(), commit.to_owned()))
            };
            skills.iter().map(of).collect()
        };
        let before = skills(&[("a", "0123456789"), ("b", "1"), ("c", "1")]);
        let now = skills(&[("a", "abcdef0123"), ("b", "1"), ("d", "2")]);
        assert_eq!(
            changes(&before, &now),
            [
                "a: 0123456 to abcdef0 of x/y",
                "c: gone from x/y",
                "d: new, 2 of x/y",
            ]
        );
        assert_eq!(changes(&before, &before), Vec::<String>::new());
    }
}
