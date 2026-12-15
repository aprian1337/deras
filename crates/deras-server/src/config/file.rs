// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Reads the TOML configuration file into a [`Config`], keeping the line of
//! every value so a message can point at it.

use toml::Spanned;
use toml::de::{DeTable, DeValue};

use super::options::{Kind, OPTIONS, by_key};
use super::{Config, ConfigFile, MAX_QUOTED, Problem, Source, apply, cut, suggest};

/// Applies every key of `file` to `config`, recording each problem.
pub(super) fn apply_file(config: &mut Config, file: &ConfigFile, problems: &mut Vec<Problem>) {
    match DeTable::parse(&file.text) {
        Ok(root) => {
            // Tables iterate in key order; report in the order of the file.
            let mut found = Vec::new();
            walk(config, file, root.get_ref(), "", &mut found);
            found.sort_by_key(|problem| match &problem.source {
                Some(Source::File { line, .. }) => *line,
                Some(Source::Default | Source::Env(_) | Source::Flag(_)) | None => 0,
            });
            problems.extend(found);
        }
        Err(e) => problems.push(Problem {
            option: None,
            source: Some(Source::File {
                path: file.path.clone(),
                line: e.span().map_or(1, |span| line_of(&file.text, span.start)),
            }),
            what: format!("the file is not valid TOML: {}", e.message()),
            fix: String::from("correct the TOML syntax at that line"),
        }),
    }
}

/// Visits a table whose keys start with `prefix`. Option keys have at most
/// one dot, so this goes one table deep and no further.
fn walk(
    config: &mut Config,
    file: &ConfigFile,
    table: &DeTable<'_>,
    prefix: &str,
    problems: &mut Vec<Problem>,
) {
    for (key, value) in table {
        let full = format!("{prefix}{}", key.get_ref());
        let source = Source::File {
            path: file.path.clone(),
            line: line_of(&file.text, key.span().start),
        };
        // `runtime.shards` is the key `shards` in the table `runtime`, but the
        // quoted `"runtime.shards"` is one key with a dot in its name. Taking
        // it for the option would let a file set one option twice, which TOML
        // forbids, with the winner decided by key order.
        if key.get_ref().contains('.') {
            let fix = match by_key(&full) {
                Some(spec) => match spec.section() {
                    Some(section) => format!(
                        "remove the quotes, as in `{}`, or write `{}` under `[{section}]`",
                        spec.key,
                        spec.name()
                    ),
                    None => format!("remove the quotes, as in `{}`", spec.key),
                },
                None => {
                    String::from("remove it; `deras-server config reference` lists every option")
                }
            };
            problems.push(Problem {
                option: Some(cut(&full, MAX_QUOTED)),
                source: Some(source),
                what: String::from("a quoted key with a dot names no option"),
                fix,
            });
            continue;
        }
        if let Some(spec) = by_key(&full) {
            let result = text_of(value, spec.kind)
                .map_err(|found| Problem {
                    option: Some(full.clone()),
                    source: Some(source.clone()),
                    what: format!("expected a {}, found {found}", spec.kind.name()),
                    fix: format!("set it to {}", spec.expected),
                })
                .and_then(|text| apply(config, spec, &text, source));
            if let Err(problem) = result {
                problems.push(problem);
            }
            continue;
        }
        let section = format!("{full}.");
        if let (true, DeValue::Table(inner)) = (prefix.is_empty(), value.get_ref())
            && OPTIONS.iter().any(|spec| spec.key.starts_with(&section))
        {
            walk(config, file, inner, &section, problems);
            continue;
        }
        let fix = match suggest(&full, OPTIONS.iter().map(|s| s.key)) {
            Some(known) => format!("rename it to `{known}`, or remove it"),
            None => String::from("remove it; `deras-server config reference` lists every option"),
        };
        problems.push(Problem {
            option: Some(cut(&full, MAX_QUOTED)),
            source: Some(source),
            what: String::from("unknown option"),
            fix,
        });
    }
}

/// The text of a value of the kind an option takes, or a description of what
/// was found instead.
fn text_of(value: &Spanned<DeValue<'_>>, kind: Kind) -> Result<String, &'static str> {
    match (value.get_ref(), kind) {
        (DeValue::String(text), Kind::String | Kind::IntegerOrAuto) => Ok(text.to_string()),
        (DeValue::Integer(int), Kind::Integer | Kind::IntegerOrAuto) => {
            // The option parses the decimal text, so every radix ends up there.
            i128::from_str_radix(int.as_str(), int.radix())
                .map(|n| n.to_string())
                .map_err(|_| "an integer that does not fit")
        }
        (DeValue::String(_), Kind::Integer) => Err("a string"),
        (DeValue::Integer(_), Kind::String) => Err("an integer"),
        (DeValue::Float(_), _) => Err("a float"),
        (DeValue::Boolean(_), _) => Err("a boolean"),
        (DeValue::Datetime(_), _) => Err("a date or time"),
        (DeValue::Array(_), _) => Err("an array"),
        (DeValue::Table(_), _) => Err("a table"),
    }
}

/// The 1-based line that byte `offset` of `text` is on.
fn line_of(text: &str, offset: usize) -> usize {
    let end = offset.min(text.len());
    // One more piece than there are line breaks before the offset.
    text.as_bytes()[..end].split(|&b| b == b'\n').count()
}
