// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The tutorial "Your first worker" shows these programs as they are, and
//! what it says they print is what they print.

#![cfg(unix)]

use std::error::Error;
use std::fs;
use std::io::{BufRead as _, BufReader};
use std::path::Path;
use std::process::{Command, Stdio};

use deras_embedded::Broker;

const TUTORIAL: &str = include_str!("../../../site/content/docs/get-started/first-worker.md");

/// The code blocks of the tutorial: what follows the fence, and the code.
fn blocks() -> Vec<(&'static str, &'static str)> {
    TUTORIAL
        .split("\n```")
        .skip(1)
        .step_by(2)
        .filter_map(|block| block.split_once('\n'))
        .collect()
}

/// What the tutorial says `command` prints.
fn printed(command: &str) -> &'static str {
    let blocks = blocks();
    let at = blocks.iter().position(|(_, code)| *code == command);
    let next = at.and_then(|at| blocks.get(at + 1));
    next.map_or("", |(_, output)| output)
}

#[test]
fn the_tutorial_shows_the_files_of_this_directory() -> Result<(), Box<dyn Error>> {
    let mut files = 0;
    for (info, code) in blocks() {
        let Some(file) = info.strip_prefix("rust title=\"") else {
            continue;
        };
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(file.trim_end_matches('"'));
        let source = fs::read_to_string(&path)?;
        let (_, source) = source
            .split_once("\n\n")
            .ok_or("nothing after the license")?;
        assert_eq!(source.trim_end(), code, "{}", path.display());
        files += 1;
    }
    assert_eq!(files, 4);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn the_programs_do_what_the_tutorial_says() -> Result<(), Box<dyn Error>> {
    let broker = Broker::start().await?;
    let welcome = Command::new(env!("CARGO_BIN_EXE_welcome"))
        .env("DERAS_SERVERS", broker.url())
        .output()?;
    let shown = String::from_utf8(welcome.stdout)?;
    assert_eq!(shown.trim_end(), printed("cargo run --bin welcome"));

    let mut work = Command::new(env!("CARGO_BIN_EXE_work"))
        .env("DERAS_SERVERS", broker.url())
        .stdout(Stdio::piped())
        .spawn()?;
    let expected = printed("cargo run --bin work");
    let count = expected.lines().count();
    let mut lines = BufReader::new(work.stdout.take().ok_or("no output")?).lines();
    let mut shown = Vec::new();
    // The last line comes once it is stopped.
    for line in lines.by_ref().take(count - 1) {
        shown.push(line?);
    }
    let stop = format!("kill -s INT {}", work.id());
    assert!(Command::new("sh").args(["-c", &stop]).status()?.success());
    assert!(work.wait()?.success());
    for line in lines {
        shown.push(line?);
    }
    assert_eq!(shown.last().map(String::as_str), expected.lines().last());
    // Several are handled at a time, so their lines have no order.
    let mut expected: Vec<_> = expected.lines().collect();
    expected.sort_unstable();
    shown.sort_unstable();
    assert_eq!(shown, expected);

    let emails = broker.queue("emails").await?;
    assert_eq!(emails.describe().await?.backlog(), 0);
    let dead = emails.dead_letters().list(10).await?;
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].reason_text.as_deref(), Some("no address"));
    Ok(())
}
