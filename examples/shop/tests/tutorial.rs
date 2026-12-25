// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The tutorial "Your first Rust program" shows these programs as they are,
//! and what it says they print is what they print.

use std::error::Error;
use std::fs;
use std::path::Path;
use std::process::Command;

use deras_embedded::Broker;

const TUTORIAL: &str = include_str!("../../../site/content/docs/get-started/rust-program.md");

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
fn the_tutorial_shows_these_files() -> Result<(), Box<dyn Error>> {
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
    let dir = tempfile::tempdir()?;
    let run = |program: &str| -> Result<String, Box<dyn Error>> {
        let output = Command::new(program)
            .env("DERAS_SERVERS", broker.url())
            .current_dir(dir.path())
            .output()?;
        let errors = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{program}: {errors}");
        Ok(String::from_utf8(output.stdout)?)
    };
    let (place, ship) = (env!("CARGO_BIN_EXE_place"), env!("CARGO_BIN_EXE_ship"));

    assert_eq!(run(place)?.trim_end(), printed("cargo run --bin place"));
    // Partitions are read side by side, so only a customer's orders have an
    // order between them.
    let sorted = |text: &str| {
        let mut lines: Vec<_> = text.lines().map(str::to_owned).collect();
        lines.sort();
        lines
    };
    let shipped = run(ship)?;
    assert_eq!(sorted(&shipped), sorted(printed("cargo run --bin ship")));
    assert!(shipped.find("lamp") < shipped.find("desk"), "{shipped}");
    assert_eq!(run(ship)?, "nothing left to ship\n");

    run(place)?;
    assert_eq!(
        run(ship)?.lines().count(),
        4,
        "the new orders and no others"
    );
    Ok(())
}
