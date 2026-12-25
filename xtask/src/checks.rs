// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Repository rules that cargo, clippy, and cargo-deny do not check.

use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::process::Command;

use serde_json::Value;

/// Crates whose presence means C or C++ is compiled or a native library is linked.
const NATIVE_BUILD_TOOLS: &[&str] = &[
    "bindgen",
    "cc",
    "cmake",
    "cxx-build",
    "nasm-rs",
    "pkg-config",
    "vcpkg",
];

/// The approved exception (ADR 0004): the TLS crypto provider and everything under it.
const NATIVE_ALLOWED: &[&str] = &["aws-lc-rs", "aws-lc-sys", "aws-lc-fips-sys"];

/// The platforms binaries are built for (PLAN 6.2). What a dependency needs
/// elsewhere, such as in a browser, is part of none of them.
const PLATFORMS: &[&str] = &[
    "x86_64-unknown-linux-gnu",
    "aarch64-unknown-linux-gnu",
    "aarch64-apple-darwin",
    "x86_64-pc-windows-msvc",
];

fn metadata() -> Result<Value, String> {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| String::from("cargo"));
    let output = Command::new(cargo)
        .args(["metadata", "--format-version", "1", "--locked"])
        .args(PLATFORMS.iter().flat_map(|p| ["--filter-platform", p]))
        .output()
        .map_err(|e| format!("could not run cargo metadata: {e}"))?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).into_owned());
    }
    serde_json::from_slice(&output.stdout).map_err(|e| format!("cargo metadata: {e}"))
}

fn str_field<'a>(value: &'a Value, key: &str) -> &'a str {
    value.get(key).and_then(Value::as_str).unwrap_or_default()
}

fn array<'a>(value: &'a Value, key: &str) -> &'a [Value] {
    value
        .get(key)
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice)
}

/// Every workspace crate inherits the workspace lints (PLAN 16.6).
pub(crate) fn lints() -> Result<(), String> {
    let meta = metadata()?;
    let members: BTreeSet<&str> = array(&meta, "workspace_members")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    let mut missing = Vec::new();
    for package in array(&meta, "packages") {
        if !members.contains(str_field(package, "id")) {
            continue;
        }
        let path = str_field(package, "manifest_path");
        let manifest = fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
        if !inherits_lints(&manifest) {
            missing.push(str_field(package, "name").to_owned());
        }
    }
    if missing.is_empty() {
        return Ok(());
    }
    Err(format!(
        "these crates do not inherit the workspace lints: {}\nadd this to their Cargo.toml:\n\n[lints]\nworkspace = true",
        missing.join(", ")
    ))
}

fn inherits_lints(manifest: &str) -> bool {
    let mut in_lints = false;
    for line in manifest.lines().map(str::trim) {
        if line.starts_with('[') {
            in_lints = line == "[lints]";
        } else if in_lints && line.replace(' ', "") == "workspace=true" {
            return true;
        }
    }
    false
}

/// Every package that building the workspace compiles for one of
/// [`PLATFORMS`], as `name vVERSION`. The graph of `cargo metadata` alone
/// would also hold what only a feature that tests turn on brings in.
fn shipped() -> Result<BTreeSet<String>, String> {
    let output = Command::new(env!("CARGO"))
        .args(["tree", "--locked", "--workspace", "-e", "normal,build"])
        .args(["--prefix", "none", "--format", "{p}"])
        .args(PLATFORMS.iter().flat_map(|p| ["--target", p]))
        .output()
        .map_err(|e| format!("could not run cargo tree: {e}"))?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).into_owned());
    }
    Ok(String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(|line| line.split(' ').take(2).collect::<Vec<_>>().join(" "))
        .collect())
}

/// No C or C++ in the default build except the crypto provider (ADR 0004).
pub(crate) fn pure_rust() -> Result<(), String> {
    let shipped = shipped()?;
    let meta = metadata()?;
    let packages: HashMap<&str, &Value> = array(&meta, "packages")
        .iter()
        .map(|p| (str_field(p, "id"), p))
        .collect();
    let resolve = meta
        .get("resolve")
        .ok_or("cargo metadata has no resolve graph")?;
    let nodes: HashMap<&str, &Value> = array(resolve, "nodes")
        .iter()
        .map(|n| (str_field(n, "id"), n))
        .collect();

    // Walk normal and build dependencies from every workspace crate; dev-dependencies
    // never reach a shipped binary.
    let mut stack: Vec<(&str, Vec<String>)> = array(&meta, "workspace_members")
        .iter()
        .filter_map(Value::as_str)
        .map(|id| (id, Vec::new()))
        .collect();
    let mut seen = BTreeSet::new();
    let mut offenders = BTreeSet::new();
    while let Some((id, path)) = stack.pop() {
        if !seen.insert(id) {
            continue;
        }
        let Some(package) = packages.get(id) else {
            continue;
        };
        let name = str_field(package, "name");
        if !shipped.contains(&format!("{name} v{}", str_field(package, "version"))) {
            continue;
        }
        let mut path = path;
        path.push(name.to_owned());
        if NATIVE_ALLOWED.contains(&name) {
            continue;
        }
        if NATIVE_BUILD_TOOLS.contains(&name) || package.get("links").is_some_and(|l| !l.is_null())
        {
            offenders.insert(path.join(" -> "));
            continue;
        }
        let Some(node) = nodes.get(id) else { continue };
        for dep in array(node, "deps") {
            let built = array(dep, "dep_kinds").iter().any(|k| {
                k.get("kind")
                    .is_none_or(|kind| kind.is_null() || kind == "build")
            });
            if built {
                stack.push((str_field(dep, "pkg"), path.clone()));
            }
        }
    }
    if offenders.is_empty() {
        return Ok(());
    }
    Err(format!(
        "native code in the default build (ADR 0004), through:\n  {}",
        offenders.into_iter().collect::<Vec<_>>().join("\n  ")
    ))
}

/// Crates that hold state machines, or drive storage only through the
/// `deras-io` traits, which must stay free of I/O (ADR 0002).
const SANS_IO_CRATES: &[&str] = &["deras-core", "deras-meta", "deras-proto", "deras-storage"];

/// Crates a state machine must never reach: runtimes, drivers, the simulator.
const IO_CRATES: &[&str] = &[
    "compio",
    "deras-sim",
    "deras-server",
    "tokio",
    "mio",
    "polling",
    "io-uring",
];

/// State machine crates do not depend on a runtime or the simulator (ADR 0002),
/// so production and simulation run the same code.
///
/// Uses `cargo tree -p`, which resolves features for that crate alone; the
/// workspace-wide graph from `cargo metadata` would include `deras-io/compio`,
/// which only `deras-server` enables.
pub(crate) fn sans_io() -> Result<(), String> {
    let mut offenders = Vec::new();
    for krate in SANS_IO_CRATES {
        let output = Command::new(env!("CARGO"))
            .args([
                "tree",
                "--locked",
                "-p",
                krate,
                "-e",
                "normal,build",
                "--prefix",
                "none",
                "--format",
                "{p}",
            ])
            .output()
            .map_err(|e| format!("could not run cargo tree: {e}"))?;
        if !output.status.success() {
            return Err(format!(
                "cargo tree -p {krate}: {}",
                String::from_utf8_lossy(&output.stderr)
            ));
        }
        let tree = String::from_utf8_lossy(&output.stdout);
        let names: BTreeSet<&str> = tree
            .lines()
            .filter_map(|l| l.split_whitespace().next())
            .collect();
        for name in names {
            if is_io_crate(name) {
                offenders.push(format!("{krate} -> {name}"));
            }
        }
    }
    if offenders.is_empty() {
        return Ok(());
    }
    Err(format!(
        "state machine crates reach I/O crates (ADR 0002):\n  {}",
        offenders.join("\n  ")
    ))
}

fn is_io_crate(name: &str) -> bool {
    IO_CRATES.iter().any(|io| {
        name == *io
            || name
                .strip_prefix(io)
                .is_some_and(|rest| rest.starts_with('-'))
    })
}

#[cfg(test)]
mod tests {
    use super::{inherits_lints, is_io_crate};

    #[test]
    fn recognises_io_crates() {
        assert!(is_io_crate("compio"));
        assert!(is_io_crate("compio-driver"));
        assert!(is_io_crate("deras-sim"));
        assert!(!is_io_crate("deras-io"));
        assert!(!is_io_crate("compiola"));
    }

    #[test]
    fn detects_lint_inheritance() {
        assert!(inherits_lints(
            "[package]\nname = \"a\"\n\n[lints]\nworkspace = true\n"
        ));
        assert!(inherits_lints("[lints]\nworkspace=true"));
        assert!(!inherits_lints("[package]\nname = \"a\"\n"));
        assert!(!inherits_lints("[lints]\n\n[package]\nworkspace = true\n"));
    }
}
