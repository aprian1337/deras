// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `deras tune`: checks a Linux machine, writes the fixes, and measures the
//! disk (PLAN 5.16).

mod apply;
mod checks;
mod disk;
mod machine;

use std::fmt::Write as _;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use deras_server::io_profile::FILE;
use deras_term::json::document;
use deras_term::{Painter, Style, Table};
use jiff::Timestamp;

use crate::cli::Tune;
use crate::out::{Failed, Out, Outcome};
use apply::Stopped;
use checks::{Finding, Status, findings};
use disk::Plan;
use machine::Machine;

pub(crate) fn run(args: &Tune, out: Out) -> Outcome {
    let here = args.root == Path::new("/");
    if here && !cfg!(target_os = "linux") {
        return Err(Failed::new(
            "deras tune is for Linux servers, and this is another system",
            "run it on the machine a node runs on",
        ));
    }
    check_user(&args.user)?;
    if args.revert {
        let removed = apply::revert(&args.root).map_err(|e| stopped(e, "removed"))?;
        return changed(&args.root, &removed, ["removed"; 2], out);
    }
    let machine = Machine::read(&args.root, &args.data_dir);
    if args.disk {
        return measure(&args.root.join(relative(&args.data_dir)), &machine, out);
    }
    if args.apply {
        let files = apply::files(&machine, &args.user);
        let written = apply::apply(&args.root, &files).map_err(|e| stopped(e, "written"))?;
        return changed(&args.root, &written, ["wrote", "written"], out);
    }
    let found = findings(&machine);
    out.result(&if out.is_json() {
        json(&found)
    } else {
        text(&found, out.painter())
    })
}

/// The name goes into a file whose lines have spaces between their parts.
fn check_user(name: &str) -> Result<(), Failed> {
    let fits = |c: char| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.');
    if !name.is_empty() && !name.starts_with('-') && name.chars().all(fits) {
        return Ok(());
    }
    Err(Failed::usage(
        "--user is not the name of a user",
        "use the name the node runs as, such as deras",
    ))
}

fn relative(path: &Path) -> &Path {
    path.strip_prefix("/").unwrap_or(path)
}

fn stopped(why: Stopped, done: &str) -> Failed {
    match why {
        Stopped::Foreign(path) => Failed::new(
            format!(
                "{} was not written by deras tune, so nothing was {done}",
                path.display()
            ),
            "move that file away, or make its changes by hand",
        ),
        Stopped::Io(path, error) => Failed::new(
            format!("cannot change {}: {error}", path.display()),
            match error.kind() {
                ErrorKind::PermissionDenied => "run it as root, with sudo",
                _ => "run it again once that is solved; it goes on where it stopped",
            },
        ),
    }
}

/// Reports the files that were changed, and how to make the system read them
/// now. What was done to them comes as the text says it and as JSON does.
fn changed(root: &Path, files: &[PathBuf], [did, action]: [&str; 2], out: Out) -> Outcome {
    let named = |path: &PathBuf| match path.strip_prefix(root) {
        Ok(name) => format!("/{}", name.display()),
        Err(_) => path.display().to_string(),
    };
    if out.is_json() {
        return out.result(&document("tune_files", 1, |doc| {
            doc.str("action", action);
            let mut list = doc.array("files");
            for path in files {
                list.str(&named(path));
            }
        }));
    }
    for path in files {
        out.result(&format!("{did} {}\n", out.painter().plain(&named(path))))?;
    }
    out.note(|p| {
        if files.is_empty() {
            return "nothing had to change\n".to_owned();
        }
        format!(
            "restart the machine, or run {} to use it now; limits count from the next login\n",
            p.paint(
                Style::Literal,
                "sudo sysctl --system && sudo udevadm control --reload && sudo udevadm trigger"
            )
        )
    });
    Ok(())
}

fn text(found: &[Finding], painter: Painter) -> String {
    let mut table = Table::new().style(0, Style::Muted);
    for finding in found {
        table.row([
            finding.status.name(),
            &finding.check.replace('_', " "),
            &finding.found,
        ]);
    }
    let mut text = table.render(painter, 0);
    let fixes: Vec<_> = found
        .iter()
        .filter_map(|finding| Some((finding, finding.fix.as_ref()?)))
        .collect();
    if fixes.is_empty() {
        text.push_str("\nthere is nothing to improve\n");
        return text;
    }
    let _ = writeln!(text, "\n{}", painter.paint(Style::Heading, "To improve:"));
    let mut table = Table::new().style(0, Style::Literal);
    for (finding, fix) in &fixes {
        table.row([&finding.check.replace('_', " "), *fix]);
    }
    text.push_str(&table.render(painter, 2));
    let applied: Vec<_> = fixes
        .iter()
        .filter(|(finding, _)| finding.applies)
        .map(|(finding, _)| finding.check.replace('_', " "))
        .collect();
    if !applied.is_empty() {
        let _ = writeln!(
            text,
            "\n{} writes these to files that survive a restart: {}",
            painter.paint(Style::Literal, "sudo deras tune --apply"),
            applied.join(", ")
        );
    }
    text
}

fn json(found: &[Finding]) -> String {
    document("tune", 1, |doc| {
        let count = found.iter().filter(|f| f.status == Status::Improve).count();
        doc.uint("improve", count as u64);
        let mut list = doc.array("checks");
        for finding in found {
            let mut item = list.object();
            item.str("check", finding.check);
            item.str("status", finding.status.name());
            item.str("found", &finding.found);
            item.opt_str("fix", finding.fix.as_deref());
            item.bool("applies", finding.applies);
        }
    })
}

fn measure(data_dir: &Path, machine: &Machine, out: Out) -> Outcome {
    let failed = |what: String| {
        Failed::new(
            format!("cannot measure the disk of {}: {what}", data_dir.display()),
            "name the node's data directory with --data-dir, and run this as the user the node \
             runs as",
        )
    };
    let free = free_bytes(data_dir).map_err(|e| failed(e.to_string()))?;
    let plan = Plan::new(free).map_err(&failed)?;
    let disk = machine.disk.as_ref().map_or_else(
        || "unknown disk".to_owned(),
        |disk| match &disk.model {
            Some(model) => format!("{} ({model})", disk.name),
            None => disk.name.clone(),
        },
    );
    let day = Timestamp::now().strftime("%Y-%m-%d").to_string();
    out.note(|_| {
        "this takes about a minute, and a node that runs here is slower meanwhile\n".into()
    });
    let profile = disk::measure(data_dir, plan, disk, day, |step| {
        out.note(|_| format!("{step}\n"));
    });
    let profile = profile.map_err(|e| failed(e.to_string()))?;
    let path = data_dir.join(FILE);
    let write = || -> std::io::Result<()> {
        let mut file = tempfile::NamedTempFile::new_in(data_dir)?;
        std::io::Write::write_all(&mut file, profile.to_toml().as_bytes())?;
        file.persist(&path)?;
        Ok(())
    };
    write().map_err(|e| failed(e.to_string()))?;
    if out.is_json() {
        return out.result(&document("io_profile", 1, |doc| {
            doc.str("path", &path.display().to_string());
            doc.str("disk", &profile.disk);
            for (name, rate) in [("read", profile.read), ("write", profile.write)] {
                let mut object = doc.object(name);
                object.uint("bytes_per_second", rate.bytes_per_second);
                object.uint("iops", rate.iops);
            }
            doc.uint("sync_us", profile.sync_us);
        }));
    }
    out.result(&format!("{}\n", out.painter().plain(&profile.summary())))?;
    out.note(|p| {
        format!(
            "wrote {}; the node logs it at its next start\n",
            p.plain(&path.display().to_string())
        )
    });
    Ok(())
}

#[cfg(unix)]
fn free_bytes(directory: &Path) -> std::io::Result<u64> {
    let space = rustix::fs::statvfs(directory)?;
    Ok(space.f_bavail.saturating_mul(space.f_frsize))
}

#[cfg(not(unix))]
fn free_bytes(_: &Path) -> std::io::Result<u64> {
    Err(ErrorKind::Unsupported.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn found() -> Vec<Finding> {
        findings(&Machine {
            kernel: Some(((6, 12), "6.12.3".into())),
            filesystem: Some("btrfs".into()),
            swappiness: Some(60),
            swap: Some(true),
            ..Machine::default()
        })
    }

    #[test]
    fn findings_are_a_table_and_a_list_of_fixes() {
        insta::assert_snapshot!(text(&found(), Painter::PLAIN));
        insta::assert_snapshot!(json(&found()));
        let good: Vec<_> = found()
            .into_iter()
            .filter(|finding| finding.fix.is_none())
            .collect();
        assert!(text(&good, Painter::PLAIN).ends_with("\nthere is nothing to improve\n"));
    }

    #[test]
    fn a_disk_has_room_left() {
        let free = free_bytes(&std::env::temp_dir()).unwrap();
        assert!(free > 1 << 20, "{free}");
        assert!(free_bytes(Path::new("/not/there")).is_err());
    }

    #[test]
    fn what_could_not_be_done_comes_with_what_to_do() {
        let fix = |kind: ErrorKind| {
            let failed = stopped(Stopped::Io("/etc/x".into(), kind.into()), "written");
            let Failed::Problem(problem, _) = failed else {
                panic!("it says nothing");
            };
            problem.render(Painter::PLAIN)
        };
        assert!(fix(ErrorKind::PermissionDenied).contains("run it as root"));
        assert!(fix(ErrorKind::StorageFull).contains("run it again"));
    }

    #[test]
    fn a_user_is_a_plain_name() {
        for name in ["deras", "_deras", "svc.deras-1"] {
            assert!(check_user(name).is_ok());
        }
        for name in ["", "a b", "*", "a\n* - nofile 1", "-x", "é"] {
            assert!(check_user(name).is_err(), "{name}");
        }
    }
}
