// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The node a run crashes when it is not given a binary: all of
//! `deras-server`, on the file system the run asks for.

use std::path::PathBuf;
use std::process::ExitCode;

use deras_io::compio::CompioFs;
use deras_server::Disk;
use deras_storage::LogConfig;

use crate::args::Args;
use crate::sync::{Changed, Changes, FsArgs};

/// The file system of every shard.
#[derive(Clone)]
struct Layered {
    data: PathBuf,
    changes: Changes,
}

impl Disk for Layered {
    type Fs = Changed<CompioFs>;

    fn open(&self) -> Self::Fs {
        self.changes.over(CompioFs::new(&self.data))
    }

    /// Small segments and frequent recovery points, so that a run of a few
    /// megabytes crosses segment rolls and deletions too.
    fn log(&self) -> LogConfig {
        let mut config = LogConfig::DEFAULT;
        config.segment.limits.max_batch_len = 64 << 10;
        config.segment.max_segment_bytes = 256 << 10;
        config.segment.preallocate_bytes = 64 << 10;
        config.segment.index_interval_bytes = 4 << 10;
        config.checkpoint_bytes = 32 << 10;
        config
    }
}

/// Serves with the arguments after `serve`: those of the file system, then
/// `--`, then those of `deras-server`.
pub(crate) fn main(args: &[String]) -> Result<ExitCode, String> {
    let at = args.iter().position(|a| a == "--");
    let (fs, server) = args.split_at(at.unwrap_or(args.len()));
    let mut fs = Args::parse(fs)?;
    let data = fs.path("data")?;
    let changes = FsArgs::parse(&mut fs)?.open(&data)?;
    fs.finish()?;
    let server = server.iter().skip(1).map(Into::into);
    Ok(deras_server::main_on(server, |data| Layered {
        data,
        changes,
    }))
}
