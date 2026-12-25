// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The limit on open files, which a node reaches before others do.

use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

/// Raises the limit to the most the process may have. A broker holds a
/// socket for each client and a file for each segment, while the limit most
/// programs get, 1024, is for those that use `select`.
pub(crate) fn raise() {
    let Rlimit { current, maximum } = getrlimit(Resource::Nofile);
    let raised = Rlimit {
        current: maximum,
        maximum,
    };
    if current != maximum
        && let Err(e) = setrlimit(Resource::Nofile, raised)
    {
        crate::log::warn(&format!("cannot raise the limit on open files: {e}"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_node_may_open_all_the_files_it_is_allowed() {
        let Rlimit { maximum, .. } = getrlimit(Resource::Nofile);
        let current = Some(maximum.unwrap_or(1 << 20) - 1);
        let lower = Rlimit { current, maximum };
        setrlimit(Resource::Nofile, lower).unwrap();
        raise();
        assert_eq!(getrlimit(Resource::Nofile).current, maximum);
    }
}
