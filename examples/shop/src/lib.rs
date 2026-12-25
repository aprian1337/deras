// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What the shop's programs share.

use serde::{Deserialize, Serialize};

/// An order of one item, as it is stored in the stream.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Order {
    /// Its number.
    pub id: u64,
    /// Who ordered.
    pub customer: String,
    /// What to ship.
    pub item: String,
}

/// The node to use: `DERAS_SERVERS` if it is set, or the one on this machine.
#[must_use]
pub fn servers() -> String {
    std::env::var("DERAS_SERVERS").unwrap_or_else(|_| "deras://localhost:7400".into())
}
