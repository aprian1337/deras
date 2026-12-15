// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The seams between Deras logic and the outside world.
//!
//! Core crates are sans-I/O state machines (ADR 0002): they implement
//! [`StateMachine`], receive time as an [`Instant`], and never touch clocks,
//! threads, files, sockets, or randomness directly. Drivers do that work
//! through the traits in this crate.
//!
//! The default build has no runtime dependency, so a sans-I/O crate that
//! depends on `deras-io` cannot reach a runtime by accident.

mod clock;
#[cfg(feature = "compio")]
pub mod compio;
#[cfg(test)]
mod contract;
mod direct;
mod fs;
pub mod mem;
mod net;
mod rng;
mod sm;
mod time;

pub use clock::{Clock, ManualClock, SystemClock};
pub use direct::{DIRECT_ALIGN, DirectBuf};
pub use fs::{BufResult, File, Fs, OpenMode, Space, is_no_space, write_all_at};
pub use net::{Listener, Network, Stream, write_all};
pub use rng::{Rng, SeededRng};
pub use sm::StateMachine;
pub use time::Instant;
