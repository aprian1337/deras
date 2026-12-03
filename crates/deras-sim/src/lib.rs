// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Deterministic simulation testing for Deras state machines (ADR 0002).
//!
//! A [`Sim`] runs a cluster of [`SimNode`]s on a virtual clock, delivering
//! their messages through a simulated network. Every random choice comes from
//! one seeded generator, so a run is fully determined by its seed: the same
//! seed always produces the same events in the same order and the same
//! [`Sim::trace_hash`]. A failure found with one seed replays exactly.

mod nodes;
pub mod scenario;
mod sim;
mod trace;

pub use sim::{NetFaults, Sim, SimNode};
pub use trace::TraceHash;
