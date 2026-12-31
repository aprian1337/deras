// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Sans-I/O partition and share-group logic (ADR 0002).
//!
//! Nothing here does I/O. State machines implement [`deras_io::StateMachine`];
//! until partitions arrive in M1, the crate holds [`toy`], a reference state
//! machine that drivers and the simulator are tested with. [`subject`] holds
//! the subject index and filter that streams and reads use.

pub mod cut;
pub mod members;
pub mod share;
pub mod subject;
pub mod toy;
