// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Sans-I/O partition and share-group logic (ADR 0002).
//!
//! Everything here implements [`deras_io::StateMachine`] and does no I/O.
//! Until partitions arrive in M1, the crate holds [`toy`], a reference state
//! machine that drivers and the simulator are tested with.

pub mod toy;
