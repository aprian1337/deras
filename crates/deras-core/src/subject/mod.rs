// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Which stream captures a subject, and which records a subscription reads
//! (PLAN 3, ADR 0007).
//!
//! The names themselves, and the rules for them, are in
//! [`deras_proto::subject`]. This module holds the logic the broker runs
//! with them:
//!
//! - [`SubjectIndex`] maps the patterns each stream captures to the stream,
//!   refuses a pattern that overlaps another stream's, and finds the one stream
//!   that captures a subject, or none, without allocating.

mod index;

pub use index::{Overlap, SubjectIndex};
