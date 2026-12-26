// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Models of the protocols of Deras. Each describes who may do what, in
//! any order the network, the disk and the clock allow, and a checker visits
//! every state that can be reached from it (PLAN 10.1).
//!
//! A model shares the transitions with the code it stands for where it can,
//! so that a check covers the code and not a retelling of it.

pub mod consumer_group;
pub mod share_group;
