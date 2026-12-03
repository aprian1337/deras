// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! [`SimNode`] wiring for the state machines in `deras-core`.

use deras_core::toy::{Counter, CounterInput, CounterOutput};
use deras_proto::NodeId;

use crate::SimNode;

impl SimNode for Counter {
    fn tick() -> CounterInput {
        CounterInput::Tick
    }

    fn route(from: NodeId, output: CounterOutput) -> Option<(NodeId, CounterInput)> {
        match output {
            CounterOutput::Gossip { to, counts } => {
                Some((to, CounterInput::Gossip { from, counts }))
            }
        }
    }
}
