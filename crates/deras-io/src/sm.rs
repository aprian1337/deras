// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use crate::Instant;

/// Deterministic logic driven entirely by its inputs (ADR 0002).
///
/// A driver feeds inputs (client requests, peer messages, ticks, I/O
/// completions) and executes the outputs (replies, peer messages, I/O and
/// timer requests). The production runtime and the simulator are two drivers
/// of the same implementations.
///
/// # Determinism
///
/// Implementations must be deterministic: the same initial state, followed by
/// the same sequence of `(now, input)` pairs, must produce the same outputs in
/// the same order and the same final state. In particular, an implementation
///
/// - reads time only from `now`, never from a clock;
/// - draws randomness only from a generator it owns and seeds from its inputs;
/// - performs no I/O and spawns no threads;
/// - does not iterate over hash maps with per-process random seeds when the
///   order can affect outputs.
///
/// `now` never goes backwards between calls on the same instance.
///
/// ```
/// use deras_io::{Instant, StateMachine};
///
/// /// Echoes every input it receives.
/// struct Echo;
///
/// impl StateMachine for Echo {
///     type Input = u32;
///     type Output = u32;
///
///     fn step(&mut self, _now: Instant, input: u32, out: &mut Vec<u32>) {
///         out.push(input);
///     }
/// }
///
/// let mut out = Vec::new();
/// Echo.step(Instant::ZERO, 7, &mut out);
/// assert_eq!(out, [7]);
/// ```
pub trait StateMachine {
    /// Everything the state machine reacts to.
    type Input;

    /// Everything the state machine asks its driver to do.
    type Output;

    /// Applies one input at time `now`, appending any outputs to `out`.
    ///
    /// `out` may already hold outputs from earlier steps; implementations
    /// only append to it.
    fn step(&mut self, now: Instant, input: Self::Input, out: &mut Vec<Self::Output>);
}
