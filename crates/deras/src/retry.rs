// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! When to try again: delays with jitter, and a budget for the whole client
//! (PLAN 16.3).

use std::sync::Mutex;
use std::time::Duration;

use tokio::time::Instant;

use crate::lock;

/// Retries a client may have ahead of its successes.
const BUDGET: f64 = 1000.0;
/// Retries that come back every second, so that a client that was starved
/// by a long outage is not stuck once it ends.
const REFILL_PER_SECOND: f64 = 20.0;

/// Capped exponential delays with full jitter: each lies between nothing
/// and a bound that doubles from `min` to `max`.
#[derive(Clone, Debug)]
pub(crate) struct Backoff {
    min: Duration,
    max: Duration,
    failures: u32,
}

impl Backoff {
    pub(crate) const fn new((min, max): (Duration, Duration)) -> Self {
        Self {
            min,
            max,
            failures: 0,
        }
    }

    pub(crate) const fn reset(&mut self) {
        self.failures = 0;
    }

    /// The bound of the next delay.
    fn bound(&self) -> Duration {
        self.min
            .saturating_mul(1_u32.checked_shl(self.failures).unwrap_or(u32::MAX))
            .min(self.max)
    }

    /// The delay before the next try, at least `at_least`, which is what a
    /// server that refused the last one asked for.
    pub(crate) fn next(&mut self, at_least: Option<Duration>) -> Duration {
        let bound = self.bound();
        self.failures = self.failures.saturating_add(1);
        let delay = bound.mul_f64(fastrand::f64());
        match at_least {
            Some(least) => least.min(self.max).saturating_add(delay),
            None => delay,
        }
    }
}

/// The client's retry budget: retries spend it and successes earn it back,
/// so the client cannot multiply the load of a server in trouble.
#[derive(Debug)]
pub(crate) struct Budget {
    state: Mutex<(f64, Instant)>,
}

impl Budget {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new((BUDGET, Instant::now())),
        }
    }

    /// Takes one retry, or returns how long until there is one.
    pub(crate) fn spend(&self) -> Result<(), Duration> {
        let mut state = lock(&self.state);
        let now = Instant::now();
        let elapsed = now.saturating_duration_since(state.1).as_secs_f64();
        state.0 = (state.0 + elapsed * REFILL_PER_SECOND).min(BUDGET);
        state.1 = now;
        if state.0 >= 1.0 {
            state.0 -= 1.0;
            Ok(())
        } else {
            Err(Duration::from_secs_f64((1.0 - state.0) / REFILL_PER_SECOND))
        }
    }

    /// One request succeeded.
    pub(crate) fn earn(&self) {
        let mut state = lock(&self.state);
        state.0 = (state.0 + 1.0).min(BUDGET);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);

    #[test]
    fn delays_double_up_to_the_longest() {
        let mut backoff = Backoff::new((100 * MS, 450 * MS));
        let mut bounds = Vec::new();
        for _ in 0..4 {
            let bound = backoff.bound();
            bounds.push(bound.as_millis());
            assert!(backoff.next(None) <= bound);
        }
        assert_eq!(bounds, [100, 200, 400, 450]);
        backoff.failures = 40;
        assert_eq!(backoff.bound(), 450 * MS);
        backoff.reset();
        assert_eq!(backoff.bound(), 100 * MS);
    }

    #[test]
    fn a_server_that_names_a_delay_is_given_it() {
        let mut backoff = Backoff::new((10 * MS, 1000 * MS));
        let delay = backoff.next(Some(200 * MS));
        assert!(delay >= 200 * MS && delay <= 210 * MS, "{delay:?}");
        // A server cannot make a client wait past its own longest delay.
        assert!(backoff.next(Some(Duration::from_hours(1))) <= 1020 * MS);
    }

    #[tokio::test(start_paused = true)]
    async fn the_budget_runs_out_and_comes_back() {
        let budget = Budget::new();
        for _ in 0..1000 {
            assert_eq!(budget.spend(), Ok(()));
        }
        let wait = budget.spend().unwrap_err();
        assert_eq!(wait.as_millis(), 50);
        tokio::time::advance(20 * MS).await;
        let wait = budget.spend().unwrap_err();
        assert!(wait > 29 * MS && wait < 31 * MS, "{wait:?}");
        budget.earn();
        assert_eq!(budget.spend(), Ok(()));
        assert!(budget.spend().is_err());
        tokio::time::advance(Duration::from_secs(1)).await;
        for _ in 0..20 {
            assert_eq!(budget.spend(), Ok(()));
        }
        assert!(budget.spend().is_err());
        tokio::time::advance(Duration::from_hours(1)).await;
        assert_eq!(budget.spend(), Ok(()));
        assert!(
            (lock(&budget.state).0 - 999.0).abs() < 0.001,
            "it never holds more than it started with"
        );
    }
}
