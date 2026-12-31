// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The work of the workers of a queue, which is to wait: a fixed time for
//! each message, kept to a tenth of a millisecond.

use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use tokio::sync::oneshot;

/// How long the thread that waits for all of it sleeps at least.
const LEAST: Duration = Duration::from_micros(100);

/// Work that takes a fixed time. The runtime's own timer counts in
/// milliseconds, and would make a millisecond of work take up to two.
#[derive(Clone, Debug)]
pub(crate) struct Work {
    takes: Duration,
    /// Everything takes the same time, so what began first is done first.
    begun: mpsc::Sender<(Instant, oneshot::Sender<()>)>,
}

impl Work {
    pub(crate) fn new(takes: Duration) -> Self {
        let (begun, jobs) = mpsc::channel::<(Instant, oneshot::Sender<()>)>();
        thread::spawn(move || {
            for (until, done) in jobs {
                let left = until.saturating_duration_since(Instant::now());
                if !left.is_zero() {
                    // At least so long, for all that is done meanwhile: a
                    // thread that sleeps for each message costs more than
                    // handling it does.
                    thread::sleep(left.max(LEAST));
                }
                let _ = done.send(());
            }
        });
        Self { takes, begun }
    }

    /// Works on one message.
    pub(crate) async fn once(&self) {
        if self.takes.is_zero() {
            return;
        }
        let (done, wait) = oneshot::channel();
        let _ = self.begun.send((Instant::now() + self.takes, done));
        let _ = wait.await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn work_takes_its_time_side_by_side() {
        let work = Work::new(Duration::from_millis(200));
        let began = Instant::now();
        tokio::join!(work.once(), work.once(), work.once());
        assert!(began.elapsed() >= Duration::from_millis(200));
        assert!(began.elapsed() < Duration::from_millis(600), "not in turns");
    }
}
