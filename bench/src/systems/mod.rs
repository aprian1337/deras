// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The systems: how each server is set up, and how its client sends and
//! reads.

pub mod deras;
pub mod iggy;
pub mod kafka;
pub mod nats;
pub mod pulsar;
pub mod quorum;
pub mod rabbitmq;
pub mod redis;
pub mod rocketmq;

use std::collections::VecDeque;
use std::fmt::Display;
use std::future::Future;
use std::time::{Duration, Instant};

use tokio::sync::mpsc;

use crate::load::Answers;

/// Messages a worker of a queue holds, where its client can say so, so that
/// it never waits for the network.
pub const PREFETCH: u32 = 256;

/// How safe a record is once it is acknowledged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Safety {
    /// It is on the disk.
    Synced,
    /// The server has it, and the disk gets it a moment later.
    Relaxed,
}

/// How a system is used in one run.
#[derive(Clone, Copy, Debug)]
pub struct Use {
    pub safety: Safety,
    pub partitions: u32,
    pub value_bytes: usize,
    /// Whether clients are set up for the lowest latency, or to send all
    /// they can.
    pub low_latency: bool,
    /// Whether it is a queue, whose messages go to whichever worker is free.
    pub queue: bool,
    /// Messages that will wait, for a system that has to be told how many to
    /// keep.
    pub backlog: u64,
}

/// How long to wait before trying again. It is short, because how soon a
/// server is back is measured with it.
pub const AGAIN: Duration = Duration::from_millis(25);

/// Tries `connect` until it works, because a server opens its port before
/// it is ready.
pub async fn patiently<T, E: Display, F: Future<Output = Result<T, E>>>(
    mut connect: impl FnMut() -> F,
) -> Result<T, String> {
    let started = Instant::now();
    loop {
        let tried = tokio::time::timeout(Duration::from_secs(10), connect()).await;
        let error = match tried {
            Ok(Ok(done)) => return Ok(done),
            Ok(Err(error)) => error.to_string(),
            Err(_) => "no answer".to_owned(),
        };
        if started.elapsed() > Duration::from_secs(90) {
            return Err(error);
        }
        tokio::time::sleep(AGAIN).await;
    }
}

/// Waits for answers that come in the order the records went out, each of
/// which is a future.
pub struct InOrder<F> {
    queue: mpsc::UnboundedSender<(u64, F)>,
}

impl<F, T, E> InOrder<F>
where
    F: Future<Output = Result<T, E>> + Send + Unpin + 'static,
    T: Send,
    E: Display + Send,
{
    pub fn new(answers: Answers) -> Self {
        // Bounded by what a producer may have under way.
        let (queue, mut coming) = mpsc::unbounded_channel::<(u64, F)>();
        tokio::spawn(async move {
            let mut some = Vec::new();
            let mut acked = Vec::new();
            while coming.recv_many(&mut some, 256).await > 0 {
                let mut waiting: VecDeque<_> = some.drain(..).collect();
                while let Some((due, mut answer)) = waiting.pop_front() {
                    let mut now = std::pin::pin!(&mut answer);
                    // What is there already is counted at once with the rest.
                    let ready =
                        std::future::poll_fn(|cx| std::task::Poll::Ready(now.as_mut().poll(cx)));
                    let done = match ready.await {
                        std::task::Poll::Ready(done) => done,
                        std::task::Poll::Pending => {
                            answers.acked(&acked);
                            acked.clear();
                            answer.await
                        }
                    };
                    match done {
                        Ok(_) => acked.push(due),
                        Err(error) => answers.failed(1, error),
                    }
                }
                answers.acked(&acked);
                acked.clear();
            }
        });
        Self { queue }
    }

    pub fn push(&self, due: u64, answer: F) {
        let _ = self.queue.send((due, answer));
    }
}
