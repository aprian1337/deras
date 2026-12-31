// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Scheduled messages: all of them are published at once, each to come at a
//! time of its own, and what is measured is how late they come.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use deras::{Client, Compression, Delivery, Message, Preset, QueueConsumer};
use tokio::task::JoinSet;

use crate::load::{Outcome, Second, stamp};
use crate::node::Usage;
use crate::queue::{self, Book};
use crate::record::{self, Recorder, Tally, Window};

/// From the start of a run to when the first message is due, for each
/// million of them: time to publish them all.
const LEAD: Duration = Duration::from_secs(60);
/// The least of that.
const LEAST_LEAD: Duration = Duration::from_secs(5);
/// How long the last messages may take.
const DRAIN: Duration = Duration::from_secs(60);
/// Messages under way to the node.
const UNDER_WAY: usize = 10_000;

/// The load of one run.
#[derive(Clone, Debug)]
pub(crate) struct Later {
    pub(crate) url: String,
    pub(crate) stream: String,
    pub(crate) value_bytes: usize,
    pub(crate) messages: u64,
    pub(crate) workers: usize,
    /// The time the messages are spread over.
    pub(crate) window: Duration,
}

/// Nanoseconds since 1970: messages come at a time of day.
fn now() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.map_or(0, nanos)
}

fn nanos(time: Duration) -> u64 {
    u64::try_from(time.as_nanos()).unwrap_or(u64::MAX)
}

impl Later {
    fn lead(&self) -> Duration {
        let thousands = u32::try_from(self.messages / 1000).unwrap_or(u32::MAX);
        (LEAD * thousands / 1000).max(LEAST_LEAD)
    }

    /// When message `number` is due, in milliseconds since `first`.
    fn due_ms(&self, number: u64) -> u64 {
        let all = self.window.as_millis() * u128::from(number) / u128::from(self.messages.max(1));
        u64::try_from(all).unwrap_or(u64::MAX)
    }
}

/// Runs `load`; `usage` says what the node has used so far.
pub(crate) async fn run(load: &Later, usage: impl Fn() -> Usage) -> Result<Outcome, String> {
    let failed = |what: &str, e: &deras::Error| format!("{what}: {e}");
    let connect = async || {
        let client = Client::builder(&load.url)
            .environment(false)
            .connect()
            .await;
        client.map_err(|e| failed("a client could not connect", &e))
    };
    let first_ms = (now() + nanos(load.lead())) / 1_000_000;
    let everything = Window {
        from: 0,
        to: u64::MAX,
    };
    let recorder = || Arc::new(Recorder::new(everything));
    let (reads, settled, acks) = (recorder(), recorder(), recorder());
    let (book, early) = (Arc::new(Book::new()), Arc::new(AtomicU64::new(0)));

    let mut clients = Vec::new();
    let mut working = JoinSet::new();
    for _ in 0..load.workers {
        let client = connect().await?;
        let worker = queue::worker(&client, &load.stream).await;
        let worker = worker.map_err(|e| failed("a consumer could not start", &e))?;
        let desk = Desk {
            book: Arc::clone(&book),
            early: Arc::clone(&early),
            reads: Arc::clone(&reads),
            settled: Arc::clone(&settled),
        };
        working.spawn(work(worker, desk));
        clients.push(client);
    }
    let publisher = connect().await?;
    let mut refused = (0, None);
    let publishing = publish(&publisher, load, first_ms, &acks, &mut refused);
    let started = Instant::now();
    publishing
        .await
        .map_err(|e| failed("a message could not be published", &e))?;
    if now() / 1_000_000 >= first_ms {
        return Err(format!(
            "publishing took {:?}, and the first message was due by then",
            started.elapsed()
        ));
    }
    eprintln!(
        "published {} messages in {:.1?}",
        load.messages,
        started.elapsed()
    );

    let acked = record::window([&*acks]);
    let watched = watch(load, first_ms, acked.records, &reads, usage).await;
    if let Some(Ok(Err(error))) = working.try_join_next() {
        return Err(failed("a consumer stopped", &error));
    }
    working.shutdown().await;
    clients.push(publisher);
    for client in clients {
        let _ = client.close().await;
    }
    let consumed = record::window([&*reads]);
    let lost = acked.records.saturating_sub(consumed.records);
    let mut handled = book.close(record::window([&*settled]), lost);
    handled.early = early.load(Ordering::Relaxed);
    let (seconds, by_second, usage) = watched;
    Ok(Outcome {
        due: load.messages,
        failed: refused.0,
        first_failure: refused.1,
        seconds,
        by_second,
        usage,
        window: load.window,
        kept_up: lost == 0,
        handled: Some(handled),
        acked,
        consumed,
    })
}

/// Publishes every message, and records how long each took.
async fn publish(
    client: &Client,
    load: &Later,
    first_ms: u64,
    acks: &Arc<Recorder>,
    refused: &mut (u64, Option<String>),
) -> Result<(), deras::Error> {
    let producer = client.stream(&load.stream).producer(Preset::HighThroughput);
    let producer = producer.compression(Compression::None).build().await?;
    let mut noise = vec![0; load.value_bytes];
    fastrand::fill(&mut noise);
    let mut under_way = std::collections::VecDeque::with_capacity(UNDER_WAY);
    for number in 0..=load.messages {
        while under_way.len() >= UNDER_WAY || (number == load.messages && !under_way.is_empty()) {
            let Some((sent, delivery)): Option<(u64, Delivery)> = under_way.pop_front() else {
                break;
            };
            match delivery.await {
                Ok(_) => acks.record(sent, now()),
                Err(error) => {
                    refused.0 += 1;
                    refused.1.get_or_insert_with(|| error.to_string());
                }
            }
        }
        if number == load.messages {
            break;
        }
        let due_ms = first_ms + load.due_ms(number);
        noise[..8].copy_from_slice(&(due_ms * 1_000_000).to_le_bytes());
        noise[8..16].copy_from_slice(&number.to_le_bytes());
        let message = Message::new(noise.clone());
        let message = message.deliver_at(UNIX_EPOCH + Duration::from_millis(due_ms));
        let sent = now();
        under_way.push_back((sent, producer.enqueue(message).await?));
    }
    producer.close().await
}

struct Desk {
    book: Arc<Book>,
    early: Arc<AtomicU64>,
    reads: Arc<Recorder>,
    settled: Arc<Recorder>,
}

async fn work(mut worker: QueueConsumer, desk: Desk) -> Result<(), deras::Error> {
    loop {
        let message = worker.recv().await?;
        let at = now();
        let (due, number) = stamp(message.value());
        if desk.book.came(number, at) {
            desk.reads.record(due, at);
            desk.early.fetch_add(u64::from(at < due), Ordering::Relaxed);
        }
        let settling = message.ack();
        let settled = Arc::clone(&desk.settled);
        tokio::spawn(async move {
            if settling.await.is_ok() {
                settled.record(at, now());
            }
        });
    }
}

type Watched = (
    Vec<Second>,
    Vec<(record::Latencies, record::Latencies)>,
    (Usage, Usage),
);

/// Looks once a second until every message came, or is long overdue.
async fn watch(
    load: &Later,
    first_ms: u64,
    messages: u64,
    reads: &Recorder,
    usage: impl Fn() -> Usage,
) -> Watched {
    let (mut seconds, mut by_second) = (Vec::new(), Vec::new());
    let mut came = 0;
    let first = Duration::from_millis(first_ms);
    let until = |time: Duration| time.saturating_sub(Duration::from_nanos(now()));
    tokio::time::sleep(until(first)).await;
    let began = usage();
    let mut ended = began;
    for second in 1.. {
        let at = Duration::from_secs(second);
        tokio::time::sleep(until(first + at)).await;
        let Tally { latencies, records } = record::recent([reads]);
        came += records;
        let measured = at <= load.window + Duration::from_secs(1);
        let used = usage();
        if measured {
            ended = used;
        }
        let share = at.as_secs_f64() / load.window.as_secs_f64();
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            clippy::cast_precision_loss,
            reason = "a number of messages, to show"
        )]
        let due = (messages as f64 * share.min(1.0)) as u64;
        seconds.push(Second {
            at: at.as_secs_f64(),
            measured,
            acked: 0,
            consumed: records,
            backlog: due.saturating_sub(came),
            usage: used,
        });
        by_second.push((record::latencies(), latencies));
        if came >= messages || at > load.window + DRAIN {
            break;
        }
    }
    (seconds, by_second, (began, ended))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages_are_spread_evenly() {
        let mut load = Later {
            url: String::new(),
            stream: String::new(),
            value_bytes: 1024,
            messages: 1_000_000,
            workers: 1,
            window: Duration::from_hours(1),
        };
        assert_eq!(load.due_ms(0), 0);
        assert_eq!(load.due_ms(500_000), 1_800_000);
        assert_eq!(load.lead(), LEAD);
        load.messages = 1000;
        assert_eq!(load.lead(), LEAST_LEAD);
    }
}
