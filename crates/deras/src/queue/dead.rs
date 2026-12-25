// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The dead letters of a queue: messages it gave up on, which its server
//! copies to the stream `<stream>.dlq`. A subscription of that stream, named
//! as the queue's, remembers which of them were dealt with.

use std::collections::{BTreeMap, VecDeque};
use std::str::FromStr;

use deras_proto::Offset;
use deras_proto::error::ErrorCode;

use super::{Queue, QueueConsumerBuilder, QueueMessage};
use crate::admin::Admin;
use crate::client::Stream;
use crate::config::Preset;
use crate::consumer::{Positions, Start};
use crate::message::{Message, Record};
use crate::producer::Delivery;
use crate::subscription::SubscriptionMode;
use crate::{ByteSize, Error};

/// Ends the name of the stream that holds the dead letters of another.
const SUFFIX: &str = ".dlq";

/// Begins the name of every header a dead letter gets.
const ORIGIN: &str = "x-deras-origin-";

/// Dead letters given back at a time, before the next wait for theirs.
const AT_ONCE: usize = 256;
/// Dead letters held at once: so many on their way, and as many read ahead.
const MOST_HELD: u32 = 512;

/// A message that a queue gave up on.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct DeadLetter {
    /// The copy, with the message's own key, value, subject and headers, and
    /// those that say where it came from.
    pub record: Record,
    /// The stream it was published to.
    pub stream: String,
    /// The number of its partition there.
    pub partition: u32,
    /// Its offset there.
    pub offset: Offset,
    /// The subscription that gave it up.
    pub subscription: String,
    /// How often it was delivered.
    pub deliveries: u32,
    /// `rejected`, `max_deliveries` or `expired`.
    pub reason: String,
    /// What the consumer said when it rejected it.
    pub reason_text: Option<String>,
}

impl DeadLetter {
    /// Reads a record of a dead-letter stream, or `None` for one that
    /// somebody else wrote there.
    #[must_use]
    pub fn read(record: &Record) -> Option<Self> {
        let text = |name: &str| {
            let value = record.header(&format!("{ORIGIN}{name}"))?;
            std::str::from_utf8(value).ok()
        };
        Some(Self {
            stream: text("stream")?.to_owned(),
            partition: number(text("partition")?)?,
            offset: Offset::new(number(text("offset")?)?),
            subscription: text("subscription")?.to_owned(),
            deliveries: number(text("deliveries")?)?,
            reason: text("reason")?.to_owned(),
            reason_text: text("reason-text").map(str::to_owned),
            record: record.clone(),
        })
    }

    /// The message as it was published, without what being a dead letter
    /// added.
    #[must_use]
    pub fn message(&self) -> Message {
        let record = &self.record;
        let mut message = Message::of(record.value_bytes()).subject(record.subject());
        if let Some(key) = record.key() {
            message = message.key(key.to_vec());
        }
        for (name, value) in record.headers() {
            if !name.starts_with(ORIGIN) {
                message = message.header(name, value.to_vec());
            }
        }
        message
    }
}

fn number<T: FromStr>(text: &str) -> Option<T> {
    text.parse().ok()
}

/// The dead letters of a queue that nobody dealt with yet, from
/// [`Queue::dead_letters`].
///
/// ```
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let broker = deras_embedded::Broker::start().await?;
/// # let client = broker.client().await?;
/// let jobs = client.queue("jobs");
/// # jobs.create().await?;
/// # jobs.publish(&1).await?;
/// # let mut consumer = jobs.consumer().build().await?;
/// # consumer.recv().await?.reject("it makes no sense").await?;
/// # consumer.close().await;
/// # while client.admin().describe_stream("jobs.dlq").await?.partitions[0].end_offset.get() == 0 {}
/// for letter in jobs.dead_letters().list(10).await? {
///     println!("{}: {:?}", letter.reason, letter.reason_text);
/// }
/// // The handler is fixed, so give it another go.
/// assert_eq!(jobs.dead_letters().redrive().await?, 1);
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct DeadLetters {
    origin: Stream,
    subscription: String,
}

impl DeadLetters {
    pub(super) fn new(queue: &Queue) -> Self {
        Self {
            origin: queue.stream.clone(),
            subscription: queue.subscription.clone(),
        }
    }

    /// The stream that holds them, along with those of other subscriptions.
    /// It keeps them after they were dealt with, for as long as its own
    /// retention says.
    #[must_use]
    pub fn stream(&self) -> Stream {
        let name = format!("{}{SUFFIX}", self.origin.name());
        self.origin.client().stream(name)
    }

    /// The oldest ones, up to `most`.
    ///
    /// # Errors
    ///
    /// Why they cannot be read.
    pub async fn list(&self, most: usize) -> Result<Vec<DeadLetter>, Error> {
        let mut letters = Vec::new();
        let Some(ends) = self.waiting().await? else {
            return Ok(letters);
        };
        let positions: Positions = ends.iter().map(|(&at, ends)| (at, ends.from)).collect();
        let consumer = self.stream().consumer().start(Start::Earliest);
        let mut consumer = consumer
            .partitions(ends.keys().copied())
            .positions(positions)
            .build()
            .await?;
        while letters.len() < most && !reached(&ends, |at| consumer.positions().get(at)) {
            let record = consumer.recv().await?;
            let end = ends.get(&record.partition());
            if end.is_some_and(|end| record.offset() < end.to) {
                letters.extend(self.mine(&record));
            }
        }
        Ok(letters)
    }

    /// Publishes those that are there now to their stream again, the oldest
    /// first, and returns how many. Each is a new message then, for every
    /// subscription of the stream.
    ///
    /// If this is interrupted, a few may be published again the next time.
    ///
    /// # Errors
    ///
    /// Why one was not published. Those before it were, and the next call
    /// goes on with it. `subscription_in_use` while somebody else does this.
    pub async fn redrive(&self) -> Result<u64, Error> {
        self.redrive_up_to(u64::MAX).await
    }

    /// As [`redrive`](Self::redrive), but at most the `most` oldest ones.
    ///
    /// # Errors
    ///
    /// As for [`redrive`](Self::redrive).
    pub async fn redrive_up_to(&self, most: u64) -> Result<u64, Error> {
        let Some(ends) = self.waiting().await? else {
            return Ok(0);
        };
        let producer = self.origin.producer(Preset::Default).build().await?;
        let mut consumer = self.reader().build().await?;
        let mut done = BTreeMap::new();
        let mut on_the_way: VecDeque<(QueueMessage, Option<Delivery>)> = VecDeque::new();
        let (mut taken, mut published) = (0, 0);
        loop {
            let read_all = taken == most || reached(&ends, |at| done.get(&at).copied());
            if on_the_way.len() >= AT_ONCE || read_all {
                let Some((message, delivery)) = on_the_way.pop_front() else {
                    break;
                };
                if let Some(delivery) = delivery {
                    delivery.await?;
                    published += 1;
                }
                message.ack().await?;
                continue;
            }
            let message = consumer.recv().await?;
            let (partition, offset) = (message.record().partition(), message.record().offset());
            if ends.get(&partition).is_none_or(|end| offset >= end.to) {
                // It came after this began.
                done.insert(partition, offset);
                message.release().await?;
                continue;
            }
            let delivery = match self.mine(message.record()) {
                Some(letter) => {
                    taken += 1;
                    Some(producer.enqueue(letter.message()).await?)
                }
                None => None,
            };
            done.insert(partition, Offset::new(offset.get() + 1));
            on_the_way.push_back((message, delivery));
        }
        consumer.close().await;
        producer.close().await?;
        Ok(published)
    }

    /// Has those that are there now count as dealt with. The stream of dead
    /// letters keeps them.
    ///
    /// # Errors
    ///
    /// Why that cannot be noted.
    pub async fn dismiss(&self) -> Result<(), Error> {
        if self.waiting().await?.is_none() {
            return Ok(());
        }
        let (admin, stream) = (self.admin(), self.stream());
        // Nothing is remembered before there is a subscription for it.
        let start = self.reader().start(Start::Latest).build().await?;
        start.close().await;
        admin
            .purge_subscription(stream.name(), &self.subscription, Start::Latest)
            .await
            .map(drop)
    }

    fn admin(&self) -> Admin {
        self.origin.client().admin()
    }

    /// Reads them in order, and as the only one.
    fn reader(&self) -> QueueConsumerBuilder {
        let queue = Queue {
            stream: self.stream(),
            subscription: self.subscription.clone(),
        };
        queue
            .consumer()
            .mode(SubscriptionMode::Exclusive)
            .start(Start::Earliest)
            // They end here, however often one is looked at.
            .dead_letter(false)
            .setting("max_deliveries", "-1")
            .max_in_flight(MOST_HELD)
            .max_in_flight_bytes(ByteSize::mib(16))
    }

    fn mine(&self, record: &Record) -> Option<DeadLetter> {
        DeadLetter::read(record).filter(|letter| letter.subscription == self.subscription)
    }

    /// What is there on each partition, or `None` if there is nothing.
    async fn waiting(&self) -> Result<Option<BTreeMap<u32, Waiting>>, Error> {
        let (admin, stream) = (self.admin(), self.stream());
        let info = match admin.describe_stream(stream.name()).await {
            Ok(info) => info,
            Err(error) if error.code() == Some(ErrorCode::UNKNOWN_STREAM) => {
                // None if the queue never had any, and an error if there is
                // no such queue.
                admin
                    .describe_subscription(self.origin.name(), &self.subscription)
                    .await?;
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let known = admin
            .describe_subscription(stream.name(), &self.subscription)
            .await;
        let known = match known {
            Ok(known) => known.partitions,
            Err(error) if error.code() == Some(ErrorCode::UNKNOWN_SUBSCRIPTION) => Vec::new(),
            Err(error) => return Err(error),
        };
        let waiting: BTreeMap<_, _> = info
            .partitions
            .iter()
            .map(|partition| {
                let known = known.iter().find(|known| known.index == partition.index);
                let from = known.map_or(Offset::ZERO, |known| known.oldest_offset);
                let waiting = Waiting {
                    from: from.max(partition.start_offset),
                    to: partition.end_offset,
                };
                (partition.index, waiting)
            })
            .filter(|(_, waiting)| waiting.from < waiting.to)
            .collect();
        Ok(Some(waiting).filter(|waiting| !waiting.is_empty()))
    }
}

/// The dead letters of one partition that nobody dealt with.
#[derive(Clone, Copy, Debug)]
struct Waiting {
    from: Offset,
    /// The offset after the last.
    to: Offset,
}

/// Whether every partition is read to its end.
fn reached(ends: &BTreeMap<u32, Waiting>, at: impl Fn(u32) -> Option<Offset>) -> bool {
    ends.iter()
        .all(|(&partition, end)| at(partition).is_some_and(|at| at >= end.to))
}
