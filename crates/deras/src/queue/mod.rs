// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Queues: messages that are handed out one by one and settled.

mod balance;
mod batch;
mod consumer;
mod dead;
mod desk;
mod fates;
mod focus;
mod message;
mod run;
mod search;
mod shelf;
mod station;

use deras_proto::error::ErrorCode;

pub use consumer::{QueueConsumer, QueueConsumerBuilder, QueueMetrics, StopHandle};
pub use dead::{DeadLetter, DeadLetters};
pub use message::{
    FromMessage, IntoOutcome, IntoOutcomes, Outcome, Outcomes, QueueMessage, Settling,
};
pub(crate) use station::Shared;
#[cfg(any(test, feature = "fuzzing"))]
pub(crate) use station::unpack;

use crate::Error;
use crate::client::{Client, Stream};
use crate::consumer::Start;
use crate::message::IntoMessage;
use crate::producer::Receipt;
use crate::subscription::{Spec, SubscriptionInfo};

/// A queue: a stream, and the subscription that hands out its messages one
/// by one.
///
/// The subscription has the queue's name unless
/// [`subscription`](Self::subscription) names another. Several subscriptions
/// of one stream each get every message.
///
/// ```
/// use deras::Client;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Serialize, Deserialize)]
/// struct Email { to: String }
///
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let broker = deras_embedded::Broker::start().await?;
/// # let url = &broker.url();
/// let client = Client::connect(url).await?; // such as deras://localhost:7400
/// let emails = client.queue("emails");
/// emails.create().await?;
/// emails.publish(&Email { to: "ada@example.com".into() }).await?;
///
/// # let (sent, mut done) = tokio::sync::mpsc::unbounded_channel();
/// emails
///     .consumer()
///     # .stop_on(async move { done.recv().await; })
///     .consume(move |email: Email| {
///         # let sent = sent.clone();
///         async move {
///             println!("to {}", email.to);
///             # sent.send(()).unwrap();
///             Ok::<_, std::io::Error>(()) // An error gives the message back.
///         }
///     })
///     .await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct Queue {
    stream: Stream,
    subscription: String,
}

impl Queue {
    pub(crate) fn new(client: &Client, name: String) -> Self {
        Self {
            stream: client.stream(name.clone()),
            subscription: name,
        }
    }

    /// Uses the subscription with this name.
    #[must_use]
    pub fn subscription(mut self, name: impl Into<String>) -> Self {
        self.subscription = name.into();
        self
    }

    /// The stream that holds its messages.
    #[must_use]
    pub const fn stream(&self) -> &Stream {
        &self.stream
    }

    /// Creates the queue: its stream, with messages removed once every
    /// subscription is done with them, and its subscription. What is there
    /// already stays as it is.
    ///
    /// A consumer does this too, with the settings it was built with, so a
    /// program needs it only to publish before there is a consumer. For more
    /// partitions or other settings of the stream, create them with
    /// [`Admin::create_stream`](crate::Admin::create_stream) and
    /// [`Admin::create_subscription`](crate::Admin::create_subscription).
    ///
    /// # Errors
    ///
    /// [`Error::Server`] with what is wrong and how to fix it, such as a name
    /// that breaks the rules.
    pub async fn create(&self) -> Result<SubscriptionInfo, Error> {
        let client = self.stream.client();
        ensure(
            client,
            self.stream.name(),
            &self.subscription,
            &Spec::default(),
        )
        .await
    }

    /// Looks up the subscription: its settings, and how many messages wait.
    ///
    /// # Errors
    ///
    /// [`Error::Server`] with `unknown_subscription` or `unknown_stream` if
    /// there is none.
    pub async fn describe(&self) -> Result<SubscriptionInfo, Error> {
        self.stream
            .client()
            .admin()
            .describe_subscription(self.stream.name(), &self.subscription)
            .await
    }

    /// Drops the messages before `to` that are not done, whether they wait or
    /// a consumer has them, and returns how many: all there are for
    /// [`Start::Latest`], and those published before a time for
    /// [`Start::Timestamp`]. An ack for one of them no longer counts.
    ///
    /// # Errors
    ///
    /// As for [`Admin::purge_subscription`](crate::Admin::purge_subscription).
    pub async fn purge(&self, to: Start) -> Result<u64, Error> {
        self.stream
            .client()
            .admin()
            .purge_subscription(self.stream.name(), &self.subscription, to)
            .await
    }

    /// The messages the queue gave up on.
    #[must_use]
    pub fn dead_letters(&self) -> DeadLetters {
        DeadLetters::new(self)
    }

    /// Publishes a message and waits until it is on disk, as
    /// [`Stream::publish`] does.
    ///
    /// # Errors
    ///
    /// As for [`Stream::publish`].
    pub fn publish(
        &self,
        message: impl IntoMessage,
    ) -> impl Future<Output = Result<Receipt, Error>> {
        self.stream.publish(message)
    }

    /// Runs `handler` on the messages of the queue, with the defaults of
    /// [`consumer`](Self::consumer), until the client is closed.
    ///
    /// # Errors
    ///
    /// As for [`QueueConsumerBuilder::consume`].
    pub async fn consume<T, F, Fut>(&self, handler: F) -> Result<(), Error>
    where
        T: FromMessage,
        F: Fn(T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: IntoOutcome> + Send + 'static,
    {
        self.consumer().consume(handler).await
    }

    /// Starts a consumer.
    pub fn consumer(&self) -> QueueConsumerBuilder {
        QueueConsumerBuilder::new(
            self.stream.client().clone(),
            self.stream.name().to_owned(),
            self.subscription.clone(),
        )
    }
}

/// The queue of `stream` and `subscription`, with what is missing of the two
/// created.
async fn ensure(
    client: &Client,
    stream: &str,
    subscription: &str,
    spec: &Spec,
) -> Result<SubscriptionInfo, Error> {
    let cluster = client.cluster();
    match spec.ensure(cluster, stream, subscription).await {
        Err(error) if error.code() == Some(ErrorCode::UNKNOWN_STREAM) => {}
        found => return found,
    }
    let admin = client.admin();
    let created = admin
        .create_stream(stream)
        .setting("delete_acked", "true")
        .create()
        .await;
    match created {
        // Another program was faster.
        Err(error) if error.code() != Some(ErrorCode::STREAM_EXISTS) => return Err(error),
        Ok(_) | Err(_) => {}
    }
    spec.ensure(cluster, stream, subscription).await
}
