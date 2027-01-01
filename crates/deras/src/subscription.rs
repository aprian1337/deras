// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Creating, changing and looking up subscriptions, which turn a stream into
//! a queue.

use std::fmt;
use std::time::{Duration, SystemTime};

use deras_proto::api::{
    self, AlterSubscriptionRequest, AlterSubscriptionResponse, ConfigChange, ConfigEntry,
    CreateSubscriptionRequest, CreateSubscriptionResponse, DeleteSubscriptionRequest,
    DeleteSubscriptionResponse, DescribeSubscriptionRequest, DescribeSubscriptionResponse, List,
    ListSubscriptionsRequest, ListSubscriptionsResponse, PurgeSubscriptionRequest,
    PurgeSubscriptionResponse, SeekSubscriptionRequest, SeekSubscriptionResponse, Status,
    StreamRef, SubscriptionDescription, SubscriptionStart, SubscriptionTrouble,
};
use deras_proto::error::ErrorCode;
use deras_proto::{Offset, StreamUid, SubscriptionUid};
use serde::Serialize;

use crate::admin::{Admin, Setting, number, token};
use crate::cluster::Cluster;
use crate::config::{ConfigError, millis};
use crate::consumer::Start;
use crate::message::{from_ms, to_ms};
use crate::wire::{self, Refusal};
use crate::{Error, consumer};

/// Who may get which message of a subscription. It never changes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum SubscriptionMode {
    /// Any consumer gets any message, and order is only a tendency.
    #[default]
    Shared,
    /// Messages with the same key go out in order, to one consumer at a
    /// time. Different keys run side by side.
    KeyShared,
    /// Each partition goes out in order to one consumer. The others stand
    /// by, and the next in line takes over when it leaves.
    Failover,
    /// As `Failover`, but a second consumer is refused.
    Exclusive,
    /// A consumer group: the partitions are shared among its members, each
    /// goes out as a stream to one of them, and what is done is committed as
    /// one offset per partition. See
    /// [`GroupConsumer`](crate::GroupConsumer).
    Group,
}

impl SubscriptionMode {
    const fn wire(self) -> api::SubscriptionMode {
        match self {
            Self::Shared => api::SubscriptionMode::Shared,
            Self::KeyShared => api::SubscriptionMode::KeyShared,
            Self::Failover => api::SubscriptionMode::Failover,
            Self::Exclusive => api::SubscriptionMode::Exclusive,
            Self::Group => api::SubscriptionMode::Group,
        }
    }

    const fn read(mode: api::SubscriptionMode) -> Option<Self> {
        match mode {
            api::SubscriptionMode::Shared => Some(Self::Shared),
            api::SubscriptionMode::KeyShared => Some(Self::KeyShared),
            api::SubscriptionMode::Failover => Some(Self::Failover),
            api::SubscriptionMode::Exclusive => Some(Self::Exclusive),
            api::SubscriptionMode::Group => Some(Self::Group),
            _ => None,
        }
    }
}

impl fmt::Display for SubscriptionMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Shared => "shared",
            Self::KeyShared => "key-shared",
            Self::Failover => "failover",
            Self::Exclusive => "exclusive",
            Self::Group => "group",
        })
    }
}

/// How long a message waits after each failed delivery.
///
/// ```
/// use std::time::Duration;
/// use deras::Retry;
///
/// let doubling = Retry::exponential(Duration::from_secs(1), Duration::from_secs(300));
/// assert_eq!(doubling.to_string(), "exponential:1000:300000");
/// // The last wait repeats.
/// let fixed = Retry::schedule([1, 10, 60].map(Duration::from_secs));
/// assert_eq!(fixed.to_string(), "schedule:1000,10000,60000");
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Retry(String);

impl Retry {
    /// Twice as long after each failure, from `first` up to `longest`, with
    /// jitter.
    #[must_use]
    pub fn exponential(first: Duration, longest: Duration) -> Self {
        Self(format!("exponential:{}:{}", millis(first), millis(longest)))
    }

    /// These waits, one after each failure. The last one repeats.
    #[must_use]
    pub fn schedule(waits: impl IntoIterator<Item = Duration>) -> Self {
        let waits: Vec<_> = waits
            .into_iter()
            .map(|wait| millis(wait).to_string())
            .collect();
        Self(format!("schedule:{}", waits.join(",")))
    }
}

impl fmt::Display for Retry {
    /// As the `retry` setting of a subscription takes it.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Where a subscription stands on one partition.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct SubscriptionPartition {
    /// The partition's number in the stream, from 0.
    pub index: u32,
    /// The oldest message that is not done; every one before it is.
    #[serde(serialize_with = "number")]
    pub oldest_offset: Offset,
    /// Messages that are not done.
    pub backlog: u64,
    /// Those of them that are out with consumers.
    pub in_flight: u64,
    /// Those that wait for a time: after a failed delivery, or delayed. The
    /// server learns that a message is delayed when it is its turn, so one
    /// that no consumer asked for yet is not among them.
    pub waiting: u64,
    /// Those on their way to the dead-letter stream.
    pub dying: u64,
    /// Consumers attached.
    pub consumers: u32,
    /// Why the dead-letter stream does not take all dead letters, as in
    /// [the list of errors](https://deras.aprian1337.dev/docs/reference/errors/).
    #[serde(serialize_with = "error_name")]
    pub dead_letter_error: Option<ErrorCode>,
    /// Dead letters that it refused by themselves. Each is tried again every
    /// minute, and holds back no other.
    pub refused: u64,
    /// When messages are handed out again, after as many deliveries failed
    /// as the setting `pause_at_failures` says.
    #[serde(serialize_with = "ms")]
    pub rests_until: Option<SystemTime>,
}

#[expect(
    clippy::ref_option,
    clippy::trivially_copy_pass_by_ref,
    reason = "serde passes the field by reference"
)]
fn error_name<S: serde::Serializer>(code: &Option<ErrorCode>, out: S) -> Result<S::Ok, S::Error> {
    code.map(|code| code.name().map_or_else(|| code.to_string(), str::to_owned))
        .serialize(out)
}

#[expect(clippy::ref_option, reason = "serde passes the field by reference")]
fn ms<S: serde::Serializer>(at: &Option<SystemTime>, out: S) -> Result<S::Ok, S::Error> {
    at.map(to_ms).serialize(out)
}

impl SubscriptionPartition {
    /// Messages that could go out now, and delayed ones that no consumer
    /// asked for yet.
    #[must_use]
    pub fn ready(&self) -> u64 {
        let busy = self.in_flight + self.waiting + self.dying;
        self.backlog.saturating_sub(busy)
    }
}

/// A member of a consumer group.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct GroupMember {
    /// The ID it made up when it started, as 32 hexadecimal digits.
    pub id: String,
    /// The name it keeps through every restart, if it has one.
    pub instance_id: Option<String>,
    /// The partitions it has, in order.
    pub partitions: Vec<u32>,
}

/// How far a consumer group is moved on one partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct Moved {
    /// The partition.
    pub index: u32,
    /// The offset the group would have read next.
    #[serde(serialize_with = "number")]
    pub from: Offset,
    /// The offset it reads next now.
    #[serde(serialize_with = "number")]
    pub to: Offset,
}

/// A subscription, its settings, and where it stands.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct SubscriptionInfo {
    /// Its name, unique on the stream.
    pub name: String,
    /// Its ID, as 32 hexadecimal digits. A subscription that is deleted and
    /// created again gets another.
    pub id: String,
    /// Goes up with every change to the subscription.
    pub epoch: u64,
    /// Who may get which message.
    pub mode: SubscriptionMode,
    /// The subject patterns it takes, separated by commas; `None` for all.
    pub filter: Option<String>,
    /// Every setting in force.
    pub settings: Vec<Setting>,
    /// Where it stands on each partition, in order.
    pub partitions: Vec<SubscriptionPartition>,
    /// The members of a consumer group, in the order they joined; empty with
    /// any other mode.
    pub members: Vec<GroupMember>,
    #[serde(skip)]
    pub(crate) uid: SubscriptionUid,
    #[serde(skip)]
    pub(crate) stream: StreamUid,
}

impl SubscriptionInfo {
    /// The value of a setting in force, such as `max_deliveries`.
    #[must_use]
    pub fn setting(&self, name: &str) -> Option<&str> {
        self.settings
            .iter()
            .find(|setting| setting.name == name)
            .map(|setting| setting.value.as_str())
    }

    /// Messages that are not done, on all partitions.
    #[must_use]
    pub fn backlog(&self) -> u64 {
        self.partitions.iter().map(|p| p.backlog).sum()
    }

    /// Messages out with consumers.
    #[must_use]
    pub fn in_flight(&self) -> u64 {
        self.partitions.iter().map(|p| p.in_flight).sum()
    }

    /// Messages that wait for a time: after a failed delivery, or delayed and
    /// asked for by a consumer.
    #[must_use]
    pub fn waiting(&self) -> u64 {
        self.partitions.iter().map(|p| p.waiting).sum()
    }

    /// Messages that could go out now, and delayed ones that no consumer
    /// asked for yet.
    #[must_use]
    pub fn ready(&self) -> u64 {
        self.partitions
            .iter()
            .map(SubscriptionPartition::ready)
            .sum()
    }

    fn note_trouble(&mut self, trouble: &SubscriptionTrouble) {
        let mut partitions = self.partitions.iter_mut();
        if let Some(partition) = partitions.find(|p| p.index == trouble.index) {
            partition.dead_letter_error = trouble.dead_letter_error;
            partition.refused = trouble.refused;
            partition.rests_until =
                (trouble.rests_until_ms != 0).then(|| from_ms(trouble.rests_until_ms));
        }
    }

    /// Warns the operator of settings that were asked for and that the
    /// subscription, which was there already, does not have.
    pub(crate) fn warn_of_others(&self, spec: &Spec, stream: &str) {
        for (setting, value) in &spec.settings {
            let has = self.setting(setting);
            if has.is_some_and(|has| has != value) {
                tracing::warn!(
                    %stream, subscription = %self.name, setting, wanted = %value, has,
                    "the subscription keeps a setting it was created with"
                );
            }
        }
    }

    fn read(description: &SubscriptionDescription<'_>) -> Result<Self, String> {
        Ok(Self {
            name: description.name.to_owned(),
            id: description.subscription_uid.to_string(),
            uid: description.subscription_uid,
            stream: description.stream_uid,
            epoch: description.epoch,
            mode: read_mode(description.mode)?,
            filter: description.filter.map(str::to_owned),
            settings: description
                .configs
                .iter()
                .map(|config| Setting::new(&config))
                .collect(),
            partitions: description
                .partitions
                .iter()
                .map(|p| SubscriptionPartition {
                    index: p.index,
                    oldest_offset: p.oldest_offset,
                    backlog: p.backlog,
                    in_flight: p.in_flight,
                    waiting: p.waiting,
                    dying: p.dying,
                    consumers: p.consumers,
                    ..SubscriptionPartition::default()
                })
                .collect(),
            members: description
                .members
                .iter()
                .map(|member| GroupMember {
                    id: member.member_id.to_string(),
                    instance_id: member.instance_id.map(str::to_owned),
                    partitions: member.partitions.iter().collect(),
                })
                .collect(),
        })
    }
}

fn read_mode(mode: api::SubscriptionMode) -> Result<SubscriptionMode, String> {
    SubscriptionMode::read(mode)
        .ok_or_else(|| "its subscription has a mode this client does not know".into())
}

/// A subscription in a list.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct SubscriptionSummary {
    /// Its name.
    pub name: String,
    /// Its ID, as in [`SubscriptionInfo`].
    pub id: String,
    /// Who may get which message.
    pub mode: SubscriptionMode,
    /// Messages that are not done, on all partitions.
    pub backlog: u64,
    /// Messages out with consumers.
    pub in_flight: u64,
    /// Consumers attached, counted once for each partition.
    pub consumers: u32,
}

/// Reads an answer that holds a subscription.
pub(crate) fn read_subscription(
    status: &Status<'_>,
    subscription: Option<&SubscriptionDescription<'_>>,
) -> Result<Result<SubscriptionInfo, Refusal>, String> {
    match (Refusal::from_status(status), subscription) {
        (Some(refusal), _) => Ok(Err(refusal)),
        (None, Some(subscription)) => SubscriptionInfo::read(subscription).map(Ok),
        (None, None) => Err("its answer holds no subscription".into()),
    }
}

/// Reads the answer to a `ListSubscriptions`.
pub(crate) fn read_list(meta: &[u8]) -> Result<Result<Vec<SubscriptionSummary>, Refusal>, String> {
    let response = match wire::response::<ListSubscriptionsResponse<'_>>(meta)? {
        Ok(response) => response,
        Err(refusal) => return Ok(Err(refusal)),
    };
    if let Some(refusal) = Refusal::from_status(&response.status) {
        return Ok(Err(refusal));
    }
    response
        .subscriptions
        .iter()
        .map(|subscription| {
            Ok(SubscriptionSummary {
                name: subscription.name.to_owned(),
                id: subscription.subscription_uid.to_string(),
                mode: read_mode(subscription.mode)?,
                backlog: subscription.backlog,
                in_flight: subscription.in_flight,
                consumers: subscription.consumers,
            })
        })
        .collect::<Result<_, _>>()
        .map(Ok)
}

/// Reads the answer to a `DescribeSubscription`.
pub(crate) fn read_described(meta: &[u8]) -> Result<Result<SubscriptionInfo, Refusal>, String> {
    match wire::response::<DescribeSubscriptionResponse<'_>>(meta)? {
        Ok(response) => {
            let mut read = read_subscription(&response.status, response.subscription.as_ref())?;
            if let Ok(found) = &mut read {
                for trouble in response.troubles.iter().flat_map(List::iter) {
                    found.note_trouble(&trouble);
                }
            }
            Ok(read)
        }
        Err(refusal) => Ok(Err(refusal)),
    }
}

/// Looks up one subscription.
pub(crate) async fn describe(
    cluster: &Cluster,
    stream: &str,
    name: &str,
) -> Result<SubscriptionInfo, Error> {
    let request = DescribeSubscriptionRequest::new(StreamRef::Name(stream), name);
    cluster
        .request("DescribeSubscription", &request, read_described)
        .await
}

fn wire_start(start: Start) -> Result<SubscriptionStart, Error> {
    match start {
        Start::Earliest => Ok(SubscriptionStart::Earliest),
        Start::Latest => Ok(SubscriptionStart::Latest),
        Start::Timestamp(at) => Ok(SubscriptionStart::Timestamp(to_ms(at))),
        Start::Offset(_) => Err(ConfigError::one(
            "start",
            "is an offset, and a subscription has all partitions of its stream: use `Earliest`, \
             `Latest` or a time",
        )
        .into()),
    }
}

/// What a subscription is made with.
#[derive(Clone, Debug, Default)]
pub(crate) struct Spec {
    pub(crate) mode: SubscriptionMode,
    pub(crate) filter: Option<String>,
    /// The oldest message kept if not set.
    pub(crate) start: Option<Start>,
    pub(crate) settings: Vec<(String, String)>,
}

impl Spec {
    pub(crate) fn set(&mut self, name: &str, value: impl fmt::Display) {
        self.settings.retain(|(other, _)| other != name);
        self.settings.push((name.to_owned(), value.to_string()));
    }

    /// Creates the subscription `name` of `stream`.
    pub(crate) async fn create(
        &self,
        cluster: &Cluster,
        stream: &str,
        name: &str,
    ) -> Result<SubscriptionInfo, Error> {
        let start = wire_start(self.start.unwrap_or(Start::Earliest))?;
        if let Some(filter) = &self.filter {
            consumer::check_filter(filter)?;
        }
        let settings: Vec<_> = self
            .settings
            .iter()
            .map(|(name, value)| ConfigEntry::new(name, value))
            .collect();
        let request = CreateSubscriptionRequest::new(
            cluster.stream(stream).await?.uid,
            name,
            self.mode.wire(),
            self.filter.as_deref(),
            start,
            List::new(&settings),
            token(),
        );
        cluster
            .request(
                "CreateSubscription",
                &request,
                |meta| match wire::response::<CreateSubscriptionResponse<'_>>(meta)? {
                    Ok(response) => {
                        read_subscription(&response.status, response.subscription.as_ref())
                    }
                    Err(refusal) => Ok(Err(refusal)),
                },
            )
            .await
    }

    /// The subscription `name` of `stream`, created if there is none.
    pub(crate) async fn ensure(
        &self,
        cluster: &Cluster,
        stream: &str,
        name: &str,
    ) -> Result<SubscriptionInfo, Error> {
        match describe(cluster, stream, name).await {
            Err(error) if error.code() == Some(ErrorCode::UNKNOWN_SUBSCRIPTION) => {}
            found => return found,
        }
        match self.create(cluster, stream, name).await {
            // Another consumer was faster.
            Err(error) if error.code() == Some(ErrorCode::SUBSCRIPTION_EXISTS) => {
                describe(cluster, stream, name).await
            }
            created => created,
        }
    }
}

impl Admin {
    /// Starts describing a subscription to create. Its dead-letter stream,
    /// named after the stream with `.dlq` at the end, is created with it.
    ///
    /// ```
    /// use deras::{Retry, SubscriptionMode};
    /// # use std::time::Duration;
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let broker = deras_embedded::Broker::start().await?;
    /// # broker.stream("orders").await?;
    /// # let client = broker.client().await?;
    /// let admin = client.admin();
    /// admin
    ///     .create_subscription("orders", "invoices")
    ///     .mode(SubscriptionMode::KeyShared)
    ///     .filter("orders.eu.>")
    ///     .retry(&Retry::schedule([1, 10, 60].map(Duration::from_secs)))
    ///     .max_deliveries(5)
    ///     .create()
    ///     .await?;
    /// let invoices = admin.describe_subscription("orders", "invoices").await?;
    /// assert_eq!(invoices.backlog(), 0);
    /// # Ok(())
    /// # }
    /// ```
    pub fn create_subscription(
        &self,
        stream: impl Into<String>,
        name: impl Into<String>,
    ) -> CreateSubscription {
        CreateSubscription {
            admin: self.clone(),
            stream: stream.into(),
            name: name.into(),
            spec: Spec::default(),
        }
    }

    /// Starts describing a change to a subscription. It applies at once.
    pub fn alter_subscription(
        &self,
        stream: impl Into<String>,
        name: impl Into<String>,
    ) -> AlterSubscription {
        AlterSubscription {
            admin: self.clone(),
            stream: stream.into(),
            name: name.into(),
            filter: None,
            settings: Vec::new(),
        }
    }

    /// Looks up a subscription, its settings, and where it stands.
    ///
    /// # Errors
    ///
    /// [`Error::Server`] with `unknown_subscription` or `unknown_stream` if
    /// there is none.
    pub async fn describe_subscription(
        &self,
        stream: &str,
        name: &str,
    ) -> Result<SubscriptionInfo, Error> {
        describe(self.cluster(), stream, name).await
    }

    /// The subscriptions of a stream, the oldest first.
    ///
    /// # Errors
    ///
    /// [`Error::Server`] with `unknown_stream` if there is no such stream.
    pub async fn list_subscriptions(
        &self,
        stream: &str,
    ) -> Result<Vec<SubscriptionSummary>, Error> {
        let request = ListSubscriptionsRequest::new(StreamRef::Name(stream));
        self.cluster()
            .request("ListSubscriptions", &request, read_list)
            .await
    }

    /// Drops the messages before `to` that a subscription is not done with,
    /// whether they wait or a consumer has them, and returns how many. The
    /// stream keeps them.
    ///
    /// # Errors
    ///
    /// [`Error::Server`] with `unknown_subscription` if there is none, and
    /// [`Error::Config`] for an offset, since every partition has its own.
    /// On an error, some partitions may be purged and others not.
    pub async fn purge_subscription(
        &self,
        stream: &str,
        name: &str,
        to: Start,
    ) -> Result<u64, Error> {
        let to = wire_start(to)?;
        let found = self.describe_subscription(stream, name).await?;
        let route = self.cluster().stream(stream).await?;
        let mut purged = 0;
        for partition in &route.partitions {
            let request = PurgeSubscriptionRequest::new(partition.uid, found.uid, to);
            purged += self
                .cluster()
                .request("PurgeSubscription", &request, |meta| {
                    let response = match wire::response::<PurgeSubscriptionResponse<'_>>(meta)? {
                        Ok(response) => response,
                        Err(refusal) => return Ok(Err(refusal)),
                    };
                    let refusal = Refusal::from_status(&response.status);
                    Ok(refusal.map_or(Ok(response.purged), Err))
                })
                .await?;
        }
        Ok(purged)
    }

    /// Has a consumer group read on from `to`, further back or further ahead,
    /// on every partition unless told otherwise. Its members have to be
    /// stopped.
    ///
    /// ```
    /// use deras::{Start, SubscriptionMode};
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let broker = deras_embedded::Broker::start().await?;
    /// # broker.stream("orders").await?;
    /// # let client = broker.client().await?;
    /// # client.stream("orders").publish(&1).await?;
    /// let admin = client.admin();
    /// admin
    ///     .create_subscription("orders", "billing")
    ///     .mode(SubscriptionMode::Group)
    ///     .create()
    ///     .await?;
    /// let moved = admin.seek_subscription("orders", "billing", Start::Latest).apply().await?;
    /// assert_eq!((moved[0].from.get(), moved[0].to.get()), (0, 1));
    /// # Ok(())
    /// # }
    /// ```
    pub fn seek_subscription(
        &self,
        stream: impl Into<String>,
        name: impl Into<String>,
        to: Start,
    ) -> SeekSubscription {
        SeekSubscription {
            admin: self.clone(),
            stream: stream.into(),
            name: name.into(),
            to,
            partitions: None,
            dry_run: false,
        }
    }

    /// Deletes a subscription and what it knows of its messages, and ends
    /// its consumers. The stream keeps the messages.
    ///
    /// # Errors
    ///
    /// [`Error::Server`] with `unknown_subscription` if there is none.
    pub async fn delete_subscription(&self, stream: &str, name: &str) -> Result<(), Error> {
        let found = self.describe_subscription(stream, name).await?;
        let request = DeleteSubscriptionRequest::new(found.stream, name, token());
        self.cluster()
            .request("DeleteSubscription", &request, |meta| {
                Ok(
                    match wire::response::<DeleteSubscriptionResponse<'_>>(meta)? {
                        Ok(response) => Refusal::from_status(&response.status).map_or(Ok(()), Err),
                        Err(refusal) => Err(refusal),
                    },
                )
            })
            .await
    }
}

/// A subscription to create.
#[derive(Debug)]
#[must_use = "nothing is created until `create`"]
pub struct CreateSubscription {
    admin: Admin,
    stream: String,
    name: String,
    spec: Spec,
}

impl CreateSubscription {
    /// Who may get which message; [`SubscriptionMode::Shared`] if not set.
    pub const fn mode(mut self, mode: SubscriptionMode) -> Self {
        self.spec.mode = mode;
        self
    }

    /// Takes only messages whose subject matches one of these patterns,
    /// separated by commas.
    pub fn filter(mut self, patterns: impl Into<String>) -> Self {
        self.spec.filter = Some(patterns.into());
        self
    }

    /// Where it begins: [`Start::Earliest`] if not set, [`Start::Latest`],
    /// or a time.
    pub const fn start(mut self, start: Start) -> Self {
        self.spec.start = Some(start);
        self
    }

    /// Sets how long a message waits after a failed delivery.
    pub fn retry(self, retry: &Retry) -> Self {
        self.setting("retry", retry.to_string())
    }

    /// Sets how often a message is delivered before it goes to the
    /// dead-letter stream.
    pub fn max_deliveries(self, count: u32) -> Self {
        self.setting("max_deliveries", count.to_string())
    }

    /// Sets one of the subscription's settings, such as `max_in_flight`.
    pub fn setting(mut self, name: impl AsRef<str>, value: impl Into<String>) -> Self {
        self.spec.set(name.as_ref(), value.into());
        self
    }

    /// Creates the subscription. When this returns, it keeps track of every
    /// message from its start on.
    ///
    /// # Errors
    ///
    /// [`Error::Server`] with what is wrong and how to fix it, such as
    /// `subscription_exists`.
    pub async fn create(self) -> Result<SubscriptionInfo, Error> {
        self.spec
            .create(self.admin.cluster(), &self.stream, &self.name)
            .await
    }
}

/// A change to a subscription.
#[derive(Debug)]
#[must_use = "nothing changes until `apply`"]
pub struct AlterSubscription {
    admin: Admin,
    stream: String,
    name: String,
    filter: Option<String>,
    settings: Vec<(String, Option<String>)>,
}

impl AlterSubscription {
    /// Sets another filter; an empty one takes every message. It applies to
    /// messages the subscription has not looked at yet.
    pub fn filter(mut self, patterns: impl Into<String>) -> Self {
        self.filter = Some(patterns.into());
        self
    }

    /// Stops handing messages out, or goes on. What is out can still be
    /// settled.
    pub fn paused(self, paused: bool) -> Self {
        self.setting("paused", paused.to_string())
    }

    /// Sets one of the subscription's settings.
    pub fn setting(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.settings.push((name.into(), Some(value.into())));
        self
    }

    /// Lets a setting fall back to its default.
    pub fn reset(mut self, name: impl Into<String>) -> Self {
        self.settings.push((name.into(), None));
        self
    }

    /// Makes the change, unless someone else changed the subscription in the
    /// moment between looking it up and changing it.
    ///
    /// # Errors
    ///
    /// [`Error::Server`] with what is wrong and how to fix it.
    pub async fn apply(self) -> Result<SubscriptionInfo, Error> {
        if let Some(filter) = self.filter.as_deref().filter(|filter| !filter.is_empty()) {
            consumer::check_filter(filter)?;
        }
        let cluster = self.admin.cluster();
        let found = describe(cluster, &self.stream, &self.name).await?;
        let settings: Vec<_> = self
            .settings
            .iter()
            .map(|(name, value)| ConfigChange::new(name, value.as_deref()))
            .collect();
        let request = AlterSubscriptionRequest::new(
            found.stream,
            &self.name,
            found.epoch,
            List::new(&settings),
            self.filter.as_deref(),
            token(),
        );
        cluster
            .request(
                "AlterSubscription",
                &request,
                |meta| match wire::response::<AlterSubscriptionResponse<'_>>(meta)? {
                    Ok(response) => {
                        read_subscription(&response.status, response.subscription.as_ref())
                    }
                    Err(refusal) => Ok(Err(refusal)),
                },
            )
            .await
    }
}

/// Another place for a consumer group to go on from.
#[derive(Debug)]
#[must_use = "nothing moves until `apply`"]
pub struct SeekSubscription {
    admin: Admin,
    stream: String,
    name: String,
    to: Start,
    partitions: Option<Vec<u32>>,
    dry_run: bool,
}

impl SeekSubscription {
    /// Moves the group on these partitions only, such as past a record that
    /// it cannot handle.
    pub fn partitions(mut self, partitions: impl IntoIterator<Item = u32>) -> Self {
        self.partitions = Some(partitions.into_iter().collect());
        self
    }

    /// Whether to only say where the group would go on.
    pub const fn dry_run(mut self, on: bool) -> Self {
        self.dry_run = on;
        self
    }

    /// Moves the group, and returns from where to where on each partition.
    ///
    /// # Errors
    ///
    /// [`Error::Server`] with `subscription_in_use` while a member reads a
    /// partition, with `offset_out_of_range` for an offset that a partition
    /// does not have, and with `unknown_subscription` if there is no such
    /// group. On an error, some partitions may be moved and others not.
    pub async fn apply(self) -> Result<Vec<Moved>, Error> {
        let cluster = self.admin.cluster();
        let found = describe(cluster, &self.stream, &self.name).await?;
        let route = cluster.stream(&self.stream).await?;
        let partitions = consumer::wanted(&route, self.partitions.as_deref())?;
        let mut moved = Vec::with_capacity(partitions.len());
        for partition in partitions {
            let request = SeekSubscriptionRequest::new(
                partition.uid,
                found.uid,
                self.to.position(),
                self.dry_run,
            );
            let read = |meta: &[u8]| {
                let answer = wire::response::<SeekSubscriptionResponse<'_>>(meta)?;
                let answer = answer.and_then(|response| {
                    let moved = Moved {
                        index: partition.index,
                        from: response.before,
                        to: response.offset,
                    };
                    Refusal::from_status(&response.status).map_or(Ok(moved), Err)
                });
                Ok(match answer {
                    // Whoever asks has to stop the member: waiting for it to
                    // go would only keep them from knowing.
                    Err(refusal) if refusal.code == ErrorCode::SUBSCRIPTION_IN_USE => {
                        Ok(Err(refusal))
                    }
                    answer => answer.map(Ok),
                })
            };
            let answer = cluster.request("SeekSubscription", &request, read).await?;
            moved.push(answer.map_err(|refusal| refusal.into_error("SeekSubscription"))?);
        }
        Ok(moved)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_is_ready_is_what_nobody_has_and_nothing_holds_back() {
        let mut partition = SubscriptionPartition {
            backlog: 20,
            in_flight: 2,
            waiting: 3,
            dying: 4,
            ..SubscriptionPartition::default()
        };
        assert_eq!(partition.ready(), 11);
        partition.backlog = 1;
        assert_eq!(partition.ready(), 0, "each number is read alone");
        let info = SubscriptionInfo {
            name: "work".into(),
            id: String::new(),
            epoch: 1,
            mode: SubscriptionMode::Shared,
            filter: None,
            settings: Vec::new(),
            members: Vec::new(),
            partitions: vec![
                SubscriptionPartition {
                    backlog: 20,
                    ..partition
                };
                3
            ],
            uid: SubscriptionUid::new(1),
            stream: StreamUid::new(1),
        };
        let sums = [
            info.backlog(),
            info.ready(),
            info.in_flight(),
            info.waiting(),
        ];
        assert_eq!(sums, [60, 33, 6, 9]);
    }
}
