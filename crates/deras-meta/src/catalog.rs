// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The stream catalog: every stream on the node, as a state machine that
//! changes only by [`Change`]s, so that replaying the metadata log rebuilds
//! it exactly.
//!
//! Requests are checked by the `plan_*` methods, which return the change to
//! write and touch nothing. Only [`Catalog::apply`] changes the catalog, and
//! it runs both for a change just written and for one read back at startup.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::num::NonZeroU32;

use deras_core::share::Mode;
use deras_core::subject::{SubjectFilter, SubjectFilterError, SubjectIndex};
use deras_io::Rng;
use deras_proto::error::ErrorCode;
use deras_proto::route::HashVersion;
use deras_proto::subject::{Pattern, SubjectError};
use deras_proto::{PartitionUid, RequestToken, StreamUid, SubscriptionUid};

use crate::codec::Snapshot;
use crate::name::{NameError, StreamName};
use crate::producers::ProducerIdSnapshot;
use crate::settings::{Explicit, SettingError};
use crate::subscription::{DEAD_LETTER_SUFFIX, Start, SubscriptionMeta, SubscriptionName};

/// Request tokens remembered for retries, most recent first out.
pub const REMEMBERED_TOKENS: usize = 1024;

/// How much the catalog holds, so that one node's metadata stays bounded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Limits {
    /// Partitions a stream gets when its request asks for 0.
    pub default_partitions: NonZeroU32,
    /// The most partitions one stream may have.
    pub max_partitions: NonZeroU32,
    /// The most streams the node holds.
    pub max_streams: usize,
    /// The most subject patterns one stream may capture.
    pub max_subjects: usize,
    /// The most subscriptions one stream may have.
    pub max_subscriptions: usize,
}

impl Limits {
    /// One partition unless asked, up to 4096 partitions a stream, 10 000
    /// streams, and 64 subject patterns and 64 subscriptions a stream.
    pub const DEFAULT: Self = Self {
        default_partitions: NonZeroU32::MIN,
        max_partitions: NonZeroU32::new(4096).unwrap(),
        max_streams: 10_000,
        max_subjects: 64,
        max_subscriptions: 64,
    };
}

impl Default for Limits {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// One partition of a stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct PartitionMeta {
    /// Its identity, written into every batch it holds.
    pub uid: PartitionUid,
    /// Its place in the stream, from 0. Partition `i` owns the `i`-th of the
    /// stream's equal key-hash ranges.
    pub index: u32,
}

/// A change written to the metadata log whose files are not all in place
/// yet. Startup finishes or undoes it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Pending {
    /// The stream is being created: none of it is visible.
    Create {
        /// The request's token, remembered once the stream is created.
        token: Option<RequestToken>,
    },
    /// Partitions are being added, with these settings to take effect along
    /// with them. The stream serves as before until the change commits.
    Grow {
        /// The epoch the stream has once the change commits.
        epoch: u64,
        /// The settings it has then.
        settings: Explicit,
        /// The new partitions.
        added: Vec<PartitionMeta>,
        /// The request's token, remembered once the change commits.
        token: Option<RequestToken>,
    },
}

/// A stream as the catalog holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct StreamMeta {
    /// Its identity.
    pub uid: StreamUid,
    /// Its name, unique among live streams.
    pub name: StreamName,
    /// 1 at creation, one more for every change, so a client can tell it
    /// changes what it last described.
    pub epoch: u64,
    /// The subject patterns it captures. A dead-letter stream captures none:
    /// only the node writes to it.
    pub subjects: Vec<Pattern>,
    /// How keys are hashed to partitions.
    pub hash_version: HashVersion,
    /// Its partitions, by index.
    pub partitions: Vec<PartitionMeta>,
    /// The settings it sets itself.
    pub settings: Explicit,
    /// Its subscriptions, the oldest first.
    pub subscriptions: Vec<SubscriptionMeta>,
    /// A change written but not finished.
    pub pending: Option<Pending>,
    /// Whether it is being deleted: its deletion is decided and its files
    /// are being removed.
    pub deleting: bool,
}

impl StreamMeta {
    /// Whether clients can see the stream: created, and not being deleted.
    #[must_use]
    pub fn is_live(&self) -> bool {
        !self.deleting && !matches!(self.pending, Some(Pending::Create { .. }))
    }

    /// The subscription with this name.
    #[must_use]
    pub fn subscription(&self, name: &str) -> Option<&SubscriptionMeta> {
        self.subscriptions
            .iter()
            .find(|subscription| subscription.name.as_str() == name)
    }

    /// The partition count, which is never 0.
    #[must_use]
    pub fn partition_count(&self) -> NonZeroU32 {
        // Streams are created with at least one partition and never shrink.
        #[expect(
            clippy::cast_possible_truncation,
            reason = "partition counts are checked against a u32 limit"
        )]
        let count = self.partitions.len() as u32;
        NonZeroU32::new(count).unwrap_or(NonZeroU32::MIN)
    }
}

/// Which kind of request a token was used for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Op {
    /// `CreateStream`.
    Create,
    /// `AlterStream`.
    Alter,
    /// `DeleteStream`.
    Delete,
    /// `CreateSubscription`.
    Subscribe,
    /// `AlterSubscription`.
    AlterSubscription,
    /// `DeleteSubscription`.
    Unsubscribe,
}

/// A request token the catalog remembers, and what it did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Done {
    /// The token.
    pub token: RequestToken,
    /// The request it came with.
    pub op: Op,
    /// The stream it changed.
    pub stream: StreamUid,
}

/// One change to the catalog, as written to the metadata log.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Change {
    /// A stream is being created. It stays invisible until [`Change::Commit`].
    Create {
        /// The stream, with [`Pending::Create`].
        stream: StreamMeta,
    },
    /// Partitions are being added, and settings changed with them.
    Grow {
        /// The stream.
        uid: StreamUid,
        /// Its epoch once the change commits.
        epoch: u64,
        /// Its settings then.
        settings: Explicit,
        /// The new partitions.
        added: Vec<PartitionMeta>,
        /// The request's token.
        token: Option<RequestToken>,
    },
    /// The files of a pending create or grow are in place.
    Commit {
        /// The stream.
        uid: StreamUid,
    },
    /// A pending create or grow is undone; its files are gone.
    Abort {
        /// The stream.
        uid: StreamUid,
    },
    /// Settings change; nothing on disk does.
    Alter {
        /// The stream.
        uid: StreamUid,
        /// Its new epoch.
        epoch: u64,
        /// Its new settings.
        settings: Explicit,
        /// The request's token.
        token: Option<RequestToken>,
    },
    /// The stream is deleted. From here its files may be removed.
    Delete {
        /// The stream.
        uid: StreamUid,
        /// Its last epoch.
        epoch: u64,
        /// The request's token.
        token: Option<RequestToken>,
    },
    /// The deleted stream's files are gone; forget it.
    Purge {
        /// The stream.
        uid: StreamUid,
    },
    /// The stream gets a subscription.
    Subscribe {
        /// The stream.
        uid: StreamUid,
        /// The subscription.
        subscription: SubscriptionMeta,
        /// The request's token.
        token: Option<RequestToken>,
    },
    /// A subscription's filter or settings change.
    AlterSubscription {
        /// The stream.
        uid: StreamUid,
        /// The subscription as it is from here on.
        subscription: SubscriptionMeta,
        /// The request's token.
        token: Option<RequestToken>,
    },
    /// A subscription is deleted, with what its journals hold.
    Unsubscribe {
        /// The stream.
        uid: StreamUid,
        /// The subscription.
        subscription: SubscriptionUid,
        /// The request's token.
        token: Option<RequestToken>,
    },
}

impl Change {
    /// The stream the change is about.
    #[must_use]
    pub const fn stream(&self) -> StreamUid {
        match self {
            Self::Create { stream } => stream.uid,
            Self::Grow { uid, .. }
            | Self::Commit { uid }
            | Self::Abort { uid }
            | Self::Alter { uid, .. }
            | Self::Delete { uid, .. }
            | Self::Purge { uid }
            | Self::Subscribe { uid, .. }
            | Self::AlterSubscription { uid, .. }
            | Self::Unsubscribe { uid, .. } => *uid,
        }
    }
}

/// A request to create a stream.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct CreateStream<'a> {
    /// Its name.
    pub name: &'a str,
    /// The subject patterns it captures; at least one.
    pub subjects: Vec<&'a str>,
    /// How many partitions; 0 takes [`Limits::default_partitions`].
    pub partitions: u32,
    /// Settings it sets, by name.
    pub settings: Vec<(&'a str, &'a str)>,
    /// Makes a retry safe; 0 means none.
    pub token: RequestToken,
}

impl<'a> CreateStream<'a> {
    /// A request for a stream with the node's defaults.
    #[must_use]
    pub fn new(name: &'a str, subjects: Vec<&'a str>) -> Self {
        Self {
            name,
            subjects,
            partitions: 0,
            settings: Vec::new(),
            token: RequestToken::new(0),
        }
    }
}

/// A request to change a stream.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct AlterStream<'a> {
    /// The stream.
    pub uid: StreamUid,
    /// The epoch the client last saw; a different one refuses the change.
    pub expected_epoch: u64,
    /// Settings to change: a value sets one, `None` returns it to default.
    pub settings: Vec<(&'a str, Option<&'a str>)>,
    /// The new partition count, which can only grow; `None` keeps it.
    pub partitions: Option<u32>,
    /// Makes a retry safe; 0 means none.
    pub token: RequestToken,
}

impl AlterStream<'_> {
    /// A request that changes nothing yet.
    #[must_use]
    pub const fn new(uid: StreamUid, expected_epoch: u64) -> Self {
        Self {
            uid,
            expected_epoch,
            settings: Vec::new(),
            partitions: None,
            token: RequestToken::new(0),
        }
    }
}

/// A request to create a subscription.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Subscribe<'a> {
    /// The stream.
    pub stream: StreamUid,
    /// Its name.
    pub name: &'a str,
    /// Who may get which message.
    pub mode: Mode,
    /// The subject patterns to pass on, separated by commas; empty for all.
    pub filter: &'a str,
    /// Where it begins.
    pub start: Start,
    /// Settings it sets, by name.
    pub settings: Vec<(&'a str, &'a str)>,
    /// Makes a retry safe; 0 means none.
    pub token: RequestToken,
}

impl<'a> Subscribe<'a> {
    /// A request for a shared subscription with the defaults.
    #[must_use]
    pub fn new(stream: StreamUid, name: &'a str) -> Self {
        Self {
            stream,
            name,
            mode: Mode::default(),
            filter: "",
            start: Start::default(),
            settings: Vec::new(),
            token: RequestToken::new(0),
        }
    }
}

/// A request to change a subscription.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct AlterSubscription<'a> {
    /// The stream.
    pub stream: StreamUid,
    /// The subscription's name.
    pub name: &'a str,
    /// The epoch the client last saw; a different one refuses the change.
    pub expected_epoch: u64,
    /// The new filter, empty for none; `None` keeps the old one.
    pub filter: Option<&'a str>,
    /// Settings to change: a value sets one, `None` returns it to default.
    pub settings: Vec<(&'a str, Option<&'a str>)>,
    /// Makes a retry safe; 0 means none.
    pub token: RequestToken,
}

impl<'a> AlterSubscription<'a> {
    /// A request that changes nothing yet.
    #[must_use]
    pub const fn new(stream: StreamUid, name: &'a str, expected_epoch: u64) -> Self {
        Self {
            stream,
            name,
            expected_epoch,
            filter: None,
            settings: Vec::new(),
            token: RequestToken::new(0),
        }
    }
}

/// What a checked request needs done.
#[derive(Clone, Debug, PartialEq, Eq)]
#[expect(
    clippy::large_enum_variant,
    reason = "a plan lives for one request and is used at once"
)]
#[non_exhaustive]
pub enum Plan {
    /// Write this change.
    Write(Change),
    /// Nothing to write: a retry of a request already done, or a change
    /// that changes nothing. Answer with the stream as it is now, or as
    /// deleted if it is gone.
    Unchanged(StreamUid),
}

/// A request the catalog refuses. Each message names what is wrong and how
/// to fix it.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum CatalogError {
    /// The stream name breaks the naming rules.
    #[error(transparent)]
    Name(#[from] NameError),
    /// A subject pattern breaks the naming rules.
    #[error("subject pattern {pattern:?}: {error}")]
    Subject {
        /// The pattern, shortened if long.
        pattern: String,
        /// What is wrong with it.
        error: SubjectError,
    },
    /// No subject pattern.
    #[error("a stream captures at least one subject pattern; give one such as orders.>")]
    NoSubjects,
    /// More subject patterns than [`Limits::max_subjects`].
    #[error(
        "{count} subject patterns is over the limit of {max}; use wildcards to cover more subjects with fewer patterns"
    )]
    TooManySubjects {
        /// Patterns given.
        count: usize,
        /// The limit.
        max: usize,
    },
    /// Another stream captures some of the same subjects.
    #[error(
        "subject pattern {pattern} overlaps {existing}, which stream {stream} captures; a subject goes to one stream, so narrow the pattern"
    )]
    Overlap {
        /// The pattern given.
        pattern: String,
        /// The pattern it overlaps.
        existing: String,
        /// The stream that captures `existing`.
        stream: String,
    },
    /// A setting is unknown or out of range.
    #[error(transparent)]
    Setting(#[from] SettingError),
    /// A live stream has this name.
    #[error("a stream named {name} exists; pick another name, or delete it first")]
    Exists {
        /// The name.
        name: String,
    },
    /// No live stream has this id or name.
    #[error("no stream {stream}; list the streams to see their names and ids")]
    Unknown {
        /// The id or name given.
        stream: String,
    },
    /// The stream changed since the client described it.
    #[error(
        "stream {name} is at epoch {current}, not {expected}; describe it again and retry with the new epoch"
    )]
    Epoch {
        /// The stream's name.
        name: String,
        /// The epoch the request gave.
        expected: u64,
        /// The stream's epoch.
        current: u64,
    },
    /// A partition count lower than the stream has.
    #[error(
        "stream {name} has {current} partitions and cannot shrink to {requested}; give {current} or more"
    )]
    Shrink {
        /// The stream's name.
        name: String,
        /// Partitions it has.
        current: u32,
        /// Partitions asked for.
        requested: u32,
    },
    /// More partitions than [`Limits::max_partitions`].
    #[error("{requested} partitions is over the limit of {max} per stream; give at most {max}")]
    TooManyPartitions {
        /// Partitions asked for.
        requested: u32,
        /// The limit.
        max: u32,
    },
    /// The node holds [`Limits::max_streams`] streams.
    #[error("this node holds {max} streams, its limit; delete one first")]
    TooManyStreams {
        /// The limit.
        max: usize,
    },
    /// The stream has a subscription with this name.
    #[error("stream {stream} has a subscription named {name}; pick another name")]
    SubscriptionExists {
        /// The stream's name.
        stream: String,
        /// The subscription's name.
        name: String,
    },
    /// The stream has no subscription with this name.
    #[error("stream {stream} has no subscription named {name}; list them to see their names")]
    UnknownSubscription {
        /// The stream's name.
        stream: String,
        /// The name given.
        name: String,
    },
    /// The subscription changed since the client described it.
    #[error(
        "subscription {name} is at epoch {current}, not {expected}; describe it again and retry with the new epoch"
    )]
    SubscriptionEpoch {
        /// The subscription's name.
        name: String,
        /// The epoch the request gave.
        expected: u64,
        /// The subscription's epoch.
        current: u64,
    },
    /// The stream has [`Limits::max_subscriptions`].
    #[error("stream {stream} has {max} subscriptions, its limit; delete one first")]
    TooManySubscriptions {
        /// The stream's name.
        stream: String,
        /// The limit.
        max: usize,
    },
    /// The filter does not parse.
    #[error(transparent)]
    Filter(#[from] SubjectFilterError),
    /// The dead-letter stream's name would be too long.
    #[error(
        "the dead-letter stream {name} would have too long a name; set dead_letter to false, or use a stream with a shorter name"
    )]
    DeadLetterName {
        /// The name.
        name: String,
    },
    /// A request token used before for another request.
    #[error(
        "request token {token} was used for another change; send a new token with each new change"
    )]
    TokenReused {
        /// The token.
        token: RequestToken,
    },
}

impl CatalogError {
    /// The protocol error code for the refusal.
    #[must_use]
    pub const fn code(&self) -> ErrorCode {
        match self {
            Self::Name(_)
            | Self::Epoch { .. }
            | Self::TooManyStreams { .. }
            | Self::SubscriptionEpoch { .. }
            | Self::TooManySubscriptions { .. }
            | Self::DeadLetterName { .. }
            | Self::TokenReused { .. } => ErrorCode::INVALID_REQUEST,
            Self::Subject { .. }
            | Self::NoSubjects
            | Self::TooManySubjects { .. }
            | Self::Filter(_) => ErrorCode::INVALID_SUBJECT,
            Self::SubscriptionExists { .. } => ErrorCode::SUBSCRIPTION_EXISTS,
            Self::UnknownSubscription { .. } => ErrorCode::UNKNOWN_SUBSCRIPTION,
            Self::Overlap { .. } => ErrorCode::SUBJECT_OVERLAP,
            Self::Setting(_) | Self::Shrink { .. } | Self::TooManyPartitions { .. } => {
                ErrorCode::INVALID_CONFIG
            }
            Self::Exists { .. } => ErrorCode::STREAM_EXISTS,
            Self::Unknown { .. } => ErrorCode::UNKNOWN_STREAM,
        }
    }
}

/// A change that does not fit the catalog it is applied to: the metadata
/// log holds something this catalog never wrote.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("metadata change for stream {stream} does not fit the catalog: {why}")]
#[non_exhaustive]
pub struct ApplyError {
    /// The stream the change names.
    pub stream: StreamUid,
    /// What does not fit.
    pub why: &'static str,
}

/// Every stream on the node.
#[derive(Debug)]
pub struct Catalog {
    limits: Limits,
    streams: BTreeMap<StreamUid, StreamMeta>,
    /// Streams in creation order, for describing and placing them.
    order: Vec<StreamUid>,
    names: HashMap<StreamName, StreamUid>,
    subjects: SubjectIndex<StreamUid>,
    tokens: VecDeque<Done>,
}

impl PartialEq for Catalog {
    fn eq(&self, other: &Self) -> bool {
        // The name and subject indexes follow from the streams.
        self.streams == other.streams && self.order == other.order && self.tokens == other.tokens
    }
}

impl Eq for Catalog {}

impl Catalog {
    /// An empty catalog.
    #[must_use]
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            streams: BTreeMap::new(),
            order: Vec::new(),
            names: HashMap::new(),
            subjects: SubjectIndex::new(),
            tokens: VecDeque::new(),
        }
    }

    /// The limits it checks requests against.
    #[must_use]
    pub const fn limits(&self) -> &Limits {
        &self.limits
    }

    /// Every stream it holds, pending and deleting ones too, in creation
    /// order.
    pub fn streams(&self) -> impl Iterator<Item = &StreamMeta> {
        self.order.iter().filter_map(|uid| self.streams.get(uid))
    }

    /// The stream with this id, in whatever state.
    #[must_use]
    pub fn stream(&self, uid: StreamUid) -> Option<&StreamMeta> {
        self.streams.get(&uid)
    }

    /// The live stream with this id.
    #[must_use]
    pub fn live(&self, uid: StreamUid) -> Option<&StreamMeta> {
        self.streams.get(&uid).filter(|s| s.is_live())
    }

    /// The live stream with this name.
    #[must_use]
    pub fn named(&self, name: &str) -> Option<&StreamMeta> {
        let name = StreamName::new(name).ok()?;
        self.names.get(&name).and_then(|&uid| self.live(uid))
    }

    /// The tokens remembered for retries, oldest first.
    pub fn tokens(&self) -> impl ExactSizeIterator<Item = &Done> {
        self.tokens.iter()
    }

    /// The live stream that captures `subject`.
    #[must_use]
    pub fn capture(&self, subject: deras_proto::subject::Subject<'_>) -> Option<&StreamMeta> {
        self.subjects
            .capture(subject)
            .and_then(|&uid| self.live(uid))
    }

    /// Checks a request to create a stream.
    ///
    /// # Errors
    ///
    /// Why the stream cannot be created.
    pub fn plan_create(
        &self,
        request: &CreateStream<'_>,
        rng: &mut impl Rng,
    ) -> Result<Plan, CatalogError> {
        if let Some(retry) = self.retry(request.token, Op::Create, None)? {
            // A stream deleted since can no longer be compared, and the
            // retry gets the answer the first request got.
            if let Plan::Unchanged(uid) = retry
                && let Some(done) = self.streams.get(&uid)
                && done.name.as_str() != request.name
            {
                return Err(CatalogError::TokenReused {
                    token: request.token,
                });
            }
            return Ok(retry);
        }
        let name = StreamName::new(request.name)?;
        if self.names.contains_key(&name) {
            return Err(CatalogError::Exists {
                name: name.to_string(),
            });
        }
        let subjects = self.patterns(&request.subjects, None)?;
        let settings = Explicit::parse(request.settings.iter().copied())?;
        settings.limits()?;
        let count = match NonZeroU32::new(request.partitions) {
            Some(count) => count,
            None => self.limits.default_partitions,
        };
        self.check_partitions(count.get())?;
        if self.streams.len() >= self.limits.max_streams {
            return Err(CatalogError::TooManyStreams {
                max: self.limits.max_streams,
            });
        }
        Ok(Plan::Write(self.new_stream(
            name,
            subjects,
            count.get(),
            settings,
            token(request.token),
            rng,
        )))
    }

    fn new_stream(
        &self,
        name: StreamName,
        subjects: Vec<Pattern>,
        partitions: u32,
        settings: Explicit,
        token: Option<RequestToken>,
        rng: &mut impl Rng,
    ) -> Change {
        let uid = loop {
            let uid = StreamUid::new(random_u128(rng));
            if !self.streams.contains_key(&uid) {
                break uid;
            }
        };
        Change::Create {
            stream: StreamMeta {
                uid,
                name,
                epoch: 1,
                subjects,
                hash_version: HashVersion::Xxh3,
                partitions: self.new_partitions(0, partitions, rng),
                settings,
                subscriptions: Vec::new(),
                pending: Some(Pending::Create { token }),
                deleting: false,
            },
        }
    }

    /// The change that creates the dead-letter stream of `stream`, or `None`
    /// if there is one. It has one partition and captures no subject.
    ///
    /// # Errors
    ///
    /// Why it cannot be created.
    pub fn plan_dead_letter(
        &self,
        stream: StreamUid,
        rng: &mut impl Rng,
    ) -> Result<Option<Change>, CatalogError> {
        let stream = self.live(stream).ok_or_else(|| CatalogError::Unknown {
            stream: stream.to_string(),
        })?;
        let name = format!("{}{DEAD_LETTER_SUFFIX}", stream.name);
        let Ok(name) = StreamName::new(&name) else {
            return Err(CatalogError::DeadLetterName { name });
        };
        if self.names.contains_key(&name) {
            return Ok(None);
        }
        if self.streams.len() >= self.limits.max_streams {
            return Err(CatalogError::TooManyStreams {
                max: self.limits.max_streams,
            });
        }
        // Dead letters wait for somebody to look at them.
        // Limits that somebody sets later win over whoever reads them.
        let settings = Explicit::parse([("retention_ms", "-1"), ("keep_unread", "false")])?;
        Ok(Some(self.new_stream(
            name,
            Vec::new(),
            1,
            settings,
            None,
            rng,
        )))
    }

    /// Checks a request to create a subscription. A retry is answered with
    /// the stream; the subscription is the one with the request's name.
    ///
    /// # Errors
    ///
    /// Why the subscription cannot be created.
    pub fn plan_subscribe(
        &self,
        request: &Subscribe<'_>,
        rng: &mut impl Rng,
    ) -> Result<Plan, CatalogError> {
        if let Some(retry) = self.retry(request.token, Op::Subscribe, Some(request.stream))? {
            self.named_subscription(request.stream, request.name)?;
            return Ok(retry);
        }
        let stream = self
            .live(request.stream)
            .ok_or_else(|| CatalogError::Unknown {
                stream: request.stream.to_string(),
            })?;
        let name = SubscriptionName::new(request.name)?;
        if stream.subscription(name.as_str()).is_some() {
            return Err(CatalogError::SubscriptionExists {
                stream: stream.name.to_string(),
                name: name.to_string(),
            });
        }
        let filter = filter(request.filter)?;
        let settings = Explicit::parse(request.settings.iter().copied())?;
        if stream.subscriptions.len() >= self.limits.max_subscriptions {
            return Err(CatalogError::TooManySubscriptions {
                stream: stream.name.to_string(),
                max: self.limits.max_subscriptions,
            });
        }
        let uid = SubscriptionUid::new(random_u128(rng));
        Ok(Plan::Write(Change::Subscribe {
            uid: stream.uid,
            subscription: SubscriptionMeta {
                uid,
                name,
                epoch: 1,
                mode: request.mode,
                filter,
                start: request.start,
                settings,
            },
            token: token(request.token),
        }))
    }

    /// Checks a request to change a subscription's filter or settings.
    ///
    /// # Errors
    ///
    /// Why the subscription cannot change so.
    pub fn plan_alter_subscription(
        &self,
        request: &AlterSubscription<'_>,
    ) -> Result<Plan, CatalogError> {
        let op = Op::AlterSubscription;
        if let Some(retry) = self.retry(request.token, op, Some(request.stream))? {
            self.named_subscription(request.stream, request.name)?;
            return Ok(retry);
        }
        let current = self.named_subscription(request.stream, request.name)?;
        if current.epoch != request.expected_epoch {
            return Err(CatalogError::SubscriptionEpoch {
                name: current.name.to_string(),
                expected: request.expected_epoch,
                current: current.epoch,
            });
        }
        let mut subscription = current.clone();
        if let Some(text) = request.filter {
            subscription.filter = filter(text)?;
        }
        subscription
            .settings
            .change(request.settings.iter().copied())?;
        if subscription == *current {
            return Ok(Plan::Unchanged(request.stream));
        }
        subscription.epoch = current.epoch.saturating_add(1);
        Ok(Plan::Write(Change::AlterSubscription {
            uid: request.stream,
            subscription,
            token: token(request.token),
        }))
    }

    /// Checks a request to delete a subscription.
    ///
    /// # Errors
    ///
    /// Why the subscription cannot be deleted.
    pub fn plan_unsubscribe(
        &self,
        stream: StreamUid,
        name: &str,
        request_token: RequestToken,
    ) -> Result<Plan, CatalogError> {
        if let Some(retry) = self.retry(request_token, Op::Unsubscribe, Some(stream))? {
            return Ok(retry);
        }
        let subscription = self.named_subscription(stream, name)?.uid;
        Ok(Plan::Write(Change::Unsubscribe {
            uid: stream,
            subscription,
            token: token(request_token),
        }))
    }

    fn named_subscription(
        &self,
        stream: StreamUid,
        name: &str,
    ) -> Result<&SubscriptionMeta, CatalogError> {
        let stream = self.live(stream).ok_or_else(|| CatalogError::Unknown {
            stream: stream.to_string(),
        })?;
        stream
            .subscription(name)
            .ok_or_else(|| CatalogError::UnknownSubscription {
                stream: stream.name.to_string(),
                name: name.chars().take(64).collect(),
            })
    }

    /// Checks a request to change a stream's settings or partition count.
    ///
    /// # Errors
    ///
    /// Why the stream cannot change so.
    pub fn plan_alter(
        &self,
        request: &AlterStream<'_>,
        rng: &mut impl Rng,
    ) -> Result<Plan, CatalogError> {
        if let Some(retry) = self.retry(request.token, Op::Alter, Some(request.uid))? {
            return Ok(retry);
        }
        let stream = self.checked(request.uid, request.expected_epoch)?;
        let mut settings = stream.settings.clone();
        settings.change(request.settings.iter().copied())?;
        settings.limits()?;
        let current = stream.partition_count().get();
        let wanted = request.partitions.unwrap_or(current);
        if wanted < current {
            return Err(CatalogError::Shrink {
                name: stream.name.to_string(),
                current,
                requested: wanted,
            });
        }
        self.check_partitions(wanted)?;
        let epoch = stream.epoch.saturating_add(1);
        let token = token(request.token);
        if wanted > current {
            return Ok(Plan::Write(Change::Grow {
                uid: stream.uid,
                epoch,
                settings,
                added: self.new_partitions(current, wanted, rng),
                token,
            }));
        }
        if settings == stream.settings {
            return Ok(Plan::Unchanged(stream.uid));
        }
        Ok(Plan::Write(Change::Alter {
            uid: stream.uid,
            epoch,
            settings,
            token,
        }))
    }

    /// Checks a request to delete a stream.
    ///
    /// # Errors
    ///
    /// Why the stream cannot be deleted.
    pub fn plan_delete(
        &self,
        uid: StreamUid,
        expected_epoch: u64,
        request_token: RequestToken,
    ) -> Result<Plan, CatalogError> {
        if let Some(retry) = self.retry(request_token, Op::Delete, Some(uid))? {
            return Ok(retry);
        }
        let stream = self.checked(uid, expected_epoch)?;
        Ok(Plan::Write(Change::Delete {
            uid,
            epoch: stream.epoch.saturating_add(1),
            token: token(request_token),
        }))
    }

    /// Applies a change, written now or read back from the metadata log.
    ///
    /// # Errors
    ///
    /// The change does not fit the catalog; the catalog is unchanged.
    pub fn apply(&mut self, change: &Change) -> Result<(), ApplyError> {
        let uid = change.stream();
        let bad = |why| ApplyError { stream: uid, why };
        match change {
            Change::Create { stream } => self.apply_create(stream)?,
            Change::Grow {
                epoch,
                settings,
                added,
                token,
                ..
            } => {
                let stream = self.next_epoch(uid, *epoch)?;
                if added.is_empty() || !indexed(added, stream.partitions.len()) {
                    return Err(bad("the new partitions do not follow the old"));
                }
                stream.pending = Some(Pending::Grow {
                    epoch: *epoch,
                    settings: settings.clone(),
                    added: added.clone(),
                    token: *token,
                });
            }
            Change::Commit { .. } => {
                let stream = self.streams.get_mut(&uid).ok_or_else(|| bad("no stream"))?;
                let (op, token) = match stream.pending.take() {
                    Some(Pending::Create { token }) => (Op::Create, token),
                    Some(Pending::Grow {
                        epoch,
                        settings,
                        added,
                        token,
                    }) => {
                        stream.epoch = epoch;
                        stream.settings = settings;
                        stream.partitions.extend(added);
                        (Op::Alter, token)
                    }
                    None => return Err(bad("nothing to commit")),
                };
                self.remember(token, op, uid);
            }
            Change::Abort { .. } => {
                let stream = self.streams.get_mut(&uid).ok_or_else(|| bad("no stream"))?;
                match stream.pending.take() {
                    Some(Pending::Create { .. }) => self.forget(uid),
                    Some(Pending::Grow { .. }) => {}
                    None => return Err(bad("nothing to abort")),
                }
            }
            Change::Alter {
                epoch,
                settings,
                token,
                ..
            } => {
                let stream = self.next_epoch(uid, *epoch)?;
                stream.epoch = *epoch;
                stream.settings = settings.clone();
                self.remember(*token, Op::Alter, uid);
            }
            Change::Delete { epoch, token, .. } => {
                let stream = self.next_epoch(uid, *epoch)?;
                stream.epoch = *epoch;
                stream.deleting = true;
                // The name and subjects are free as soon as the deletion is
                // decided; the files go under the stream's id, not its name.
                let name = stream.name.clone();
                self.names.remove(&name);
                self.subjects.remove(&uid);
                self.remember(*token, Op::Delete, uid);
            }
            Change::Subscribe { .. }
            | Change::AlterSubscription { .. }
            | Change::Unsubscribe { .. } => self.apply_subscription(change)?,
            Change::Purge { .. } => {
                let stream = self.streams.get(&uid).ok_or_else(|| bad("no stream"))?;
                if !stream.deleting {
                    return Err(bad("the stream is not deleted"));
                }
                self.forget(uid);
            }
        }
        Ok(())
    }

    /// Applies a change to a stream's subscriptions; any other does nothing.
    fn apply_subscription(&mut self, change: &Change) -> Result<(), ApplyError> {
        let uid = change.stream();
        let bad = |why| ApplyError { stream: uid, why };
        match change {
            Change::Subscribe {
                subscription,
                token,
                ..
            } => {
                let stream = self.live_mut(uid)?;
                if subscription.epoch != 1
                    || stream
                        .subscriptions
                        .iter()
                        .any(|s| s.uid == subscription.uid || s.name == subscription.name)
                {
                    return Err(bad("the subscription is not a new one"));
                }
                stream.subscriptions.push(subscription.clone());
                self.remember(*token, Op::Subscribe, uid);
            }
            Change::AlterSubscription {
                subscription,
                token,
                ..
            } => {
                let current = self
                    .live_mut(uid)?
                    .subscriptions
                    .iter_mut()
                    .find(|s| s.uid == subscription.uid)
                    .ok_or_else(|| bad("no such subscription"))?;
                if current.epoch.checked_add(1) != Some(subscription.epoch)
                    || (&current.name, current.mode, current.start)
                        != (&subscription.name, subscription.mode, subscription.start)
                {
                    return Err(bad("the subscription does not follow the old one"));
                }
                current.clone_from(subscription);
                self.remember(*token, Op::AlterSubscription, uid);
            }
            Change::Unsubscribe {
                subscription,
                token,
                ..
            } => {
                let subscriptions = &mut self.live_mut(uid)?.subscriptions;
                let at = subscriptions
                    .iter()
                    .position(|s| s.uid == *subscription)
                    .ok_or_else(|| bad("no such subscription"))?;
                subscriptions.remove(at);
                self.remember(*token, Op::Unsubscribe, uid);
            }
            _ => {}
        }
        Ok(())
    }

    fn apply_create(&mut self, stream: &StreamMeta) -> Result<(), ApplyError> {
        let bad = |why| ApplyError {
            stream: stream.uid,
            why,
        };
        if self.streams.contains_key(&stream.uid) {
            return Err(bad("the stream exists"));
        }
        if !matches!(stream.pending, Some(Pending::Create { .. })) || stream.deleting {
            return Err(bad("a new stream must be pending"));
        }
        if self.names.contains_key(&stream.name) {
            return Err(bad("another stream has its name"));
        }
        if stream.partitions.is_empty() || !indexed(&stream.partitions, 0) {
            return Err(bad("its partitions are not numbered from 0"));
        }
        if !stream.subscriptions.is_empty() {
            return Err(bad("a new stream has subscriptions"));
        }
        if !captures(stream) {
            return Err(bad("it captures no subject"));
        }
        self.subjects
            .insert(stream.uid, &stream.subjects)
            .map_err(|_| bad("its subjects overlap another stream's"))?;
        self.names.insert(stream.name.clone(), stream.uid);
        self.streams.insert(stream.uid, stream.clone());
        self.order.push(stream.uid);
        Ok(())
    }

    /// The live, settled stream a change at `epoch` applies to.
    fn next_epoch(&mut self, uid: StreamUid, epoch: u64) -> Result<&mut StreamMeta, ApplyError> {
        let bad = |why| ApplyError { stream: uid, why };
        let stream = self
            .streams
            .get_mut(&uid)
            .filter(|s| !s.deleting && s.pending.is_none())
            .ok_or_else(|| bad("no live stream without a pending change"))?;
        if stream.epoch.checked_add(1) != Some(epoch) {
            return Err(bad("the epoch does not follow"));
        }
        Ok(stream)
    }

    fn live_mut(&mut self, uid: StreamUid) -> Result<&mut StreamMeta, ApplyError> {
        self.streams
            .get_mut(&uid)
            .filter(|stream| stream.is_live())
            .ok_or(ApplyError {
                stream: uid,
                why: "no live stream",
            })
    }

    /// Everything the catalog holds, for a snapshot.
    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            streams: self.streams().cloned().collect(),
            tokens: self.tokens.iter().copied().collect(),
            producers: ProducerIdSnapshot::default(),
        }
    }

    /// The catalog a snapshot stands for.
    ///
    /// # Errors
    ///
    /// The snapshot is not one a catalog writes.
    pub fn restore(limits: Limits, snapshot: Snapshot) -> Result<Self, ApplyError> {
        let mut catalog = Self::new(limits);
        if snapshot.tokens.len() > REMEMBERED_TOKENS {
            return Err(ApplyError {
                stream: StreamUid::new(0),
                why: "more request tokens than a catalog remembers",
            });
        }
        for stream in snapshot.streams {
            let bad = |why| ApplyError {
                stream: stream.uid,
                why,
            };
            if catalog.streams.contains_key(&stream.uid) {
                return Err(bad("the stream is in the snapshot twice"));
            }
            if stream.partitions.is_empty() || !indexed(&stream.partitions, 0) {
                return Err(bad("its partitions are not numbered from 0"));
            }
            if let Some(Pending::Grow { added, .. }) = &stream.pending
                && (added.is_empty() || !indexed(added, stream.partitions.len()))
            {
                return Err(bad("the new partitions do not follow the old"));
            }
            if !captures(&stream) {
                return Err(bad("it captures no subject"));
            }
            for (at, one) in stream.subscriptions.iter().enumerate() {
                let same = |s: &SubscriptionMeta| s.uid == one.uid || s.name == one.name;
                if stream.subscriptions[..at].iter().any(same) {
                    return Err(bad("two of its subscriptions are the same"));
                }
            }
            if stream.deleting && stream.pending.is_some() {
                return Err(bad("a deleted stream has a pending change"));
            }
            if !stream.deleting {
                if catalog.names.contains_key(&stream.name) {
                    return Err(bad("another stream has its name"));
                }
                catalog
                    .subjects
                    .insert(stream.uid, &stream.subjects)
                    .map_err(|_| bad("its subjects overlap another stream's"))?;
                catalog.names.insert(stream.name.clone(), stream.uid);
            }
            catalog.order.push(stream.uid);
            catalog.streams.insert(stream.uid, stream);
        }
        catalog.tokens = snapshot.tokens.into();
        Ok(catalog)
    }

    /// Removes every trace of a stream but its tokens.
    fn forget(&mut self, uid: StreamUid) {
        if let Some(stream) = self.streams.remove(&uid) {
            if self.names.get(&stream.name) == Some(&uid) {
                self.names.remove(&stream.name);
            }
            self.subjects.remove(&uid);
            self.order.retain(|&u| u != uid);
        }
    }

    fn remember(&mut self, token: Option<RequestToken>, op: Op, stream: StreamUid) {
        let Some(token) = token else { return };
        if self.tokens.len() == REMEMBERED_TOKENS {
            self.tokens.pop_front();
        }
        self.tokens.push_back(Done { token, op, stream });
    }

    /// `Some` for a retry of a request already done.
    fn retry(
        &self,
        request_token: RequestToken,
        op: Op,
        stream: Option<StreamUid>,
    ) -> Result<Option<Plan>, CatalogError> {
        let Some(token) = token(request_token) else {
            return Ok(None);
        };
        let Some(done) = self.tokens.iter().rev().find(|d| d.token == token) else {
            return Ok(None);
        };
        if done.op != op || stream.is_some_and(|s| s != done.stream) {
            return Err(CatalogError::TokenReused { token });
        }
        Ok(Some(Plan::Unchanged(done.stream)))
    }

    /// The live, settled stream, at the epoch the client expects.
    fn checked(&self, uid: StreamUid, expected_epoch: u64) -> Result<&StreamMeta, CatalogError> {
        let stream = self.live(uid).ok_or_else(|| CatalogError::Unknown {
            stream: uid.to_string(),
        })?;
        if stream.epoch != expected_epoch {
            return Err(CatalogError::Epoch {
                name: stream.name.to_string(),
                expected: expected_epoch,
                current: stream.epoch,
            });
        }
        Ok(stream)
    }

    fn check_partitions(&self, count: u32) -> Result<(), CatalogError> {
        let max = self.limits.max_partitions.get();
        if count > max {
            return Err(CatalogError::TooManyPartitions {
                requested: count,
                max,
            });
        }
        Ok(())
    }

    /// Parses and checks subject patterns for `owner`, a new stream if `None`.
    fn patterns(
        &self,
        given: &[&str],
        owner: Option<StreamUid>,
    ) -> Result<Vec<Pattern>, CatalogError> {
        if given.is_empty() {
            return Err(CatalogError::NoSubjects);
        }
        if given.len() > self.limits.max_subjects {
            return Err(CatalogError::TooManySubjects {
                count: given.len(),
                max: self.limits.max_subjects,
            });
        }
        let mut patterns = Vec::with_capacity(given.len());
        for &text in given {
            let pattern = Pattern::new(text).map_err(|error| CatalogError::Subject {
                pattern: text.chars().take(64).collect(),
                error,
            })?;
            // A new stream's id is not chosen yet; no stream has the nil id.
            let me = owner.unwrap_or(StreamUid::new(0));
            if let Some((existing, &other)) = self.subjects.overlap(&pattern, &me) {
                let stream = self
                    .streams
                    .get(&other)
                    .map_or_else(|| other.to_string(), |s| s.name.to_string());
                return Err(CatalogError::Overlap {
                    pattern: pattern.to_string(),
                    existing: existing.to_string(),
                    stream,
                });
            }
            if !patterns.contains(&pattern) {
                patterns.push(pattern);
            }
        }
        Ok(patterns)
    }

    /// Partitions `from..to`, with fresh ids.
    fn new_partitions(&self, from: u32, to: u32, rng: &mut impl Rng) -> Vec<PartitionMeta> {
        let mut taken: Vec<PartitionUid> = Vec::new();
        (from..to)
            .map(|index| {
                let uid = loop {
                    let uid = PartitionUid::new(random_u128(rng));
                    if !taken.contains(&uid) && !self.has_partition(uid) {
                        break uid;
                    }
                };
                taken.push(uid);
                PartitionMeta { uid, index }
            })
            .collect()
    }

    fn has_partition(&self, uid: PartitionUid) -> bool {
        self.streams.values().any(|s| {
            s.partitions.iter().any(|p| p.uid == uid)
                || matches!(&s.pending, Some(Pending::Grow { added, .. }) if added.iter().any(|p| p.uid == uid))
        })
    }
}

/// Whether the stream captures a subject, as every one does but those for
/// dead letters.
fn captures(stream: &StreamMeta) -> bool {
    !stream.subjects.is_empty() || stream.name.as_str().ends_with(DEAD_LETTER_SUFFIX)
}

/// The filter a request gives, none if it is empty.
fn filter(text: &str) -> Result<Option<SubjectFilter>, SubjectFilterError> {
    if text.is_empty() {
        return Ok(None);
    }
    SubjectFilter::parse(text).map(Some)
}

/// Whether `partitions` are numbered `first`, `first + 1`, and so on.
fn indexed(partitions: &[PartitionMeta], first: usize) -> bool {
    partitions
        .iter()
        .enumerate()
        .all(|(i, p)| usize::try_from(p.index).is_ok_and(|index| index == first + i))
}

fn token(token: RequestToken) -> Option<RequestToken> {
    (token.get() != 0).then_some(token)
}

/// A random id, never 0: 0 is no id.
fn random_u128(rng: &mut impl Rng) -> u128 {
    loop {
        let id = (u128::from(rng.next_u64()) << 64) | u128::from(rng.next_u64());
        if id != 0 {
            return id;
        }
    }
}
