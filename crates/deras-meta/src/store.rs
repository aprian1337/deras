// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The catalog on disk: every change goes to the metadata log before the
//! partition directories change, and startup brings the directories back in
//! line with the log.
//!
//! ```text
//! <data_dir>/
//! ├── meta/                 the metadata log (ADR 0009)
//! ├── streams/<stream_uid>/<partition_index>/
//! │   ├── partition.meta    which stream and partition this is
//! │   └── …                 the partition log
//! └── quarantine/           directories the log does not know, kept for a person to look at
//! ```
//!
//! Creating a stream writes a pending create, makes its directories, then
//! commits. Deleting writes the deletion, removes the directories, then
//! forgets the stream. A crash between the steps leaves a pending create or
//! a deletion in the log, and [`NodeStore::open`] undoes the one and
//! finishes the other. Files are removed only for a stream whose deletion
//! or undone creation is in the log.

use std::ffi::OsString;
use std::io;
use std::num::NonZeroU16;
use std::path::{Path, PathBuf};

use deras_io::{Fs, Rng};
use deras_proto::api::ProducerIdentity;
use deras_proto::{RequestToken, StreamUid};
use deras_storage::{LogConfig, MetaError, MetaLog, PartitionLog, StorageError, TailCache};

use crate::catalog::{
    AlterStream, AlterSubscription, ApplyError, Catalog, CatalogError, Change, CreateStream,
    Limits, PartitionMeta, Pending, Plan, StreamMeta, Subscribe,
};
use crate::codec::{self, DecodeError, Record};
use crate::partition_meta::{PartitionFile, PartitionFileError};
use crate::producers::{
    ProducerApplyError, ProducerChange, ProducerIdError, ProducerIdLimits, ProducerIds,
};
use crate::settings::StreamSettings;
use crate::shards::ShardMap;

const META: &str = "meta";
const STREAMS: &str = "streams";
const QUARANTINE: &str = "quarantine";

/// What [`NodeStore::open`] had to do to bring the directories in line with
/// the metadata log, for the node to log at startup.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Recovery {
    /// Copies of the metadata log rewritten after a crash or damage.
    pub meta_repaired: [bool; 2],
    /// Creates and partition increases a crash cut short, undone.
    pub undone: Vec<StreamUid>,
    /// Deletions a crash cut short, finished.
    pub deleted: Vec<StreamUid>,
    /// Directories the log does not know, moved under `quarantine/`, with
    /// where they were.
    pub quarantined: Vec<PathBuf>,
    /// `partition.meta` files missing or damaged, written again from the
    /// log.
    pub rewritten: Vec<PathBuf>,
}

/// Why the store cannot do what was asked.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StoreError {
    /// The request is refused; nothing changed.
    #[error(transparent)]
    Refused(#[from] CatalogError),
    /// An `InitProducerId` is refused; nothing changed.
    #[error(transparent)]
    Producer(#[from] ProducerIdError),
    /// The metadata log failed.
    #[error(transparent)]
    Meta(#[from] MetaError),
    /// A partition directory could not be made or removed.
    #[error("cannot {op} {path}: {source}")]
    Io {
        /// What was being done.
        op: &'static str,
        /// The file or directory.
        path: PathBuf,
        /// The error.
        #[source]
        source: io::Error,
    },
    /// A new partition log could not be made.
    #[error("cannot create the partition log in {path}: {source}")]
    Partition {
        /// Its directory.
        path: PathBuf,
        /// The error.
        #[source]
        source: StorageError,
    },
    /// `partition.meta` could not be written, or names another partition.
    #[error(transparent)]
    PartitionFile(#[from] PartitionFileError),
    /// A record in the metadata log cannot be read.
    #[error(
        "metadata log record {index} cannot be read: {source}; the node will not start on metadata it cannot read"
    )]
    Decode {
        /// The entry, counted from the first after the snapshot.
        index: usize,
        /// Why.
        #[source]
        source: DecodeError,
    },
    /// The metadata log holds a change that does not fit the catalog.
    #[error("{0}; the node will not start on metadata it cannot make sense of")]
    Apply(#[from] ApplyError),
    /// The metadata log holds a producer change that does not fit.
    #[error("{0}; the node will not start on metadata it cannot make sense of")]
    ProducerApply(#[from] ProducerApplyError),
    /// `streams/` holds data but there is no metadata log to say what it is.
    #[error(
        "{path} holds {count} stream directories but there is no metadata log; \
         restore {meta} from a backup, or move the stream directories away to start empty. \
         Deras does not guess what data is, and never deletes it"
    )]
    NoMetadata {
        /// The streams directory.
        path: PathBuf,
        /// Stream directories in it.
        count: usize,
        /// Where the metadata log belongs.
        meta: PathBuf,
    },
    /// A partition the log says exists has no directory.
    #[error(
        "{path} is missing, but the metadata log says stream {stream} has partition {index}; \
         restore the directory from a backup"
    )]
    PartitionMissing {
        /// The directory.
        path: PathBuf,
        /// The stream's name.
        stream: String,
        /// The partition's index.
        index: u32,
    },
    /// A partition directory's `partition.meta` names another partition.
    #[error(
        "{path} says it holds partition {found} but the metadata log puts partition {expected} there; \
         the directory was moved or copied by hand. Put it back where it came from"
    )]
    PartitionMismatch {
        /// The directory.
        path: PathBuf,
        /// What the log expects.
        expected: String,
        /// What the file says.
        found: String,
    },
    /// An earlier change failed part way; open the store again to finish
    /// or undo it.
    #[error("an earlier metadata change failed part way; restart the node to finish or undo it")]
    Poisoned,
}

impl StoreError {
    fn io<'a>(op: &'static str, path: &'a Path) -> impl FnOnce(io::Error) -> Self + 'a {
        move |source| Self::Io {
            op,
            path: path.to_path_buf(),
            source,
        }
    }
}

/// How a node keeps its streams.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct StoreOptions {
    /// Bounds on what the catalog accepts.
    pub limits: Limits,
    /// Shards the node serves partitions from.
    pub shards: NonZeroU16,
    /// The settings partition logs start from. Each stream's `fsync`
    /// replaces this one's.
    pub log: LogConfig,
    /// Bounds on the named producers remembered.
    pub producers: ProducerIdLimits,
}

impl StoreOptions {
    /// The default limits and log settings, on `shards` shards.
    #[must_use]
    pub const fn new(shards: NonZeroU16) -> Self {
        Self {
            limits: Limits::DEFAULT,
            shards,
            log: LogConfig::DEFAULT,
            producers: ProducerIdLimits::DEFAULT,
        }
    }
}

/// What a change request came to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Outcome {
    /// The change is done.
    Changed(StreamUid),
    /// Nothing was written: a retry of a change already done, or a change
    /// that changes nothing.
    Unchanged(StreamUid),
}

impl Outcome {
    /// The stream the request was about.
    #[must_use]
    pub const fn stream(self) -> StreamUid {
        match self {
            Self::Changed(uid) | Self::Unchanged(uid) => uid,
        }
    }
}

/// What a request about a subscription came to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Subscribed {
    /// Whether the subscription changed.
    pub outcome: Outcome,
    /// The dead-letter stream created for it, if there was none.
    pub dead_letter: Option<StreamUid>,
}

/// The node's streams, kept in its metadata log and its partition
/// directories.
pub struct NodeStore<S: Fs> {
    fs: S,
    root: PathBuf,
    log: MetaLog<S>,
    catalog: Catalog,
    producers: ProducerIds,
    shards: ShardMap,
    log_config: LogConfig,
    poisoned: bool,
}

impl<S: Fs + Clone> NodeStore<S> {
    /// Opens the store in `root`, creating it on an empty directory, and
    /// brings the partition directories in line with the metadata log.
    ///
    /// # Errors
    ///
    /// The metadata log is missing while streams exist, cannot be read, or
    /// a partition it lists is missing; or the file system fails. Nothing
    /// is deleted on any of these.
    pub async fn open(
        fs: S,
        root: impl Into<PathBuf>,
        options: StoreOptions,
    ) -> Result<(Self, Recovery), StoreError> {
        let StoreOptions {
            limits,
            shards,
            log: log_config,
            producers: producer_limits,
        } = options;
        let root = root.into();
        let meta = root.join(META);
        let streams = root.join(STREAMS);
        let dirs = fs
            .list_dirs(&root)
            .await
            .map_err(StoreError::io("list", &root))?;
        let has = |name: &str| dirs.iter().any(|d| d == name);
        let opened = if has(META) {
            match MetaLog::open(fs.clone(), &meta).await {
                Ok(opened) => Some(opened),
                Err(MetaError::Missing) => None,
                Err(e) => return Err(e.into()),
            }
        } else {
            None
        };
        let mut recovery = Recovery::default();
        let (log, catalog, producers) = if let Some((log, replay)) = opened {
            recovery.meta_repaired = replay.repaired;
            let (mut catalog, mut producers) = match replay.snapshot {
                Some(bytes) => {
                    let mut snapshot = codec::decode_snapshot(&bytes)
                        .map_err(|source| StoreError::Decode { index: 0, source })?;
                    let producers = core::mem::take(&mut snapshot.producers);
                    (
                        Catalog::restore(limits, snapshot)?,
                        ProducerIds::restore(producer_limits, producers)?,
                    )
                }
                None => (Catalog::new(limits), ProducerIds::new(producer_limits)),
            };
            for (index, entry) in replay.entries.iter().enumerate() {
                match codec::decode_record(entry)
                    .map_err(|source| StoreError::Decode { index, source })?
                {
                    Record::Stream(change) => catalog.apply(&change)?,
                    Record::Producer(change) => producers.apply(&change)?,
                }
            }
            producers.finish_replay();
            (log, catalog, producers)
        } else {
            if has(STREAMS) {
                let count = fs
                    .list_dirs(&streams)
                    .await
                    .map_err(StoreError::io("list", &streams))?
                    .len();
                if count > 0 {
                    return Err(StoreError::NoMetadata {
                        path: streams,
                        count,
                        meta,
                    });
                }
            }
            for (name, path) in [(META, &meta), (STREAMS, &streams)] {
                if !has(name) {
                    fs.create_dir(path)
                        .await
                        .map_err(StoreError::io("create", path))?;
                }
            }
            fs.sync_dir(&root)
                .await
                .map_err(StoreError::io("sync", &root))?;
            (
                MetaLog::create(fs.clone(), &meta).await?,
                Catalog::new(limits),
                ProducerIds::new(producer_limits),
            )
        };
        let shard_count = shards;
        let shards = ShardMap::new(shard_count);
        let mut store = Self {
            fs,
            root,
            log,
            catalog,
            producers,
            shards,
            log_config,
            poisoned: false,
        };
        store.reconcile(&mut recovery).await?;
        store.shards = ShardMap::build(shard_count, store.catalog.streams());
        Ok((store, recovery))
    }

    /// The streams.
    #[must_use]
    pub const fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// Which shard serves each partition.
    #[must_use]
    pub const fn shards(&self) -> &ShardMap {
        &self.shards
    }

    /// The directory of a stream's partition.
    #[must_use]
    pub fn partition_dir(&self, stream: StreamUid, index: u32) -> PathBuf {
        self.stream_dir(stream).join(index.to_string())
    }

    /// The settings a partition log of `stream` runs with.
    #[must_use]
    pub fn log_config(&self, stream: &StreamMeta) -> LogConfig {
        let mut config = self.log_config;
        config.fsync = StreamSettings::resolve(&stream.settings).fsync;
        config
    }

    /// Creates a stream: the log records it, then its partition directories
    /// are made, then the log commits it.
    ///
    /// # Errors
    ///
    /// The request is refused, or a write fails. After a failed write the
    /// store refuses changes until it is opened again, which undoes the
    /// half-made stream.
    pub async fn create(
        &mut self,
        request: &CreateStream<'_>,
        rng: &mut impl Rng,
        wall_ms: i64,
    ) -> Result<Outcome, StoreError> {
        self.check()?;
        match self.catalog.plan_create(request, rng)? {
            Plan::Unchanged(uid) => Ok(Outcome::Unchanged(uid)),
            Plan::Write(change) => self.create_planned(&change, wall_ms).await,
        }
    }

    async fn create_planned(
        &mut self,
        change: &Change,
        wall_ms: i64,
    ) -> Result<Outcome, StoreError> {
        let uid = change.stream();
        let result = async {
            self.write(change).await?;
            let stream = self.stream_or_poison(uid)?.clone();
            self.make_dir(&self.root.join(STREAMS), &self.stream_dir(uid))
                .await?;
            self.make_partitions(&stream, &stream.partitions, wall_ms)
                .await?;
            self.write(&Change::Commit { uid }).await
        }
        .await;
        self.poison_on(result)?;
        if let Some(stream) = self.catalog.stream(uid) {
            self.shards.place(stream);
        }
        Ok(Outcome::Changed(uid))
    }

    /// Changes a stream's settings, or adds partitions: the log records the
    /// new partitions, then their directories are made, then the log
    /// commits them with the new settings.
    ///
    /// # Errors
    ///
    /// As for [`create`](Self::create).
    pub async fn alter(
        &mut self,
        request: &AlterStream<'_>,
        rng: &mut impl Rng,
        wall_ms: i64,
    ) -> Result<Outcome, StoreError> {
        self.check()?;
        let change = match self.catalog.plan_alter(request, rng)? {
            Plan::Unchanged(uid) => return Ok(Outcome::Unchanged(uid)),
            Plan::Write(change) => change,
        };
        let uid = change.stream();
        let result = async {
            self.write(&change).await?;
            if let Change::Grow {
                ref added,
                ref settings,
                ..
            } = change
            {
                let mut stream = self.stream_or_poison(uid)?.clone();
                stream.settings = settings.clone();
                self.make_partitions(&stream, added, wall_ms).await?;
                self.write(&Change::Commit { uid }).await?;
            }
            Ok(())
        }
        .await;
        self.poison_on(result)?;
        if let Some(stream) = self.catalog.stream(uid) {
            self.shards.place(stream);
        }
        Ok(Outcome::Changed(uid))
    }

    /// Deletes a stream: the log records the deletion, then its directories
    /// are removed, then the log forgets it.
    ///
    /// # Errors
    ///
    /// As for [`create`](Self::create); opening the store again finishes a
    /// deletion a failure cut short.
    pub async fn delete(
        &mut self,
        uid: StreamUid,
        expected_epoch: u64,
        token: RequestToken,
    ) -> Result<Outcome, StoreError> {
        self.check()?;
        let change = match self.catalog.plan_delete(uid, expected_epoch, token)? {
            Plan::Unchanged(uid) => return Ok(Outcome::Unchanged(uid)),
            Plan::Write(change) => change,
        };
        if let Some(stream) = self.catalog.stream(uid) {
            self.shards.remove(stream);
        }
        let result = async {
            self.write(&change).await?;
            self.remove_stream(uid).await?;
            self.write(&Change::Purge { uid }).await
        }
        .await;
        self.poison_on(result)?;
        Ok(Outcome::Changed(uid))
    }

    /// Creates a subscription, after its stream's dead-letter stream if the
    /// subscription uses one and there is none. The partitions' journals
    /// learn of it from the catalog.
    ///
    /// # Errors
    ///
    /// As for [`create`](Self::create).
    pub async fn subscribe(
        &mut self,
        request: &Subscribe<'_>,
        rng: &mut impl Rng,
        wall_ms: i64,
    ) -> Result<Subscribed, StoreError> {
        self.check()?;
        let plan = self.catalog.plan_subscribe(request, rng)?;
        self.write_subscription(plan, rng, wall_ms).await
    }

    /// Changes a subscription's filter or settings. A dead-letter stream it
    /// uses from here on is created if there is none.
    ///
    /// # Errors
    ///
    /// As for [`create`](Self::create).
    pub async fn alter_subscription(
        &mut self,
        request: &AlterSubscription<'_>,
        rng: &mut impl Rng,
        wall_ms: i64,
    ) -> Result<Subscribed, StoreError> {
        self.check()?;
        let plan = self.catalog.plan_alter_subscription(request)?;
        self.write_subscription(plan, rng, wall_ms).await
    }

    /// Deletes a subscription. What the partitions' journals hold of it goes
    /// when they next look at the catalog.
    ///
    /// # Errors
    ///
    /// As for [`create`](Self::create).
    pub async fn unsubscribe(
        &mut self,
        stream: StreamUid,
        name: &str,
        token: RequestToken,
    ) -> Result<Outcome, StoreError> {
        self.check()?;
        let change = match self.catalog.plan_unsubscribe(stream, name, token)? {
            Plan::Unchanged(uid) => return Ok(Outcome::Unchanged(uid)),
            Plan::Write(change) => change,
        };
        let result = self.write(&change).await;
        self.poison_on(result)?;
        Ok(Outcome::Changed(stream))
    }

    async fn write_subscription(
        &mut self,
        plan: Plan,
        rng: &mut impl Rng,
        wall_ms: i64,
    ) -> Result<Subscribed, StoreError> {
        let change = match plan {
            Plan::Unchanged(stream) => {
                return Ok(Subscribed {
                    outcome: Outcome::Unchanged(stream),
                    dead_letter: None,
                });
            }
            Plan::Write(change) => change,
        };
        let stream = change.stream();
        let mut dead_letter = None;
        if let Change::Subscribe { subscription, .. }
        | Change::AlterSubscription { subscription, .. } = &change
        {
            let config = subscription.config();
            if config.dead_letter
                && let Some(create) = self.catalog.plan_dead_letter(stream, rng)?
            {
                self.create_planned(&create, wall_ms).await?;
                dead_letter = Some(create.stream());
            }
        }
        let result = self.write(&change).await;
        self.poison_on(result)?;
        Ok(Subscribed {
            outcome: Outcome::Changed(stream),
            dead_letter,
        })
    }

    /// Answers an `InitProducerId`: a fresh producer ID for an unnamed
    /// producer, or for a named one its ID with the epoch bumped, which
    /// fences the instance before (see [`ProducerIds`]). What the answer
    /// changes is in the metadata log before it is returned, so a restart
    /// never issues an ID twice or takes an epoch back.
    ///
    /// # Errors
    ///
    /// [`StoreError::Producer`] when the request is refused, and as for
    /// [`create`](Self::create) when a write fails.
    pub async fn init_producer(
        &mut self,
        name: Option<&str>,
        current: Option<ProducerIdentity>,
        wall_ms: i64,
    ) -> Result<ProducerIdentity, StoreError> {
        self.check()?;
        let plan = self.producers.plan_init(name, current, wall_ms)?;
        let result = async {
            for change in &plan.changes {
                self.write_producer(change).await?;
            }
            Ok(())
        }
        .await;
        self.poison_on(result)?;
        if let Some(id) = plan.issued {
            self.producers.issued(id);
        }
        Ok(plan.producer)
    }

    /// The producer IDs issued and the named producers.
    #[must_use]
    pub const fn producer_ids(&self) -> &ProducerIds {
        &self.producers
    }

    fn check(&self) -> Result<(), StoreError> {
        if self.poisoned {
            Err(StoreError::Poisoned)
        } else {
            Ok(())
        }
    }

    fn poison_on<T>(&mut self, result: Result<T, StoreError>) -> Result<T, StoreError> {
        if result.is_err() {
            self.poisoned = true;
        }
        result
    }

    fn stream_or_poison(&self, uid: StreamUid) -> Result<&StreamMeta, StoreError> {
        self.catalog.stream(uid).ok_or(StoreError::Poisoned)
    }

    fn stream_dir(&self, stream: StreamUid) -> PathBuf {
        self.root.join(STREAMS).join(stream.to_string())
    }

    /// Writes a change to the log, applies it, and compacts the log when
    /// it is due.
    async fn write(&mut self, change: &Change) -> Result<(), StoreError> {
        let mut bytes = Vec::new();
        codec::encode_change(change, &mut bytes);
        self.log.append(&bytes).await?;
        // The catalog planned this change, so it fits.
        self.catalog.apply(change)?;
        self.compact_if_due(bytes).await
    }

    /// As [`write`](Self::write), for a producer change.
    async fn write_producer(&mut self, change: &ProducerChange) -> Result<(), StoreError> {
        let mut bytes = Vec::new();
        codec::encode_producer_change(change, &mut bytes);
        self.log.append(&bytes).await?;
        // The registry planned this change, so it fits.
        self.producers.apply(change)?;
        self.compact_if_due(bytes).await
    }

    async fn compact_if_due(&mut self, mut bytes: Vec<u8>) -> Result<(), StoreError> {
        if self.log.needs_compaction() {
            bytes.clear();
            let mut snapshot = self.catalog.snapshot();
            snapshot.producers = self.producers.snapshot();
            codec::encode_snapshot(&snapshot, &mut bytes);
            self.log.compact(&bytes).await?;
        }
        Ok(())
    }

    /// Makes `dir` in `parent`, durably, unless it is there.
    async fn make_dir(&self, parent: &Path, dir: &Path) -> Result<(), StoreError> {
        match self.fs.create_dir(dir).await {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => return Ok(()),
            Err(e) => return Err(StoreError::io("create", dir)(e)),
        }
        self.fs
            .sync_dir(parent)
            .await
            .map_err(StoreError::io("sync", parent))
    }

    /// Makes the directory, `partition.meta` and empty log of each of
    /// `partitions`.
    async fn make_partitions(
        &self,
        stream: &StreamMeta,
        partitions: &[PartitionMeta],
        wall_ms: i64,
    ) -> Result<(), StoreError> {
        let parent = self.stream_dir(stream.uid);
        let config = self.log_config(stream);
        let mut cache = TailCache::new(0);
        for partition in partitions {
            let dir = self.partition_dir(stream.uid, partition.index);
            self.make_dir(&parent, &dir).await?;
            PartitionFile {
                stream: stream.uid,
                partition: partition.uid,
                index: partition.index,
                name: stream.name.clone(),
            }
            .write(&self.fs, &dir)
            .await?;
            let log = PartitionLog::create(
                self.fs.clone(),
                &dir,
                partition.uid,
                config,
                wall_ms,
                &mut cache,
            )
            .await
            .map_err(|source| StoreError::Partition {
                path: dir.clone(),
                source,
            })?;
            log.close(&mut cache)
                .await
                .map_err(|source| StoreError::Partition { path: dir, source })?;
        }
        Ok(())
    }

    /// Removes a stream's directory and everything in it, durably.
    async fn remove_stream(&self, uid: StreamUid) -> Result<(), StoreError> {
        let streams = self.root.join(STREAMS);
        let dir = self.stream_dir(uid);
        if remove_tree(&self.fs, &dir).await? {
            self.fs
                .sync_dir(&streams)
                .await
                .map_err(StoreError::io("sync", &streams))?;
        }
        Ok(())
    }

    /// Removes the directories of partitions `from..` of a stream.
    async fn remove_partitions(
        &self,
        uid: StreamUid,
        added: &[PartitionMeta],
    ) -> Result<(), StoreError> {
        let parent = self.stream_dir(uid);
        let mut removed = false;
        for partition in added {
            removed |= remove_tree(&self.fs, &self.partition_dir(uid, partition.index)).await?;
        }
        if removed {
            self.fs
                .sync_dir(&parent)
                .await
                .map_err(StoreError::io("sync", &parent))?;
        }
        Ok(())
    }

    /// Finishes or undoes what a crash cut short, and moves aside what the
    /// log does not know.
    async fn reconcile(&mut self, recovery: &mut Recovery) -> Result<(), StoreError> {
        let streams: Vec<StreamMeta> = self.catalog.streams().cloned().collect();
        for stream in &streams {
            let uid = stream.uid;
            if stream.deleting {
                self.remove_stream(uid).await?;
                self.write(&Change::Purge { uid }).await?;
                recovery.deleted.push(uid);
                continue;
            }
            match &stream.pending {
                Some(Pending::Create { .. }) => {
                    self.remove_stream(uid).await?;
                    self.write(&Change::Abort { uid }).await?;
                    recovery.undone.push(uid);
                    continue;
                }
                Some(Pending::Grow { added, .. }) => {
                    self.remove_partitions(uid, added).await?;
                    self.write(&Change::Abort { uid }).await?;
                    recovery.undone.push(uid);
                }
                None => {}
            }
            self.check_partitions(stream, recovery).await?;
        }
        self.quarantine_unknown(recovery).await
    }

    /// Checks that every partition of a live stream has its directory and a
    /// `partition.meta` that names it, and writes one that is missing or
    /// damaged.
    async fn check_partitions(
        &self,
        stream: &StreamMeta,
        recovery: &mut Recovery,
    ) -> Result<(), StoreError> {
        let parent = self.stream_dir(stream.uid);
        let present = list_dirs_or_none(&self.fs, &parent).await?;
        for partition in &stream.partitions {
            let dir = self.partition_dir(stream.uid, partition.index);
            if !present.iter().any(|d| *d == *partition.index.to_string()) {
                return Err(StoreError::PartitionMissing {
                    path: dir,
                    stream: stream.name.to_string(),
                    index: partition.index,
                });
            }
            let expected = PartitionFile {
                stream: stream.uid,
                partition: partition.uid,
                index: partition.index,
                name: stream.name.clone(),
            };
            match PartitionFile::read(&self.fs, &dir).await {
                Ok(Some(found)) => {
                    if (found.stream, found.partition, found.index)
                        != (expected.stream, expected.partition, expected.index)
                    {
                        return Err(StoreError::PartitionMismatch {
                            path: dir,
                            expected: describe(&expected),
                            found: describe(&found),
                        });
                    }
                }
                Ok(None) | Err(PartitionFileError::Corrupt { .. }) => {
                    expected.write(&self.fs, &dir).await?;
                    recovery.rewritten.push(dir);
                }
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    /// Moves every stream or partition directory the log does not know
    /// under `quarantine/`.
    async fn quarantine_unknown(&self, recovery: &mut Recovery) -> Result<(), StoreError> {
        let streams = self.root.join(STREAMS);
        let mut strays = Vec::new();
        for name in list_dirs_or_none(&self.fs, &streams).await? {
            let known = name
                .to_str()
                .and_then(parse_uid)
                .and_then(|uid| self.catalog.stream(uid));
            let Some(stream) = known else {
                strays.push(streams.join(&name));
                continue;
            };
            let dir = streams.join(&name);
            let count = stream.partitions.len();
            for part in list_dirs_or_none(&self.fs, &dir).await? {
                let ours = part
                    .to_str()
                    .and_then(parse_index)
                    .is_some_and(|i| i < count);
                if !ours {
                    strays.push(dir.join(&part));
                }
            }
        }
        if strays.is_empty() {
            return Ok(());
        }
        let quarantine = self.root.join(QUARANTINE);
        self.make_dir(&self.root, &quarantine).await?;
        let taken = list_dirs_or_none(&self.fs, &quarantine).await?;
        let mut n = taken.len();
        for stray in strays {
            let to = loop {
                let name = format!(
                    "{n}-{}",
                    stray
                        .strip_prefix(&streams)
                        .unwrap_or(&stray)
                        .to_string_lossy()
                        .replace(['/', '\\'], "-")
                );
                n += 1;
                if !taken.iter().any(|t| *t == *name) {
                    break quarantine.join(name);
                }
            };
            self.fs
                .rename(&stray, &to)
                .await
                .map_err(StoreError::io("move aside", &stray))?;
            let parent = stray.parent().unwrap_or(&streams).to_path_buf();
            self.fs
                .sync_dir(&parent)
                .await
                .map_err(StoreError::io("sync", &parent))?;
            self.fs
                .sync_dir(&quarantine)
                .await
                .map_err(StoreError::io("sync", &quarantine))?;
            recovery.quarantined.push(stray);
        }
        Ok(())
    }
}

fn describe(file: &PartitionFile) -> String {
    format!("{} of stream {} ({})", file.index, file.name, file.stream)
}

/// A stream directory's name: its id in 32 lowercase hex digits.
fn parse_uid(name: &str) -> Option<StreamUid> {
    let lower = name
        .bytes()
        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    if name.len() != 32 || !lower {
        return None;
    }
    u128::from_str_radix(name, 16).ok().map(StreamUid::new)
}

/// A partition directory's name: its index in decimal, no padding.
fn parse_index(name: &str) -> Option<usize> {
    let plain = !name.is_empty()
        && name.bytes().all(|b| b.is_ascii_digit())
        && (name == "0" || !name.starts_with('0'));
    if plain { name.parse().ok() } else { None }
}

async fn list_dirs_or_none<S: Fs>(fs: &S, dir: &Path) -> Result<Vec<OsString>, StoreError> {
    match fs.list_dirs(dir).await {
        Ok(dirs) => Ok(dirs),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(StoreError::io("list", dir)(e)),
    }
}

/// Removes `dir` and everything under it; `false` if it was not there.
/// Partition directories hold files and one level of subdirectories, so
/// this goes two levels down at most and keeps no deeper stack.
async fn remove_tree<S: Fs>(fs: &S, dir: &Path) -> Result<bool, StoreError> {
    let mut pending = vec![dir.to_path_buf()];
    let mut emptied: Vec<PathBuf> = Vec::new();
    while let Some(current) = pending.pop() {
        let files = match fs.list(&current).await {
            Ok(files) => files,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                if current == dir {
                    return Ok(false);
                }
                continue;
            }
            Err(e) => return Err(StoreError::io("list", &current)(e)),
        };
        for file in files {
            let path = current.join(file);
            fs.remove(&path)
                .await
                .map_err(StoreError::io("remove", &path))?;
        }
        for sub in list_dirs_or_none(fs, &current).await? {
            pending.push(current.join(sub));
        }
        emptied.push(current);
    }
    // Deepest first: each directory is empty once those under it are gone.
    for path in emptied.iter().rev() {
        fs.remove_dir(path)
            .await
            .map_err(StoreError::io("remove", path))?;
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use deras_io::mem::{MemFs, block_on};

    use super::*;

    #[test]
    fn a_missing_directory_lists_as_empty_and_removes_as_absent() {
        let fs = MemFs::new();
        block_on(async {
            fs.create_dir(Path::new("d")).await.unwrap();
            fs.create_dir(Path::new("d/sub")).await.unwrap();
            let gone = Path::new("gone");
            assert_eq!(
                list_dirs_or_none(&fs, gone).await.unwrap(),
                Vec::<OsString>::new()
            );
            assert!(!remove_tree(&fs, gone).await.unwrap());
            assert!(remove_tree(&fs, Path::new("d")).await.unwrap());
            assert_eq!(
                fs.list_dirs(Path::new("")).await.unwrap(),
                Vec::<OsString>::new()
            );
        });
    }
}
