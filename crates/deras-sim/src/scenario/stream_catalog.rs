// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A node's streams under crashes: creates, partition increases, setting
//! changes and deletes, some refused and some retried with their tokens,
//! with crashes at random file system operations, during a change and
//! during the recovery after it (issue #85).

use core::num::{NonZeroU16, NonZeroU32};
use std::path::Path;

use deras_io::mem::{MemFs, block_on};
use deras_io::{File, Fs, Instant, OpenMode, Rng, SeededRng, write_all_at};
use deras_meta::codec::Snapshot;
use deras_meta::{
    AlterStream, Catalog, Change, CreateStream, NodeStore, Outcome as Done, PartitionFile, Plan,
    Recovery, StoreError, StoreOptions, StreamMeta,
};
use deras_proto::route::{HashVersion, Router, even_starts};
use deras_proto::{RequestToken, StreamUid};
use deras_storage::{PartitionLog, TailCache};

use super::{Outcome, Violation, index};
use crate::TraceHash;

const ROOT: &str = "node";
const WALL_MS: i64 = 1_700_000_000_000;
/// Most crashes during one recovery.
const MAX_RECOVERY_CRASHES: u64 = 3;
const NAMES: [&str; 8] = [
    "orders",
    "payments",
    "audit",
    "clicks",
    "emails",
    "jobs",
    "orders.eu",
    "x",
];
/// Settings requests choose from: valid ones, a reset, and refused ones.
const SETTINGS: [(&str, Option<&str>); 9] = [
    ("fsync", Some("none")),
    ("fsync", Some("interval:50")),
    ("retention_ms", Some("3600000")),
    ("retention_bytes", Some("1048576")),
    ("max_message_bytes", Some("4096")),
    ("timestamp_type", Some("append")),
    ("retention_ms", None),
    ("retention_ms", Some("soon")),
    ("fsink", Some("none")),
];
/// Keys whose partitions are checked after every start.
const KEYS: [&[u8]; 4] = [b"", b"a", b"customer-42", b"\xff\x00\xff"];

/// What the scenario saw, beyond whether its invariants held.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct CatalogTally {
    /// Requests made, retries included.
    pub requests: u64,
    /// Requests that changed the streams.
    pub changes: u64,
    /// Requests refused, with nothing changed.
    pub refusals: u64,
    /// Retries answered without acting again.
    pub retries_answered: u64,
    /// Crashes during a change.
    pub crashes: u64,
    /// Crashes during the recovery after one.
    pub recovery_crashes: u64,
    /// Changes a crash cut short that the restart undid or finished.
    pub recovered: u64,
    /// Directories the node did not know, moved aside.
    pub quarantined: u64,
}

/// The result of one stream catalog run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogOutcome {
    /// Seed, trace, steps, and whether every invariant held.
    pub outcome: Outcome,
    /// What happened along the way.
    pub tally: CatalogTally,
}

/// Runs the stream catalog scenario for `seed`.
///
/// Requests to create, grow, change and delete streams arrive one after
/// another, drawn from the streams there are, with stale epochs, bad
/// settings and overlapping subjects among them. Now and then the file
/// system halts after a few more changes and the node crashes, sometimes
/// tearing writes, and restarts, sometimes crashing again while it
/// recovers; then the request is retried with its token. Now and then a
/// directory the node never made turns up.
///
/// - Every request does what the catalog alone plans for it: the change,
///   the same refusal, or the answer to a retry, with nothing changed.
/// - After every restart: the streams are as before the request a crash cut
///   short or as after it; every live partition has its directory, a
///   `partition.meta` naming it and a log that opens, and no other
///   directory is left; a directory the node did not make is moved aside
///   with what it holds; partitions are spread over shards within one of
///   each other, and keys go to the partitions their hash ranges give.
/// - A retry with the request's token acts only if the request did not land,
///   and ends with the streams as after it.
/// - At the end, after a crash, the streams are as they were.
#[must_use]
pub fn stream_catalog(seed: u64) -> CatalogOutcome {
    stream_catalog_with(seed, CatalogPlant::Nothing)
}

/// A bug to plant in a stream catalog run, to show that its checks catch it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CatalogPlant {
    /// No bug: the run of [`stream_catalog`].
    Nothing,
    /// The node draws the ids of a new stream or partition other than the
    /// catalog plans, as if it used its own randomness.
    OtherIds,
    /// Keys are routed as if the stream had one partition more.
    WrongRoute,
    /// A directory moved aside loses what it held.
    LoseQuarantined,
    /// The node forgets the tokens of the requests it answered before a
    /// restart, so a retry after a crash is taken for a new request.
    ForgetTokens,
}

/// Runs the stream catalog scenario for `seed` with `plant` planted. With
/// [`CatalogPlant::Nothing`] it is [`stream_catalog`]; with any other bug, a
/// run that meets the bug fails.
#[must_use]
pub fn stream_catalog_with(seed: u64, plant: CatalogPlant) -> CatalogOutcome {
    let mut run = Run::new(seed);
    run.plant = plant;
    let result = block_on(run.run());
    CatalogOutcome {
        outcome: Outcome {
            seed,
            trace: run.trace,
            steps: run.steps,
            result,
        },
        tally: run.tally,
    }
}

/// A request, kept so that it can be retried.
#[derive(Clone, Debug)]
enum Request {
    Create {
        name: &'static str,
        subject: String,
        partitions: u32,
        settings: Vec<(&'static str, &'static str)>,
    },
    Alter {
        uid: StreamUid,
        epoch: u64,
        partitions: Option<u32>,
        settings: Vec<(&'static str, Option<&'static str>)>,
    },
    Delete {
        uid: StreamUid,
        epoch: u64,
    },
}

struct Run {
    rng: SeededRng,
    fs: MemFs,
    options: StoreOptions,
    trace: TraceHash,
    steps: u64,
    tally: CatalogTally,
    plant: CatalogPlant,
}

impl Run {
    fn new(seed: u64) -> Self {
        let mut rng = SeededRng::new(seed);
        let shards = NonZeroU16::new(1 + u16::try_from(rng.below(8)).unwrap_or(0))
            .unwrap_or(NonZeroU16::MIN);
        let mut options = StoreOptions::new(shards);
        options.limits.max_streams = 6;
        options.limits.max_partitions = NonZeroU32::new(12).unwrap_or(NonZeroU32::MIN);
        options.limits.default_partitions =
            NonZeroU32::new(1 + u32::try_from(rng.below(3)).unwrap_or(0))
                .unwrap_or(NonZeroU32::MIN);
        // Small files keep the in-memory file system quick.
        options.log.segment.preallocate_bytes = 4096;
        options.log.segment.write_buffer_bytes = 4096;
        Self {
            rng,
            fs: MemFs::new(),
            options,
            trace: TraceHash::new(),
            steps: 0,
            tally: CatalogTally::default(),
            plant: CatalogPlant::Nothing,
        }
    }

    fn violation(&self, message: String) -> Violation {
        Violation {
            at: Instant::from_nanos(self.steps),
            message,
        }
    }

    async fn run(&mut self) -> Result<(), Violation> {
        let fs = self.fs.clone();
        let made = async {
            fs.create_dir(Path::new(ROOT)).await?;
            fs.sync_dir(Path::new("")).await
        };
        made.await
            .map_err(|e| self.violation(format!("set up: {e}")))?;
        let mut store = self.start().await?;
        let requests = 60 + self.rng.below(140);
        for _ in 0..requests {
            if self.rng.chance(1, 12) {
                self.plant_stray().await?;
            }
            if self.rng.chance(1, 10) {
                drop(store);
                self.fs.crash();
                store = self.start().await?;
            }
            let request = self.next_request(store.catalog());
            store = self.serve(store, &request).await?;
        }
        let before = store.catalog().snapshot();
        drop(store);
        self.fs.crash();
        let store = self.start().await?;
        if store.catalog().snapshot() != before {
            return Err(self.violation("the streams changed across a clean restart".into()));
        }
        Ok(())
    }

    /// Draws a request from the streams there are.
    fn next_request(&mut self, catalog: &Catalog) -> Request {
        let live: Vec<(StreamUid, u64, usize)> = catalog
            .streams()
            .filter(|s| s.is_live())
            .map(|s| (s.uid, s.epoch, s.partitions.len()))
            .collect();
        let pick = self.rng.below(10);
        if live.is_empty() || pick < 3 {
            let name = NAMES[index(self.rng.below(NAMES.len() as u64))];
            // Mostly its own subjects; now and then a pattern that
            // overlaps every stream's.
            let subject = if self.rng.chance(1, 8) {
                ">".to_owned()
            } else {
                format!("{name}.>")
            };
            let mut settings = Vec::new();
            if self.rng.chance(1, 3) {
                let (name, value) = SETTINGS[index(self.rng.below(SETTINGS.len() as u64))];
                settings.push((name, value.unwrap_or("")));
            }
            return Request::Create {
                name,
                subject,
                partitions: u32::try_from(self.rng.below(5)).unwrap_or(0),
                settings,
            };
        }
        let (uid, epoch, count) = live[index(self.rng.below(live.len() as u64))];
        // Now and then a client that read an older epoch.
        let epoch = if self.rng.chance(1, 10) {
            epoch.saturating_sub(1)
        } else {
            epoch
        };
        if pick < 8 {
            let partitions = self.rng.chance(1, 2).then(|| {
                let count = u32::try_from(count).unwrap_or(u32::MAX);
                // Mostly more partitions, sometimes fewer, sometimes too many.
                count
                    .saturating_add(u32::try_from(self.rng.below(5)).unwrap_or(0))
                    .saturating_sub(1)
            });
            let mut settings = Vec::new();
            if partitions.is_none() || self.rng.chance(1, 2) {
                settings.push(SETTINGS[index(self.rng.below(SETTINGS.len() as u64))]);
            }
            Request::Alter {
                uid,
                epoch,
                partitions,
                settings,
            }
        } else {
            Request::Delete { uid, epoch }
        }
    }

    /// Makes `request`, crashing the node now and then, and checks what it
    /// did against what the catalog alone plans.
    async fn serve(
        &mut self,
        mut store: NodeStore<MemFs>,
        request: &Request,
    ) -> Result<NodeStore<MemFs>, Violation> {
        let token = if self.rng.chance(3, 4) {
            RequestToken::new(u128::from(self.rng.next_u64()) | 1)
        } else {
            RequestToken::new(0)
        };
        let ids = self.rng.next_u64();
        let before = store.catalog().snapshot();
        let planned = self.plan(&before, request, token, ids)?;
        let halt = self.rng.chance(1, 5).then(|| self.rng.below(40));
        if let Some(halt) = halt {
            self.fs.faults().halt_after(halt);
        }
        self.steps += 1;
        self.tally.requests += 1;
        let made = if self.plant == CatalogPlant::OtherIds {
            !ids
        } else {
            ids
        };
        let result = make(&mut store, request, token, made).await;
        self.trace.write_debug(&(request, token, &result));
        if self.fs.halted() {
            self.tally.crashes += 1;
            drop(store);
            self.crash();
            let mut store = self.start().await?;
            let now = store.catalog().snapshot();
            let after = planned.as_ref().map_or(&before, |(after, _)| after);
            let landed = now == *after;
            if !landed && now != before {
                return Err(self.violation(format!(
                    "after a crash during {request:?} the streams are neither as before nor as after it"
                )));
            }
            if landed && now != before {
                self.tally.changes += 1;
            } else if now != *after {
                self.tally.recovered += 1;
            }
            if token.get() != 0 || !landed {
                let planned = planned.as_ref().map(|(_, changes)| *changes);
                self.retry(&mut store, request, token, ids, planned, landed, after)
                    .await?;
            }
            return Ok(store);
        }
        self.fs.faults().halt_after(u64::MAX);
        let refused = planned.is_none();
        match (result, planned) {
            (Ok(Done::Changed(_)), Some((after, true))) => {
                if store.catalog().snapshot() != after {
                    return Err(self.violation(format!(
                        "{request:?} left the streams other than the catalog planned"
                    )));
                }
                self.tally.changes += 1;
            }
            (Ok(Done::Unchanged(_)), Some((after, false))) => {
                if store.catalog().snapshot() != after {
                    return Err(
                        self.violation(format!("{request:?} changed what it called unchanged"))
                    );
                }
                if token.get() != 0 {
                    self.tally.retries_answered += 1;
                }
            }
            (Err(StoreError::Refused(_)), None) => {
                if store.catalog().snapshot() != before {
                    return Err(
                        self.violation(format!("{request:?} was refused but changed the streams"))
                    );
                }
                self.tally.refusals += 1;
            }
            (result, planned) => {
                return Err(self.violation(format!(
                    "{request:?} came to {result:?}, but the catalog planned {}",
                    match planned {
                        None => "a refusal",
                        Some((_, true)) => "a change",
                        Some((_, false)) => "no change",
                    }
                )));
            }
        }
        // A retry of a request that was answered gets the same answer.
        if token.get() != 0 && self.rng.chance(1, 4) {
            self.retry_answered(&mut store, request, token, ids, refused)
                .await?;
        }
        Ok(store)
    }

    /// Sends `request` again, with its token, after it was answered: a
    /// change or no change is answered as no change, and a refusal is
    /// refused again, with the streams left as they are.
    async fn retry_answered(
        &mut self,
        store: &mut NodeStore<MemFs>,
        request: &Request,
        token: RequestToken,
        ids: u64,
        refused: bool,
    ) -> Result<(), Violation> {
        let after = store.catalog().snapshot();
        self.steps += 1;
        self.tally.requests += 1;
        let again = make(store, request, token, ids).await;
        self.trace.write_debug(&again);
        let fine = match again {
            Ok(Done::Unchanged(_)) => !refused,
            Err(StoreError::Refused(_)) => refused,
            _ => false,
        };
        if !fine {
            return Err(self.violation(format!(
                "a retry of {request:?} was not answered as the first request was"
            )));
        }
        if store.catalog().snapshot() != after {
            return Err(self.violation(format!("a retry of {request:?} acted again")));
        }
        if refused {
            self.tally.refusals += 1;
        } else {
            self.tally.retries_answered += 1;
        }
        Ok(())
    }

    /// The streams after `request`, from the catalog alone, and whether it
    /// changes them; `None` for a refusal.
    fn plan(
        &self,
        before: &Snapshot,
        request: &Request,
        token: RequestToken,
        ids: u64,
    ) -> Result<Option<(Snapshot, bool)>, Violation> {
        let mut catalog = Catalog::restore(self.options.limits, before.clone())
            .map_err(|e| self.violation(format!("restore the catalog: {e}")))?;
        let mut rng = SeededRng::new(ids);
        let plan = match request {
            Request::Create {
                name,
                subject,
                partitions,
                settings,
            } => {
                let mut create = CreateStream::new(name, vec![subject.as_str()]);
                create.partitions = *partitions;
                create.settings.clone_from(settings);
                create.token = token;
                catalog.plan_create(&create, &mut rng)
            }
            Request::Alter {
                uid,
                epoch,
                partitions,
                settings,
            } => {
                let mut alter = AlterStream::new(*uid, *epoch);
                alter.partitions = *partitions;
                alter.settings.clone_from(settings);
                alter.token = token;
                catalog.plan_alter(&alter, &mut rng)
            }
            Request::Delete { uid, epoch } => catalog.plan_delete(*uid, *epoch, token),
        };
        let change = match plan {
            Err(_) => return Ok(None),
            Ok(Plan::Unchanged(_)) => return Ok(Some((catalog.snapshot(), false))),
            Ok(Plan::Write(change)) => change,
            Ok(other) => {
                return Err(self.violation(format!("a plan this run does not know: {other:?}")));
            }
        };
        let uid = change.stream();
        let follow = match change {
            Change::Create { .. } | Change::Grow { .. } => Some(Change::Commit { uid }),
            Change::Delete { .. } => Some(Change::Purge { uid }),
            _ => None,
        };
        for change in [Some(change), follow].into_iter().flatten() {
            catalog
                .apply(&change)
                .map_err(|e| self.violation(format!("apply a planned change: {e}")))?;
        }
        Ok(Some((catalog.snapshot(), true)))
    }

    /// Retries `request` after a restart and checks it lands once: a change
    /// that landed is answered, one that did not is made, and a refusal is
    /// refused again.
    #[expect(
        clippy::too_many_arguments,
        reason = "one request, its plan and what the crash left"
    )]
    async fn retry(
        &mut self,
        store: &mut NodeStore<MemFs>,
        request: &Request,
        token: RequestToken,
        ids: u64,
        planned: Option<bool>,
        landed: bool,
        after: &Snapshot,
    ) -> Result<(), Violation> {
        self.steps += 1;
        self.tally.requests += 1;
        let token = if self.plant == CatalogPlant::ForgetTokens {
            RequestToken::new(0)
        } else {
            token
        };
        let result = make(store, request, token, ids).await;
        self.trace.write_debug(&result);
        let now = store.catalog().snapshot();
        let fine = match (&result, planned) {
            (Ok(Done::Unchanged(_)), Some(false)) | (Err(StoreError::Refused(_)), None) => true,
            (Ok(Done::Unchanged(_)), Some(true)) => landed,
            (Ok(Done::Changed(_)), Some(true)) => !landed,
            _ => false,
        };
        if !fine || now != *after {
            return Err(self.violation(format!(
                "retrying {request:?} after a crash came to {result:?} with the streams {}",
                if now == *after {
                    "as planned"
                } else {
                    "not as planned"
                }
            )));
        }
        if planned == Some(true) && !landed {
            self.tally.changes += 1;
        } else {
            self.tally.retries_answered += 1;
        }
        Ok(())
    }

    /// A power loss: unsynced writes lost or, half the time, torn.
    fn crash(&mut self) {
        if self.rng.chance(1, 2) {
            let mut keep = SeededRng::new(self.rng.next_u64());
            self.fs.crash_with(512, || keep.chance(1, 2));
        } else {
            self.fs.crash();
        }
    }

    /// Opens the store, crashing during recovery now and then, and checks
    /// what it holds.
    async fn start(&mut self) -> Result<NodeStore<MemFs>, Violation> {
        let mut crashes = 0;
        let (store, recovery) = loop {
            let halt = (crashes < MAX_RECOVERY_CRASHES && self.rng.chance(1, 4))
                .then(|| self.rng.below(12));
            if let Some(halt) = halt {
                self.fs.faults().halt_after(halt);
            }
            let result = NodeStore::open(self.fs.clone(), ROOT, self.options).await;
            if self.fs.halted() {
                crashes += 1;
                self.tally.recovery_crashes += 1;
                drop(result);
                self.crash();
                continue;
            }
            self.fs.faults().halt_after(u64::MAX);
            match result {
                Ok(opened) => break opened,
                Err(e) => return Err(self.violation(format!("the node did not start: {e}"))),
            }
        };
        self.trace.write_debug(&recovery);
        self.tally.quarantined += recovery.quarantined.len() as u64;
        self.check(&store, &recovery).await?;
        Ok(store)
    }

    /// Puts a directory the node never made under `streams/`, holding a
    /// file, as an operator or an older version might.
    async fn plant_stray(&mut self) -> Result<(), Violation> {
        let dir = Path::new(ROOT).join("streams").join(format!(
            "{}",
            StreamUid::new(u128::from(self.rng.next_u64()) << 64)
        ));
        let fs = self.fs.clone();
        let planted = async {
            fs.create_dir(&dir).await?;
            let file = fs.open(&dir.join("data"), OpenMode::Create).await?;
            write_all_at(&file, b"not the node's".to_vec(), 0).await.0?;
            file.sync_data().await?;
            fs.sync_dir(&dir).await?;
            fs.sync_dir(dir.parent().unwrap_or(&dir)).await
        };
        match planted.await {
            Ok(()) => Ok(()),
            // `streams/` is made on first start, which may not have lasted.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(self.violation(format!("plant a stray directory: {e}"))),
        }
    }

    /// Checks the directories, shards and routing against the catalog.
    async fn check(&self, store: &NodeStore<MemFs>, recovery: &Recovery) -> Result<(), Violation> {
        let streams = Path::new(ROOT).join("streams");
        let mut expected: Vec<String> = store
            .catalog()
            .streams()
            .map(|s| s.uid.to_string())
            .collect();
        expected.sort();
        let found = dirs(&self.fs, &streams).await;
        if found != expected {
            return Err(self.violation(format!(
                "stream directories {found:?} are not the streams {expected:?}"
            )));
        }
        for moved in &recovery.quarantined {
            let name = moved.file_name().and_then(|n| n.to_str()).unwrap_or("");
            let aside = dirs(&self.fs, &Path::new(ROOT).join("quarantine")).await;
            let Some(kept) = aside.iter().find(|a| a.ends_with(name)) else {
                return Err(self.violation(format!("{} was not moved aside", moved.display())));
            };
            let data = Path::new(ROOT).join("quarantine").join(kept).join("data");
            if self.plant == CatalogPlant::LoseQuarantined {
                let _ = self.fs.remove(&data).await;
            }
            if !matches!(read(&self.fs, &data).await, Ok(bytes) if bytes == b"not the node's") {
                return Err(self.violation(format!("{} lost what it held", moved.display())));
            }
        }
        let mut cache = TailCache::new(0);
        for stream in store.catalog().streams() {
            if !stream.is_live() {
                return Err(self.violation(format!("{stream:?} is not settled after a start")));
            }
            if stream.hash_version != HashVersion::Xxh3 {
                return Err(self.violation(format!("{stream:?} routes by an unknown hash")));
            }
            let mut parts: Vec<String> = (0..stream.partitions.len())
                .map(|i| i.to_string())
                .collect();
            parts.sort();
            let dir = streams.join(stream.uid.to_string());
            let found = dirs(&self.fs, &dir).await;
            if found != parts {
                return Err(self.violation(format!(
                    "{} has partition directories {found:?}, not {parts:?}",
                    stream.name.as_str()
                )));
            }
            for partition in &stream.partitions {
                let dir = dir.join(partition.index.to_string());
                let file = PartitionFile::read(&self.fs, &dir).await;
                let named = matches!(
                    &file,
                    Ok(Some(f)) if (f.stream, f.partition, f.index) == (stream.uid, partition.uid, partition.index)
                );
                if !named {
                    return Err(self.violation(format!("{} holds {file:?}", dir.display())));
                }
                let log = PartitionLog::open(
                    self.fs.clone(),
                    &dir,
                    partition.uid,
                    store.log_config(stream),
                    WALL_MS,
                    &mut cache,
                )
                .await;
                match log {
                    Ok((log, _)) => {
                        let _ = log.close(&mut cache).await;
                    }
                    Err(e) => {
                        return Err(self.violation(format!("{} does not open: {e}", dir.display())));
                    }
                }
                if store.shards().shard(partition.uid).is_none() {
                    return Err(self.violation(format!("{} has no shard", dir.display())));
                }
            }
            self.check_routing(stream)?;
        }
        let load = store.shards().load();
        let (min, max) = (load.iter().min(), load.iter().max());
        if let (Some(min), Some(max)) = (min, max)
            && max - min > 1
        {
            return Err(self.violation(format!("partitions are spread unevenly: {load:?}")));
        }
        Ok(())
    }

    /// Checks that keys go to the partitions their hash ranges give.
    fn check_routing(&self, stream: &StreamMeta) -> Result<(), Violation> {
        let count = stream.partition_count();
        let route_count = if self.plant == CatalogPlant::WrongRoute {
            count.saturating_add(1)
        } else {
            count
        };
        let starts: Vec<u64> = even_starts(route_count).collect();
        let router = Router::new(stream.hash_version, &starts)
            .map_err(|e| self.violation(format!("route {}: {e}", stream.name.as_str())))?;
        for key in KEYS {
            let hash = stream.hash_version.hash(key);
            let reference = (u128::from(hash) * u128::from(count.get())) >> 64;
            if u128::from(router.partition_of_key(key)) != reference {
                return Err(self.violation(format!("key {key:?} goes to the wrong partition")));
            }
        }
        Ok(())
    }
}

/// Makes `request` on the store.
async fn make(
    store: &mut NodeStore<MemFs>,
    request: &Request,
    token: RequestToken,
    ids: u64,
) -> Result<Done, StoreError> {
    let mut rng = SeededRng::new(ids);
    match request {
        Request::Create {
            name,
            subject,
            partitions,
            settings,
        } => {
            let mut create = CreateStream::new(name, vec![subject.as_str()]);
            create.partitions = *partitions;
            create.settings.clone_from(settings);
            create.token = token;
            store.create(&create, &mut rng, WALL_MS).await
        }
        Request::Alter {
            uid,
            epoch,
            partitions,
            settings,
        } => {
            let mut alter = AlterStream::new(*uid, *epoch);
            alter.partitions = *partitions;
            alter.settings.clone_from(settings);
            alter.token = token;
            store.alter(&alter, &mut rng, WALL_MS).await
        }
        Request::Delete { uid, epoch } => store.delete(*uid, *epoch, token).await,
    }
}

async fn dirs(fs: &MemFs, at: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs
        .list_dirs(at)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|n| n.to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

async fn read(fs: &MemFs, path: &Path) -> std::io::Result<Vec<u8>> {
    let file = fs.open(path, OpenMode::Existing).await?;
    let len = usize::try_from(file.size().await?).unwrap_or(0);
    let (result, bytes) = file.read_at(Vec::with_capacity(len), 0).await;
    result?;
    Ok(bytes)
}
