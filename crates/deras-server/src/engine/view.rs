// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What every shard knows of the node's streams: an immutable snapshot that
//! the metadata shard builds after each change and hands to every shard.
//!
//! A shard routes each request by its [`View`], answers `Metadata` and
//! `DescribeStream` from it, and checks produced subjects against it. The
//! only part that moves between snapshots is each partition's [`Offsets`],
//! which the owning shard updates as it commits.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use deras_meta::{Explicit, ShardMap, StreamMeta, StreamSettings};
use deras_proto::route::even_starts;
use deras_proto::subject::{Pattern, Subject};
use deras_proto::{Offset, PartitionUid, ShardId, StreamUid};

/// A partition's first and committed offsets, written by the shard that
/// owns it and read by any shard that describes it.
#[derive(Debug, Default)]
pub struct Offsets {
    start: AtomicU64,
    end: AtomicU64,
}

impl Offsets {
    /// Offsets of an empty partition.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Records the partition's first offset and its committed offset.
    pub fn set(&self, start: Offset, end: Offset) {
        // Each value is read alone, so neither needs to order with the other.
        self.start.store(start.get(), Ordering::Relaxed);
        self.end.store(end.get(), Ordering::Relaxed);
    }

    /// The first offset the partition still holds.
    #[must_use]
    pub fn start(&self) -> Offset {
        Offset::new(self.start.load(Ordering::Relaxed))
    }

    /// The committed offset: the one after the last batch that counts as
    /// written.
    #[must_use]
    pub fn end(&self) -> Offset {
        Offset::new(self.end.load(Ordering::Relaxed))
    }
}

/// One partition of a stream, as every shard sees it.
#[derive(Clone, Debug)]
pub struct PartitionView {
    /// Its identity.
    pub uid: PartitionUid,
    /// Its index in the stream.
    pub index: u32,
    /// The first key hash it owns.
    pub hash_first: u64,
    /// The last key hash it owns.
    pub hash_last: u64,
    /// The shard that serves it.
    pub shard: ShardId,
    /// Its offsets, as its shard last committed.
    pub offsets: Arc<Offsets>,
}

/// One live stream, as every shard sees it.
#[derive(Debug)]
pub struct StreamView {
    /// Its identity.
    pub uid: StreamUid,
    /// Its name.
    pub name: String,
    /// Its epoch, which every change raises.
    pub epoch: u64,
    /// The subject patterns it captures.
    pub subjects: Vec<Pattern>,
    /// The settings it sets itself.
    pub explicit: Explicit,
    /// The settings in effect, typed.
    pub settings: StreamSettings,
    /// Its partitions, by index.
    pub partitions: Vec<PartitionView>,
}

impl StreamView {
    /// Whether the stream captures `subject`.
    #[must_use]
    pub fn captures(&self, subject: Subject<'_>) -> bool {
        self.subjects.iter().any(|pattern| pattern.matches(subject))
    }
}

/// Where one partition lives, for routing.
#[derive(Clone, Debug)]
pub struct Route {
    /// The stream it belongs to.
    pub stream: Arc<StreamView>,
    /// Its index in the stream.
    pub index: u32,
    /// The shard that serves it.
    pub shard: ShardId,
}

impl Route {
    /// The partition's offsets.
    #[must_use]
    pub fn offsets(&self) -> &Arc<Offsets> {
        &self.stream.partitions[self.index as usize].offsets
    }
}

/// The node's live streams at one moment.
#[derive(Debug, Default)]
pub struct View {
    /// Raised by one with every change, so a shard keeps the newest.
    pub version: u64,
    /// By name, so `Metadata` lists them in a stable order.
    by_name: BTreeMap<String, Arc<StreamView>>,
    by_uid: HashMap<StreamUid, Arc<StreamView>>,
    partitions: HashMap<PartitionUid, Route>,
}

impl View {
    /// The view of `streams`, served by the shards `shards` places them on,
    /// with each partition's offsets from `offsets`: entries for partitions
    /// not in it yet are added.
    pub fn build<'a>(
        version: u64,
        streams: impl IntoIterator<Item = &'a StreamMeta>,
        shards: &ShardMap,
        offsets: &mut HashMap<PartitionUid, Arc<Offsets>>,
    ) -> Self {
        let mut view = Self {
            version,
            ..Self::default()
        };
        for meta in streams {
            if !meta.is_live() {
                continue;
            }
            let count = meta.partition_count();
            let starts: Vec<u64> = even_starts(count).collect();
            let partitions = meta
                .partitions
                .iter()
                .map(|partition| {
                    let index = partition.index as usize;
                    let hash_first = starts[index];
                    let hash_last = starts.get(index + 1).map_or(u64::MAX, |next| next - 1);
                    PartitionView {
                        uid: partition.uid,
                        index: partition.index,
                        hash_first,
                        hash_last,
                        shard: shards.shard(partition.uid).unwrap_or(ShardId::new(0)),
                        offsets: Arc::clone(offsets.entry(partition.uid).or_default()),
                    }
                })
                .collect();
            let stream = Arc::new(StreamView {
                uid: meta.uid,
                name: meta.name.as_str().to_owned(),
                epoch: meta.epoch,
                subjects: meta.subjects.clone(),
                explicit: meta.settings.clone(),
                settings: StreamSettings::resolve(&meta.settings),
                partitions,
            });
            for partition in &stream.partitions {
                view.partitions.insert(
                    partition.uid,
                    Route {
                        stream: Arc::clone(&stream),
                        index: partition.index,
                        shard: partition.shard,
                    },
                );
            }
            view.by_uid.insert(stream.uid, Arc::clone(&stream));
            view.by_name.insert(stream.name.clone(), stream);
        }
        view
    }

    /// Where `partition` lives, if a live stream has it.
    #[must_use]
    pub fn route(&self, partition: PartitionUid) -> Option<&Route> {
        self.partitions.get(&partition)
    }

    /// The live stream with this ID.
    #[must_use]
    pub fn stream(&self, uid: StreamUid) -> Option<&Arc<StreamView>> {
        self.by_uid.get(&uid)
    }

    /// The live stream with this name.
    #[must_use]
    pub fn named(&self, name: &str) -> Option<&Arc<StreamView>> {
        self.by_name.get(name)
    }

    /// Every live stream, by name.
    pub fn streams(&self) -> impl ExactSizeIterator<Item = &Arc<StreamView>> {
        self.by_name.values()
    }

    /// The live streams whose names come after `after`, by name.
    pub fn streams_after<'a>(
        &'a self,
        after: &str,
    ) -> impl Iterator<Item = &'a Arc<StreamView>> + use<'a> {
        use core::ops::Bound;
        self.by_name
            .range::<str, _>((Bound::Excluded(after), Bound::Unbounded))
            .map(|(_, stream)| stream)
    }

    /// Every partition of a live stream that `shard` serves.
    pub fn partitions_of(&self, shard: ShardId) -> impl Iterator<Item = (PartitionUid, &Route)> {
        self.partitions
            .iter()
            .filter(move |(_, route)| route.shard == shard)
            .map(|(uid, route)| (*uid, route))
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU16;

    use deras_io::SeededRng;
    use deras_meta::{Catalog, CreateStream, Limits, Plan};

    use super::*;

    fn catalog_with(streams: &[(&str, &str, u32)]) -> Catalog {
        let mut catalog = Catalog::new(Limits::DEFAULT);
        let mut rng = SeededRng::new(7);
        for &(name, subject, partitions) in streams {
            let mut request = CreateStream::new(name, vec![subject]);
            request.partitions = partitions;
            let Plan::Write(change) = catalog.plan_create(&request, &mut rng).unwrap() else {
                panic!("a new stream is written");
            };
            let uid = change.stream();
            catalog.apply(&change).unwrap();
            catalog.apply(&deras_meta::Change::Commit { uid }).unwrap();
        }
        catalog
    }

    #[test]
    fn partitions_route_to_their_shard_and_cover_every_hash() {
        let catalog = catalog_with(&[("orders", "orders.>", 3), ("audit", "audit.>", 1)]);
        let shards = ShardMap::build(NonZeroU16::new(2).unwrap(), catalog.streams());
        let mut offsets = HashMap::new();
        let view = View::build(5, catalog.streams(), &shards, &mut offsets);
        assert_eq!(view.version, 5);
        let names: Vec<_> = view.streams().map(|s| s.name.as_str()).collect();
        assert_eq!(names, ["audit", "orders"], "listed by name");
        let orders = view.named("orders").unwrap();
        assert_eq!(orders.partitions.len(), 3);
        assert_eq!(orders.partitions[0].hash_first, 0);
        assert_eq!(orders.partitions[2].hash_last, u64::MAX);
        for pair in orders.partitions.windows(2) {
            assert_eq!(pair[0].hash_last + 1, pair[1].hash_first, "ranges touch");
        }
        for partition in &orders.partitions {
            let route = view.route(partition.uid).unwrap();
            assert_eq!(route.shard, partition.shard);
            assert_eq!(route.stream.uid, orders.uid);
            assert_eq!(Some(partition.shard), shards.shard(partition.uid));
        }
        assert_eq!(offsets.len(), 4, "one entry per partition");
        assert_eq!(view.streams_after("audit").count(), 1);
        for shard in [ShardId::new(0), ShardId::new(1)] {
            let served: Vec<_> = view.partitions_of(shard).collect();
            assert_eq!(served.len(), 2);
            assert!(served.iter().all(|(_, route)| route.shard == shard));
        }
        assert!(view.stream(orders.uid).is_some());
        let subject = Subject::new("orders.eu.created").unwrap();
        assert!(orders.captures(subject));
        assert!(!view.named("audit").unwrap().captures(subject));
    }

    #[test]
    fn a_rebuilt_view_shares_each_partitions_offsets() {
        let catalog = catalog_with(&[("orders", "orders.>", 2)]);
        let shards = ShardMap::build(NonZeroU16::MIN, catalog.streams());
        let mut offsets = HashMap::new();
        let first = View::build(1, catalog.streams(), &shards, &mut offsets);
        let second = View::build(2, catalog.streams(), &shards, &mut offsets);
        let uid = first.named("orders").unwrap().partitions[1].uid;
        first
            .route(uid)
            .unwrap()
            .offsets()
            .set(Offset::new(3), Offset::new(9));
        let seen = second.route(uid).unwrap().offsets();
        assert_eq!((seen.start(), seen.end()), (Offset::new(3), Offset::new(9)));
    }
}
