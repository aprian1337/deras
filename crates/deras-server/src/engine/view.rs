// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What every shard knows of the node's streams: an immutable snapshot that
//! the metadata shard builds after each change and hands to every shard.
//!
//! A shard routes each request by its [`View`], answers `Metadata` and
//! `DescribeStream` from it, and checks produced subjects against it. The
//! only part that moves between snapshots is each partition's [`Offsets`],
//! which the owning shard updates as it commits.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use deras_core::cut;
use deras_core::members::{MemberId, Timeouts};
use deras_core::share::GroupConfig;
use deras_core::subject::SubjectFilter;
use deras_meta::{
    DEAD_LETTER_SUFFIX, Explicit, OfSubscription, ShardMap, Start, StreamMeta, StreamSettings,
    SubscriptionMeta,
};
use deras_proto::error::ErrorCode;
use deras_proto::route::even_starts;
use deras_proto::subject::{Pattern, Subject};
use deras_proto::{Offset, PartitionUid, ShardId, StreamUid, SubscriptionUid};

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

/// Where a subscription stands on one partition.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Standing {
    /// The oldest message that is not done.
    pub oldest: u64,
    /// Messages that are not done, those not looked at included.
    pub backlog: u64,
    /// Messages out with consumers.
    pub in_flight: u64,
    /// Messages waiting for a time.
    pub waiting: u64,
    /// Messages on their way to the dead-letter stream.
    pub dying: u64,
    /// Consumers attached.
    pub consumers: u64,
    /// Messages the dead-letter stream refused by themselves.
    pub refused: u64,
    /// Why the dead-letter stream does not take all of them.
    pub dead_letter_error: Option<ErrorCode>,
    /// When it hands messages out again after too many deliveries failed, in
    /// milliseconds since the Unix epoch, or 0.
    pub rests_until_ms: i64,
}

/// The [`Standing`] of a subscription on one partition, written by the shard
/// that owns it and read by any shard that describes it.
#[derive(Debug, Default)]
pub struct Standings([AtomicU64; 9]);

impl Standings {
    /// Records where the subscription stands.
    pub fn set(&self, now: Standing) {
        let Standing {
            oldest,
            backlog,
            in_flight,
            waiting,
            dying,
            consumers,
            refused,
            dead_letter_error,
            rests_until_ms,
        } = now;
        let error = dead_letter_error.map_or(0, |code| code.get().into());
        let rests = rests_until_ms.cast_unsigned();
        let values = [
            oldest, backlog, in_flight, waiting, dying, consumers, refused, error, rests,
        ];
        for (gauge, value) in self.0.iter().zip(values) {
            // Each value is read alone, so none needs to order with another.
            gauge.store(value, Ordering::Relaxed);
        }
    }

    /// Where the subscription stood when its shard last said so.
    #[must_use]
    pub fn get(&self) -> Standing {
        let [
            oldest,
            backlog,
            in_flight,
            waiting,
            dying,
            consumers,
            refused,
            error,
            rests,
        ] = &self.0;
        let read = |gauge: &AtomicU64| gauge.load(Ordering::Relaxed);
        Standing {
            oldest: read(oldest),
            backlog: read(backlog),
            in_flight: read(in_flight),
            waiting: read(waiting),
            dying: read(dying),
            consumers: read(consumers),
            refused: read(refused),
            dead_letter_error: u16::try_from(read(error))
                .ok()
                .filter(|&code| code != 0)
                .map(ErrorCode::from),
            rests_until_ms: read(rests).cast_signed(),
        }
    }
}

/// A member of a consumer group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemberView {
    /// Its name for itself.
    pub id: MemberId,
    /// What it calls itself through every restart.
    pub instance: Option<Box<str>>,
    /// The indexes of the partitions it has.
    pub partitions: Vec<u32>,
}

/// The members of a consumer group, written by the shard that coordinates it
/// and read by any shard that describes it.
#[derive(Debug, Default)]
pub struct Members(Mutex<Arc<[MemberView]>>);

impl Members {
    /// Records who is there now.
    pub fn set(&self, members: Vec<MemberView>) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = members.into();
    }

    /// Who was there when the shard last said so, in the order they joined.
    #[must_use]
    pub fn get(&self) -> Arc<[MemberView]> {
        Arc::clone(&self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

/// One subscription of a stream, as every shard sees it.
#[derive(Debug)]
pub struct SubscriptionView {
    /// Its identity.
    pub uid: SubscriptionUid,
    /// Its name.
    pub name: String,
    /// Its epoch, which every change raises.
    pub epoch: u64,
    /// The messages it takes, if not all.
    pub filter: Option<Arc<SubjectFilter>>,
    /// Where it began.
    pub start: Start,
    /// The settings it sets itself.
    pub explicit: Explicit<OfSubscription>,
    /// What its groups work by.
    pub config: GroupConfig,
    /// How long a consumer group waits for its members.
    pub timeouts: Timeouts,
    /// Where it stands on each partition, by index.
    pub standings: Vec<Arc<Standings>>,
    /// Who is in it, if it is a consumer group.
    pub members: Arc<Members>,
}

impl SubscriptionView {
    fn new(
        meta: &SubscriptionMeta,
        partitions: &[PartitionView],
        published: &mut Published,
    ) -> Self {
        let standings = &mut published.standings;
        Self {
            uid: meta.uid,
            name: meta.name.as_str().to_owned(),
            epoch: meta.epoch,
            filter: meta.filter.clone().map(Arc::new),
            start: meta.start,
            explicit: meta.settings.clone(),
            config: meta.config(),
            timeouts: meta.timeouts(),
            standings: partitions
                .iter()
                .map(|partition| {
                    Arc::clone(standings.entry((meta.uid, partition.uid)).or_default())
                })
                .collect(),
            members: Arc::clone(published.members.entry(meta.uid).or_default()),
        }
    }
}

/// What outlives a [`View`]: what the shards publish of their partitions,
/// shared by every view that has them.
#[derive(Debug, Default)]
pub struct Published {
    offsets: HashMap<PartitionUid, Arc<Offsets>>,
    standings: HashMap<(SubscriptionUid, PartitionUid), Arc<Standings>>,
    members: HashMap<SubscriptionUid, Arc<Members>>,
}

impl Published {
    /// Forgets the partitions and subscriptions that `view` does not have.
    pub fn retain(&mut self, view: &View) {
        self.offsets.retain(|&uid, _| view.route(uid).is_some());
        self.standings.retain(|&(subscription, partition), _| {
            view.route(partition)
                .is_some_and(|route| route.stream.subscription(subscription).is_some())
        });
        let there = view.streams().flat_map(|stream| &stream.subscriptions);
        let there: HashSet<_> = there.map(|subscription| subscription.uid).collect();
        self.members.retain(|uid, _| there.contains(uid));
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
    /// How much each of its partitions keeps, exactly.
    pub limits: Arc<cut::Limits>,
    /// Its partitions, by index.
    pub partitions: Vec<PartitionView>,
    /// Its subscriptions, the oldest first.
    pub subscriptions: Vec<Arc<SubscriptionView>>,
    /// The partitions of its dead-letter stream, if there is one.
    pub dead_letters: Vec<PartitionUid>,
}

impl StreamView {
    /// Its subscription with this ID.
    #[must_use]
    pub fn subscription(&self, uid: SubscriptionUid) -> Option<&Arc<SubscriptionView>> {
        self.subscriptions.iter().find(|sub| sub.uid == uid)
    }

    /// Its subscription with this name.
    #[must_use]
    pub fn subscription_named(&self, name: &str) -> Option<&Arc<SubscriptionView>> {
        self.subscriptions.iter().find(|sub| sub.name == name)
    }

    /// The index of one of its partitions.
    #[must_use]
    pub fn index_of(&self, partition: PartitionUid) -> Option<usize> {
        self.partitions.iter().position(|p| p.uid == partition)
    }

    /// The partition of the dead-letter stream that takes the dead letters of
    /// its partition at `index`, if there is such a stream.
    #[must_use]
    pub fn dead_letters_of(&self, index: usize) -> Option<PartitionUid> {
        let count = self.dead_letters.len();
        self.dead_letters.get(index.checked_rem(count)?).copied()
    }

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
    /// with what the shards publish in `published`: entries for partitions
    /// and subscriptions not in it yet are added.
    pub fn build<'a>(
        version: u64,
        streams: impl IntoIterator<Item = &'a StreamMeta>,
        shards: &ShardMap,
        published: &mut Published,
    ) -> Self {
        let mut view = Self {
            version,
            ..Self::default()
        };
        let live: Vec<_> = streams.into_iter().filter(|meta| meta.is_live()).collect();
        let dead_letters: HashMap<&str, &StreamMeta> = live
            .iter()
            .filter_map(|meta| Some((meta.name.as_str().strip_suffix(DEAD_LETTER_SUFFIX)?, *meta)))
            .collect();
        for meta in live {
            let count = meta.partition_count();
            let starts: Vec<u64> = even_starts(count).collect();
            let partitions: Vec<_> = meta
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
                        offsets: Arc::clone(published.offsets.entry(partition.uid).or_default()),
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
                // Checked on the way in.
                limits: Arc::new(meta.settings.limits().unwrap_or_default()),
                subscriptions: meta
                    .subscriptions
                    .iter()
                    .map(|sub| Arc::new(SubscriptionView::new(sub, &partitions, published)))
                    .collect(),
                dead_letters: dead_letters
                    .get(meta.name.as_str())
                    .into_iter()
                    .flat_map(|stream| stream.partitions.iter().map(|p| p.uid))
                    .collect(),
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
    fn dead_letters_spread_over_the_partitions_there_are_for_them() {
        let catalog = catalog_with(&[("orders", "orders.>", 1)]);
        let shards = ShardMap::build(NonZeroU16::new(1).unwrap(), catalog.streams());
        let view = View::build(5, catalog.streams(), &shards, &mut Published::default());
        let View {
            mut by_name,
            by_uid,
            partitions,
            ..
        } = view;
        drop((by_uid, partitions));
        let mut stream = Arc::into_inner(by_name.remove("orders").unwrap()).unwrap();
        assert_eq!(stream.dead_letters_of(0), None);
        let [a, b] = [PartitionUid::new(3), PartitionUid::new(4)];
        stream.dead_letters = vec![a, b];
        let to = |index| stream.dead_letters_of(index);
        assert_eq!([to(0), to(1), to(2), to(5)], [a, b, a, b].map(Some));
    }

    #[test]
    fn partitions_route_to_their_shard_and_cover_every_hash() {
        let catalog = catalog_with(&[("orders", "orders.>", 3), ("audit", "audit.>", 1)]);
        let shards = ShardMap::build(NonZeroU16::new(2).unwrap(), catalog.streams());
        let mut published = Published::default();
        let view = View::build(5, catalog.streams(), &shards, &mut published);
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
        assert_eq!(published.offsets.len(), 4, "one entry per partition");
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
        let mut published = Published::default();
        let first = View::build(1, catalog.streams(), &shards, &mut published);
        let second = View::build(2, catalog.streams(), &shards, &mut published);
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
