// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The segment cache: blocks of segment files read away from the tail, kept
//! in memory for the partitions of one shard (PLAN 5.4).
//!
//! Reads the [`TailCache`](crate::TailCache) cannot serve land here. A miss
//! reads whole blocks with [`File::read_direct`], so on Linux the data skips
//! the kernel's page cache and memory use is what the cache's limit says.
//!
//! Eviction is S3-FIFO (Yang et al., SOSP '23): a block enters a small FIFO
//! queue and moves to the main queue only if it is read again while there.
//! A block read once, as by a consumer replaying old data, leaves through the
//! small queue and cannot push out blocks that are read over and over, such
//! as the recent data of many consumers. A ghost queue remembers the blocks
//! recently dropped from the small queue, and one read again soon goes
//! straight to the main queue.
//!
//! A block counts as read again only when a consumer is given bytes of it
//! that an earlier read gave. A consumer reading on in small steps takes a
//! block's bytes one part after another, and that is one pass over the
//! block; what the log reads only to find where a read starts, or to find
//! where it ends, does not count at all.
//!
//! Everything is allocated when the cache is created: the blocks, the
//! landing buffer of direct reads, the queues and the lookup table. A read
//! allocates nothing but room in the caller's buffer.

use core::fmt;
use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasher, Hasher};
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use deras_io::{DIRECT_ALIGN, DirectBuf, File};

use crate::config::ConfigError;

/// Settings of a [`SegmentCache`].
///
/// ```
/// use deras_storage::SegmentCacheConfig;
///
/// let mut config = SegmentCacheConfig::default();
/// config.capacity_bytes = 256 * 1024 * 1024;
/// assert_eq!(config.validate(), Ok(()));
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SegmentCacheConfig {
    /// Bytes of segment data held at most, rounded down to whole blocks.
    /// Too small for one block, the cache holds nothing and every read goes
    /// to the file.
    pub capacity_bytes: usize,
    /// Bytes per block, the unit cached and evicted: a power of two of at
    /// least [`DIRECT_ALIGN`].
    pub block_bytes: usize,
    /// Bytes read from a file at most at once: the size of the landing
    /// buffer, a multiple of `block_bytes`.
    pub read_bytes: usize,
    /// Blocks past the end of a read that a miss reads with it, in bytes, so
    /// a consumer reading on finds them in memory: a multiple of
    /// `block_bytes`, and 0 for none. Bounded by `read_bytes`.
    pub read_ahead_bytes: usize,
}

impl SegmentCacheConfig {
    /// The defaults: 64 MiB of 64 KiB blocks, reads of up to 1 MiB, and
    /// 256 KiB read ahead.
    pub const DEFAULT: Self = Self {
        capacity_bytes: 64 * 1024 * 1024,
        block_bytes: 64 * 1024,
        read_bytes: 1024 * 1024,
        read_ahead_bytes: 256 * 1024,
    };

    /// Checks every setting.
    ///
    /// # Errors
    ///
    /// The [`ConfigError`] naming the first setting out of range.
    pub const fn validate(&self) -> Result<(), ConfigError> {
        let block = self.block_bytes;
        if !block.is_power_of_two() || block < DIRECT_ALIGN {
            return Err(ConfigError::CacheBlock { found: block });
        }
        if self.read_bytes == 0 || !self.read_bytes.is_multiple_of(block) {
            return Err(ConfigError::CacheRead {
                found: self.read_bytes,
                block,
            });
        }
        if !self.read_ahead_bytes.is_multiple_of(block) {
            return Err(ConfigError::CacheReadAhead {
                found: self.read_ahead_bytes,
                block,
            });
        }
        Ok(())
    }
}

impl Default for SegmentCacheConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Counts of a [`SegmentCache`]'s work since it was created. Every count is
/// per block, except `reads` and `read_bytes`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct SegmentCacheStats {
    /// Block reads served from memory.
    pub hits: u64,
    /// Block reads that went to the file, the cached part of a block that
    /// grew since included.
    pub misses: u64,
    /// Blocks dropped to make room.
    pub evictions: u64,
    /// Blocks moved from the small queue to the main queue because they were
    /// read again.
    pub promotions: u64,
    /// Blocks read back soon after the small queue dropped them, which went
    /// straight to the main queue.
    pub ghost_hits: u64,
    /// Blocks read ahead of the reads asking for them.
    pub read_ahead: u64,
    /// Reads of files.
    pub reads: u64,
    /// Bytes read from files.
    pub read_bytes: u64,
}

/// Which segment a block belongs to: a number a cache gave the segment the
/// first time it read from it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SegmentTag {
    cache: u64,
    segment: u64,
}

/// Numbers of the caches created in this process, so a tag one cache gave
/// is never taken for another's.
static CACHES: AtomicU64 = AtomicU64::new(0);

/// Block numbers take the low bits of a key. A segment ends below 2^32
/// bytes and a block holds at least 2^12, so its blocks number below 2^20.
const BLOCK_BITS: u32 = 20;

/// How often a block was read again, in two bits (S3-FIFO).
const MAX_FREQ: u8 = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Queue {
    Small,
    Main,
}

/// What the cache knows about one block slot in use.
#[derive(Clone, Copy, Debug)]
struct Slot {
    key: u64,
    /// Bytes of the block that hold data, from its start: all of it, or less
    /// for the block where the readable part of a segment ended when the
    /// block was read.
    valid: u32,
    freq: u8,
    queue: Queue,
    /// End of the bytes of the block consumers were given so far: bytes
    /// before it given again are a second use.
    frontier: u32,
}

const EMPTY: Slot = Slot {
    key: u64::MAX,
    valid: 0,
    freq: 0,
    queue: Queue::Small,
    frontier: 0,
};

/// A hasher for keys that are one `u64`: the 64-bit finalizer of
/// `MurmurHash3`, which spreads every bit of the key over the hash.
#[derive(Clone, Copy, Debug, Default)]
struct Mix;

/// Starts at 0, which [`Mix`] gives every new hasher.
#[derive(Clone, Copy, Debug)]
struct MixHasher(u64);

impl BuildHasher for Mix {
    type Hasher = MixHasher;

    fn build_hasher(&self) -> MixHasher {
        MixHasher(0)
    }
}

impl Hasher for MixHasher {
    fn finish(&self) -> u64 {
        let mut h = self.0;
        h ^= h >> 33;
        h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
        h ^= h >> 33;
        h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        h ^ (h >> 33)
    }

    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 = (self.0 ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
        }
    }

    fn write_u64(&mut self, key: u64) {
        self.0 ^= key;
    }
}

/// Keys of blocks recently dropped from the small queue, oldest first.
#[derive(Debug)]
struct Ghost {
    ring: VecDeque<u64>,
    counts: HashMap<u64, u32, Mix>,
    capacity: usize,
}

impl Ghost {
    fn new(capacity: usize) -> Self {
        Self {
            ring: VecDeque::with_capacity(capacity),
            counts: HashMap::with_capacity_and_hasher(capacity, Mix),
            capacity,
        }
    }

    fn contains(&self, key: u64) -> bool {
        self.counts.contains_key(&key)
    }

    fn push(&mut self, key: u64) {
        if self.capacity == 0 {
            return;
        }
        if self.ring.len() == self.capacity
            && let Some(oldest) = self.ring.pop_front()
            && let Some(count) = self.counts.get_mut(&oldest)
        {
            *count -= 1;
            if *count == 0 {
                self.counts.remove(&oldest);
            }
        }
        self.ring.push_back(key);
        *self.counts.entry(key).or_insert(0) += 1;
    }
}

/// A run of blocks that a read lacked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Lacking {
    tag: SegmentTag,
    from: u64,
    to: u64,
    /// Where the read that lacked them ends; blocks after it are read ahead.
    stop: u64,
}

impl Lacking {
    fn len(&self) -> usize {
        usize::try_from(self.to - self.from)
            .unwrap_or_else(|_| unreachable!("a run fits in the landing buffer"))
    }
}

/// Blocks that a read needs and the cache lacks, to be read from the file
/// while the shard does other work
/// ([`PartitionLog::read_or_cold`](crate::PartitionLog::read_or_cold)).
///
/// The file stays open for as long as this lives, so retention can remove
/// the segment meanwhile.
#[derive(Debug)]
pub struct ColdRead<F> {
    pub(crate) file: Arc<F>,
    pub(crate) lacking: Lacking,
}

impl<F: File> ColdRead<F> {
    /// The blocks to read, the same for two reads that lack the same.
    #[must_use]
    pub const fn blocks(&self) -> ColdBlocks {
        ColdBlocks(self.lacking.tag, self.lacking.from)
    }

    /// Reads the blocks into `landing`, which must hold
    /// [`SegmentCacheConfig::read_bytes`].
    pub async fn run(self, landing: DirectBuf) -> Landed {
        let len = self.lacking.len();
        let want = len.next_multiple_of(DIRECT_ALIGN);
        let (read, landing) = self
            .file
            .read_direct(landing, self.lacking.from, want)
            .await;
        Landed {
            lacking: self.lacking,
            whole: read.is_ok_and(|n| n >= len),
            landing,
        }
    }
}

/// Names the blocks of a [`ColdRead`], by the first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ColdBlocks(SegmentTag, u64);

/// What a [`ColdRead`] brought, for [`SegmentCache::keep_cold`].
#[derive(Debug)]
pub struct Landed {
    lacking: Lacking,
    whole: bool,
    landing: DirectBuf,
}

impl Landed {
    /// The blocks it was to bring.
    #[must_use]
    pub const fn blocks(&self) -> ColdBlocks {
        ColdBlocks(self.lacking.tag, self.lacking.from)
    }

    /// The buffer again, for the next read.
    #[must_use]
    pub fn into_landing(self) -> DirectBuf {
        self.landing
    }
}

/// Blocks of the segment files of one shard's partitions, with S3-FIFO
/// eviction, and the buffer direct reads land in.
///
/// One cache serves every partition log of a shard; each read of a log
/// takes it (see [`PartitionLog::read`](crate::PartitionLog::read)). The
/// memory it holds is [`memory_bytes`](Self::memory_bytes), allocated when
/// it is created; the operating system backs the blocks with memory only as
/// they are first filled.
///
/// ```
/// use deras_storage::{SegmentCache, SegmentCacheConfig};
///
/// let cache = SegmentCache::new(SegmentCacheConfig::default())?;
/// assert_eq!(cache.capacity_bytes(), 64 * 1024 * 1024);
/// assert_eq!(cache.used_bytes(), 0);
/// # Ok::<_, deras_storage::ConfigError>(())
/// ```
pub struct SegmentCache {
    id: u64,
    next_segment: u64,
    config: SegmentCacheConfig,
    shift: u32,
    blocks: Box<[u8]>,
    slots: Box<[Slot]>,
    map: HashMap<u64, u32, Mix>,
    small: VecDeque<u32>,
    main: VecDeque<u32>,
    free: Vec<u32>,
    /// The small queue's share of the slots: one tenth.
    small_target: usize,
    ghost: Ghost,
    /// Lent to a file while a read is in flight.
    landing: Option<DirectBuf>,
    /// Whether a read stops at the first block it lacks instead of waiting
    /// for the file.
    only_memory: bool,
    /// The blocks such a read lacked.
    lacking: Option<Lacking>,
    stats: SegmentCacheStats,
}

// By hand: the derived form would print every byte of the blocks.
impl fmt::Debug for SegmentCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentCache")
            .field("config", &self.config)
            .field("used_bytes", &self.used_bytes())
            .field("small", &self.small.len())
            .field("main", &self.main.len())
            .field("ghost", &self.ghost.ring.len())
            .field("stats", &self.stats)
            .finish_non_exhaustive()
    }
}

impl SegmentCache {
    /// A cache with `config`, allocated now.
    ///
    /// # Errors
    ///
    /// The [`ConfigError`] of a setting out of range.
    pub fn new(config: SegmentCacheConfig) -> Result<Self, ConfigError> {
        config.validate()?;
        let block = config.block_bytes;
        let count = (config.capacity_bytes / block).min(u32::MAX as usize);
        let count_u32 = u32::try_from(count)
            .unwrap_or_else(|_| unreachable!("the slot count is capped at 2^32 - 1"));
        let small_target = (count / 10).max(1);
        Ok(Self {
            id: CACHES.fetch_add(1, Ordering::Relaxed),
            next_segment: 0,
            config,
            shift: block.trailing_zeros(),
            blocks: vec![0; count * block].into_boxed_slice(),
            slots: vec![EMPTY; count].into_boxed_slice(),
            map: HashMap::with_capacity_and_hasher(count, Mix),
            small: VecDeque::with_capacity(count),
            main: VecDeque::with_capacity(count),
            free: (0..count_u32).rev().collect(),
            small_target,
            ghost: Ghost::new(count.saturating_sub(small_target)),
            landing: Some(DirectBuf::new(config.read_bytes)),
            only_memory: false,
            lacking: None,
            stats: SegmentCacheStats::default(),
        })
    }

    /// The settings the cache was created with.
    #[must_use]
    pub const fn config(&self) -> &SegmentCacheConfig {
        &self.config
    }

    /// Bytes of segment data the cache can hold: its limit, in whole blocks.
    #[must_use]
    pub const fn capacity_bytes(&self) -> usize {
        self.blocks.len()
    }

    /// Bytes of segment data held now.
    #[must_use]
    pub fn used_bytes(&self) -> usize {
        (self.slots.len() - self.free.len()) << self.shift
    }

    /// Bytes the cache allocated: the blocks, the landing buffer and the
    /// bookkeeping, which takes well under 1% at the default block size.
    #[must_use]
    pub fn memory_bytes(&self) -> usize {
        let per_slot = size_of::<Slot>() // the slot
            + 2 * size_of::<u32>() // its place in a queue and the free list
            + 2 * (size_of::<u64>() + size_of::<u32>() + 1) // lookup table and ghost
            + size_of::<u64>(); // the ghost queue
        self.blocks.len() + self.config.read_bytes + DIRECT_ALIGN + self.slots.len() * per_slot
    }

    /// Counts of the cache's work so far.
    #[must_use]
    pub const fn stats(&self) -> SegmentCacheStats {
        self.stats
    }

    /// The tag of a segment for this cache: `current` if this cache gave it,
    /// and a new one otherwise.
    pub(crate) fn tag(&mut self, current: Option<SegmentTag>) -> SegmentTag {
        match current {
            Some(tag) if tag.cache == self.id => tag,
            _ => {
                let segment = self.next_segment;
                self.next_segment += 1;
                SegmentTag {
                    cache: self.id,
                    segment,
                }
            }
        }
    }

    fn key(&self, tag: SegmentTag, block: u64) -> u64 {
        assert_eq!(tag.cache, self.id, "a segment is tagged by this cache");
        assert!(
            block < 1 << BLOCK_BITS,
            "a segment has fewer than 2^20 blocks"
        );
        assert!(
            tag.segment < 1 << (64 - BLOCK_BITS),
            "a cache tags fewer than 2^44 segments"
        );
        (tag.segment << BLOCK_BITS) | block
    }

    /// The slot holding `key` with at least `need` bytes of it.
    fn find(&self, key: u64, need: u64) -> Option<u32> {
        let &slot = self.map.get(&key)?;
        (u64::from(self.slots[slot as usize].valid) >= need).then_some(slot)
    }

    /// Notes that a consumer was given `len` bytes of the segment `tag`
    /// from `pos`: each block they touch that the cache holds counts as used
    /// once more if any of those bytes were given before.
    pub(crate) fn given(&mut self, tag: SegmentTag, pos: u32, len: usize) {
        let (pos, stop) = (u64::from(pos), u64::from(pos) + len as u64);
        let mut at = pos;
        while at < stop {
            let block = at >> self.shift;
            let block_start = block << self.shift;
            let to = stop.min(block_start + self.block());
            if let Some(&slot) = self.map.get(&self.key(tag, block)) {
                let slot = &mut self.slots[slot as usize];
                let from = u32::try_from(at - block_start)
                    .unwrap_or_else(|_| unreachable!("a position inside a block"));
                let to = u32::try_from(to - block_start)
                    .unwrap_or_else(|_| unreachable!("a position inside a block"));
                if from < slot.frontier {
                    slot.freq = (slot.freq + 1).min(MAX_FREQ);
                }
                slot.frontier = slot.frontier.max(to);
            }
            at = to;
        }
    }

    /// Appends `len` bytes of the segment `tag` read at `pos` to `out`,
    /// from memory where the cache holds them and from `file` otherwise.
    /// The segment's bytes before `end` never change, and the read stays
    /// before it. Reading counts as no use of the blocks: the caller says
    /// which bytes it gave a consumer with [`given`](Self::given).
    pub(crate) async fn read<F: File>(
        &mut self,
        file: &F,
        tag: SegmentTag,
        end: u32,
        out: &mut Vec<u8>,
        pos: u64,
        len: usize,
    ) -> io::Result<()> {
        let stop = pos + len as u64;
        assert!(stop <= u64::from(end), "a read stays before the end");
        let start = out.len();
        out.reserve(len);
        let mut at = pos;
        // Each pass serves at least one block or fails.
        while at < stop {
            let block = at >> self.shift;
            let block_start = block << self.shift;
            let need = stop.min(block_start + self.block()) - block_start;
            if let Some(slot) = self.find(self.key(tag, block), need) {
                self.stats.hits += 1;
                let from = (slot as usize) << self.shift;
                let skip = usize::try_from(at - block_start)
                    .unwrap_or_else(|_| unreachable!("a position inside a block"));
                let take = usize::try_from(need)
                    .unwrap_or_else(|_| unreachable!("a length inside a block"));
                out.extend_from_slice(&self.blocks[from + skip..from + take]);
                at = block_start + need;
                continue;
            }
            if self.only_memory {
                let (from, to) = self.plan(tag, at, stop, u64::from(end));
                self.lacking = Some(Lacking {
                    tag,
                    from,
                    to,
                    stop,
                });
                return Err(io::ErrorKind::WouldBlock.into());
            }
            if let Err(e) = self.fill(file, tag, end, out, &mut at, stop).await {
                out.truncate(start);
                return Err(e);
            }
        }
        Ok(())
    }

    /// Has reads stop at the first block that is not in memory, or, with
    /// `false`, wait for the file again.
    pub(crate) fn only_memory(&mut self, only: bool) {
        self.only_memory = only;
        self.lacking = None;
    }

    /// The blocks the last read lacked, if that is why it failed.
    pub(crate) fn take_lacking(&mut self) -> Option<Lacking> {
        self.lacking.take()
    }

    /// How many reads of blocks can be under way beside the cache
    /// ([`ColdRead`]) without what one brings pushing out what another just
    /// brought: as many as new blocks have room for, which is none if the
    /// cache is small.
    #[must_use]
    pub const fn cold_reads(&self) -> usize {
        (self.small_target << self.shift) / self.config.read_bytes
    }

    /// Keeps the blocks that `read` brought. A read that failed, or was cut
    /// short, brings none: a read that waits for the file says why.
    pub fn keep_cold(&mut self, read: &Landed) {
        let Lacking {
            tag, from, stop, ..
        } = read.lacking;
        if tag.cache != self.id || !read.whole {
            return;
        }
        let bytes = read.landing.filled();
        self.stats.reads += 1;
        self.stats.read_bytes += bytes.len() as u64;
        let len = bytes.len().min(read.lacking.len());
        self.stats.misses += (len as u64).div_ceil(self.block());
        self.place(
            tag,
            from,
            &bytes[..len],
            &mut Vec::new(),
            &mut { stop },
            stop,
        );
    }

    const fn block(&self) -> u64 {
        1 << self.shift
    }

    /// The run of blocks a read from `at` to `stop` takes from the file:
    /// the block holding `at`, each next one before `stop` that the cache
    /// lacks, then the blocks up to `read_ahead_bytes` past `stop` that it
    /// lacks, all before `end` and within one read's limit. Returns the
    /// run's start and end.
    fn plan(&self, tag: SegmentTag, at: u64, stop: u64, end: u64) -> (u64, u64) {
        let first = at >> self.shift;
        let max_blocks = (self.config.read_bytes >> self.shift) as u64;
        let ahead = stop + self.config.read_ahead_bytes as u64;
        let mut blocks = 1;
        while blocks < max_blocks {
            let next = first + blocks;
            let next_start = next << self.shift;
            let wanted = if next_start >= end {
                false
            } else if next_start < stop {
                let need = stop.min(next_start + self.block()) - next_start;
                self.find(self.key(tag, next), need).is_none()
            } else {
                next_start < ahead && !self.map.contains_key(&self.key(tag, next))
            };
            if !wanted {
                break;
            }
            blocks += 1;
        }
        let run_start = first << self.shift;
        (run_start, (run_start + (blocks << self.shift)).min(end))
    }

    /// Reads the run of blocks from the one holding `at` that the cache
    /// lacks, with the blocks read ahead after `stop`, appends their bytes
    /// up to `stop` to `out`, and keeps the blocks. A cache that holds
    /// nothing reads in units of [`DIRECT_ALIGN`] instead, only what is
    /// asked for.
    async fn fill<F: File>(
        &mut self,
        file: &F,
        tag: SegmentTag,
        end: u32,
        out: &mut Vec<u8>,
        at: &mut u64,
        stop: u64,
    ) -> io::Result<()> {
        let keeps = !self.slots.is_empty();
        let (shift, run_start, run_end) = if keeps {
            let (run_start, run_end) = self.plan(tag, *at, stop, u64::from(end));
            (self.shift, run_start, run_end)
        } else {
            // Only the bytes asked for, from the unit holding `at`, up to a
            // read's limit: direct reads round the length up themselves.
            let shift = DIRECT_ALIGN.trailing_zeros();
            let run_start = *at >> shift << shift;
            let limit = run_start + self.config.read_bytes as u64;
            (shift, run_start, stop.min(limit))
        };
        let valid_len = run_end - run_start;
        // Blocks asked for that the run reads.
        self.stats.misses += ((stop.min(run_end) - 1) >> self.shift) - (*at >> self.shift) + 1;
        let Some(mut landing) = self.landing.take() else {
            unreachable!("reads of one cache run one at a time")
        };
        let mut got = 0;
        let mut stalls = 0;
        let mut result = Ok(());
        // Each pass places at least one block, or stalls; stalls are bounded.
        while got < valid_len {
            let want = usize::try_from((valid_len - got).next_multiple_of(DIRECT_ALIGN as u64))
                .unwrap_or_else(|_| unreachable!("a run fits in the landing buffer"));
            let (read, back) = file.read_direct(landing, run_start + got, want).await;
            landing = back;
            self.stats.reads += 1;
            let n = match read {
                Ok(n) => n as u64,
                Err(e) => {
                    result = Err(e);
                    break;
                }
            };
            self.stats.read_bytes += n;
            // Whole units, or every byte that holds data.
            let usable = if got + n >= valid_len {
                valid_len - got
            } else {
                n >> shift << shift
            };
            if usable == 0 {
                stalls += 1;
                if n == 0 || stalls > 8 {
                    result = Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "a segment file ended before its readable part",
                    ));
                    break;
                }
                continue;
            }
            let usable = usize::try_from(usable)
                .unwrap_or_else(|_| unreachable!("a read fits in the landing buffer"));
            let bytes = &landing.filled()[..usable];
            if keeps {
                self.place(tag, run_start + got, bytes, out, at, stop);
            } else {
                let skip = usize::try_from(*at - (run_start + got))
                    .unwrap_or_else(|_| unreachable!("a position inside the run"));
                let take = usize::try_from(stop.min(run_start + got + usable as u64) - *at)
                    .unwrap_or_else(|_| unreachable!("a length inside the run"));
                out.extend_from_slice(&bytes[skip..skip + take]);
                *at += take as u64;
            }
            got += usable as u64;
        }
        self.landing = Some(landing);
        result
    }

    /// Takes the blocks of `bytes`, read at `pos`: appends their part before
    /// `stop` from `at` on to `out`, and keeps each.
    fn place(
        &mut self,
        tag: SegmentTag,
        pos: u64,
        bytes: &[u8],
        out: &mut Vec<u8>,
        at: &mut u64,
        stop: u64,
    ) {
        for (i, data) in bytes.chunks(1 << self.shift).enumerate() {
            let block_start = pos + ((i as u64) << self.shift);
            let data_end = block_start + data.len() as u64;
            if *at < stop && *at < data_end {
                assert!(*at >= block_start, "blocks are placed in order");
                let take = stop.min(data_end);
                let from = usize::try_from(*at - block_start)
                    .unwrap_or_else(|_| unreachable!("a position inside a block"));
                let to = usize::try_from(take - block_start)
                    .unwrap_or_else(|_| unreachable!("a position inside a block"));
                out.extend_from_slice(&data[from..to]);
                *at = take;
            }
            self.stats.read_ahead += u64::from(block_start >= stop);
            self.keep(self.key(tag, block_start >> self.shift), data);
        }
    }

    /// Stores `data` as the block `key`, replacing what the cache held of
    /// it, and makes room for it if needed.
    fn keep(&mut self, key: u64, data: &[u8]) {
        if self.slots.is_empty() {
            return;
        }
        let valid =
            u32::try_from(data.len()).unwrap_or_else(|_| unreachable!("a block is under 4 GiB"));
        let slot = if let Some(&slot) = self.map.get(&key) {
            slot
        } else {
            let slot = match self.free.pop() {
                Some(slot) => slot,
                None => self.evict(),
            };
            let queue = if self.ghost.contains(key) {
                self.stats.ghost_hits += 1;
                self.main.push_back(slot);
                Queue::Main
            } else {
                self.small.push_back(slot);
                Queue::Small
            };
            self.slots[slot as usize] = Slot {
                key,
                valid: 0,
                freq: 0,
                queue,
                frontier: 0,
            };
            self.map.insert(key, slot);
            slot
        };
        let from = (slot as usize) << self.shift;
        self.blocks[from..from + data.len()].copy_from_slice(data);
        self.slots[slot as usize].valid = valid;
    }

    /// Drops one block and returns its slot (S3-FIFO).
    fn evict(&mut self) -> u32 {
        // Each pass drops a block, moves one from the small queue to the
        // main queue, or lowers the count of one in the main queue. Every
        // slot is taken, so each block can move once and lose MAX_FREQ
        // uses before one is dropped.
        let passes = (usize::from(MAX_FREQ) + 1) * self.slots.len() + 1;
        for _ in 0..passes {
            let from_small = self.small.len() >= self.small_target || self.main.is_empty();
            let queue = if from_small {
                &mut self.small
            } else {
                &mut self.main
            };
            let Some(slot) = queue.pop_front() else {
                unreachable!("a full cache holds a block in one of its queues")
            };
            let entry = &mut self.slots[slot as usize];
            if from_small && entry.freq > 0 {
                entry.queue = Queue::Main;
                self.main.push_back(slot);
                self.stats.promotions += 1;
                continue;
            }
            if !from_small && entry.freq > 0 {
                entry.freq -= 1;
                self.main.push_back(slot);
                continue;
            }
            let key = entry.key;
            // A block read ahead that no read asked for was not used, so
            // asking for it later is not a second use.
            let used = entry.frontier > 0;
            *entry = EMPTY;
            self.map.remove(&key);
            if from_small && used {
                self.ghost.push(key);
            }
            self.stats.evictions += 1;
            return slot;
        }
        unreachable!("eviction ends within {passes} passes")
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use deras_io::mem::{MemFile, MemFs, block_on};
    use deras_io::{Fs, OpenMode};
    use proptest::prelude::*;

    use super::*;

    const B: usize = DIRECT_ALIGN;

    fn bytes(len: usize) -> Vec<u8> {
        (0..len).map(|i| u8::try_from(i % 251).unwrap()).collect()
    }

    fn config(capacity: usize, read: usize, ahead: usize) -> SegmentCacheConfig {
        let mut config = SegmentCacheConfig::DEFAULT;
        config.block_bytes = B;
        config.capacity_bytes = capacity * B;
        config.read_bytes = read * B;
        config.read_ahead_bytes = ahead * B;
        config
    }

    /// A file system holding a segment of `len` bytes, and the segment
    /// opened for direct reads.
    fn segment(len: usize) -> (MemFs, MemFile) {
        let fs = MemFs::new();
        let file = block_on(async {
            let path = Path::new("s");
            let file = fs.open(path, OpenMode::Create).await.unwrap();
            file.write_at(bytes(len), 0).await.0.unwrap();
            fs.open_direct(path).await.unwrap()
        });
        (fs, file)
    }

    /// Reads `len` bytes at `pos` as one read of a log.
    fn read<F: File>(
        cache: &mut SegmentCache,
        file: &F,
        tag: SegmentTag,
        end: usize,
        pos: usize,
        len: usize,
    ) -> io::Result<Vec<u8>> {
        let mut out = Vec::new();
        let end = u32::try_from(end).unwrap();
        block_on(cache.read(file, tag, end, &mut out, pos as u64, len))?;
        cache.given(tag, u32::try_from(pos).unwrap(), len);
        Ok(out)
    }

    /// What a cache's file reads were, from its counts.
    #[derive(Debug, PartialEq, Eq)]
    struct Io {
        reads: u64,
        read_bytes: u64,
        misses: u64,
        read_ahead: u64,
    }

    impl Io {
        fn of(stats: SegmentCacheStats) -> Self {
            Self {
                reads: stats.reads,
                read_bytes: stats.read_bytes,
                misses: stats.misses,
                read_ahead: stats.read_ahead,
            }
        }

        const fn blocks(reads: u64, read: usize, misses: u64, read_ahead: u64) -> Self {
            Self {
                reads,
                read_bytes: (read * B) as u64,
                misses,
                read_ahead,
            }
        }
    }

    /// A read as (end, pos, len).
    type Span = (usize, usize, usize);

    /// What a case shows, its cache's read and read-ahead limits in blocks,
    /// the reads before it, the read, and that read's file reads.
    type Case = (&'static str, (usize, usize), &'static [Span], Span, Io);

    #[test]
    fn the_defaults_are_as_documented() {
        let d = SegmentCacheConfig::DEFAULT;
        assert_eq!(d.capacity_bytes, 64 << 20);
        assert_eq!(d.block_bytes, 64 << 10);
        assert_eq!(d.read_bytes, 1 << 20);
        assert_eq!(d.read_ahead_bytes, 256 << 10);
        assert_eq!(d.validate(), Ok(()));
    }

    /// Each read below goes to a fresh cache of 16 blocks over a file of
    /// 16 blocks, after the reads before it, and takes exactly the file
    /// reads listed: one run per gap in what the cache holds, each run
    /// reaching `read_ahead` blocks past the read and no further.
    #[test]
    fn runs_take_the_blocks_missing_and_the_read_ahead() {
        let cases: [Case; 6] = [
            (
                "read ahead stops at its limit",
                (8, 2),
                &[],
                (16 * B, B, 2 * B),
                Io::blocks(1, 4, 2, 2),
            ),
            (
                "a block held whole splits the run",
                (8, 2),
                &[(16 * B, 2 * B, B)],
                (16 * B, B, 3 * B),
                Io::blocks(1, 1, 1, 0),
            ),
            (
                "a block held in part is read again with its neighbors",
                (8, 2),
                &[(2 * B + 100, 2 * B, 100)],
                (16 * B, B, 3 * B),
                Io::blocks(1, 5, 3, 2),
            ),
            (
                "with no read ahead, a run ends where the read does",
                (8, 0),
                &[],
                (16 * B, 0, 2 * B),
                Io::blocks(1, 2, 2, 0),
            ),
            (
                "a run stops at a read's limit",
                (2, 4),
                &[],
                (16 * B, 0, B),
                Io::blocks(1, 2, 1, 1),
            ),
            (
                "a run stops at the readable end",
                (8, 4),
                &[],
                (3 * B, B, B),
                Io::blocks(1, 2, 1, 1),
            ),
        ];
        let (_fs, file) = segment(16 * B);
        let all = bytes(16 * B);
        for (what, (read_blocks, ahead), before, (end, pos, len), io) in cases {
            let mut cache = SegmentCache::new(config(16, read_blocks, ahead)).unwrap();
            let tag = cache.tag(None);
            for &(end, pos, len) in before {
                read(&mut cache, &file, tag, end, pos, len).unwrap();
            }
            let was = cache.stats();
            let got = read(&mut cache, &file, tag, end, pos, len).unwrap();
            assert_eq!(got, all[pos..pos + len], "{what}");
            let now = cache.stats();
            let delta = Io {
                reads: now.reads - was.reads,
                read_bytes: now.read_bytes - was.read_bytes,
                misses: now.misses - was.misses,
                read_ahead: now.read_ahead - was.read_ahead,
            };
            assert_eq!(delta, io, "{what}");
        }
    }

    #[test]
    fn a_cache_that_keeps_nothing_reads_in_runs_of_its_read_limit() {
        let (fs, file) = segment(16 * B);
        let mut cache = SegmentCache::new(config(0, 2, 4)).unwrap();
        let tag = cache.tag(None);
        let pos = 100;
        let got = read(&mut cache, &file, tag, 16 * B, pos, 5 * B).unwrap();
        assert_eq!(got, bytes(16 * B)[pos..pos + 5 * B]);
        // Two blocks, two more, then the last block and a bit, rounded up.
        assert_eq!(Io::of(cache.stats()), Io::blocks(3, 6, 6, 0));
        assert_eq!(fs.stats().reads, 3);
    }

    /// A file whose direct reads return at most 100 bytes.
    struct Stingy(MemFs, MemFile);

    impl File for Stingy {
        async fn read_at(&self, buf: Vec<u8>, pos: u64) -> deras_io::BufResult<usize> {
            self.1.read_at(buf, pos).await
        }

        async fn write_at(&self, buf: Vec<u8>, pos: u64) -> deras_io::BufResult<usize> {
            self.1.write_at(buf, pos).await
        }

        async fn sync_data(&self) -> io::Result<()> {
            self.1.sync_data().await
        }

        async fn size(&self) -> io::Result<u64> {
            self.1.size().await
        }

        async fn set_len(&self, len: u64) -> io::Result<()> {
            self.1.set_len(len).await
        }

        async fn read_direct(
            &self,
            buf: DirectBuf,
            pos: u64,
            len: usize,
        ) -> (io::Result<usize>, DirectBuf) {
            self.0.faults().short_next_read(100);
            self.1.read_direct(buf, pos, len).await
        }
    }

    #[test]
    fn reads_that_never_fill_a_unit_fail_after_nine_tries() {
        let (fs, file) = segment(16 * B);
        let file = Stingy(fs, file);
        let mut cache = SegmentCache::new(config(16, 8, 0)).unwrap();
        let tag = cache.tag(None);
        let err = read(&mut cache, &file, tag, 16 * B, 0, B).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        assert_eq!(cache.stats().reads, 9, "a first try and eight stalls more");
        assert_eq!(cache.used_bytes(), 0, "nothing is kept");
    }

    #[test]
    fn the_ghost_forgets_a_key_once_its_last_copy_leaves() {
        let mut ghost = Ghost::new(2);
        ghost.push(1);
        ghost.push(1);
        ghost.push(2);
        assert!(ghost.contains(1), "one copy of 1 is still in the queue");
        ghost.push(3);
        assert!(!ghost.contains(1), "the last copy of 1 left");
        assert!(ghost.contains(2) && ghost.contains(3));
        assert_eq!(ghost.counts.len(), 2);
        let mut none = Ghost::new(0);
        none.push(1);
        assert!(!none.contains(1));
    }

    #[test]
    fn only_blocks_a_read_asked_for_are_remembered_once_dropped() {
        let (_fs, file) = segment(32 * B);
        let mut cache = SegmentCache::new(config(10, 2, 1)).unwrap();
        let tag = cache.tag(None);
        // Reads take the even blocks, and each reads the next one ahead.
        for block in (0..32).step_by(2) {
            read(&mut cache, &file, tag, 32 * B, block * B, B).unwrap();
        }
        assert_eq!(cache.stats().evictions, 22, "blocks 0 to 21 are gone");
        assert_eq!(cache.stats().ghost_hits, 0);
        read(&mut cache, &file, tag, 32 * B, 21 * B, B).unwrap();
        assert_eq!(cache.stats().ghost_hits, 0, "no read asked for block 21");
        read(&mut cache, &file, tag, 32 * B, 20 * B, B).unwrap();
        assert_eq!(cache.stats().ghost_hits, 1, "a read asked for block 20");
    }

    #[test]
    fn keys_hash_with_the_murmur3_finalizer() {
        let hash = |keys: &[u64]| {
            let mut h = Mix.build_hasher();
            for &key in keys {
                h.write_u64(key);
            }
            h.finish()
        };
        // Reference values of fmix64 from MurmurHash3.
        assert_eq!(hash(&[1]), 0xb456_bcfc_34c2_cb2c);
        assert_eq!(hash(&[0x1234_5678_9abc_def0]), 0x18b8_c062_f6f4_2398);
        assert_eq!(hash(&[(7 << BLOCK_BITS) | 3]), 0x8c7e_8184_576d_c1a5);
        assert_eq!(
            hash(&[0x00ff_00ff_00ff_00ff, 0x0f0f_0f0f_0f0f_0f0f]),
            0x248d_3ec7_7e05_9319,
            "two words fold together"
        );
        let mut h = Mix.build_hasher();
        h.write(&[1, 2, 3]);
        assert_eq!(h.finish(), 0x2e1e_aafa_aa0a_8b68, "bytes fold in as FNV-1a");
    }

    #[test]
    fn memory_counts_every_slot_s_bookkeeping() {
        let config = config(64, 8, 2);
        let cache = SegmentCache::new(config).unwrap();
        // Per slot: the slot, its places in a queue and the free list, its
        // entries in the lookup table and the ghost table, and a ghost key.
        let per_slot = size_of::<Slot>() + 2 * 4 + 2 * (8 + 4 + 1) + 8;
        assert_eq!(
            cache.memory_bytes(),
            64 * B + config.read_bytes + DIRECT_ALIGN + 64 * per_slot
        );
    }

    #[test]
    fn settings_out_of_range_are_refused() {
        let mut bad = config(4, 4, 1);
        bad.block_bytes = 2048;
        assert_eq!(bad.validate(), Err(ConfigError::CacheBlock { found: 2048 }));
        bad.block_bytes = 3 * B;
        assert_eq!(
            bad.validate(),
            Err(ConfigError::CacheBlock { found: 3 * B })
        );
        let mut bad = config(4, 4, 1);
        bad.read_bytes = 0;
        assert_eq!(
            bad.validate(),
            Err(ConfigError::CacheRead { found: 0, block: B })
        );
        bad.read_bytes = B + 1;
        assert!(SegmentCache::new(bad).is_err());
        let mut bad = config(4, 4, 1);
        bad.read_ahead_bytes = B / 2;
        assert_eq!(
            bad.validate(),
            Err(ConfigError::CacheReadAhead {
                found: B / 2,
                block: B
            })
        );
        assert_eq!(SegmentCacheConfig::DEFAULT.validate(), Ok(()));
        assert_eq!(
            config(0, 1, 0).validate(),
            Ok(()),
            "a cache may hold nothing"
        );
    }

    #[test]
    fn the_limit_is_kept_in_whole_blocks() {
        let mut config = config(0, 4, 1);
        config.capacity_bytes = 10 * B + 100;
        let cache = SegmentCache::new(config).unwrap();
        assert_eq!(cache.capacity_bytes(), 10 * B);
        assert_eq!(cache.used_bytes(), 0);
        let landing = 4 * B + DIRECT_ALIGN;
        assert!(cache.memory_bytes() > cache.capacity_bytes() + landing);
        // The bookkeeping is a small part of the default cache.
        let cache = SegmentCache::new(SegmentCacheConfig::DEFAULT).unwrap();
        let fixed = cache.capacity_bytes() + cache.config().read_bytes + DIRECT_ALIGN;
        assert!((cache.memory_bytes() - fixed) * 100 < cache.capacity_bytes());
    }

    #[test]
    fn reads_held_in_memory_skip_the_file() {
        let (fs, file) = segment(64 * B);
        let mut cache = SegmentCache::new(config(16, 4, 0)).unwrap();
        let tag = cache.tag(None);
        let want = bytes(64 * B);
        assert_eq!(
            read(&mut cache, &file, tag, 64 * B, 100, 3 * B).unwrap(),
            want[100..100 + 3 * B]
        );
        let before = fs.stats().reads;
        assert_eq!(
            read(&mut cache, &file, tag, 64 * B, 200, 2 * B).unwrap(),
            want[200..200 + 2 * B]
        );
        assert_eq!(fs.stats().reads, before, "served from memory");
        let stats = cache.stats();
        assert_eq!((stats.misses, stats.hits), (4, 3));
        assert_eq!(stats.reads, 1, "one direct read fetched the four blocks");
        assert_eq!(cache.used_bytes(), 4 * B);
    }

    #[test]
    fn a_cache_that_holds_nothing_reads_the_file_each_time() {
        let (fs, file) = segment(8 * B);
        let mut cache = SegmentCache::new(config(0, 2, 2)).unwrap();
        let tag = cache.tag(None);
        for _ in 0..3 {
            assert_eq!(
                read(&mut cache, &file, tag, 8 * B, 0, 3 * B).unwrap(),
                bytes(3 * B)
            );
        }
        assert_eq!(cache.used_bytes(), 0);
        assert_eq!(cache.stats().read_ahead, 0, "nothing to read ahead into");
        // A cache of large blocks that holds nothing reads only what is
        // asked for, rounded out to direct-read alignment.
        let (_fs, file) = segment(64 * 1024);
        let mut big = config(0, 16, 0);
        big.block_bytes = 64 * 1024;
        big.read_bytes = 64 * 1024;
        let mut cache = SegmentCache::new(big).unwrap();
        let tag = cache.tag(None);
        let got = read(&mut cache, &file, tag, 64 * 1024, B + 10, 100).unwrap();
        assert_eq!(got, bytes(B + 110)[B + 10..]);
        assert_eq!(cache.stats().read_bytes, B as u64);
        let got = read(&mut cache, &file, tag, 64 * 1024, B - 10, B + 20).unwrap();
        assert_eq!(got, bytes(2 * B + 10)[B - 10..]);
        assert_eq!(cache.stats().read_bytes, 4 * B as u64);
        assert_eq!(
            fs.stats().reads,
            6,
            "two reads of at most two blocks each, three times"
        );
    }

    #[test]
    fn a_block_that_grows_is_read_again() {
        // The active segment: its last block fills up between reads.
        let (fs, file) = segment(4 * B);
        let mut cache = SegmentCache::new(config(8, 4, 2)).unwrap();
        let tag = cache.tag(None);
        assert_eq!(
            read(&mut cache, &file, tag, 100, 0, 100).unwrap(),
            bytes(100)
        );
        let before = fs.stats().reads;
        assert_eq!(
            read(&mut cache, &file, tag, 100, 10, 90).unwrap(),
            bytes(100)[10..]
        );
        assert_eq!(fs.stats().reads, before, "the bytes held are enough");
        assert_eq!(
            read(&mut cache, &file, tag, B + 7, 50, B - 43).unwrap(),
            bytes(B + 7)[50..]
        );
        assert!(fs.stats().reads > before, "the block grew");
        let before = fs.stats().reads;
        assert_eq!(
            read(&mut cache, &file, tag, B + 7, 0, B + 7).unwrap(),
            bytes(B + 7)
        );
        assert_eq!(fs.stats().reads, before);
    }

    #[test]
    fn a_file_shorter_than_its_readable_part_fails_the_read() {
        let (_fs, file) = segment(B + 10);
        let mut cache = SegmentCache::new(config(8, 4, 0)).unwrap();
        let tag = cache.tag(None);
        let mut out = b">".to_vec();
        let err = block_on(cache.read(
            &file,
            tag,
            3 * u32::try_from(B).unwrap(),
            &mut out,
            0,
            3 * B,
        ))
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        assert_eq!(out, b">", "a failed read leaves the buffer as it was");
        // What it read is right, and a read within the file still works.
        assert_eq!(
            read(&mut cache, &file, tag, B + 10, 0, B + 10).unwrap(),
            bytes(B + 10)
        );
    }

    #[test]
    fn short_direct_reads_are_read_on() {
        let (fs, file) = segment(16 * B);
        // A cache that keeps blocks, and one that keeps nothing and copies
        // straight out of each read.
        for capacity in [16, 0] {
            for short in [1, B - 1, B, B + 1, 3 * B + 5] {
                let mut cache = SegmentCache::new(config(capacity, 8, 0)).unwrap();
                let tag = cache.tag(None);
                fs.faults().short_next_read(short);
                let pos = 4 * B + short % B + 7;
                let got = read(&mut cache, &file, tag, 16 * B, pos, 5 * B).unwrap();
                assert_eq!(
                    got,
                    bytes(16 * B)[pos..pos + 5 * B],
                    "short read of {short}, capacity {capacity}"
                );
                // The whole blocks of the short read are kept; the second
                // read takes the rest of the run, rounded up to a block.
                let stop = pos + 5 * B;
                let run_end = if capacity == 0 {
                    stop
                } else {
                    stop.next_multiple_of(B)
                };
                let run = run_end - pos / B * B;
                let kept = short / B * B;
                let rest = (run - kept).next_multiple_of(B);
                let stats = cache.stats();
                assert_eq!(
                    (stats.reads, stats.read_bytes),
                    (2, (short + rest) as u64),
                    "short read of {short}, capacity {capacity}"
                );
            }
        }
    }

    #[test]
    fn debug_output_leaves_out_the_blocks() {
        let cache = SegmentCache::new(SegmentCacheConfig::DEFAULT).unwrap();
        let shown = format!("{cache:?}");
        assert!(shown.len() < 1024, "{shown}");
        assert!(shown.contains("used_bytes: 0"), "{shown}");
    }

    #[test]
    fn tags_belong_to_one_cache() {
        let mut a = SegmentCache::new(config(4, 4, 0)).unwrap();
        let mut b = SegmentCache::new(config(4, 4, 0)).unwrap();
        let first = a.tag(None);
        assert_eq!(a.tag(Some(first)), first, "kept by the cache that gave it");
        let second = a.tag(None);
        assert_ne!(first, second, "each segment its own");
        let moved = b.tag(Some(first));
        assert_ne!(moved, first, "replaced by another cache");
        assert_eq!(b.tag(Some(moved)), moved);
    }

    #[test]
    fn segments_with_different_tags_do_not_share_blocks() {
        let (_fs, one) = segment(2 * B);
        let fs = MemFs::new();
        let two = block_on(async {
            let path = Path::new("t");
            let file = fs.open(path, OpenMode::Create).await.unwrap();
            file.write_at(vec![9; 2 * B], 0).await.0.unwrap();
            fs.open_direct(path).await.unwrap()
        });
        let mut cache = SegmentCache::new(config(8, 2, 0)).unwrap();
        let (a, b) = (cache.tag(None), cache.tag(None));
        assert_eq!(
            read(&mut cache, &one, a, 2 * B, 0, 2 * B).unwrap(),
            bytes(2 * B)
        );
        assert_eq!(
            read(&mut cache, &two, b, 2 * B, 0, 2 * B).unwrap(),
            vec![9; 2 * B]
        );
        assert_eq!(
            read(&mut cache, &one, a, 2 * B, 0, 2 * B).unwrap(),
            bytes(2 * B)
        );
    }

    /// Reads the hot blocks of a log until each sits in the main queue.
    fn warm(cache: &mut SegmentCache, file: &MemFile, tag: SegmentTag, end: usize, hot: usize) {
        for _ in 0..3 {
            for block in 0..hot {
                let pos = end - (block + 1) * B;
                read(cache, file, tag, end, pos, B).unwrap();
            }
        }
    }

    #[test]
    fn a_replay_larger_than_the_cache_leaves_hot_blocks_in_memory() {
        // 512 blocks of log; a cache of 64 holding 8 hot blocks at the end.
        let end = 512 * B;
        let (fs, file) = segment(end);
        let want = bytes(end);
        for (read_blocks, ahead, step) in [(1, 0, B), (4, 2, B), (8, 4, 3 * B / 2), (2, 1, 300)] {
            let mut cache = SegmentCache::new(config(64, read_blocks, ahead)).unwrap();
            let tag = cache.tag(None);
            warm(&mut cache, &file, tag, end, 8);
            // A consumer replays the log from the start in small reads,
            // each looked up first and read past its end, as the log does.
            let mut pos = 0;
            while pos < end - 8 * B {
                let len = step.min(end - 8 * B - pos);
                let mut out = Vec::new();
                let end = u32::try_from(end).unwrap();
                let at = pos.saturating_sub(100) as u64;
                block_on(cache.read(&file, tag, end, &mut out, at, 100.min(pos))).unwrap();
                out.clear();
                let peek = 50.min(end as usize - pos - len);
                block_on(cache.read(&file, tag, end, &mut out, pos as u64, len + peek)).unwrap();
                assert_eq!(out, want[pos..pos + len + peek]);
                cache.given(tag, u32::try_from(pos).unwrap(), len);
                pos += len;
            }
            assert!(
                cache.stats().evictions > 300,
                "the replay went through the cache"
            );
            let before = fs.stats().reads;
            for block in 0..8 {
                let pos = end - (block + 1) * B;
                assert_eq!(
                    read(&mut cache, &file, tag, end, pos, B).unwrap(),
                    want[pos..pos + B]
                );
            }
            assert_eq!(
                fs.stats().reads,
                before,
                "hot blocks stayed (reads of {read_blocks} blocks, {ahead} ahead, steps of {step})"
            );
            assert!(cache.used_bytes() <= cache.capacity_bytes());
        }
    }

    /// Reads block `block` of a segment `end` bytes long `times` times.
    fn use_block(
        cache: &mut SegmentCache,
        file: &MemFile,
        tag: SegmentTag,
        end: usize,
        block: usize,
        times: usize,
    ) {
        for _ in 0..times {
            read(cache, file, tag, end, block * B, B).unwrap();
        }
    }

    /// Whether the cache holds `block`, without reading it.
    fn holds(cache: &SegmentCache, tag: SegmentTag, block: usize) -> bool {
        cache.map.contains_key(&cache.key(tag, block as u64))
    }

    #[test]
    fn an_eviction_moves_every_used_block_and_spends_every_use_first() {
        // The longest eviction there is: every block in the small queue has
        // been used as often as counts, so each moves to the main queue and
        // loses all its uses before the oldest is dropped.
        let end = 64 * B;
        let (_fs, file) = segment(end);
        let mut cache = SegmentCache::new(config(10, 1, 0)).unwrap();
        let tag = cache.tag(None);
        for block in 0..10 {
            use_block(
                &mut cache,
                &file,
                tag,
                end,
                block,
                usize::from(MAX_FREQ) + 1,
            );
        }
        use_block(&mut cache, &file, tag, end, 10, 1);
        let stats = cache.stats();
        assert_eq!((stats.promotions, stats.evictions), (10, 1));
        assert!(!holds(&cache, tag, 0), "the oldest block went");
        for block in 1..=10 {
            assert!(holds(&cache, tag, block), "block {block} stayed");
        }
    }

    #[test]
    fn a_main_queue_block_with_uses_left_outlives_one_without() {
        // A cache of 20 blocks, whose small queue keeps 2.
        let end = 64 * B;
        let (_fs, file) = segment(end);
        let mut cache = SegmentCache::new(config(20, 1, 0)).unwrap();
        let tag = cache.tag(None);
        for block in 0..20 {
            use_block(&mut cache, &file, tag, end, block, 2);
        }
        // Blocks 0 to 18 move to the main queue and spend their one use;
        // block 0, now the oldest without one, goes.
        use_block(&mut cache, &file, tag, end, 20, 1);
        assert!(!holds(&cache, tag, 0));
        // Block 1, first in the main queue, is used again; block 2 behind
        // it is not, so block 2 goes instead.
        use_block(&mut cache, &file, tag, end, 1, 1);
        use_block(&mut cache, &file, tag, end, 21, 1);
        assert!(holds(&cache, tag, 1), "the block with a use left stayed");
        assert!(!holds(&cache, tag, 2), "the block without one went");
        // A block dropped from the main queue had its chance: reading it
        // again starts it in the small queue, not back in the main one.
        let before = cache.stats().ghost_hits;
        use_block(&mut cache, &file, tag, end, 0, 1);
        assert_eq!(cache.stats().ghost_hits, before);
    }

    #[test]
    fn a_block_read_again_soon_after_eviction_returns_to_the_main_queue() {
        let end = 64 * B;
        let (_fs, file) = segment(end);
        let mut cache = SegmentCache::new(config(10, 1, 0)).unwrap();
        let tag = cache.tag(None);
        read(&mut cache, &file, tag, end, 0, B).unwrap();
        for block in 1..12 {
            read(&mut cache, &file, tag, end, block * B, B).unwrap();
        }
        let before = cache.stats();
        read(&mut cache, &file, tag, end, 0, B).unwrap();
        assert_eq!(cache.stats().ghost_hits, before.ghost_hits + 1);
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// Any reads return the file's bytes, whatever the settings, and the
        /// cache stays within its limit.
        #[test]
        fn reads_return_the_files_bytes(
            capacity in 0..24_usize,
            read_blocks in 1..6_usize,
            ahead in 0..4_usize,
            len in 1..40 * B,
            reads in prop::collection::vec((any::<u32>(), any::<u32>(), any::<bool>(), any::<bool>()), 1..60),
        ) {
            let (_fs, file) = segment(len);
            let mut cache = SegmentCache::new(config(capacity, read_blocks, ahead)).unwrap();
            let mut tag = cache.tag(None);
            let want = bytes(len);
            // The readable part grows, as the active segment's does.
            let mut end = len / 2 + 1;
            for (a, b, grow, new_tag) in reads {
                if grow {
                    end = (end + a as usize % (4 * B)).min(len);
                }
                if new_tag {
                    tag = cache.tag(None);
                }
                let pos = a as usize % end;
                let n = b as usize % (end - pos + 1);
                let mut out = vec![1, 2];
                block_on(cache.read(&file, tag, u32::try_from(end).unwrap(), &mut out, pos as u64, n)).unwrap();
                if a % 2 == 0 {
                    cache.given(tag, u32::try_from(pos).unwrap(), n);
                }
                prop_assert_eq!(&out[..2], &[1, 2]);
                prop_assert_eq!(&out[2..], &want[pos..pos + n]);
                prop_assert!(cache.used_bytes() <= cache.capacity_bytes());
                prop_assert_eq!(cache.used_bytes() / B, cache.map.len());
                prop_assert_eq!(cache.small.len() + cache.main.len(), cache.map.len());
            }
        }
    }
}
