//! A memory cache of fixed-size blocks of remote files.

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;

/// Bytes in a block. Every block of a file is this long except the last,
/// which ends where the file does.
pub const BLOCK_SIZE: u64 = 256 << 10;

/// Which block of which file of which part.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlockKey {
    /// The part's id.
    pub part: u64,
    /// The file's position in the part's file list.
    pub file: u32,
    /// The block's number: its first byte is `block * BLOCK_SIZE`.
    pub block: u64,
}

#[derive(Default)]
struct State {
    blocks: HashMap<BlockKey, (Bytes, u64)>,
    /// Use stamp to key, oldest first.
    order: BTreeMap<u64, BlockKey>,
    stamp: u64,
    bytes: u64,
}

impl State {
    /// Marks the block as used now and returns it.
    fn touch(&mut self, key: &BlockKey) -> Option<Bytes> {
        let (bytes, old) = self.blocks.get_mut(key)?;
        self.stamp += 1;
        self.order.remove(old);
        self.order.insert(self.stamp, *key);
        *old = self.stamp;
        Some(bytes.clone())
    }
}

/// Blocks of remote files held in memory, at most `limit` bytes of them,
/// the least recently used leaving first.
///
/// One cache serves every remote file of the process. One mutex guards it
/// and it is never held across a fetch or any other call.
pub struct BlockCache {
    limit: u64,
    state: Mutex<State>,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl BlockCache {
    /// A cache that holds up to `limit` bytes.
    pub fn new(limit: u64) -> Self {
        Self {
            limit,
            state: Mutex::default(),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    /// The block, counting a hit or a miss.
    pub fn get(&self, key: &BlockKey) -> Option<Bytes> {
        let found = nwdb_core::lock(&self.state).touch(key);
        let counter = if found.is_some() {
            &self.hits
        } else {
            &self.misses
        };
        counter.fetch_add(1, Ordering::Relaxed);
        found
    }

    /// Whether the block is held, without counting. It counts as used, so a
    /// block that a caller has just decided to rely on is the last to go.
    pub fn contains(&self, key: &BlockKey) -> bool {
        nwdb_core::lock(&self.state).touch(key).is_some()
    }

    /// Keeps the block, then drops the least recently used ones until the
    /// cache fits its limit. A block bigger than the whole limit is not kept.
    pub fn insert(&self, key: BlockKey, bytes: Bytes) {
        let len = bytes.len() as u64;
        if len > self.limit {
            return;
        }
        let mut s = nwdb_core::lock(&self.state);
        if let Some((old, stamp)) = s.blocks.remove(&key) {
            s.order.remove(&stamp);
            s.bytes -= old.len() as u64;
        }
        s.stamp += 1;
        let stamp = s.stamp;
        s.order.insert(stamp, key);
        s.blocks.insert(key, (bytes, stamp));
        s.bytes += len;
        while s.bytes > self.limit {
            let Some((_, oldest)) = s.order.pop_first() else {
                break;
            };
            if let Some((gone, _)) = s.blocks.remove(&oldest) {
                s.bytes -= gone.len() as u64;
            }
        }
    }

    /// Lookups that found their block.
    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    /// Lookups that did not.
    pub fn misses(&self) -> u64 {
        self.misses.load(Ordering::Relaxed)
    }

    /// Bytes held now.
    pub fn bytes(&self) -> u64 {
        nwdb_core::lock(&self.state).bytes
    }

    /// The most bytes the cache will hold.
    pub fn limit(&self) -> u64 {
        self.limit
    }
}
