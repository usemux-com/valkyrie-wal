//! Bounded FIFO-evicted SSTable data block cache with telemetry counters.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use crate::metrics::counters::EngineCounters;

/// Unique key identifying a data block within an SSTable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlockKey {
    pub sst_id: u64,
    pub block_index: u32,
}

#[derive(Debug)]
struct BlockCacheInner {
    capacity: usize,
    entries: HashMap<BlockKey, Vec<u8>>,
    eviction_queue: VecDeque<BlockKey>,
}

/// Shared SSTable block cache tracking hit/miss statistics in `EngineCounters`.
#[derive(Debug)]
pub struct BlockCache {
    inner: Mutex<BlockCacheInner>,
    counters: Arc<EngineCounters>,
}

impl BlockCache {
    pub fn new(capacity: usize, counters: Arc<EngineCounters>) -> Self {
        Self {
            inner: Mutex::new(BlockCacheInner {
                capacity: capacity.max(1),
                entries: HashMap::new(),
                eviction_queue: VecDeque::new(),
            }),
            counters,
        }
    }

    /// Looks up a cached block and updates telemetry hit/miss counters.
    pub fn get(&self, key: BlockKey) -> Option<Vec<u8>> {
        let guard = self.inner.lock().expect("block cache lock");
        if let Some(block) = guard.entries.get(&key) {
            self.counters.inc_cache_hit();
            Some(block.clone())
        } else {
            self.counters.inc_cache_miss();
            None
        }
    }

    /// Inserts a block into the cache, evicting the oldest entry if at capacity.
    pub fn insert(&self, key: BlockKey, block: Vec<u8>) {
        let mut guard = self.inner.lock().expect("block cache lock");
        if guard.entries.contains_key(&key) {
            guard.entries.insert(key, block);
            return;
        }
        while guard.entries.len() >= guard.capacity {
            if let Some(oldest) = guard.eviction_queue.pop_front() {
                guard.entries.remove(&oldest);
            } else {
                break;
            }
        }
        guard.entries.insert(key, block);
        guard.eviction_queue.push_back(key);
    }

    /// Invalidates all cached blocks belonging to `sst_id`.
    pub fn invalidate_sst(&self, sst_id: u64) {
        let mut guard = self.inner.lock().expect("block cache lock");
        guard.entries.retain(|k, _| k.sst_id != sst_id);
        guard.eviction_queue.retain(|k| k.sst_id != sst_id);
    }

    pub fn len(&self) -> usize {
        self.inner.lock().expect("block cache lock").entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
