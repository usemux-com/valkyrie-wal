//! In-memory SSTable store and point-lookup reader backed by bloom filters and block cache.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::sstable::block_cache::{BlockCache, BlockKey};
use crate::sstable::bloom::BloomFilter;
use crate::sstable::level_meta::SstMeta;

/// Single sorted key-value or tombstone entry inside an SSTable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SstRecord {
    pub key: Vec<u8>,
    pub seq: u64,
    pub value: Option<Vec<u8>>,
}

/// Complete materialized SSTable stored in `SstStore`.
#[derive(Debug, Clone)]
pub struct SstTable {
    pub meta: SstMeta,
    pub filter: BloomFilter,
    pub records: Vec<SstRecord>,
}

/// Thread-safe registry of materialized immutable SSTables.
#[derive(Debug, Default)]
pub struct SstStore {
    next_sst_id: AtomicU64,
    tables: Mutex<HashMap<u64, Arc<SstTable>>>,
}

impl SstStore {
    pub fn new() -> Self {
        Self {
            next_sst_id: AtomicU64::new(1),
            tables: Mutex::new(HashMap::new()),
        }
    }

    pub fn allocate_id(&self) -> u64 {
        self.next_sst_id.fetch_add(1, Ordering::Relaxed)
    }

    pub fn insert(&self, table: SstTable) {
        let id = table.meta.sst_id;
        self.tables
            .lock()
            .expect("sst store lock")
            .insert(id, Arc::new(table));
    }

    pub fn get_table(&self, sst_id: u64) -> Option<Arc<SstTable>> {
        self.tables
            .lock()
            .expect("sst store lock")
            .get(&sst_id)
            .cloned()
    }

    pub fn remove_tables(&self, sst_ids: &[u64]) {
        let mut guard = self.tables.lock().expect("sst store lock");
        for id in sst_ids {
            guard.remove(id);
        }
    }

    pub fn table_count(&self) -> usize {
        self.tables.lock().expect("sst store lock").len()
    }
}

/// Point-lookup helper combining bloom filter checks with `BlockCache`.
#[derive(Debug, Clone)]
pub struct SstReader {
    store: Arc<SstStore>,
    block_cache: Arc<BlockCache>,
}

impl SstReader {
    pub fn new(store: Arc<SstStore>, block_cache: Arc<BlockCache>) -> Self {
        Self { store, block_cache }
    }

    /// Probes `sst_id` for `key`, returning `Some(record)` if present in that table.
    pub fn lookup(&self, sst_id: u64, key: &[u8]) -> Option<SstRecord> {
        let table = self.store.get_table(sst_id)?;
        if !table.meta.contains_key_range(key) {
            return None;
        }
        if !table.filter.may_contain(key) {
            return None;
        }

        let idx = table
            .records
            .binary_search_by(|r| r.key.as_slice().cmp(key))
            .ok()?;
        let block_key = BlockKey {
            sst_id,
            block_index: (idx / 16) as u32,
        };
        if self.block_cache.get(block_key).is_none() {
            let encoded_block = table.records[idx]
                .value
                .clone()
                .unwrap_or_default();
            self.block_cache.insert(block_key, encoded_block);
        }
        Some(table.records[idx].clone())
    }
}
