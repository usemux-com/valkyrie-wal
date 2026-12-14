//! Lock-free snapshot reader querying published LSM manifest epochs.

use std::sync::Arc;

use crate::config::constants::MAX_LEVELS;
use crate::sstable::block_cache::BlockCache;
use crate::sstable::manifest::{VersionManifest, VersionSnapshot};
use crate::sstable::reader::{SstReader, SstStore};

/// Read handle that observes consistent SSTable versions via `VersionManifest`.
#[derive(Debug, Clone)]
pub struct SnapshotReader {
    manifest: Arc<VersionManifest>,
    sst_reader: SstReader,
}

impl SnapshotReader {
    pub fn new(
        manifest: Arc<VersionManifest>,
        sst_store: Arc<SstStore>,
        block_cache: Arc<BlockCache>,
    ) -> Self {
        Self {
            manifest,
            sst_reader: SstReader::new(sst_store, block_cache),
        }
    }

    /// Acquires the latest published manifest epoch and returns its version snapshot.
    pub fn current_version(&self) -> VersionSnapshot {
        let epoch = self.manifest.load_epoch_acquire();
        self.manifest.read_slot_for_epoch(epoch)
    }

    /// Looks up `key` across all LSM levels in the latest published version snapshot.
    /// Returns `Some(bytes)` for a live value, or `None` if absent or tombstoned.
    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        let snapshot = self.current_version();

        // L0 tables may overlap, so scan newest-first by SST ID.
        let mut l0_tables = snapshot.levels.tables_at(0).to_vec();
        l0_tables.sort_by(|a, b| b.sst_id.cmp(&a.sst_id));
        for meta in &l0_tables {
            if let Some(record) = self.sst_reader.lookup(meta.sst_id, key) {
                return record.value;
            }
        }

        // L1..L3 tables have non-overlapping key ranges within each level.
        for level in 1..MAX_LEVELS {
            for meta in snapshot.levels.tables_at(level) {
                if !meta.contains_key_range(key) {
                    continue;
                }
                if let Some(record) = self.sst_reader.lookup(meta.sst_id, key) {
                    return record.value;
                }
            }
        }

        None
    }

    /// Returns the currently visible manifest epoch without cloning level metadata.
    pub fn visible_epoch(&self) -> u64 {
        self.manifest.load_epoch_acquire()
    }
}
