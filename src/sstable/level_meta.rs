//! Per-level SSTable metadata directory and key-range overlap queries.

use crate::config::constants::MAX_LEVELS;

/// Metadata describing one immutable SSTable file at a specific LSM level.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SstMeta {
    pub sst_id: u64,
    pub level: usize,
    pub min_key: Vec<u8>,
    pub max_key: Vec<u8>,
    pub entry_count: usize,
    pub byte_size: usize,
}

impl SstMeta {
    /// Returns `true` if `key` lies within this table's inclusive `[min_key, max_key]` bounds.
    pub fn contains_key_range(&self, key: &[u8]) -> bool {
        self.min_key.as_slice() <= key && key <= self.max_key.as_slice()
    }

    /// Returns `true` if this table overlaps the inclusive range `[lo, hi]`.
    pub fn overlaps_range(&self, lo: &[u8], hi: &[u8]) -> bool {
        !(self.max_key.as_slice() < lo || self.min_key.as_slice() > hi)
    }
}

/// Complete level-by-level catalog of active SSTables across `L0..L3`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LevelDirectory {
    levels: [Vec<SstMeta>; MAX_LEVELS],
}

impl Default for LevelDirectory {
    fn default() -> Self {
        Self::new()
    }
}

impl LevelDirectory {
    pub fn new() -> Self {
        Self {
            levels: std::array::from_fn(|_| Vec::new()),
        }
    }

    /// Registers an SSTable at its declared level.
    pub fn add_table(&mut self, meta: SstMeta) {
        assert!(meta.level < MAX_LEVELS, "SST level out of range");
        let level = meta.level;
        self.levels[level].push(meta);
        if level > 0 {
            self.levels[level].sort_by(|a, b| a.min_key.cmp(&b.min_key));
        }
    }

    /// Removes all SSTables matching any ID in `sst_ids`.
    pub fn remove_tables(&mut self, sst_ids: &[u64]) {
        for level_tables in &mut self.levels {
            level_tables.retain(|m| !sst_ids.contains(&m.sst_id));
        }
    }

    /// Returns all SSTables currently installed at `level`.
    pub fn tables_at(&self, level: usize) -> &[SstMeta] {
        if level < MAX_LEVELS {
            &self.levels[level]
        } else {
            &[]
        }
    }

    /// Returns `true` if any older level strictly deeper than `target_level`
    /// contains an SSTable whose key range covers `key`.
    pub fn has_overlapping_older_level(&self, target_level: usize, key: &[u8]) -> bool {
        let start = target_level.saturating_add(1);
        for level in start..MAX_LEVELS {
            if self.levels[level]
                .iter()
                .any(|meta| meta.contains_key_range(key))
            {
                return true;
            }
        }
        false
    }

    /// Returns all tables at `level` whose key range overlaps `[lo, hi]`.
    pub fn overlapping_tables(&self, level: usize, lo: &[u8], hi: &[u8]) -> Vec<SstMeta> {
        if level >= MAX_LEVELS {
            return Vec::new();
        }
        self.levels[level]
            .iter()
            .filter(|m| m.overlaps_range(lo, hi))
            .cloned()
            .collect()
    }

    /// Returns total SSTable count across all levels.
    pub fn total_table_count(&self) -> usize {
        self.levels.iter().map(Vec::len).sum()
    }

    /// Returns total byte footprint across all levels.
    pub fn total_bytes(&self) -> usize {
        self.levels
            .iter()
            .flat_map(|v| v.iter())
            .map(|m| m.byte_size)
            .sum()
    }
}
