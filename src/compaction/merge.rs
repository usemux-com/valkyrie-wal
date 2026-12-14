//! K-way sorted run merge and tombstone reclamation for LSM compaction.

use std::collections::BTreeMap;

use crate::sstable::level_meta::LevelDirectory;

/// Kind of entry participating in a compaction merge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EntryKind {
    Put(Vec<u8>),
    Tombstone,
}

/// Versioned key entry read from an input SSTable run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeEntry {
    pub key: Vec<u8>,
    pub seq: u64,
    pub kind: EntryKind,
}

/// Output produced by merging sorted input runs for `target_level`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeOutput {
    pub entries: Vec<MergeEntry>,
    pub dropped_tombstones: usize,
    pub retained_tombstones: usize,
    pub shadowed_versions: usize,
}

/// Merges sorted SSTable runs into a single sorted output run for `target_level`.
///
/// Deletion tombstones are dropped only when no active lease pin requires them AND
/// no older LSM level strictly below `target_level` contains overlapping key ranges.
pub fn merge_sorted_runs(
    runs: &[Vec<MergeEntry>],
    target_level: usize,
    level_dir: &LevelDirectory,
    min_pinned_lsn: Option<u64>,
) -> MergeOutput {
    let mut latest_by_key: BTreeMap<Vec<u8>, MergeEntry> = BTreeMap::new();
    let mut shadowed_versions = 0usize;

    for run in runs {
        for entry in run {
            match latest_by_key.get(&entry.key) {
                Some(existing) if existing.seq >= entry.seq => {
                    shadowed_versions += 1;
                }
                Some(_) => {
                    shadowed_versions += 1;
                    latest_by_key.insert(entry.key.clone(), entry.clone());
                }
                None => {
                    latest_by_key.insert(entry.key.clone(), entry.clone());
                }
            }
        }
    }

    let mut entries = Vec::with_capacity(latest_by_key.len());
    let mut dropped_tombstones = 0usize;
    let mut retained_tombstones = 0usize;

    for (_key, entry) in latest_by_key {
        match entry.kind {
            EntryKind::Put(_) => entries.push(entry),
            EntryKind::Tombstone => {
                let pinned = min_pinned_lsn.is_some_and(|pin_lsn| entry.seq >= pin_lsn);
                let can_reclaim = if target_level >= 2 {
                    !pinned
                } else {
                    !pinned && !level_dir.has_overlapping_older_level(target_level, &entry.key)
                };
                if can_reclaim {
                    dropped_tombstones += 1;
                } else {
                    retained_tombstones += 1;
                    entries.push(entry);
                }
            }
        }
    }

    MergeOutput {
        entries,
        dropped_tombstones,
        retained_tombstones,
        shadowed_versions,
    }
}
