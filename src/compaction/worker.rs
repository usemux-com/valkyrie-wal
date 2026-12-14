//! Background compaction executor that merges SSTables under an RAII lease pin.

use std::fmt;
use std::sync::Arc;

use crate::compaction::merge::{merge_sorted_runs, EntryKind, MergeEntry};
use crate::compaction::scheduler::CompactionJob;
use crate::lease::guard::LeaseGuard;
use crate::lease::table::{LeaseError, LeaseKind, LeaseTable};
use crate::metrics::counters::EngineCounters;
use crate::sstable::block_cache::BlockCache;
use crate::sstable::bloom::BloomFilter;
use crate::sstable::filter_policy::BloomFilterPolicy;
use crate::sstable::level_meta::SstMeta;
use crate::sstable::manifest::VersionManifest;
use crate::sstable::reader::{SstRecord, SstStore, SstTable};

/// Summary returned after a compaction job commits to the manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionResult {
    pub job_id: u64,
    pub output_sst_id: Option<u64>,
    pub dropped_tombstones: usize,
    pub retained_tombstones: usize,
    pub new_epoch: u64,
}

/// Errors encountered while executing a compaction job.
#[derive(Debug)]
pub enum CompactionError {
    Lease(LeaseError),
    MissingInputSst(u64),
}

impl fmt::Display for CompactionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Lease(err) => write!(f, "compaction lease error: {err}"),
            Self::MissingInputSst(id) => write!(f, "compaction input SST {id} is missing"),
        }
    }
}

impl std::error::Error for CompactionError {}

impl From<LeaseError> for CompactionError {
    fn from(err: LeaseError) -> Self {
        Self::Lease(err)
    }
}

/// Executes scheduled compaction jobs and publishes resulting SSTables.
#[derive(Debug, Clone)]
pub struct CompactionWorker {
    lease_table: Arc<LeaseTable>,
    manifest: Arc<VersionManifest>,
    sst_store: Arc<SstStore>,
    block_cache: Arc<BlockCache>,
    filter_policy: BloomFilterPolicy,
    counters: Arc<EngineCounters>,
}

impl CompactionWorker {
    pub fn new(
        lease_table: Arc<LeaseTable>,
        manifest: Arc<VersionManifest>,
        sst_store: Arc<SstStore>,
        block_cache: Arc<BlockCache>,
        filter_policy: BloomFilterPolicy,
        counters: Arc<EngineCounters>,
    ) -> Self {
        Self {
            lease_table,
            manifest,
            sst_store,
            block_cache,
            filter_policy,
            counters,
        }
    }

    /// Loads input SSTables, merges runs, installs the output table, and releases the lease pin.
    pub fn run_compaction_job(
        &self,
        job: &CompactionJob,
        now_ms: u64,
    ) -> Result<CompactionResult, CompactionError> {
        let _pin = LeaseGuard::acquire(
            Arc::clone(&self.lease_table),
            LeaseKind::CompactionPin,
            job.watermark_lsn,
            now_ms,
            job.ttl_ms,
        )?;

        let runs = self.load_input_runs(&job.input_ssts)?;
        let mut levels = self.manifest.current_levels_copy();
        let min_pinned = self.lease_table.min_pinned_lsn();
        let merged = merge_sorted_runs(&runs, job.target_level, &levels, min_pinned);

        let removed_ids: Vec<u64> = job.input_ssts.iter().map(|m| m.sst_id).collect();
        levels.remove_tables(&removed_ids);

        let output_sst_id = if merged.entries.is_empty() {
            None
        } else {
            let sst_id = self.sst_store.allocate_id();
            let mut records = Vec::with_capacity(merged.entries.len());
            let mut key_refs: Vec<&[u8]> = Vec::with_capacity(merged.entries.len());
            let mut byte_size = 0usize;

            for entry in &merged.entries {
                key_refs.push(entry.key.as_slice());
                let value = match &entry.kind {
                    EntryKind::Put(v) => {
                        byte_size += entry.key.len() + v.len();
                        Some(v.clone())
                    }
                    EntryKind::Tombstone => {
                        byte_size += entry.key.len();
                        None
                    }
                };
                records.push(SstRecord {
                    key: entry.key.clone(),
                    seq: entry.seq,
                    value,
                });
            }

            let min_key = records.first().map(|r| r.key.clone()).unwrap_or_default();
            let max_key = records.last().map(|r| r.key.clone()).unwrap_or_default();
            let filter = BloomFilter::build(&self.filter_policy, &key_refs);
            let meta = SstMeta {
                sst_id,
                level: job.target_level,
                min_key,
                max_key,
                entry_count: records.len(),
                byte_size,
            };
            self.sst_store.insert(SstTable {
                meta: meta.clone(),
                filter,
                records,
            });
            levels.add_table(meta);
            Some(sst_id)
        };

        let flushed_lsn = self.manifest.last_flushed_lsn();
        let new_epoch = self.manifest.publish_epoch(levels, flushed_lsn);
        for &id in &removed_ids {
            self.block_cache.invalidate_sst(id);
        }
        self.sst_store.remove_tables(&removed_ids);
        self.counters.inc_compactions_completed();

        Ok(CompactionResult {
            job_id: job.job_id,
            output_sst_id,
            dropped_tombstones: merged.dropped_tombstones,
            retained_tombstones: merged.retained_tombstones,
            new_epoch,
        })
    }

    fn load_input_runs(
        &self,
        input_ssts: &[SstMeta],
    ) -> Result<Vec<Vec<MergeEntry>>, CompactionError> {
        let mut runs = Vec::with_capacity(input_ssts.len());
        for meta in input_ssts {
            let table = self
                .sst_store
                .get_table(meta.sst_id)
                .ok_or(CompactionError::MissingInputSst(meta.sst_id))?;
            let entries = table
                .records
                .iter()
                .map(|r| MergeEntry {
                    key: r.key.clone(),
                    seq: r.seq,
                    kind: match &r.value {
                        Some(v) => EntryKind::Put(v.clone()),
                        None => EntryKind::Tombstone,
                    },
                })
                .collect();
            runs.push(entries);
        }
        Ok(runs)
    }
}
