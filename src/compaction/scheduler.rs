//! Compaction level picker and WAL/lease watermark coordinator.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::config::constants::{
    DEFAULT_LEASE_TTL_MS, L0_COMPACTION_TRIGGER, L1_COMPACTION_TRIGGER, MAX_LEVELS,
};
use crate::lease::table::{LeaseError, LeaseTable};
use crate::sstable::level_meta::SstMeta;
use crate::sstable::manifest::VersionManifest;
use crate::wal::writer::{WalWriteError, WalWriter};

/// Planned compaction job passed to `CompactionWorker`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionJob {
    pub job_id: u64,
    pub source_level: usize,
    pub target_level: usize,
    pub input_ssts: Vec<SstMeta>,
    pub watermark_lsn: u64,
    pub ttl_ms: u64,
}

/// Errors returned while scheduling a compaction job.
#[derive(Debug)]
pub enum SchedulerError {
    Wal(WalWriteError),
    Lease(LeaseError),
    InvalidLevel(usize),
}

impl fmt::Display for SchedulerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Wal(err) => write!(f, "scheduler WAL error: {err}"),
            Self::Lease(err) => write!(f, "scheduler lease error: {err}"),
            Self::InvalidLevel(level) => write!(f, "cannot compact from level {level}"),
        }
    }
}

impl std::error::Error for SchedulerError {}

impl From<WalWriteError> for SchedulerError {
    fn from(err: WalWriteError) -> Self {
        Self::Wal(err)
    }
}

impl From<LeaseError> for SchedulerError {
    fn from(err: LeaseError) -> Self {
        Self::Lease(err)
    }
}

/// Selects levels requiring compaction and coordinates WAL watermark pinning.
#[derive(Debug)]
pub struct CompactionScheduler {
    wal_writer: Arc<WalWriter>,
    lease_table: Arc<LeaseTable>,
    manifest: Arc<VersionManifest>,
    next_job_id: AtomicU64,
}

impl CompactionScheduler {
    pub fn new(
        wal_writer: Arc<WalWriter>,
        lease_table: Arc<LeaseTable>,
        manifest: Arc<VersionManifest>,
    ) -> Self {
        Self {
            wal_writer,
            lease_table,
            manifest,
            next_job_id: AtomicU64::new(1),
        }
    }

    /// Picks the highest-priority level that exceeds its compaction trigger.
    pub fn pick_source_level(&self) -> Option<usize> {
        let epoch = self.manifest.load_epoch_acquire();
        let snap = self.manifest.read_slot_for_epoch(epoch);
        if snap.levels.tables_at(0).len() >= L0_COMPACTION_TRIGGER {
            return Some(0);
        }
        if snap.levels.tables_at(1).len() >= L1_COMPACTION_TRIGGER {
            return Some(1);
        }
        None
    }

    /// Builds a compaction job for `source_level` and renews `existing_pin_id` (if any)
    /// against the current WAL LSN watermark while holding the WAL writer lock.
    pub fn schedule_compaction(
        &self,
        source_level: usize,
        existing_pin_id: Option<u64>,
        now_ms: u64,
    ) -> Result<Option<CompactionJob>, SchedulerError> {
        if source_level + 1 >= MAX_LEVELS {
            return Err(SchedulerError::InvalidLevel(source_level));
        }

        let target_level = source_level + 1;
        let epoch = self.manifest.load_epoch_acquire();
        let snap = self.manifest.read_slot_for_epoch(epoch);
        let source_tables = snap.levels.tables_at(source_level);
        if source_tables.is_empty() {
            return Ok(None);
        }

        let min_key = source_tables
            .iter()
            .map(|t| t.min_key.as_slice())
            .min()
            .unwrap_or(&[]);
        let max_key = source_tables
            .iter()
            .map(|t| t.max_key.as_slice())
            .max()
            .unwrap_or(&[]);

        let mut input_ssts = source_tables.to_vec();
        input_ssts.extend(snap.levels.overlapping_tables(target_level, min_key, max_key));

        // Lock ordering: acquire wal_writer state lock before renewing compaction pin in lease_table.
        let watermark_lsn = self.wal_writer.with_state_lock(|wal_state| {
            let lsn = wal_state.next_lsn().saturating_sub(1);
            if let Some(pin_id) = existing_pin_id {
                self.lease_table.renew_compaction_pin(
                    pin_id,
                    lsn,
                    now_ms,
                    DEFAULT_LEASE_TTL_MS,
                )?;
            }
            Ok::<u64, LeaseError>(lsn)
        })??;

        let job_id = self.next_job_id.fetch_add(1, Ordering::Relaxed);
        Ok(Some(CompactionJob {
            job_id,
            source_level,
            target_level,
            input_ssts,
            watermark_lsn,
            ttl_ms: DEFAULT_LEASE_TTL_MS,
        }))
    }
}
