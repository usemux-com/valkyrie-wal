//! Lease-aware WAL garbage collector for reclaiming obsolete sealed segments.

use std::sync::Arc;

use crate::lease::table::LeaseTable;
use crate::wal::writer::{WalWriteError, WalWriter};

/// Outcome of a single WAL garbage-collection pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcSummary {
    pub reclaimed_segments: Vec<u64>,
    pub retained_for_lease_pin: usize,
    pub effective_watermark_lsn: u64,
}

/// Reclaims sealed WAL segments strictly below both the flushed checkpoint LSN
/// and the lowest active snapshot/compaction lease pin.
#[derive(Debug, Clone)]
pub struct WalGarbageCollector {
    wal_writer: Arc<WalWriter>,
    lease_table: Arc<LeaseTable>,
}

impl WalGarbageCollector {
    pub fn new(wal_writer: Arc<WalWriter>, lease_table: Arc<LeaseTable>) -> Self {
        Self {
            wal_writer,
            lease_table,
        }
    }

    /// Collects sealed WAL segments that are safe to delete given `flushed_lsn`
    /// and any active pins in `LeaseTable`.
    pub fn collect_obsolete_segments(
        &self,
        flushed_lsn: u64,
    ) -> Result<GcSummary, WalWriteError> {
        let min_pin = self.lease_table.min_pinned_lsn();
        let effective_watermark = match min_pin {
            Some(pin_lsn) => flushed_lsn.min(pin_lsn),
            None => flushed_lsn,
        };

        let manifest = self.wal_writer.manifest_snapshot()?;
        let flush_candidates = manifest.reclaimable_below(flushed_lsn);
        let safe_candidates = manifest.reclaimable_below(effective_watermark);
        let retained_for_lease_pin = flush_candidates.len().saturating_sub(safe_candidates.len());

        let reclaimed_segments = self.wal_writer.reclaim_segments(&safe_candidates)?;
        Ok(GcSummary {
            reclaimed_segments,
            retained_for_lease_pin,
            effective_watermark_lsn: effective_watermark,
        })
    }
}
