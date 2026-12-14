//! Combined counter + ring-buffer telemetry snapshot and Prometheus text export.

use std::fmt::Write as _;

use crate::metrics::counters::{CounterSnapshot, EngineCounters};
use crate::metrics::ring::{MetricRingBuffer, SampleKind};

/// Unified diagnostics snapshot exported by the storage engine.
#[derive(Debug, Clone, PartialEq)]
pub struct MetricsSnapshot {
    pub counters: CounterSnapshot,
    pub ring_depth: usize,
    pub ring_epoch: u64,
    pub wal_append_p99_us: u64,
    pub wal_append_mean_us: f64,
}

impl MetricsSnapshot {
    /// Captures a combined snapshot from `counters` and `ring`.
    pub fn capture(counters: &EngineCounters, ring: &MetricRingBuffer) -> Self {
        let wal_hist = ring.histogram_for(Some(SampleKind::WalAppend));
        let wal_summary = wal_hist.summary();
        Self {
            counters: counters.snapshot(),
            ring_depth: ring.len(),
            ring_epoch: ring.reset_epoch(),
            wal_append_p99_us: wal_summary.p99_us,
            wal_append_mean_us: wal_summary.mean_us,
        }
    }

    /// Formats metrics in Prometheus text exposition format.
    pub fn format_prometheus(&self) -> String {
        let mut out = String::new();
        let c = &self.counters;
        let _ = writeln!(out, "valkyrie_wal_bytes_written_total {}", c.wal_bytes_written);
        let _ = writeln!(out, "valkyrie_wal_rotations_total {}", c.wal_rotations);
        let _ = writeln!(out, "valkyrie_memtable_flushes_total {}", c.memtable_flushes);
        let _ = writeln!(
            out,
            "valkyrie_compactions_completed_total {}",
            c.compactions_completed
        );
        let _ = writeln!(out, "valkyrie_block_cache_hits_total {}", c.cache_hits);
        let _ = writeln!(out, "valkyrie_block_cache_misses_total {}", c.cache_misses);
        let _ = writeln!(out, "valkyrie_quorum_commits_total {}", c.quorum_commits);
        let _ = writeln!(out, "valkyrie_lease_evictions_total {}", c.lease_evictions);
        let _ = writeln!(out, "valkyrie_ring_depth {}", self.ring_depth);
        let _ = writeln!(out, "valkyrie_ring_reset_epoch {}", self.ring_epoch);
        let _ = writeln!(out, "valkyrie_wal_append_p99_us {}", self.wal_append_p99_us);
        out
    }
}
