//! Read-only `/stats` diagnostics assembly for operator telemetry endpoints.

use std::fmt::Write as _;

use crate::lease::table::LeaseTable;
use crate::metrics::counters::EngineCounters;
use crate::metrics::ring::MetricRingBuffer;
use crate::metrics::snapshot::MetricsSnapshot;
use crate::sstable::manifest::VersionManifest;

/// Diagnostic status payload returned by `/stats`.
#[derive(Debug, Clone, PartialEq)]
pub struct DiagnosticsView {
    pub manifest_epoch: u64,
    pub total_sst_tables: usize,
    pub active_leases: usize,
    pub min_pinned_lsn: Option<u64>,
    pub cache_hits: u64,
    pub metrics: MetricsSnapshot,
}

/// Collects non-blocking telemetry for the `/stats` diagnostics handler.
pub fn collect_diagnostics(
    manifest: &VersionManifest,
    lease_table: &LeaseTable,
    counters: &EngineCounters,
    ring: &MetricRingBuffer,
) -> DiagnosticsView {
    let epoch = manifest.load_epoch_acquire();
    let snap = manifest.read_slot_for_epoch(epoch);
    let metrics = MetricsSnapshot::capture(counters, ring);
    DiagnosticsView {
        manifest_epoch: epoch,
        total_sst_tables: snap.levels.total_table_count(),
        active_leases: lease_table.active_pin_count(),
        min_pinned_lsn: lease_table.min_pinned_lsn(),
        cache_hits: counters.cache_hits(),
        metrics,
    }
}

/// Renders a plain-text `/stats` response body from a `DiagnosticsView`.
pub fn render_stats_response(view: &DiagnosticsView) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "# Valkyrie WAL /stats");
    let _ = writeln!(out, "manifest_epoch={}", view.manifest_epoch);
    let _ = writeln!(out, "total_sst_tables={}", view.total_sst_tables);
    let _ = writeln!(out, "active_leases={}", view.active_leases);
    let _ = writeln!(
        out,
        "min_pinned_lsn={}",
        view.min_pinned_lsn
            .map(|v| v.to_string())
            .unwrap_or_else(|| "none".to_string())
    );
    let _ = writeln!(
        out,
        "cache_hit_ratio={:.4}",
        view.metrics.counters.cache_hit_ratio()
    );
    out.push_str(&view.metrics.format_prometheus());
    out
}
