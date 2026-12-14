//! Atomic telemetry counters exported by the diagnostics endpoint.

use std::sync::atomic::{AtomicU64, Ordering};

/// Plain-value copy of all engine telemetry counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CounterSnapshot {
    pub wal_bytes_written: u64,
    pub wal_rotations: u64,
    pub memtable_flushes: u64,
    pub compactions_completed: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub quorum_commits: u64,
    pub lease_evictions: u64,
}

impl CounterSnapshot {
    /// Computes the block cache hit ratio in `[0.0, 1.0]`.
    pub fn cache_hit_ratio(&self) -> f64 {
        let total = self.cache_hits.saturating_add(self.cache_misses);
        if total == 0 {
            0.0
        } else {
            self.cache_hits as f64 / total as f64
        }
    }
}

/// Shared atomic telemetry counters updated across engine subsystems.
///
/// These counters are strictly observational telemetry for `/stats` reporting and
/// do not synchronize access to any external memory locations.
#[derive(Debug, Default)]
pub struct EngineCounters {
    wal_bytes_written: AtomicU64,
    wal_rotations: AtomicU64,
    memtable_flushes: AtomicU64,
    compactions_completed: AtomicU64,
    cache_hits: AtomicU64,
    cache_misses: AtomicU64,
    quorum_commits: AtomicU64,
    lease_evictions: AtomicU64,
}

impl EngineCounters {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_wal_bytes(&self, bytes: u64) {
        self.wal_bytes_written.fetch_add(bytes, Ordering::Relaxed);
    }

    pub fn inc_wal_rotations(&self) {
        self.wal_rotations.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_memtable_flushes(&self) {
        self.memtable_flushes.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_compactions_completed(&self) {
        self.compactions_completed.fetch_add(1, Ordering::Relaxed);
    }

    /// Increments the block cache hit counter.
    pub fn inc_cache_hit(&self) {
        self.cache_hits.fetch_add(1, Ordering::Relaxed);
    }

    /// Increments the block cache miss counter.
    pub fn inc_cache_miss(&self) {
        self.cache_misses.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_quorum_commits(&self) {
        self.quorum_commits.fetch_add(1, Ordering::Relaxed);
    }

    pub fn add_lease_evictions(&self, count: u64) {
        self.lease_evictions.fetch_add(count, Ordering::Relaxed);
    }

    /// Reads the current block cache hit count.
    pub fn cache_hits(&self) -> u64 {
        self.cache_hits.load(Ordering::Relaxed)
    }

    /// Captures a point-in-time snapshot of all telemetry counters.
    pub fn snapshot(&self) -> CounterSnapshot {
        CounterSnapshot {
            wal_bytes_written: self.wal_bytes_written.load(Ordering::Relaxed),
            wal_rotations: self.wal_rotations.load(Ordering::Relaxed),
            memtable_flushes: self.memtable_flushes.load(Ordering::Relaxed),
            compactions_completed: self.compactions_completed.load(Ordering::Relaxed),
            cache_hits: self.cache_hits(),
            cache_misses: self.cache_misses.load(Ordering::Relaxed),
            quorum_commits: self.quorum_commits.load(Ordering::Relaxed),
            lease_evictions: self.lease_evictions.load(Ordering::Relaxed),
        }
    }
}
