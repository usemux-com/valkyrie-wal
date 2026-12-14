//! Fixed-capacity telemetry ring buffer, latency histogram, and diagnostics formatters.
//!
//! Tracks recent storage operations (WAL appends, memtable flushes, compaction merges,
//! block cache reads, quorum commits, and lease renewals) in a bounded ring indexed by
//! monotonically increasing logical sequence numbers. Calling `reset()` clears the ring,
//! resets `head` and `tail` back to zero, and increments `reset_epoch` so consumers with
//! stale `RingCursor` positions can resynchronize safely.

use std::collections::BTreeMap;
use std::fmt::{self, Write as _};

use crate::config::constants::DEFAULT_RING_CAPACITY;

/// Default microsecond upper bounds for storage latency histograms.
pub const HISTOGRAM_BUCKET_BOUNDS_US: [u64; 12] = [
    10, 25, 50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000, 25_000, 100_000,
];

/// Category of storage engine operation recorded in the telemetry ring.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SampleKind {
    WalAppend,
    MemtableFlush,
    CompactionMerge,
    BlockCacheRead,
    QuorumCommit,
    LeaseRenew,
}

impl SampleKind {
    /// Returns the stable snake_case metric label for this operation kind.
    pub fn as_label(self) -> &'static str {
        match self {
            Self::WalAppend => "wal_append",
            Self::MemtableFlush => "memtable_flush",
            Self::CompactionMerge => "compaction_merge",
            Self::BlockCacheRead => "block_cache_read",
            Self::QuorumCommit => "quorum_commit",
            Self::LeaseRenew => "lease_renew",
        }
    }

    /// Returns all defined operation kinds in canonical display order.
    pub fn all() -> [Self; 6] {
        [
            Self::WalAppend,
            Self::MemtableFlush,
            Self::CompactionMerge,
            Self::BlockCacheRead,
            Self::QuorumCommit,
            Self::LeaseRenew,
        ]
    }
}

impl fmt::Display for SampleKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_label())
    }
}

/// Single telemetry event stored inside `MetricRingBuffer`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RingSample {
    pub seq: u64,
    pub timestamp_ms: u64,
    pub kind: SampleKind,
    pub latency_us: u64,
    pub bytes: u32,
}

impl RingSample {
    /// Computes throughput in bytes per millisecond for this sample (0 if latency is 0).
    pub fn throughput_bytes_per_ms(&self) -> f64 {
        if self.latency_us == 0 {
            return 0.0;
        }
        f64::from(self.bytes) * 1_000.0 / (self.latency_us as f64)
    }
}

/// Consumer bookmark tracking read progress across a `MetricRingBuffer`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RingCursor {
    pub position: u64,
    pub epoch: u64,
}

impl RingCursor {
    pub fn new(position: u64, epoch: u64) -> Self {
        Self { position, epoch }
    }
}

/// Single cumulative or discrete latency bucket in `TelemetryHistogram`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LatencyBucket {
    pub upper_bound_us: u64,
    pub count: u64,
}

/// Computed latency percentiles over a set of telemetry samples.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct PercentileSummary {
    pub count: u64,
    pub min_us: u64,
    pub p50_us: u64,
    pub p90_us: u64,
    pub p99_us: u64,
    pub max_us: u64,
    pub mean_us: f64,
}

/// Fixed-bucket latency histogram with overflow bucket and summary statistics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TelemetryHistogram {
    buckets: Vec<LatencyBucket>,
    overflow_count: u64,
    total_count: u64,
    sum_us: u128,
    min_us: u64,
    max_us: u64,
}

impl Default for TelemetryHistogram {
    fn default() -> Self {
        Self::new()
    }
}

impl TelemetryHistogram {
    /// Constructs an empty histogram using `HISTOGRAM_BUCKET_BOUNDS_US`.
    pub fn new() -> Self {
        Self::with_bounds(&HISTOGRAM_BUCKET_BOUNDS_US)
    }

    /// Constructs an empty histogram with custom sorted microsecond upper bounds.
    pub fn with_bounds(bounds: &[u64]) -> Self {
        let mut sorted = bounds.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        let buckets = sorted
            .into_iter()
            .map(|upper_bound_us| LatencyBucket {
                upper_bound_us,
                count: 0,
            })
            .collect();
        Self {
            buckets,
            overflow_count: 0,
            total_count: 0,
            sum_us: 0,
            min_us: u64::MAX,
            max_us: 0,
        }
    }

    /// Records a single latency observation in microseconds.
    pub fn record(&mut self, latency_us: u64) {
        self.total_count = self.total_count.saturating_add(1);
        self.sum_us = self.sum_us.saturating_add(u128::from(latency_us));
        if latency_us < self.min_us {
            self.min_us = latency_us;
        }
        if latency_us > self.max_us {
            self.max_us = latency_us;
        }
        for bucket in &mut self.buckets {
            if latency_us <= bucket.upper_bound_us {
                bucket.count = bucket.count.saturating_add(1);
                return;
            }
        }
        self.overflow_count = self.overflow_count.saturating_add(1);
    }

    /// Merges another histogram with identical bucket bounds into `self`.
    pub fn merge(&mut self, other: &Self) -> bool {
        if self.buckets.len() != other.buckets.len() {
            return false;
        }
        for (a, b) in self.buckets.iter().zip(other.buckets.iter()) {
            if a.upper_bound_us != b.upper_bound_us {
                return false;
            }
        }
        for (a, b) in self.buckets.iter_mut().zip(other.buckets.iter()) {
            a.count = a.count.saturating_add(b.count);
        }
        self.overflow_count = self.overflow_count.saturating_add(other.overflow_count);
        self.total_count = self.total_count.saturating_add(other.total_count);
        self.sum_us = self.sum_us.saturating_add(other.sum_us);
        if other.total_count > 0 {
            self.min_us = self.min_us.min(other.min_us);
            self.max_us = self.max_us.max(other.max_us);
        }
        true
    }

    pub fn total_count(&self) -> u64 {
        self.total_count
    }

    pub fn overflow_count(&self) -> u64 {
        self.overflow_count
    }

    pub fn buckets(&self) -> &[LatencyBucket] {
        &self.buckets
    }

    pub fn mean_us(&self) -> f64 {
        if self.total_count == 0 {
            0.0
        } else {
            (self.sum_us as f64) / (self.total_count as f64)
        }
    }

    /// Estimates the bucket upper bound covering quantile `q` in `[0.0, 1.0]`.
    pub fn quantile_upper_bound_us(&self, q: f64) -> u64 {
        if self.total_count == 0 {
            return 0;
        }
        let clamped = q.clamp(0.0, 1.0);
        let target = ((self.total_count as f64) * clamped).ceil().max(1.0) as u64;
        let mut cumulative = 0u64;
        for bucket in &self.buckets {
            cumulative = cumulative.saturating_add(bucket.count);
            if cumulative >= target {
                return bucket.upper_bound_us;
            }
        }
        self.max_us
    }

    /// Computes a full percentile summary from the histogram buckets.
    pub fn summary(&self) -> PercentileSummary {
        if self.total_count == 0 {
            return PercentileSummary::default();
        }
        PercentileSummary {
            count: self.total_count,
            min_us: self.min_us,
            p50_us: self.quantile_upper_bound_us(0.50),
            p90_us: self.quantile_upper_bound_us(0.90),
            p99_us: self.quantile_upper_bound_us(0.99),
            max_us: self.max_us,
            mean_us: self.mean_us(),
        }
    }

    /// Renders an ASCII bar table representing bucket distribution.
    pub fn render_ascii_table(&self, bar_width: usize) -> String {
        let width = bar_width.clamp(8, 64);
        let max_bucket = self
            .buckets
            .iter()
            .map(|b| b.count)
            .chain(std::iter::once(self.overflow_count))
            .max()
            .unwrap_or(1)
            .max(1);

        let mut out = String::new();
        for bucket in &self.buckets {
            let filled = ((bucket.count as f64 / max_bucket as f64) * width as f64).round() as usize;
            let bar: String = "#".repeat(filled.min(width));
            let _ = writeln!(
                out,
                "<= {:>7}us | {:>6} | {}",
                bucket.upper_bound_us, bucket.count, bar
            );
        }
        let overflow_filled =
            ((self.overflow_count as f64 / max_bucket as f64) * width as f64).round() as usize;
        let overflow_bar: String = "#".repeat(overflow_filled.min(width));
        let _ = writeln!(
            out,
            " > {:>7}us | {:>6} | {}",
            self.buckets.last().map(|b| b.upper_bound_us).unwrap_or(0),
            self.overflow_count,
            overflow_bar
        );
        out
    }
}

/// Aggregated statistics for a sliding time window within `MetricRingBuffer`.
#[derive(Debug, Clone, PartialEq)]
pub struct WindowSummary {
    pub sample_count: usize,
    pub total_bytes: u64,
    pub min_timestamp_ms: u64,
    pub max_timestamp_ms: u64,
    pub percentiles: PercentileSummary,
    pub counts_by_kind: BTreeMap<SampleKind, usize>,
}

/// Formatting preferences for human-readable telemetry ring reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RingFormattingOptions {
    pub include_per_kind_breakdown: bool,
    pub include_histogram: bool,
    pub histogram_bar_width: usize,
    pub max_recent_rows: usize,
}

impl Default for RingFormattingOptions {
    fn default() -> Self {
        Self {
            include_per_kind_breakdown: true,
            include_histogram: true,
            histogram_bar_width: 24,
            max_recent_rows: 10,
        }
    }
}

/// Computes exact percentiles directly over an unsorted slice of microsecond latencies.
pub fn exact_percentiles(latencies: &[u64]) -> PercentileSummary {
    if latencies.is_empty() {
        return PercentileSummary::default();
    }
    let mut sorted = latencies.to_vec();
    sorted.sort_unstable();
    let count = sorted.len() as u64;
    let sum: u128 = sorted.iter().map(|&v| u128::from(v)).sum();
    let pick = |q: f64| -> u64 {
        let rank = ((sorted.len() as f64) * q).ceil() as usize;
        let idx = rank.saturating_sub(1).min(sorted.len() - 1);
        sorted[idx]
    };
    PercentileSummary {
        count,
        min_us: sorted[0],
        p50_us: pick(0.50),
        p90_us: pick(0.90),
        p99_us: pick(0.99),
        max_us: *sorted.last().unwrap_or(&0),
        mean_us: (sum as f64) / (count as f64),
    }
}

/// Bounded overwrite-oldest ring buffer of recent storage telemetry samples.
#[derive(Debug, Clone)]
pub struct MetricRingBuffer {
    slots: Vec<Option<RingSample>>,
    capacity: usize,
    head: u64,
    tail: u64,
    reset_epoch: u64,
    dropped_overwrites: u64,
}

impl Default for MetricRingBuffer {
    fn default() -> Self {
        Self::new(DEFAULT_RING_CAPACITY)
    }
}

impl MetricRingBuffer {
    /// Creates a new telemetry ring holding up to `capacity` samples (clamped to >= 1).
    pub fn new(capacity: usize) -> Self {
        let cap = capacity.max(1);
        Self {
            slots: vec![None; cap],
            capacity: cap,
            head: 0,
            tail: 0,
            reset_epoch: 0,
            dropped_overwrites: 0,
        }
    }

    /// Appends a sample to the ring, overwriting the oldest sample if full.
    /// Returns the logical sequence number assigned to the new sample.
    pub fn push(
        &mut self,
        timestamp_ms: u64,
        kind: SampleKind,
        latency_us: u64,
        bytes: u32,
    ) -> u64 {
        let seq = self.head;
        let slot_idx = (seq as usize) % self.capacity;
        self.slots[slot_idx] = Some(RingSample {
            seq,
            timestamp_ms,
            kind,
            latency_us,
            bytes,
        });
        self.head = self.head.saturating_add(1);
        let max_span = self.capacity as u64;
        if self.head.saturating_sub(self.tail) > max_span {
            self.tail = self.head - max_span;
            self.dropped_overwrites = self.dropped_overwrites.saturating_add(1);
        }
        seq
    }

    /// Resets all stored samples, rewinds `head` and `tail` to 0, and advances `reset_epoch`.
    pub fn reset(&mut self) {
        for slot in &mut self.slots {
            *slot = None;
        }
        self.head = 0;
        self.tail = 0;
        self.reset_epoch = self.reset_epoch.saturating_add(1);
    }

    /// Returns the number of live samples currently stored in the ring.
    pub fn len(&self) -> usize {
        self.head.saturating_sub(self.tail) as usize
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn head(&self) -> u64 {
        self.head
    }

    pub fn tail(&self) -> u64 {
        self.tail
    }

    pub fn reset_epoch(&self) -> u64 {
        self.reset_epoch
    }

    pub fn dropped_overwrites(&self) -> u64 {
        self.dropped_overwrites
    }

    /// Returns a cursor positioned at the current head (zero unread samples).
    pub fn cursor_at_head(&self) -> RingCursor {
        RingCursor {
            position: self.head,
            epoch: self.reset_epoch,
        }
    }

    /// Returns a cursor positioned at the oldest retained sample.
    pub fn cursor_at_tail(&self) -> RingCursor {
        RingCursor {
            position: self.tail,
            epoch: self.reset_epoch,
        }
    }

    /// Collects all currently retained samples in ascending sequence order.
    pub fn all_samples(&self) -> Vec<RingSample> {
        let mut out = Vec::with_capacity(self.len());
        for seq in self.tail..self.head {
            let idx = (seq as usize) % self.capacity;
            if let Some(sample) = self.slots[idx] {
                out.push(sample);
            }
        }
        out
    }

    /// Reads up to `max_items` unread samples starting at `cursor`, advancing `cursor`.
    /// Resynchronizes the cursor if the ring was reset or overwrote the cursor position.
    pub fn read_from(&self, cursor: &mut RingCursor, max_items: usize) -> Vec<RingSample> {
        if cursor.epoch != self.reset_epoch || cursor.position > self.head {
            cursor.epoch = self.reset_epoch;
            cursor.position = self.tail;
        } else if cursor.position < self.tail {
            cursor.position = self.tail;
        }

        let mut out = Vec::new();
        let limit = max_items.min(self.capacity);
        while cursor.position < self.head && out.len() < limit {
            let idx = (cursor.position as usize) % self.capacity;
            if let Some(sample) = self.slots[idx] {
                out.push(sample);
            }
            cursor.position = cursor.position.saturating_add(1);
        }
        out
    }

    /// Returns all retained samples matching `kind` in ascending sequence order.
    pub fn filter_by_kind(&self, kind: SampleKind) -> Vec<RingSample> {
        self.all_samples()
            .into_iter()
            .filter(|sample| sample.kind == kind)
            .collect()
    }

    /// Builds a latency histogram across all retained samples (or filtered to `kind`).
    pub fn histogram_for(&self, kind: Option<SampleKind>) -> TelemetryHistogram {
        let mut hist = TelemetryHistogram::new();
        for seq in self.tail..self.head {
            let idx = (seq as usize) % self.capacity;
            if let Some(sample) = self.slots[idx] {
                if kind.is_none_or(|wanted| sample.kind == wanted) {
                    hist.record(sample.latency_us);
                }
            }
        }
        hist
    }

    /// Summarizes all samples with `timestamp_ms >= min_timestamp_ms`.
    pub fn window_summary(&self, min_timestamp_ms: u64) -> WindowSummary {
        let mut latencies = Vec::new();
        let mut total_bytes = 0u64;
        let mut min_ts = u64::MAX;
        let mut max_ts = 0u64;
        let mut counts_by_kind: BTreeMap<SampleKind, usize> = BTreeMap::new();

        for seq in self.tail..self.head {
            let idx = (seq as usize) % self.capacity;
            if let Some(sample) = self.slots[idx] {
                if sample.timestamp_ms < min_timestamp_ms {
                    continue;
                }
                latencies.push(sample.latency_us);
                total_bytes = total_bytes.saturating_add(u64::from(sample.bytes));
                min_ts = min_ts.min(sample.timestamp_ms);
                max_ts = max_ts.max(sample.timestamp_ms);
                *counts_by_kind.entry(sample.kind).or_insert(0) += 1;
            }
        }

        let percentiles = exact_percentiles(&latencies);
        WindowSummary {
            sample_count: latencies.len(),
            total_bytes,
            min_timestamp_ms: if latencies.is_empty() { 0 } else { min_ts },
            max_timestamp_ms: max_ts,
            percentiles,
            counts_by_kind,
        }
    }

    /// Computes rolling mean latency in microseconds across the most recent `window_len` samples.
    pub fn rolling_mean_latency_us(&self, window_len: usize) -> f64 {
        let available = self.len();
        if available == 0 || window_len == 0 {
            return 0.0;
        }
        let count = available.min(window_len);
        let start = self.head - (count as u64);
        let mut sum: u128 = 0;
        for seq in start..self.head {
            let idx = (seq as usize) % self.capacity;
            if let Some(sample) = self.slots[idx] {
                sum = sum.saturating_add(u128::from(sample.latency_us));
            }
        }
        (sum as f64) / (count as f64)
    }

    /// Formats a multi-section diagnostic report for operator inspection.
    pub fn format_report(&self, opts: &RingFormattingOptions) -> String {
        let mut out = String::new();
        let _ = writeln!(
            out,
            "telemetry_ring capacity={} depth={} head={} tail={} epoch={} overwrites={}",
            self.capacity, self.len(), self.head, self.tail, self.reset_epoch, self.dropped_overwrites
        );

        let overall = self.histogram_for(None);
        let s = overall.summary();
        let _ = writeln!(
            out,
            "latency_us count={} min={} p50={} p90={} p99={} max={} mean={:.1}",
            s.count, s.min_us, s.p50_us, s.p90_us, s.p99_us, s.max_us, s.mean_us
        );

        if opts.include_per_kind_breakdown {
            for kind in SampleKind::all() {
                let kind_hist = self.histogram_for(Some(kind));
                if kind_hist.total_count() == 0 {
                    continue;
                }
                let ks = kind_hist.summary();
                let _ = writeln!(
                    out,
                    "  kind={} count={} p50={}us p99={}us max={}us",
                    kind.as_label(), ks.count, ks.p50_us, ks.p99_us, ks.max_us
                );
            }
        }

        if opts.include_histogram && overall.total_count() > 0 {
            out.push_str(&overall.render_ascii_table(opts.histogram_bar_width));
        }

        if opts.max_recent_rows > 0 && !self.is_empty() {
            let all = self.all_samples();
            let start = all.len().saturating_sub(opts.max_recent_rows);
            for sample in &all[start..] {
                let _ = writeln!(
                    out,
                    "  seq={} ts={} kind={} latency={}us bytes={}",
                    sample.seq, sample.timestamp_ms, sample.kind.as_label(), sample.latency_us, sample.bytes
                );
            }
        }

        out
    }

    /// Computes how many unread samples are pending for `cursor`, bounded by ring capacity.
    ///
    /// When the ring has been reset or `cursor` points ahead of `head`, returns the full
    /// live depth of the ring so the consumer resynchronizes cleanly.
    pub fn pending_since(&self, cursor: &RingCursor) -> u64 {
        if cursor.epoch != self.reset_epoch || cursor.position > self.head {
            return self.head.saturating_sub(self.tail);
        }
        let unread = self.head.saturating_sub(cursor.position);
        unread.min(self.capacity as u64)
    }

    /// Returns the consumer's lag as a fraction of total ring capacity in `[0.0, 1.0]`.
    pub fn consumer_lag_ratio(&self, cursor: &RingCursor) -> f64 {
        let pending = self.pending_since(cursor);
        (pending as f64) / (self.capacity as f64)
    }

    /// Returns `true` if the consumer is at or above `threshold_ratio` of ring capacity.
    pub fn is_consumer_backpressured(&self, cursor: &RingCursor, threshold_ratio: f64) -> bool {
        self.consumer_lag_ratio(cursor) >= threshold_ratio.clamp(0.0, 1.0)
    }
}
