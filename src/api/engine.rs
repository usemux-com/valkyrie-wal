//! Top-level `StorageEngine` facade coordinating WAL, memtables, SSTables, leases, and compaction.

use std::fmt;
use std::sync::{Arc, Mutex};

use crate::api::diagnostics::{collect_diagnostics, DiagnosticsView};
use crate::api::reader::SnapshotReader;
use crate::compaction::scheduler::{CompactionScheduler, SchedulerError};
use crate::compaction::worker::{CompactionError, CompactionResult, CompactionWorker};
use crate::config::options::{ConfigError, EngineOptions};
use crate::lease::guard::LeaseGuard;
use crate::lease::table::{LeaseError, LeaseKind, LeaseTable};
use crate::memtable::flush::{flush_sealed, FlushError, FlushReceipt};
use crate::memtable::table::MemTableManager;
use crate::metrics::counters::EngineCounters;
use crate::metrics::ring::{MetricRingBuffer, SampleKind};
use crate::sstable::block_cache::BlockCache;
use crate::sstable::filter_policy::BloomFilterPolicy;
use crate::sstable::manifest::VersionManifest;
use crate::sstable::reader::SstStore;
use crate::wal::codec::FrameKind;
use crate::wal::gc::{GcSummary, WalGarbageCollector};
use crate::wal::writer::{WalWriteError, WalWriter};

/// Unified error type returned by `StorageEngine` operations.
#[derive(Debug)]
pub enum EngineError {
    Config(ConfigError),
    Wal(WalWriteError),
    Flush(FlushError),
    Lease(LeaseError),
    Scheduler(SchedulerError),
    Compaction(CompactionError),
}

impl fmt::Display for EngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(err) => write!(f, "engine config error: {err}"),
            Self::Wal(err) => write!(f, "engine WAL error: {err}"),
            Self::Flush(err) => write!(f, "engine flush error: {err}"),
            Self::Lease(err) => write!(f, "engine lease error: {err}"),
            Self::Scheduler(err) => write!(f, "engine scheduler error: {err}"),
            Self::Compaction(err) => write!(f, "engine compaction error: {err}"),
        }
    }
}

impl std::error::Error for EngineError {}

impl From<ConfigError> for EngineError {
    fn from(err: ConfigError) -> Self {
        Self::Config(err)
    }
}

impl From<WalWriteError> for EngineError {
    fn from(err: WalWriteError) -> Self {
        Self::Wal(err)
    }
}

impl From<FlushError> for EngineError {
    fn from(err: FlushError) -> Self {
        Self::Flush(err)
    }
}

impl From<LeaseError> for EngineError {
    fn from(err: LeaseError) -> Self {
        Self::Lease(err)
    }
}

impl From<SchedulerError> for EngineError {
    fn from(err: SchedulerError) -> Self {
        Self::Scheduler(err)
    }
}

impl From<CompactionError> for EngineError {
    fn from(err: CompactionError) -> Self {
        Self::Compaction(err)
    }
}

/// Embedded LSM/WAL storage engine combining write logging, memtable flushing,
/// lease-pinned snapshots, and background compaction.
pub struct StorageEngine {
    options: EngineOptions,
    wal_writer: Arc<WalWriter>,
    memtables: Arc<MemTableManager>,
    manifest: Arc<VersionManifest>,
    lease_table: Arc<LeaseTable>,
    block_cache: Arc<BlockCache>,
    sst_store: Arc<SstStore>,
    filter_policy: BloomFilterPolicy,
    counters: Arc<EngineCounters>,
    telemetry_ring: Mutex<MetricRingBuffer>,
    scheduler: CompactionScheduler,
    worker: CompactionWorker,
    gc: WalGarbageCollector,
}

impl StorageEngine {
    /// Validates `options` and initializes a fresh `StorageEngine`.
    pub fn open(options: EngineOptions) -> Result<Self, EngineError> {
        options.validate()?;
        let counters = Arc::new(EngineCounters::new());
        let wal_writer = Arc::new(WalWriter::new(
            options.wal_segment_capacity,
            Arc::clone(&counters),
        ));
        let memtables = Arc::new(MemTableManager::new(options.memtable_max_bytes));
        let manifest = Arc::new(VersionManifest::new());
        let lease_table = Arc::new(LeaseTable::new());
        let block_cache = Arc::new(BlockCache::new(
            options.block_cache_capacity,
            Arc::clone(&counters),
        ));
        let sst_store = Arc::new(SstStore::new());
        let filter_policy = BloomFilterPolicy::new(options.bloom_bits_per_key);
        let telemetry_ring = Mutex::new(MetricRingBuffer::new(options.telemetry_ring_capacity));

        let scheduler = CompactionScheduler::new(
            Arc::clone(&wal_writer),
            Arc::clone(&lease_table),
            Arc::clone(&manifest),
        );
        let worker = CompactionWorker::new(
            Arc::clone(&lease_table),
            Arc::clone(&manifest),
            Arc::clone(&sst_store),
            Arc::clone(&block_cache),
            filter_policy,
            Arc::clone(&counters),
        );
        let gc = WalGarbageCollector::new(Arc::clone(&wal_writer), Arc::clone(&lease_table));

        Ok(Self {
            options,
            wal_writer,
            memtables,
            manifest,
            lease_table,
            block_cache,
            sst_store,
            filter_policy,
            counters,
            telemetry_ring,
            scheduler,
            worker,
            gc,
        })
    }

    /// Writes a key-value pair to the WAL and active memtable.
    pub fn put(&self, key: &[u8], value: &[u8], now_ms: u64) -> Result<u64, EngineError> {
        let mut payload = Vec::with_capacity(4 + key.len() + value.len());
        payload.extend_from_slice(&(key.len() as u32).to_le_bytes());
        payload.extend_from_slice(key);
        payload.extend_from_slice(value);

        let lsn = self.wal_writer.append_record(FrameKind::Put, &payload)?;
        let _sealed = self.memtables.put(key.to_vec(), value.to_vec(), lsn);
        if let Ok(mut ring) = self.telemetry_ring.lock() {
            ring.push(now_ms, SampleKind::WalAppend, 45, payload.len() as u32);
        }
        Ok(lsn)
    }

    /// Appends a deletion tombstone for `key` to the WAL and active memtable.
    pub fn delete(&self, key: &[u8], now_ms: u64) -> Result<u64, EngineError> {
        let lsn = self.wal_writer.append_record(FrameKind::Delete, key)?;
        self.memtables.delete(key.to_vec(), lsn);
        if let Ok(mut ring) = self.telemetry_ring.lock() {
            ring.push(now_ms, SampleKind::WalAppend, 30, key.len() as u32);
        }
        Ok(lsn)
    }

    /// Reads the latest visible value for `key` from memtables or published SSTables.
    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        if let Some(entry) = self.memtables.get(key) {
            return entry.value;
        }
        self.snapshot_reader().get(key)
    }

    /// Acquires an RAII snapshot lease pinning the current flushed LSN.
    pub fn acquire_snapshot_lease(&self, now_ms: u64) -> Result<LeaseGuard, EngineError> {
        let pinned_lsn = self.manifest.last_flushed_lsn();
        Ok(LeaseGuard::acquire(
            Arc::clone(&self.lease_table),
            LeaseKind::SnapshotRead,
            pinned_lsn,
            now_ms,
            self.options.default_lease_ttl_ms,
        )?)
    }

    /// Evicts expired leases and returns how many were removed.
    pub fn evict_expired_leases(&self, now_ms: u64) -> Result<usize, EngineError> {
        let evicted = self.lease_table.evict_expired(now_ms)?;
        let count = evicted.len();
        self.counters.add_lease_evictions(count as u64);
        Ok(count)
    }

    /// Seals the active memtable (if non-empty) and flushes all sealed tables to L0 SSTables.
    pub fn flush(&self) -> Result<FlushReceipt, EngineError> {
        let _ = self.memtables.seal_active();
        Ok(flush_sealed(
            &self.memtables,
            &self.wal_writer,
            &self.manifest,
            &self.sst_store,
            &self.filter_policy,
            &self.counters,
        )?)
    }

    /// Atomically evicts expired snapshot leases and flushes sealed memtables before new
    /// leases can observe the pre-flush epoch.
    pub fn evict_expired_and_flush(&self, now_ms: u64) -> Result<FlushReceipt, EngineError> {
        let mut leases = self.lease_table.lock_inner()?;
        let evicted = leases.evict_expired_locked(now_ms);
        self.counters.add_lease_evictions(evicted.len() as u64);
        let _ = self.memtables.seal_active();
        let receipt = flush_sealed(
            &self.memtables,
            &self.wal_writer,
            &self.manifest,
            &self.sst_store,
            &self.filter_policy,
            &self.counters,
        )?;
        Ok(receipt)
    }

    /// Runs one scheduled compaction pass from `source_level` if eligible tables exist.
    pub fn compact_level(
        &self,
        source_level: usize,
        now_ms: u64,
    ) -> Result<Option<CompactionResult>, EngineError> {
        let Some(job) = self.scheduler.schedule_compaction(source_level, None, now_ms)? else {
            return Ok(None);
        };
        Ok(Some(self.worker.run_compaction_job(&job, now_ms)?))
    }

    /// Reclaims obsolete sealed WAL segments respecting active lease pins.
    pub fn run_wal_gc(&self) -> Result<GcSummary, EngineError> {
        let flushed_lsn = self.manifest.last_flushed_lsn();
        Ok(self.gc.collect_obsolete_segments(flushed_lsn)?)
    }

    /// Returns a lock-free `SnapshotReader` backed by the engine's manifest and block cache.
    pub fn snapshot_reader(&self) -> SnapshotReader {
        SnapshotReader::new(
            Arc::clone(&self.manifest),
            Arc::clone(&self.sst_store),
            Arc::clone(&self.block_cache),
        )
    }

    /// Captures a read-only diagnostics view for `/stats`.
    pub fn diagnostics(&self) -> DiagnosticsView {
        let ring = self.telemetry_ring.lock().expect("telemetry ring lock");
        collect_diagnostics(&self.manifest, &self.lease_table, &self.counters, &ring)
    }

    pub fn wal_writer(&self) -> &Arc<WalWriter> {
        &self.wal_writer
    }

    pub fn lease_table(&self) -> &Arc<LeaseTable> {
        &self.lease_table
    }

    pub fn manifest(&self) -> &Arc<VersionManifest> {
        &self.manifest
    }

    pub fn counters(&self) -> &Arc<EngineCounters> {
        &self.counters
    }
}
