//! Flushes immutable sealed memtables into L0 SSTables and records WAL checkpoints.

use std::fmt;

use crate::memtable::table::MemTableManager;
use crate::metrics::counters::EngineCounters;
use crate::sstable::bloom::BloomFilter;
use crate::sstable::filter_policy::BloomFilterPolicy;
use crate::sstable::level_meta::SstMeta;
use crate::sstable::manifest::VersionManifest;
use crate::sstable::reader::{SstRecord, SstStore, SstTable};
use crate::wal::writer::{WalWriteError, WalWriter};

/// Receipt describing a completed sealed-memtable flush batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlushReceipt {
    pub flushed_tables: usize,
    pub checkpoint_lsn: u64,
    pub new_sst_ids: Vec<u64>,
    pub new_epoch: u64,
}

/// Errors encountered while flushing sealed memtables.
#[derive(Debug)]
pub enum FlushError {
    Wal(WalWriteError),
}

impl fmt::Display for FlushError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Wal(err) => write!(f, "flush WAL checkpoint error: {err}"),
        }
    }
}

impl std::error::Error for FlushError {}

impl From<WalWriteError> for FlushError {
    fn from(err: WalWriteError) -> Self {
        Self::Wal(err)
    }
}

/// Drains sealed memtables, materializes L0 SSTables, appends a WAL checkpoint marker,
/// and publishes a new manifest version epoch.
pub fn flush_sealed(
    memtables: &MemTableManager,
    wal_writer: &WalWriter,
    manifest: &VersionManifest,
    sst_store: &SstStore,
    filter_policy: &BloomFilterPolicy,
    counters: &EngineCounters,
) -> Result<FlushReceipt, FlushError> {
    let batch = memtables.take_sealed();
    if batch.is_empty() {
        return Ok(FlushReceipt {
            flushed_tables: 0,
            checkpoint_lsn: 0,
            new_sst_ids: Vec::new(),
            new_epoch: manifest.load_epoch_acquire(),
        });
    }

    let mut max_seq = 0u64;
    let mut new_metas = Vec::with_capacity(batch.len());
    let mut new_sst_ids = Vec::with_capacity(batch.len());

    for table in &batch {
        if table.is_empty() {
            continue;
        }
        max_seq = max_seq.max(table.max_seq());
        let mut records = Vec::with_capacity(table.len());
        let mut key_refs: Vec<&[u8]> = Vec::with_capacity(table.len());
        for (k, entry) in table.iter() {
            key_refs.push(k.as_slice());
            records.push(SstRecord {
                key: k.clone(),
                seq: entry.seq,
                value: entry.value.clone(),
            });
        }
        let min_key = records.first().map(|r| r.key.clone()).unwrap_or_default();
        let max_key = records.last().map(|r| r.key.clone()).unwrap_or_default();
        let sst_id = sst_store.allocate_id();
        let filter = BloomFilter::build(filter_policy, &key_refs);
        let meta = SstMeta {
            sst_id,
            level: 0,
            min_key,
            max_key,
            entry_count: records.len(),
            byte_size: table.approx_bytes(),
        };
        sst_store.insert(SstTable {
            meta: meta.clone(),
            filter,
            records,
        });
        new_sst_ids.push(sst_id);
        new_metas.push(meta);
    }

    let checkpoint_lsn = wal_writer.append_checkpoint_marker(max_seq)?;
    let mut levels = manifest.current_levels_copy();
    for meta in new_metas {
        levels.add_table(meta);
    }
    let new_epoch = manifest.publish_epoch(levels, checkpoint_lsn);
    counters.inc_memtable_flushes();

    Ok(FlushReceipt {
        flushed_tables: new_sst_ids.len(),
        checkpoint_lsn,
        new_sst_ids,
        new_epoch,
    })
}
