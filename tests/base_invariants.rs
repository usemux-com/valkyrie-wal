//! Core invariants verified on `main` for the `valkyrie-wal` storage engine.

use std::collections::BTreeMap;
use std::sync::Arc;

use valkyrie_wal::api::diagnostics::render_stats_response;
use valkyrie_wal::compaction::merge::{merge_sorted_runs, EntryKind, MergeEntry};
use valkyrie_wal::compaction::scheduler::CompactionJob;
use valkyrie_wal::compaction::worker::{CompactionError, CompactionWorker};
use valkyrie_wal::config::constants::WAL_BLOCK_ALIGN;
use valkyrie_wal::config::options::EngineOptions;
use valkyrie_wal::lease::table::LeaseTable;
use valkyrie_wal::metrics::counters::EngineCounters;
use valkyrie_wal::metrics::ring::{MetricRingBuffer, RingFormattingOptions, SampleKind};
use valkyrie_wal::replication::log_shipper::LogShipper;
use valkyrie_wal::replication::quorum::QuorumTracker;
use valkyrie_wal::replication::topology::{ClusterTopology, ReplicaNode, ReplicaRole};
use valkyrie_wal::sstable::block_cache::BlockCache;
use valkyrie_wal::sstable::bloom::BloomFilter;
use valkyrie_wal::sstable::filter_policy::BloomFilterPolicy;
use valkyrie_wal::sstable::level_meta::{LevelDirectory, SstMeta};
use valkyrie_wal::sstable::manifest::VersionManifest;
use valkyrie_wal::sstable::reader::SstStore;
use valkyrie_wal::wal::align::{align_up, is_aligned, padding_for};
use valkyrie_wal::wal::codec::{encode_frame, FrameKind};
use valkyrie_wal::wal::gc::WalGarbageCollector;
use valkyrie_wal::wal::manifest::WalManifest;
use valkyrie_wal::wal::recovery::{replay_segments, RecoveryError};
use valkyrie_wal::wal::writer::WalWriter;
use valkyrie_wal::StorageEngine;

#[test]
fn wal_align_and_codec_roundtrip() {
    assert_eq!(align_up(0, WAL_BLOCK_ALIGN).unwrap(), 0);
    assert_eq!(align_up(1, WAL_BLOCK_ALIGN).unwrap(), WAL_BLOCK_ALIGN);
    assert_eq!(align_up(4096, WAL_BLOCK_ALIGN).unwrap(), 4096);
    assert_eq!(align_up(4097, WAL_BLOCK_ALIGN).unwrap(), 8192);
    assert!(is_aligned(8192, WAL_BLOCK_ALIGN));
    assert_eq!(padding_for(4097, WAL_BLOCK_ALIGN).unwrap(), 4095);

    let counters = Arc::new(EngineCounters::new());
    let writer = WalWriter::new(WAL_BLOCK_ALIGN * 2, counters);
    let lsn1 = writer.append_record(FrameKind::Put, b"alpha=1").unwrap();
    let lsn2 = writer.append_record(FrameKind::Put, b"beta=2").unwrap();
    assert_eq!(lsn1, 1);
    assert_eq!(lsn2, 2);

    let manifest = writer.manifest_snapshot().unwrap();
    let bytes = writer.export_segment_bytes().unwrap();
    let report = replay_segments(&manifest, &bytes).unwrap();
    assert_eq!(report.records.len(), 2);
    assert_eq!(report.last_lsn, 2);
    assert_eq!(report.truncated_tail_segment, None);
}

#[test]
fn wal_recovery_rejects_corrupt_sealed_segment_but_tolerates_active_tail() {
    let f1 = encode_frame(1, FrameKind::Put, b"committed-seg-1").unwrap();
    let f2 = encode_frame(2, FrameKind::Put, b"committed-seg-2").unwrap();

    let mut manifest = WalManifest::new();
    manifest.register_active(1, 1);
    manifest.record_append(1, 1, f1.len(), WAL_BLOCK_ALIGN);
    manifest.seal_segment(1);
    manifest.register_active(2, 2);
    manifest.record_append(2, 2, f2.len(), WAL_BLOCK_ALIGN);

    // Corrupt a payload byte inside the sealed segment 1.
    let mut corrupt_seg1 = f1.clone();
    let last_idx = corrupt_seg1.len() - 1;
    corrupt_seg1[last_idx] ^= 0xFF;

    let mut bytes_corrupt_sealed = BTreeMap::new();
    bytes_corrupt_sealed.insert(1, corrupt_seg1);
    bytes_corrupt_sealed.insert(2, f2.clone());

    let err = replay_segments(&manifest, &bytes_corrupt_sealed).unwrap_err();
    assert!(matches!(
        err,
        RecoveryError::CorruptSealedSegment { segment_id: 1, .. }
    ));

    // Corrupt a trailing frame appended to the active tail segment 2 -> cleanly truncated.
    let mut torn_seg2 = f2;
    torn_seg2.extend_from_slice(&encode_frame(3, FrameKind::Put, b"torn-tail").unwrap()[..28]);
    let mut bytes_torn_active = BTreeMap::new();
    bytes_torn_active.insert(1, f1);
    bytes_torn_active.insert(2, torn_seg2);

    let report = replay_segments(&manifest, &bytes_torn_active).unwrap();
    assert_eq!(report.records.len(), 2);
    assert_eq!(report.last_lsn, 2);
    assert!(matches!(report.truncated_tail_segment, Some((2, _))));
}

#[test]
fn compaction_retains_tombstone_when_l3_overlaps_and_drops_otherwise() {
    let mut dir = LevelDirectory::new();
    dir.add_table(SstMeta {
        sst_id: 30,
        level: 3,
        min_key: b"key-a".to_vec(),
        max_key: b"key-m".to_vec(),
        entry_count: 10,
        byte_size: 1024,
    });

    let run = vec![
        MergeEntry {
            key: b"key-f".to_vec(),
            seq: 20,
            kind: EntryKind::Tombstone,
        },
        MergeEntry {
            key: b"key-z".to_vec(),
            seq: 21,
            kind: EntryKind::Tombstone,
        },
    ];

    let merged = merge_sorted_runs(&[run], 2, &dir, None);
    assert_eq!(merged.retained_tombstones, 1);
    assert_eq!(merged.dropped_tombstones, 1);
    assert_eq!(merged.entries.len(), 1);
    assert_eq!(merged.entries[0].key, b"key-f");
}

#[test]
fn engine_put_flush_compact_and_snapshot_read_work_end_to_end() {
    let engine = StorageEngine::open(EngineOptions::default()).unwrap();
    engine.put(b"user:100", b"active", 1_000).unwrap();
    engine.put(b"user:200", b"pending", 1_001).unwrap();
    let receipt = engine.flush().unwrap();
    assert_eq!(receipt.flushed_tables, 1);
    assert!(receipt.new_epoch >= 1);

    let reader = engine.snapshot_reader();
    assert_eq!(reader.get(b"user:100").as_deref(), Some(b"active".as_slice()));
    assert_eq!(reader.get(b"user:999"), None);

    let compacted = engine.compact_level(0, 1_100).unwrap().unwrap();
    assert!(compacted.output_sst_id.is_some());
    assert_eq!(engine.get(b"user:200").as_deref(), Some(b"pending".as_slice()));

    let stats_text = render_stats_response(&engine.diagnostics());
    assert!(stats_text.contains("valkyrie_memtable_flushes_total 1"));
    assert!(stats_text.contains("valkyrie_compactions_completed_total 1"));
}

#[test]
fn bloom_filter_and_block_cache_counters_behave_consistently() {
    let policy = BloomFilterPolicy::new(10);
    let keys: [&[u8]; 3] = [b"chunk-01", b"chunk-02", b"chunk-03"];
    let filter = BloomFilter::build(&policy, &keys);
    assert!(filter.byte_len() >= 8);
    for key in keys {
        assert!(filter.may_contain(key));
    }

    let counters = Arc::new(EngineCounters::new());
    let cache = BlockCache::new(4, Arc::clone(&counters));
    let key = valkyrie_wal::sstable::block_cache::BlockKey {
        sst_id: 7,
        block_index: 0,
    };
    assert!(cache.get(key).is_none());
    cache.insert(key, b"block-payload".to_vec());
    assert_eq!(cache.get(key).as_deref(), Some(b"block-payload".as_slice()));
    assert_eq!(counters.cache_hits(), 1);
    assert_eq!(counters.snapshot().cache_misses, 1);
}

#[test]
fn compaction_worker_releases_lease_pin_on_error_allowing_wal_gc() {
    let counters = Arc::new(EngineCounters::new());
    let wal_writer = Arc::new(WalWriter::new(WAL_BLOCK_ALIGN * 2, Arc::clone(&counters)));
    let lease_table = Arc::new(LeaseTable::new());
    let manifest = Arc::new(VersionManifest::new());
    let sst_store = Arc::new(SstStore::new());
    let block_cache = Arc::new(BlockCache::new(16, Arc::clone(&counters)));

    let lsn1 = wal_writer.append_record(FrameKind::Put, b"seg1-data").unwrap();
    let _ = wal_writer.force_rotate().unwrap();
    let lsn2 = wal_writer.append_record(FrameKind::Put, b"seg2-data").unwrap();
    assert!(lsn2 > lsn1);

    let worker = CompactionWorker::new(
        Arc::clone(&lease_table),
        Arc::clone(&manifest),
        Arc::clone(&sst_store),
        Arc::clone(&block_cache),
        BloomFilterPolicy::new(10),
        Arc::clone(&counters),
    );

    // Reference a non-existent SST ID to force an early error return inside run_compaction_job.
    let failing_job = CompactionJob {
        job_id: 99,
        source_level: 0,
        target_level: 1,
        input_ssts: vec![SstMeta {
            sst_id: 404,
            level: 0,
            min_key: b"a".to_vec(),
            max_key: b"z".to_vec(),
            entry_count: 1,
            byte_size: 64,
        }],
        watermark_lsn: lsn1,
        ttl_ms: 60_000,
    };

    let err = worker.run_compaction_job(&failing_job, 5_000).unwrap_err();
    assert!(matches!(err, CompactionError::MissingInputSst(404)));
    assert_eq!(lease_table.active_pin_count(), 0);

    let gc = WalGarbageCollector::new(Arc::clone(&wal_writer), Arc::clone(&lease_table));
    let summary = gc.collect_obsolete_segments(lsn2).unwrap();
    assert_eq!(summary.reclaimed_segments, vec![1]);
    assert_eq!(summary.retained_for_lease_pin, 0);
}

#[test]
fn quorum_requires_voting_majority_excluding_learners() {
    let mut topo = ClusterTopology::new();
    for id in ["v1", "v2", "v3"] {
        topo.upsert_node(ReplicaNode {
            node_id: id.to_string(),
            role: ReplicaRole::Voter,
            availability_zone: "az-a".to_string(),
            healthy: true,
        });
    }
    for id in ["l1", "l2"] {
        topo.upsert_node(ReplicaNode {
            node_id: id.to_string(),
            role: ReplicaRole::Learner,
            availability_zone: "az-b".to_string(),
            healthy: true,
        });
    }

    // One voter + two learners must NOT satisfy majority of 3 voters (needs 2 voters).
    let d1 = QuorumTracker::evaluate_write_quorum(
        &topo,
        &["v1".to_string(), "l1".to_string(), "l2".to_string()],
    );
    assert!(!d1.committed);
    assert_eq!(d1.voter_acks, 1);
    assert_eq!(d1.required_acks, 2);

    let counters = Arc::new(EngineCounters::new());
    let mut shipper = LogShipper::new(topo, counters);
    let o1 = shipper.record_acks(10, &["v1".to_string(), "l1".to_string()]);
    assert!(!o1.decision.committed);
    assert_eq!(o1.committed_lsn, 0);

    let o2 = shipper.record_acks(10, &["v2".to_string()]);
    assert!(o2.decision.committed);
    assert_eq!(o2.committed_lsn, 10);
}

#[test]
fn metric_ring_pending_since_handles_reset_and_wraparound() {
    let mut ring = MetricRingBuffer::new(8);
    for i in 0..12u64 {
        ring.push(1_000 + i, SampleKind::WalAppend, 40 + i, 128);
    }
    let old_cursor = ring.cursor_at_head();
    assert_eq!(old_cursor.position, 12);
    assert_eq!(ring.pending_since(&old_cursor), 0);

    ring.reset();
    ring.push(2_000, SampleKind::MemtableFlush, 120, 4096);
    ring.push(2_001, SampleKind::WalAppend, 35, 64);

    // After reset, head == 2 while old_cursor.position == 12; must not underflow.
    assert_eq!(ring.pending_since(&old_cursor), 2);
    let report = ring.format_report(&RingFormattingOptions::default());
    assert!(report.contains("epoch=1"));
}
