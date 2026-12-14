# valkyrie-wal

Pure-`std` Rust embedded LSM/WAL storage, snapshot, and lease coordination engine used as a polyglot code-review benchmark corpus.

## Corpus Structure

- **Base `main` branch**: 43 files covering WAL framing/alignment/recovery/GC, memtable flush, SSTable bloom filters/block cache/version manifest, compaction merge/scheduling/worker, RAII lease pins, voting-majority replication quorum, telemetry ring buffer, and engine API.
- **Zero external dependencies**: Rust `edition = "2021"` pure `std` crate that builds and tests offline.
- **12 pull-request branches (`pr/vw-01-*` through `pr/vw-12-*`)**:
- `pr/vw-01-evict-expired-and-flush-deadlock` (bug, multi-hop, hops=2): feat(api): evict expired snapshot leases before flushing sealed memtables
- `pr/vw-02-manifest-epoch-relaxed-ordering` (bug, multi-hop, hops=2): perf(sstable): avoid release barrier on manifest epoch publication
- `pr/vw-03-wal-recovery-truncates-sealed-segment` (bug, multi-hop, hops=2): fix(wal): gracefully handle torn frames during crash recovery
- `pr/vw-04-compaction-tombstone-resurrection` (bug, multi-hop, hops=2): perf(compaction): reclaim tombstones aggressively during L1 to L2 merge
- `pr/vw-05-wal-codec-unsafe-uninit-read` (bug, multi-hop, hops=2): perf(wal): avoid zero-initializing frame decode buffer on hot path
- `pr/vw-06-compaction-worker-lease-pin-leak` (bug, multi-hop, hops=2): refactor(compaction): inline compaction pin lifecycle in worker
- `pr/vw-07-quorum-counts-learner-nodes` (bug, multi-hop, hops=1): perf(replication): simplify write quorum acknowledgment check
- `pr/vw-08-metric-ring-pending-underflow` (bug, local, hops=1): perf(metrics): speed up pending sample count in telemetry ring
- `pr/vw-09-benign-relaxed-cache-hit-counter` (benign, benign, hops=2): perf(metrics): use relaxed ordering for block cache hit counter
- `pr/vw-10-benign-sound-bloom-get-unchecked` (benign, benign, hops=2): perf(sstable): use checked-assert unsafe lookup in bloom probe loop
- `pr/vw-11-benign-wal-prealloc-outside-mutex` (benign, benign, hops=2): perf(wal): pre-allocate rotated segment buffer outside writer mutex
- `pr/vw-12-benign-wal-align-bitmask-refactor` (benign, benign, hops=2): perf(wal): use bitmask arithmetic for block alignment rounding

## Local Verification

Run the base invariant test suite on `main`:

```bash
cargo test
```

Check any PR branch compiles cleanly:

```bash
cargo check --all-targets
```
