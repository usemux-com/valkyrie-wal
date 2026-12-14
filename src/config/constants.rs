//! Compile-time geometry, alignment, and capacity constants for Valkyrie WAL.

/// Four-byte file magic prefix written before every WAL frame header.
pub const WAL_MAGIC: [u8; 4] = *b"VLKW";

/// Current on-disk WAL frame wire format version.
pub const WAL_FORMAT_VERSION: u16 = 2;

/// Direct-I/O block alignment boundary in bytes. Guaranteed power of two.
pub const WAL_BLOCK_ALIGN: usize = 4096;

/// Fixed byte width of a WAL frame header:
/// magic(4) + version(2) + kind(1) + reserved(1) + lsn(8) + payload_len(4) + crc32(4) = 24.
pub const FRAME_HEADER_BYTES: usize = 24;

/// Maximum permitted single WAL frame payload size (4 MiB).
pub const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;

/// Default target capacity of a single WAL segment buffer before rotation.
pub const DEFAULT_SEGMENT_CAPACITY: usize = 64 * 1024;

/// Number of LSM levels managed by the version manifest (L0, L1, L2, L3).
pub const MAX_LEVELS: usize = 4;

/// Number of ring slots in the lock-free manifest publication table.
pub const MANIFEST_SLOT_COUNT: usize = 8;

/// Default lease TTL for snapshot and compaction pins in milliseconds.
pub const DEFAULT_LEASE_TTL_MS: u64 = 30_000;

/// Default memtable flush threshold in bytes.
pub const DEFAULT_MEMTABLE_BYTES: usize = 256 * 1024;

/// Default block cache entry capacity.
pub const DEFAULT_BLOCK_CACHE_CAPACITY: usize = 512;

/// Default sample capacity of the in-memory telemetry ring buffer.
pub const DEFAULT_RING_CAPACITY: usize = 1024;

/// Minimum bloom filter bits per key permitted by the filter policy.
pub const MIN_BLOOM_BITS_PER_KEY: usize = 4;

/// Minimum bloom filter byte vector length so every filter is non-empty.
pub const MIN_BLOOM_BYTES: usize = 8;

/// Maximum number of L0 tables before compaction scheduling prioritizes L0->L1.
pub const L0_COMPACTION_TRIGGER: usize = 4;

/// Maximum number of L1 tables before compaction scheduling targets L1->L2.
pub const L1_COMPACTION_TRIGGER: usize = 8;
