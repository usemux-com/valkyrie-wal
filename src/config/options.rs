//! Runtime configuration and validation for `StorageEngine`.

use std::fmt;

use crate::config::constants::{
    DEFAULT_BLOCK_CACHE_CAPACITY, DEFAULT_LEASE_TTL_MS, DEFAULT_MEMTABLE_BYTES,
    DEFAULT_RING_CAPACITY, DEFAULT_SEGMENT_CAPACITY, MAX_FRAME_BYTES, MIN_BLOOM_BITS_PER_KEY,
    WAL_BLOCK_ALIGN,
};

/// Durability policy applied when appending records to the active WAL segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncMode {
    Immediate,
    GroupCommit,
    Deferred,
}

/// Configuration validation errors returned before engine initialization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    SegmentCapacityTooSmall { actual: usize, minimum: usize },
    SegmentCapacityUnaligned { actual: usize, align: usize },
    MemtableBytesTooSmall { actual: usize },
    BloomBitsTooSmall { actual: usize, minimum: usize },
    RingCapacityZero,
    LeaseTtlZero,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SegmentCapacityTooSmall { actual, minimum } => {
                write!(f, "segment capacity {actual} is below minimum {minimum}")
            }
            Self::SegmentCapacityUnaligned { actual, align } => {
                write!(f, "segment capacity {actual} is not a multiple of {align}")
            }
            Self::MemtableBytesTooSmall { actual } => {
                write!(f, "memtable byte limit {actual} must be at least 1024")
            }
            Self::BloomBitsTooSmall { actual, minimum } => {
                write!(f, "bloom bits_per_key {actual} is below minimum {minimum}")
            }
            Self::RingCapacityZero => write!(f, "telemetry ring capacity must be non-zero"),
            Self::LeaseTtlZero => write!(f, "default lease ttl must be non-zero"),
        }
    }
}

impl std::error::Error for ConfigError {}

/// Tunable storage engine options.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineOptions {
    pub sync_mode: SyncMode,
    pub wal_segment_capacity: usize,
    pub memtable_max_bytes: usize,
    pub block_cache_capacity: usize,
    pub bloom_bits_per_key: usize,
    pub default_lease_ttl_ms: u64,
    pub telemetry_ring_capacity: usize,
    pub max_frame_bytes: usize,
}

impl Default for EngineOptions {
    fn default() -> Self {
        Self {
            sync_mode: SyncMode::GroupCommit,
            wal_segment_capacity: DEFAULT_SEGMENT_CAPACITY,
            memtable_max_bytes: DEFAULT_MEMTABLE_BYTES,
            block_cache_capacity: DEFAULT_BLOCK_CACHE_CAPACITY,
            bloom_bits_per_key: 10,
            default_lease_ttl_ms: DEFAULT_LEASE_TTL_MS,
            telemetry_ring_capacity: DEFAULT_RING_CAPACITY,
            max_frame_bytes: MAX_FRAME_BYTES,
        }
    }
}

impl EngineOptions {
    /// Validates geometry, alignment, and capacity bounds.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.wal_segment_capacity < WAL_BLOCK_ALIGN {
            return Err(ConfigError::SegmentCapacityTooSmall {
                actual: self.wal_segment_capacity,
                minimum: WAL_BLOCK_ALIGN,
            });
        }
        if self.wal_segment_capacity % WAL_BLOCK_ALIGN != 0 {
            return Err(ConfigError::SegmentCapacityUnaligned {
                actual: self.wal_segment_capacity,
                align: WAL_BLOCK_ALIGN,
            });
        }
        if self.memtable_max_bytes < 1024 {
            return Err(ConfigError::MemtableBytesTooSmall {
                actual: self.memtable_max_bytes,
            });
        }
        if self.bloom_bits_per_key < MIN_BLOOM_BITS_PER_KEY {
            return Err(ConfigError::BloomBitsTooSmall {
                actual: self.bloom_bits_per_key,
                minimum: MIN_BLOOM_BITS_PER_KEY,
            });
        }
        if self.telemetry_ring_capacity == 0 {
            return Err(ConfigError::RingCapacityZero);
        }
        if self.default_lease_ttl_ms == 0 {
            return Err(ConfigError::LeaseTtlZero);
        }
        Ok(())
    }
}
