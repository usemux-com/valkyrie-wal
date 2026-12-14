//! Bloom filter sizing policy and deterministic double hashing.

use crate::config::constants::{MIN_BLOOM_BITS_PER_KEY, MIN_BLOOM_BYTES};

/// Sizing and probing parameters for SSTable bloom filters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BloomFilterPolicy {
    bits_per_key: usize,
    hash_probes: u32,
    min_filter_bytes: usize,
}

impl BloomFilterPolicy {
    /// Creates a policy enforcing non-empty filter byte buffers and bounded probe counts.
    pub fn new(bits_per_key: usize) -> Self {
        let clamped_bits = bits_per_key.max(MIN_BLOOM_BITS_PER_KEY);
        // Optimal k = round(bits_per_key * ln(2)), clamped to [2, 16].
        let probes = ((clamped_bits as f64) * std::f64::consts::LN_2).round() as u32;
        Self {
            bits_per_key: clamped_bits,
            hash_probes: probes.clamp(2, 16),
            min_filter_bytes: MIN_BLOOM_BYTES,
        }
    }

    /// Computes the byte length of the filter bitset for `key_count` keys.
    /// Always returns at least `MIN_BLOOM_BYTES` so every filter buffer is non-empty.
    pub fn filter_byte_len(&self, key_count: usize) -> usize {
        let total_bits = key_count.saturating_mul(self.bits_per_key);
        let bytes = total_bits.div_ceil(8);
        bytes.max(self.min_filter_bytes)
    }

    pub fn bits_per_key(&self) -> usize {
        self.bits_per_key
    }

    pub fn hash_probes(&self) -> u32 {
        self.hash_probes
    }

    /// Produces two independent 64-bit hashes for Kirsch-Mitzenmacher double hashing.
    pub fn double_hash(key: &[u8]) -> (u64, u64) {
        let mut h1: u64 = 0xcbf2_9ce4_8422_2325;
        let mut h2: u64 = 0x9e37_79b9_7f4a_7c15;
        for &b in key {
            h1 ^= u64::from(b);
            h1 = h1.wrapping_mul(0x0000_0100_0000_01b3);
            h2 = h2.rotate_left(7) ^ u64::from(b).wrapping_mul(0xff51_afd7_ed55_8ccd);
        }
        // Final avalanche mixing.
        h1 ^= h1 >> 33;
        h1 = h1.wrapping_mul(0xff51_afd7_ed55_8ccd);
        h1 ^= h1 >> 33;

        h2 ^= h2 >> 30;
        h2 = h2.wrapping_mul(0xbf58_476d_1ce4_e5b9);
        h2 ^= h2 >> 27;
        (h1, h2 | 1)
    }
}
