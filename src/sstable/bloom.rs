//! Per-SSTable bloom filter supporting fast negative key lookups.

use crate::sstable::filter_policy::BloomFilterPolicy;

/// Compact bitset bloom filter built under a `BloomFilterPolicy`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BloomFilter {
    bits: Vec<u8>,
    hash_probes: u32,
}

impl BloomFilter {
    /// Builds a bloom filter covering all supplied keys.
    pub fn build(policy: &BloomFilterPolicy, keys: &[&[u8]]) -> Self {
        let byte_len = policy.filter_byte_len(keys.len());
        let mut bits = vec![0u8; byte_len];
        let total_bits = (byte_len * 8) as u64;
        let hash_probes = policy.hash_probes();

        for &key in keys {
            let (h1, h2) = BloomFilterPolicy::double_hash(key);
            for probe in 0..hash_probes {
                let combined = h1.wrapping_add(u64::from(probe).wrapping_mul(h2));
                let bit_pos = (combined % total_bits) as usize;
                let byte_idx = bit_pos >> 3;
                let bit_mask = 1u8 << (bit_pos & 7);
                bits[byte_idx] |= bit_mask;
            }
        }

        Self { bits, hash_probes }
    }

    /// Returns `false` if `key` is definitely absent, or `true` if it may be present.
    pub fn may_contain(&self, key: &[u8]) -> bool {
        if self.bits.is_empty() {
            return true;
        }
        let total_bits = (self.bits.len() * 8) as u64;
        let (h1, h2) = BloomFilterPolicy::double_hash(key);
        for probe in 0..self.hash_probes {
            let combined = h1.wrapping_add(u64::from(probe).wrapping_mul(h2));
            let bit_pos = (combined % total_bits) as usize;
            let byte_idx = bit_pos >> 3;
            let bit_mask = 1u8 << (bit_pos & 7);
            assert!(
                byte_idx < self.bits.len(),
                "bloom byte index {byte_idx} out of bounds for len {}",
                self.bits.len()
            );
            // SAFETY: `byte_idx < self.bits.len()` is asserted immediately above,
            // and `self.bits` is guaranteed non-empty by the early check and `BloomFilterPolicy`.
            let byte = unsafe { *self.bits.get_unchecked(byte_idx) };
            if (byte & bit_mask) == 0 {
                return false;
            }
        }
        true
    }

    /// Returns the bitset length in bytes.
    pub fn byte_len(&self) -> usize {
        self.bits.len()
    }

    /// Estimates the fill ratio (set bits / total bits) for diagnostics.
    pub fn fill_ratio(&self) -> f64 {
        if self.bits.is_empty() {
            return 0.0;
        }
        let set_bits: u32 = self.bits.iter().map(|b| b.count_ones()).sum();
        f64::from(set_bits) / (self.bits.len() * 8) as f64
    }
}
