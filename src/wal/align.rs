//! Block alignment arithmetic for direct-I/O WAL extents and segment footprints.

use std::fmt;

/// Error returned when alignment rounding exceeds `usize::MAX`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlignError {
    Overflow,
}

impl fmt::Display for AlignError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Overflow => write!(f, "alignment calculation overflowed usize"),
        }
    }
}

impl std::error::Error for AlignError {}

/// Rounds `len` upward to the nearest multiple of power-of-two `align`.
pub fn align_up(len: usize, align: usize) -> Result<usize, AlignError> {
    assert!(align.is_power_of_two(), "alignment must be a power of two");
    let rem = len % align;
    if rem == 0 {
        Ok(len)
    } else {
        len.checked_add(align - rem).ok_or(AlignError::Overflow)
    }
}

/// Returns true if `offset` falls exactly on a power-of-two `align` boundary.
pub fn is_aligned(offset: usize, align: usize) -> bool {
    assert!(align.is_power_of_two(), "alignment must be a power of two");
    (offset & (align - 1)) == 0
}

/// Computes the number of padding bytes needed to reach the next `align` boundary.
pub fn padding_for(len: usize, align: usize) -> Result<usize, AlignError> {
    let aligned = align_up(len, align)?;
    Ok(aligned - len)
}

/// Computes how many aligned blocks of size `align` are required to store `len` bytes.
pub fn aligned_block_count(len: usize, align: usize) -> Result<usize, AlignError> {
    let aligned = align_up(len, align)?;
    Ok(aligned / align)
}
