//! In-memory WAL segment buffers and sequential frame readers.

use std::io::Cursor;

use crate::config::constants::{FRAME_HEADER_BYTES, WAL_BLOCK_ALIGN};
use crate::wal::align::{align_up, AlignError};
use crate::wal::codec::{read_frame_into, CodecError, FrameHeader};

/// Mutable byte buffer backing a single WAL segment.
#[derive(Debug, Clone)]
pub struct SegmentBuffer {
    pub segment_id: u64,
    pub capacity: usize,
    pub record_count: usize,
    bytes: Vec<u8>,
}

impl SegmentBuffer {
    /// Pre-allocates a segment buffer with the requested byte capacity.
    pub fn with_capacity(segment_id: u64, capacity: usize) -> Self {
        Self {
            segment_id,
            capacity,
            record_count: 0,
            bytes: Vec::with_capacity(capacity),
        }
    }

    /// Appends an already-encoded frame into the segment buffer.
    pub fn append_encoded(&mut self, encoded: &[u8]) -> Result<usize, AlignError> {
        self.bytes.extend_from_slice(encoded);
        self.record_count += 1;
        align_up(self.bytes.len(), WAL_BLOCK_ALIGN)
    }

    /// Checks whether appending `incoming_bytes` fits within the aligned segment capacity.
    pub fn can_fit(&self, incoming_bytes: usize) -> Result<bool, AlignError> {
        let projected = self
            .bytes
            .len()
            .checked_add(incoming_bytes)
            .ok_or(AlignError::Overflow)?;
        let aligned = align_up(projected, WAL_BLOCK_ALIGN)?;
        Ok(aligned <= self.capacity || self.bytes.is_empty())
    }

    /// Returns the raw encoded byte stream of this segment.
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Returns the raw unaligned byte length written so far.
    pub fn byte_len(&self) -> usize {
        self.bytes.len()
    }

    /// Returns the direct-I/O aligned footprint in bytes for this segment.
    pub fn aligned_bytes(&self) -> Result<usize, AlignError> {
        align_up(self.bytes.len(), WAL_BLOCK_ALIGN)
    }
}

/// Sequential WAL segment reader that reuses an internal scratch buffer across frames.
#[derive(Debug)]
pub struct SegmentReader<'a> {
    cursor: Cursor<&'a [u8]>,
    scratch: Vec<u8>,
    last_valid_offset: usize,
    frames_read: usize,
}

impl<'a> SegmentReader<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Self {
            cursor: Cursor::new(bytes),
            scratch: Vec::with_capacity(1024),
            last_valid_offset: 0,
            frames_read: 0,
        }
    }

    /// Decodes the next frame in the segment, returning `Ok(None)` at clean EOF.
    pub fn next_frame(&mut self) -> Result<Option<(FrameHeader, &[u8])>, CodecError> {
        let total = self.cursor.get_ref().len();
        let pos = self.cursor.position() as usize;
        if pos >= total {
            return Ok(None);
        }
        if total - pos < FRAME_HEADER_BYTES {
            return Err(CodecError::UnexpectedEof);
        }
        let header = read_frame_into(&mut self.cursor, &mut self.scratch)?;
        self.last_valid_offset = self.cursor.position() as usize;
        self.frames_read += 1;
        Ok(Some((header, self.scratch.as_slice())))
    }

    /// Returns the byte offset immediately after the last valid decoded frame.
    pub fn last_valid_offset(&self) -> usize {
        self.last_valid_offset
    }

    /// Returns the number of complete valid frames decoded from this segment.
    pub fn frames_read(&self) -> usize {
        self.frames_read
    }

    /// Exposes the current scratch buffer contents for error diagnostics and forensic logging.
    pub fn diagnostic_scratch_prefix(&self, max_bytes: usize) -> &[u8] {
        let end = self.scratch.len().min(max_bytes);
        &self.scratch[..end]
    }
}
