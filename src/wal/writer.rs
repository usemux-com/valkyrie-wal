//! Thread-safe WAL writer supporting rotation, checkpoint markers, and segment snapshots.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex};

use crate::config::constants::DEFAULT_SEGMENT_CAPACITY;
use crate::metrics::counters::EngineCounters;
use crate::wal::align::AlignError;
use crate::wal::codec::{encode_frame, CodecError, FrameKind};
use crate::wal::manifest::WalManifest;
use crate::wal::segment::SegmentBuffer;

/// Errors surfaced by `WalWriter`.
#[derive(Debug)]
pub enum WalWriteError {
    Codec(CodecError),
    Align(AlignError),
    PoisonedLock,
}

impl fmt::Display for WalWriteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Codec(err) => write!(f, "WAL encode failure: {err}"),
            Self::Align(err) => write!(f, "WAL alignment failure: {err}"),
            Self::PoisonedLock => write!(f, "WAL writer mutex was poisoned"),
        }
    }
}

impl std::error::Error for WalWriteError {}

impl From<CodecError> for WalWriteError {
    fn from(err: CodecError) -> Self {
        Self::Codec(err)
    }
}

impl From<AlignError> for WalWriteError {
    fn from(err: AlignError) -> Self {
        Self::Align(err)
    }
}

/// Internal state guarded by `WalWriter::state`.
#[derive(Debug)]
pub struct WalWriterState {
    active_segment_id: u64,
    next_lsn: u64,
    segment_capacity: usize,
    active_buffer: SegmentBuffer,
    sealed_buffers: BTreeMap<u64, SegmentBuffer>,
    manifest: WalManifest,
}

impl WalWriterState {
    pub fn active_segment_id(&self) -> u64 {
        self.active_segment_id
    }

    pub fn next_lsn(&self) -> u64 {
        self.next_lsn
    }

    pub fn manifest(&self) -> &WalManifest {
        &self.manifest
    }
}

/// Serialized write-ahead log writer with segment rotation.
#[derive(Debug)]
pub struct WalWriter {
    state: Mutex<WalWriterState>,
    counters: Arc<EngineCounters>,
}

impl WalWriter {
    pub fn new(segment_capacity: usize, counters: Arc<EngineCounters>) -> Self {
        let cap = if segment_capacity == 0 {
            DEFAULT_SEGMENT_CAPACITY
        } else {
            segment_capacity
        };
        let mut manifest = WalManifest::new();
        manifest.register_active(1, 1);
        let state = WalWriterState {
            active_segment_id: 1,
            next_lsn: 1,
            segment_capacity: cap,
            active_buffer: SegmentBuffer::with_capacity(1, cap),
            sealed_buffers: BTreeMap::new(),
            manifest,
        };
        Self {
            state: Mutex::new(state),
            counters,
        }
    }

    /// Rotates the active WAL segment if `incoming_bytes` would exceed its aligned capacity.
    pub fn rotate_if_needed(&self, incoming_bytes: usize) -> Result<u64, WalWriteError> {
        loop {
            let (expected_id, cap) = {
                let state = self.state.lock().map_err(|_| WalWriteError::PoisonedLock)?;
                if state.active_buffer.can_fit(incoming_bytes)? {
                    return Ok(state.active_segment_id);
                }
                (state.active_segment_id, state.segment_capacity)
            };

            let next_id = expected_id + 1;
            let preallocated = SegmentBuffer::with_capacity(next_id, cap);

            let mut state = self.state.lock().map_err(|_| WalWriteError::PoisonedLock)?;
            if state.active_buffer.can_fit(incoming_bytes)? {
                return Ok(state.active_segment_id);
            }
            if state.active_segment_id != expected_id {
                continue;
            }

            let next_lsn = state.next_lsn;
            let sealed = std::mem::replace(&mut state.active_buffer, preallocated);
            state.sealed_buffers.insert(expected_id, sealed);
            state.manifest.seal_segment(expected_id);
            state.active_segment_id = next_id;
            state.manifest.register_active(next_id, next_lsn);
            self.counters.inc_wal_rotations();
            return Ok(next_id);
        }
    }

    /// Appends a framed record to the active WAL segment and returns its assigned LSN.
    pub fn append_record(&self, kind: FrameKind, payload: &[u8]) -> Result<u64, WalWriteError> {
        let estimated = payload.len() + crate::config::constants::FRAME_HEADER_BYTES;
        let _ = self.rotate_if_needed(estimated)?;

        let mut state = self.state.lock().map_err(|_| WalWriteError::PoisonedLock)?;
        let lsn = state.next_lsn;
        let encoded = encode_frame(lsn, kind, payload)?;
        let aligned = state.active_buffer.append_encoded(&encoded)?;
        let seg_id = state.active_segment_id;
        let byte_len = state.active_buffer.byte_len();
        state.next_lsn = lsn + 1;
        state.manifest.record_append(seg_id, lsn, byte_len, aligned);
        self.counters.add_wal_bytes(encoded.len() as u64);
        Ok(lsn)
    }

    /// Appends a durable checkpoint marker recording a flushed memtable sequence watermark.
    pub fn append_checkpoint_marker(&self, flushed_seq: u64) -> Result<u64, WalWriteError> {
        let payload = flushed_seq.to_le_bytes();
        self.append_record(FrameKind::Checkpoint, &payload)
    }

    /// Forces rotation of the active segment even if it is not yet full.
    pub fn force_rotate(&self) -> Result<u64, WalWriteError> {
        let mut state = self.state.lock().map_err(|_| WalWriteError::PoisonedLock)?;
        let prev_id = state.active_segment_id;
        let next_id = prev_id + 1;
        let next_lsn = state.next_lsn;
        let cap = state.segment_capacity;

        let fresh = SegmentBuffer::with_capacity(next_id, cap);
        let sealed = std::mem::replace(&mut state.active_buffer, fresh);
        state.sealed_buffers.insert(prev_id, sealed);
        state.manifest.seal_segment(prev_id);
        state.active_segment_id = next_id;
        state.manifest.register_active(next_id, next_lsn);
        self.counters.inc_wal_rotations();
        Ok(next_id)
    }

    /// Executes a read-only inspection closure while holding the WAL writer lock.
    pub fn with_state_lock<F, R>(&self, f: F) -> Result<R, WalWriteError>
    where
        F: FnOnce(&WalWriterState) -> R,
    {
        let state = self.state.lock().map_err(|_| WalWriteError::PoisonedLock)?;
        Ok(f(&state))
    }

    /// Clones the current WAL segment manifest.
    pub fn manifest_snapshot(&self) -> Result<WalManifest, WalWriteError> {
        self.with_state_lock(|s| s.manifest.clone())
    }

    /// Exports raw bytes for all sealed and active segments for replay or archival.
    pub fn export_segment_bytes(&self) -> Result<BTreeMap<u64, Vec<u8>>, WalWriteError> {
        self.with_state_lock(|s| {
            let mut out = BTreeMap::new();
            for (&id, buf) in &s.sealed_buffers {
                out.insert(id, buf.as_bytes().to_vec());
            }
            out.insert(s.active_segment_id, s.active_buffer.as_bytes().to_vec());
            out
        })
    }

    /// Reclaims sealed segments that are no longer needed by recovery or active leases.
    pub fn reclaim_segments(&self, segment_ids: &[u64]) -> Result<Vec<u64>, WalWriteError> {
        let mut state = self.state.lock().map_err(|_| WalWriteError::PoisonedLock)?;
        let mut reclaimed = Vec::new();
        for &id in segment_ids {
            if id == state.active_segment_id {
                continue;
            }
            if state.sealed_buffers.remove(&id).is_some() {
                state.manifest.remove_segment(id);
                reclaimed.push(id);
            }
        }
        Ok(reclaimed)
    }
}
