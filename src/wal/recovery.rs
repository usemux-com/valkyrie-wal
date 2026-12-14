//! Crash recovery replay across sealed and active WAL segments.

use std::collections::BTreeMap;
use std::fmt;

use crate::wal::codec::{CodecError, FrameKind};
use crate::wal::manifest::{SegmentState, WalManifest};
use crate::wal::segment::SegmentReader;

/// Single validated record recovered during WAL replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveredRecord {
    pub segment_id: u64,
    pub lsn: u64,
    pub kind: FrameKind,
    pub payload: Vec<u8>,
}

/// Summary returned after WAL crash recovery succeeds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryReport {
    pub records: Vec<RecoveredRecord>,
    pub truncated_tail_segment: Option<(u64, usize)>,
    pub last_lsn: u64,
}

/// Errors that abort WAL recovery rather than truncating committed history.
#[derive(Debug)]
pub enum RecoveryError {
    MissingSegmentBytes { segment_id: u64 },
    CorruptSealedSegment { segment_id: u64, offset: usize },
    DecodeFailure { segment_id: u64, offset: usize, source: CodecError },
}

impl fmt::Display for RecoveryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingSegmentBytes { segment_id } => {
                write!(f, "manifest references WAL segment {segment_id} with no backing bytes")
            }
            Self::CorruptSealedSegment { segment_id, offset } => {
                write!(
                    f,
                    "corrupted frame in sealed WAL segment {segment_id} at byte offset {offset}"
                )
            }
            Self::DecodeFailure {
                segment_id,
                offset,
                source,
            } => {
                write!(
                    f,
                    "WAL decode error in segment {segment_id} at offset {offset}: {source}"
                )
            }
        }
    }
}

impl std::error::Error for RecoveryError {}

/// Replays all segments listed in `manifest` in ascending `segment_id` order.
///
/// Only the trailing `SegmentState::Active` segment may tolerate a torn tail write;
/// checksum or framing corruption inside any sealed or archived segment fails recovery.
pub fn replay_segments(
    manifest: &WalManifest,
    segment_bytes: &BTreeMap<u64, Vec<u8>>,
) -> Result<RecoveryReport, RecoveryError> {
    let mut records = Vec::new();
    let mut truncated_tail_segment = None;
    let mut last_lsn = 0u64;

    for meta in manifest.ordered_segments() {
        let bytes = segment_bytes
            .get(&meta.segment_id)
            .ok_or(RecoveryError::MissingSegmentBytes {
                segment_id: meta.segment_id,
            })?;
        let mut reader = SegmentReader::new(bytes.as_slice());

        loop {
            match reader.next_frame() {
                Ok(Some((header, payload))) => {
                    last_lsn = last_lsn.max(header.lsn);
                    records.push(RecoveredRecord {
                        segment_id: meta.segment_id,
                        lsn: header.lsn,
                        kind: header.kind,
                        payload: payload.to_vec(),
                    });
                }
                Ok(None) => break,
                Err(CodecError::ChecksumMismatch { .. }) | Err(CodecError::UnexpectedEof) => {
                    let offset = reader.last_valid_offset();
                    match manifest.segment_state(meta.segment_id) {
                        Some(SegmentState::Active) => {
                            truncated_tail_segment = Some((meta.segment_id, offset));
                            break;
                        }
                        Some(SegmentState::Sealed) | Some(SegmentState::Archived) | None => {
                            return Err(RecoveryError::CorruptSealedSegment {
                                segment_id: meta.segment_id,
                                offset,
                            });
                        }
                    }
                }
                Err(source) => {
                    return Err(RecoveryError::DecodeFailure {
                        segment_id: meta.segment_id,
                        offset: reader.last_valid_offset(),
                        source,
                    });
                }
            }
        }
    }

    Ok(RecoveryReport {
        records,
        truncated_tail_segment,
        last_lsn,
    })
}
