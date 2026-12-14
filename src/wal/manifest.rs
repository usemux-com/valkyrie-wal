//! WAL segment lifecycle tracking: Active, Sealed, and Archived segments.

use std::collections::BTreeMap;

/// Lifecycle state of an individual WAL segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentState {
    /// Currently accepting appends; an unclean crash may leave a torn trailing frame.
    Active,
    /// Rotated and fsynced; every frame inside a sealed segment must be intact.
    Sealed,
    /// Uploaded to cold backup and awaiting local garbage collection.
    Archived,
}

/// Metadata tracked per WAL segment in `WalManifest`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalSegmentMeta {
    pub segment_id: u64,
    pub state: SegmentState,
    pub first_lsn: u64,
    pub last_lsn: u64,
    pub byte_len: usize,
    pub aligned_bytes: usize,
}

/// Ordered registry of WAL segments and their durable LSN ranges.
#[derive(Debug, Clone, Default)]
pub struct WalManifest {
    segments: BTreeMap<u64, WalSegmentMeta>,
}

impl WalManifest {
    pub fn new() -> Self {
        Self {
            segments: BTreeMap::new(),
        }
    }

    /// Registers a newly opened active segment.
    pub fn register_active(&mut self, segment_id: u64, first_lsn: u64) {
        self.segments.insert(
            segment_id,
            WalSegmentMeta {
                segment_id,
                state: SegmentState::Active,
                first_lsn,
                last_lsn: first_lsn.saturating_sub(1),
                byte_len: 0,
                aligned_bytes: 0,
            },
        );
    }

    /// Updates byte and LSN watermarks after appending a frame to `segment_id`.
    pub fn record_append(
        &mut self,
        segment_id: u64,
        lsn: u64,
        byte_len: usize,
        aligned_bytes: usize,
    ) {
        if let Some(meta) = self.segments.get_mut(&segment_id) {
            if meta.byte_len == 0 {
                meta.first_lsn = lsn;
            }
            meta.last_lsn = meta.last_lsn.max(lsn);
            meta.byte_len = byte_len;
            meta.aligned_bytes = aligned_bytes;
        }
    }

    /// Transitions an active segment into `SegmentState::Sealed`.
    pub fn seal_segment(&mut self, segment_id: u64) -> bool {
        if let Some(meta) = self.segments.get_mut(&segment_id) {
            meta.state = SegmentState::Sealed;
            true
        } else {
            false
        }
    }

    /// Marks a sealed segment as `SegmentState::Archived`.
    pub fn mark_archived(&mut self, segment_id: u64) -> bool {
        if let Some(meta) = self.segments.get_mut(&segment_id) {
            if meta.state == SegmentState::Sealed {
                meta.state = SegmentState::Archived;
                return true;
            }
        }
        false
    }

    /// Removes a reclaimed segment from the manifest.
    pub fn remove_segment(&mut self, segment_id: u64) -> Option<WalSegmentMeta> {
        self.segments.remove(&segment_id)
    }

    /// Looks up the lifecycle state of a segment by ID.
    pub fn segment_state(&self, segment_id: u64) -> Option<SegmentState> {
        self.segments.get(&segment_id).map(|m| m.state)
    }

    /// Returns metadata for all tracked segments ordered by ascending `segment_id`.
    pub fn ordered_segments(&self) -> Vec<WalSegmentMeta> {
        self.segments.values().cloned().collect()
    }

    /// Returns IDs of non-active segments whose `last_lsn` is strictly below `watermark_lsn`.
    pub fn reclaimable_below(&self, watermark_lsn: u64) -> Vec<u64> {
        self.segments
            .values()
            .filter(|m| m.state != SegmentState::Active && m.last_lsn < watermark_lsn)
            .map(|m| m.segment_id)
            .collect()
    }

    /// Counts how many non-active segments exist in the manifest.
    pub fn non_active_count(&self) -> usize {
        self.segments
            .values()
            .filter(|m| m.state != SegmentState::Active)
            .count()
    }

    pub fn len(&self) -> usize {
        self.segments.len()
    }

    pub fn is_empty(&self) -> bool {
        self.segments.is_empty()
    }
}
