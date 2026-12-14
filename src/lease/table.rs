//! Lease registry pinning WAL/SST LSN watermarks for snapshots and compaction jobs.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Mutex, MutexGuard};

/// Purpose of a registered LSN lease pin.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseKind {
    SnapshotRead,
    CompactionPin,
}

/// Single active lease entry tracked in `LeaseTable`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseEntry {
    pub pin_id: u64,
    pub kind: LeaseKind,
    pub pinned_lsn: u64,
    pub expires_at_ms: u64,
}

/// Errors returned by `LeaseTable` operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeaseError {
    NotFound(u64),
    PoisonedLock,
}

impl fmt::Display for LeaseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound(id) => write!(f, "lease pin {id} not found"),
            Self::PoisonedLock => write!(f, "lease table mutex was poisoned"),
        }
    }
}

impl std::error::Error for LeaseError {}

/// Inner map guarded by `LeaseTable::inner`.
#[derive(Debug, Default)]
pub struct LeaseTableInner {
    next_pin_id: u64,
    entries: BTreeMap<u64, LeaseEntry>,
}

impl LeaseTableInner {
    /// Evicts all lease entries whose deadline has elapsed by `now_ms`.
    pub fn evict_expired_locked(&mut self, now_ms: u64) -> Vec<LeaseEntry> {
        let expired_ids: Vec<u64> = self
            .entries
            .values()
            .filter(|entry| entry.expires_at_ms <= now_ms)
            .map(|entry| entry.pin_id)
            .collect();
        let mut evicted = Vec::with_capacity(expired_ids.len());
        for id in expired_ids {
            if let Some(entry) = self.entries.remove(&id) {
                evicted.push(entry);
            }
        }
        evicted
    }

    pub fn active_count(&self) -> usize {
        self.entries.len()
    }

    pub fn min_pinned_lsn(&self) -> Option<u64> {
        self.entries.values().map(|e| e.pinned_lsn).min()
    }
}

/// Thread-safe table of active snapshot and compaction pins.
#[derive(Debug, Default)]
pub struct LeaseTable {
    inner: Mutex<LeaseTableInner>,
}

impl LeaseTable {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(LeaseTableInner {
                next_pin_id: 1,
                entries: BTreeMap::new(),
            }),
        }
    }

    /// Acquires direct locked access to the inner lease map.
    pub fn lock_inner(&self) -> Result<MutexGuard<'_, LeaseTableInner>, LeaseError> {
        self.inner.lock().map_err(|_| LeaseError::PoisonedLock)
    }

    /// Registers a new lease pin at `pinned_lsn` expiring at `now_ms + ttl_ms`.
    pub fn acquire_pin(
        &self,
        kind: LeaseKind,
        pinned_lsn: u64,
        now_ms: u64,
        ttl_ms: u64,
    ) -> Result<u64, LeaseError> {
        let mut guard = self.lock_inner()?;
        let pin_id = guard.next_pin_id;
        guard.next_pin_id += 1;
        guard.entries.insert(
            pin_id,
            LeaseEntry {
                pin_id,
                kind,
                pinned_lsn,
                expires_at_ms: now_ms.saturating_add(ttl_ms),
            },
        );
        Ok(pin_id)
    }

    /// Releases an existing lease pin. Returns `true` if the pin was present.
    pub fn release_pin(&self, pin_id: u64) -> bool {
        match self.inner.lock() {
            Ok(mut guard) => guard.entries.remove(&pin_id).is_some(),
            Err(_) => false,
        }
    }

    /// Renews a compaction pin's LSN watermark and expiration timestamp.
    pub fn renew_compaction_pin(
        &self,
        pin_id: u64,
        new_lsn: u64,
        now_ms: u64,
        ttl_ms: u64,
    ) -> Result<(), LeaseError> {
        let mut guard = self.lock_inner()?;
        let entry = guard
            .entries
            .get_mut(&pin_id)
            .ok_or(LeaseError::NotFound(pin_id))?;
        entry.pinned_lsn = new_lsn;
        entry.expires_at_ms = now_ms.saturating_add(ttl_ms);
        Ok(())
    }

    /// Evicts expired leases and returns the removed entries.
    pub fn evict_expired(&self, now_ms: u64) -> Result<Vec<LeaseEntry>, LeaseError> {
        let mut guard = self.lock_inner()?;
        Ok(guard.evict_expired_locked(now_ms))
    }

    /// Returns the minimum LSN currently pinned by any active lease.
    pub fn min_pinned_lsn(&self) -> Option<u64> {
        self.inner.lock().ok().and_then(|g| g.min_pinned_lsn())
    }

    /// Returns the number of active leases.
    pub fn active_pin_count(&self) -> usize {
        self.inner.lock().map(|g| g.active_count()).unwrap_or(0)
    }
}
