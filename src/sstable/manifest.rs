//! Lock-free reader / serialized writer LSM version manifest with epoch publication.

use std::cell::UnsafeCell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use crate::config::constants::MANIFEST_SLOT_COUNT;
use crate::sstable::level_meta::LevelDirectory;

/// Immutable point-in-time snapshot of the LSM tree published at a monotonic epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionSnapshot {
    pub epoch: u64,
    pub levels: LevelDirectory,
    pub last_flushed_lsn: u64,
}

impl Default for VersionSnapshot {
    fn default() -> Self {
        Self {
            epoch: 0,
            levels: LevelDirectory::new(),
            last_flushed_lsn: 0,
        }
    }
}

/// Multi-slot version manifest published via atomic epoch ordering.
///
/// Writers serialize on `write_mu` and write into the next ring slot before publishing
/// `published_epoch`. Lock-free readers in `crate::api::reader` acquire `published_epoch`
/// before cloning the indexed slot.
pub struct VersionManifest {
    published_epoch: AtomicU64,
    write_mu: Mutex<u64>,
    slots: [UnsafeCell<VersionSnapshot>; MANIFEST_SLOT_COUNT],
}

// SAFETY: Writers are serialized by `write_mu` and write exclusively into the next
// ring slot prior to publishing `published_epoch`. Readers synchronize via Acquire
// loads of `published_epoch` before reading the published slot.
unsafe impl Sync for VersionManifest {}

impl std::fmt::Debug for VersionManifest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VersionManifest")
            .field("published_epoch", &self.published_epoch.load(Ordering::Acquire))
            .finish()
    }
}

impl Default for VersionManifest {
    fn default() -> Self {
        Self::new()
    }
}

impl VersionManifest {
    pub fn new() -> Self {
        Self {
            published_epoch: AtomicU64::new(0),
            write_mu: Mutex::new(0),
            slots: std::array::from_fn(|_| UnsafeCell::new(VersionSnapshot::default())),
        }
    }

    /// Publishes a new LSM `LevelDirectory` and advances the visible epoch counter.
    pub fn publish_epoch(&self, next_levels: LevelDirectory, flushed_lsn: u64) -> u64 {
        let mut writer_epoch = self.write_mu.lock().expect("manifest write lock");
        let next_epoch = *writer_epoch + 1;
        let slot_idx = (next_epoch as usize) % MANIFEST_SLOT_COUNT;

        let snapshot = VersionSnapshot {
            epoch: next_epoch,
            levels: next_levels,
            last_flushed_lsn: flushed_lsn,
        };

        // SAFETY: `write_mu` guarantees exclusive writer access to `slot_idx`, and the
        // Release store below publishes the initialized snapshot to Acquire readers.
        unsafe {
            *self.slots[slot_idx].get() = snapshot;
        }
        self.published_epoch.store(next_epoch, Ordering::Release);
        *writer_epoch = next_epoch;
        next_epoch
    }

    /// Loads the latest published epoch with Acquire ordering for lock-free readers.
    pub fn load_epoch_acquire(&self) -> u64 {
        self.published_epoch.load(Ordering::Acquire)
    }

    /// Reads the published snapshot slot corresponding to `epoch`.
    ///
    /// Callers must pass an `epoch` obtained from `load_epoch_acquire`.
    pub fn read_slot_for_epoch(&self, epoch: u64) -> VersionSnapshot {
        let slot_idx = (epoch as usize) % MANIFEST_SLOT_COUNT;
        // SAFETY: The caller observed `epoch` via an Acquire load synchronized with
        // the writer's Release store after populating `slots[slot_idx]`.
        unsafe { (*self.slots[slot_idx].get()).clone() }
    }

    /// Returns a cloned copy of the latest `LevelDirectory` under the writer lock.
    pub fn current_levels_copy(&self) -> LevelDirectory {
        let writer_epoch = self.write_mu.lock().expect("manifest write lock");
        let slot_idx = (*writer_epoch as usize) % MANIFEST_SLOT_COUNT;
        // SAFETY: Holding `write_mu` prevents concurrent modification of `slots[slot_idx]`.
        unsafe { (*self.slots[slot_idx].get()).levels.clone() }
    }

    /// Returns the last flushed LSN recorded in the latest published snapshot.
    pub fn last_flushed_lsn(&self) -> u64 {
        let epoch = self.load_epoch_acquire();
        self.read_slot_for_epoch(epoch).last_flushed_lsn
    }
}
