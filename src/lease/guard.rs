//! RAII guard that automatically releases a `LeaseTable` pin on drop.

use std::sync::Arc;

use crate::lease::table::{LeaseError, LeaseKind, LeaseTable};

/// Scoped handle owning a registered lease pin in `LeaseTable`.
#[derive(Debug)]
pub struct LeaseGuard {
    table: Arc<LeaseTable>,
    pin_id: u64,
    pinned_lsn: u64,
}

impl LeaseGuard {
    /// Acquires a lease pin and wraps it in an RAII guard.
    pub fn acquire(
        table: Arc<LeaseTable>,
        kind: LeaseKind,
        pinned_lsn: u64,
        now_ms: u64,
        ttl_ms: u64,
    ) -> Result<Self, LeaseError> {
        let pin_id = table.acquire_pin(kind, pinned_lsn, now_ms, ttl_ms)?;
        Ok(Self {
            table,
            pin_id,
            pinned_lsn,
        })
    }

    pub fn pin_id(&self) -> u64 {
        self.pin_id
    }

    pub fn pinned_lsn(&self) -> u64 {
        self.pinned_lsn
    }
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        let _ = self.table.release_pin(self.pin_id);
    }
}
