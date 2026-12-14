//! Mutable and sealed in-memory key-value tables backed by ordered B-trees.

use std::collections::BTreeMap;
use std::sync::Mutex;

/// Single versioned entry inside a `MemTable`. `value == None` represents a tombstone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValueEntry {
    pub seq: u64,
    pub value: Option<Vec<u8>>,
}

/// Ordered in-memory write buffer.
#[derive(Debug, Clone)]
pub struct MemTable {
    pub id: u64,
    entries: BTreeMap<Vec<u8>, ValueEntry>,
    approx_bytes: usize,
    max_seq: u64,
}

impl MemTable {
    pub fn new(id: u64) -> Self {
        Self {
            id,
            entries: BTreeMap::new(),
            approx_bytes: 0,
            max_seq: 0,
        }
    }

    pub fn put(&mut self, key: Vec<u8>, value: Vec<u8>, seq: u64) {
        let delta = key.len() + value.len() + 16;
        self.approx_bytes += delta;
        self.max_seq = self.max_seq.max(seq);
        self.entries.insert(
            key,
            ValueEntry {
                seq,
                value: Some(value),
            },
        );
    }

    pub fn delete(&mut self, key: Vec<u8>, seq: u64) {
        let delta = key.len() + 16;
        self.approx_bytes += delta;
        self.max_seq = self.max_seq.max(seq);
        self.entries.insert(key, ValueEntry { seq, value: None });
    }

    pub fn get(&self, key: &[u8]) -> Option<&ValueEntry> {
        self.entries.get(key)
    }

    pub fn approx_bytes(&self) -> usize {
        self.approx_bytes
    }

    pub fn max_seq(&self) -> u64 {
        self.max_seq
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&Vec<u8>, &ValueEntry)> {
        self.entries.iter()
    }
}

/// Coordinates the active mutable memtable and queue of immutable sealed memtables.
#[derive(Debug)]
pub struct MemTableManager {
    active: Mutex<MemTable>,
    sealed: Mutex<Vec<MemTable>>,
    max_bytes: usize,
}

impl MemTableManager {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            active: Mutex::new(MemTable::new(1)),
            sealed: Mutex::new(Vec::new()),
            max_bytes,
        }
    }

    /// Inserts a key-value pair and seals the active table if it crosses `max_bytes`.
    pub fn put(&self, key: Vec<u8>, value: Vec<u8>, seq: u64) -> bool {
        let mut active = self.active.lock().expect("active memtable lock");
        active.put(key, value, seq);
        if active.approx_bytes() >= self.max_bytes {
            let next_id = active.id + 1;
            let frozen = std::mem::replace(&mut *active, MemTable::new(next_id));
            drop(active);
            self.sealed.lock().expect("sealed memtable lock").push(frozen);
            true
        } else {
            false
        }
    }

    /// Writes a deletion tombstone into the active memtable.
    pub fn delete(&self, key: Vec<u8>, seq: u64) {
        let mut active = self.active.lock().expect("active memtable lock");
        active.delete(key, seq);
    }

    /// Looks up the newest value across the active memtable and sealed queue.
    pub fn get(&self, key: &[u8]) -> Option<ValueEntry> {
        {
            let active = self.active.lock().expect("active memtable lock");
            if let Some(entry) = active.get(key) {
                return Some(entry.clone());
            }
        }
        let sealed = self.sealed.lock().expect("sealed memtable lock");
        for table in sealed.iter().rev() {
            if let Some(entry) = table.get(key) {
                return Some(entry.clone());
            }
        }
        None
    }

    /// Explicitly seals the active memtable if non-empty.
    pub fn seal_active(&self) -> bool {
        let mut active = self.active.lock().expect("active memtable lock");
        if active.is_empty() {
            return false;
        }
        let next_id = active.id + 1;
        let frozen = std::mem::replace(&mut *active, MemTable::new(next_id));
        drop(active);
        self.sealed.lock().expect("sealed memtable lock").push(frozen);
        true
    }

    /// Drains all currently sealed memtables for flushing to L0 SSTables.
    pub fn take_sealed(&self) -> Vec<MemTable> {
        let mut sealed = self.sealed.lock().expect("sealed memtable lock");
        std::mem::take(&mut *sealed)
    }

    pub fn sealed_count(&self) -> usize {
        self.sealed.lock().expect("sealed memtable lock").len()
    }
}
