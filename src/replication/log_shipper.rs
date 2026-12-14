//! Tracks per-LSN acknowledgments and advances the cluster commit watermark.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::metrics::counters::EngineCounters;
use crate::replication::quorum::{QuorumDecision, QuorumTracker};
use crate::replication::topology::ClusterTopology;

/// Outcome of recording a batch of replica acknowledgments for `lsn`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShipAckOutcome {
    pub lsn: u64,
    pub decision: QuorumDecision,
    pub committed_lsn: u64,
}

/// Ships WAL frames to peers and advances `committed_lsn` once quorum is achieved.
#[derive(Debug)]
pub struct LogShipper {
    topology: ClusterTopology,
    committed_lsn: u64,
    pending_acks: BTreeMap<u64, Vec<String>>,
    counters: Arc<EngineCounters>,
}

impl LogShipper {
    pub fn new(topology: ClusterTopology, counters: Arc<EngineCounters>) -> Self {
        Self {
            topology,
            committed_lsn: 0,
            pending_acks: BTreeMap::new(),
            counters,
        }
    }

    /// Records replica acknowledgments for `lsn` and checks whether commit advances.
    pub fn record_acks(&mut self, lsn: u64, acked_nodes: &[String]) -> ShipAckOutcome {
        let entry = self.pending_acks.entry(lsn).or_default();
        for node in acked_nodes {
            if !entry.contains(node) {
                entry.push(node.clone());
            }
        }

        let decision = QuorumTracker::evaluate_write_quorum(&self.topology, entry);
        if decision.committed && lsn > self.committed_lsn {
            self.committed_lsn = lsn;
            self.pending_acks.retain(|&pending_lsn, _| pending_lsn > lsn);
            self.counters.inc_quorum_commits();
        }

        ShipAckOutcome {
            lsn,
            decision,
            committed_lsn: self.committed_lsn,
        }
    }

    pub fn committed_lsn(&self) -> u64 {
        self.committed_lsn
    }

    pub fn topology(&self) -> &ClusterTopology {
        &self.topology
    }

    pub fn pending_count(&self) -> usize {
        self.pending_acks.len()
    }
}
