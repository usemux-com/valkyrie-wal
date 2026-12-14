//! Write-quorum evaluation over acknowledged replica sets.

use std::collections::BTreeSet;

use crate::replication::topology::ClusterTopology;

/// Result of checking whether a set of replica acknowledgments forms a commit quorum.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuorumDecision {
    pub committed: bool,
    pub voter_acks: usize,
    pub required_acks: usize,
    pub ignored_acks: usize,
}

/// Evaluates replication acknowledgments against cluster voting rules.
#[derive(Debug, Clone, Copy, Default)]
pub struct QuorumTracker;

impl QuorumTracker {
    /// Checks whether `acked_node_ids` contains a strict majority of `ReplicaRole::Voter` nodes.
    pub fn evaluate_write_quorum(
        topology: &ClusterTopology,
        acked_node_ids: &[String],
    ) -> QuorumDecision {
        let required_acks = topology.write_quorum_size();
        if topology.voter_count() == 0 {
            return QuorumDecision {
                committed: false,
                voter_acks: 0,
                required_acks: 1,
                ignored_acks: acked_node_ids.len(),
            };
        }

        let unique_acks: BTreeSet<&str> = acked_node_ids.iter().map(String::as_str).collect();
        let mut voter_acks = 0usize;
        let mut ignored_acks = 0usize;

        for node_id in unique_acks {
            if topology.contains_node(node_id) {
                voter_acks += 1;
            } else {
                ignored_acks += 1;
            }
        }

        QuorumDecision {
            committed: voter_acks >= required_acks,
            voter_acks,
            required_acks,
            ignored_acks,
        }
    }
}
