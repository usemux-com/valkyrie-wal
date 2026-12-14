//! Replication cluster membership separating voting replicas from non-voting learners.

use std::collections::BTreeMap;

/// Consensus participation role for a replica node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicaRole {
    /// Participates in elections and counts toward write commit quorum.
    Voter,
    /// Receives asynchronous WAL log shipping for read scaling or catch-up; never votes.
    Learner,
}

/// Descriptor for a single node in the replication group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaNode {
    pub node_id: String,
    pub role: ReplicaRole,
    pub availability_zone: String,
    pub healthy: bool,
}

/// Authoritative topology map for a replication group.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClusterTopology {
    nodes: BTreeMap<String, ReplicaNode>,
}

impl ClusterTopology {
    pub fn new() -> Self {
        Self {
            nodes: BTreeMap::new(),
        }
    }

    /// Registers or updates a replica node in the cluster topology.
    pub fn upsert_node(&mut self, node: ReplicaNode) {
        self.nodes.insert(node.node_id.clone(), node);
    }

    /// Removes a replica node from the topology.
    pub fn remove_node(&mut self, node_id: &str) -> Option<ReplicaNode> {
        self.nodes.remove(node_id)
    }

    /// Returns the consensus role of `node_id`, if present.
    pub fn role_of(&self, node_id: &str) -> Option<ReplicaRole> {
        self.nodes.get(node_id).map(|n| n.role)
    }

    /// Returns `true` only when `node_id` is a registered voting replica.
    pub fn is_voter(&self, node_id: &str) -> bool {
        matches!(self.role_of(node_id), Some(ReplicaRole::Voter))
    }

    /// Returns `true` if `node_id` exists in the topology regardless of role.
    pub fn contains_node(&self, node_id: &str) -> bool {
        self.nodes.contains_key(node_id)
    }

    /// Returns the total number of voting replicas.
    pub fn voter_count(&self) -> usize {
        self.nodes
            .values()
            .filter(|n| n.role == ReplicaRole::Voter)
            .count()
    }

    /// Returns the total number of non-voting learner replicas.
    pub fn learner_count(&self) -> usize {
        self.nodes
            .values()
            .filter(|n| n.role == ReplicaRole::Learner)
            .count()
    }

    /// Strict majority threshold over voting replicas: `floor(voters / 2) + 1`.
    pub fn write_quorum_size(&self) -> usize {
        (self.voter_count() / 2) + 1
    }

    /// Returns all healthy replica IDs eligible to receive WAL frames.
    pub fn healthy_targets(&self) -> Vec<String> {
        self.nodes
            .values()
            .filter(|n| n.healthy)
            .map(|n| n.node_id.clone())
            .collect()
    }
}
