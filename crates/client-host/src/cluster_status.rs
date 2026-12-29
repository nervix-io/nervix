//! Host access to what a cluster status says of the node that answered it and the cluster
//! schedule.
//!
//! Layer: edges.
//! - **Owns.** Retaining the verified status apart from its outcome, its under-replicated stateful
//!   units, and its lossless JSON projection.
//! - **Depends on.** The Rust client's typed cluster status.
//! - **Must not know.** Command text, how a node loads its graphs, or how the scheduler places
//!   units.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "retains host cluster statuses")
)]

use nervix_client_core::RefusedGraphs;
use nervix_models::UnitKind;

use crate::InspectionUnitKind;

/// One scheduled unit that keeps replicated state and currently has fewer assigned replicas than
/// the cluster asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnderReplicatedUnit {
    unit: nervix_client_core::UnderReplicatedUnit,
}

impl UnderReplicatedUnit {
    /// The domain that owns the unit.
    pub fn domain(&self) -> &str {
        self.unit.domain.as_str()
    }

    /// The graph node's kind as Plexus names it, such as `DEDUPLICATOR` or `RELAY`.
    pub fn entity_kind(&self) -> &'static str {
        self.unit.node.kind.keyword_phrase()
    }

    /// The graph node's name within its domain.
    pub fn entity(&self) -> &str {
        self.unit.node.identifier.as_str()
    }

    /// Whether the unit is a single execution, a partition, or an instance.
    pub fn unit_kind(&self) -> InspectionUnitKind {
        InspectionUnitKind::from(self.unit.unit.kind())
    }

    /// The partition or instance index, or `None` for a single unit.
    pub fn unit_index(&self) -> Option<u64> {
        match self.unit.unit.kind() {
            UnitKind::Single => None,
            UnitKind::Partition(index) => Some(u64::from(index)),
            UnitKind::Instance(index) => Some(index),
        }
    }

    /// How many replicas the committed schedule currently assigns to the unit.
    pub fn replicas(&self) -> u32 {
        self.unit.replicas
    }

    /// How many replicas the cluster asks for (`RUNTIME_STATE_REPLICA_COUNT`).
    pub fn requested_replicas(&self) -> u32 {
        self.unit.requested_replicas
    }
}

/// What a cluster status says of the node that answered it and the cluster schedule, retained
/// independently of its outcome.
#[derive(Debug)]
pub struct ClusterStatus {
    status: nervix_client_core::ClusterStatus,
    under_replicated_units: Vec<UnderReplicatedUnit>,
    json: String,
}

impl ClusterStatus {
    pub(crate) fn new(status: nervix_client_core::ClusterStatus) -> Self {
        let json = nervix_client_core::wire::cluster_status_json(&status);
        let under_replicated_units = status
            .under_replicated_units
            .iter()
            .cloned()
            .map(|unit| UnderReplicatedUnit { unit })
            .collect();
        Self {
            status,
            under_replicated_units,
            json,
        }
    }

    /// The node that answered.
    pub fn node(&self) -> &str {
        self.status.node.as_str()
    }

    /// The runtime revision whose graphs the node loaded last, or `None` while it has loaded none
    /// since it started and runs no graph.
    pub fn loaded_revision(&self) -> Option<u64> {
        self.status.graphs.loaded_revision
    }

    /// The newest revision whose graphs the node could not load, with the domain and the reason,
    /// or `None` when it loaded the graphs of the newest revision it installed.
    pub fn refused_graphs(&self) -> Option<&RefusedGraphs> {
        self.status.graphs.refused.as_ref()
    }

    /// Every scheduled unit that keeps replicated state and currently has fewer assigned replicas
    /// than the cluster asks for, in domain, node, and unit order.
    pub fn under_replicated_units(&self) -> &[UnderReplicatedUnit] {
        &self.under_replicated_units
    }

    pub fn json(&self) -> &str {
        &self.json
    }
}
