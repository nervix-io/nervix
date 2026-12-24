//! Host access to what a cluster status says of the node that answered it.
//!
//! Layer: edges.
//! - **Owns.** Retaining the verified status apart from its outcome, and its lossless JSON
//!   projection.
//! - **Depends on.** The Rust client's typed cluster status.
//! - **Must not know.** Command text, or how a node loads its graphs.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "retains host cluster statuses")
)]

use nervix_client_core::RefusedGraphs;

/// What a cluster status says of the node that answered it, retained independently of its outcome.
#[derive(Debug)]
pub struct ClusterStatus {
    status: nervix_client_core::ClusterStatus,
    json: String,
}

impl ClusterStatus {
    pub(crate) fn new(status: nervix_client_core::ClusterStatus) -> Self {
        let json = nervix_client_core::wire::cluster_status_json(&status);
        Self { status, json }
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

    pub fn json(&self) -> &str {
        &self.json
    }
}
