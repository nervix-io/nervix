//! What the cluster status says of the node that answered it, beside its text.
//!
//! Layer: vocabulary.
//! - **Owns.** The typed result of `SHOW CLUSTER STATUS`: the node that answered, the committed
//!   graphs it loaded, and the newer revision whose graphs it could not load.
//! - **Depends on.** Node and domain names, and serialization primitives.
//! - **Must not know.** How a node builds a graph, or how a client shows the status.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use serde::Serialize;

use crate::{ClusterNodeName, DomainName};

/// The typed result of `SHOW CLUSTER STATUS`. It describes the node that answered; what the status
/// says of the cluster is in the text of its message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ClusterStatus {
    /// The node that answered.
    #[cfg_attr(
        nervix_lint,
        nervix::identity(node, reason = "the node that answered the status request")
    )]
    pub node: ClusterNodeName,
    /// The committed graphs that node loaded.
    pub graphs: NodeGraphs,
}

/// The committed graphs one node loaded since it started.
///
/// A node loads the graphs of every domain of one committed revision together, so one domain that
/// does not build keeps the node from loading any graph of that revision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct NodeGraphs {
    /// The runtime revision whose graphs the node loaded last. Absent until it loads its first
    /// ones: the node runs no graph.
    pub loaded_revision: Option<u64>,
    /// The newest revision whose graphs the node could not load, until it loads the graphs of that
    /// revision or of a later one.
    pub refused: Option<RefusedGraphs>,
}

/// A committed revision whose graphs a node could not load, and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RefusedGraphs {
    /// The runtime revision.
    pub revision: u64,
    /// The first domain, in name order, whose entities do not build into a graph on the node.
    pub domain: DomainName,
    /// Why they do not, as the node describes it. It names entities of the domain, never the
    /// records they carry.
    pub reason: String,
}
