//! The counters of the rows statements change on this node.
//!
//! Layer: data plane.
//! - **Owns.** Which graph nodes of an installed revision keep counters, for as long as this node
//!   has the revision; and finding a graph node's counters for a finished change or an observer.
//! - **Depends on.** The installed revision and the node's metric store.
//! - **Must not know.** How a change ran, who asked for it, or how a metric is rendered.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_models::{DomainName, NodeRef};
use nervix_primitives::sync::Arc;

use crate::{
    metrics::{ChangedRows, NodeStateChanges, RuntimeMetrics},
    runtime::{ExecutionRevision, HashMap, RemoteDispatcher, Runtime},
};

/// The counters of every graph node of an installed revision that keeps a table statements can
/// change. The revision that replaces it resolves the same counters while this one still holds
/// them, so a graph node counts on for as long as this node has it.
#[derive(Clone, Default)]
pub(crate) struct StateChangeCounters {
    nodes: Arc<HashMap<NodeRef, NodeStateChanges>>,
}

impl StateChangeCounters {
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "binds every node's retained counters once")
    )]
    pub(in crate::runtime) fn resolve(
        metrics: &RuntimeMetrics,
        domain: &DomainName,
        revision: &ExecutionRevision,
    ) -> Self {
        let mut nodes = HashMap::default();
        for node in revision.nodes.keys() {
            let changeable = node
                .kind
                .state_tables()
                .any(|table| !table.accepted_changes().is_empty());
            if changeable {
                nodes.insert(node.clone(), metrics.node_state_changes(domain, node));
            }
        }
        Self {
            nodes: Arc::new(nodes),
        }
    }
}

impl Runtime {
    /// Counts the rows a statement changed here in the state `node` keeps. A graph node this node
    /// no longer has took its counters along.
    pub(crate) fn count_state_change(
        &self,
        domain: &DomainName,
        node: &NodeRef,
        changed: ChangedRows,
    ) {
        if let Some(counters) = self.state_change_counters(domain, node) {
            counters.count(changed);
        }
    }

    /// The `DESCRIBE` lines of the rows statements changed here in the state `node` keeps.
    pub(in crate::runtime) fn describe_state_changes(
        &self,
        domain: &DomainName,
        node: &NodeRef,
    ) -> Vec<String> {
        let Some(counters) = self.state_change_counters(domain, node) else {
            return Vec::new();
        };
        let dispatcher = self.inner.remote_dispatcher.load();
        counters.describe_lines(dispatcher.as_deref().map(RemoteDispatcher::local_node_id))
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "a finished statement and DESCRIBE each look a graph node's counters up once"
        )
    )]
    fn state_change_counters(
        &self,
        domain: &DomainName,
        node: &NodeRef,
    ) -> Option<NodeStateChanges> {
        let execution = self.inner.executions.get(domain)?;
        execution.routing.state_changes.nodes.get(node).cloned()
    }
}
