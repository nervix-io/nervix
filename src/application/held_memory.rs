//! Every live node's held memory, as `DESCRIBE CLUSTER` and `SHOW NODES` show it.
//!
//! Layer: control plane.
//! - **Owns.** Asking the live nodes for what their graphs hold when a command needs it, answering
//!   another node's request with this node's own figures, and the line a command prints for a
//!   node.
//! - **Depends on.** The interconnect's typed request, this node's executor and the vocabulary's
//!   held memory report.
//! - **Must not know.** How a node counts what its graphs hold, or which holder holds what.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "asks the live nodes for their held memory for a session command"
    )
)]

use std::collections::BTreeMap;

use nervix_interconnect::{DescribeHeldMemoryRequest, DescribeHeldMemoryResponse, Transport};
use nervix_models::{ClusterNodeName, NodeHeldMemory};

/// What each of `nodes` holds, each read when this call asks it and all asked at once: this node's
/// own figures from its executor, every other node's through the typed request. A node whose
/// request fails has the reason in place of figures. The request has no timer: a node that is
/// live answers, and one that leaves ends its request through the transport's liveness.
pub(in crate::application) async fn held_memory_of(
    nodes: impl IntoIterator<Item = ClusterNodeName>,
    local: &ClusterNodeName,
    interconnect: &Transport,
    runtime: &crate::runtime::Runtime,
) -> BTreeMap<ClusterNodeName, NodeHeldMemory> {
    futures_util::future::join_all(nodes.into_iter().map(|node| async move {
        if &node == local {
            let report = runtime.executor().held_memory().report();
            return (node, NodeHeldMemory::Reported(report));
        }
        let held = match interconnect.request(&node, DescribeHeldMemoryRequest).await {
            Ok(DescribeHeldMemoryResponse { report }) => NodeHeldMemory::Reported(report),
            // The reply's reporting boundary: the whole chain of contexts, on one line.
            Err(error) => NodeHeldMemory::Unavailable {
                reason: format!("{error:#}"),
            },
        };
        (node, held)
    }))
    .await
    .into_iter()
    .collect()
}

/// This node's answer to another node's request for its held memory.
pub(in crate::application) fn describe_local_held_memory(
    runtime: &crate::runtime::Runtime,
) -> DescribeHeldMemoryResponse {
    DescribeHeldMemoryResponse {
        report: runtime.executor().held_memory().report(),
    }
}

/// The line `DESCRIBE CLUSTER` and `SHOW NODES` print in a node's block for its held memory.
pub(in crate::application) fn held_memory_line(held: &NodeHeldMemory) -> String {
    format!("  held memory: {held}")
}

#[cfg(test)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::{HeldMemoryHolder, HeldMemoryLine, HeldMemoryReport, NodeHeldMemory};

    use super::held_memory_line;

    /// What an operator reads back from one `held memory:` line, as a script parsing the reply of
    /// `DESCRIBE CLUSTER` or `SHOW NODES` would.
    fn read_line(line: &str) -> NodeHeldMemory {
        let figures = line
            .strip_prefix("  held memory: ")
            .assured("the line opens with its label, indented in its node's block");
        if let Some(reason) = figures.strip_prefix("not available: ") {
            return NodeHeldMemory::Unavailable {
                reason: reason.to_string(),
            };
        }
        let mut fields = figures.split(' ');
        let total = fields
            .next()
            .and_then(|field| field.strip_prefix("total="))
            .assured("the total comes first")
            .parse::<u64>()
            .assured("the total is a byte count");
        let lines = fields
            .map(|field| {
                let (name, bytes) = field.split_once('=').assured("a line is holder=bytes");
                let holder = HeldMemoryHolder::ALL
                    .into_iter()
                    .find(|holder| holder.as_str() == name)
                    .assured("every line names a kind of holder");
                HeldMemoryLine {
                    holder,
                    bytes: bytes
                        .parse::<u64>()
                        .assured("a line's figure is a byte count"),
                }
            })
            .collect();
        NodeHeldMemory::Reported(HeldMemoryReport {
            total_bytes: total,
            lines,
        })
    }

    #[test]
    fn bolero_described_held_memory_reads_back_whole() {
        bolero::check!()
            .with_iterations(128)
            .with_max_len(256)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary =
                    nervix_arbitrary::Arbitrary::new(bytes, nervix_arbitrary::Domain::Vocabulary);
                let held = match arbitrary.node_held_memory() {
                    // A reason is one line of display text, as the answering node writes it.
                    NodeHeldMemory::Unavailable { reason } => NodeHeldMemory::Unavailable {
                        reason: reason.replace(['\n', '\r'], " "),
                    },
                    reported => reported,
                };
                let line = held_memory_line(&held);
                assert_eq!(line.lines().count(), 1, "one node's figures take one line");
                assert_eq!(read_line(&line), held);
            });
    }
}
