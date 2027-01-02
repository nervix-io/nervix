//! How senders wait for a relay across the cluster, for the relay's description.
//!
//! Layer: control plane.
//!
//! - **Owns.** Asking every live node how senders wait for a relay there, answering another node's
//!   question, and the lines a description shows for the answers.
//! - **Depends on.** The runtime's reading of a relay's waits, the typed request, the live nodes and
//!   the format of a metric line.
//! - **Must not know.** What a sender waits for, or how a node counts its waits.
//!
//! Senders wait on the node that owns a unit of the relay and on every node that sends to it. The
//! schedule names only the owners, so every live node is asked.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use error_stack::ResultExt as _;
use nervix_interconnect::{DescribeRelayWaitsRequest, DescribeRelayWaitsResponse};
use nervix_models::{DomainName, RelayName};

use crate::{
    application::{AppError, session_service::SessionServiceImpl},
    metrics::relay_wait_line,
};

impl SessionServiceImpl {
    /// The lines that show how senders wait for `relay` on each live node. A node that gives no
    /// answer has a line with the reason, and the description goes on without its figures.
    ///
    /// Every node is asked at once, and the request has no timer: a node that is live answers, and
    /// one that leaves ends its request through the transport's liveness.
    pub(super) async fn describe_relay_waits(
        &self,
        domain: &DomainName,
        relay: &RelayName,
    ) -> Vec<String> {
        let local = self.inner.consensus.local_node_id();
        let nodes = self.inner.cluster.live_node_ids().await;
        let answers = futures_util::future::join_all(nodes.into_iter().map(|node| async move {
            if &node == local {
                return (
                    node,
                    Ok(self.inner.runtime.describe_relay_waits(domain, relay)),
                );
            }
            let request = DescribeRelayWaitsRequest {
                domain: domain.clone(),
                relay: relay.clone(),
            };
            let answer = self.inner.interconnect.request(&node, request).await;
            let units = answer.map(|DescribeRelayWaitsResponse { units }| units);
            (node, units)
        }))
        .await;
        let mut lines = Vec::new();
        for (node, answer) in answers {
            match answer {
                Ok(units) => {
                    for waits in &units {
                        lines.push(format!("    {}", relay_wait_line(relay, &node, waits)));
                    }
                }
                // The reply's reporting boundary: the whole chain of contexts, on one line.
                Err(error) => lines.push(format!("    {node} did not answer: {error:#}")),
            }
        }
        if !lines.is_empty() {
            lines.insert(0, "  relay_waits:".to_string());
        }
        lines
    }

    /// Answers another node how senders wait for a relay on this one.
    pub(in crate::application) fn register_relay_waits_handler(
        &self,
    ) -> error_stack::Result<(), AppError> {
        let runtime = self.inner.runtime.clone();
        self.inner
            .interconnect
            .register_handler::<DescribeRelayWaitsRequest, _, _>(move |_context, request| {
                let DescribeRelayWaitsRequest { domain, relay } = request;
                let units = runtime.describe_relay_waits(&domain, &relay);
                async move { DescribeRelayWaitsResponse { units } }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)
    }
}
