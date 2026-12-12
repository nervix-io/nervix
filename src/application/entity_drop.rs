//! What the nodes discarded when they destroyed the entities a committed change dropped, as the
//! change's coordinator collects it and the statement's answer reports it.
//!
//! Layer: control plane.
//! - **Owns.** Answering the coordinator's drop report request only while it leads, collecting
//!   every live node's report of a change's runtime revision into the change's drop report, and the
//!   answer's text for each dropped entity of that report.
//! - **Depends on.** The drop report vocabulary and its wire contract, consensus leadership, cluster
//!   liveness and the runtime's drop ledger.
//! - **Must not know.** How a node destroys an entity or what each kind holds.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::collections::{BTreeMap, BTreeSet};

use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_interconnect::{
    HandlerRegistrationError, RelayMessageSpan, RemoteOperationFailure, RemoteOperationSubject,
    Transport,
    entity_drop::{DropReportAnswer, DropReportRequest},
};
use nervix_models::{
    ClusterNodeName, DiscardedWork, DiscardedWorkKind, DomainName, DropReport, ModelKind,
    ModelName, NodeRef,
};
use nervix_primitives::time::{Instant, sleep};

use crate::application::session_service::SessionServiceImpl;

fn not_from_the_leader(domain: &DomainName) -> RemoteOperationFailure {
    RemoteOperationFailure::failed(
        RemoteOperationSubject::domain(domain),
        "the drop report was asked by a node that is not the current leader".to_string(),
    )
}

/// The answer's clause for `entity`, which `report`'s change dropped.
pub(in crate::application) fn dropped_entity_text(report: &DropReport, entity: &NodeRef) -> String {
    let name = format!("{} '{}'", entity.kind.as_str(), entity.identifier.as_str());
    let mut items = Vec::new();
    if let Some(kinds) = report.entities.get(entity) {
        for (kind, count) in kinds {
            items.push(format!("{} ({count})", kind.describe()));
        }
    }
    let discarded = if items.is_empty() {
        "nothing".to_string()
    } else {
        items.join(", ")
    };
    let mut text = format!("{name} discarded {discarded}, state removed");
    if !report.unreported.is_empty() {
        let nodes = report
            .unreported
            .iter()
            .map(ClusterNodeName::as_str)
            .collect::<Vec<_>>()
            .join(", ");
        text.push_str(&format!(" (not reported by {nodes})"));
    }
    text
}

impl SessionServiceImpl {
    pub(in crate::application) fn register_entity_drop_handlers(
        &self,
        interconnect: &Transport,
    ) -> Result<(), Report<HandlerRegistrationError>> {
        let service = self.clone();
        interconnect.register_handler::<DropReportRequest, _, _>(move |context, request| {
            let service = service.clone();
            let peer = context.peer_node_id().clone();
            async move { service.handle_drop_report_request(&peer, request).await }
        })?;
        Ok(())
    }

    /// Answers what this node discarded for the requested domain and revisions, only to the
    /// current leader.
    pub(super) async fn handle_drop_report_request(
        &self,
        peer: &ClusterNodeName,
        request: DropReportRequest,
    ) -> Result<DropReportAnswer, RemoteOperationFailure> {
        if self.inner.consensus.current_leader().await.as_ref() != Some(peer) {
            return Err(not_from_the_leader(&request.domain));
        }
        Ok(self.inner.runtime.drop_report(
            &request.domain,
            request.revision,
            request.through_revision,
        ))
    }

    /// Collects what every live node discarded for the entities `dropped` of `domain` when it
    /// applied the runtime `revision` that dropped them. A node that has not applied it yet is
    /// asked again until the domain drain timeout passes; one that does not report by then, has
    /// left or restarted since is named as not reporting.
    pub(in crate::application) async fn collect_drop_report(
        &self,
        domain: &DomainName,
        revision: u64,
        through_revision: Option<u64>,
        dropped: &[NodeRef],
    ) -> DropReport {
        let mut report = DropReport::of(dropped.iter().cloned());
        let Ok(coordination) = self.inner.interconnect.next_coordination_identity() else {
            report.unreported.extend(self.cut_live_nodes().await);
            return report;
        };
        let deadline = Instant::now() + self.cluster_parameters().domain_drain_timeout();
        let mut waiting = self.cut_live_nodes().await;
        let mut relay_messages: BTreeMap<ModelName, Vec<RelayMessageSpan>> = BTreeMap::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            let live = self.cut_live_nodes().await;
            let mut still_waiting = BTreeSet::new();
            for node in waiting {
                nervix_primitives::task::consume_budget().await;
                if !live.contains(&node) {
                    report.unreported.insert(node);
                    continue;
                }
                let request = DropReportRequest {
                    coordination: coordination.clone(),
                    domain: domain.clone(),
                    revision,
                    through_revision,
                };
                let answer = if &node == self.inner.consensus.local_node_id() {
                    self.handle_drop_report_request(&node, request).await
                } else {
                    // The collection's deadline is the operation's ceiling, so it bounds each
                    // request too: a node that is live but does not answer by then is named as
                    // not reporting, as one that answers too late is.
                    let answered = self
                        .inner
                        .interconnect
                        .request_by(
                            &node,
                            request,
                            nervix_interconnect::ExchangeDeadline::OperationCeiling(deadline),
                        )
                        .await;
                    match answered {
                        Ok(answer) => answer,
                        Err(_) => {
                            still_waiting.insert(node);
                            continue;
                        }
                    }
                };
                match answer {
                    Ok(DropReportAnswer::Reported(discarded)) if discarded.is_well_formed() => {
                        for work in discarded.counts {
                            report.add(work);
                        }
                        for relay in discarded.relay_messages {
                            relay_messages
                                .entry(relay.relay)
                                .or_default()
                                .extend(relay.spans);
                        }
                    }
                    Ok(DropReportAnswer::Unknown | DropReportAnswer::Reported(_)) => {
                        report.unreported.insert(node);
                    }
                    Ok(DropReportAnswer::Pending) | Err(_) => {
                        still_waiting.insert(node);
                    }
                }
            }
            if still_waiting.is_empty() {
                break;
            }
            if Instant::now() >= deadline {
                report.unreported.extend(still_waiting);
                break;
            }
            waiting = still_waiting;
            nervix_primitives::expect_lint!(nervix::undeclared_timer, "The leader asks every node what it discarded until none answers Pending. https://app.clickup.com/t/86bd9gnh3", sleep(self.cluster_parameters().domain_drain_poll_interval())).await;
        }
        for (relay, mut spans) in relay_messages {
            RelayMessageSpan::coalesce(&mut spans);
            for span in spans {
                report.add(DiscardedWork {
                    entity_kind: ModelKind::Relay,
                    entity: relay.clone(),
                    kind: DiscardedWorkKind::RelayMessages,
                    items: span
                        .message_count()
                        .verified("the node reports were checked"),
                });
            }
        }
        report
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_models::{DiscardedWork, DiscardedWorkKind, ModelKind, ModelName};

    use super::*;

    fn named(name: &str) -> ModelName {
        ModelName::parse(name).assured("the test entity name is valid")
    }

    fn node(name: &str) -> ClusterNodeName {
        ClusterNodeName::parse(name).assured("the test node name is valid")
    }

    #[test]
    fn the_text_of_a_dropped_entity_is_read_from_its_report() {
        let emitter = NodeRef::new(ModelKind::Emitter, named("published"));
        let deduplicator = NodeRef::new(ModelKind::Deduplicator, named("dedup_txns"));
        let mut report = DropReport::of([emitter.clone(), deduplicator.clone()]);
        for (kind, items) in [
            (DiscardedWorkKind::UndeliveredRecords, 5),
            (DiscardedWorkKind::UnprocessedMessages, 1),
        ] {
            report.add(DiscardedWork {
                entity_kind: ModelKind::Emitter,
                entity: named("published"),
                kind,
                items,
            });
        }
        assert_eq!(
            dropped_entity_text(&report, &emitter),
            "emitter 'published' discarded undelivered records (5), unprocessed messages (1), \
             state removed"
        );

        report.unreported.insert(node("node-3"));
        assert_eq!(
            dropped_entity_text(&report, &deduplicator),
            "deduplicator 'dedup_txns' discarded nothing, state removed (not reported by node-3)"
        );
    }
}
