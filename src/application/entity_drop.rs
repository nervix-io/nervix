//! What the nodes discarded when they destroyed the entities a committed change dropped, as the
//! change's coordinator collects it and the statement's answer reports it.
//!
//! Layer: control plane.
//! - **Owns.** Answering the coordinator's drop report question once this node observes it
//!   leading and applied the drop, collecting every live node's report of a change's runtime
//!   revision into the change's drop report, and the answer's text for each dropped entity of that
//!   report.
//! - **Depends on.** The drop report vocabulary and its wire contract, the drain exchange that
//!   carries the question, consensus leadership, cluster liveness and the runtime's drop ledger.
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
use futures_util::{StreamExt as _, future::BoxFuture, stream::FuturesUnordered};
use meticulous::OptionExt as _;
use nervix_interconnect::{
    RelayMessageSpan, RemoteOperationFailure,
    entity_drop::{DropReportAnswer, DropReportRequest},
};
use nervix_models::{
    ClusterNodeName, DiscardedWork, DiscardedWorkKind, DomainName, DropReport, ModelKind,
    ModelName, NodeRef,
};
use nervix_primitives::time::{Instant, sleep_until};

use crate::application::{
    entity_gate::{AskAgain, DrainAskError, UnansweredDrain},
    session_service::SessionServiceImpl,
};

/// A node's answer to the drop report question.
struct NodeDropAnswer<'a> {
    node: &'a ClusterNodeName,
    answer: Result<DropReportAnswer, UnansweredDrain>,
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
    /// Answers what this node discarded for `domain` from `revision` through the optional end,
    /// once this node observes `coordinator` leading and applied `revision`: the question waits for
    /// both rather than being refused or answered from an older state.
    pub(in crate::application) async fn answer_drop_report(
        &self,
        coordinator: &ClusterNodeName,
        domain: &DomainName,
        revision: u64,
        through_revision: Option<u64>,
    ) -> Result<DropReportAnswer, RemoteOperationFailure> {
        self.wait_for_leading_coordinator(coordinator, domain)
            .await?;
        Ok(self
            .inner
            .runtime
            .drop_report_once_applied(domain, revision, through_revision)
            .await)
    }

    /// Collects what every live node discarded for the entities `dropped` of `domain` when it
    /// applied the runtime `revision` that dropped them. Every node is asked once, all at once,
    /// and answers once it applied the revision. A node that left, one whose run applied the
    /// revision no more, and one that has not answered when the domain drain timeout passes are
    /// named as not reporting.
    pub(in crate::application) async fn collect_drop_report(
        &self,
        domain: &DomainName,
        revision: u64,
        through_revision: Option<u64>,
        dropped: &[NodeRef],
    ) -> DropReport {
        let mut report = DropReport::of(dropped.iter().cloned());
        let nodes = self.cut_live_nodes().await;
        let deadline = Instant::now() + self.cluster_parameters().domain_drain_timeout();
        let mut waiting = nodes.iter().collect::<BTreeSet<_>>();
        let mut relay_messages: BTreeMap<ModelName, Vec<RelayMessageSpan>> = BTreeMap::new();
        let mut questions = nodes
            .iter()
            .map(|node| {
                self.ask_drop_report(node, domain, revision, through_revision, AskAgain::Now)
            })
            .collect::<FuturesUnordered<_>>();
        // The collection's deadline is the operation's ceiling, so it bounds every question too:
        // a node that is live but has not answered by then is named as not reporting, as one that
        // answers too late is.
        let ceiling = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the collection of a drop's reports by the domain drain timeout",
            sleep_until(deadline)
        );
        tokio::pin!(ceiling);
        loop {
            nervix_primitives::task::consume_budget().await;
            let answered = nervix_primitives::select! {
                biased;
                () = &mut ceiling => break,
                answered = questions.next() => answered,
            };
            let Some(NodeDropAnswer { node, answer }) = answered else {
                break;
            };
            match answer {
                Ok(DropReportAnswer::Reported(discarded)) if discarded.is_well_formed() => {
                    waiting.remove(node);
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
                    waiting.remove(node);
                    report.unreported.insert(node.clone());
                }
                // What a node that left discarded left with it.
                Err(ended) if ended.ask_again == AskAgain::OnceLive => {
                    waiting.remove(node);
                    report.unreported.insert(node.clone());
                }
                Err(ended) => {
                    tracing::debug!(
                        domain = domain.as_str(), %node,
                        error = %format_args!("{:#}", ended.report),
                        "a drop report question ended without an answer"
                    );
                    questions.push(self.ask_drop_report(
                        node,
                        domain,
                        revision,
                        through_revision,
                        ended.ask_again,
                    ));
                }
            }
        }
        report.unreported.extend(waiting.into_iter().cloned());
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

    /// Asks `node`, once `ask_again` allows, what it discarded for the drop.
    fn ask_drop_report<'a>(
        &'a self,
        node: &'a ClusterNodeName,
        domain: &'a DomainName,
        revision: u64,
        through_revision: Option<u64>,
        ask_again: AskAgain,
    ) -> BoxFuture<'a, NodeDropAnswer<'a>> {
        Box::pin(async move {
            ask_again.wait(&self.inner.interconnect, node).await;
            let answer = if node == self.inner.consensus.local_node_id() {
                self.answer_drop_report(node, domain, revision, through_revision)
                    .await
                    .map_err(|failure| UnansweredDrain {
                        report: Report::new(DrainAskError::Refused {
                            node: node.clone(),
                            failure,
                        }),
                        ask_again: AskAgain::AfterRunEnds(None),
                    })
            } else {
                self.ask_peer_drain(
                    node,
                    |coordination| DropReportRequest {
                        coordination,
                        domain: domain.clone(),
                        revision,
                        through_revision,
                    },
                    |_| {},
                )
                .await
                .answer
            };
            NodeDropAnswer { node, answer }
        })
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
