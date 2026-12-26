//! Keeping an ingestor's records moving on every cluster node that can hold them, while a hold
//! waits until they are finished or a rehearsal of one does.
//!
//! Layer: control plane.
//! - **Owns.** Asking each cluster node a hold's record carriers name to deliver what its graph
//!   nodes hold, for as long as a participant's newest reading shows it waiting for
//!   acknowledgements, and answering that question on this node.
//! - **Depends on.** The drain exchange, the record carriers the registry decided, leadership, and
//!   the runtime's held question about named graph nodes.
//! - **Must not know.** How a graph node is flushed, or which of the rows it holds are the
//!   ingestor's.
//!
//! A participant of a hold drains its own part, and an ingestor's part is drained once its records
//! are finished. Another cluster node can hold one of them, for an hour when its graph node collects
//! for an hour, and that node runs nothing the hold covers. So the coordinator asks it to deliver
//! instead. The question stands until no participant waits for acknowledgements any more, because a
//! record can reach the node after the node delivered everything it held, sent on by another node's
//! flush. The asked node fences and freezes nothing, and the hold waits for no answer of its own:
//! only the participants' readings end the drain.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "coordinates what other cluster nodes deliver while a hold drains"
    )
)]

use std::{collections::BTreeSet, convert::Infallible};

use futures_util::{StreamExt as _, future::BoxFuture, stream::FuturesUnordered};
use nervix_interconnect::{RecordDeliveryRequest, RemoteOperationFailure};
use nervix_models::{ClusterNodeName, DomainName, NodeRef};
use nervix_primitives::sync::watch;

use super::{AskAgain, UnansweredDrain};
use crate::{application::session_service::SessionServiceImpl, registry::RecordCarriers};

/// A carrier's question that ended, which a standing question does only without an answer.
struct EndedDelivery<'a> {
    carrier: &'a ClusterNodeName,
    graph_nodes: &'a BTreeSet<NodeRef>,
    unanswered: UnansweredDrain,
}

/// The participants of a hold whose newest reading shows them waiting for acknowledgements.
pub(super) type WaitingParticipants = BTreeSet<ClusterNodeName>;

/// Runs the delivery `deliver` starts for as long as `waiting` names a participant, drops it once
/// `waiting` names none, and starts another when one waits again.
async fn while_a_participant_waits<Delivery>(
    mut waiting: watch::Receiver<WaitingParticipants>,
    mut deliver: impl FnMut() -> Delivery,
) -> Infallible
where
    Delivery: Future<Output = Infallible>,
{
    loop {
        nervix_primitives::task::consume_budget().await;
        let waits = waiting.wait_for(|participants| !participants.is_empty());
        if waits.await.is_err() {
            break;
        }
        let finished = nervix_primitives::select! {
            biased;
            finished = waiting.wait_for(BTreeSet::is_empty) => finished.is_ok(),
            never = deliver() => match never {},
        };
        if !finished {
            break;
        }
    }
    // The drain that announces the participants ended, and drops this wait with it.
    std::future::pending().await
}

impl SessionServiceImpl {
    /// Has every cluster node of `carriers` deliver the rows its graph nodes hold in `domain`
    /// whenever `waiting` names a participant, until the caller drops this future with its drain.
    pub(super) async fn deliver_unfinished_records(
        &self,
        domain: &DomainName,
        carriers: &RecordCarriers,
        waiting: watch::Receiver<WaitingParticipants>,
    ) -> Infallible {
        while_a_participant_waits(waiting, || self.ask_every_record_carrier(domain, carriers)).await
    }

    /// Asks every cluster node of `carriers` at once to deliver the rows its graph nodes hold in
    /// `domain`, and again once it can answer whenever its question ends: when the node returns, or
    /// when the run that failed ended. Dropping the future withdraws every question.
    pub(in crate::application) async fn ask_every_record_carrier(
        &self,
        domain: &DomainName,
        carriers: &RecordCarriers,
    ) -> Infallible {
        let mut questions = FuturesUnordered::new();
        for (carrier, graph_nodes) in carriers.iter() {
            questions.push(self.ask_record_carrier(carrier, domain, graph_nodes, AskAgain::Now));
        }
        while let Some(EndedDelivery {
            carrier,
            graph_nodes,
            unanswered,
        }) = questions.next().await
        {
            nervix_primitives::task::consume_budget().await;
            tracing::debug!(
                domain = domain.as_str(), %carrier,
                error = %format_args!("{:#}", unanswered.report),
                "a record carrier's question ended; it is asked again once it can answer"
            );
            questions.push(self.ask_record_carrier(
                carrier,
                domain,
                graph_nodes,
                unanswered.ask_again,
            ));
        }
        // A question that ends is asked again, so none is left only when no cluster node was named.
        std::future::pending().await
    }

    /// Asks `carrier`, once `ask_again` allows, to deliver the rows `graph_nodes` hold on it.
    fn ask_record_carrier<'a>(
        &'a self,
        carrier: &'a ClusterNodeName,
        domain: &'a DomainName,
        graph_nodes: &'a BTreeSet<NodeRef>,
        ask_again: AskAgain,
    ) -> BoxFuture<'a, EndedDelivery<'a>> {
        Box::pin(async move {
            ask_again.wait(&self.inner.interconnect, carrier).await;
            if carrier == self.inner.consensus.local_node_id() {
                match self
                    .inner
                    .runtime
                    .deliver_rows_of(domain, graph_nodes)
                    .await {}
            }
            let asked = self
                .ask_peer_drain(
                    carrier,
                    |coordination| RecordDeliveryRequest {
                        coordination,
                        domain: domain.clone(),
                        graph_nodes: graph_nodes.iter().cloned().collect(),
                    },
                    |announced: Infallible| match announced {},
                )
                .await;
            let Err(unanswered) = asked.answer;
            EndedDelivery {
                carrier,
                graph_nodes,
                unanswered,
            }
        })
    }

    /// Delivers, for a peer that coordinates a hold, the rows this node holds in the graph nodes
    /// `request` names until the peer withdraws the question. Only the leader coordinates a hold,
    /// so only its question is held.
    pub(super) async fn answer_record_delivery(
        &self,
        request: RecordDeliveryRequest,
    ) -> Result<Infallible, RemoteOperationFailure> {
        let RecordDeliveryRequest {
            coordination,
            domain,
            graph_nodes,
        } = request;
        self.wait_for_leading_coordinator(coordination.coordinator(), &domain)
            .await?;
        let graph_nodes = graph_nodes.into_iter().collect::<BTreeSet<_>>();
        tracing::debug!(
            %coordination, %domain,
            graph_nodes = graph_nodes.len(),
            "delivering the records another node's hold waits for"
        );
        match self
            .inner
            .runtime
            .deliver_rows_of(&domain, &graph_nodes)
            .await {}
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::cell::Cell;

    use super::*;
    use crate::application::test_fixtures::named;

    /// A delivery under way, until it is dropped.
    struct UnderWay<'a>(&'a Cell<usize>);

    impl Drop for UnderWay<'_> {
        fn drop(&mut self) {
            self.0.set(self.0.get() - 1);
        }
    }

    #[nervix_primitives::test]
    async fn carriers_deliver_only_while_a_participant_waits_for_acknowledgements() {
        let (waiting, waited) = watch::channel(WaitingParticipants::new());
        let [first, second] = ["first", "second"].map(named::<ClusterNodeName>);
        let started = Cell::new(0_usize);
        let under_way = Cell::new(0_usize);
        let mut delivering = std::pin::pin!(while_a_participant_waits(waited, || {
            started.set(started.get() + 1);
            under_way.set(under_way.get() + 1);
            let delivery = UnderWay(&under_way);
            async move {
                let _until_dropped = delivery;
                std::future::pending::<Infallible>().await
            }
        }));

        assert!(futures_util::poll!(delivering.as_mut()).is_pending());
        assert_eq!(started.get(), 0, "no participant waits yet");

        waiting.send_modify(|participants| {
            participants.insert(first.clone());
        });
        assert!(futures_util::poll!(delivering.as_mut()).is_pending());
        assert_eq!((started.get(), under_way.get()), (1, 1));

        waiting.send_modify(|participants| {
            participants.insert(second.clone());
        });
        waiting.send_modify(|participants| {
            participants.remove(&first);
        });
        assert!(futures_util::poll!(delivering.as_mut()).is_pending());
        assert_eq!(
            (started.get(), under_way.get()),
            (1, 1),
            "the delivery goes on while any participant waits"
        );

        waiting.send_modify(|participants| {
            participants.remove(&second);
        });
        assert!(futures_util::poll!(delivering.as_mut()).is_pending());
        assert_eq!(
            (started.get(), under_way.get()),
            (1, 0),
            "nothing is asked once the records are finished"
        );

        waiting.send_modify(|participants| {
            participants.insert(second);
        });
        assert!(futures_util::poll!(delivering.as_mut()).is_pending());
        assert_eq!((started.get(), under_way.get()), (2, 1));

        drop(waiting);
        assert!(futures_util::poll!(delivering.as_mut()).is_pending());
        assert_eq!(
            (started.get(), under_way.get()),
            (2, 0),
            "a drain that ended while a participant waited starts no other delivery"
        );
    }
}
