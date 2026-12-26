//! Discarding a handoff or forced-recovery preparation that will not be committed.
//!
//! Layer: control plane.
//!
//! - **Owns.** The discard a coordinator owes each participant that prepared state or held
//!   confirmations for a planned handoff or a forced recovery that will not commit: one round to
//!   each participant, sent again whenever the link to it can carry the request. A participant
//!   whose state store fails the discard stops (see the shutdown chapter), so the discard waits
//!   for it to return and goes again; an answered failure no later send avoids ends the discard
//!   with a warning.
//! - **Depends on.** The interconnect's peer retry to reach each destination, committed membership
//!   to end a discard owed to a node that left, and the preparations in the parent module.
//! - **Must not know.** How the parent plans, captures, prepares or commits a handoff or a
//!   recovery.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use super::*;

impl SessionServiceImpl {
    /// Settles an uncertain forced-recovery publication before discarding every unpublished
    /// destination preparation and source confirmation hold.
    pub(super) async fn cleanup_forced_recovery_preparations(
        &self,
        tenure: &LeaderTenure,
        publication_uncertain: bool,
        mut attempts: Vec<(ClusterNodeName, RemotePrepareForcedOwnershipRecoveryRequest)>,
    ) {
        if publication_uncertain {
            // A failed publication can have committed before its answer was lost. An
            // authoritative barrier settles it before any participant discards its copies.
            if self.settle_proposed_move(tenure).await.is_none()
                || self.inner.consensus.observed_end_of(tenure).is_some()
            {
                // This node stopped, or another leadership followed whose reconciliation discards
                // this leader's unpublished holds.
                return;
            }
            let schedule = self.inner.consensus.current_schedule().await;
            let plan = match PlannedClusterRevision::of(&schedule) {
                Ok(plan) => plan,
                Err(error) => {
                    warn!(
                        error = %format_args!("{error:#}"),
                        "could not classify an uncertain forced-recovery publication"
                    );
                    return;
                }
            };
            attempts.retain(|(_, request)| {
                !plan.domains.get(&request.domain).is_some_and(|change| {
                    Runtime::forced_recovery_is_committed(request, &change.revision)
                })
            });
        }
        let mut discards = FuturesUnordered::new();
        for (participant, preparation) in &attempts {
            discards.push(self.discard_forced_recovery_preparation(participant, preparation));
        }
        while discards.next().await.is_some() {
            nervix_primitives::task::consume_budget().await;
        }
    }

    /// Discards `preparation` on `participant` (either its destination or a source replica holding
    /// confirmations). It ends once the participant answers, once committed membership no longer
    /// lists the participant, or once this node stops. A participant out of the live set is waited
    /// for until it returns. A new run of the participant does not end the discard: a restarted
    /// participant can still hold the rejected round's durable record or acknowledgement hold.
    pub(super) async fn discard_forced_recovery_preparation(
        &self,
        participant: &ClusterNodeName,
        preparation: &RemotePrepareForcedOwnershipRecoveryRequest,
    ) {
        let presence = CommittedMember {
            node: participant,
            transport: &self.inner.interconnect,
            consensus: &self.inner.consensus,
        };
        let owed = owed_request::deliver(&presence, &self.inner.drain_support_shutdown, || {
            self.send_forced_recovery_discard_round(participant, preparation)
        })
        .await;
        match owed {
            Owed::Answered(Ok(())) | Owed::Stopped => {}
            Owed::Answered(Err(error)) => warn!(
                domain = preparation.domain.as_str(),
                %participant,
                operation_id = preparation.operation_id,
                error = %format_args!("{error:#}"),
                "the participant refused to discard a forced-recovery preparation"
            ),
            Owed::Ended(error) => warn!(
                domain = preparation.domain.as_str(),
                %participant,
                operation_id = preparation.operation_id,
                error = %format_args!("{error:#}"),
                "a forced-recovery preparation discard ended unanswered: no later send avoids its \
                 failure"
            ),
            Owed::MemberLeft => debug!(
                domain = preparation.domain.as_str(),
                %participant,
                operation_id = preparation.operation_id,
                "a participant of a forced-recovery preparation left the cluster before it was \
                 discarded"
            ),
        }
    }

    /// One round of a forced-recovery preparation's discard: the discard goes again whenever the
    /// link to `participant` can carry it, until the participant answers it or the live set no
    /// longer lists it.
    pub(super) async fn send_forced_recovery_discard_round(
        &self,
        participant: &ClusterNodeName,
        preparation: &RemotePrepareForcedOwnershipRecoveryRequest,
    ) -> owed_request::Sent<OwnershipHandoffResult<()>, Report<nervix_interconnect::RequestError>>
    {
        if participant == self.inner.consensus.local_node_id() {
            return owed_request::Sent::Answered(
                self.discard_local_forced_ownership_recovery(preparation.clone())
                    .await,
            );
        }
        let answer = self
            .inner
            .interconnect
            .retry::<DiscardForcedOwnershipRecoveryRequest>(participant)
            .until_answered(|| {
                self.inner.interconnect.request(
                    participant,
                    DiscardForcedOwnershipRecoveryRequest {
                        preparation: preparation.clone(),
                    },
                )
            })
            .await;
        match answer {
            Ok(answer) => owed_request::Sent::Answered(
                answer.map_err(OwnershipHandoffError::of_remote_rejection),
            ),
            Err(error) => {
                if let Some(RetryEnd::MemberLeft) = RetryEnd::of(&error) {
                    return owed_request::Sent::MemberOut;
                }
                owed_request::Sent::Ended(error)
            }
        }
    }

    /// Discards the preparation of `moved` on `node`. It ends once the node answers, once committed
    /// membership no longer lists the node, or once this node stops. A node out of the live set is
    /// waited for until it returns. A new run of the node does not end the discard: a node keeps its
    /// handoff preparations across a restart.
    pub(super) async fn discard_handoff_preparation(
        &self,
        coordination: &CoordinationIdentity,
        operation_id: &str,
        domain: &DomainName,
        moved: &PlannedOwnershipMove,
        node: &ClusterNodeName,
    ) {
        let presence = CommittedMember {
            node,
            transport: &self.inner.interconnect,
            consensus: &self.inner.consensus,
        };
        let owed = owed_request::deliver(&presence, &self.inner.drain_support_shutdown, || {
            self.send_handoff_preparation_discard_round(
                coordination,
                operation_id,
                domain,
                moved,
                node,
            )
        })
        .await;
        match owed {
            Owed::Answered(Ok(())) | Owed::Stopped => {}
            Owed::Answered(Err(failure)) => warn!(
                domain = domain.as_str(),
                %node,
                %coordination,
                operation_id,
                %failure,
                "a node refused to discard a durable ownership handoff preparation"
            ),
            Owed::Ended(error) => warn!(
                domain = domain.as_str(),
                %node,
                %coordination,
                operation_id,
                error = %format_args!("{error:#}"),
                "a durable ownership handoff preparation discard ended unanswered: no later send \
                 avoids its failure"
            ),
            Owed::MemberLeft => debug!(
                domain = domain.as_str(),
                %node,
                %coordination,
                operation_id,
                "a node left the cluster before its durable ownership handoff preparation was \
                 discarded"
            ),
        }
    }

    /// One round of a handoff preparation's discard. This node discards its own preparation at once.
    /// Another node is asked to, and the request goes again whenever the link to that node can carry
    /// it, until the node answers it or the live set no longer lists it.
    pub(super) async fn send_handoff_preparation_discard_round(
        &self,
        coordination: &CoordinationIdentity,
        operation_id: &str,
        domain: &DomainName,
        moved: &PlannedOwnershipMove,
        node: &ClusterNodeName,
    ) -> owed_request::Sent<
        nervix_interconnect::OwnershipHandoffResponse<()>,
        Report<nervix_interconnect::RequestError>,
    > {
        if node == self.inner.consensus.local_node_id() {
            let discarded = self.inner.runtime.discard_prepared_ownership_handoff_state(
                coordination,
                operation_id,
                domain,
                &moved.entity,
                moved.unit,
            );
            return match discarded {
                Ok(()) => owed_request::Sent::Answered(Ok(())),
                Err(error) => owed_request::Sent::Answered(Err(
                    nervix_interconnect::OwnershipHandoffFailure::rejected(format!("{error:#}")),
                )),
            };
        }
        let request = RemoteDiscardOwnershipHandoffStateRequest {
            coordination: coordination.clone(),
            operation_id: operation_id.to_string(),
            domain: domain.clone(),
            unit: moved.unit,
            entity: moved.entity.clone(),
        };
        let answer = self
            .inner
            .interconnect
            .retry::<RemoteDiscardOwnershipHandoffStateRequest>(node)
            .until_answered(|| self.inner.interconnect.request(node, request.clone()))
            .await;
        match answer {
            Ok(answer) => owed_request::Sent::Answered(answer),
            Err(error) => {
                if let Some(RetryEnd::MemberLeft) = RetryEnd::of(&error) {
                    return owed_request::Sent::MemberOut;
                }
                owed_request::Sent::Ended(error)
            }
        }
    }
}
