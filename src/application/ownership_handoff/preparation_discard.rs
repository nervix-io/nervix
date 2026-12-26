//! Discarding a handoff or forced-recovery preparation that will not be committed.
//!
//! Layer: control plane.
//!
//! - **Owns.** The discard a coordinator owes each destination that prepared state for a planned
//!   handoff or a forced recovery that will not commit: one round to each destination, sent again
//!   whenever the link to it can carry the request. A destination whose state store fails the
//!   discard stops (see the shutdown chapter), so the discard waits for it to return and goes
//!   again; an answered failure no later send avoids ends the discard with a warning.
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
    /// Discards `preparation` on its destination. It ends once the destination answers, once
    /// committed membership no longer lists the destination, or once this node stops. A destination
    /// out of the live set is waited for until it returns. A new run of the destination does not end
    /// the discard: a restarted destination can still hold the rejected round's durable record.
    pub(super) async fn discard_forced_recovery_preparation(
        &self,
        preparation: &RemotePrepareForcedOwnershipRecoveryRequest,
    ) {
        let presence = CommittedMember {
            node: &preparation.destination,
            transport: &self.inner.interconnect,
            consensus: &self.inner.consensus,
        };
        let owed = owed_request::deliver(&presence, &self.inner.drain_support_shutdown, || {
            self.send_forced_recovery_discard_round(preparation)
        })
        .await;
        match owed {
            Owed::Answered(Ok(())) | Owed::Stopped => {}
            Owed::Answered(Err(error)) => warn!(
                domain = preparation.domain.as_str(),
                destination = %preparation.destination,
                operation_id = preparation.operation_id,
                error = %format_args!("{error:#}"),
                "the destination refused to discard a forced-recovery preparation"
            ),
            Owed::Ended(error) => warn!(
                domain = preparation.domain.as_str(),
                destination = %preparation.destination,
                operation_id = preparation.operation_id,
                error = %format_args!("{error:#}"),
                "a forced-recovery preparation discard ended unanswered: no later send avoids its \
                 failure"
            ),
            Owed::MemberLeft => debug!(
                domain = preparation.domain.as_str(),
                destination = %preparation.destination,
                operation_id = preparation.operation_id,
                "the destination of a forced-recovery preparation left the cluster before it was \
                 discarded"
            ),
        }
    }

    /// One round of a forced-recovery preparation's discard: the discard goes again whenever the
    /// link to the destination can carry it, until the destination answers it or the live set no
    /// longer lists it.
    pub(super) async fn send_forced_recovery_discard_round(
        &self,
        preparation: &RemotePrepareForcedOwnershipRecoveryRequest,
    ) -> owed_request::Sent<OwnershipHandoffResult<()>, Report<nervix_interconnect::RequestError>>
    {
        let destination = &preparation.destination;
        if destination == self.inner.consensus.local_node_id() {
            return owed_request::Sent::Answered(
                self.discard_local_forced_ownership_recovery(preparation.clone())
                    .await,
            );
        }
        let answer = self
            .inner
            .interconnect
            .retry::<DiscardForcedOwnershipRecoveryRequest>(destination)
            .until_answered(|| {
                self.inner.interconnect.request(
                    destination,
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
