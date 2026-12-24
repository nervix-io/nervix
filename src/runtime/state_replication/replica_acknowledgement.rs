//! Layer: data plane.
//! Owns: telling the owner of a replicated state which copy of it this replica holds, until the
//! owner takes that, also when membership drops the owner before it does.
//! May depend on: the interconnect dispatcher, what membership says of the owner, and the state
//! store, whose durability an acknowledgement promises.
//! Must not know: how a replica fetches or installs a copy, what a copy holds, what the owner does
//! with an acknowledgement, or the readiness protocol.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a replica acknowledges every copy it takes from its owner"
    )
)]

use std::future::Future;

use nervix_models::CheckpointRevision;

use super::*;
use crate::runtime::{relay_interaction::wait_for_shutdown, remote_dispatch::RemoteDispatchError};

#[cfg(all(test, feature = "testing"))]
#[path = "replica_acknowledgement_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "replica_acknowledgement_shuttle_tests.rs"]
mod shuttle_tests;

/// The acknowledgement of one copy, on its way from the replica that holds it to the owner of the
/// state.
struct ReplicaAcknowledgement {
    /// The revision of the copy.
    revision: CheckpointRevision,
}

impl ReplicaAcknowledgement {
    /// Send the acknowledgement until the owner takes it.
    ///
    /// `send` gives up when membership drops the owner. The owner still needs the acknowledgement
    /// then: it offers each checkpoint once, and it may wait for this very answer before it has a
    /// newer one to offer. So the acknowledgement waits for `owner_returned` and sets out again,
    /// for the revision `newest` names after the one the owner missed. It names none once this node
    /// copies the state for that owner no more, and then nothing is left to acknowledge. No timer
    /// is armed: membership wakes the wait, and each further send follows a change of membership.
    ///
    /// `stopped` ends only that wait. A send to an owner that is still a member runs to its end.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the send to the owner, the wait for its return and the \
                      read of what the replica holds; each is analysed where it is written"
        )
    )]
    async fn until_delivered<Sent, Returned, Newest>(
        self,
        mut send: impl FnMut(CheckpointRevision) -> Sent,
        mut owner_returned: impl FnMut() -> Returned,
        mut newest: impl FnMut(CheckpointRevision) -> Newest,
        stopped: impl Future<Output = ()>,
    ) -> Result<(), Report<RemoteDispatchError>>
    where
        Sent: Future<Output = Result<(), Report<RemoteDispatchError>>>,
        Returned: Future<Output = ()>,
        Newest: Future<Output = Option<CheckpointRevision>>,
    {
        tokio::pin!(stopped);
        let mut revision = self.revision;
        loop {
            nervix_primitives::task::consume_budget().await;
            let Err(undelivered) = send(revision).await else {
                return Ok(());
            };
            if !matches!(
                undelivered.current_context(),
                RemoteDispatchError::TargetLeft { .. }
            ) {
                return Err(undelivered);
            }
            debug!(
                error = %format_args!("{undelivered:#}"),
                "the acknowledgement of a replicated checkpoint waits until the owner is back"
            );
            nervix_primitives::select! {
                biased;
                () = &mut stopped => return Ok(()),
                () = owner_returned() => {}
            }
            let Some(held) = newest(revision).await else {
                return Ok(());
            };
            revision = held;
        }
    }
}

/// Resolves once the replica task `shutdown` belongs to is told to stop.
///
/// The task's own receiver does not see the change here. It finds it at the head of the task's
/// loop, which is where the task ends.
pub(in crate::runtime) async fn replica_told_to_stop(shutdown: &watch::Receiver<bool>) {
    wait_for_shutdown(&mut shutdown.clone()).await;
}

impl Runtime {
    /// Tell `owner` that this replica holds revision `revision` of the state `placement` places.
    /// Returns once the owner took that, or once nothing can tell it any more.
    ///
    /// An owner that membership drops first is told as soon as it is back, of the newest revision
    /// `held` reports by then. It reports none once this node's assignment as a replica of that
    /// owner was replaced. `stopped` resolves when the replica is told to stop, which ends the wait
    /// for an owner that is away.
    ///
    /// Every kind of replicated state is acknowledged here. An acknowledgement that arrives twice
    /// or late changes nothing: the owner keeps the highest revision each replica reported.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the read of the revision it holds and \
                                   the end of its replica task")
    )]
    pub(in crate::runtime) async fn acknowledge_replica_copy(
        &self,
        owner: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        revision: CheckpointRevision,
        held: impl Fn() -> Option<CheckpointRevision>,
        stopped: impl Future<Output = ()>,
    ) {
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return;
        };
        let acknowledged = ReplicaAcknowledgement { revision }
            .until_delivered(
                |revision| {
                    self.send_replica_acknowledgement(&dispatcher, owner, placement, revision)
                },
                || dispatcher.target_returned(owner),
                |missed| {
                    let held = held();
                    async move { Some(self.newest_durable_copy(missed, held?).await) }
                },
                stopped,
            )
            .await;
        if let Err(error) = acknowledged {
            warn!(
                destination = %owner,
                %placement,
                error = %format_args!("{error:#}"),
                "failed to acknowledge replicated runtime state checkpoint"
            );
        }
    }

    /// Send one acknowledgement for as long as membership keeps the owner.
    async fn send_replica_acknowledgement(
        &self,
        dispatcher: &RemoteDispatcher,
        owner: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        revision: CheckpointRevision,
    ) -> Result<(), Report<RemoteDispatchError>> {
        let replica = dispatcher.local_node_id();
        self.inner
            .fault_injection
            .hold_replica_acknowledgement_if_armed(replica, owner)
            .await;
        let sent = dispatcher
            .dispatch(
                owner,
                Envelope::Control(nervix_interconnect::ControlEnvelope::StateReplicationAck(
                    nervix_interconnect::StateReplicationAck {
                        placement: placement.to_remote(),
                        lineage: revision.lineage,
                        lsm: revision.lsm,
                    },
                )),
            )
            .await;
        if sent.is_err() {
            self.inner
                .fault_injection
                .observe_undelivered_replica_acknowledgement(replica, owner);
        }
        sent
    }

    /// The revision to acknowledge once the owner that missed `missed` is back: `held`, what this
    /// replica holds by then, when that is newer, and `missed` otherwise.
    ///
    /// An acknowledgement promises that the copy survives this node. A replica can hold a branch
    /// lifecycle it read from its store before a synchronization covered it, so stable storage
    /// confirms a newer revision first. Where it does not, `missed` stands, which was already
    /// durable when it first set out.
    async fn newest_durable_copy(
        &self,
        missed: CheckpointRevision,
        held: CheckpointRevision,
    ) -> CheckpointRevision {
        if held <= missed {
            return missed;
        }
        let Some(store) = self.inner.state_store.as_ref() else {
            return held;
        };
        if let Err(error) = store.synchronize().await {
            warn!(
                error = %format_args!("{error:#}"),
                "acknowledging an older replicated checkpoint, as stable storage did not confirm \
                 the newest one"
            );
            return missed;
        }
        held
    }
}
