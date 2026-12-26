//! A relay owner's hand-on of one batch: to this node's audiences at once, and to the batch's
//! remote consumers once it holds each destination's delivery channel, on a task of its own.
//!
//! Layer: data plane.
//!
//! - **Owns.** Taking a batch's remote delivery channels in the order its owner buffer holds the
//!   batches, the delivery that keeps the batch's hand-on permits and the owner's count of it until
//!   the remote consumers admitted it, and what follows the batch's whole fan-out.
//! - **Depends on.** The relay boundary's services, its remote consumer channels and the owner's
//!   branch state.
//! - **Must not know.** Plexus text, transactions, consensus operations, or connector internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "relay membership and channel installation establish retained branch and \
                  delivery handles"
    )
)]

use super::*;

/// What handing a batch on to this node's audiences left to do.
pub(super) enum OwnerHandOn {
    /// The batch was handed on, or refused, here, and nothing of it is on its way.
    Done(RelayDispatchResult),
    /// The batch still goes to the remote consumers whose delivery channels the hand-on took.
    Remote(RemoteHandOn),
}

/// A batch's delivery to the remote consumers of its unit, once its hand-on took the delivery
/// channel of each destination. It keeps the batch's hand-on permits until those consumers
/// admitted the batch, so a fence that waits for the relay's hand-on waits for this delivery.
pub(super) struct RemoteHandOn {
    domain: DomainName,
    unit: Unit,
    _permits: OwnerHandOnPermits,
    channels: RemoteDeliveryChannels,
    executor: Executor,
}

/// What handing a batch of the owner buffer on left to do.
pub(super) enum RelayOwnerBatchHandOn {
    /// Nothing of the batch is on its way any more.
    Done(RelayDispatchResult),
    /// The batch still goes to remote consumers.
    Remote(RelayOwnerRemoteHandOn),
}

/// A batch of the owner buffer, of a branch the partition holds or of unparametrized work, on its
/// way to remote consumers.
pub(super) struct RelayOwnerRemoteHandOn {
    remote: RemoteHandOn,
    /// The shares of the batch's rows that a unit whose state was left behind refuses once every
    /// reader has the batch.
    refused: Option<Vec<AckSet>>,
}

impl RelayOwnerRemoteHandOn {
    /// Delivers `batch` to its remote consumers and finishes its fan-out.
    pub(super) async fn deliver(
        self,
        runtime: &Runtime,
        services: &RelayBoundaryServices,
        batch: &RelayRecordBatch,
    ) -> RelayDispatchResult {
        let Self { remote, refused } = self;
        let domain = remote.domain.clone();
        let result = remote.deliver(services, batch).await;
        runtime.finish_owner_batch(&domain, services, batch, false, refused);
        result
    }
}

/// One delivery of the owner's to remote consumers, on a task of its own.
pub(super) struct RelayOwnerDelivery;

impl RelayOwnerDelivery {
    /// Delivers `batch` and keeps `completion`, the owner's count of the batch, until it ends, so
    /// a drain sees the batch while it is on its way.
    pub(super) async fn run(
        remote: RelayOwnerRemoteHandOn,
        runtime: Runtime,
        services: Arc<RelayBoundaryServices>,
        batch: RelayRecordBatch,
        completion: RelayOwnerBatchCompletion,
    ) {
        remote.deliver(&runtime, &services, &batch).await.discarded(
            "the batch is acknowledged inside the fanout, and the owner task has no second \
             consumer for a rejected copy",
        );
        drop(completion);
    }
}

impl RemoteHandOn {
    /// Delivers `batch`, the batch whose channels this hand-on took, and then answers the owner's
    /// share of it, as the owner's fan-out does once every audience has the batch.
    pub(super) async fn deliver(
        self,
        services: &RelayBoundaryServices,
        batch: &RelayRecordBatch,
    ) -> RelayDispatchResult {
        let Self {
            domain,
            unit,
            _permits,
            channels,
            executor,
        } = self;
        let result = services
            .deliver_through_channels(&domain, unit, batch, channels, &executor)
            .await;
        batch.ack_success();
        result
    }
}

/// The relay unit whose owner is handing a batch on.
pub(super) struct OwnerHandOnUnit<'a> {
    pub(super) domain: &'a DomainName,
    pub(super) relay: &'a RelayName,
    pub(super) unit: Unit,
}

impl RelayBoundaryServices {
    /// Hands `batch` on to this node's subscriptions and runtime consumers, and takes the delivery
    /// channel of each remote consumer destination of its unit, in the order the destinations are
    /// listed. A later batch of the same branch therefore reaches each destination after this one,
    /// whenever the delivery to the remote consumers runs.
    pub(super) async fn hand_owner_batch_on(
        &self,
        target: OwnerHandOnUnit<'_>,
        batch: &RelayRecordBatch,
        fault_injection: &ConfiguredFaultInjection,
        orders: &watch::Receiver<RelayOwnerOrder>,
        executor: &Executor,
    ) -> OwnerHandOn {
        let OwnerHandOnUnit {
            domain,
            relay,
            unit,
        } = target;
        fault_injection
            .pause_owner_relay_fanout_if_armed(domain)
            .await;
        fault_injection
            .pause_owner_relay_partition_fanout_if_armed(domain, relay, unit)
            .await;
        let permits = nervix_primitives::select! {
            biased;
            permits = self.acquire_owner_hand_on(unit) => permits,
            permits = self.acquire_ordered_hand_on(unit, orders) => permits,
        };
        self.fanout_local_subscriptions(batch).await;
        self.fanout_remote_subscriptions(domain, relay, unit, batch)
            .await;
        if let Err(failed) = self.dispatch_local_runtime_consumers(unit, batch).await {
            batch.ack_success();
            return OwnerHandOn::Done(Err(failed));
        }
        let Some(channels) = self.take_remote_delivery_channels(unit, batch).await else {
            batch.ack_success();
            return OwnerHandOn::Done(Ok(()));
        };
        OwnerHandOn::Remote(RemoteHandOn {
            domain: domain.clone(),
            unit,
            _permits: permits,
            channels,
            executor: executor.clone(),
        })
    }
}

impl Runtime {
    /// Hands one batch of the owner buffer on, as [`Self::fanout_relay_owner_batch`] does, up to
    /// its delivery to remote consumers, which it leaves to the caller once it took their channels.
    pub(super) async fn hand_relay_owner_batch_on(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        services: &RelayBoundaryServices,
        branches: &mut RelayOwnerBranchState,
        batch: &RelayRecordBatch,
    ) -> RelayOwnerBatchHandOn {
        // A drop removed the relay with every consumer of it, so what its owner still holds is
        // released as done rather than handed on.
        if services.is_dropped() {
            batch.ack_success();
            return RelayOwnerBatchHandOn::Done(Ok(()));
        }
        let branch = match batch.key.as_ref() {
            Some(key) => self.follow_relay_owner_branch(domain, relay, unit, branches, key),
            None => RelayOwnerBatchBranch::Unparametrized,
        };
        let metrics = match &branch {
            RelayOwnerBatchBranch::Held(recorders) => {
                RelayMetricsHandle::from_recorders(recorders.clone())
            }
            RelayOwnerBatchBranch::Removed | RelayOwnerBatchBranch::Unparametrized => {
                branches.global_metrics.clone()
            }
        };
        metrics.observe_batch(
            batch.message_count(),
            batch.estimated_bytes(),
            batch.domain_timestamp(),
        );
        services.observe_owner_buffer_length(unit, &metrics);
        // Another node has gone on without the state these rows end in here. They still reach every
        // reader, and beside the answers of those this owner gives one of its own, a refusal: each
        // row's source sends it again, and it reaches the state that goes on.
        let refused = UnitTenure::loses_state(&branches.tenure).then(|| batch.attached_acks());
        let removed = matches!(branch, RelayOwnerBatchBranch::Removed);
        let hand_on = services
            .hand_owner_batch_on(
                OwnerHandOnUnit {
                    domain,
                    relay,
                    unit,
                },
                batch,
                &self.inner.fault_injection,
                &branches.orders,
                &branches.executor,
            )
            .await;
        match hand_on {
            OwnerHandOn::Done(result) => {
                self.finish_owner_batch(domain, services, batch, removed, refused);
                RelayOwnerBatchHandOn::Done(result)
            }
            // A batch of a branch the partition has removed goes alone, as every batch once did:
            // its end retires the branch's channels here, which a later batch of the branch
            // waiting on them would otherwise find ended.
            OwnerHandOn::Remote(remote) if removed => {
                let result = remote.deliver(services, batch).await;
                self.finish_owner_batch(domain, services, batch, removed, refused);
                RelayOwnerBatchHandOn::Done(result)
            }
            OwnerHandOn::Remote(remote) => {
                RelayOwnerBatchHandOn::Remote(RelayOwnerRemoteHandOn { remote, refused })
            }
        }
    }

    /// What follows a batch's whole fan-out: the refusal of `refused`, the shares of a unit whose
    /// state was left behind, the test hook that observes its end and, for a batch of a branch the
    /// partition removed, the end of the channels its delivery bound here, which wait for no
    /// removal this owner has already seen.
    fn finish_owner_batch(
        &self,
        domain: &DomainName,
        services: &RelayBoundaryServices,
        batch: &RelayRecordBatch,
        removed: bool,
        refused: Option<Vec<AckSet>>,
    ) {
        if let Some(refused) = refused {
            let reason = RelayRefusal::StateLeftBehind.to_string();
            for ack in &refused {
                ack.no_ack(reason.clone());
            }
        }
        self.inner
            .fault_injection
            .mark_owner_relay_fanout_complete(domain);
        if removed {
            services.remove_branch_slots(&batch.key);
        }
    }
}
