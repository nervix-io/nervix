//! A relay owner's hand-on of one batch: to this node's audiences at once (sessions and runtime
//! consumers side by side), and to the batch's remote consumers once it holds each destination's
//! delivery channel, on a task of its own.
//!
//! Layer: data plane.
//!
//! - **Owns.** Which sessions read a batch, handing it to them and to runtime consumers side by
//!   side, taking a batch's remote delivery channels in the order its owner buffer holds the
//!   batches, the delivery that keeps the batch's hand-on permits and the owner's count of it until
//!   the remote consumers admitted it, and when the batch is answered and stops keeping its branch
//!   alive.
//! - **Depends on.** The relay boundary's services, its remote consumer channels, subscription
//!   channels, and the owner's branch state.
//! - **Must not know.** Plexus text, transactions, consensus operations, session queues, or
//!   connector internals.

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

/// Whom a batch is handed on to.
#[derive(Debug, Clone, Copy)]
enum HandOn<'a> {
    /// The relay's owner hands on what it took, to every reader in the cluster.
    ToCluster {
        domain: &'a DomainName,
        relay: &'a RelayName,
    },
    /// The owner on another node routed the batch here, for the readers of this node.
    ToThisNode,
}

/// What the sessions that read a relay get of one batch.
struct SessionRows<'a> {
    /// The rows without their acknowledgements, which keep no branch alive.
    rows: RelayRecordBatch,
    /// The other nodes with sessions that read the relay, if any has one.
    elsewhere: Option<SubscribedNodes<'a>>,
}

/// The other nodes with sessions that read a relay.
struct SubscribedNodes<'a> {
    domain: &'a DomainName,
    relay: &'a RelayName,
    channels: StdArc<SubscriptionChannels>,
}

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
        } = self;
        let result = services
            .deliver_through_channels(&domain, unit, batch, channels)
            .await;
        batch.ack_success();
        result
    }
}

impl RelayBoundaryServices {
    /// Hands `batch` on to this node's subscriptions and runtime consumers, and takes the delivery
    /// channel of each remote consumer destination of its unit, in the order the destinations are
    /// listed. A later batch of the same branch therefore reaches each destination after this one,
    /// whenever the delivery to the remote consumers runs.
    ///
    /// When sessions read the relay, sessions and runtime consumers receive the batch side by
    /// side: a session with room sees what a runtime consumer has no room for yet, and neither the
    /// consumers nor the batch's branch wait for a session that stopped reading.
    pub(super) async fn hand_owner_batch_on(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        batch: &mut RelayRecordBatch,
        fault_injection: &ConfiguredFaultInjection,
        orders: &watch::Receiver<RelayOwnerOrder>,
    ) -> OwnerHandOn {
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
        // Only sessions read the relay when it took the batch, and a change has given it a
        // consumer since.
        if batch.is_left_to_sessions() && !self.only_sessions_read(unit) {
            batch.return_to_branch();
        }
        let sessions = self.rows_for_sessions(HandOn::ToCluster { domain, relay }, unit, batch);
        match sessions {
            None => {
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
                })
            }
            Some(sessions) => {
                let _permits = permits;
                let consumers = async {
                    let dispatched = self
                        .hand_cluster_runtime_consumers(domain, unit, batch)
                        .await
                        .map_err(RelayRejection::uncounted);
                    batch.leave_to_sessions();
                    dispatched
                };
                // Few relays are read by a session, and the tasks of the others keep no room for
                // it.
                let sessions = Box::pin(self.hand_to_sessions(unit, sessions));
                let ((), dispatched) = futures_util::future::join(sessions, consumers).await;
                batch.ack_success();
                OwnerHandOn::Done(dispatched)
            }
        }
    }

    /// Hands a routed `batch` on to this node's sessions and runtime consumers side by side, and
    /// answers it.
    pub(super) async fn hand_routed_to_this_node(
        &self,
        unit: Unit,
        batch: &mut RelayRecordBatch,
    ) -> RelayDispatchResult {
        let sessions = self.rows_for_sessions(HandOn::ToThisNode, unit, batch);
        let read_by_sessions = sessions.is_some();
        let consumers = async {
            let dispatched = self
                .dispatch_routed_runtime_consumers(unit, batch)
                .await
                .map_err(RelayRejection::uncounted);
            if read_by_sessions {
                batch.leave_to_sessions();
            }
            dispatched
        };
        let dispatched = match sessions {
            None => consumers.await,
            Some(sessions) => {
                let sessions = Box::pin(self.hand_to_sessions(unit, sessions));
                let ((), dispatched) = futures_util::future::join(sessions, consumers).await;
                dispatched
            }
        };
        batch.ack_success();
        dispatched
    }

    /// Hands `batch` to this node's runtime consumers and then to the unit's remote consumers.
    async fn hand_cluster_runtime_consumers(
        &self,
        domain: &DomainName,
        unit: Unit,
        batch: &RelayRecordBatch,
    ) -> RelayDispatchResult {
        self.dispatch_local_runtime_consumers(unit, batch).await?;
        self.dispatch_remote_runtime_consumers(domain, unit, batch)
            .await
    }

    /// What the sessions that read the relay now get of `batch`, or nothing while none does.
    fn rows_for_sessions<'a>(
        &self,
        to: HandOn<'a>,
        unit: Unit,
        batch: &RelayRecordBatch,
    ) -> Option<SessionRows<'a>> {
        let elsewhere = match to {
            HandOn::ToCluster { domain, relay } => {
                self.subscribed_nodes(domain, relay, unit, &batch.key)
            }
            HandOn::ToThisNode => None,
        };
        if elsewhere.is_none() && self.fanout.subscriptions().receiver_count() == 0 {
            return None;
        }
        Some(SessionRows {
            rows: batch.for_sessions(),
            elsewhere,
        })
    }

    /// The nodes the cluster knows to have a session that reads `relay`, with this node's channels
    /// to them for the branch of `key`.
    fn subscribed_nodes<'a>(
        &self,
        domain: &'a DomainName,
        relay: &'a RelayName,
        unit: Unit,
        key: &Option<BranchKey>,
    ) -> Option<SubscribedNodes<'a>> {
        let interests = self.remote_dispatcher.as_ref()?.subscription_interests();
        let channels = self.subscription_channels(key, unit, interests, domain, relay);
        channels.lead_to_subscribers().then_some(SubscribedNodes {
            domain,
            relay,
            channels,
        })
    }

    /// Hands `sessions` their rows: those on this node first, then those on every other node.
    async fn hand_to_sessions(&self, unit: Unit, sessions: SessionRows<'_>) {
        let SessionRows { rows, elsewhere } = sessions;
        self.fanout_local_subscriptions(&rows).await;
        if let Some(SubscribedNodes {
            domain,
            relay,
            channels,
        }) = elsewhere
        {
            self.fanout_remote_subscriptions(domain, relay, unit, &channels, &rows)
                .await;
        }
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
        batch: &mut RelayRecordBatch,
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
                domain,
                relay,
                unit,
                batch,
                &self.inner.fault_injection,
                &branches.orders,
            )
            .await;
        match hand_on {
            OwnerHandOn::Done(result) => {
                self.finish_owner_batch(domain, services, batch, removed, refused);
                self.tell_readers_of_ended_branch(
                    domain,
                    relay,
                    unit,
                    branches.parametrizer.as_ref(),
                    batch,
                )
                .await;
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
