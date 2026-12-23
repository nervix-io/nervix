//! Handing a batch on to everyone who reads it: the runtime consumers that answer for it, and the
//! sessions that only watch the relay.
//!
//! Layer: data plane.
//!
//! - **Owns.** Which sessions read a batch, handing it to them and to the runtime consumers side by
//!   side, and when the batch is answered and stops keeping its branch alive.
//! - **Depends on.** The relay's fan-out on this node, its remote consumers, and the channels to
//!   the nodes whose sessions read the relay.
//! - **Must not know.** Plexus text, session queues, or how the batch came to this node.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "owns the hand-on of relay batches to their readers"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "every batch a relay hands on passes here with the handles its caller retained"
    )
)]

use super::*;

/// Whom a batch is handed on to.
#[derive(Debug, Clone, Copy)]
pub(super) enum HandOn<'a> {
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

impl RelayBoundaryServices {
    /// Hands `batch` on to everyone who reads it, and answers it.
    ///
    /// Sessions get the batch first, so a session with room sees what a runtime consumer has no
    /// room for yet. The runtime consumers get it beside them, so neither they nor the batch's
    /// branch ever wait for a session. A session that blocks holds back the batch's answer and the
    /// caller, and with it the relay's next batches and their producers, for as long as it likes.
    pub(super) async fn hand_on(
        &self,
        to: HandOn<'_>,
        unit: Unit,
        batch: &mut RelayRecordBatch,
    ) -> RelayDispatchResult {
        let sessions = self.rows_for_sessions(to, unit, batch);
        let read_by_sessions = sessions.is_some();
        let consumers = async {
            let dispatched = self
                .hand_to_runtime_consumers(to, unit, batch)
                .await
                .map_err(RelayRejection::uncounted);
            if read_by_sessions {
                batch.leave_to_sessions();
            }
            dispatched
        };
        let dispatched = match sessions {
            None => consumers.await,
            // Few relays are read by a session, and the tasks of the others keep no room for it.
            Some(sessions) => {
                let sessions = Box::pin(self.hand_to_sessions(unit, sessions));
                let ((), dispatched) = futures_util::future::join(sessions, consumers).await;
                dispatched
            }
        };
        batch.ack_success();
        dispatched
    }

    /// Hands `batch` to the runtime consumers it is for.
    async fn hand_to_runtime_consumers(
        &self,
        to: HandOn<'_>,
        unit: Unit,
        batch: &RelayRecordBatch,
    ) -> RelayDispatchResult {
        match to {
            HandOn::ToCluster { domain, .. } => {
                self.dispatch_local_runtime_consumers(RuntimeConsumerDispatch::Owner, unit, batch)
                    .await?;
                self.dispatch_remote_runtime_consumers(domain, unit, batch)
                    .await
            }
            HandOn::ToThisNode => {
                self.dispatch_local_runtime_consumers(RuntimeConsumerDispatch::Routed, unit, batch)
                    .await
            }
        }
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
