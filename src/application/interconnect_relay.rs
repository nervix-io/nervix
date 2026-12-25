//! The lane a remote relay payload travels through on its way into this node.
//!
//! Layer: edges.
//!
//! - **Owns.** Admission, decoding and dispatch of one interconnect relay stream.
//! - **Depends on.** The runtime's relay boundary and the interconnect transport.
//! - **Must not know.** Session commands, transactions or scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{collections::VecDeque, fmt};

use ahash::HashMap;
use error_stack::{Report, ResultExt as _};
use futures_util::{StreamExt, stream::FuturesUnordered};
use nervix_interconnect::{ControlEnvelope, Envelope, RelayAdmission, RelayPayload};
use nervix_models::{ClusterNodeName, DomainName, RelayName};
use nervix_primitives::sync::{CancellationToken, mpsc};
use tracing::{debug, warn};

use super::session_service::SessionServiceImpl;
use crate::runtime::{
    BranchScope, DomainRoutingCache, Runtime, SharedDomainRouting, trace_relay_admission_step,
};

#[derive(Debug, thiserror::Error)]
pub(in crate::application) enum ControlDispatchError {
    #[error("failed to send interconnect control to '{node}'")]
    Send { node: ClusterNodeName },
}

#[derive(Debug)]
pub(in crate::application) struct InterconnectRelayPayload {
    peer_node_id: ClusterNodeName,
    payload: RelayPayload,
    admission: RelayAdmission,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum InterconnectRelayBranch {
    Valid(Option<crate::runtime::BranchKey>),
    Invalid,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct InterconnectRelayChannel {
    peer_node_id: ClusterNodeName,
    kind: nervix_interconnect::RelayPayloadKind,
    domain: DomainName,
    relay: RelayName,
    branch: InterconnectRelayBranch,
}

impl InterconnectRelayChannel {
    fn from_message(message: &InterconnectRelayPayload) -> Self {
        let branch = match crate::runtime::BranchKey::from_remote_key(message.payload.key.clone()) {
            Ok(branch) => InterconnectRelayBranch::Valid(branch),
            Err(_) => InterconnectRelayBranch::Invalid,
        };
        Self {
            peer_node_id: message.peer_node_id.clone(),
            kind: message.payload.route.kind(),
            domain: message.payload.domain.clone(),
            relay: message.payload.relay.clone(),
            branch,
        }
    }
}

pub(in crate::application) struct InterconnectRelayPayloadLane {
    sender: mpsc::UnboundedSender<InterconnectRelayPayload>,
}

struct InterconnectRelayCompletion {
    channel: InterconnectRelayChannel,
    routing: Option<SharedDomainRouting>,
    cache: Option<DomainRoutingCache>,
    result: Result<(), Report<crate::runtime::RuntimeError>>,
}

impl InterconnectRelayPayloadLane {
    pub(in crate::application) fn new() -> (Self, mpsc::UnboundedReceiver<InterconnectRelayPayload>)
    {
        let (sender, receiver) = mpsc::unbounded_channel();
        (Self { sender }, receiver)
    }

    /// Moves relay payload work off the ordered control lane without awaiting it. The dedicated
    /// receiver preserves arrival order within each authenticated logical channel and runs
    /// different channels concurrently, while gate release and status controls remain runnable.
    pub(in crate::application) fn route(
        &self,
        peer_node_id: &ClusterNodeName,
        envelope: Envelope,
        relay_admission: Option<RelayAdmission>,
    ) -> Option<Envelope> {
        let Envelope::RelayPayload(payload) = envelope else {
            return Some(envelope);
        };
        let Some(admission) = relay_admission else {
            warn!("interconnect relay payload is missing its transport admission");
            return None;
        };
        if self
            .sender
            .send(InterconnectRelayPayload {
                peer_node_id: peer_node_id.clone(),
                payload,
                admission,
            })
            .is_err()
        {
            warn!("interconnect relay payload lane is unavailable");
        }
        None
    }

    #[tracing::instrument(
        name = "relay_receiver",
        target = "nervix_relay_admission",
        level = "debug",
        skip_all,
        fields(
            source_node = %channel.peer_node_id,
            target_node = %target_node,
            domain = %channel.domain,
            relay = %channel.relay,
            scope = %channel.branch,
            delivery = ?message.payload.delivery,
            route = ?channel.kind,
        )
    )]
    async fn handle(
        runtime: Runtime,
        target_node: &ClusterNodeName,
        channel: InterconnectRelayChannel,
        message: InterconnectRelayPayload,
        routing: Option<SharedDomainRouting>,
        cache: Option<DomainRoutingCache>,
    ) -> InterconnectRelayCompletion {
        debug!(target: "nervix_relay_admission", "relay application handling started");
        let routing = match routing {
            Some(routing) => routing,
            None => {
                // A delivery can reach this node before the installation that instantiates its
                // domain publishes the domain's routing: it is held until then, and ends with the
                // delivery, when its sender cancels it or its own admission bound passes.
                let bound = message.payload.ack_timing.remote_relay_total_timeout;
                let admission = &message.admission;
                let ended = async {
                    nervix_primitives::select! {
                        () = admission.cancelled() => {}
                        () = nervix_primitives::declare_timer!(deadline, "Bounds the wait by the operation's deadline", nervix_primitives::time::sleep(bound)) => {}
                    }
                };
                let published = trace_relay_admission_step(
                    "domain routing",
                    runtime.wait_for_domain_routing(&message.payload.domain, ended),
                )
                .await;
                match published {
                    Some(routing) => routing,
                    None => {
                        let error =
                            Report::new(crate::runtime::RuntimeError::relay_not_instantiated(
                                &message.payload.domain,
                                &message.payload.relay,
                            ));
                        return InterconnectRelayCompletion {
                            channel,
                            routing: None,
                            cache: None,
                            result: Err(error),
                        };
                    }
                }
            }
        };
        let mut cache = cache.unwrap_or_else(|| DomainRoutingCache::new(routing.clone()));
        let result = runtime
            .handle_remote_stream(message.payload, message.admission, &mut cache)
            .await;
        InterconnectRelayCompletion {
            channel,
            routing: Some(routing),
            cache: Some(cache),
            result,
        }
    }

    pub(in crate::application) async fn run(
        mut receiver: mpsc::UnboundedReceiver<InterconnectRelayPayload>,
        runtime: Runtime,
        target_node: ClusterNodeName,
        shutdown: CancellationToken,
    ) {
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "remote relay delivery queues payloads per branch; deliver them through the branch's own relay channel in https://app.clickup.com/t/86bd1z226"
            )
        )]
        let mut queued =
            HashMap::<InterconnectRelayChannel, VecDeque<InterconnectRelayPayload>>::default();
        let mut routing_by_domain = HashMap::<DomainName, SharedDomainRouting>::default();
        let mut routing_cache_pool = HashMap::<DomainName, Vec<DomainRoutingCache>>::default();
        let mut active = FuturesUnordered::new();
        let mut receiving = true;

        loop {
            nervix_primitives::task::consume_budget().await;
            if !receiving && active.is_empty() {
                break;
            }
            nervix_primitives::select! {
                _ = shutdown.cancelled() => break,
                message = receiver.recv(), if receiving => {
                    let Some(message) = message else {
                        receiving = false;
                        continue;
                    };
                    let channel = InterconnectRelayChannel::from_message(&message);
                    if let Some(channel_queue) = queued.get_mut(&channel) {
                        channel_queue.push_back(message);
                        continue;
                    }
                    queued.insert(channel.clone(), VecDeque::new());
                    let routing = routing_by_domain.get(&channel.domain).cloned();
                    let cache = routing_cache_pool
                        .get_mut(&channel.domain)
                        .and_then(Vec::pop);
                    active.push(Self::handle(
                        runtime.clone(), &target_node, channel, message, routing, cache,
                    ));
                }
                completed = active.next(), if !active.is_empty() => {
                    let Some(completed) = completed else {
                        continue;
                    };
                    let InterconnectRelayCompletion {
                        channel,
                        routing,
                        cache,
                        result,
                    } = completed;
                    if let Err(error) = result {
                        warn!(
                            error = %format_args!("{error:#}"),
                            "failed to process remote relay payload"
                        );
                    }
                    let next = queued
                        .get_mut(&channel)
                        .and_then(VecDeque::pop_front);
                    if let Some(payload) = next {
                        active.push(Self::handle(
                            runtime.clone(),
                            &target_node,
                            channel,
                            payload,
                            routing,
                            cache,
                        ));
                    } else {
                        if let Some(routing) = routing {
                            routing_by_domain.insert(channel.domain.clone(), routing);
                        }
                        if let Some(cache) = cache {
                            routing_cache_pool
                                .entry(channel.domain.clone())
                                .or_default()
                                .push(cache);
                        }
                        queued.remove(&channel);
                    }
                }
            }
        }
    }
}

impl SessionServiceImpl {
    pub(in crate::application) async fn dispatch_interconnect_control(
        &self,
        node_id: &ClusterNodeName,
        envelope: ControlEnvelope,
    ) -> error_stack::Result<(), ControlDispatchError> {
        self.inner
            .interconnect
            .send(node_id, Envelope::Control(envelope))
            .await
            .change_context(ControlDispatchError::Send {
                node: node_id.clone(),
            })
    }
}

impl fmt::Display for InterconnectRelayBranch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Valid(key) => fmt::Display::fmt(&BranchScope::from(key), formatter),
            Self::Invalid => formatter.write_str("invalid branch"),
        }
    }
}

#[cfg(test)]
mod tests {
    use nervix_execution::MemoryClass;
    use nervix_interconnect::{ControlEnvelope, Envelope};

    use super::{super::test_fixtures::named, *};

    #[nervix_primitives::test]
    async fn control_dispatch_preserves_the_transport_failure_and_target() {
        use super::super::test_fixtures::{TestService, build_test_service};

        let TestService {
            service,
            registry,
            path,
        } = build_test_service(false).await;
        service
            .inner
            .interconnect
            .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
            .await;
        let peer = named("unavailable_peer");
        let error = service
            .dispatch_interconnect_control(&peer, ControlEnvelope::Terminate)
            .await
            .expect_err("a stopped transport cannot dispatch control");
        assert!(
            matches!(error.current_context(), ControlDispatchError::Send { node } if node == &peer)
        );
        assert!(error.contains::<nervix_interconnect::TransportError>());
        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).expect("the test database is removed");
    }

    #[test]
    fn interconnect_control_lane_rejects_a_relay_without_transport_admission() {
        let (lane, mut payloads) = InterconnectRelayPayloadLane::new();
        let peer_node_id = ClusterNodeName::parse("node-2").expect("valid node name");
        let routed = RelayPayload {
            ack_timing: nervix_models::RemoteAckTiming::default(),
            decoded_bytes: 0,
            delivery: nervix_interconnect::RelayDelivery {
                channel_incarnation: [1; 16],
                sequence: 0,
            },
            route: nervix_interconnect::RelayPayloadRoute::Routed(
                nervix_interconnect::RelayMessagePosition::new([1; 16], 0),
            ),
            domain: DomainName::parse("default").expect("valid domain"),
            relay: named("incoming"),
            unit: nervix_models::Unit::SINGLE,
            branch: None,
            key: nervix_models::RemoteBranchKey::Unparametrized,
            batch_ipc: nervix_execution::Executor::default()
                .try_charge_owned(MemoryClass::Relay, Vec::new())
                .expect("an empty test body always fits the relay class"),
            metadata: Vec::new(),
            acks: Vec::new(),
            admission: None,
        };

        assert!(
            lane.route(&peer_node_id, Envelope::RelayPayload(routed), None)
                .is_none()
        );
        assert!(payloads.try_recv().is_err());
        assert!(matches!(
            lane.route(
                &peer_node_id,
                Envelope::Control(ControlEnvelope::Terminate),
                None,
            ),
            Some(Envelope::Control(ControlEnvelope::Terminate))
        ));
    }
}
