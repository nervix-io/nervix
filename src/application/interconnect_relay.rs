//! The lane a remote relay payload travels through on its way into this node.
//!
//! Layer: edges.
//!
//! - **Owns.** Handing every payload of the interconnect's relay streams to the runtime, beside the
//!   others and off the ordered control lane.
//! - **Depends on.** The runtime's relay boundary and the interconnect transport.
//! - **Must not know.** Session commands, transactions or scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::fmt;

use ahash::HashMap;
use error_stack::{Report, ResultExt as _};
use futures_util::{StreamExt, stream::FuturesUnordered};
use nervix_interconnect::{ControlEnvelope, Envelope, RelayAdmission, RelayPayload};
use nervix_models::{ClusterNodeName, DomainName};
use nervix_primitives::sync::{CancellationToken, mpsc};
use tracing::{debug, warn};

use super::session_service::SessionServiceImpl;
use crate::runtime::{
    BranchKey, BranchScope, DomainRoutingCache, Runtime, SharedDomainRouting,
    trace_relay_admission_step,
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

/// The branch of a delivery as a diagnostic span names it. Rendering it decodes the key, so only
/// an enabled span pays for that.
struct DeliveredScope<'a>(&'a RelayPayload);

impl fmt::Display for DeliveredScope<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let key = match &self.0.branch {
            Some(branch) => BranchKey::from_remote_key(branch.clone().into_key()),
            None => Ok(None),
        };
        match key {
            Ok(key) => fmt::Display::fmt(&BranchScope::from(&key), formatter),
            Err(_) => formatter.write_str("invalid branch"),
        }
    }
}

pub(in crate::application) struct InterconnectRelayPayloadLane {
    sender: mpsc::UnboundedSender<InterconnectRelayPayload>,
}

struct InterconnectRelayCompletion {
    domain: DomainName,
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

    /// Moves relay payload work off the ordered control lane without awaiting it, so gate release
    /// and status controls remain runnable. The dedicated receiver handles every payload beside the
    /// others. The payloads one node sends for one branch keep their order all the same: that node
    /// sends the next one once this node has decided the one before it, and the branch's own part
    /// of the relay takes them in that order.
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
            source_node = %message.peer_node_id,
            target_node = %target_node,
            domain = %message.payload.domain,
            relay = %message.payload.relay,
            scope = %DeliveredScope(&message.payload),
            delivery = ?message.payload.delivery,
            route = ?message.payload.route,
        )
    )]
    async fn handle(
        runtime: Runtime,
        target_node: &ClusterNodeName,
        message: InterconnectRelayPayload,
        routing: Option<SharedDomainRouting>,
        cache: Option<DomainRoutingCache>,
    ) -> InterconnectRelayCompletion {
        debug!(target: "nervix_relay_admission", "relay application handling started");
        let domain = message.payload.domain.clone();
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
                            domain,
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
            domain,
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
                    let domain = &message.payload.domain;
                    let routing = routing_by_domain.get(domain).cloned();
                    let cache = routing_cache_pool.get_mut(domain).and_then(Vec::pop);
                    active.push(Self::handle(
                        runtime.clone(), &target_node, message, routing, cache,
                    ));
                }
                completed = active.next(), if !active.is_empty() => {
                    let Some(completed) = completed else {
                        continue;
                    };
                    let InterconnectRelayCompletion {
                        domain,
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
                    if let Some(cache) = cache {
                        match routing_cache_pool.get_mut(&domain) {
                            Some(pool) => pool.push(cache),
                            None => {
                                routing_cache_pool.insert(domain.clone(), vec![cache]);
                            }
                        }
                    }
                    if let Some(routing) = routing {
                        routing_by_domain.entry(domain).or_insert(routing);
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
            route: nervix_interconnect::RelayPayloadRoute::Routed(Box::new(
                nervix_interconnect::RoutedRelayBatch {
                    first: nervix_interconnect::RelayMessagePosition::new([1; 16], 0),
                    readers: Vec::new(),
                    sessions: nervix_interconnect::RoutedSessions::ReadAlong,
                },
            )),
            domain: DomainName::parse("default").expect("valid domain"),
            relay: named("incoming"),
            unit: nervix_models::Unit::SINGLE,
            branch: None,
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
