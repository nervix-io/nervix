//! The request with which a serving node waits for the client endpoints another node executes.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The request a node serving client sessions sends the node that a committed schedule
//!   places client ingestors or client emitters on, naming the endpoints a refused producer or
//!   consumer open waits for, and the answer that names those of them that node executes.
//! - **Depends on.** The typed request contract and the vocabulary's names.
//! - **Must not know.** Sessions, how a node runs an endpoint, or why an open was refused.
//!
//! The executing node answers as soon as it executes one of the endpoints the request names, at
//! once when it already does. The request has no deadline of its own: like every typed request it
//! ends with its answer, with the requester that withdraws it, or when liveness or membership end
//! the peer. A serving node keeps at most one such request outstanding to each executing node, so
//! the waits hold one shared management slot per pair of nodes however many opens wait.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use nervix_models::{DomainName, EmitterName, IngestorName};
use rkyv::{Archive, Deserialize, Serialize};

use crate::{InterconnectRequest, PoolClass, RequestSubquota};

/// A client endpoint: the client ingestor or the client emitter of a domain.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ClientEndpoint {
    pub domain: DomainName,
    pub entity: ClientEndpointEntity,
}

/// The entity behind a [`ClientEndpoint`].
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ClientEndpointEntity {
    /// A client ingestor, which producers submit to.
    Ingestor(IngestorName),
    /// A client emitter, which consumers read from.
    Emitter(EmitterName),
}

/// Asks the addressed node to answer once it executes one of `endpoints`.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClientEndpointsAwaitedRequest {
    /// The endpoints the serving node's refused opens wait for on the addressed node, each once.
    pub endpoints: Vec<ClientEndpoint>,
}

/// The endpoints of a [`ClientEndpointsAwaitedRequest`] the answering node executed when it
/// answered. It is never empty: the node answers only once it executes one of them.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClientEndpointsAwaitedResponse {
    pub executing: Vec<ClientEndpoint>,
}

impl InterconnectRequest for ClientEndpointsAwaitedRequest {
    type Response = ClientEndpointsAwaitedResponse;

    const NAME: &'static str = "client_endpoints_awaited";
    const CLASS: PoolClass = PoolClass::Management;
    // The answer can wait for as long as an endpoint takes to install, so it never occupies the
    // slots kept for short liveness probes or progress reports.
    const SUBQUOTA: RequestSubquota = RequestSubquota::Shared;
}

#[cfg(test)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_execution::Executor;

    use super::*;
    use crate::RkyvMessage;

    /// Encodes `message` as the transport encodes a typed request payload or its answer, and
    /// decodes it the way the receiving node does.
    async fn round_trip<M>(executor: &Executor, message: M) -> M
    where
        M: RkyvMessage,
    {
        let class = ClientEndpointsAwaitedRequest::CLASS;
        let (encoded, _reservation) = message
            .encode_rkyv(executor.clone(), class, class.payload_limit(executor))
            .await
            .assured("a bounded current message encodes within the management payload limit");
        let (decoded, _reservation) = M::decode_rkyv(executor.clone(), class, encoded)
            .await
            .assured("a message the transport encoded decodes");
        decoded
    }

    /// Up to four client endpoints of generated domains and entities, in the order generated.
    fn arbitrary_endpoints(arbitrary: &mut nervix_arbitrary::Arbitrary<'_>) -> Vec<ClientEndpoint> {
        let count = arbitrary.entropy().count(4);
        let mut endpoints = Vec::with_capacity(count);
        for _ in 0..count {
            let domain = arbitrary.name::<DomainName>();
            let kinds = std::num::NonZeroUsize::new(2).assured("two kinds of client endpoint");
            let entity = match arbitrary.entropy().index(kinds) {
                0 => ClientEndpointEntity::Ingestor(arbitrary.name::<IngestorName>()),
                _ => ClientEndpointEntity::Emitter(arbitrary.name::<EmitterName>()),
            };
            endpoints.push(ClientEndpoint { domain, entity });
        }
        endpoints
    }

    #[test]
    fn bolero_client_endpoints_awaited_messages_round_trip() {
        let runtime = nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("the ordinary test runtime builds");
        bolero::check!()
            .with_iterations(128)
            .with_max_len(256)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary =
                    nervix_arbitrary::Arbitrary::new(bytes, nervix_arbitrary::Domain::Vocabulary);
                let request = ClientEndpointsAwaitedRequest {
                    endpoints: arbitrary_endpoints(&mut arbitrary),
                };
                let response = ClientEndpointsAwaitedResponse {
                    executing: arbitrary_endpoints(&mut arbitrary),
                };
                runtime.block_on(async {
                    let executor = Executor::default();
                    assert_eq!(round_trip(&executor, request.clone()).await, request);
                    assert_eq!(round_trip(&executor, response.clone()).await, response);
                });
            });
    }

    fn endpoints() -> Vec<ClientEndpoint> {
        let domain = DomainName::parse("orders").assured("a literal domain name is valid");
        vec![
            ClientEndpoint {
                domain: domain.clone(),
                entity: ClientEndpointEntity::Ingestor(
                    IngestorName::parse("intake").assured("a literal ingestor name is valid"),
                ),
            },
            ClientEndpoint {
                domain,
                entity: ClientEndpointEntity::Emitter(
                    EmitterName::parse("outlet").assured("a literal emitter name is valid"),
                ),
            },
        ]
    }

    #[test]
    fn the_request_waits_in_the_shared_management_slots_never_in_reserved_ones() {
        assert_eq!(
            ClientEndpointsAwaitedRequest::NAME,
            "client_endpoints_awaited"
        );
        assert_eq!(ClientEndpointsAwaitedRequest::CLASS, PoolClass::Management);
        assert_eq!(
            ClientEndpointsAwaitedRequest::SUBQUOTA,
            RequestSubquota::Shared
        );
        const { assert!(ClientEndpointsAwaitedRequest::REQUIRES_LIVE_TARGET) };
    }

    #[nervix_primitives::test]
    async fn the_request_and_its_answer_reach_the_other_node_whole() {
        let executor = Executor::default();
        let request = ClientEndpointsAwaitedRequest {
            endpoints: endpoints(),
        };
        assert_eq!(round_trip(&executor, request.clone()).await, request);
        let response = ClientEndpointsAwaitedResponse {
            executing: endpoints(),
        };
        assert_eq!(round_trip(&executor, response.clone()).await, response);
    }
}
