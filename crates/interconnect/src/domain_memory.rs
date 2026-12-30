//! The request with which one node asks another what it holds for one domain.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The request a node answering `DESCRIBE DOMAIN` sends every other live node, and what
//!   each answers with: its memory, and what the domain holds of it.
//! - **Depends on.** The typed request contract and the vocabulary's memory reading and holdings.
//! - **Must not know.** How a node counts what a graph node holds, what is planned for the domain,
//!   how a command renders an answer, or which run of a node the asking node takes for the current
//!   one.
//!
//! The figures are live: a node reads them when it is asked, nothing keeps an earlier answer, and
//! gossip never carries them. The memory reading names the run that took it, as the request names a
//! node and no run of it. An answer names graph nodes and connector buffers and carries no branch
//! key and no payload.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use nervix_models::{DomainHoldings, DomainName, NodeMemoryReading};
use rkyv::{Archive, Deserialize, Serialize};

use crate::InterconnectRequest;

/// Asks a node to read now what `domain` holds there, beside the memory of the whole node.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DescribeDomainMemoryRequest {
    pub domain: DomainName,
}

/// What the asked node read, and which run of it did.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DescribeDomainMemoryResponse {
    /// What the node holds for every domain, and what bounds the room for more.
    pub reading: NodeMemoryReading,
    /// What it holds for the domain. Absent when it runs no unit of the domain and holds nothing
    /// for it.
    pub holdings: Option<DomainHoldings>,
}

impl InterconnectRequest for DescribeDomainMemoryRequest {
    type Response = DescribeDomainMemoryResponse;

    const NAME: &'static str = "describe_domain_memory";
}

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_execution::Executor;

    use super::*;
    use crate::RkyvMessage;

    /// Encodes `message` as the transport encodes a typed request payload or its answer, and
    /// decodes it the way the receiving node does.
    async fn round_trip<M>(executor: &Executor, message: M) -> M
    where
        M: RkyvMessage,
    {
        let class = DescribeDomainMemoryRequest::CLASS;
        let (encoded, _reservation) = message
            .encode_rkyv(executor.clone(), class, class.payload_limit(executor))
            .await
            .assured("a bounded current message encodes within the command payload limit");
        let (decoded, _reservation) = M::decode_rkyv(executor.clone(), class, encoded)
            .await
            .assured("a message the transport encoded decodes");
        decoded
    }

    #[test]
    fn bolero_domain_memory_messages_round_trip() {
        let runtime = nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("the ordinary test runtime builds");
        bolero::check!()
            .with_iterations(128)
            .with_max_len(512)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary =
                    nervix_arbitrary::Arbitrary::new(bytes, nervix_arbitrary::Domain::Vocabulary);
                let request = DescribeDomainMemoryRequest {
                    domain: arbitrary.name(),
                };
                let holdings = if arbitrary.entropy().flag() {
                    Some(arbitrary.domain_holdings())
                } else {
                    None
                };
                let response = DescribeDomainMemoryResponse {
                    reading: arbitrary.node_memory_reading(),
                    holdings,
                };
                runtime.block_on(async {
                    let executor = Executor::default();
                    assert_eq!(round_trip(&executor, request.clone()).await, request);
                    assert_eq!(round_trip(&executor, response.clone()).await, response);
                });
            });
    }
}
