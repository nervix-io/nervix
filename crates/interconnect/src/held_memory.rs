//! The request with which one node asks another for the memory its graphs hold.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The request a node answering `DESCRIBE CLUSTER` or `SHOW NODES` sends every other
//!   live node, and the report each answers with.
//! - **Depends on.** The typed request contract and the vocabulary's held memory report.
//! - **Must not know.** How a node counts what its graphs hold, or how a command renders it.
//!
//! The figures are live: a node reads them when it is asked, and gossip never carries them. Like
//! every typed request it has no timer of its own: it ends with the peer's answer, or when the
//! transport's liveness gives up on the peer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use nervix_models::HeldMemoryReport;
use rkyv::{Archive, Deserialize, Serialize};

use crate::InterconnectRequest;

/// Asks a node for the memory its graphs hold now.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DescribeHeldMemoryRequest;

/// What the asked node's graphs held when it read its figures.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DescribeHeldMemoryResponse {
    pub report: HeldMemoryReport,
}

impl InterconnectRequest for DescribeHeldMemoryRequest {
    type Response = DescribeHeldMemoryResponse;

    const NAME: &'static str = "describe_held_memory";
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
        let class = DescribeHeldMemoryRequest::CLASS;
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
    fn bolero_held_memory_messages_round_trip() {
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
                let response = DescribeHeldMemoryResponse {
                    report: arbitrary.held_memory_report(),
                };
                runtime.block_on(async {
                    let executor = Executor::default();
                    assert_eq!(
                        round_trip(&executor, DescribeHeldMemoryRequest).await,
                        DescribeHeldMemoryRequest
                    );
                    assert_eq!(round_trip(&executor, response.clone()).await, response);
                });
            });
    }
}
