//! The request with which a node learns that another node released the hold of a planned move.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The request a node sends to the node whose holds it waits for, and the answer that
//!   counts the holds that node has released.
//! - **Depends on.** The typed request contract.
//! - **Must not know.** What a hold keeps from working, how a node releases one, or why the asker
//!   waits.
//!
//! The addressed node answers at once when its count differs from the one the asker holds, and
//! otherwise once it releases another hold. An asker follows a node by asking again after every
//! answer, naming the count it was answered. The request has no deadline of its own: like every
//! typed request it ends with its answer, with the requester that withdraws it, or when liveness or
//! membership end the peer. A node keeps at most one such request outstanding to each other node, so
//! the waits hold one shared management slot per pair of nodes however many of them there are.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use rkyv::{Archive, Deserialize, Serialize};

use crate::{InterconnectRequest, PoolClass, RequestAnswer, RequestSubquota};

/// Asks how many holds of planned moves the addressed node has released since it started, once that
/// count differs from the one the asker holds.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct HandoffReleasesRequest {
    /// The count the asker holds for the addressed node, absent when it holds none.
    pub held: Option<u64>,
}

/// How many holds of planned moves the answering node had released when it answered.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct HandoffReleasesResponse {
    pub released: u64,
}

impl InterconnectRequest for HandoffReleasesRequest {
    type Response = HandoffReleasesResponse;

    const NAME: &'static str = "handoff_releases";
    const CLASS: PoolClass = PoolClass::Management;
    // The answer can wait for as long as a move holds its units, so it never occupies the slots
    // kept for the release of a hold, for liveness probes or for progress reports.
    const SUBQUOTA: RequestSubquota = RequestSubquota::Shared;
    const ANSWER: RequestAnswer = RequestAnswer::Held;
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
        let class = HandoffReleasesRequest::CLASS;
        let (encoded, _reservation) = message
            .encode_rkyv(executor.clone(), class, class.payload_limit(executor))
            .await
            .assured("a bounded current message encodes within the management payload limit");
        let (decoded, _reservation) = M::decode_rkyv(executor.clone(), class, encoded)
            .await
            .assured("a message the transport encoded decodes");
        decoded
    }

    #[test]
    fn bolero_handoff_releases_messages_round_trip() {
        let runtime = nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("the ordinary test runtime builds");
        bolero::check!()
            .with_iterations(128)
            .with_max_len(32)
            .with_type::<(Option<u64>, u64)>()
            .for_each(|(held, released)| {
                let request = HandoffReleasesRequest { held: *held };
                let response = HandoffReleasesResponse {
                    released: *released,
                };
                runtime.block_on(async {
                    let executor = Executor::default();
                    assert_eq!(round_trip(&executor, request).await, request);
                    assert_eq!(round_trip(&executor, response).await, response);
                });
            });
    }

    #[test]
    fn the_request_waits_in_the_shared_management_slots_never_in_reserved_ones() {
        assert_eq!(HandoffReleasesRequest::NAME, "handoff_releases");
        assert_eq!(HandoffReleasesRequest::CLASS, PoolClass::Management);
        assert_eq!(HandoffReleasesRequest::SUBQUOTA, RequestSubquota::Shared);
        assert_eq!(HandoffReleasesRequest::ANSWER, RequestAnswer::Held);
        const { assert!(HandoffReleasesRequest::REQUIRES_LIVE_TARGET) };
    }
}
