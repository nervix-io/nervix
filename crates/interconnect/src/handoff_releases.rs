//! The request with which a node learns that another node released the hold of a planned move.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The request a node sends to the node whose holds it waits for, and the answer that
//!   counts the holds the run that answers has released.
//! - **Depends on.** The typed request contract and the vocabulary's name for one run of a node.
//! - **Must not know.** What a hold keeps from working, how a node releases one, or why the asker
//!   waits.
//!
//! The addressed node answers at once when its count differs from the one the asker holds, and
//! otherwise once it releases another hold. An asker follows a node by asking again after every
//! answer, naming the count it was answered. Every run of a node counts from zero, and whatever an
//! earlier run held ended with that run. A count therefore names its run, and a node that started
//! again answers at once, whatever its number is.
//!
//! The request has no deadline of its own: like every typed request it ends with its answer, with
//! the requester that withdraws it, or when liveness or membership end the peer. A node keeps at
//! most one such request outstanding to each other node, so the waits hold one shared management
//! slot per pair of nodes however many of them there are.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use nervix_models::ClusterNodeIncarnation;
use rkyv::{Archive, Deserialize, Serialize};

use crate::{InterconnectRequest, PoolClass, RequestAnswer, RequestSubquota};

/// How many holds of planned moves one run of a node has released.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct HandoffReleaseCount {
    /// The run that counts, from its start on.
    pub run: ClusterNodeIncarnation,
    pub released: u64,
}

/// Asks for the addressed node's count, once that differs from the one the asker holds.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct HandoffReleasesRequest {
    /// The count the asker holds for the addressed node, absent when it holds none.
    pub held: Option<HandoffReleaseCount>,
}

impl InterconnectRequest for HandoffReleasesRequest {
    type Response = HandoffReleaseCount;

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

    /// The numbers one count is built from.
    #[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
    struct CountCase {
        run: u64,
        released: u64,
    }

    impl CountCase {
        fn count(self) -> HandoffReleaseCount {
            HandoffReleaseCount {
                run: ClusterNodeIncarnation::new(self.run),
                released: self.released,
            }
        }
    }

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
            .with_max_len(64)
            .with_type::<(Option<CountCase>, CountCase)>()
            .for_each(|(held, counted)| {
                let request = HandoffReleasesRequest {
                    held: held.map(CountCase::count),
                };
                let answer = counted.count();
                runtime.block_on(async {
                    let executor = Executor::default();
                    assert_eq!(round_trip(&executor, request).await, request);
                    assert_eq!(round_trip(&executor, answer).await, answer);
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
