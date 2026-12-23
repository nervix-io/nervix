//! The request with which a node learns that another node did what can end a wait for a planned
//! move.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** What a node does that can end such a wait, the request that asks a node how often it
//!   did one of these, and the answer that counts it for the run that answers.
//! - **Depends on.** The typed request contract and the vocabulary's name for one run of a node.
//! - **Must not know.** What a hold keeps from working, how a node releases one or installs a
//!   partition's service, or why the asker waits.
//!
//! A node counts each kind of release on its own, and a request asks for one kind. The addressed
//! node answers at once when its count differs from the one the asker holds, and otherwise once it
//! rises. An asker follows a node by asking again after every answer, naming the count it was
//! answered. Every run of a node counts from zero, and whatever an earlier run held ended with that
//! run. A count therefore names its run, and a node that started again answers at once, whatever its
//! number is.
//!
//! The request has no deadline of its own: like every typed request it ends with its answer, with
//! the requester that withdraws it, or when liveness or membership end the peer. A node keeps at
//! most one such request of each kind outstanding to each other node, so the waits hold at most two
//! shared management slots per pair of nodes however many of them there are.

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

/// What a node does that can end a wait for a planned move.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub enum HandoffRelease {
    /// It released the hold of a planned move, so what the hold kept from working goes on there.
    HoldEnded,
    /// It installed or withdrew a partition's service. So it may name the next owner of a partition
    /// that moved, and ask that one from now on.
    ServicesChanged,
}

/// How many releases of one kind one run of a node has counted.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct HandoffReleaseCount {
    /// The run that counts, from its start on.
    pub run: ClusterNodeIncarnation,
    pub released: u64,
}

/// Asks for the addressed node's count of one kind of release, once that differs from the one the
/// asker holds.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct HandoffReleasesRequest {
    pub release: HandoffRelease,
    /// The count of this kind that the asker holds for the addressed node, absent when it holds
    /// none.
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

    /// One generated question and the count that answers it.
    #[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
    struct ExchangeCase {
        services_changed: bool,
        held: Option<CountCase>,
        counted: CountCase,
    }

    impl ExchangeCase {
        fn request(self) -> HandoffReleasesRequest {
            let release = if self.services_changed {
                HandoffRelease::ServicesChanged
            } else {
                HandoffRelease::HoldEnded
            };
            HandoffReleasesRequest {
                release,
                held: self.held.map(CountCase::count),
            }
        }
    }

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
            .with_type::<ExchangeCase>()
            .for_each(|case| {
                let request = case.request();
                let answer = case.counted.count();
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
