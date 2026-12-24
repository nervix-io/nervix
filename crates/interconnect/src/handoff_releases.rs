//! The request with which a node learns that another node did what can end a wait for a planned
//! move.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** What a node does that can end such a wait, the request that asks a node how often it,
//!   or another node it reaches, did one of these, and the answer that counts it for one run of the
//!   node that did it.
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
//! What an asker waits for can also happen on a node that only the addressed one has to reach. The
//! request then names that node, and the addressed one follows it in the same way and passes its
//! count on unchanged. Because the count names the run and the number of the node that counts, a
//! release that happens while neither of the two asks is found by the next question. When the
//! addressed node cannot follow the named one, as when that one left the cluster, it says so.
//!
//! The request has no deadline of its own: like every typed request it ends with its answer, with
//! the requester that withdraws it, or when liveness or membership end the peer. A node keeps at
//! most one such request outstanding to each other node for each count it follows there. So however
//! many waits there are, they hold two shared management slots of a pair of nodes at most, and one
//! more for each further node whose count is passed on.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use nervix_models::{ClusterNodeIncarnation, ClusterNodeName};
use rkyv::{Archive, Deserialize, Serialize};

use crate::{InterconnectRequest, PoolClass, RequestAnswer, RequestSubquota};

/// What a node does that can end a wait for a planned move.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub enum HandoffRelease {
    /// It released the hold of a planned move, so what the hold kept from working goes on there.
    HoldEnded,
    /// It installed or withdrew a partition's service, or its partitions left a change of the
    /// partition count. So from now on it may ask the next owner of a partition that moved, or no
    /// other partition for a key at all.
    ServicesChanged,
}

/// How many releases of one kind one run of a node has counted.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct HandoffReleaseCount {
    /// The run that counts, from its start on.
    pub run: ClusterNodeIncarnation,
    pub released: u64,
}

/// Asks for a node's count of one kind of release, once that differs from the one the asker holds.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct HandoffReleasesRequest {
    /// The node whose count is asked for: the addressed one, or one that it follows for the asker.
    pub node: ClusterNodeName,
    pub release: HandoffRelease,
    /// The count of this kind that the asker holds for `node`, absent when it holds none.
    pub held: Option<HandoffReleaseCount>,
}

/// What the addressed node answers about the count it was asked for.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum HandoffReleasesAnswer {
    /// The count of the named node, which differs from the one the asker holds.
    Counted(HandoffReleaseCount),
    /// The addressed node cannot follow the named one, so no count of it comes this way.
    CannotFollow,
}

impl InterconnectRequest for HandoffReleasesRequest {
    type Response = HandoffReleasesAnswer;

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

    /// One generated question and its answer.
    #[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
    struct ExchangeCase {
        node: u16,
        services_changed: bool,
        held: Option<CountCase>,
        counted: Option<CountCase>,
    }

    impl ExchangeCase {
        fn request(self) -> HandoffReleasesRequest {
            let node = ClusterNodeName::parse(&format!("node-{}", self.node))
                .assured("a number behind a fixed prefix names a valid node");
            let release = if self.services_changed {
                HandoffRelease::ServicesChanged
            } else {
                HandoffRelease::HoldEnded
            };
            HandoffReleasesRequest {
                node,
                release,
                held: self.held.map(CountCase::count),
            }
        }

        fn answer(self) -> HandoffReleasesAnswer {
            match self.counted {
                Some(counted) => HandoffReleasesAnswer::Counted(counted.count()),
                None => HandoffReleasesAnswer::CannotFollow,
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
                let answer = case.answer();
                runtime.block_on(async {
                    let executor = Executor::default();
                    assert_eq!(round_trip(&executor, request.clone()).await, request);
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
