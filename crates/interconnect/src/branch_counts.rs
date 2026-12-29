//! The request with which one node asks another how many branches its partitions hold.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The request a node answering `DESCRIBE DOMAIN` sends every node that owns a partition
//!   of the domain's parametrizers, and the count of each partition the asked node owns.
//! - **Depends on.** The typed request contract and the vocabulary's names, units and partition
//!   epochs.
//! - **Must not know.** How an owner keeps the branches of its partition, which schedule the asking
//!   node goes by, or how a command renders a count.
//!
//! The counts are live: a node takes them when it is asked, and gossip never carries them. An answer
//! counts branches and names no key of theirs.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use nervix_models::{DomainName, ParametrizerName, PartitionEpochNumber, Unit};
use rkyv::{Archive, Deserialize, Serialize};

use crate::InterconnectRequest;

/// Asks a node how many branches each partition holds now that it owns in `domain`.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct CountBranchesRequest {
    pub domain: DomainName,
}

/// The branches of one partition, as its owner counts them.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct PartitionBranchCount {
    pub parametrizer: ParametrizerName,
    pub unit: Unit,
    /// The partition epoch this owner runs. A node that has a later one installed beside it answers
    /// for both.
    pub epoch: PartitionEpochNumber,
    /// The branches that take input, and those that finish what they hold before they end.
    pub branches: u64,
}

/// Every partition of the domain that the asked node owns, in order of parametrizer, unit and epoch.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct CountBranchesResponse {
    pub partitions: Vec<PartitionBranchCount>,
}

impl InterconnectRequest for CountBranchesRequest {
    type Response = CountBranchesResponse;

    const NAME: &'static str = "count_branches";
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
        let class = CountBranchesRequest::CLASS;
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
    fn bolero_branch_counts_round_trip() {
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
                let request = CountBranchesRequest {
                    domain: arbitrary.name(),
                };
                let mut partitions = Vec::new();
                for _ in 0..arbitrary.entropy().count(4) {
                    partitions.push(PartitionBranchCount {
                        parametrizer: arbitrary.name(),
                        unit: arbitrary.unit(),
                        epoch: PartitionEpochNumber::new(arbitrary.positive_u64()),
                        branches: arbitrary.entropy().any_u64(),
                    });
                }
                let response = CountBranchesResponse { partitions };
                runtime.block_on(async {
                    let executor = Executor::default();
                    assert_eq!(round_trip(&executor, request.clone()).await, request);
                    assert_eq!(round_trip(&executor, response.clone()).await, response);
                });
            });
    }
}
