//! The request with which one node asks another how senders wait for a relay there.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The request a node answering `DESCRIBE RELAY` sends every other live node, and what
//!   each answers with: how many senders wait there now for each unit of the relay, and how long
//!   senders waited there lately.
//! - **Depends on.** The typed request contract and the vocabulary's names and units.
//! - **Must not know.** What a sender waits for, how a node counts its waits, or how a command
//!   renders them.
//!
//! Senders wait on the node that owns a unit and on every node that sends to it, so only all nodes
//! together know who waits. The figures are live: a node reads them when it is asked, nothing keeps
//! an earlier answer, and gossip never carries them. An answer carries no branch key.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use nervix_models::{DomainName, RelayName, Unit};
use rkyv::{Archive, Deserialize, Serialize};

use crate::InterconnectRequest;

/// Asks a node how senders wait there for `relay` now and waited lately.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DescribeRelayWaitsRequest {
    pub domain: DomainName,
    pub relay: RelayName,
}

/// Every unit of the relay that the asked node owns, or had a sender for in the last fifteen minutes,
/// in order of unit.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct DescribeRelayWaitsResponse {
    pub units: Vec<RelayUnitWaits>,
}

/// How senders wait for one unit of a relay on one node.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq)]
pub struct RelayUnitWaits {
    pub unit: Unit,
    /// The senders that wait there now.
    pub waiting: u64,
    /// What the sends of the last minute waited. Absent when there was none.
    pub last_minute: Option<RelayWaitPercentiles>,
    /// What the sends of the last fifteen minutes waited. Absent when there was none.
    pub last_fifteen_minutes: Option<RelayWaitPercentiles>,
}

/// How long the sends of a window waited, in seconds. One that found its place free waited zero.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq)]
pub struct RelayWaitPercentiles {
    pub p50: f64,
    pub p90: f64,
    pub p99: f64,
}

impl InterconnectRequest for DescribeRelayWaitsRequest {
    type Response = DescribeRelayWaitsResponse;

    const NAME: &'static str = "describe_relay_waits";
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
        let class = DescribeRelayWaitsRequest::CLASS;
        let (encoded, _reservation) = message
            .encode_rkyv(executor.clone(), class, class.payload_limit(executor))
            .await
            .assured("a bounded current message encodes within the command payload limit");
        let (decoded, _reservation) = M::decode_rkyv(executor.clone(), class, encoded)
            .await
            .assured("a message the transport encoded decodes");
        decoded
    }

    fn percentiles(
        arbitrary: &mut nervix_arbitrary::Arbitrary<'_>,
    ) -> Option<RelayWaitPercentiles> {
        if !arbitrary.entropy().flag() {
            return None;
        }
        let mut seconds = || {
            let drawn = f64::from_bits(arbitrary.entropy().any_u64());
            // Not a number never equals itself, and no window has such a percentile.
            if drawn.is_nan() { 0.0 } else { drawn }
        };
        Some(RelayWaitPercentiles {
            p50: seconds(),
            p90: seconds(),
            p99: seconds(),
        })
    }

    #[test]
    fn bolero_relay_waits_round_trip() {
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
                let request = DescribeRelayWaitsRequest {
                    domain: arbitrary.name(),
                    relay: arbitrary.name(),
                };
                let mut units = Vec::new();
                for _ in 0..arbitrary.entropy().count(4) {
                    units.push(RelayUnitWaits {
                        unit: arbitrary.unit(),
                        waiting: arbitrary.entropy().any_u64(),
                        last_minute: percentiles(&mut arbitrary),
                        last_fifteen_minutes: percentiles(&mut arbitrary),
                    });
                }
                let response = DescribeRelayWaitsResponse { units };
                runtime.block_on(async {
                    let executor = Executor::default();
                    assert_eq!(round_trip(&executor, request.clone()).await, request);
                    assert_eq!(round_trip(&executor, response.clone()).await, response);
                });
            });
    }
}
