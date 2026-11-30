//! The probes one health round sends: to the peers gossip gives a health target, and to the members
//! it does not.
//!
//! Layer: control plane.
//! - **Owns.** Choosing which members a round probes beside the peers gossip lists and where each is
//!   dialled, and sending one probe.
//! - **Depends on.** The committed members, the runs gossip last knew and the transport's probe.
//! - **Must not know.** What a probe's result means for availability, placement or a verdict.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "chooses the members a health round probes")
)]

use std::collections::BTreeMap;

use error_stack::Report;
use nervix_consensus::{GossipNode, RecordedMember};
use nervix_interconnect::{RequestError, Transport};
use nervix_models::{ClusterNodeIdentity, ClusterNodeName, NodeEndpoint};
use nervix_primitives::time::Instant;

use crate::cluster::PeerHealthProbeTarget;

/// The members gossip gives no health target, and the endpoint each is probed at.
pub(super) struct UnlistedMembers {
    endpoints: BTreeMap<ClusterNodeName, NodeEndpoint>,
}

impl UnlistedMembers {
    /// The members of `recorded`, other than `local`, that gossip gives no health target: it does
    /// not list them among its `live` nodes with an endpoint, and none of the `known` ones is
    /// retained by the probes of its target, as `retained` says.
    ///
    /// Each is reached at the endpoint its run advertised, as long as gossip knew its recorded run
    /// or a later one, or else at the one the membership records. A member whose recorded endpoint
    /// cannot be read has none, and is neither probed nor dialled.
    pub(super) fn of(
        recorded: &BTreeMap<ClusterNodeName, RecordedMember>,
        local: &ClusterNodeName,
        live: &BTreeMap<ClusterNodeName, GossipNode>,
        known: &BTreeMap<ClusterNodeName, GossipNode>,
        retained: impl Fn(&GossipNode) -> bool,
    ) -> Self {
        let mut endpoints = BTreeMap::new();
        for (member, recorded) in recorded {
            if member == local {
                continue;
            }
            if let Some(node) = live.get(member)
                && node.interconnect_endpoint.is_some()
            {
                continue;
            }
            if let Some(node) = known.get(member)
                && retained(node)
            {
                continue;
            }
            let advertised = match known.get(member) {
                Some(node) if recorded.run.is_none_or(|run| node.incarnation >= run) => {
                    node.interconnect_endpoint.clone()
                }
                Some(_) | None => None,
            };
            let endpoint = match advertised {
                Some(endpoint) => endpoint,
                None => match recorded.address.parse::<NodeEndpoint>() {
                    Ok(endpoint) => endpoint,
                    Err(_) => continue,
                },
            };
            endpoints.insert(member.clone(), endpoint);
        }
        Self { endpoints }
    }

    pub(super) fn into_endpoints(self) -> BTreeMap<ClusterNodeName, NodeEndpoint> {
        self.endpoints
    }
}

/// One probe of a health round.
pub(super) struct ScheduledProbe {
    pub(super) node_id: ClusterNodeName,
    /// The health target gossip gave the node, absent for a member it does not list.
    pub(super) target: Option<PeerHealthProbeTarget>,
}

/// One probe of a health round that ended.
pub(super) struct EndedProbe {
    pub(super) probe: ScheduledProbe,
    pub(super) answered: Result<ClusterNodeIdentity, Report<RequestError>>,
    pub(super) observed_at: Instant,
}

impl ScheduledProbe {
    /// Sends the probe and waits for its answer, at most the committed probe budget.
    pub(super) async fn send(self, interconnect: Transport) -> EndedProbe {
        let answered = interconnect.probe_health(&self.node_id).await;
        EndedProbe {
            probe: self,
            answered,
            observed_at: Instant::now(),
        }
    }
}

#[cfg(test)]
mod tests {
    use nervix_models::ClusterNodeIncarnation;

    use super::*;

    const RECORDED: &str = "node-3.recorded:7001";
    const ADVERTISED: &str = "node-3.advertised:7002";

    fn node(name: &str) -> ClusterNodeName {
        ClusterNodeName::parse(name).expect("the test node name is valid")
    }

    /// Node-3 as gossip knows its run `incarnation`, which advertised `endpoint` if anything.
    fn gossip(incarnation: u64, endpoint: Option<&str>) -> BTreeMap<ClusterNodeName, GossipNode> {
        let run =
            ClusterNodeIdentity::new(node("node-3"), ClusterNodeIncarnation::new(incarnation));
        let mut known = GossipNode::undiscovered(&run);
        if let Some(endpoint) = endpoint {
            known.interconnect_endpoint =
                Some(endpoint.parse().expect("the test endpoint is valid"));
        }
        BTreeMap::from([(node("node-3"), known)])
    }

    /// Where node-1, a member beside node-3, reaches node-3 if gossip gives it no health target.
    fn reached(
        address: &str,
        live: &BTreeMap<ClusterNodeName, GossipNode>,
        known: &BTreeMap<ClusterNodeName, GossipNode>,
        retained: bool,
    ) -> Option<NodeEndpoint> {
        let member = |address: &str| RecordedMember {
            address: address.to_string(),
            run: Some(ClusterNodeIncarnation::new(7)),
            loss: None,
        };
        let recorded = BTreeMap::from([
            (node("node-1"), member("node-1.recorded:7001")),
            (node("node-3"), member(address)),
        ]);
        let mut endpoints =
            UnlistedMembers::of(&recorded, &node("node-1"), live, known, |_| retained)
                .into_endpoints();
        let reached = endpoints.remove(&node("node-3"));
        assert!(
            endpoints.is_empty(),
            "a node does not probe itself: {endpoints:?}"
        );
        reached
    }

    fn endpoint(text: &str) -> Option<NodeEndpoint> {
        Some(text.parse().expect("the test endpoint is valid"))
    }

    #[test]
    fn a_member_with_a_health_target_is_not_unlisted() {
        let listed = gossip(7, Some(ADVERTISED));
        assert_eq!(reached(RECORDED, &listed, &listed, false), None);
        assert_eq!(reached(RECORDED, &BTreeMap::new(), &listed, true), None);
    }

    #[test]
    fn a_member_gossip_lists_live_before_its_endpoint_arrived_is_reached_at_the_recorded_one() {
        let listed = gossip(7, None);
        assert_eq!(
            reached(RECORDED, &listed, &listed, false),
            endpoint(RECORDED)
        );
    }

    #[test]
    fn a_member_gossip_does_not_list_is_reached_where_its_recorded_run_or_a_later_one_advertised() {
        let unheard = BTreeMap::new();
        assert_eq!(
            reached(RECORDED, &unheard, &unheard, false),
            endpoint(RECORDED)
        );
        for (incarnation, expected) in [(6, RECORDED), (7, ADVERTISED), (8, ADVERTISED)] {
            let known = gossip(incarnation, Some(ADVERTISED));
            assert_eq!(
                reached(RECORDED, &unheard, &known, false),
                endpoint(expected),
                "gossip knew run {incarnation}"
            );
        }
    }

    #[test]
    fn a_member_whose_recorded_endpoint_cannot_be_read_is_reached_only_where_it_advertised() {
        let unheard = BTreeMap::new();
        assert_eq!(reached("not an endpoint", &unheard, &unheard, false), None);
        let known = gossip(7, Some(ADVERTISED));
        assert_eq!(
            reached("not an endpoint", &unheard, &known, false),
            endpoint(ADVERTISED)
        );
    }
}
