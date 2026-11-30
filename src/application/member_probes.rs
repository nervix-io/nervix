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
    /// The members of `recorded` that `listed` does not hold for. Each is reached at the endpoint
    /// its run advertised, as long as gossip knew its recorded run or a later one, or else at the
    /// one the membership records. A member whose recorded endpoint cannot be read has none, and
    /// is neither probed nor dialled.
    pub(super) fn of(
        recorded: &BTreeMap<ClusterNodeName, RecordedMember>,
        known: &BTreeMap<ClusterNodeName, GossipNode>,
        listed: impl Fn(&ClusterNodeName) -> bool,
    ) -> Self {
        let mut endpoints = BTreeMap::new();
        for (member, recorded) in recorded {
            if listed(member) {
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
