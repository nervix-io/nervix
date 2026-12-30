//! What a restore plans for the memory of the servers.
//!
//! Layer: control plane.
//!
//! - **Owns.** The room each server has left for the next domain of a restore, and what the servers
//!   lack of the memory planned for each domain it applied.
//! - **Depends on.** The committed schedule of a restored domain and the decision layer's
//!   assessment of it.
//! - **Must not know.** How a server reads its memory, how a figure is worked out, or how a warning
//!   is worded.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::collections::BTreeMap;

use error_stack::Report;
use nervix_models::{
    ClusterNodeName, DomainName, MemoryAssessment, MemoryWarnings, PlannedServerRoom,
};
use tracing::warn;

use crate::{
    application::session_service::SessionServiceImpl,
    registry::{RegistryError, RestorePlan},
};

/// The memory of the servers as a restore fills it with its domains, one after the other.
///
/// A restore is one change however many domains it creates, and a restored domain holds nothing
/// until it runs. So each domain is placed and assessed beside what the ones before it are planned
/// to hold.
pub(super) struct RestoredMemory {
    /// What each server has left once it holds what is planned for the counted domains.
    rooms: BTreeMap<ClusterNodeName, PlannedServerRoom>,
    /// What the servers lack for each domain counted so far.
    counted: BTreeMap<DomainName, MemoryWarnings>,
}

impl RestoredMemory {
    /// A restore that has counted no domain, on servers with these `rooms`.
    pub(super) fn new(rooms: BTreeMap<ClusterNodeName, PlannedServerRoom>) -> Self {
        Self {
            rooms,
            counted: BTreeMap::new(),
        }
    }

    /// The room the servers have for the next domain.
    pub(super) fn rooms(&self) -> &BTreeMap<ClusterNodeName, PlannedServerRoom> {
        &self.rooms
    }

    /// Counts `domain`, whose memory was assessed on [`Self::rooms`].
    pub(super) fn count(&mut self, domain: DomainName, assessment: &MemoryAssessment) {
        self.rooms = assessment.rooms_left();
        self.counted.insert(domain, assessment.warnings());
    }

    /// What the servers lack for `domain`. Absent when they lack nothing that is known, and for a
    /// domain that is not counted.
    pub(super) fn warnings_of(&self, domain: &DomainName) -> Option<MemoryWarnings> {
        let warnings = self.counted.get(domain)?;
        if warnings.is_empty() {
            return None;
        }
        Some(warnings.clone())
    }
}

impl SessionServiceImpl {
    /// Counts in `memory` the domains of `plan` before `next`, or all of them without one, whose
    /// models are applied and which it does not count yet. The figures are those of the committed
    /// schedules, so a resumed restore also counts what an earlier run of it applied.
    pub(super) async fn count_restored_memory(
        &self,
        plan: &RestorePlan,
        next: Option<&DomainName>,
        memory: &mut RestoredMemory,
    ) {
        for domain in plan.domains.keys() {
            nervix_primitives::task::consume_budget().await;
            if next == Some(domain) {
                return;
            }
            if memory.counted.contains_key(domain) {
                continue;
            }
            match self.assess_restored_memory(domain, memory.rooms()).await {
                Ok(Some(assessment)) => memory.count(domain.clone(), &assessment),
                Ok(None) => {}
                Err(error) => warn!(
                    domain = domain.as_str(),
                    error = %format_args!("{error:#}"),
                    "failed to plan the memory of a restored domain"
                ),
            }
        }
    }

    /// What the committed schedule of `domain`, which had none before the restore, adds to servers
    /// with these `rooms`. Absent while the domain has no schedule.
    async fn assess_restored_memory(
        &self,
        domain: &DomainName,
        rooms: &BTreeMap<ClusterNodeName, PlannedServerRoom>,
    ) -> Result<Option<MemoryAssessment>, Report<RegistryError>> {
        let inputs = self.inner.consensus.domain_planning_inputs(domain).await;
        let Some(scheduled) = inputs.scheduled() else {
            return Ok(None);
        };
        let graph = self.committed_graph(&scheduled.schedule)?;
        let planning = self
            .capture_domain_schedule_planning_snapshot(&inputs)
            .await
            .with_server_rooms(rooms.clone());
        planning.assess_memory(None, Some(&graph), Some(scheduled))
    }
}

#[cfg(test)]
mod tests {
    //! How the domains of one restore share the room of its servers.

    use std::collections::BTreeSet;

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::{
        AssessedNode, HeldPer, HoldingLimit, MemoryRoom, MemoryRoomBound, ModelKind, ModelName,
        NodeMemoryPlan, NodeMemoryPlanParts, NodeRef, PlannedHolding, PlannedHoldingKind,
        PlannedMemory, PlannedUnitRange, PlannedUnitRun, PlannedUnits, RelayName, RunningCopies,
        UnitsOnServer,
    };
    use nonzero_ext::nonzero;

    use super::*;

    const MIB: u64 = 1 << 20;

    fn server() -> ClusterNodeName {
        ClusterNodeName::parse("node-1").assured("the test server is a valid literal name")
    }

    fn domain(name: &str) -> DomainName {
        DomainName::parse(name).assured("the test domain is a valid literal name")
    }

    fn room(bytes: u64) -> BTreeMap<ClusterNodeName, PlannedServerRoom> {
        let room = MemoryRoom {
            bytes,
            bound: MemoryRoomBound::Data,
            missing: Vec::new(),
        };
        BTreeMap::from([(server(), PlannedServerRoom::Read(room))])
    }

    /// A domain with one junction, which sends batches of up to `bytes` from the server, on
    /// servers with these `rooms`.
    fn assessed(
        bytes: u64,
        rooms: &BTreeMap<ClusterNodeName, PlannedServerRoom>,
    ) -> MemoryAssessment {
        let name = ModelName::parse("enrich").assured("the test junction is a valid literal name");
        let plan = NodeMemoryPlan::new(NodeMemoryPlanParts {
            node: NodeRef::new(ModelKind::Junction, name),
            request: None,
            copies: RunningCopies {
                parametrizers: BTreeSet::new(),
                outside_branches: true,
            },
            holdings: vec![PlannedHolding {
                kind: PlannedHoldingKind::RouteOutput {
                    relay: RelayName::parse("enriched")
                        .assured("the test relay is a valid literal name"),
                    buffers: nonzero!(1u64),
                },
                per: HeldPer::Unit,
                limit: HoldingLimit::Bytes(bytes),
            }],
            units: PlannedUnits::Scheduled {
                runs: vec![PlannedUnitRun {
                    range: PlannedUnitRange::Single,
                    branches: BTreeMap::new(),
                    partitions: BTreeMap::new(),
                    servers: BTreeMap::from([(
                        server(),
                        UnitsOnServer {
                            units: nonzero!(1u64),
                            added: 1,
                        },
                    )]),
                }],
            },
        })
        .assured("the test plan has one unit on one server");
        MemoryAssessment {
            nodes: vec![AssessedNode {
                plan,
                elsewhere: BTreeMap::new(),
            }],
            servers: rooms.clone(),
            crowded: Vec::new(),
        }
    }

    #[test]
    fn domains_that_fit_alone_are_short_once_they_fill_a_server_together() {
        let mut memory = RestoredMemory::new(room(1_024 * MIB));
        for name in ["first", "second"] {
            let assessment = assessed(600 * MIB, memory.rooms());
            memory.count(domain(name), &assessment);
        }

        assert_eq!(memory.warnings_of(&domain("first")), None);
        let warnings = memory
            .warnings_of(&domain("second"))
            .assured("424 MiB are left for the 600 MiB of the second domain");
        let [short] = warnings.shortfalls.as_slice() else {
            panic!("the one server is short: {warnings:?}");
        };
        assert_eq!(short.room.bytes, 424 * MIB);
        assert_eq!(short.short_by(), Some(PlannedMemory::Exactly(176 * MIB)));
        assert_eq!(memory.rooms(), &room(0));
        assert_eq!(
            memory.warnings_of(&domain("third")),
            None,
            "a domain without models is never counted"
        );
    }
}
