//! The memory a graph node requests, as a statement writes it and as an `ALTER` changes it, and the
//! memory a graph is planned to hold, with the room it is compared with and the warnings it raises.

use std::{
    collections::{BTreeMap, BTreeSet},
    num::{NonZeroU16, NonZeroU64},
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    AssessedNode, AwaitingMemory, ControlGroup, ControlGroupHierarchy, CrowdedParametrizer,
    HeldPer, HoldingLimit, MemoryAssessment, MemoryFigure, MemoryRequest, MemoryRequestAlteration,
    MemoryRoom, MemoryRoomBound, MemoryWarnings, MissingMemoryFigure, ModelName, NodeMemoryPlan,
    NodeMemoryPlanParts, NodeRef, NodeShortfall, ParametrizerName, PlanBasis, PlannedHolding,
    PlannedHoldingKind, PlannedMemory, PlannedServerRoom, PlannedUnitRange, PlannedUnitRun,
    PlannedUnits, RunningCopies, ServerShortfall, UnitsOnServer, UnlimitedHolding,
    UnmeasuredReason,
};

use crate::Arbitrary;

/// The most of anything a generated plan lists, few enough to keep its values small.
const LISTED: usize = 3;

impl Arbitrary<'_> {
    /// Any size a node can request, the smallest and the largest included.
    fn requested_memory(&mut self) -> MemoryRequest {
        MemoryRequest::new(self.positive_u64())
    }

    /// The memory request of a graph node, which most statements leave out.
    pub(crate) fn memory_request(&mut self) -> Option<MemoryRequest> {
        if self.entropy.byte() % 3 == 0 {
            Some(self.requested_memory())
        } else {
            None
        }
    }

    /// The change an `ALTER` makes to a graph node's memory request.
    pub(crate) fn memory_request_alteration(&mut self) -> MemoryRequestAlteration {
        if self.entropy.flag() {
            MemoryRequestAlteration::Set {
                request: self.requested_memory(),
            }
        } else {
            MemoryRequestAlteration::Drop
        }
    }

    /// Any figure a plan arrives at, whether or not it is known in full.
    pub fn planned_memory(&mut self) -> PlannedMemory {
        let bytes = self.entropy.any_u64();
        if self.entropy.flag() {
            PlannedMemory::Exactly(bytes)
        } else {
            PlannedMemory::AtLeast(bytes)
        }
    }

    /// The plan of one graph node of any kind: any request, holdings and units, with the branches
    /// and the partitions of every parametrizer it names, over units and servers that can be
    /// counted.
    pub fn node_memory_plan(&mut self) -> NodeMemoryPlan {
        let node = self.planned_node();
        let mut parametrizers = BTreeSet::new();
        for _ in 0..self.entropy.count(LISTED) {
            parametrizers.insert(self.name::<ParametrizerName>());
        }
        let mut copies = RunningCopies {
            parametrizers: BTreeSet::new(),
            outside_branches: self.entropy.flag(),
        };
        for parametrizer in &parametrizers {
            if self.entropy.flag() {
                copies.parametrizers.insert(parametrizer.clone());
            }
        }
        let mut holdings = Vec::new();
        for _ in 0..self.entropy.count(LISTED) {
            holdings.push(PlannedHolding {
                kind: self.planned_holding_kind(),
                per: HeldPer::Unit,
                limit: self.holding_limit(),
            });
        }
        for parametrizer in &parametrizers {
            let parametrizer = parametrizer.clone();
            let per = if self.entropy.flag() {
                HeldPer::Branch { parametrizer }
            } else {
                HeldPer::Partition { parametrizer }
            };
            holdings.push(PlannedHolding {
                kind: self.planned_holding_kind(),
                per,
                limit: self.holding_limit(),
            });
        }
        let parts = NodeMemoryPlanParts {
            node,
            request: self.memory_request(),
            copies,
            holdings,
            units: self.planned_units(&parametrizers),
        };
        NodeMemoryPlan::new(parts).assured(
            "the units above count the branches and the partitions of every parametrizer the plan \
             names, and their ranges and servers are drawn within what 64 bits count",
        )
    }

    /// What a change of up to three graph nodes adds to up to three servers, some of which gave no
    /// reading, whether or not the nodes run on those servers.
    pub fn memory_assessment(&mut self) -> MemoryAssessment {
        let mut nodes = Vec::new();
        for _ in 0..self.entropy.count(LISTED) {
            let plan = self.node_memory_plan();
            let mut elsewhere = BTreeMap::new();
            for _ in 0..self.entropy.count(LISTED) {
                elsewhere.insert(self.cluster_node(), self.cluster_node());
            }
            nodes.push(AssessedNode { plan, elsewhere });
        }
        let mut servers = BTreeMap::new();
        for _ in 0..self.entropy.count(LISTED) {
            let room = if self.entropy.flag() {
                PlannedServerRoom::Read(self.memory_room())
            } else {
                PlannedServerRoom::NotRead {
                    reason: self.string(),
                }
            };
            servers.insert(self.cluster_node(), room);
        }
        MemoryAssessment {
            nodes,
            servers,
            crowded: self.crowded_parametrizers(),
        }
    }

    /// Up to three warnings of each kind, whether or not one plan could raise them together.
    pub fn memory_warnings(&mut self) -> MemoryWarnings {
        let mut shortfalls = Vec::new();
        for _ in 0..self.entropy.count(LISTED) {
            let mut nodes = Vec::new();
            for _ in 0..self.entropy.count(LISTED) {
                nodes.push(self.node_shortfall());
            }
            shortfalls.push(ServerShortfall {
                server: self.cluster_node(),
                room: self.memory_room(),
                nodes,
            });
        }
        let mut awaiting = Vec::new();
        for _ in 0..self.entropy.count(LISTED) {
            awaiting.push(AwaitingMemory {
                node: self.planned_node(),
                planned: self.planned_memory(),
                basis: self.plan_basis(),
            });
        }
        MemoryWarnings {
            shortfalls,
            awaiting,
            crowded: self.crowded_parametrizers(),
        }
    }

    pub(crate) fn planned_node(&mut self) -> NodeRef {
        NodeRef::new(self.model_kind(), self.name::<ModelName>())
    }

    fn plan_basis(&mut self) -> PlanBasis {
        self.entropy.pick([PlanBasis::Request, PlanBasis::Maximum])
    }

    fn node_shortfall(&mut self) -> NodeShortfall {
        NodeShortfall {
            node: self.planned_node(),
            units: self.positive_u64(),
            planned: self.planned_memory(),
            basis: self.plan_basis(),
            elsewhere: if self.entropy.flag() {
                Some(self.cluster_node())
            } else {
                None
            },
        }
    }

    pub(crate) fn crowded_parametrizers(&mut self) -> Vec<CrowdedParametrizer> {
        let mut crowded = Vec::new();
        for _ in 0..self.entropy.count(LISTED) {
            let partitions = self.entropy.boundary_biased(1..=u64::from(u16::MAX));
            let partitions = u16::try_from(partitions).verified("the range above ends at u16::MAX");
            crowded.push(CrowdedParametrizer {
                parametrizer: self.name(),
                partitions: NonZeroU16::new(partitions).verified("the range above starts at one"),
                max_branches: self.positive_u64(),
            });
        }
        crowded
    }

    fn planned_holding_kind(&mut self) -> PlannedHoldingKind {
        match self.entropy.byte() % 19 {
            0 => PlannedHoldingKind::RouteOutput {
                relay: self.name(),
                buffers: self.positive_u64(),
            },
            1 => PlannedHoldingKind::ErrorOutput {
                relay: self.name(),
                buffers: self.positive_u64(),
            },
            2 => PlannedHoldingKind::CollectedInput { relay: self.name() },
            3 => PlannedHoldingKind::WaitingInput,
            4 => PlannedHoldingKind::Emission,
            5 => PlannedHoldingKind::EmittedRows,
            6 => PlannedHoldingKind::RelayBatches {
                capacity: self.positive_u64(),
            },
            7 => PlannedHoldingKind::MaterializedRow,
            8 => PlannedHoldingKind::RememberedKeys,
            9 => PlannedHoldingKind::OrderingKeys,
            10 => PlannedHoldingKind::WaitingRecords,
            11 => PlannedHoldingKind::WindowState,
            12 => PlannedHoldingKind::CarriedState,
            13 => PlannedHoldingKind::GuestMemory,
            14 => PlannedHoldingKind::GuestTables {
                elements: self.entropy.any_u64(),
            },
            15 => PlannedHoldingKind::GuestSaves {
                saves: self.positive_u64(),
            },
            16 => PlannedHoldingKind::UndecidedInput,
            17 => PlannedHoldingKind::PausedInput,
            _ => PlannedHoldingKind::HashMapRows,
        }
    }

    fn holding_limit(&mut self) -> HoldingLimit {
        let bytes = self.entropy.any_u64();
        let because = match self.entropy.byte() % 8 {
            0 => UnlimitedHolding::FlushImmediate,
            1 => UnlimitedHolding::CollectWithoutMaxBatchSize,
            2 => UnlimitedHolding::WithoutMaxStateSize,
            3 => UnlimitedHolding::WrittenWithoutLimit {
                writer: self.planned_node(),
            },
            4 => UnlimitedHolding::NoLimitToDeclare,
            _ => return HoldingLimit::Bytes(bytes),
        };
        HoldingLimit::Unlimited {
            known_bytes: bytes,
            because,
        }
    }

    fn planned_units(&mut self, parametrizers: &BTreeSet<ParametrizerName>) -> PlannedUnits {
        if self.entropy.byte() % 4 == 0 {
            return PlannedUnits::AwaitingPartitions {
                units: if self.entropy.flag() {
                    Some(self.positive_u64())
                } else {
                    None
                },
                branches: self.count_of_each(parametrizers),
            };
        }
        let mut runs = Vec::new();
        for _ in 0..self.entropy.count(LISTED) {
            runs.push(PlannedUnitRun {
                range: self.planned_unit_range(),
                branches: self.count_of_each(parametrizers),
                partitions: self.count_of_each(parametrizers),
                servers: self.units_on_servers(),
            });
        }
        PlannedUnits::Scheduled { runs }
    }

    /// Any number of the branches or the partitions of each of `parametrizers`.
    fn count_of_each(
        &mut self,
        parametrizers: &BTreeSet<ParametrizerName>,
    ) -> BTreeMap<ParametrizerName, u64> {
        let mut counts = BTreeMap::new();
        for parametrizer in parametrizers {
            counts.insert(parametrizer.clone(), self.entropy.any_u64());
        }
        counts
    }

    /// Any units a run can hold. Not every instance 64 bits can name is among them, because their
    /// number would be one past what 64 bits hold.
    fn planned_unit_range(&mut self) -> PlannedUnitRange {
        match self.entropy.byte() % 3 {
            0 => PlannedUnitRange::Single,
            1 => {
                let first = self.entropy.boundary_biased(0..=u64::from(u32::MAX));
                let last = self.entropy.boundary_biased(first..=u64::from(u32::MAX));
                PlannedUnitRange::Partitions {
                    first: u32::try_from(first).verified("the range above ends at u32::MAX"),
                    last: u32::try_from(last).verified("the range above ends at u32::MAX"),
                }
            }
            _ => {
                const LAST_COUNTED: u64 = u64::MAX - 1;
                let first = self.entropy.boundary_biased(0..=LAST_COUNTED);
                PlannedUnitRange::Instances {
                    first,
                    last: self.entropy.boundary_biased(first..=LAST_COUNTED),
                }
            }
        }
    }

    /// Up to three servers whose units add up to no more than 64 bits count.
    fn units_on_servers(&mut self) -> BTreeMap<nervix_models::ClusterNodeName, UnitsOnServer> {
        let mut servers = BTreeMap::new();
        let mut countable = u64::MAX;
        for _ in 0..self.entropy.count(LISTED) {
            if countable == 0 {
                break;
            }
            let units = self.entropy.boundary_biased(1..=countable);
            countable = countable
                .checked_sub(units)
                .verified("the range above ends at what is still countable");
            let on_server = UnitsOnServer {
                units: NonZeroU64::new(units).verified("the range above starts at one"),
                added: self.entropy.boundary_biased(0..=units),
            };
            servers.insert(self.cluster_node(), on_server);
        }
        servers
    }

    /// Room of any size left by any bound, with up to three figures missing for any reason.
    pub fn memory_room(&mut self) -> MemoryRoom {
        let bytes = self.entropy.any_u64();
        let bound = match self.entropy.byte() % 3 {
            0 => MemoryRoomBound::Data,
            1 => MemoryRoomBound::AvailableRam,
            _ => MemoryRoomBound::ControlGroup(self.control_group()),
        };
        let mut missing = Vec::new();
        for _ in 0..self.entropy.count(LISTED) {
            let figure = match self.entropy.byte() % 5 {
                0 => MemoryFigure::AvailableRam,
                1 => MemoryFigure::ControlGroups,
                2 => MemoryFigure::ControlGroupLimit(self.control_group()),
                3 => MemoryFigure::ControlGroupUsage(self.control_group()),
                _ => MemoryFigure::ControlGroupFileCache(self.control_group()),
            };
            missing.push(MissingMemoryFigure {
                figure,
                reason: self.entropy.pick([
                    UnmeasuredReason::NotReported,
                    UnmeasuredReason::Unreadable,
                    UnmeasuredReason::NotUnderstood,
                    UnmeasuredReason::NotTaken,
                ]),
            });
        }
        MemoryRoom {
            bytes,
            bound,
            missing,
        }
    }

    /// A control group of either hierarchy at any path.
    pub(crate) fn control_group(&mut self) -> ControlGroup {
        ControlGroup {
            hierarchy: self.entropy.pick([
                ControlGroupHierarchy::Unified,
                ControlGroupHierarchy::MemoryController,
            ]),
            path: self.string(),
        }
    }
}
