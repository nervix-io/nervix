//! The Ruby projection of the memory warnings a change can raise.
//!
//! Outside the layer order: a test harness.
//! - **Owns.** Fixture warnings, and the Ruby checks that read every fact of them.
//! - **Depends on.** The production warning classes, the host view and the vocabulary's warnings.
//! - **Must not know.** How a figure is calculated, or how the warnings travel.

use std::num::{NonZeroU16, NonZeroU64};

use magnus::{Error, Ruby, function, prelude::*};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_core::{CommandDisposition, CommandOutcome};
use nervix_client_host as host;
use nervix_models::{
    AwaitingMemory, ClusterNodeName, ControlGroup, ControlGroupHierarchy, CrowdedParametrizer,
    MemoryFigure, MemoryRoom, MemoryRoomBound, MemoryWarnings, MissingMemoryFigure, ModelKind,
    ModelName, NodeRef, NodeShortfall, ParametrizerName, PlanBasis, PlannedMemory, ServerShortfall,
    UnmeasuredReason,
};

const MIB: u64 = 1 << 20;

fn entity(kind: ModelKind, name: &str) -> NodeRef {
    NodeRef::new(
        kind,
        ModelName::parse(name).assured("the fixture's entity name is valid"),
    )
}

fn server(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the fixture's server name is valid")
}

fn view(warnings: MemoryWarnings) -> crate::memory_warnings::MemoryWarnings {
    let outcome = host::Outcome::new(CommandOutcome {
        execution_reference: None,
        origin: None,
        disposition: CommandDisposition::Completed {
            already_existed: false,
        },
        message: String::new(),
        diagnostics: Vec::new(),
        statements: Vec::new(),
        transaction: None,
        transaction_admission: None,
        inspection: None,
        state: None,
        entity_labels: None,
        node_inspection: None,
        resource: None,
        subscription: None,
        resource_upload: None,
        backup: None,
        restore: None,
        drop_report: None,
        stop_report: None,
        state_change: None,
        memory_warnings: Some(Box::new(warnings)),
        domain_memory: None,
        cluster_status: None,
        sync_report: None,
        user_inspection: None,
    });
    let warnings = outcome
        .memory_warnings()
        .assured("the fixture's outcome carries the warnings");
    crate::memory_warnings::MemoryWarnings::new(warnings)
}

/// One graph node on three servers, each of which is bounded in another way.
fn shortfalls() -> crate::memory_warnings::MemoryWarnings {
    let bounds = [
        MemoryRoomBound::Data,
        MemoryRoomBound::AvailableRam,
        MemoryRoomBound::ControlGroup(ControlGroup {
            hierarchy: ControlGroupHierarchy::Unified,
            path: "/orders/server".to_string(),
        }),
    ];
    let mut shortfalls = Vec::new();
    for (number, bound) in (1_u64..).zip(bounds) {
        let missing = if number == 1 {
            Vec::new()
        } else {
            vec![MissingMemoryFigure {
                figure: MemoryFigure::ControlGroups,
                reason: UnmeasuredReason::Unreadable,
            }]
        };
        shortfalls.push(ServerShortfall {
            server: server(&format!("node-{number}")),
            room: MemoryRoom {
                bytes: number * MIB,
                bound,
                missing,
            },
            nodes: vec![
                NodeShortfall {
                    node: entity(ModelKind::Deduplicator, "first_seen"),
                    units: NonZeroU64::MIN,
                    planned: PlannedMemory::AtLeast(2000 * MIB),
                    basis: PlanBasis::Maximum,
                    elsewhere: Some(server("node-4")),
                },
                NodeShortfall {
                    node: entity(ModelKind::Relay, "notifications"),
                    units: NonZeroU64::MAX,
                    planned: PlannedMemory::Exactly(4 * MIB),
                    basis: PlanBasis::Request,
                    elsewhere: None,
                },
            ],
        });
    }
    view(MemoryWarnings {
        shortfalls,
        awaiting: Vec::new(),
        crowded: Vec::new(),
    })
}

/// An input that has not reported its partitions, and a parametrizer with more partitions than
/// branches.
fn partitions() -> crate::memory_warnings::MemoryWarnings {
    view(MemoryWarnings {
        shortfalls: Vec::new(),
        awaiting: vec![AwaitingMemory {
            node: entity(ModelKind::Ingestor, "orders"),
            planned: PlannedMemory::Exactly(6000 * MIB),
            basis: PlanBasis::Request,
        }],
        crowded: vec![CrowdedParametrizer {
            parametrizer: ParametrizerName::parse("by_tenant")
                .assured("the fixture's parametrizer name is valid"),
            partitions: NonZeroU16::MAX,
            max_branches: NonZeroU64::MIN,
        }],
    })
}

pub(super) fn check(ruby: &Ruby) -> Result<(), Error> {
    let fixture = ruby.define_module("RubyMemoryWarningFixture")?;
    fixture.define_singleton_method("shortfalls", function!(shortfalls, 0))?;
    fixture.define_singleton_method("partitions", function!(partitions, 0))?;
    ruby.eval::<magnus::Value>(
        r#"
nx = Nervix::Client
mib = 2**20
figure = ->(planned) { [planned.bytes, planned.at_least] }
warnings = RubyMemoryWarningFixture.shortfalls
servers = warnings.shortfalls
raise 'every short server' unless servers.map(&:server) == %w[node-1 node-2 node-3]
bounds = nx::MemoryRoomBound
rooms = servers.map { |entry| [entry.room.bytes, entry.room.bound, entry.room.control_group, entry.room.complete] }
raise 'every room' unless rooms == [
  [mib, bounds::DATA, nil, true], [2 * mib, bounds::AVAILABLE_RAM, nil, false],
  [3 * mib, bounds::CONTROL_GROUP, '/orders/server', false]
]
raise 'the sum of a server' unless servers.map { |entry| figure.(entry.planned) }.uniq == [[2004 * mib, true]]
raise 'the shortfall' unless servers.map { |entry| figure.(entry.short_by) } == [2003, 2002, 2001].map { |short| [short * mib, true] }
nodes = servers.first.nodes.map do |node|
  [node.entity_kind, node.entity, node.units, figure.(node.planned), node.basis, node.elsewhere]
end
basis = nx::PlanBasis
raise 'every graph node' unless nodes == [
  ['DEDUPLICATOR', 'first_seen', 1, [2000 * mib, true], basis::MAXIMUM, 'node-4'],
  ['RELAY', 'notifications', 2**64 - 1, [4 * mib, false], basis::REQUEST, nil]
]
raise 'nothing else' unless warnings.awaiting.empty? && warnings.crowded.empty?
warnings = RubyMemoryWarningFixture.partitions
raise 'no short server' unless warnings.shortfalls.empty?
awaiting = warnings.awaiting.map { |entry| [entry.entity_kind, entry.entity, figure.(entry.planned), entry.basis] }
raise 'the pending input' unless awaiting == [['INGESTOR', 'orders', [6000 * mib, false], basis::REQUEST]]
crowded = warnings.crowded.map { |entry| [entry.parametrizer, entry.partitions, entry.max_branches] }
raise 'the crowded parametrizer' unless crowded == [['by_tenant', 2**16 - 1, 1]]
first = servers.first
servers = nodes = warnings = nil
GC.start
raise 'a view outlives its warnings' unless first.nodes.last.entity == 'notifications'
"#,
    )?;
    Ok(())
}
