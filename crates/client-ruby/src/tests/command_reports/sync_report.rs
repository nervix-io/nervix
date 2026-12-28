//! The Ruby projection of a sync report of every level, ending, wait, failure and state.
//!
//! Outside the layer order: a test harness.
//! - **Owns.** Fixture reports, and the Ruby checks that read every fact of them.
//! - **Depends on.** The production report classes, the host views and the vocabulary's report.
//! - **Must not know.** How a partition is saved or copied, or how a report travels.

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
    time::Duration,
};

use magnus::{Error, Ruby, function, prelude::*};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    DomainName, ModelKind, NodeRef, NodeUnitRef, OwnershipStateComponent, PartitionSync,
    PartitionSyncOutcome, SyncCancellation, SyncEnding, SyncFailure, SyncLevel, SyncReplicas,
    SyncReport, SyncTarget, SyncWait, SyncedPartition, Unit,
};

use super::{entity, node, outcome};

/// Every state a graph node can keep, in declared order.
const EVERY_STATE: [OwnershipStateComponent; 14] = [
    OwnershipStateComponent::BranchAggregated,
    OwnershipStateComponent::BranchLifecycle,
    OwnershipStateComponent::Deduplicator,
    OwnershipStateComponent::KafkaOffsets,
    OwnershipStateComponent::MaterializedRelay,
    OwnershipStateComponent::WasmProcessor,
    OwnershipStateComponent::WindowProcessor,
    OwnershipStateComponent::Inferencer,
    OwnershipStateComponent::ReordererRows,
    OwnershipStateComponent::CorrelatorRecords,
    OwnershipStateComponent::RequiredWaitMessages,
    OwnershipStateComponent::EmitterUncommittedRecords,
    OwnershipStateComponent::IcebergStagedRows,
    OwnershipStateComponent::RateLimitAllowances,
];

/// One partition of a fixture, one replica short of the two it asks for unless it reached the
/// level.
fn partition(
    entity: NodeRef,
    unit: Unit,
    owner: Option<&str>,
    outcome: PartitionSyncOutcome,
) -> (SyncedPartition, PartitionSync) {
    let confirmed = match outcome {
        PartitionSyncOutcome::Reached => 2,
        PartitionSyncOutcome::Cancelled { .. } | PartitionSyncOutcome::Failed { .. } => 1,
    };
    (
        SyncedPartition {
            unit: NodeUnitRef::new(entity, unit),
            owner: owner.map(node),
        },
        PartitionSync {
            confirmed,
            asked: 2,
            outcome,
        },
    )
}

/// The view of a report of these partitions, at `level` and ended as `ending`, of a domain where
/// an ingestor and an emitter keep states with no saved form.
fn view(
    level: SyncLevel,
    ending: SyncEnding,
    partitions: BTreeMap<SyncedPartition, PartitionSync>,
) -> crate::command_reports::SyncReport {
    let report = SyncReport {
        domain: DomainName::parse("tenant").assured("the fixture's domain name is valid"),
        level,
        ending,
        partitions,
        unsaved: BTreeMap::from([
            (
                entity(ModelKind::Ingestor, "prices_in"),
                BTreeSet::from([OwnershipStateComponent::RateLimitAllowances]),
            ),
            (
                entity(ModelKind::Emitter, "published"),
                BTreeSet::from([
                    OwnershipStateComponent::IcebergStagedRows,
                    OwnershipStateComponent::EmitterUncommittedRecords,
                ]),
            ),
        ]),
    };
    let report = outcome(None, None, Some(report))
        .sync_report()
        .assured("the fixture's outcome carries the report");
    crate::command_reports::SyncReport::new(report)
}

/// A `SYNC` that failed: a partition reached the level, and one failed for each reason.
fn failed() -> crate::command_reports::SyncReport {
    let window = || entity(ModelKind::WindowProcessor, "collection_window");
    let last_instance = Unit::try_instance(Unit::MAX_INSTANCE_INDEX)
        .assured("the last instance is inside the execution unit range");
    let partitions = BTreeMap::from([
        partition(
            entity(ModelKind::Ingestor, "prices_in"),
            last_instance,
            Some("node-1"),
            PartitionSyncOutcome::Reached,
        ),
        partition(
            window(),
            Unit::partition(0),
            Some("node-2"),
            PartitionSyncOutcome::Failed {
                reason: SyncFailure::OwnerLost,
            },
        ),
        partition(
            window(),
            Unit::partition(u32::MAX),
            Some("node-3"),
            PartitionSyncOutcome::Failed {
                reason: SyncFailure::SaveFailed,
            },
        ),
    ]);
    view(
        SyncLevel::Durable(SyncTarget::Owner),
        SyncEnding::Failed,
        partitions,
    )
}

/// A `SYNC` whose own limit passed while one relay waited for each thing a partition can wait for.
fn cancelled() -> crate::command_reports::SyncReport {
    let waits = [
        SyncWait::NoOwner,
        SyncWait::Owner,
        SyncWait::Save {
            states: BTreeSet::from([
                OwnershipStateComponent::MaterializedRelay,
                OwnershipStateComponent::BranchAggregated,
            ]),
        },
        SyncWait::Capacity {
            states: BTreeSet::from(EVERY_STATE),
        },
        SyncWait::Servers { assigned: 1 },
        SyncWait::Replicas {
            nodes: BTreeSet::from([node("node-3"), node("node-2")]),
        },
    ];
    let mut partitions = BTreeMap::new();
    for (index, waiting_for) in (0_u32..).zip(waits) {
        let owner = match waiting_for {
            SyncWait::NoOwner => None,
            _ => Some("node-1"),
        };
        let (partition, sync) = partition(
            entity(ModelKind::Relay, "summaries"),
            Unit::partition(index),
            owner,
            PartitionSyncOutcome::Cancelled { waiting_for },
        );
        partitions.insert(partition, sync);
    }
    view(
        SyncLevel::InMemory(SyncReplicas::Count(NonZeroU32::MAX)),
        SyncEnding::Cancelled(SyncCancellation::Limit {
            after: Duration::from_nanos(u64::MAX),
        }),
        partitions,
    )
}

/// The levels and endings the two reports above leave out, each on a graph node that keeps
/// everything in its single unit.
fn others() -> magnus::RArray {
    let ruby = Ruby::get().assured("a native fixture function holds the GVL");
    let two = SyncReplicas::Count(NonZeroU32::MIN.saturating_add(1));
    let reports = [
        (
            SyncLevel::Durable(SyncTarget::Replicas(two)),
            SyncEnding::Reached,
        ),
        (
            SyncLevel::Durable(SyncTarget::Replicas(SyncReplicas::All)),
            SyncEnding::Cancelled(SyncCancellation::Requested),
        ),
        (
            SyncLevel::InMemory(SyncReplicas::All),
            SyncEnding::Cancelled(SyncCancellation::DomainStopped),
        ),
        (
            SyncLevel::Durable(SyncTarget::Owner),
            SyncEnding::Cancelled(SyncCancellation::LeadershipLost),
        ),
    ];
    ruby.ary_from_iter(reports.into_iter().map(|(level, ending)| {
        let single = partition(
            entity(ModelKind::Generator, "ticks"),
            Unit::SINGLE,
            Some("node-1"),
            PartitionSyncOutcome::Reached,
        );
        view(level, ending, BTreeMap::from([single]))
    }))
}

pub(super) fn check(ruby: &Ruby) -> Result<(), Error> {
    let fixture = ruby.define_module("RubySyncReportFixture")?;
    fixture.define_singleton_method("failed", function!(failed, 0))?;
    fixture.define_singleton_method("cancelled", function!(cancelled, 0))?;
    fixture.define_singleton_method("others", function!(others, 0))?;
    ruby.eval::<magnus::Value>(
        r#"
nx = Nervix::Client
levels = nx::SyncLevel
endings = nx::SyncEnding
outcomes = nx::PartitionSyncOutcome
units = nx::InspectionUnitKind
states = nx::OwnershipStateComponent
failed = RubySyncReportFixture.failed
raise 'the synced domain' unless failed.domain == 'tenant'
raise 'a level that names no number' unless [failed.level, failed.level_replicas] == [levels::DURABLE_TO_OWNER, nil]
raise 'an ending without a limit' unless [failed.ending, failed.cancel_after_nanos] == [endings::FAILED, nil]
facts = failed.partitions.map do |partition|
  raise 'nothing left to wait for' unless partition.waiting_for.nil?
  [partition.entity_kind, partition.entity, partition.unit_kind, partition.unit_index, partition.owner,
   partition.confirmed, partition.asked, partition.outcome, partition.failure]
end
raise 'every partition' unless facts == [
  ['INGESTOR', 'prices_in', units::INSTANCE, 2**64 - 2**32 - 2, 'node-1', 2, 2, outcomes::REACHED, nil],
  ['WINDOW PROCESSOR', 'collection_window', units::PARTITION, 0, 'node-2', 1, 2, outcomes::FAILED, nx::SyncFailure::OWNER_LOST],
  ['WINDOW PROCESSOR', 'collection_window', units::PARTITION, 2**32 - 1, 'node-3', 1, 2, outcomes::FAILED, nx::SyncFailure::SAVE_FAILED]
]
unsaved = failed.unsaved
raise 'every state with no saved form' unless unsaved.map { |kept| [kept.entity_kind, kept.entity, kept.states] } == [
  ['EMITTER', 'published', [states::EMITTER_UNCOMMITTED_RECORDS, states::ICEBERG_STAGED_ROWS]],
  ['INGESTOR', 'prices_in', [states::RATE_LIMIT_ALLOWANCES]]
]
cancelled = RubySyncReportFixture.cancelled
raise 'a level that names a number' unless [cancelled.level, cancelled.level_replicas] == [levels::IN_MEMORY_TO_REPLICAS, 2**32 - 1]
raise 'the limit that passed' unless [cancelled.ending, cancelled.cancel_after_nanos] == [endings::CANCELLED_BY_LIMIT, 2**64 - 1]
raise 'only cancelled partitions' unless cancelled.partitions.all? { |partition| partition.outcome == outcomes::CANCELLED && partition.failure.nil? }
raise 'a partition no server ran' unless cancelled.partitions.map(&:owner) == [nil] + ['node-1'] * 5
waits = nx::SyncWaitKind
facts = cancelled.partitions.map(&:waiting_for).map { |wait| [wait.kind, wait.states, wait.assigned, wait.nodes] }
raise 'every wait' unless facts == [
  [waits::NO_OWNER, nil, nil, nil],
  [waits::OWNER, nil, nil, nil],
  [waits::SAVE, [states::BRANCH_AGGREGATED, states::MATERIALIZED_RELAY], nil, nil],
  [waits::CAPACITY, [
    states::BRANCH_AGGREGATED, states::BRANCH_LIFECYCLE, states::DEDUPLICATOR, states::KAFKA_OFFSETS,
    states::MATERIALIZED_RELAY, states::WASM_PROCESSOR, states::WINDOW_PROCESSOR, states::INFERENCER,
    states::REORDERER_ROWS, states::CORRELATOR_RECORDS, states::REQUIRED_WAIT_MESSAGES,
    states::EMITTER_UNCOMMITTED_RECORDS, states::ICEBERG_STAGED_ROWS, states::RATE_LIMIT_ALLOWANCES
  ], nil, nil],
  [waits::SERVERS, nil, 1, nil],
  [waits::REPLICAS, nil, nil, %w[node-2 node-3]]
]
others = RubySyncReportFixture.others.map do |report|
  raise 'a graph node in one unit' unless report.partitions.map { |partition| [partition.unit_kind, partition.unit_index] } == [[units::SINGLE, nil]]
  [report.level, report.level_replicas, report.ending, report.cancel_after_nanos]
end
raise 'every other level and ending' unless others == [
  [levels::DURABLE_TO_REPLICAS, 2, endings::REACHED, nil],
  [levels::DURABLE_TO_ALL_REPLICAS, nil, endings::CANCELLED_BY_REQUEST, nil],
  [levels::IN_MEMORY_TO_ALL_REPLICAS, nil, endings::CANCELLED_BY_STOP, nil],
  [levels::DURABLE_TO_OWNER, nil, endings::CANCELLED_BY_LEADERSHIP_LOSS, nil]
]
last = cancelled.partitions.last.waiting_for
cancelled = failed = nil
GC.start
raise 'a view outlives its report' unless last.nodes == %w[node-2 node-3] && unsaved.last.states.length == 1
"#,
    )?;
    Ok(())
}
