//! Whole-value checks, fixtures and refusals of the sync report.
//!
//! Layer: test harness.
//! - **Owns.** Round trips of every level, ending, wait and failure, tables written by hand exactly
//!   as given, and the current decoder refusals.
//! - **Depends on.** Production codecs, current tables and bounded report generation.
//! - **Must not know.** How a node saves or copies a partition, or the text an answer renders the
//!   report as.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "verifies the sync report boundary")
)]

use flatbuffers::{FlatBufferBuilder, ForwardsUOffset, UnionWIPOffset};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain, Entropy};
use nervix_models::{ModelKind, ModelName, Unit, UnitKind};

use super::*;
use crate::{
    SessionLimits,
    command_reports::tests::round_trip,
    tests::fixtures::{decode_error, limits, name},
};

fn entity(kind: ModelKind, raw: &str) -> NodeRef {
    NodeRef::new(kind, name::<ModelName>(raw))
}

/// One partition of an example, and how it ended.
struct Example<'a> {
    entity: NodeRef,
    unit: Unit,
    owner: Option<&'a str>,
    confirmed: u32,
    asked: u32,
    outcome: PartitionSyncOutcome,
}

impl Example<'_> {
    fn entry(self) -> (SyncedPartition, PartitionSync) {
        let partition = SyncedPartition {
            unit: NodeUnitRef::new(self.entity, self.unit),
            owner: self.owner.map(name),
        };
        let sync = PartitionSync {
            confirmed: self.confirmed,
            asked: self.asked,
            outcome: self.outcome,
        };
        (partition, sync)
    }
}

/// Whatever a partition can wait for: a window processor's partition for each wait, in the order
/// the vocabulary declares them.
fn every_wait() -> [SyncWait; 6] {
    [
        SyncWait::NoOwner,
        SyncWait::Owner,
        SyncWait::Save {
            states: BTreeSet::from([
                OwnershipStateComponent::BranchAggregated,
                OwnershipStateComponent::BranchLifecycle,
                OwnershipStateComponent::WindowProcessor,
            ]),
        },
        SyncWait::Capacity {
            states: ALL_OWNERSHIP_STATE_COMPONENTS.iter().copied().collect(),
        },
        SyncWait::Servers { assigned: 1 },
        SyncWait::Replicas {
            nodes: BTreeSet::from([name("node-2"), name("node-3")]),
        },
    ]
}

/// How many replicas `level` asks of a partition, in a cluster that keeps two of each.
fn replicas_asked(level: SyncLevel) -> u32 {
    let replicas = match level {
        SyncLevel::Durable(SyncTarget::Owner) => return 0,
        SyncLevel::Durable(SyncTarget::Replicas(replicas)) | SyncLevel::InMemory(replicas) => {
            replicas
        }
    };
    match replicas {
        SyncReplicas::Count(count) => count.get(),
        SyncReplicas::All => 2,
    }
}

/// A `SYNC` at `level` that ended as `ending`.
///
/// One graph node runs on every server, one in instances and one in partitions, and every one of
/// their partitions reached the level. Unless the statement did, a partition waited for each thing
/// one can wait for, and when it failed, a partition failed for each reason. Three graph nodes keep
/// states with no saved form.
pub(crate) fn sync_example(level: SyncLevel, ending: SyncEnding) -> SyncReport {
    let asked = replicas_asked(level);
    let mut partitions = BTreeMap::new();
    let mut add = |example: Example<'_>| {
        let (partition, sync) = example.entry();
        partitions.insert(partition, sync);
    };
    for server in ["node-1", "node-2", "node-3"] {
        add(Example {
            entity: entity(ModelKind::Ingestor, "orders_in"),
            unit: Unit::SINGLE,
            owner: Some(server),
            confirmed: 0,
            asked: 0,
            outcome: PartitionSyncOutcome::Reached,
        });
    }
    let last_instance = Unit::try_instance(Unit::MAX_INSTANCE_INDEX)
        .assured("the last instance is inside the execution unit range");
    add(Example {
        entity: entity(ModelKind::Ingestor, "prices_in"),
        unit: last_instance,
        owner: Some("node-2"),
        confirmed: asked,
        asked,
        outcome: PartitionSyncOutcome::Reached,
    });
    for (index, server) in [(0, "node-1"), (u32::MAX, "node-3")] {
        add(Example {
            entity: entity(ModelKind::Deduplicator, "ledger"),
            unit: Unit::partition(index),
            owner: Some(server),
            confirmed: asked,
            asked,
            outcome: PartitionSyncOutcome::Reached,
        });
    }
    if !ending.is_reached() {
        for (index, waiting_for) in (0_u32..).zip(every_wait()) {
            add(Example {
                entity: entity(ModelKind::WindowProcessor, "collection_window"),
                unit: Unit::partition(index),
                owner: match waiting_for {
                    SyncWait::NoOwner => None,
                    _ => Some("node-1"),
                },
                // One replica short of the level, where it asks for any.
                confirmed: asked.saturating_sub(1),
                asked,
                outcome: PartitionSyncOutcome::Cancelled { waiting_for },
            });
        }
    }
    if let SyncEnding::Failed = ending {
        for (index, &reason) in (0_u32..).zip(ALL_SYNC_FAILURES) {
            add(Example {
                entity: entity(ModelKind::Inferencer, "scores"),
                unit: Unit::partition(index),
                owner: Some("node-3"),
                confirmed: 0,
                asked,
                outcome: PartitionSyncOutcome::Failed { reason },
            });
        }
    }
    let unsaved = BTreeMap::from([
        (
            entity(ModelKind::Correlator, "matches"),
            BTreeSet::from([OwnershipStateComponent::CorrelatorRecords]),
        ),
        (
            entity(ModelKind::Emitter, "published"),
            BTreeSet::from([
                OwnershipStateComponent::RequiredWaitMessages,
                OwnershipStateComponent::EmitterUncommittedRecords,
                OwnershipStateComponent::IcebergStagedRows,
            ]),
        ),
        (
            entity(ModelKind::Ingestor, "orders_in"),
            BTreeSet::from([OwnershipStateComponent::RateLimitAllowances]),
        ),
    ]);
    SyncReport {
        domain: name("tenant"),
        level,
        ending,
        partitions,
        unsaved,
    }
}

/// Every level a `SYNC` can ask for, a counted number of replicas at the least and the most.
fn every_level() -> [SyncLevel; 7] {
    let [one, most] = [NonZeroU32::MIN, NonZeroU32::MAX].map(SyncReplicas::Count);
    [
        SyncLevel::Durable(SyncTarget::Owner),
        SyncLevel::Durable(SyncTarget::Replicas(one)),
        SyncLevel::Durable(SyncTarget::Replicas(most)),
        SyncLevel::Durable(SyncTarget::Replicas(SyncReplicas::All)),
        SyncLevel::InMemory(one),
        SyncLevel::InMemory(most),
        SyncLevel::InMemory(SyncReplicas::All),
    ]
}

#[test]
fn a_sync_report_keeps_its_level_its_ending_and_every_partition() {
    for level in every_level() {
        for ending in [
            SyncEnding::Reached,
            SyncEnding::Failed,
            SyncEnding::Cancelled(SyncCancellation::Requested),
            SyncEnding::Cancelled(SyncCancellation::DomainStopped),
            SyncEnding::Cancelled(SyncCancellation::LeadershipLost),
        ] {
            round_trip(None, None, Some(sync_example(level, ending)));
        }
    }
    let mut nothing_kept = sync_example(SyncLevel::Durable(SyncTarget::Owner), SyncEnding::Reached);
    nothing_kept.partitions.clear();
    nothing_kept.unsaved.clear();
    round_trip(None, None, Some(nothing_kept));
}

#[test]
fn a_limit_keeps_every_nanosecond_and_one_past_the_field_is_refused() {
    let report = |after| {
        sync_example(
            SyncLevel::InMemory(SyncReplicas::All),
            SyncEnding::Cancelled(SyncCancellation::Limit { after }),
        )
    };
    let longest = Duration::from_nanos(u64::MAX);
    for after in [Duration::ZERO, Duration::from_nanos(1), longest] {
        round_trip(None, None, Some(report(after)));
    }
    let past = longest
        .checked_add(Duration::from_nanos(1))
        .assured("a duration holds far more than u64::MAX nanoseconds");
    assert_eq!(
        encode_error(&report(past)),
        WireEncodeError::InvalidValue {
            field: "SyncLimitPassed.after_nanos",
            kind: "duration of at most u64::MAX nanoseconds",
        }
    );
}

/// Why `report` cannot be encoded.
fn encode_error(report: &SyncReport) -> WireEncodeError {
    let limits = limits();
    let mut encoder = Encoder::new(limits.frame_bytes(), &limits);
    match encode_sync_report(&mut encoder, report) {
        Ok(_) => panic!("the report was encoded: {report:?}"),
        Err(error) => error.current_context().clone(),
    }
}

#[test]
fn a_list_that_names_nothing_is_not_sent() {
    let valid = sync_example(
        SyncLevel::Durable(SyncTarget::Owner),
        SyncEnding::Cancelled(SyncCancellation::Requested),
    );
    for (waiting_for, field) in [
        (
            SyncWait::Save {
                states: BTreeSet::new(),
            },
            "SyncWaitSave.states",
        ),
        (
            SyncWait::Capacity {
                states: BTreeSet::new(),
            },
            "SyncWaitCapacity.states",
        ),
        (
            SyncWait::Replicas {
                nodes: BTreeSet::new(),
            },
            "SyncWaitReplicas.nodes",
        ),
    ] {
        let mut report = valid.clone();
        for sync in report.partitions.values_mut() {
            sync.outcome = PartitionSyncOutcome::Cancelled {
                waiting_for: waiting_for.clone(),
            };
        }
        assert_eq!(
            encode_error(&report),
            WireEncodeError::EmptyCollection { field }
        );
    }
    let mut report = valid;
    for states in report.unsaved.values_mut() {
        states.clear();
    }
    assert_eq!(
        encode_error(&report),
        WireEncodeError::EmptyCollection {
            field: "UnsavedStates.states"
        }
    );
}

#[test]
fn the_schema_declares_the_states_in_the_order_their_lists_are_sorted_by() {
    for pair in ALL_OWNERSHIP_STATE_COMPONENTS.windows(2) {
        let [earlier, later] = pair else {
            panic!("a window of two holds two states");
        };
        assert!(earlier < later, "{earlier:?} is listed before {later:?}");
        assert!(
            wire::OwnershipStateComponent::from(*earlier)
                < wire::OwnershipStateComponent::from(*later),
            "the schema declares {earlier:?} before {later:?}"
        );
    }
}

/// How many replicas a level names, exactly as its table carries them.
#[derive(Debug, Clone, PartialEq)]
enum RawReplicas {
    Counted(u32),
    All,
    Undeclared(u8),
}

/// A level, exactly as its table carries it.
#[derive(Debug, Clone, PartialEq)]
enum RawLevel {
    DurableToOwner,
    DurableToReplicas(RawReplicas),
    InMemoryToReplicas(RawReplicas),
    Undeclared(u8),
}

/// Why a statement was called off, exactly as its table carries it.
#[derive(Debug, Clone, PartialEq)]
enum RawCancellation {
    Requested,
    Limit(u64),
    DomainStopped,
    LeadershipLost,
    Undeclared(u8),
}

/// An ending, exactly as its table carries it.
#[derive(Debug, Clone, PartialEq)]
enum RawEnding {
    Reached,
    Cancelled(RawCancellation),
    Failed,
    Undeclared(u8),
}

/// The unit of a partition, exactly as its table carries it.
#[derive(Debug, Clone, PartialEq)]
enum RawUnit {
    Single,
    Partition(u32),
    Instance(u64),
    Undeclared(u8),
}

/// What a partition waited for, exactly as its table carries it.
#[derive(Debug, Clone, PartialEq)]
enum RawWait {
    NoOwner,
    Owner,
    Save(Vec<wire::OwnershipStateComponent>),
    Capacity(Vec<wire::OwnershipStateComponent>),
    Servers(u32),
    Replicas(Vec<String>),
    Undeclared(u8),
}

/// How a partition ended, exactly as its table carries it.
#[derive(Debug, Clone, PartialEq)]
enum RawOutcome {
    Reached,
    Cancelled(RawWait),
    Failed(Option<wire::SyncFailure>),
    Undeclared(u8),
}

/// The entity a table names, exactly as given.
#[derive(Debug, Clone, PartialEq)]
struct RawEntity {
    kind: wire::ModelKind,
    name: String,
}

/// One partition, exactly as its table carries it.
#[derive(Debug, Clone, PartialEq)]
struct RawPartition {
    entity: RawEntity,
    unit: RawUnit,
    owner: Option<String>,
    confirmed: u32,
    asked: u32,
    outcome: RawOutcome,
}

/// The states of one graph node that have no saved form, exactly as their table carries them.
#[derive(Debug, Clone, PartialEq)]
struct RawUnsaved {
    entity: RawEntity,
    states: Vec<wire::OwnershipStateComponent>,
}

/// A report whose tables list everything exactly as given, which the typed report cannot hold
/// unless every list is in its declared order and every member and value is declared.
#[derive(Debug, Clone, PartialEq)]
struct RawReport {
    domain: String,
    level: RawLevel,
    ending: RawEnding,
    partitions: Vec<RawPartition>,
    unsaved: Vec<RawUnsaved>,
}

fn raw_states(states: &BTreeSet<OwnershipStateComponent>) -> Vec<wire::OwnershipStateComponent> {
    states.iter().map(|state| (*state).into()).collect()
}

impl From<SyncReplicas> for RawReplicas {
    fn from(replicas: SyncReplicas) -> Self {
        match replicas {
            SyncReplicas::Count(count) => Self::Counted(count.get()),
            SyncReplicas::All => Self::All,
        }
    }
}

impl From<SyncLevel> for RawLevel {
    fn from(level: SyncLevel) -> Self {
        match level {
            SyncLevel::Durable(SyncTarget::Owner) => Self::DurableToOwner,
            SyncLevel::Durable(SyncTarget::Replicas(replicas)) => {
                Self::DurableToReplicas(replicas.into())
            }
            SyncLevel::InMemory(replicas) => Self::InMemoryToReplicas(replicas.into()),
        }
    }
}

impl From<SyncEnding> for RawEnding {
    fn from(ending: SyncEnding) -> Self {
        let cancellation = match ending {
            SyncEnding::Reached => return Self::Reached,
            SyncEnding::Failed => return Self::Failed,
            SyncEnding::Cancelled(cancellation) => cancellation,
        };
        Self::Cancelled(match cancellation {
            SyncCancellation::Requested => RawCancellation::Requested,
            SyncCancellation::Limit { after } => RawCancellation::Limit(
                u64::try_from(after.as_nanos())
                    .assured("a generated or decoded limit holds at most u64::MAX nanoseconds"),
            ),
            SyncCancellation::DomainStopped => RawCancellation::DomainStopped,
            SyncCancellation::LeadershipLost => RawCancellation::LeadershipLost,
        })
    }
}

impl From<&SyncWait> for RawWait {
    fn from(wait: &SyncWait) -> Self {
        match wait {
            SyncWait::NoOwner => Self::NoOwner,
            SyncWait::Owner => Self::Owner,
            SyncWait::Save { states } => Self::Save(raw_states(states)),
            SyncWait::Capacity { states } => Self::Capacity(raw_states(states)),
            SyncWait::Servers { assigned } => Self::Servers(*assigned),
            SyncWait::Replicas { nodes } => {
                Self::Replicas(nodes.iter().map(ToString::to_string).collect())
            }
        }
    }
}

impl From<&NodeRef> for RawEntity {
    fn from(entity: &NodeRef) -> Self {
        Self {
            kind: entity.kind.into(),
            name: entity.identifier.to_string(),
        }
    }
}

impl From<&SyncReport> for RawReport {
    fn from(report: &SyncReport) -> Self {
        let mut partitions = Vec::new();
        for (partition, sync) in &report.partitions {
            partitions.push(RawPartition {
                entity: (&partition.unit.node).into(),
                unit: match partition.unit.unit.kind() {
                    UnitKind::Single => RawUnit::Single,
                    UnitKind::Partition(index) => RawUnit::Partition(index),
                    UnitKind::Instance(index) => RawUnit::Instance(index),
                },
                owner: partition.owner.as_ref().map(ToString::to_string),
                confirmed: sync.confirmed,
                asked: sync.asked,
                outcome: match &sync.outcome {
                    PartitionSyncOutcome::Reached => RawOutcome::Reached,
                    PartitionSyncOutcome::Cancelled { waiting_for } => {
                        RawOutcome::Cancelled(waiting_for.into())
                    }
                    PartitionSyncOutcome::Failed { reason } => {
                        RawOutcome::Failed(Some((*reason).into()))
                    }
                },
            });
        }
        let mut unsaved = Vec::new();
        for (entity, states) in &report.unsaved {
            unsaved.push(RawUnsaved {
                entity: entity.into(),
                states: raw_states(states),
            });
        }
        Self {
            domain: report.domain.to_string(),
            level: report.level.into(),
            ending: report.ending.into(),
            partitions,
            unsaved,
        }
    }
}

type Union = WIPOffset<UnionWIPOffset>;

impl RawReplicas {
    fn write(&self, builder: &mut FlatBufferBuilder<'_>) -> EncodedUnion<wire::SyncReplicas> {
        match self {
            Self::Counted(count) => EncodedUnion::new(
                wire::SyncReplicas::CountedReplicas,
                wire::CountedReplicas::create(
                    builder,
                    &wire::CountedReplicasArgs { count: *count },
                ),
            ),
            Self::All => EncodedUnion {
                discriminant: wire::SyncReplicas::AllReplicas,
                value: empty_table(builder),
            },
            Self::Undeclared(member) => EncodedUnion {
                discriminant: wire::SyncReplicas(*member),
                value: empty_table(builder),
            },
        }
    }
}

/// A table without a field, which every member that carries nothing looks like, and an undeclared
/// one too.
fn empty_table(builder: &mut FlatBufferBuilder<'_>) -> Union {
    wire::AllReplicas::create(builder, &wire::AllReplicasArgs {}).as_union_value()
}

impl RawLevel {
    fn write(&self, builder: &mut FlatBufferBuilder<'_>) -> EncodedUnion<wire::SyncLevel> {
        match self {
            Self::DurableToOwner => EncodedUnion {
                discriminant: wire::SyncLevel::SyncDurableToOwner,
                value: empty_table(builder),
            },
            Self::DurableToReplicas(replicas) => {
                let replicas = replicas.write(builder);
                let durable = wire::SyncDurableToReplicas::create(
                    builder,
                    &wire::SyncDurableToReplicasArgs {
                        replicas_type: replicas.discriminant,
                        replicas: Some(replicas.value),
                    },
                );
                EncodedUnion::new(wire::SyncLevel::SyncDurableToReplicas, durable)
            }
            Self::InMemoryToReplicas(replicas) => {
                let replicas = replicas.write(builder);
                let in_memory = wire::SyncInMemoryToReplicas::create(
                    builder,
                    &wire::SyncInMemoryToReplicasArgs {
                        replicas_type: replicas.discriminant,
                        replicas: Some(replicas.value),
                    },
                );
                EncodedUnion::new(wire::SyncLevel::SyncInMemoryToReplicas, in_memory)
            }
            Self::Undeclared(member) => EncodedUnion {
                discriminant: wire::SyncLevel(*member),
                value: empty_table(builder),
            },
        }
    }
}

impl RawEnding {
    fn write(&self, builder: &mut FlatBufferBuilder<'_>) -> EncodedUnion<wire::SyncEnding> {
        let cancellation = match self {
            Self::Reached => {
                return EncodedUnion {
                    discriminant: wire::SyncEnding::SyncReached,
                    value: empty_table(builder),
                };
            }
            Self::Failed => {
                return EncodedUnion {
                    discriminant: wire::SyncEnding::SyncFailed,
                    value: empty_table(builder),
                };
            }
            Self::Undeclared(member) => {
                return EncodedUnion {
                    discriminant: wire::SyncEnding(*member),
                    value: empty_table(builder),
                };
            }
            Self::Cancelled(cancellation) => cancellation,
        };
        let by_type = match cancellation {
            RawCancellation::Requested => wire::SyncCancellation::SyncCancelRequested,
            RawCancellation::Limit(_) => wire::SyncCancellation::SyncLimitPassed,
            RawCancellation::DomainStopped => wire::SyncCancellation::SyncDomainStopped,
            RawCancellation::LeadershipLost => wire::SyncCancellation::SyncLeadershipLost,
            RawCancellation::Undeclared(member) => wire::SyncCancellation(*member),
        };
        let by = match cancellation {
            RawCancellation::Limit(after_nanos) => wire::SyncLimitPassed::create(
                builder,
                &wire::SyncLimitPassedArgs {
                    after_nanos: *after_nanos,
                },
            )
            .as_union_value(),
            _ => empty_table(builder),
        };
        let cancelled = wire::SyncCancelled::create(
            builder,
            &wire::SyncCancelledArgs {
                by_type,
                by: Some(by),
            },
        );
        EncodedUnion::new(wire::SyncEnding::SyncCancelled, cancelled)
    }
}

impl RawEntity {
    fn write<'fbb>(&self, builder: &mut FlatBufferBuilder<'fbb>) -> WIPOffset<wire::NodeRef<'fbb>> {
        let name = builder.create_string(&self.name);
        wire::NodeRef::create(
            builder,
            &wire::NodeRefArgs {
                kind: Some(self.kind),
                name: Some(name),
            },
        )
    }
}

impl RawUnit {
    fn write(&self, builder: &mut FlatBufferBuilder<'_>) -> EncodedUnion<wire::PlacementUnit> {
        match self {
            Self::Single => EncodedUnion {
                discriminant: wire::PlacementUnit::SingleUnit,
                value: empty_table(builder),
            },
            Self::Partition(partition) => EncodedUnion::new(
                wire::PlacementUnit::PartitionUnit,
                wire::PartitionUnit::create(
                    builder,
                    &wire::PartitionUnitArgs {
                        partition: *partition,
                    },
                ),
            ),
            Self::Instance(instance) => EncodedUnion::new(
                wire::PlacementUnit::InstanceUnit,
                wire::InstanceUnit::create(
                    builder,
                    &wire::InstanceUnitArgs {
                        instance: *instance,
                    },
                ),
            ),
            Self::Undeclared(member) => EncodedUnion {
                discriminant: wire::PlacementUnit(*member),
                value: empty_table(builder),
            },
        }
    }
}

impl RawWait {
    fn write(&self, builder: &mut FlatBufferBuilder<'_>) -> EncodedUnion<wire::SyncWait> {
        match self {
            Self::NoOwner => EncodedUnion {
                discriminant: wire::SyncWait::SyncWaitNoOwner,
                value: empty_table(builder),
            },
            Self::Owner => EncodedUnion {
                discriminant: wire::SyncWait::SyncWaitOwner,
                value: empty_table(builder),
            },
            Self::Save(states) => {
                let states = builder.create_vector(states);
                let save = wire::SyncWaitSave::create(
                    builder,
                    &wire::SyncWaitSaveArgs {
                        states: Some(states),
                    },
                );
                EncodedUnion::new(wire::SyncWait::SyncWaitSave, save)
            }
            Self::Capacity(states) => {
                let states = builder.create_vector(states);
                let capacity = wire::SyncWaitCapacity::create(
                    builder,
                    &wire::SyncWaitCapacityArgs {
                        states: Some(states),
                    },
                );
                EncodedUnion::new(wire::SyncWait::SyncWaitCapacity, capacity)
            }
            Self::Servers(assigned) => {
                let servers = wire::SyncWaitServers::create(
                    builder,
                    &wire::SyncWaitServersArgs {
                        assigned: *assigned,
                    },
                );
                EncodedUnion::new(wire::SyncWait::SyncWaitServers, servers)
            }
            Self::Replicas(nodes) => {
                let mut names: Vec<WIPOffset<&str>> = Vec::new();
                for node in nodes {
                    names.push(builder.create_string(node));
                }
                let nodes = builder.create_vector(&names);
                let replicas = wire::SyncWaitReplicas::create(
                    builder,
                    &wire::SyncWaitReplicasArgs { nodes: Some(nodes) },
                );
                EncodedUnion::new(wire::SyncWait::SyncWaitReplicas, replicas)
            }
            Self::Undeclared(member) => EncodedUnion {
                discriminant: wire::SyncWait(*member),
                value: empty_table(builder),
            },
        }
    }
}

impl RawOutcome {
    fn write(
        &self,
        builder: &mut FlatBufferBuilder<'_>,
    ) -> EncodedUnion<wire::PartitionSyncOutcome> {
        match self {
            Self::Reached => EncodedUnion {
                discriminant: wire::PartitionSyncOutcome::PartitionReached,
                value: empty_table(builder),
            },
            Self::Cancelled(waiting_for) => {
                let waiting_for = waiting_for.write(builder);
                let cancelled = wire::PartitionCancelled::create(
                    builder,
                    &wire::PartitionCancelledArgs {
                        waiting_for_type: waiting_for.discriminant,
                        waiting_for: Some(waiting_for.value),
                    },
                );
                EncodedUnion::new(wire::PartitionSyncOutcome::PartitionCancelled, cancelled)
            }
            Self::Failed(reason) => {
                let failed = wire::PartitionFailed::create(
                    builder,
                    &wire::PartitionFailedArgs { reason: *reason },
                );
                EncodedUnion::new(wire::PartitionSyncOutcome::PartitionFailed, failed)
            }
            Self::Undeclared(member) => EncodedUnion {
                discriminant: wire::PartitionSyncOutcome(*member),
                value: empty_table(builder),
            },
        }
    }
}

impl RawReport {
    /// The report as a buffer of its own.
    fn write(&self) -> Vec<u8> {
        let mut builder = FlatBufferBuilder::new();
        let domain = builder.create_string(&self.domain);
        let level = self.level.write(&mut builder);
        let ending = self.ending.write(&mut builder);
        let mut partitions: Vec<WIPOffset<wire::PartitionSync<'_>>> = Vec::new();
        for partition in &self.partitions {
            let entity = partition.entity.write(&mut builder);
            let unit = partition.unit.write(&mut builder);
            let owner = partition
                .owner
                .as_ref()
                .map(|owner| builder.create_string(owner));
            let outcome = partition.outcome.write(&mut builder);
            partitions.push(wire::PartitionSync::create(
                &mut builder,
                &wire::PartitionSyncArgs {
                    entity: Some(entity),
                    unit_type: unit.discriminant,
                    unit: Some(unit.value),
                    owner,
                    confirmed: partition.confirmed,
                    asked: partition.asked,
                    outcome_type: outcome.discriminant,
                    outcome: Some(outcome.value),
                },
            ));
        }
        let partitions: WIPOffset<Vector<'_, ForwardsUOffset<wire::PartitionSync<'_>>>> =
            builder.create_vector(&partitions);
        let mut unsaved = Vec::new();
        for kept in &self.unsaved {
            let entity = kept.entity.write(&mut builder);
            let states = builder.create_vector(&kept.states);
            unsaved.push(wire::UnsavedStates::create(
                &mut builder,
                &wire::UnsavedStatesArgs {
                    entity: Some(entity),
                    states: Some(states),
                },
            ));
        }
        let unsaved = builder.create_vector(&unsaved);
        let root = wire::SyncReport::create(
            &mut builder,
            &wire::SyncReportArgs {
                domain: Some(domain),
                level_type: level.discriminant,
                level: Some(level.value),
                ending_type: ending.discriminant,
                ending: Some(ending.value),
                partitions: Some(partitions),
                unsaved: Some(unsaved),
            },
        );
        builder.finish(root, None);
        builder.finished_data().to_vec()
    }

    /// Decodes the written tables through the production decoder.
    fn decode(&self) -> Result<SyncReport, Report<WireDecodeError>> {
        let bytes = self.write();
        let table = flatbuffers::root::<wire::SyncReport<'_>>(&bytes)
            .assured("the hand-built table is structurally valid");
        decode_sync_report(Decoder::new(&SessionLimits::DEFAULT), table)
    }
}

/// The states in the schema's spelling.
fn listed(states: &[OwnershipStateComponent]) -> Vec<wire::OwnershipStateComponent> {
    states.iter().map(|state| (*state).into()).collect()
}

/// A valid report of two partitions and two graph nodes with unsaved states, for a test to change
/// one part of.
fn raw_example() -> RawReport {
    let partition = |name: &str, index, outcome| RawPartition {
        entity: RawEntity {
            kind: wire::ModelKind::Deduplicator,
            name: name.to_string(),
        },
        unit: RawUnit::Partition(index),
        owner: Some("node-1".to_string()),
        confirmed: 1,
        asked: 2,
        outcome,
    };
    let unsaved = |kind, name: &str, states: &[OwnershipStateComponent]| RawUnsaved {
        entity: RawEntity {
            kind,
            name: name.to_string(),
        },
        states: listed(states),
    };
    RawReport {
        domain: "tenant".to_string(),
        level: RawLevel::DurableToReplicas(RawReplicas::Counted(2)),
        ending: RawEnding::Cancelled(RawCancellation::Limit(1)),
        partitions: vec![
            partition("ledger", 0, RawOutcome::Reached),
            partition(
                "ledger",
                1,
                RawOutcome::Cancelled(RawWait::Replicas(vec!["node-2".to_string()])),
            ),
        ],
        unsaved: vec![
            unsaved(
                wire::ModelKind::Correlator,
                "paired",
                &[OwnershipStateComponent::CorrelatorRecords],
            ),
            unsaved(
                wire::ModelKind::Reorderer,
                "held",
                &[
                    OwnershipStateComponent::ReordererRows,
                    OwnershipStateComponent::RequiredWaitMessages,
                ],
            ),
        ],
    }
}

/// Refuses [`raw_example`] once `change` altered it, and says why.
fn refused(change: impl FnOnce(&mut RawReport)) -> WireDecodeError {
    let mut report = raw_example();
    change(&mut report);
    assert_ne!(report, raw_example(), "the change altered the report");
    decode_error(report.decode())
}

#[test]
fn a_report_out_of_its_declared_order_or_with_a_repeated_entry_is_refused() {
    let valid = raw_example();
    let decoded = valid.decode().assured("the unaltered report is canonical");
    assert_eq!(RawReport::from(&decoded), valid);

    let unordered = |field| WireDecodeError::NonCanonicalSet { field };
    for change in [
        |report: &mut RawReport| report.partitions.swap(0, 1),
        |report: &mut RawReport| report.partitions[1].unit = RawUnit::Partition(0),
        |report: &mut RawReport| report.partitions[1].unit = RawUnit::Single,
        |report: &mut RawReport| report.partitions[1].entity.name = "a".to_string(),
        |report: &mut RawReport| report.partitions[1].entity.kind = wire::ModelKind::Correlator,
        // The same unit again, on a server that comes before the first, and on no server.
        |report: &mut RawReport| {
            report.partitions[1].unit = RawUnit::Partition(0);
            report.partitions[1].owner = Some("node-0".to_string());
        },
        |report: &mut RawReport| {
            report.partitions[1].unit = RawUnit::Partition(0);
            report.partitions[1].owner = None;
        },
    ] {
        assert_eq!(refused(change), unordered("SyncReport.partitions"));
    }
    for change in [
        |report: &mut RawReport| report.unsaved.swap(0, 1),
        |report: &mut RawReport| report.unsaved[1].entity = report.unsaved[0].entity.clone(),
    ] {
        assert_eq!(refused(change), unordered("SyncReport.unsaved"));
    }
    for change in [
        |report: &mut RawReport| report.unsaved[1].states.reverse(),
        |report: &mut RawReport| {
            report.unsaved[1].states = listed(&[
                OwnershipStateComponent::ReordererRows,
                OwnershipStateComponent::ReordererRows,
            ]);
        },
    ] {
        assert_eq!(refused(change), unordered("UnsavedStates.states"));
    }
    let backwards = listed(&[
        OwnershipStateComponent::Deduplicator,
        OwnershipStateComponent::BranchLifecycle,
    ]);
    let names = |names: [&str; 2]| names.map(str::to_string).to_vec();
    for (wait, field) in [
        (RawWait::Save(backwards.clone()), "SyncWaitSave.states"),
        (RawWait::Capacity(backwards), "SyncWaitCapacity.states"),
        (
            RawWait::Replicas(names(["node-3", "node-2"])),
            "SyncWaitReplicas.nodes",
        ),
        (
            RawWait::Replicas(names(["node-2", "node-2"])),
            "SyncWaitReplicas.nodes",
        ),
    ] {
        assert_eq!(
            refused(|report| report.partitions[1].outcome = RawOutcome::Cancelled(wait)),
            unordered(field)
        );
    }
}

#[test]
fn a_report_with_an_empty_list_a_zero_or_an_invalid_name_is_refused() {
    for (wait, field) in [
        (RawWait::Save(Vec::new()), "SyncWaitSave.states"),
        (RawWait::Capacity(Vec::new()), "SyncWaitCapacity.states"),
        (RawWait::Replicas(Vec::new()), "SyncWaitReplicas.nodes"),
    ] {
        assert_eq!(
            refused(|report| report.partitions[1].outcome = RawOutcome::Cancelled(wait)),
            WireDecodeError::EmptyCollection { field }
        );
    }
    assert_eq!(
        refused(|report| report.unsaved[0].states.clear()),
        WireDecodeError::EmptyCollection {
            field: "UnsavedStates.states"
        }
    );
    for level in [RawLevel::DurableToReplicas, RawLevel::InMemoryToReplicas] {
        assert_eq!(
            refused(|report| report.level = level(RawReplicas::Counted(0))),
            WireDecodeError::ZeroValue {
                field: "CountedReplicas.count"
            }
        );
    }
    let invalid = |field, kind| WireDecodeError::InvalidValue { field, kind };
    let past_the_last_instance = Unit::MAX_INSTANCE_INDEX
        .checked_add(1)
        .assured("the instance range ends below u64::MAX");
    assert_eq!(
        refused(|report| report.partitions[1].unit = RawUnit::Instance(past_the_last_instance)),
        invalid("PartitionSync.unit", "execution unit")
    );
    assert_eq!(
        refused(|report| report.domain = "not a domain".to_string()),
        invalid("SyncReport.domain", "name")
    );
    assert_eq!(
        refused(|report| report.partitions[0].owner = Some(String::new())),
        invalid("PartitionSync.owner", "name")
    );
    assert_eq!(
        refused(|report| {
            report.partitions[1].outcome =
                RawOutcome::Cancelled(RawWait::Replicas(vec!["node 2".to_string()]));
        }),
        invalid("SyncWaitReplicas.nodes", "name")
    );
    assert_eq!(
        refused(|report| report.unsaved[1].entity.name = "Held Rows".to_string()),
        invalid("NodeRef.name", "name")
    );
}

#[test]
fn a_report_with_an_undeclared_member_or_value_or_without_a_reason_is_refused() {
    let member = |field| WireDecodeError::UnknownUnionVariant {
        field,
        discriminant: 255,
    };
    let undeclared = RawReplicas::Undeclared(255);
    assert_eq!(
        refused(|report| report.level = RawLevel::Undeclared(255)),
        member("SyncReport.level")
    );
    assert_eq!(
        refused(|report| report.level = RawLevel::DurableToReplicas(undeclared.clone())),
        member("SyncDurableToReplicas.replicas")
    );
    assert_eq!(
        refused(|report| report.level = RawLevel::InMemoryToReplicas(undeclared)),
        member("SyncInMemoryToReplicas.replicas")
    );
    assert_eq!(
        refused(|report| report.ending = RawEnding::Undeclared(255)),
        member("SyncReport.ending")
    );
    assert_eq!(
        refused(|report| {
            report.ending = RawEnding::Cancelled(RawCancellation::Undeclared(255));
        }),
        member("SyncCancelled.by")
    );
    assert_eq!(
        refused(|report| report.partitions[1].unit = RawUnit::Undeclared(255)),
        member("PartitionSync.unit")
    );
    assert_eq!(
        refused(|report| report.partitions[0].outcome = RawOutcome::Undeclared(255)),
        member("PartitionSync.outcome")
    );
    assert_eq!(
        refused(|report| {
            report.partitions[1].outcome = RawOutcome::Cancelled(RawWait::Undeclared(255));
        }),
        member("PartitionCancelled.waiting_for")
    );
    let value = |field| WireDecodeError::UnknownEnumValue { field, value: 255 };
    let unknown_state = vec![wire::OwnershipStateComponent(255)];
    assert_eq!(
        refused(|report| report.unsaved[0].states = unknown_state.clone()),
        value("UnsavedStates.states")
    );
    assert_eq!(
        refused(|report| {
            report.partitions[1].outcome = RawOutcome::Cancelled(RawWait::Save(unknown_state));
        }),
        value("SyncWaitSave.states")
    );
    assert_eq!(
        refused(|report| {
            report.partitions[0].outcome = RawOutcome::Failed(Some(wire::SyncFailure(255)));
        }),
        value("PartitionFailed.reason")
    );
    assert_eq!(
        refused(|report| report.partitions[0].outcome = RawOutcome::Failed(None)),
        WireDecodeError::MissingField {
            field: "PartitionFailed.reason"
        }
    );
    assert_eq!(
        refused(|report| report.partitions[0].entity.kind = wire::ModelKind(255)),
        value("NodeRef.kind")
    );
}

/// Names a table can hold where a server or a domain is named, some of them ones nothing can have.
/// A name is read without regard to its case wherever the protocol carries one, so none of these
/// has an upper-case letter for the decoder to change.
const LISTED_NAMES: [&str; 5] = ["", "node 1", "node-1", "node-2", "\u{e9}"];

/// The most parts of a report one case alters.
const MAX_ALTERATIONS: usize = 3;

/// The bytes that choose the alterations. The report itself is generated from the rest.
const ALTERATION_BYTES: usize = 64;

impl RawReport {
    /// Changes one part of the report to something its table can hold, which the report itself
    /// often cannot.
    fn alter(&mut self, entropy: &mut Entropy<'_>) {
        let part = entropy.byte() % 12;
        let partition = entropy.count(2);
        let kept = entropy.count(2);
        match part {
            0 => self.domain = entropy.pick(LISTED_NAMES).to_string(),
            1 => self.level = any_level(entropy),
            2 => self.ending = any_ending(entropy),
            3 => self.partitions.reverse(),
            4 => {
                if let Some(repeated) = self.partitions.get(partition).cloned() {
                    self.partitions.push(repeated);
                }
            }
            5 => self.unsaved.reverse(),
            6 => {
                if let Some(repeated) = self.unsaved.get(kept).cloned() {
                    self.unsaved.push(repeated);
                }
            }
            7 => {
                if let Some(kept) = self.unsaved.get_mut(kept) {
                    kept.states = any_states(entropy);
                }
            }
            8 => {
                if let Some(kept) = self.unsaved.get_mut(kept) {
                    kept.entity.kind = wire::ModelKind(entropy.byte());
                }
            }
            9 => {
                if let Some(partition) = self.partitions.get_mut(partition) {
                    partition.unit = any_unit(entropy);
                }
            }
            10 => {
                if let Some(partition) = self.partitions.get_mut(partition) {
                    let owner = entropy.pick(LISTED_NAMES).to_string();
                    partition.owner = if entropy.flag() { Some(owner) } else { None };
                }
            }
            _ => {
                if let Some(partition) = self.partitions.get_mut(partition) {
                    partition.outcome = any_outcome(entropy);
                }
            }
        }
    }
}

/// A discriminant past every member any union of the report declares.
fn undeclared_member(entropy: &mut Entropy<'_>) -> u8 {
    entropy
        .byte()
        .max(wire::SyncWait::ENUM_MAX.saturating_add(1))
}

fn any_level(entropy: &mut Entropy<'_>) -> RawLevel {
    let undeclared = undeclared_member(entropy);
    let replicas = entropy.pick([
        RawReplicas::Counted(0),
        RawReplicas::Counted(u32::MAX),
        RawReplicas::All,
        RawReplicas::Undeclared(undeclared),
    ]);
    entropy.pick([
        RawLevel::DurableToOwner,
        RawLevel::DurableToReplicas(replicas.clone()),
        RawLevel::InMemoryToReplicas(replicas),
        RawLevel::Undeclared(undeclared),
    ])
}

fn any_ending(entropy: &mut Entropy<'_>) -> RawEnding {
    let undeclared = undeclared_member(entropy);
    let after_nanos = entropy.any_u64();
    entropy.pick([
        RawEnding::Reached,
        RawEnding::Failed,
        RawEnding::Cancelled(RawCancellation::Limit(after_nanos)),
        RawEnding::Cancelled(RawCancellation::Undeclared(undeclared)),
        RawEnding::Undeclared(undeclared),
    ])
}

fn any_unit(entropy: &mut Entropy<'_>) -> RawUnit {
    let undeclared = undeclared_member(entropy);
    let instance = entropy.any_u64();
    entropy.pick([
        RawUnit::Single,
        RawUnit::Partition(u32::MAX),
        RawUnit::Instance(instance),
        RawUnit::Undeclared(undeclared),
    ])
}

/// Up to three states in any order, repeated ones and an undeclared one included.
fn any_states(entropy: &mut Entropy<'_>) -> Vec<wire::OwnershipStateComponent> {
    let declared = wire::OwnershipStateComponent::ENUM_VALUES;
    let mut states = Vec::new();
    for _ in 0..entropy.count(3) {
        let state = match declared.get(entropy.count(declared.len())) {
            Some(state) => *state,
            None => wire::OwnershipStateComponent(u8::MAX),
        };
        states.push(state);
    }
    states
}

/// How a partition ended, with a wait, a reason or lists that may not be valid.
fn any_outcome(entropy: &mut Entropy<'_>) -> RawOutcome {
    let undeclared = undeclared_member(entropy);
    let states = any_states(entropy);
    let mut nodes = Vec::new();
    for _ in 0..entropy.count(3) {
        nodes.push(entropy.pick(LISTED_NAMES).to_string());
    }
    let waiting_for = entropy.pick([
        RawWait::NoOwner,
        RawWait::Owner,
        RawWait::Save(states.clone()),
        RawWait::Capacity(states),
        RawWait::Servers(u32::MAX),
        RawWait::Replicas(nodes),
        RawWait::Undeclared(undeclared),
    ]);
    let reason = entropy.pick([
        None,
        Some(wire::SyncFailure::OwnerLost),
        Some(wire::SyncFailure::SaveFailed),
        Some(wire::SyncFailure(undeclared)),
    ]);
    entropy.pick([
        RawOutcome::Reached,
        RawOutcome::Cancelled(waiting_for),
        RawOutcome::Failed(reason),
        RawOutcome::Undeclared(undeclared),
    ])
}

/// Decodes a generated report after some of its parts were altered. Whatever is accepted reads back
/// as exactly the tables that were written, so nothing unordered, repeated, empty or undeclared was
/// repaired or dropped, and a report nothing was altered in is always accepted.
fn check_altered(input: &[u8; 1024]) {
    let (alterations, report) = input.split_at(ALTERATION_BYTES);
    let report = Arbitrary::new(report, Domain::Vocabulary).sync_report();
    let mut written = RawReport::from(&report);
    let mut alterations = Entropy::new(alterations);
    let altered = alterations.count(MAX_ALTERATIONS);
    for _ in 0..altered {
        written.alter(&mut alterations);
    }
    match written.decode() {
        Ok(decoded) => assert_eq!(RawReport::from(&decoded), written),
        Err(error) => assert_ne!(altered, 0, "a generated report was refused: {error:?}"),
    }
}

#[test]
fn bolero_an_altered_sync_report_is_refused_or_read_exactly_as_written() {
    bolero::check!()
        .with_type::<[u8; 1024]>()
        .for_each(check_altered);
}
