//! How a `SYNC` ended, as the outcome of its command carries it beside the text.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The FlatBuffers boundary of the sync report, the orders its collections are declared
//!   in, and the refusal of a repeated, unordered or empty entry.
//! - **Depends on.** The vocabulary's report, the unit and entity encodings and the session codec
//!   bounds.
//! - **Must not know.** How a partition is saved or copied, or the text an answer renders the report
//!   as.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the sync report wire encoding")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
    time::Duration,
};

use error_stack::Report;
use flatbuffers::{Vector, WIPOffset};
use nervix_models::{
    NodeRef, NodeUnitRef, OwnershipStateComponent, PartitionSync, PartitionSyncOutcome,
    SyncCancellation, SyncEnding, SyncFailure, SyncLevel, SyncReplicas, SyncReport, SyncTarget,
    SyncWait, SyncedPartition,
};

use super::{decode_node_names, encode_node_names};
use crate::{
    codec::{
        Decoder, EncodedUnion, Encoder, WireDecodeError, WireEncodeError, wire_enum, wire_nanos,
    },
    common::{decode_node_ref, encode_node_ref},
    execution_unit::{decode_placement_unit, encode_placement_unit},
    wire,
};

wire_enum!(ALL_OWNERSHIP_STATE_COMPONENTS: OwnershipStateComponent => wire::OwnershipStateComponent {
    BranchAggregated,
    BranchLifecycle,
    Deduplicator,
    KafkaOffsets,
    MaterializedRelay,
    WasmProcessor,
    WindowProcessor,
    Inferencer,
    ReordererRows,
    CorrelatorRecords,
    RequiredWaitMessages,
    EmitterUncommittedRecords,
    IcebergStagedRows,
    RateLimitAllowances,
});

wire_enum!(ALL_SYNC_FAILURES: SyncFailure => wire::SyncFailure {
    OwnerLost,
    SaveFailed,
});

pub(super) fn encode_sync_report<'fbb>(
    encoder: &mut Encoder<'fbb>,
    report: &SyncReport,
) -> Result<WIPOffset<wire::SyncReport<'fbb>>, Report<WireEncodeError>> {
    let domain = encoder.text("SyncReport.domain", report.domain.as_str())?;
    let level = encode_level(encoder, report.level);
    let ending = encode_ending(encoder, report.ending)?;
    encoder.entries("SyncReport.partitions", report.partitions.len())?;
    let mut partitions = Vec::with_capacity(report.partitions.len());
    for (partition, sync) in &report.partitions {
        partitions.push(encode_partition(encoder, partition, sync)?);
        encoder.within_limit("SyncReport.partitions")?;
    }
    let partitions = encoder.tables("SyncReport.partitions", &partitions)?;
    encoder.entries("SyncReport.unsaved", report.unsaved.len())?;
    let mut unsaved = Vec::with_capacity(report.unsaved.len());
    for (entity, states) in &report.unsaved {
        unsaved.push(encode_unsaved_states(encoder, entity, states)?);
        encoder.within_limit("SyncReport.unsaved")?;
    }
    let unsaved = encoder.tables("SyncReport.unsaved", &unsaved)?;
    Ok(wire::SyncReport::create(
        encoder.fbb(),
        &wire::SyncReportArgs {
            domain: Some(domain),
            level_type: level.discriminant,
            level: Some(level.value),
            ending_type: ending.discriminant,
            ending: Some(ending.value),
            partitions: Some(partitions),
            unsaved: Some(unsaved),
        },
    ))
}

fn encode_level(encoder: &mut Encoder<'_>, level: SyncLevel) -> EncodedUnion<wire::SyncLevel> {
    match level {
        SyncLevel::Durable(SyncTarget::Owner) => EncodedUnion::new(
            wire::SyncLevel::SyncDurableToOwner,
            wire::SyncDurableToOwner::create(encoder.fbb(), &wire::SyncDurableToOwnerArgs {}),
        ),
        SyncLevel::Durable(SyncTarget::Replicas(replicas)) => {
            let replicas = encode_replicas(encoder, replicas);
            let durable = wire::SyncDurableToReplicas::create(
                encoder.fbb(),
                &wire::SyncDurableToReplicasArgs {
                    replicas_type: replicas.discriminant,
                    replicas: Some(replicas.value),
                },
            );
            EncodedUnion::new(wire::SyncLevel::SyncDurableToReplicas, durable)
        }
        SyncLevel::InMemory(replicas) => {
            let replicas = encode_replicas(encoder, replicas);
            let in_memory = wire::SyncInMemoryToReplicas::create(
                encoder.fbb(),
                &wire::SyncInMemoryToReplicasArgs {
                    replicas_type: replicas.discriminant,
                    replicas: Some(replicas.value),
                },
            );
            EncodedUnion::new(wire::SyncLevel::SyncInMemoryToReplicas, in_memory)
        }
    }
}

fn encode_replicas(
    encoder: &mut Encoder<'_>,
    replicas: SyncReplicas,
) -> EncodedUnion<wire::SyncReplicas> {
    match replicas {
        SyncReplicas::Count(count) => EncodedUnion::new(
            wire::SyncReplicas::CountedReplicas,
            wire::CountedReplicas::create(
                encoder.fbb(),
                &wire::CountedReplicasArgs { count: count.get() },
            ),
        ),
        SyncReplicas::All => EncodedUnion::new(
            wire::SyncReplicas::AllReplicas,
            wire::AllReplicas::create(encoder.fbb(), &wire::AllReplicasArgs {}),
        ),
    }
}

fn encode_ending(
    encoder: &mut Encoder<'_>,
    ending: SyncEnding,
) -> Result<EncodedUnion<wire::SyncEnding>, Report<WireEncodeError>> {
    let cancellation = match ending {
        SyncEnding::Reached => {
            let reached = wire::SyncReached::create(encoder.fbb(), &wire::SyncReachedArgs {});
            return Ok(EncodedUnion::new(wire::SyncEnding::SyncReached, reached));
        }
        SyncEnding::Failed => {
            let failed = wire::SyncFailed::create(encoder.fbb(), &wire::SyncFailedArgs {});
            return Ok(EncodedUnion::new(wire::SyncEnding::SyncFailed, failed));
        }
        SyncEnding::Cancelled(cancellation) => cancellation,
    };
    let by = encode_cancellation(encoder, cancellation)?;
    let cancelled = wire::SyncCancelled::create(
        encoder.fbb(),
        &wire::SyncCancelledArgs {
            by_type: by.discriminant,
            by: Some(by.value),
        },
    );
    Ok(EncodedUnion::new(
        wire::SyncEnding::SyncCancelled,
        cancelled,
    ))
}

fn encode_cancellation(
    encoder: &mut Encoder<'_>,
    cancellation: SyncCancellation,
) -> Result<EncodedUnion<wire::SyncCancellation>, Report<WireEncodeError>> {
    let by = match cancellation {
        SyncCancellation::Requested => EncodedUnion::new(
            wire::SyncCancellation::SyncCancelRequested,
            wire::SyncCancelRequested::create(encoder.fbb(), &wire::SyncCancelRequestedArgs {}),
        ),
        SyncCancellation::Limit { after } => {
            let after_nanos = wire_nanos("SyncLimitPassed.after_nanos", after)?;
            EncodedUnion::new(
                wire::SyncCancellation::SyncLimitPassed,
                wire::SyncLimitPassed::create(
                    encoder.fbb(),
                    &wire::SyncLimitPassedArgs { after_nanos },
                ),
            )
        }
        SyncCancellation::DomainStopped => EncodedUnion::new(
            wire::SyncCancellation::SyncDomainStopped,
            wire::SyncDomainStopped::create(encoder.fbb(), &wire::SyncDomainStoppedArgs {}),
        ),
        SyncCancellation::LeadershipLost => EncodedUnion::new(
            wire::SyncCancellation::SyncLeadershipLost,
            wire::SyncLeadershipLost::create(encoder.fbb(), &wire::SyncLeadershipLostArgs {}),
        ),
    };
    Ok(by)
}

fn encode_partition<'fbb>(
    encoder: &mut Encoder<'fbb>,
    partition: &SyncedPartition,
    sync: &PartitionSync,
) -> Result<WIPOffset<wire::PartitionSync<'fbb>>, Report<WireEncodeError>> {
    let entity = encode_node_ref(encoder, &partition.unit.node)?;
    let unit = encode_placement_unit(encoder, partition.unit.unit);
    let owner = match &partition.owner {
        Some(owner) => Some(encoder.text("PartitionSync.owner", owner.as_str())?),
        None => None,
    };
    let outcome = encode_partition_outcome(encoder, &sync.outcome)?;
    Ok(wire::PartitionSync::create(
        encoder.fbb(),
        &wire::PartitionSyncArgs {
            entity: Some(entity),
            unit_type: unit.discriminant,
            unit: Some(unit.value),
            owner,
            confirmed: sync.confirmed,
            asked: sync.asked,
            outcome_type: outcome.discriminant,
            outcome: Some(outcome.value),
        },
    ))
}

fn encode_partition_outcome(
    encoder: &mut Encoder<'_>,
    outcome: &PartitionSyncOutcome,
) -> Result<EncodedUnion<wire::PartitionSyncOutcome>, Report<WireEncodeError>> {
    match outcome {
        PartitionSyncOutcome::Reached => {
            let reached =
                wire::PartitionReached::create(encoder.fbb(), &wire::PartitionReachedArgs {});
            Ok(EncodedUnion::new(
                wire::PartitionSyncOutcome::PartitionReached,
                reached,
            ))
        }
        PartitionSyncOutcome::Cancelled { waiting_for } => {
            let waiting_for = encode_wait(encoder, waiting_for)?;
            let cancelled = wire::PartitionCancelled::create(
                encoder.fbb(),
                &wire::PartitionCancelledArgs {
                    waiting_for_type: waiting_for.discriminant,
                    waiting_for: Some(waiting_for.value),
                },
            );
            Ok(EncodedUnion::new(
                wire::PartitionSyncOutcome::PartitionCancelled,
                cancelled,
            ))
        }
        PartitionSyncOutcome::Failed { reason } => {
            let failed = wire::PartitionFailed::create(
                encoder.fbb(),
                &wire::PartitionFailedArgs {
                    reason: Some((*reason).into()),
                },
            );
            Ok(EncodedUnion::new(
                wire::PartitionSyncOutcome::PartitionFailed,
                failed,
            ))
        }
    }
}

fn encode_wait(
    encoder: &mut Encoder<'_>,
    wait: &SyncWait,
) -> Result<EncodedUnion<wire::SyncWait>, Report<WireEncodeError>> {
    match wait {
        SyncWait::NoOwner => {
            let no_owner =
                wire::SyncWaitNoOwner::create(encoder.fbb(), &wire::SyncWaitNoOwnerArgs {});
            Ok(EncodedUnion::new(wire::SyncWait::SyncWaitNoOwner, no_owner))
        }
        SyncWait::Owner => {
            let owner = wire::SyncWaitOwner::create(encoder.fbb(), &wire::SyncWaitOwnerArgs {});
            Ok(EncodedUnion::new(wire::SyncWait::SyncWaitOwner, owner))
        }
        SyncWait::Save { states } => {
            let states = encode_states(encoder, "SyncWaitSave.states", states)?;
            let save = wire::SyncWaitSave::create(
                encoder.fbb(),
                &wire::SyncWaitSaveArgs {
                    states: Some(states),
                },
            );
            Ok(EncodedUnion::new(wire::SyncWait::SyncWaitSave, save))
        }
        SyncWait::Capacity { states } => {
            let states = encode_states(encoder, "SyncWaitCapacity.states", states)?;
            let capacity = wire::SyncWaitCapacity::create(
                encoder.fbb(),
                &wire::SyncWaitCapacityArgs {
                    states: Some(states),
                },
            );
            Ok(EncodedUnion::new(
                wire::SyncWait::SyncWaitCapacity,
                capacity,
            ))
        }
        SyncWait::Servers { assigned } => {
            let servers = wire::SyncWaitServers::create(
                encoder.fbb(),
                &wire::SyncWaitServersArgs {
                    assigned: *assigned,
                },
            );
            Ok(EncodedUnion::new(wire::SyncWait::SyncWaitServers, servers))
        }
        SyncWait::Replicas { nodes } => {
            let field = "SyncWaitReplicas.nodes";
            if nodes.is_empty() {
                return Err(Report::new(WireEncodeError::EmptyCollection { field }));
            }
            let nodes = encode_node_names(encoder, field, nodes.iter())?;
            let replicas = wire::SyncWaitReplicas::create(
                encoder.fbb(),
                &wire::SyncWaitReplicasArgs { nodes: Some(nodes) },
            );
            Ok(EncodedUnion::new(
                wire::SyncWait::SyncWaitReplicas,
                replicas,
            ))
        }
    }
}

fn encode_unsaved_states<'fbb>(
    encoder: &mut Encoder<'fbb>,
    entity: &NodeRef,
    states: &BTreeSet<OwnershipStateComponent>,
) -> Result<WIPOffset<wire::UnsavedStates<'fbb>>, Report<WireEncodeError>> {
    let entity = encode_node_ref(encoder, entity)?;
    let states = encode_states(encoder, "UnsavedStates.states", states)?;
    Ok(wire::UnsavedStates::create(
        encoder.fbb(),
        &wire::UnsavedStatesArgs {
            entity: Some(entity),
            states: Some(states),
        },
    ))
}

/// Encodes a list of states, which always names at least one.
fn encode_states<'fbb>(
    encoder: &mut Encoder<'fbb>,
    field: &'static str,
    states: &BTreeSet<OwnershipStateComponent>,
) -> Result<WIPOffset<Vector<'fbb, wire::OwnershipStateComponent>>, Report<WireEncodeError>> {
    if states.is_empty() {
        return Err(Report::new(WireEncodeError::EmptyCollection { field }));
    }
    let states: Vec<wire::OwnershipStateComponent> =
        states.iter().map(|state| (*state).into()).collect();
    encoder.scalars(field, &states)
}

pub(super) fn decode_sync_report(
    decoder: Decoder<'_>,
    report: wire::SyncReport<'_>,
) -> Result<SyncReport, Report<WireDecodeError>> {
    let domain = decoder.name("SyncReport.domain", report.domain())?;
    let level = decode_level(decoder, report)?;
    let ending = decode_ending(decoder, report)?;
    let covered = decoder.table_vector("SyncReport.partitions", report.partitions(), |table| {
        decode_partition(decoder, table)
    })?;
    let mut partitions = BTreeMap::new();
    for CoveredPartition { partition, sync } in covered {
        if let Some((latest, _)) = partitions.last_key_value()
            && *latest >= partition
        {
            return Err(Report::new(WireDecodeError::NonCanonicalSet {
                field: "SyncReport.partitions",
            }));
        }
        partitions.insert(partition, sync);
    }
    let kept = decoder.table_vector("SyncReport.unsaved", report.unsaved(), |table| {
        decode_unsaved_states(decoder, table)
    })?;
    let mut unsaved = BTreeMap::new();
    for UnsavedStates { entity, states } in kept {
        if let Some((latest, _)) = unsaved.last_key_value()
            && *latest >= entity
        {
            return Err(Report::new(WireDecodeError::NonCanonicalSet {
                field: "SyncReport.unsaved",
            }));
        }
        unsaved.insert(entity, states);
    }
    Ok(SyncReport {
        domain,
        level,
        ending,
        partitions,
        unsaved,
    })
}

fn decode_level(
    decoder: Decoder<'_>,
    report: wire::SyncReport<'_>,
) -> Result<SyncLevel, Report<WireDecodeError>> {
    if let Some(durable) = report.level_as_sync_durable_to_replicas() {
        let replicas = decode_replicas(
            decoder,
            "SyncDurableToReplicas.replicas",
            durable.replicas_type(),
            durable.replicas_as_counted_replicas(),
        )?;
        return Ok(SyncLevel::Durable(SyncTarget::Replicas(replicas)));
    }
    if let Some(in_memory) = report.level_as_sync_in_memory_to_replicas() {
        let replicas = decode_replicas(
            decoder,
            "SyncInMemoryToReplicas.replicas",
            in_memory.replicas_type(),
            in_memory.replicas_as_counted_replicas(),
        )?;
        return Ok(SyncLevel::InMemory(replicas));
    }
    match report.level_type() {
        wire::SyncLevel::SyncDurableToOwner => Ok(SyncLevel::Durable(SyncTarget::Owner)),
        undeclared => Err(decoder.unknown_union("SyncReport.level", undeclared.0)),
    }
}

/// Decodes the replicas of a level from their union's discriminant and, for a counted number, its
/// table.
fn decode_replicas(
    decoder: Decoder<'_>,
    field: &'static str,
    kind: wire::SyncReplicas,
    counted: Option<wire::CountedReplicas<'_>>,
) -> Result<SyncReplicas, Report<WireDecodeError>> {
    if let Some(counted) = counted {
        let Some(count) = NonZeroU32::new(counted.count()) else {
            return Err(Report::new(WireDecodeError::ZeroValue {
                field: "CountedReplicas.count",
            }));
        };
        return Ok(SyncReplicas::Count(count));
    }
    match kind {
        wire::SyncReplicas::AllReplicas => Ok(SyncReplicas::All),
        undeclared => Err(decoder.unknown_union(field, undeclared.0)),
    }
}

fn decode_ending(
    decoder: Decoder<'_>,
    report: wire::SyncReport<'_>,
) -> Result<SyncEnding, Report<WireDecodeError>> {
    if let Some(cancelled) = report.ending_as_sync_cancelled() {
        let cancellation = decode_cancellation(decoder, cancelled)?;
        return Ok(SyncEnding::Cancelled(cancellation));
    }
    match report.ending_type() {
        wire::SyncEnding::SyncReached => Ok(SyncEnding::Reached),
        wire::SyncEnding::SyncFailed => Ok(SyncEnding::Failed),
        undeclared => Err(decoder.unknown_union("SyncReport.ending", undeclared.0)),
    }
}

fn decode_cancellation(
    decoder: Decoder<'_>,
    cancelled: wire::SyncCancelled<'_>,
) -> Result<SyncCancellation, Report<WireDecodeError>> {
    if let Some(limit) = cancelled.by_as_sync_limit_passed() {
        return Ok(SyncCancellation::Limit {
            after: Duration::from_nanos(limit.after_nanos()),
        });
    }
    match cancelled.by_type() {
        wire::SyncCancellation::SyncCancelRequested => Ok(SyncCancellation::Requested),
        wire::SyncCancellation::SyncDomainStopped => Ok(SyncCancellation::DomainStopped),
        wire::SyncCancellation::SyncLeadershipLost => Ok(SyncCancellation::LeadershipLost),
        undeclared => Err(decoder.unknown_union("SyncCancelled.by", undeclared.0)),
    }
}

/// One partition and how it ended, as their table carries them.
struct CoveredPartition {
    partition: SyncedPartition,
    sync: PartitionSync,
}

fn decode_partition(
    decoder: Decoder<'_>,
    table: wire::PartitionSync<'_>,
) -> Result<CoveredPartition, Report<WireDecodeError>> {
    let entity = decode_node_ref(decoder, table.entity())?;
    let unit = decode_placement_unit(
        decoder,
        table.unit_type(),
        table.unit_as_partition_unit(),
        table.unit_as_instance_unit(),
        "PartitionSync.unit",
    )?;
    let owner = decoder.optional_name("PartitionSync.owner", table.owner())?;
    let outcome = decode_partition_outcome(decoder, table)?;
    Ok(CoveredPartition {
        partition: SyncedPartition {
            unit: NodeUnitRef::new(entity, unit),
            owner,
        },
        sync: PartitionSync {
            confirmed: table.confirmed(),
            asked: table.asked(),
            outcome,
        },
    })
}

fn decode_partition_outcome(
    decoder: Decoder<'_>,
    table: wire::PartitionSync<'_>,
) -> Result<PartitionSyncOutcome, Report<WireDecodeError>> {
    if let Some(cancelled) = table.outcome_as_partition_cancelled() {
        let waiting_for = decode_wait(decoder, cancelled)?;
        return Ok(PartitionSyncOutcome::Cancelled { waiting_for });
    }
    if let Some(failed) = table.outcome_as_partition_failed() {
        let reason = decoder.required_enumeration("PartitionFailed.reason", failed.reason())?;
        return Ok(PartitionSyncOutcome::Failed { reason });
    }
    match table.outcome_type() {
        wire::PartitionSyncOutcome::PartitionReached => Ok(PartitionSyncOutcome::Reached),
        undeclared => Err(decoder.unknown_union("PartitionSync.outcome", undeclared.0)),
    }
}

fn decode_wait(
    decoder: Decoder<'_>,
    cancelled: wire::PartitionCancelled<'_>,
) -> Result<SyncWait, Report<WireDecodeError>> {
    if let Some(save) = cancelled.waiting_for_as_sync_wait_save() {
        let states = decode_states(decoder, "SyncWaitSave.states", save.states())?;
        return Ok(SyncWait::Save { states });
    }
    if let Some(capacity) = cancelled.waiting_for_as_sync_wait_capacity() {
        let states = decode_states(decoder, "SyncWaitCapacity.states", capacity.states())?;
        return Ok(SyncWait::Capacity { states });
    }
    if let Some(servers) = cancelled.waiting_for_as_sync_wait_servers() {
        return Ok(SyncWait::Servers {
            assigned: servers.assigned(),
        });
    }
    if let Some(replicas) = cancelled.waiting_for_as_sync_wait_replicas() {
        let field = "SyncWaitReplicas.nodes";
        let nodes = decode_node_names(decoder, field, replicas.nodes())?;
        if nodes.is_empty() {
            return Err(Report::new(WireDecodeError::EmptyCollection { field }));
        }
        return Ok(SyncWait::Replicas { nodes });
    }
    match cancelled.waiting_for_type() {
        wire::SyncWait::SyncWaitNoOwner => Ok(SyncWait::NoOwner),
        wire::SyncWait::SyncWaitOwner => Ok(SyncWait::Owner),
        undeclared => Err(decoder.unknown_union("PartitionCancelled.waiting_for", undeclared.0)),
    }
}

/// The states of one graph node that have no saved form, as their table carries them.
struct UnsavedStates {
    entity: NodeRef,
    states: BTreeSet<OwnershipStateComponent>,
}

fn decode_unsaved_states(
    decoder: Decoder<'_>,
    table: wire::UnsavedStates<'_>,
) -> Result<UnsavedStates, Report<WireDecodeError>> {
    Ok(UnsavedStates {
        entity: decode_node_ref(decoder, table.entity())?,
        states: decode_states(decoder, "UnsavedStates.states", table.states())?,
    })
}

/// Decodes a list of states, which names at least one and is in strictly ascending order.
fn decode_states(
    decoder: Decoder<'_>,
    field: &'static str,
    listed: Vector<'_, wire::OwnershipStateComponent>,
) -> Result<BTreeSet<OwnershipStateComponent>, Report<WireDecodeError>> {
    decoder.entries(field, listed.len())?;
    if listed.is_empty() {
        return Err(Report::new(WireDecodeError::EmptyCollection { field }));
    }
    let mut states = BTreeSet::new();
    for state in listed {
        let state = decoder.enumeration(field, state)?;
        if let Some(latest) = states.last()
            && *latest >= state
        {
            return Err(Report::new(WireDecodeError::NonCanonicalSet { field }));
        }
        states.insert(state);
    }
    Ok(states)
}

#[cfg(test)]
pub(crate) mod tests;
