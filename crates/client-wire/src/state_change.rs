//! The typed report of a statement that changed the rows of a state table.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The FlatBuffers boundary of the report, the orders its collections are declared in,
//!   and the refusal of a table the named graph node does not have.
//! - **Depends on.** The vocabulary's report and state declaration, and the session codec bounds.
//! - **Must not know.** How a change runs or is collected, or the text an answer renders it as.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the state change report wire encoding")
)]

use error_stack::Report;
use flatbuffers::WIPOffset;
use nervix_models::{
    BranchKeyFingerprint, ChangedStateTable, FailedBranchChange, FailedBranchChanges, FieldName,
    ModelKind, PartitionChangeOutcome, PartitionStateChange, ProcessorStateSection,
    StateChangeCancellation, StateChangeCounts, StateChangeFailure, StateChangeOperation,
    StateChangeReport,
};

use crate::{
    codec::{Decoder, EncodedUnion, Encoder, WireDecodeError, WireEncodeError, wire_enum},
    common::{decode_node_ref, encode_node_ref},
    execution_unit::{decode_placement_unit, encode_placement_unit},
    wire,
};

wire_enum!(ALL_STATE_CHANGE_OPERATIONS: StateChangeOperation => wire::StateChangeOperation {
    Delete,
    Update,
});

wire_enum!(ALL_STATE_CHANGE_CANCELLATIONS:
    StateChangeCancellation => wire::StateChangeCancellation {
        Requested,
        LimitPassed,
        TargetChanged,
    }
);

wire_enum!(ALL_STATE_CHANGE_FAILURES: StateChangeFailure => wire::StateChangeFailure {
    ConditionFailed,
    RowsTooLarge,
    Interrupted,
    Refused,
    AssignmentFailed,
    GuestRefused,
    GuestTrapped,
    GuestLimitExceeded,
    GuestInvalidReply,
    GuestFailed,
});

/// Encodes what a statement changed in a state table.
pub(crate) fn encode_state_change<'fbb>(
    encoder: &mut Encoder<'fbb>,
    report: &StateChangeReport,
) -> Result<WIPOffset<wire::StateChangeReport<'fbb>>, Report<WireEncodeError>> {
    let entity = encode_node_ref(encoder, &report.target)?;
    let state_table = encoder.text("StateChangeReport.state_table", report.table.name())?;
    let partitions = encoder.table_vector(
        "StateChangeReport.partitions",
        &report.partitions,
        encode_partition,
    )?;
    let failed_branches = encoder.table_vector(
        "StateChangeReport.failed_branches",
        report.failed_branches.shown(),
        encode_failed_branch,
    )?;
    Ok(wire::StateChangeReport::create(
        encoder.fbb(),
        &wire::StateChangeReportArgs {
            entity: Some(entity),
            state_table: Some(state_table),
            operation: Some(report.operation.into()),
            partitions: Some(partitions),
            failed_branches: Some(failed_branches),
            failed_branches_not_shown: report.failed_branches.not_shown(),
        },
    ))
}

fn encode_partition<'fbb>(
    partition: &PartitionStateChange,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::PartitionStateChange<'fbb>>, Report<WireEncodeError>> {
    let unit = encode_placement_unit(encoder, partition.unit);
    let outcome = encode_outcome(encoder, partition.outcome);
    let StateChangeCounts {
        branches_examined,
        branches_changed,
        rows_changed,
        rows_in_flight,
    } = partition.counts;
    Ok(wire::PartitionStateChange::create(
        encoder.fbb(),
        &wire::PartitionStateChangeArgs {
            unit_type: unit.discriminant,
            unit: Some(unit.value),
            branches_examined,
            branches_changed,
            rows_changed,
            rows_in_flight,
            outcome_type: outcome.discriminant,
            outcome: Some(outcome.value),
        },
    ))
}

fn encode_outcome(
    encoder: &mut Encoder<'_>,
    outcome: PartitionChangeOutcome,
) -> EncodedUnion<wire::PartitionChangeOutcome> {
    match outcome {
        PartitionChangeOutcome::Applied => EncodedUnion::new(
            wire::PartitionChangeOutcome::PartitionChangeApplied,
            wire::PartitionChangeApplied::create(
                encoder.fbb(),
                &wire::PartitionChangeAppliedArgs {},
            ),
        ),
        PartitionChangeOutcome::Cancelled(cause) => EncodedUnion::new(
            wire::PartitionChangeOutcome::PartitionChangeCancelled,
            wire::PartitionChangeCancelled::create(
                encoder.fbb(),
                &wire::PartitionChangeCancelledArgs {
                    cause: Some(cause.into()),
                },
            ),
        ),
        PartitionChangeOutcome::Failed(failure) => EncodedUnion::new(
            wire::PartitionChangeOutcome::PartitionChangeFailed,
            wire::PartitionChangeFailed::create(
                encoder.fbb(),
                &wire::PartitionChangeFailedArgs {
                    failure: Some(failure.into()),
                },
            ),
        ),
    }
}

fn encode_failed_branch<'fbb>(
    failed: &FailedBranchChange,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::FailedBranchChange<'fbb>>, Report<WireEncodeError>> {
    let unit = encode_placement_unit(encoder, failed.unit);
    let branch = match &failed.branch {
        Some(branch) => {
            Some(encoder.fingerprint("FailedBranchChange.branch", branch.fingerprint())?)
        }
        None => None,
    };
    Ok(wire::FailedBranchChange::create(
        encoder.fbb(),
        &wire::FailedBranchChangeArgs {
            unit_type: unit.discriminant,
            unit: Some(unit.value),
            branch,
            failure: Some(failed.failure.into()),
        },
    ))
}

/// Decodes what a statement changed in a state table.
pub(crate) fn decode_state_change(
    decoder: Decoder<'_>,
    report: wire::StateChangeReport<'_>,
) -> Result<StateChangeReport, Report<WireDecodeError>> {
    let target = decode_node_ref(decoder, report.entity())?;
    let table = decoder.check_text("StateChangeReport.state_table", report.state_table())?;
    let table = if target.kind == ModelKind::WasmProcessor {
        let Ok(name) = FieldName::parse(table) else {
            return Err(Report::new(WireDecodeError::InvalidValue {
                field: "StateChangeReport.state_table",
                kind: "state table of the graph node's kind",
            }));
        };
        if name
            .as_str()
            .eq_ignore_ascii_case(ProcessorStateSection::Header.name())
        {
            return Err(Report::new(WireDecodeError::InvalidValue {
                field: "StateChangeReport.state_table",
                kind: "changeable guest state table of a WASM processor",
            }));
        }
        ChangedStateTable::Guest(name)
    } else {
        let Some(table) = target.kind.state_table(table) else {
            return Err(Report::new(WireDecodeError::InvalidValue {
                field: "StateChangeReport.state_table",
                kind: "state table of the graph node's kind",
            }));
        };
        ChangedStateTable::Builtin(table)
    };
    let partitions = decoder.table_vector(
        "StateChangeReport.partitions",
        report.partitions(),
        |partition| decode_partition(decoder, partition),
    )?;
    if partitions
        .windows(2)
        .any(|pair| pair[0].unit >= pair[1].unit)
    {
        return Err(Report::new(WireDecodeError::NonCanonicalSet {
            field: "StateChangeReport.partitions",
        }));
    }
    let failed = decoder.table_vector(
        "StateChangeReport.failed_branches",
        report.failed_branches(),
        |failed| decode_failed_branch(decoder, failed),
    )?;
    let Some(failed_branches) =
        FailedBranchChanges::listed(failed, report.failed_branches_not_shown())
    else {
        return Err(Report::new(WireDecodeError::NonCanonicalSet {
            field: "StateChangeReport.failed_branches",
        }));
    };
    Ok(StateChangeReport {
        target,
        table,
        operation: decoder
            .required_enumeration("StateChangeReport.operation", report.operation())?,
        partitions,
        failed_branches,
    })
}

fn decode_partition(
    decoder: Decoder<'_>,
    partition: wire::PartitionStateChange<'_>,
) -> Result<PartitionStateChange, Report<WireDecodeError>> {
    let unit = decode_placement_unit(
        decoder,
        partition.unit_type(),
        partition.unit_as_partition_unit(),
        partition.unit_as_instance_unit(),
        "PartitionStateChange.unit",
    )?;
    Ok(PartitionStateChange {
        unit,
        counts: StateChangeCounts {
            branches_examined: partition.branches_examined(),
            branches_changed: partition.branches_changed(),
            rows_changed: partition.rows_changed(),
            rows_in_flight: partition.rows_in_flight(),
        },
        outcome: decode_outcome(decoder, partition)?,
    })
}

fn decode_outcome(
    decoder: Decoder<'_>,
    partition: wire::PartitionStateChange<'_>,
) -> Result<PartitionChangeOutcome, Report<WireDecodeError>> {
    if let Some(cancelled) = partition.outcome_as_partition_change_cancelled() {
        let cause =
            decoder.required_enumeration("PartitionChangeCancelled.cause", cancelled.cause())?;
        return Ok(PartitionChangeOutcome::Cancelled(cause));
    }
    if let Some(failed) = partition.outcome_as_partition_change_failed() {
        let failure =
            decoder.required_enumeration("PartitionChangeFailed.failure", failed.failure())?;
        return Ok(PartitionChangeOutcome::Failed(failure));
    }
    match partition.outcome_type() {
        wire::PartitionChangeOutcome::PartitionChangeApplied => Ok(PartitionChangeOutcome::Applied),
        undeclared => Err(decoder.unknown_union("PartitionStateChange.outcome", undeclared.0)),
    }
}

fn decode_failed_branch(
    decoder: Decoder<'_>,
    failed: wire::FailedBranchChange<'_>,
) -> Result<FailedBranchChange, Report<WireDecodeError>> {
    let unit = decode_placement_unit(
        decoder,
        failed.unit_type(),
        failed.unit_as_partition_unit(),
        failed.unit_as_instance_unit(),
        "FailedBranchChange.unit",
    )?;
    let branch = match failed.branch() {
        Some(branch) => Some(BranchKeyFingerprint::new(
            decoder.fingerprint("FailedBranchChange.branch", branch)?,
        )),
        None => None,
    };
    Ok(FailedBranchChange {
        unit,
        branch,
        failure: decoder.required_enumeration("FailedBranchChange.failure", failed.failure())?,
    })
}

#[cfg(test)]
pub(crate) mod tests;
