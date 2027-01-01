//! Whole-value properties, fixtures and refusals of the state change report.
//!
//! Layer: test harness.
//! - **Owns.** Round trips comparing every bit of the report, and the current decoder refusals.
//! - **Depends on.** Production codecs, current tables and bounded report generation.
//! - **Must not know.** How a change runs, or the text an answer renders its report as.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "verifies the state change report boundary")
)]

use flatbuffers::FlatBufferBuilder;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain};
use nervix_models::{ModelKind, ModelName, NodeRef, ProcessorStateSection, StateTable, Unit};

use super::*;
use crate::{
    CommandDisposition, Reply, ReplyBody, ReplyDelivery, ServerFrame, ServerMessage, SessionLimits,
    VerifiedFrame,
    tests::{
        fixtures::{name, request, round_trip_reply},
        samples::command_outcome,
    },
};

/// An update of a relay's records that finished in partition 0, ended early in the next ones, one
/// for each cause, and failed in the last ones, one for each reason. A partition that failed names a
/// branch, except the one whose node refused the change.
pub(crate) fn state_change_example() -> StateChangeReport {
    let counts = StateChangeCounts {
        branches_examined: u64::MAX,
        branches_changed: 3,
        rows_changed: 7,
        rows_in_flight: 1,
    };
    let mut outcomes = vec![PartitionChangeOutcome::Applied];
    for &cause in ALL_STATE_CHANGE_CANCELLATIONS {
        outcomes.push(PartitionChangeOutcome::Cancelled(cause));
    }
    for &failure in ALL_STATE_CHANGE_FAILURES {
        outcomes.push(PartitionChangeOutcome::Failed(failure));
    }
    let mut partitions = Vec::new();
    for (number, outcome) in (0_u32..).zip(outcomes) {
        partitions.push(PartitionStateChange {
            unit: Unit::partition(number),
            counts,
            outcome,
        });
    }
    let mut failed_branches = FailedBranchChanges::default();
    for (number, partition) in (0_u8..).zip(&partitions) {
        match partition.outcome {
            PartitionChangeOutcome::Applied
            | PartitionChangeOutcome::Cancelled(_)
            | PartitionChangeOutcome::Failed(StateChangeFailure::Refused) => {}
            PartitionChangeOutcome::Failed(failure) => failed_branches.add(FailedBranchChange {
                unit: partition.unit,
                branch: Some(BranchKeyFingerprint::new([number; 32])),
                failure,
            }),
        }
    }
    StateChangeReport {
        target: NodeRef::new(ModelKind::Relay, name::<ModelName>("profiles")),
        table: nervix_models::ChangedStateTable::Builtin(StateTable::Record),
        operation: StateChangeOperation::Update,
        partitions,
        failed_branches,
    }
}

/// A deletion from a deduplicator's keys that reached every branch of both partitions.
pub(crate) fn applied_example() -> StateChangeReport {
    let applied = |number: u32, counts: StateChangeCounts| PartitionStateChange {
        unit: Unit::partition(number),
        counts,
        outcome: PartitionChangeOutcome::Applied,
    };
    StateChangeReport {
        target: NodeRef::new(ModelKind::Deduplicator, name::<ModelName>("dedup_txns")),
        table: nervix_models::ChangedStateTable::Builtin(StateTable::Section(
            ProcessorStateSection::Keys,
        )),
        operation: StateChangeOperation::Delete,
        partitions: vec![
            applied(
                0,
                StateChangeCounts {
                    branches_examined: 3,
                    branches_changed: 2,
                    rows_changed: 5,
                    rows_in_flight: 0,
                },
            ),
            applied(
                1,
                StateChangeCounts {
                    branches_examined: 2,
                    branches_changed: 0,
                    rows_changed: 0,
                    rows_in_flight: 0,
                },
            ),
        ],
        failed_branches: FailedBranchChanges::default(),
    }
}

/// A deletion from a deduplicator's keys that went wrong on more branches than a report names.
pub(crate) fn full_list_example() -> StateChangeReport {
    let unit = Unit::partition(2);
    let shown = (0..100_u8)
        .map(|number| FailedBranchChange {
            unit,
            branch: Some(BranchKeyFingerprint::new([number; 32])),
            failure: StateChangeFailure::ConditionFailed,
        })
        .collect::<Vec<_>>();
    StateChangeReport {
        partitions: vec![PartitionStateChange {
            unit,
            counts: StateChangeCounts {
                branches_examined: 4_000_000_103,
                branches_changed: 0,
                rows_changed: 0,
                rows_in_flight: 0,
            },
            outcome: PartitionChangeOutcome::Failed(StateChangeFailure::ConditionFailed),
        }],
        failed_branches: FailedBranchChanges::listed(shown, 4_000_000_003)
            .assured("a hundred branches in order fill the list"),
        ..applied_example()
    }
}

/// A deletion of the one record of a relay that runs without branches, which could not be read.
pub(crate) fn unparametrized_example() -> StateChangeReport {
    let mut failed_branches = FailedBranchChanges::default();
    failed_branches.add(FailedBranchChange {
        unit: Unit::SINGLE,
        branch: None,
        failure: StateChangeFailure::RowsTooLarge,
    });
    StateChangeReport {
        target: NodeRef::new(ModelKind::Relay, name::<ModelName>("profiles")),
        table: nervix_models::ChangedStateTable::Builtin(StateTable::Record),
        operation: StateChangeOperation::Delete,
        partitions: vec![PartitionStateChange {
            unit: Unit::SINGLE,
            counts: StateChangeCounts::of_branch(0, 0),
            outcome: PartitionChangeOutcome::Failed(StateChangeFailure::RowsTooLarge),
        }],
        failed_branches,
    }
}

fn round_trip(report: StateChangeReport) {
    let mut outcome = command_outcome(CommandDisposition::Completed {
        already_existed: false,
    });
    outcome.state_change = Some(Box::new(report));
    let reply = Reply {
        request_id: request(1),
        body: ReplyBody::Command(Box::new(outcome)),
    };
    assert_eq!(round_trip_reply(&reply), reply);
}

#[test]
fn a_report_keeps_every_count_outcome_reason_and_branch() {
    round_trip(state_change_example());
    round_trip(applied_example());
    round_trip(unparametrized_example());
    round_trip(full_list_example());
}

/// One unit exactly as its table carries it.
#[derive(Debug, Clone, Copy)]
enum RawUnit {
    Partition(u32),
    Undeclared,
}

/// One partition's outcome exactly as its table carries it.
#[derive(Debug, Clone, Copy)]
enum RawOutcome {
    Applied,
    Cancelled(wire::StateChangeCancellation),
    Failed(wire::StateChangeFailure),
    Undeclared,
}

/// One failed branch exactly as its table carries it.
#[derive(Debug, Clone)]
struct RawFailed {
    unit: RawUnit,
    fingerprint: Option<Vec<u8>>,
    failure: wire::StateChangeFailure,
}

/// A report exactly as its table carries it, which the typed report cannot hold unless its entries
/// are in canonical order and its table is one of its graph node's.
#[derive(Debug, Clone)]
struct RawReport {
    entity: wire::ModelKind,
    table: &'static str,
    operation: wire::StateChangeOperation,
    partitions: Vec<(RawUnit, RawOutcome)>,
    failed: Vec<RawFailed>,
    not_shown: u64,
}

fn valid() -> RawReport {
    RawReport {
        entity: wire::ModelKind::Deduplicator,
        table: "keys",
        operation: wire::StateChangeOperation::Delete,
        partitions: vec![
            (RawUnit::Partition(0), RawOutcome::Applied),
            (
                RawUnit::Partition(1),
                RawOutcome::Cancelled(wire::StateChangeCancellation::LimitPassed),
            ),
            (
                RawUnit::Partition(2),
                RawOutcome::Failed(wire::StateChangeFailure::ConditionFailed),
            ),
        ],
        failed: vec![failed_in(1, 9), failed_in(2, 3)],
        not_shown: 0,
    }
}

fn failed_in(partition: u32, fingerprint: u8) -> RawFailed {
    RawFailed {
        unit: RawUnit::Partition(partition),
        fingerprint: Some(vec![fingerprint; 32]),
        failure: wire::StateChangeFailure::ConditionFailed,
    }
}

/// A union member as a hand-built table stores it.
struct RawMember<D> {
    discriminant: D,
    value: WIPOffset<flatbuffers::UnionWIPOffset>,
}

fn raw_unit(builder: &mut FlatBufferBuilder<'_>, unit: RawUnit) -> RawMember<wire::PlacementUnit> {
    let (discriminant, partition) = match unit {
        RawUnit::Partition(partition) => (wire::PlacementUnit::PartitionUnit, partition),
        RawUnit::Undeclared => (wire::PlacementUnit(255), 0),
    };
    RawMember {
        discriminant,
        value: wire::PartitionUnit::create(builder, &wire::PartitionUnitArgs { partition })
            .as_union_value(),
    }
}

fn raw_outcome(
    builder: &mut FlatBufferBuilder<'_>,
    outcome: RawOutcome,
) -> RawMember<wire::PartitionChangeOutcome> {
    match outcome {
        RawOutcome::Applied | RawOutcome::Undeclared => RawMember {
            discriminant: match outcome {
                RawOutcome::Undeclared => wire::PartitionChangeOutcome(255),
                _ => wire::PartitionChangeOutcome::PartitionChangeApplied,
            },
            value: wire::PartitionChangeApplied::create(
                builder,
                &wire::PartitionChangeAppliedArgs {},
            )
            .as_union_value(),
        },
        RawOutcome::Cancelled(cause) => RawMember {
            discriminant: wire::PartitionChangeOutcome::PartitionChangeCancelled,
            value: wire::PartitionChangeCancelled::create(
                builder,
                &wire::PartitionChangeCancelledArgs { cause: Some(cause) },
            )
            .as_union_value(),
        },
        RawOutcome::Failed(failure) => RawMember {
            discriminant: wire::PartitionChangeOutcome::PartitionChangeFailed,
            value: wire::PartitionChangeFailed::create(
                builder,
                &wire::PartitionChangeFailedArgs {
                    failure: Some(failure),
                },
            )
            .as_union_value(),
        },
    }
}

fn decode_raw(report: &RawReport) -> Result<StateChangeReport, Report<WireDecodeError>> {
    let mut builder = FlatBufferBuilder::new();
    let name = builder.create_string("dedup");
    let entity = wire::NodeRef::create(
        &mut builder,
        &wire::NodeRefArgs {
            kind: Some(report.entity),
            name: Some(name),
        },
    );
    let table = builder.create_string(report.table);
    let mut partitions = Vec::new();
    for (unit, outcome) in &report.partitions {
        let unit = raw_unit(&mut builder, *unit);
        let outcome = raw_outcome(&mut builder, *outcome);
        partitions.push(wire::PartitionStateChange::create(
            &mut builder,
            &wire::PartitionStateChangeArgs {
                unit_type: unit.discriminant,
                unit: Some(unit.value),
                branches_examined: 2,
                branches_changed: 1,
                rows_changed: 1,
                rows_in_flight: 0,
                outcome_type: outcome.discriminant,
                outcome: Some(outcome.value),
            },
        ));
    }
    let partitions = builder.create_vector(&partitions);
    let mut failed_branches = Vec::new();
    for failed in &report.failed {
        let unit = raw_unit(&mut builder, failed.unit);
        let branch = match &failed.fingerprint {
            Some(bytes) => {
                let bytes = builder.create_vector(bytes);
                let fingerprint = wire::Fingerprint::create(
                    &mut builder,
                    &wire::FingerprintArgs { bytes: Some(bytes) },
                );
                Some(fingerprint)
            }
            None => None,
        };
        failed_branches.push(wire::FailedBranchChange::create(
            &mut builder,
            &wire::FailedBranchChangeArgs {
                unit_type: unit.discriminant,
                unit: Some(unit.value),
                branch,
                failure: Some(failed.failure),
            },
        ));
    }
    let failed_branches = builder.create_vector(&failed_branches);
    let root = wire::StateChangeReport::create(
        &mut builder,
        &wire::StateChangeReportArgs {
            entity: Some(entity),
            state_table: Some(table),
            operation: Some(report.operation),
            partitions: Some(partitions),
            failed_branches: Some(failed_branches),
            failed_branches_not_shown: report.not_shown,
        },
    );
    builder.finish(root, None);
    let table = flatbuffers::root::<wire::StateChangeReport<'_>>(builder.finished_data())
        .assured("the hand-built table is structurally valid");
    decode_state_change(Decoder::new(&SessionLimits::DEFAULT), table)
}

#[test]
fn a_report_with_an_invalid_entry_is_refused() {
    let decoded = decode_raw(&valid()).assured("the raw report is canonical");
    assert_eq!(decoded.partitions.len(), 3);
    assert_eq!(decoded.failed_branches.shown().len(), 2);

    let with = |change: fn(&mut RawReport)| {
        let mut report = valid();
        change(&mut report);
        report
    };
    let refused = [
        // A table another kind of graph node has, and one no kind has.
        with(|report| report.table = "record"),
        with(|report| report.table = "elsewhere"),
        with(|report| report.entity = wire::ModelKind::Junction),
        // Members the schema does not declare.
        with(|report| report.operation = wire::StateChangeOperation(255)),
        with(|report| report.partitions[0].0 = RawUnit::Undeclared),
        with(|report| report.partitions[0].1 = RawOutcome::Undeclared),
        with(|report| {
            report.partitions[1].1 = RawOutcome::Cancelled(wire::StateChangeCancellation(255));
        }),
        with(|report| {
            report.partitions[2].1 = RawOutcome::Failed(wire::StateChangeFailure(255));
        }),
        with(|report| report.failed[0].unit = RawUnit::Undeclared),
        with(|report| report.failed[0].failure = wire::StateChangeFailure(255)),
        // Partitions out of order, and one named twice.
        with(|report| report.partitions.swap(0, 1)),
        with(|report| report.partitions[1].0 = RawUnit::Partition(0)),
        // Failed branches out of order, one named twice, a fingerprint of another length, and a
        // count of more branches beside a list that is not full.
        with(|report| report.failed.swap(0, 1)),
        with(|report| report.failed[1] = report.failed[0].clone()),
        with(|report| report.failed[0].fingerprint = Some(vec![9; 31])),
        with(|report| report.not_shown = 1),
    ];
    for report in refused {
        assert!(
            decode_raw(&report).is_err(),
            "an invalid report was accepted: {report:?}"
        );
    }
}

/// A reply frame with every outcome, cause and reason, damaged at any of its bytes, and arbitrary
/// bytes are refused with a typed error or decode. A report that decodes is one the encoder writes:
/// it reads back as itself.
#[test]
fn bolero_damaged_state_change_frames_are_refused_or_keep_a_canonical_report() {
    let mut outcome = command_outcome(CommandDisposition::Failed);
    outcome.state_change = Some(Box::new(state_change_example()));
    let reply = Reply {
        request_id: request(1),
        body: ReplyBody::Command(Box::new(outcome)),
    };
    let limits = SessionLimits::DEFAULT;
    let ReplyDelivery::Frame(frame) = reply
        .encode(&limits)
        .assured("the example fits the default limits")
    else {
        panic!("the example is delivered in one frame");
    };
    let valid = frame.into_bytes();
    bolero::check!()
        .with_iterations(256)
        .with_max_len(1024)
        .for_each(|bytes: &[u8]| {
            let Some((&selector, damage)) = bytes.split_first() else {
                return;
            };
            let frame = if selector & 1 == 0 {
                let mut damaged = valid.to_vec();
                let (changes, _rest) = damage.as_chunks::<3>();
                for [low, high, change] in changes {
                    let position = usize::from(u16::from_le_bytes([*low, *high]));
                    let position = position % damaged.len();
                    damaged[position] ^= change;
                }
                bytes::Bytes::from(damaged)
            } else {
                bytes::Bytes::copy_from_slice(damage)
            };
            let Ok(verified) = VerifiedFrame::<ServerFrame>::verify(frame, &limits) else {
                return;
            };
            let Ok(ServerMessage::Reply(reply)) = ServerMessage::decode(&verified) else {
                return;
            };
            let ReplyBody::Command(outcome) = reply.body else {
                return;
            };
            if let Some(report) = outcome.state_change {
                round_trip(*report);
            }
        });
}

#[test]
fn bolero_state_change_reports_keep_every_partition_count_and_failed_branch() {
    bolero::check!().with_type::<[u8; 512]>().for_each(|input| {
        round_trip(Arbitrary::new(input, Domain::Vocabulary).state_change_report());
    });
}
