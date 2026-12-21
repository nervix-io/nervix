//! The session records of a parametrizer's repartition progress.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The wire encoding of one owner's unit reports and the final movement totals.
//! - **Depends on.** Shared count, placement, refusal and session vocabulary.
//! - **Must not know.** When units move, how owners are queried or when a session cancels a read.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the declared wire boundary")
)]

use error_stack::Report;
use flatbuffers::WIPOffset;
use meticulous::OptionExt as _;
use nervix_models::{
    ClusterNodeName, NodeUnitRef, PartitionTransitionTotals, StateInspectionRejection,
    UnitPartitionCounts,
};

use super::{DescribeRecord, decode_lines, encode_lines};
use crate::{
    codec::{Decoder, EncodedUnion, Encoder, WireDecodeError, WireEncodeError},
    common::{decode_node_ref, encode_node_ref},
    execution_unit::{decode_placement_unit, encode_placement_unit},
    wire,
};

/// One unit's part of a repartition, identified across every entity using the parametrizer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParametrizerUnitReport {
    pub unit: NodeUnitRef,
    pub result: Result<UnitPartitionCounts, StateInspectionRejection>,
}

impl ParametrizerUnitReport {
    fn encode<'fbb>(
        &self,
        encoder: &mut Encoder<'fbb>,
    ) -> Result<WIPOffset<wire::DescribeParametrizerUnit<'fbb>>, Report<WireEncodeError>> {
        use wire::ParametrizerUnitResult as ResultKind;

        let node = encode_node_ref(encoder, &self.unit.node)?;
        let unit = encode_placement_unit(encoder, self.unit.unit);
        let result = match self.result {
            Ok(counts) => EncodedUnion::new(
                ResultKind::ParametrizerUnitCounts,
                wire::ParametrizerUnitCounts::create(
                    encoder.fbb(),
                    &wire::ParametrizerUnitCountsArgs {
                        held: counts.held,
                        claiming: counts.claiming,
                        waiting: counts.waiting,
                        claimed: counts.claimed,
                    },
                ),
            ),
            Err(reason) => EncodedUnion::new(
                ResultKind::StateInspectionRefused,
                encode_refusal(encoder, reason),
            ),
        };
        Ok(wire::DescribeParametrizerUnit::create(
            encoder.fbb(),
            &wire::DescribeParametrizerUnitArgs {
                node: Some(node),
                unit_type: unit.discriminant,
                unit: Some(unit.value),
                result_type: result.discriminant,
                result: Some(result.value),
            },
        ))
    }

    fn decode(
        decoder: Decoder<'_>,
        report: wire::DescribeParametrizerUnit<'_>,
    ) -> Result<Self, Report<WireDecodeError>> {
        use wire::ParametrizerUnitResult as ResultKind;

        let node = decode_node_ref(decoder, report.node())?;
        let unit = decode_placement_unit(
            decoder,
            report.unit_type(),
            report.unit_as_partition_unit(),
            report.unit_as_instance_unit(),
            "DescribeParametrizerUnit.unit",
        )?;
        let result = match report.result_type() {
            ResultKind::ParametrizerUnitCounts => {
                let counts = report
                    .result_as_parametrizer_unit_counts()
                    .assured("verified unit counts");
                Ok(UnitPartitionCounts {
                    held: counts.held(),
                    claiming: counts.claiming(),
                    waiting: counts.waiting(),
                    claimed: counts.claimed(),
                })
            }
            ResultKind::StateInspectionRefused => {
                let refused = report
                    .result_as_state_inspection_refused()
                    .assured("verified unit refusal");
                Err(decode_refusal(decoder, refused)?)
            }
            unknown => {
                return Err(decoder.unknown_union("DescribeParametrizerUnit.result", unknown.0));
            }
        };
        Ok(Self {
            unit: NodeUnitRef::new(node, unit),
            result,
        })
    }
}

pub(super) fn encode_owner(
    encoder: &mut Encoder<'_>,
    owner: Option<&ClusterNodeName>,
    units: &[ParametrizerUnitReport],
    lines: &[String],
) -> Result<EncodedUnion<wire::DescribeRecordBody>, Report<WireEncodeError>> {
    let owner = encoder.optional_text(
        "DescribeParametrizerOwner.owner",
        owner.map(ClusterNodeName::as_str),
    )?;
    let units =
        encoder.table_vector("DescribeParametrizerOwner.units", units, |unit, encoder| {
            unit.encode(encoder)
        })?;
    let lines = encode_lines(encoder, "DescribeParametrizerOwner.lines", lines)?;
    Ok(EncodedUnion::new(
        wire::DescribeRecordBody::DescribeParametrizerOwner,
        wire::DescribeParametrizerOwner::create(
            encoder.fbb(),
            &wire::DescribeParametrizerOwnerArgs {
                owner,
                units: Some(units),
                lines: Some(lines),
            },
        ),
    ))
}

pub(super) fn decode_owner(
    decoder: Decoder<'_>,
    owner: wire::DescribeParametrizerOwner<'_>,
) -> Result<DescribeRecord, Report<WireDecodeError>> {
    let units = decoder.table_vector("DescribeParametrizerOwner.units", owner.units(), |unit| {
        ParametrizerUnitReport::decode(decoder, unit)
    })?;
    Ok(DescribeRecord::ParametrizerOwner {
        owner: decoder.optional_name("DescribeParametrizerOwner.owner", owner.owner())?,
        units,
        lines: decode_lines(decoder, "DescribeParametrizerOwner.lines", owner.lines())?,
    })
}

pub(super) fn encode_totals(
    encoder: &mut Encoder<'_>,
    totals: Result<PartitionTransitionTotals, StateInspectionRejection>,
    lines: &[String; 2],
) -> Result<EncodedUnion<wire::DescribeRecordBody>, Report<WireEncodeError>> {
    use wire::ParametrizerTotalsResult as ResultKind;

    let [pending, claimed] = lines;
    let pending_line = encoder.text("DescribeParametrizerTotals.pending_line", pending)?;
    let claimed_line = encoder.text("DescribeParametrizerTotals.claimed_line", claimed)?;
    let result = match totals {
        Ok(totals) => EncodedUnion::new(
            ResultKind::ParametrizerKeyTotals,
            wire::ParametrizerKeyTotals::create(
                encoder.fbb(),
                &wire::ParametrizerKeyTotalsArgs {
                    pending: totals.pending,
                    claimed: totals.claimed,
                },
            ),
        ),
        Err(reason) => EncodedUnion::new(
            ResultKind::StateInspectionRefused,
            encode_refusal(encoder, reason),
        ),
    };
    Ok(EncodedUnion::new(
        wire::DescribeRecordBody::DescribeParametrizerTotals,
        wire::DescribeParametrizerTotals::create(
            encoder.fbb(),
            &wire::DescribeParametrizerTotalsArgs {
                result_type: result.discriminant,
                result: Some(result.value),
                pending_line: Some(pending_line),
                claimed_line: Some(claimed_line),
            },
        ),
    ))
}

pub(super) fn decode_totals(
    decoder: Decoder<'_>,
    report: wire::DescribeParametrizerTotals<'_>,
) -> Result<DescribeRecord, Report<WireDecodeError>> {
    use wire::ParametrizerTotalsResult as ResultKind;

    let result = match report.result_type() {
        ResultKind::ParametrizerKeyTotals => {
            let totals = report
                .result_as_parametrizer_key_totals()
                .assured("verified parametrizer totals");
            Ok(PartitionTransitionTotals {
                pending: totals.pending(),
                claimed: totals.claimed(),
            })
        }
        ResultKind::StateInspectionRefused => {
            let refused = report
                .result_as_state_inspection_refused()
                .assured("verified totals refusal");
            Err(decode_refusal(decoder, refused)?)
        }
        unknown => {
            return Err(decoder.unknown_union("DescribeParametrizerTotals.result", unknown.0));
        }
    };
    Ok(DescribeRecord::ParametrizerTotals {
        result,
        lines: [
            decoder.text(
                "DescribeParametrizerTotals.pending_line",
                report.pending_line(),
            )?,
            decoder.text(
                "DescribeParametrizerTotals.claimed_line",
                report.claimed_line(),
            )?,
        ],
    })
}

fn encode_refusal<'fbb>(
    encoder: &mut Encoder<'fbb>,
    reason: StateInspectionRejection,
) -> WIPOffset<wire::StateInspectionRefused<'fbb>> {
    wire::StateInspectionRefused::create(
        encoder.fbb(),
        &wire::StateInspectionRefusedArgs {
            reason: Some(reason.into()),
            detail: None,
        },
    )
}

fn decode_refusal(
    decoder: Decoder<'_>,
    value: wire::StateInspectionRefused<'_>,
) -> Result<StateInspectionRejection, Report<WireDecodeError>> {
    decoder.required_enumeration("StateInspectionRefused.reason", value.reason())
}
