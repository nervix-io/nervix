//! Independently readable records of a streamed `DESCRIBE`.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The typed wire bodies of a `DESCRIBE`'s streamed parts and their display lines.
//! - **Depends on.** The state inspection vocabulary, the inferencer summary and session bounds.
//! - **Must not know.** State owners, scheduling, how a summary is read or request lifetimes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the declared wire boundary")
)]

use error_stack::Report;
use flatbuffers::{ForwardsUOffset, Vector};
use meticulous::OptionExt as _;
use nervix_models::{
    ClusterNodeName, DomainNodeRef, InferencerReplicaProgress, InferencerStateSummary,
    PartitionTransitionTotals, Unit,
};

use super::{
    StateInspectionCounts, StateInspectionRejection,
    codec::{decode_counts, encode_counts},
};
use crate::{
    codec::{Decoder, EncodedUnion, Encoder, WireDecodeError, WireEncodeError},
    common::{decode_node_ref, encode_node_ref},
    execution_unit::{decode_placement_unit, encode_placement_unit},
    wire,
};

mod parametrizer;
pub use parametrizer::ParametrizerUnitReport;

/// What one unit's owner reported of the state the unit holds, or the typed refusal that takes
/// its place when the owner cannot answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DescribeUnitResult {
    /// The branches, rows or keys and bytes of a processor or materialized relay unit.
    Counts(StateInspectionCounts),
    /// An inferencer unit's published state and persistence progress.
    Inferencer(InferencerStateSummary),
    Refused(StateInspectionRejection),
}

/// A complete, non-terminal part of one `DESCRIBE` reply. The parts arrive in the order they
/// became ready, and the terminal command outcome after the last one carries the complete
/// description, units in unit order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DescribeRecord {
    /// The entity, its statement's zero-based index in the command, how many units will report,
    /// and the lines of its description that need no owner.
    Started {
        entity: DomainNodeRef,
        statement: u64,
        unit_count: u64,
        lines: Vec<String>,
    },
    /// One unit's summary, as soon as its owner answered.
    Unit {
        unit: Unit,
        owner: Option<ClusterNodeName>,
        result: DescribeUnitResult,
        lines: Vec<String>,
    },
    /// The metrics lines the entity's owners reported.
    Metrics { lines: Vec<String> },
    /// Further description lines when the session limits require a separate record.
    Details { lines: Vec<String> },
    /// A node's units, or the next consecutive part of its answer. No owner means unassigned.
    ParametrizerOwner {
        owner: Option<ClusterNodeName>,
        units: Vec<ParametrizerUnitReport>,
        lines: Vec<String>,
    },
    /// The complete totals after all owners answered, with their two display lines.
    ParametrizerTotals {
        result: Result<PartitionTransitionTotals, StateInspectionRejection>,
        lines: [String; 2],
    },
}

impl DescribeRecord {
    /// The lines a reader prints for this part, in order.
    pub fn lines(&self) -> &[String] {
        match self {
            Self::Started { lines, .. }
            | Self::Unit { lines, .. }
            | Self::Metrics { lines }
            | Self::Details { lines }
            | Self::ParametrizerOwner { lines, .. } => lines,
            Self::ParametrizerTotals { lines, .. } => lines,
        }
    }

    pub(crate) fn encode_body(
        &self,
        encoder: &mut Encoder<'_>,
    ) -> Result<EncodedUnion<wire::ReplyBody>, Report<WireEncodeError>> {
        use wire::DescribeRecordBody as Body;
        let body = match self {
            Self::Started {
                entity,
                statement,
                unit_count,
                lines,
            } => {
                let domain =
                    encoder.text("DomainNodeInspectionEntity.domain", entity.domain.as_str())?;
                let node = encode_node_ref(encoder, &entity.node)?;
                let entity = wire::DomainNodeInspectionEntity::create(
                    encoder.fbb(),
                    &wire::DomainNodeInspectionEntityArgs {
                        domain: Some(domain),
                        node: Some(node),
                    },
                );
                let lines = encode_lines(encoder, "DescribeStarted.lines", lines)?;
                EncodedUnion::new(
                    Body::DescribeStarted,
                    wire::DescribeStarted::create(
                        encoder.fbb(),
                        &wire::DescribeStartedArgs {
                            entity: Some(entity),
                            statement: *statement,
                            unit_count: *unit_count,
                            lines: Some(lines),
                        },
                    ),
                )
            }
            Self::Unit {
                unit,
                owner,
                result,
                lines,
            } => {
                let unit = encode_placement_unit(encoder, *unit);
                let owner = match owner {
                    Some(owner) => Some(encoder.text("DescribeUnitRecord.owner", owner.as_str())?),
                    None => None,
                };
                let result = encode_result(encoder, result)?;
                let lines = encode_lines(encoder, "DescribeUnitRecord.lines", lines)?;
                EncodedUnion::new(
                    Body::DescribeUnitRecord,
                    wire::DescribeUnitRecord::create(
                        encoder.fbb(),
                        &wire::DescribeUnitRecordArgs {
                            unit_type: unit.discriminant,
                            unit: Some(unit.value),
                            owner,
                            result_type: result.discriminant,
                            result: Some(result.value),
                            lines: Some(lines),
                        },
                    ),
                )
            }
            Self::Metrics { lines } => {
                let lines = encode_lines(encoder, "DescribeMetricsRecord.lines", lines)?;
                EncodedUnion::new(
                    Body::DescribeMetricsRecord,
                    wire::DescribeMetricsRecord::create(
                        encoder.fbb(),
                        &wire::DescribeMetricsRecordArgs { lines: Some(lines) },
                    ),
                )
            }
            Self::Details { lines } => {
                let lines = encode_lines(encoder, "DescribeDetailsRecord.lines", lines)?;
                EncodedUnion::new(
                    Body::DescribeDetailsRecord,
                    wire::DescribeDetailsRecord::create(
                        encoder.fbb(),
                        &wire::DescribeDetailsRecordArgs { lines: Some(lines) },
                    ),
                )
            }
            Self::ParametrizerOwner {
                owner,
                units,
                lines,
            } => parametrizer::encode_owner(encoder, owner.as_ref(), units, lines)?,
            Self::ParametrizerTotals { result, lines } => {
                parametrizer::encode_totals(encoder, *result, lines)?
            }
        };
        let record = wire::DescribeRecord::create(
            encoder.fbb(),
            &wire::DescribeRecordArgs {
                body_type: body.discriminant,
                body: Some(body.value),
            },
        );
        Ok(EncodedUnion::new(wire::ReplyBody::DescribeRecord, record))
    }

    pub(crate) fn decode(
        decoder: Decoder<'_>,
        record: wire::DescribeRecord<'_>,
    ) -> Result<Self, Report<WireDecodeError>> {
        use wire::DescribeRecordBody as Body;
        let record = match record.body_type() {
            Body::DescribeStarted => {
                let start = record.body_as_describe_started().assured("verified start");
                let entity = start.entity();
                let domain = decoder.name("DomainNodeInspectionEntity.domain", entity.domain())?;
                let node = decode_node_ref(decoder, entity.node())?;
                Self::Started {
                    entity: DomainNodeRef::new(domain, node),
                    statement: start.statement(),
                    unit_count: start.unit_count(),
                    lines: decode_lines(decoder, "DescribeStarted.lines", start.lines())?,
                }
            }
            Body::DescribeUnitRecord => {
                let unit_record = record
                    .body_as_describe_unit_record()
                    .assured("verified unit record");
                let unit = decode_placement_unit(
                    decoder,
                    unit_record.unit_type(),
                    unit_record.unit_as_partition_unit(),
                    unit_record.unit_as_instance_unit(),
                    "DescribeUnitRecord.unit",
                )?;
                Self::Unit {
                    unit,
                    owner: decoder
                        .optional_name("DescribeUnitRecord.owner", unit_record.owner())?,
                    result: decode_result(decoder, unit_record)?,
                    lines: decode_lines(decoder, "DescribeUnitRecord.lines", unit_record.lines())?,
                }
            }
            Body::DescribeMetricsRecord => {
                let metrics = record
                    .body_as_describe_metrics_record()
                    .assured("verified metrics record");
                Self::Metrics {
                    lines: decode_lines(decoder, "DescribeMetricsRecord.lines", metrics.lines())?,
                }
            }
            Body::DescribeDetailsRecord => {
                let details = record
                    .body_as_describe_details_record()
                    .assured("verified description details");
                Self::Details {
                    lines: decode_lines(decoder, "DescribeDetailsRecord.lines", details.lines())?,
                }
            }
            Body::DescribeParametrizerOwner => {
                let owner = record
                    .body_as_describe_parametrizer_owner()
                    .assured("verified parametrizer owner record");
                parametrizer::decode_owner(decoder, owner)?
            }
            Body::DescribeParametrizerTotals => {
                let totals = record
                    .body_as_describe_parametrizer_totals()
                    .assured("verified parametrizer totals record");
                parametrizer::decode_totals(decoder, totals)?
            }
            unknown => return Err(decoder.unknown_union("DescribeRecord.body", unknown.0)),
        };
        Ok(record)
    }
}

fn encode_lines<'fbb>(
    encoder: &mut Encoder<'fbb>,
    field: &'static str,
    lines: &[String],
) -> Result<flatbuffers::WIPOffset<Vector<'fbb, ForwardsUOffset<&'fbb str>>>, Report<WireEncodeError>>
{
    encoder.entries(field, lines.len())?;
    let mut encoded = Vec::with_capacity(lines.len());
    for line in lines {
        encoded.push(encoder.text(field, line)?);
    }
    encoder.tables(field, &encoded)
}

fn decode_lines(
    decoder: Decoder<'_>,
    field: &'static str,
    lines: Vector<'_, ForwardsUOffset<&str>>,
) -> Result<Vec<String>, Report<WireDecodeError>> {
    decoder.entries(field, lines.len())?;
    let mut decoded = Vec::with_capacity(lines.len());
    for line in lines {
        decoded.push(decoder.text(field, line)?);
    }
    Ok(decoded)
}

fn encode_result(
    encoder: &mut Encoder<'_>,
    result: &DescribeUnitResult,
) -> Result<EncodedUnion<wire::DescribeUnitResult>, Report<WireEncodeError>> {
    use wire::DescribeUnitResult as Result_;
    let encoded = match result {
        DescribeUnitResult::Counts(counts) => EncodedUnion::new(
            Result_::StateInspectionCounts,
            encode_counts(counts, encoder),
        ),
        DescribeUnitResult::Inferencer(summary) => {
            encoder.entries("InferencerUnitFacts.replicas", summary.replicas.len())?;
            let mut replicas = Vec::with_capacity(summary.replicas.len());
            for replica in &summary.replicas {
                let node = encoder.text("InferencerReplicaFacts.node", replica.node.as_str())?;
                replicas.push(wire::InferencerReplicaFacts::create(
                    encoder.fbb(),
                    &wire::InferencerReplicaFactsArgs {
                        node: Some(node),
                        replicated_revision: replica.replicated_revision,
                    },
                ));
            }
            let replicas = encoder.tables("InferencerUnitFacts.replicas", &replicas)?;
            EncodedUnion::new(
                Result_::InferencerUnitFacts,
                wire::InferencerUnitFacts::create(
                    encoder.fbb(),
                    &wire::InferencerUnitFactsArgs {
                        branches: summary.branches,
                        state_bytes: summary.state_bytes,
                        sessions: summary.sessions,
                        session_bytes: summary.session_bytes,
                        model_bytes: summary.model_bytes,
                        run_bytes: summary.run_bytes,
                        published_revision: summary.published_revision,
                        persisted_revision: summary.persisted_revision,
                        replicas: Some(replicas),
                    },
                ),
            )
        }
        DescribeUnitResult::Refused(reason) => EncodedUnion::new(
            Result_::StateInspectionRefused,
            wire::StateInspectionRefused::create(
                encoder.fbb(),
                &wire::StateInspectionRefusedArgs {
                    reason: Some(wire::StateInspectionRejection::from(*reason)),
                    detail: None,
                },
            ),
        ),
    };
    Ok(encoded)
}

fn decode_result(
    decoder: Decoder<'_>,
    record: wire::DescribeUnitRecord<'_>,
) -> Result<DescribeUnitResult, Report<WireDecodeError>> {
    use wire::DescribeUnitResult as Result_;
    let result = match record.result_type() {
        Result_::StateInspectionCounts => DescribeUnitResult::Counts(decode_counts(
            record
                .result_as_state_inspection_counts()
                .assured("verified counts"),
        )),
        Result_::InferencerUnitFacts => {
            let facts = record
                .result_as_inferencer_unit_facts()
                .assured("verified inferencer facts");
            decoder.entries("InferencerUnitFacts.replicas", facts.replicas().len())?;
            let mut replicas = Vec::with_capacity(facts.replicas().len());
            for replica in facts.replicas() {
                replicas.push(InferencerReplicaProgress {
                    node: decoder.name("InferencerReplicaFacts.node", replica.node())?,
                    replicated_revision: replica.replicated_revision(),
                });
            }
            DescribeUnitResult::Inferencer(InferencerStateSummary {
                branches: facts.branches(),
                state_bytes: facts.state_bytes(),
                sessions: facts.sessions(),
                session_bytes: facts.session_bytes(),
                model_bytes: facts.model_bytes(),
                run_bytes: facts.run_bytes(),
                published_revision: facts.published_revision(),
                persisted_revision: facts.persisted_revision(),
                replicas,
            })
        }
        Result_::StateInspectionRefused => {
            let refused = record
                .result_as_state_inspection_refused()
                .assured("verified refusal");
            DescribeUnitResult::Refused(
                decoder.required_enumeration("StateInspectionRefused.reason", refused.reason())?,
            )
        }
        unknown => return Err(decoder.unknown_union("DescribeUnitRecord.result", unknown.0)),
    };
    Ok(result)
}
