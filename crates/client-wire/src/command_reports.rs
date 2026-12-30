//! The typed reports a command's outcome carries beside its text: what dropping entities discarded,
//! how a stop ended and what it cut, what a statement changed in a state table, how a `SYNC` ended
//! for every partition, and what a changed graph is planned to hold that its servers may have no
//! room for.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Which reports an outcome carries, the FlatBuffers boundary of the drop and the stop
//!   report, the orders their collections are declared in, and the refusal of a repeated or
//!   unordered entry.
//! - **Depends on.** The vocabulary's reports, the boundaries of a state change's report and of a
//!   memory plan, and the session codec bounds.
//! - **Must not know.** How a report was collected, or the text an answer renders it as.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the command report wire encoding")
)]

use std::collections::{BTreeMap, BTreeSet};

use error_stack::{Report, ResultExt as _};
use flatbuffers::{ForwardsUOffset, Vector, WIPOffset};
use nervix_models::{
    ClusterNodeName, CommandExecutionReference, DiscardedWorkKind, DomainStopReport, DropReport,
    MemoryWarnings, NodeRef, NodeStopReport, StateChangeReport, StopCut, StopCutKind, StopCuts,
    StopEnding, StopReport, StopRequestId, SyncReport,
};

use self::sync_report::{decode_sync_report, encode_sync_report};
use crate::{
    CommandOutcome,
    codec::{Decoder, EncodedUnion, Encoder, WireDecodeError, WireEncodeError, wire_enum},
    common::{decode_node_ref, encode_node_ref},
    memory_plan::{decode_warnings, encode_warnings},
    state_change::{decode_state_change, encode_state_change},
    wire,
};

pub(crate) mod sync_report;

wire_enum!(ALL_DISCARDED_WORK_KINDS: DiscardedWorkKind => wire::DiscardedWorkKind {
    UndeliveredRecords,
    HeldRows,
    WaitingRecords,
    WaitingMessages,
    RetainedPayloads,
    RelayMessages,
    UnprocessedMessages,
});

wire_enum!(ALL_STOP_CUT_KINDS: StopCutKind => wire::StopCutKind {
    NodeWorkInMotion,
    RelayBatchesInMotion,
    RelayAdmitting,
    EmitterRecordsInMotion,
    PublishOnTheWire,
    ReordererRows,
    CorrelatorRecords,
    RequiredWaitMessages,
    EmitterUndelivered,
    BranchLimitEntry,
    RelayBatches,
    NodeBatches,
    IngestorPauseBuffer,
});

/// The reports of one outcome, in its buffer.
pub(crate) struct EncodedCommandReports<'fbb> {
    pub(crate) drop_report: Option<WIPOffset<wire::DropReport<'fbb>>>,
    pub(crate) stop_report: Option<WIPOffset<wire::StopReport<'fbb>>>,
    pub(crate) state_change: Option<WIPOffset<wire::StateChangeReport<'fbb>>>,
    pub(crate) sync_report: Option<WIPOffset<wire::SyncReport<'fbb>>>,
    pub(crate) memory_warnings: Option<WIPOffset<wire::MemoryWarnings<'fbb>>>,
}

/// Encodes the reports `outcome` carries.
pub(crate) fn encode_command_reports<'fbb>(
    encoder: &mut Encoder<'fbb>,
    outcome: &CommandOutcome,
) -> Result<EncodedCommandReports<'fbb>, Report<WireEncodeError>> {
    let drop_report = match &outcome.drop_report {
        Some(report) => Some(encode_drop_report(encoder, report)?),
        None => None,
    };
    let stop_report = match &outcome.stop_report {
        Some(report) => Some(encode_stop_report(encoder, report)?),
        None => None,
    };
    let state_change = match &outcome.state_change {
        Some(report) => Some(encode_state_change(encoder, report)?),
        None => None,
    };
    let sync_report = match &outcome.sync_report {
        Some(report) => Some(encode_sync_report(encoder, report)?),
        None => None,
    };
    let memory_warnings = match &outcome.memory_warnings {
        Some(warnings) => Some(encode_warnings(encoder, warnings)?),
        None => None,
    };
    Ok(EncodedCommandReports {
        drop_report,
        stop_report,
        state_change,
        sync_report,
        memory_warnings,
    })
}

/// The reports of one outcome, as its table carries them.
pub(crate) struct DecodedCommandReports {
    pub(crate) drop_report: Option<Box<DropReport>>,
    pub(crate) stop_report: Option<Box<StopReport>>,
    pub(crate) state_change: Option<Box<StateChangeReport>>,
    pub(crate) sync_report: Option<Box<SyncReport>>,
    pub(crate) memory_warnings: Option<Box<MemoryWarnings>>,
}

/// Decodes the reports `outcome` carries.
pub(crate) fn decode_command_reports(
    decoder: Decoder<'_>,
    outcome: wire::CommandOutcome<'_>,
) -> Result<DecodedCommandReports, Report<WireDecodeError>> {
    let drop_report = match outcome.drop_report() {
        Some(report) => Some(Box::new(decode_drop_report(decoder, report)?)),
        None => None,
    };
    let stop_report = match outcome.stop_report() {
        Some(report) => Some(Box::new(decode_stop_report(decoder, report)?)),
        None => None,
    };
    let state_change = match outcome.state_change() {
        Some(report) => Some(Box::new(decode_state_change(decoder, report)?)),
        None => None,
    };
    let sync_report = match outcome.sync_report() {
        Some(report) => Some(Box::new(decode_sync_report(decoder, report)?)),
        None => None,
    };
    let memory_warnings = match outcome.memory_warnings() {
        Some(warnings) => Some(Box::new(decode_warnings(decoder, warnings)?)),
        None => None,
    };
    Ok(DecodedCommandReports {
        drop_report,
        stop_report,
        state_change,
        sync_report,
        memory_warnings,
    })
}

fn encode_drop_report<'fbb>(
    encoder: &mut Encoder<'fbb>,
    report: &DropReport,
) -> Result<WIPOffset<wire::DropReport<'fbb>>, Report<WireEncodeError>> {
    encoder.entries("DropReport.entities", report.entities.len())?;
    let mut entities = Vec::with_capacity(report.entities.len());
    for (entity, discarded) in &report.entities {
        entities.push(encode_dropped_entity(encoder, entity, discarded)?);
        encoder.within_limit("DropReport.entities")?;
    }
    let entities = encoder.tables("DropReport.entities", &entities)?;
    let unreported = encode_node_names(encoder, "DropReport.unreported", report.unreported.iter())?;
    Ok(wire::DropReport::create(
        encoder.fbb(),
        &wire::DropReportArgs {
            entities: Some(entities),
            unreported: Some(unreported),
        },
    ))
}

fn encode_dropped_entity<'fbb>(
    encoder: &mut Encoder<'fbb>,
    entity: &NodeRef,
    discarded: &BTreeMap<DiscardedWorkKind, u64>,
) -> Result<WIPOffset<wire::DroppedEntity<'fbb>>, Report<WireEncodeError>> {
    let entity = encode_node_ref(encoder, entity)?;
    encoder.entries("DroppedEntity.discarded", discarded.len())?;
    let mut works = Vec::with_capacity(discarded.len());
    for (kind, items) in discarded {
        works.push(wire::DiscardedWork::create(
            encoder.fbb(),
            &wire::DiscardedWorkArgs {
                kind: Some((*kind).into()),
                items: *items,
            },
        ));
        encoder.within_limit("DroppedEntity.discarded")?;
    }
    let discarded = encoder.tables("DroppedEntity.discarded", &works)?;
    Ok(wire::DroppedEntity::create(
        encoder.fbb(),
        &wire::DroppedEntityArgs {
            entity: Some(entity),
            discarded: Some(discarded),
        },
    ))
}

fn decode_drop_report(
    decoder: Decoder<'_>,
    report: wire::DropReport<'_>,
) -> Result<DropReport, Report<WireDecodeError>> {
    let dropped = decoder.table_vector("DropReport.entities", report.entities(), |dropped| {
        decode_dropped_entity(decoder, dropped)
    })?;
    let mut entities = BTreeMap::new();
    for DroppedEntity { entity, discarded } in dropped {
        if let Some((latest, _)) = entities.last_key_value()
            && *latest >= entity
        {
            return Err(Report::new(WireDecodeError::NonCanonicalSet {
                field: "DropReport.entities",
            }));
        }
        entities.insert(entity, discarded);
    }
    Ok(DropReport {
        entities,
        unreported: decode_node_names(decoder, "DropReport.unreported", report.unreported())?,
    })
}

/// One dropped entity, as its table carries it.
struct DroppedEntity {
    entity: NodeRef,
    discarded: BTreeMap<DiscardedWorkKind, u64>,
}

fn decode_dropped_entity(
    decoder: Decoder<'_>,
    dropped: wire::DroppedEntity<'_>,
) -> Result<DroppedEntity, Report<WireDecodeError>> {
    let entity = decode_node_ref(decoder, dropped.entity())?;
    let works = decoder.table_vector("DroppedEntity.discarded", dropped.discarded(), |work| {
        decode_discarded_work(decoder, work)
    })?;
    let mut discarded = BTreeMap::new();
    for DiscardedCount { kind, items } in works {
        if let Some((latest, _)) = discarded.last_key_value()
            && *latest >= kind
        {
            return Err(Report::new(WireDecodeError::NonCanonicalSet {
                field: "DroppedEntity.discarded",
            }));
        }
        discarded.insert(kind, items);
    }
    Ok(DroppedEntity { entity, discarded })
}

/// The work of one kind discarded for a dropped entity, as its table carries it.
struct DiscardedCount {
    kind: DiscardedWorkKind,
    items: u64,
}

fn decode_discarded_work(
    decoder: Decoder<'_>,
    work: wire::DiscardedWork<'_>,
) -> Result<DiscardedCount, Report<WireDecodeError>> {
    Ok(DiscardedCount {
        kind: decoder.required_enumeration("DiscardedWork.kind", work.kind())?,
        items: work.items(),
    })
}

fn encode_stop_report<'fbb>(
    encoder: &mut Encoder<'fbb>,
    report: &StopReport,
) -> Result<WIPOffset<wire::StopReport<'fbb>>, Report<WireEncodeError>> {
    let domain = encoder.text("StopReport.domain", report.domain.as_str())?;
    let ending = encode_stop_ending(encoder, &report.ending)?;
    encoder.entries("StopReport.nodes", report.teardown.nodes.len())?;
    let mut nodes = Vec::with_capacity(report.teardown.nodes.len());
    for (node, cuts) in &report.teardown.nodes {
        nodes.push(encode_node_stop_report(encoder, node, cuts)?);
        encoder.within_limit("StopReport.nodes")?;
    }
    let nodes = encoder.tables("StopReport.nodes", &nodes)?;
    Ok(wire::StopReport::create(
        encoder.fbb(),
        &wire::StopReportArgs {
            domain: Some(domain),
            ending_type: ending.discriminant,
            ending: Some(ending.value),
            nodes: Some(nodes),
        },
    ))
}

fn encode_stop_ending(
    encoder: &mut Encoder<'_>,
    ending: &StopEnding,
) -> Result<EncodedUnion<wire::StopEnding>, Report<WireEncodeError>> {
    let by = match ending {
        StopEnding::Completed => {
            let completed = wire::StopCompleted::create(encoder.fbb(), &wire::StopCompletedArgs {});
            return Ok(EncodedUnion::new(
                wire::StopEnding::StopCompleted,
                completed,
            ));
        }
        StopEnding::Enforced { by } => by,
    };
    let by = encode_stop_request(encoder, by)?;
    let enforced = wire::StopEnforced::create(
        encoder.fbb(),
        &wire::StopEnforcedArgs {
            by_type: by.discriminant,
            by: Some(by.value),
        },
    );
    Ok(EncodedUnion::new(wire::StopEnding::StopEnforced, enforced))
}

fn encode_stop_request(
    encoder: &mut Encoder<'_>,
    request: &StopRequestId,
) -> Result<EncodedUnion<wire::StopRequest>, Report<WireEncodeError>> {
    match request {
        StopRequestId::Operator(reference) => {
            let execution_reference = encoder.text(
                "OperatorStopRequest.execution_reference",
                reference.as_str(),
            )?;
            let operator = wire::OperatorStopRequest::create(
                encoder.fbb(),
                &wire::OperatorStopRequestArgs {
                    execution_reference: Some(execution_reference),
                },
            );
            Ok(EncodedUnion::new(
                wire::StopRequest::OperatorStopRequest,
                operator,
            ))
        }
        StopRequestId::Licensing => {
            let licensing = wire::LicensingStopRequest::create(
                encoder.fbb(),
                &wire::LicensingStopRequestArgs {},
            );
            Ok(EncodedUnion::new(
                wire::StopRequest::LicensingStopRequest,
                licensing,
            ))
        }
    }
}

fn encode_node_stop_report<'fbb>(
    encoder: &mut Encoder<'fbb>,
    node: &ClusterNodeName,
    report: &NodeStopReport,
) -> Result<WIPOffset<wire::NodeStopReport<'fbb>>, Report<WireEncodeError>> {
    let node = encoder.text("NodeStopReport.node", node.as_str())?;
    let cuts = match report {
        NodeStopReport::Reported { cuts } => {
            let cuts =
                encoder.table_vector("ReportedStopCuts.cuts", &cuts.list(), encode_stop_cut)?;
            let reported = wire::ReportedStopCuts::create(
                encoder.fbb(),
                &wire::ReportedStopCutsArgs { cuts: Some(cuts) },
            );
            EncodedUnion::new(wire::NodeStopCuts::ReportedStopCuts, reported)
        }
        NodeStopReport::Unreported => {
            let unreported =
                wire::UnreportedStopCuts::create(encoder.fbb(), &wire::UnreportedStopCutsArgs {});
            EncodedUnion::new(wire::NodeStopCuts::UnreportedStopCuts, unreported)
        }
    };
    Ok(wire::NodeStopReport::create(
        encoder.fbb(),
        &wire::NodeStopReportArgs {
            node: Some(node),
            cuts_type: cuts.discriminant,
            cuts: Some(cuts.value),
        },
    ))
}

fn encode_stop_cut<'fbb>(
    cut: &StopCut,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::StopCut<'fbb>>, Report<WireEncodeError>> {
    let entity = encode_node_ref(encoder, &cut.entity)?;
    Ok(wire::StopCut::create(
        encoder.fbb(),
        &wire::StopCutArgs {
            entity: Some(entity),
            kind: Some(cut.kind.into()),
            items: cut.items,
        },
    ))
}

fn decode_stop_report(
    decoder: Decoder<'_>,
    report: wire::StopReport<'_>,
) -> Result<StopReport, Report<WireDecodeError>> {
    let domain = decoder.name("StopReport.domain", report.domain())?;
    let ending = decode_stop_ending(decoder, report)?;
    let reports = decoder.table_vector("StopReport.nodes", report.nodes(), |node| {
        decode_node_stop_report(decoder, node)
    })?;
    let mut nodes = BTreeMap::new();
    for NodeTeardown { node, report } in reports {
        if let Some((latest, _)) = nodes.last_key_value()
            && *latest >= node
        {
            return Err(Report::new(WireDecodeError::NonCanonicalSet {
                field: "StopReport.nodes",
            }));
        }
        nodes.insert(node, report);
    }
    Ok(StopReport {
        domain,
        ending,
        teardown: DomainStopReport { nodes },
    })
}

fn decode_stop_ending(
    decoder: Decoder<'_>,
    report: wire::StopReport<'_>,
) -> Result<StopEnding, Report<WireDecodeError>> {
    if let Some(enforced) = report.ending_as_stop_enforced() {
        let by = decode_stop_request(decoder, enforced)?;
        return Ok(StopEnding::Enforced { by });
    }
    match report.ending_type() {
        wire::StopEnding::StopCompleted => Ok(StopEnding::Completed),
        undeclared => Err(decoder.unknown_union("StopReport.ending", undeclared.0)),
    }
}

fn decode_stop_request(
    decoder: Decoder<'_>,
    enforced: wire::StopEnforced<'_>,
) -> Result<StopRequestId, Report<WireDecodeError>> {
    if let Some(operator) = enforced.by_as_operator_stop_request() {
        let field = "OperatorStopRequest.execution_reference";
        let reference = decoder.check_text(field, operator.execution_reference())?;
        let reference = CommandExecutionReference::parse(reference).change_context(
            WireDecodeError::InvalidValue {
                field,
                kind: "execution reference",
            },
        )?;
        return Ok(StopRequestId::Operator(reference));
    }
    match enforced.by_type() {
        wire::StopRequest::LicensingStopRequest => Ok(StopRequestId::Licensing),
        undeclared => Err(decoder.unknown_union("StopEnforced.by", undeclared.0)),
    }
}

/// What one node's teardown cut, as its table carries it.
struct NodeTeardown {
    node: ClusterNodeName,
    report: NodeStopReport,
}

fn decode_node_stop_report(
    decoder: Decoder<'_>,
    report: wire::NodeStopReport<'_>,
) -> Result<NodeTeardown, Report<WireDecodeError>> {
    let node = decoder.name("NodeStopReport.node", report.node())?;
    let report = if let Some(reported) = report.cuts_as_reported_stop_cuts() {
        let cuts = decoder.table_vector("ReportedStopCuts.cuts", reported.cuts(), |cut| {
            decode_stop_cut(decoder, cut)
        })?;
        NodeStopReport::Reported {
            cuts: canonical_stop_cuts(cuts)?,
        }
    } else if let wire::NodeStopCuts::UnreportedStopCuts = report.cuts_type() {
        NodeStopReport::Unreported
    } else {
        return Err(decoder.unknown_union("NodeStopReport.cuts", report.cuts_type().0));
    };
    Ok(NodeTeardown { node, report })
}

fn decode_stop_cut(
    decoder: Decoder<'_>,
    cut: wire::StopCut<'_>,
) -> Result<StopCut, Report<WireDecodeError>> {
    Ok(StopCut {
        entity: decode_node_ref(decoder, cut.entity())?,
        kind: decoder.required_enumeration("StopCut.kind", cut.kind())?,
        items: cut.items(),
    })
}

/// The cuts of one node, which their table lists in strictly ascending order of entity and kind, with
/// no entry of nothing: exactly as the cuts list themselves.
fn canonical_stop_cuts(listed: Vec<StopCut>) -> Result<StopCuts, Report<WireDecodeError>> {
    let cuts = listed.iter().cloned().collect::<StopCuts>();
    if cuts.list() != listed {
        return Err(Report::new(WireDecodeError::NonCanonicalSet {
            field: "ReportedStopCuts.cuts",
        }));
    }
    Ok(cuts)
}

fn encode_node_names<'fbb, 'a>(
    encoder: &mut Encoder<'fbb>,
    field: &'static str,
    nodes: impl ExactSizeIterator<Item = &'a ClusterNodeName>,
) -> Result<WIPOffset<Vector<'fbb, ForwardsUOffset<&'fbb str>>>, Report<WireEncodeError>> {
    encoder.entries(field, nodes.len())?;
    let mut names = Vec::with_capacity(nodes.len());
    for node in nodes {
        names.push(encoder.text(field, node.as_str())?);
    }
    encoder.tables(field, &names)
}

fn decode_node_names(
    decoder: Decoder<'_>,
    field: &'static str,
    names: Vector<'_, ForwardsUOffset<&str>>,
) -> Result<BTreeSet<ClusterNodeName>, Report<WireDecodeError>> {
    decoder.entries(field, names.len())?;
    let mut nodes = BTreeSet::new();
    for name in names {
        let name = decoder.name(field, name)?;
        if let Some(latest) = nodes.last()
            && *latest >= name
        {
            return Err(Report::new(WireDecodeError::NonCanonicalSet { field }));
        }
        nodes.insert(name);
    }
    Ok(nodes)
}

#[cfg(test)]
pub(crate) mod tests;
