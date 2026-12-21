//! Typed stateful processor inspections coordinated against captured unit owners.
//!
//! Layer: control plane.
//! - **Owns.** Processor schedule validation, section layouts, per-unit routing, cursor fencing,
//!   the owner page's projection into section columns, bounded inspection assembly and the
//!   `DESCRIBE` state counts.
//! - **Depends on.** Committed vocabulary, the data plane's owner pages, the native Arrow section
//!   carriage, the shared Arrow-to-Row writer and typed outcomes.
//! - **Must not know.** How branch tasks hold, release or match the rows they keep.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the boundary declared above")
)]

use std::collections::BTreeMap;

use arrow_array::RecordBatch;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    DescribeUnitResult, RowParametrization, RowSchema, SessionLimits, StateInspection,
    StateInspectionRefusal, StateInspectionResult, StateRowFrame, StateRowsEncoder,
    StateTableColumn, StateTablePage,
};
use nervix_interconnect::{
    ProcessorStatePageDescriptor, ProcessorStateRunTransfer, ProcessorStateSectionTransfer,
    ReadProcessorStatePage, StreamHandlerError, StreamingResponse,
};
use nervix_models::{
    BranchKeyFingerprint, ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName,
    ClusterSchedule, CreateCorrelator, CreateDeduplicator, CreateRelay, CreateReorderer,
    CreateSchema, CreateWindowProcessor, DomainName, DomainNodeRef, DomainSchedule, Expression,
    FieldName, FieldScope, ModelKind, NodeRef, NodeSchedule, ParseAsType, ProcessorStateSection,
    ResolvedParametrization, ScheduledDomain, ScheduledNode, SchemaField, ShowProcessorState,
    StateInspectedProcessor, StateInspectionBranchSelection, StateInspectionCounts,
    StateInspectionOrigin, StateInspectionPosition, StateInspectionRejection, StateInspectionStage,
    Unit, expression_to_plexus, processor_key_metadata_field,
};
use nervix_primitives::time::timeout;

use super::{
    describe_stream::{PendingPart, SummaryPart, UnitSummary},
    inspection_pages::{
        InspectionGrowth, ReadAttempt, ReadMemory, distinct_field, domain_udf_signatures,
        grow_inspection, inspection_owner, inspection_refusal, owner_page_refusal,
        rendered_inspection, resume_position, validate_state_table_where, within_owner_page_shares,
        within_read_memory,
    },
    state_table_plan::{
        DirectStateTableLookup, partition_number_of_unit, plan_direct_lookup, state_table_columns,
        unknown_table_detail,
    },
};
use crate::{
    application::{AppError, command_result::CommandResult, session_service::SessionServiceImpl},
    client_row::{ArrowRowBatch, write_runtime_value},
    runtime::{
        BranchKey, PageReply, ProcessorStatePageBounds, ProcessorStatePageError,
        ProcessorStatePageRead, ProcessorStateSelection, ProcessorStateTableFilter,
        state_inspection_exchange::{
            ProcessorPageSection, ReceivedProcessorPage, receive_processor_page,
            stream_processor_page,
        },
        state_table_filter::CompiledStateTableFilter,
    },
    state_inspection_cursor::{ContinuationScope, InspectedState, StateInspectionCursor},
};

mod inferencer;
pub(super) mod partition;

/// One section of a processor's state before the owner appends its own columns: which section it
/// is, the payload fields its rows carry, the complete disambiguated columns for `WHERE` and
/// flat-table presentation, for a reorderer or window whether each derived key or argument carries
/// sensitive input, and for a correlator side the fields of the key its records wait under.
#[derive(Debug, Clone)]
struct SectionLayout {
    section: ProcessorStateSection,
    payload: Vec<SchemaField>,
    complete_fields: Vec<SchemaField>,
    sensitive_keys: Vec<bool>,
    key: Vec<SchemaField>,
}

/// The configuration an inspection of one processor reads at one committed control cut.
struct ProcessorLayout {
    scheduled: NodeSchedule,
    sections: Vec<SectionLayout>,
    moving_partitions: Option<nervix_models::ResolvedParametrizerPartitions>,
    _metadata: Option<nervix_execution::Reservation>,
}

/// A section's complete fields, as the owner names and types the columns it appends.
fn section_fields(
    layout: &SectionLayout,
    key_types: &[(ParseAsType, bool)],
    cancellation: &nervix_execution::Cancellation,
) -> Result<Vec<SchemaField>, StateInspectionRejection> {
    let mut fields = layout.payload.clone();
    let mut appended = Vec::new();
    match layout.section {
        ProcessorStateSection::Pending => {
            appended.push(("output".to_string(), ParseAsType::U32, false, false));
            if key_types.len() != layout.sensitive_keys.len() {
                return Err(StateInspectionRejection::NotReady);
            }
            for (index, ((ty, optional), sensitive)) in
                key_types.iter().zip(&layout.sensitive_keys).enumerate()
            {
                // Keys are numbered from one in `BY` order.
                let position = index
                    .checked_add(1)
                    .assured("a reorderer's keys are far fewer than usize::MAX");
                appended.push((
                    format!("order_key_{position}"),
                    ty.clone(),
                    *optional,
                    *sensitive,
                ));
            }
            appended.push((
                "received_at".to_string(),
                ParseAsType::Datetime,
                false,
                false,
            ));
            appended.push((
                "release_at".to_string(),
                ParseAsType::Datetime,
                false,
                false,
            ));
        }
        ProcessorStateSection::Keys => {
            if key_types.len() != fields.len()
                || key_types
                    .iter()
                    .zip(&fields)
                    .any(|((ty, optional), field)| ty != &field.ty || *optional != field.optional)
            {
                return Err(StateInspectionRejection::NotReady);
            }
            cancellation
                .check()
                .map_err(|error| inspection_refusal(error, StateInspectionRejection::Deadline))?;
            fields.push(processor_key_metadata_field(
                &fields,
                nervix_backup::DEDUPLICATOR_SEEN_AT_COLUMN,
                ParseAsType::Datetime,
            ));
        }
        ProcessorStateSection::Rows => {
            if key_types.len() != layout.sensitive_keys.len() {
                return Err(StateInspectionRejection::NotReady);
            }
            appended.push(("sequence".to_string(), ParseAsType::U64, false, false));
            appended.push((
                "received_at".to_string(),
                ParseAsType::Datetime,
                false,
                false,
            ));
            for (index, ((ty, optional), sensitive)) in
                key_types.iter().zip(&layout.sensitive_keys).enumerate()
            {
                appended.push((
                    nervix_vm::window::argument_snapshot_column(index),
                    ty.clone(),
                    *optional,
                    *sensitive,
                ));
            }
        }
        ProcessorStateSection::Header
        | ProcessorStateSection::Accumulators
        | ProcessorStateSection::Tensor(_) => {}
        ProcessorStateSection::Left | ProcessorStateSection::Right => {
            // The key a record waits under, field by field as its schema declares it.
            if key_types.len() != layout.key.len()
                || key_types
                    .iter()
                    .zip(&layout.key)
                    .any(|((ty, optional), field)| ty != &field.ty || *optional != field.optional)
            {
                return Err(StateInspectionRejection::NotReady);
            }
            for field in &layout.key {
                appended.push((
                    format!("key_{}", field.name.as_str()),
                    field.ty.clone(),
                    field.optional,
                    field.sensitive,
                ));
            }
            appended.push((
                "received_at".to_string(),
                ParseAsType::Datetime,
                false,
                false,
            ));
            appended.push((
                "timeout_at".to_string(),
                ParseAsType::Datetime,
                false,
                false,
            ));
        }
    }
    for (base, ty, optional, sensitive) in appended {
        let field = distinct_field(&fields, &base, ty, optional, sensitive, cancellation)?;
        fields.push(field);
    }
    Ok(fields)
}

/// Whether evaluating `expression` reads a field that `payload` or the branch schema declares
/// sensitive. A key derived from sensitive input is redacted exactly as that input is.
fn reads_sensitive_field(
    expression: &Expression,
    payload: &[SchemaField],
    branch: &[SchemaField],
) -> bool {
    let mut sensitive = false;
    expression.visit_fields(&mut |reference| {
        let declared = match reference.scope {
            FieldScope::Branch => branch,
            _ => payload,
        };
        for field in declared {
            if field.name == reference.field && field.sensitive {
                sensitive = true;
            }
        }
    });
    sensitive
}

fn relay_schema_fields(
    schedule: &DomainSchedule,
    relays: &[nervix_models::RelayName],
) -> Result<Vec<SchemaField>, StateInspectionRejection> {
    let relay = relays.first().ok_or(StateInspectionRejection::NotReady)?;
    let relay = schedule
        .configured::<CreateRelay>(relay)
        .ok_or(StateInspectionRejection::NotReady)?;
    let schema = schedule
        .configured::<CreateSchema>(&relay.schema)
        .ok_or(StateInspectionRejection::NotReady)?;
    Ok(schema.fields.clone())
}

fn branch_fields(node: &ScheduledNode) -> Vec<SchemaField> {
    match &node.resolved_parametrization {
        Some(
            ResolvedParametrization::Parametrized { schema, .. }
            | ResolvedParametrization::AwaitingTopology { schema, .. },
        ) => schema.fields.clone(),
        Some(ResolvedParametrization::Unparametrized) | None => Vec::new(),
    }
}

fn infer_reorderer_key_types(
    schedule: &DomainSchedule,
    payload: &[SchemaField],
    order_by: &[Expression],
) -> Result<Vec<(ParseAsType, bool)>, StateInspectionRejection> {
    let assignments = order_by
        .iter()
        .enumerate()
        .map(|(index, expression)| nervix_models::Assignment {
            target: nervix_models::AssignmentTarget::bare(
                FieldName::parse(&format!("key_{index}"))
                    .assured("key targets contain a fixed alphabet and one usize"),
            ),
            value: expression.clone(),
        })
        .collect::<Vec<_>>();
    let parsed = nervix_vm::lower_route_construction(
        &nervix_models::RouteConstruction {
            assignments,
            ..nervix_models::RouteConstruction::default()
        },
        nervix_vm::SemanticScopePolicy::read_write("input", "input"),
    )
    .map_err(|error| inspection_refusal(error, StateInspectionRejection::NotReady))?;
    let input_schema = nervix_primitives::sync::StdArc::new(SchemaField::arrow_schema(payload));
    let bindings = vec![nervix_vm::CompileBinding::writable("input", input_schema)];
    let signatures = domain_udf_signatures(schedule);
    let inferred =
        nervix_vm::infer_set_expr_types_for_bindings_with_udfs(&parsed, bindings, signatures)
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::NotReady))?;
    let mut key_types = Vec::with_capacity(inferred.len());
    for field in inferred {
        let ty = crate::runtime_schema::parse_as_type_from_arrow(&field.data_type)
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::NotReady))?;
        key_types.push((ty, field.nullable));
    }
    Ok(key_types)
}

/// The scheduled processor an inspection names, with the sections its state is read as.
fn processor_layout(
    scheduled: &ScheduledDomain,
    processor: &NodeRef,
) -> Result<ProcessorLayout, StateInspectionRejection> {
    let schedule = &scheduled.schedule;
    let cancellation = nervix_execution::Cancellation::cooperative();
    let mut layout = match processor.kind {
        ModelKind::Reorderer => {
            let reorderer = scheduled
                .scheduled::<CreateReorderer>(processor.identifier.clone())
                .ok_or(StateInspectionRejection::UnknownEntity)?;
            let payload = relay_schema_fields(schedule, reorderer.config.from.relays())?;
            let branch = branch_fields(reorderer.placed.node);
            let sensitive_keys: Vec<bool> = reorderer
                .config
                .order_by
                .iter()
                .map(|expression| reads_sensitive_field(expression, &payload, &branch))
                .collect();
            let key_types =
                infer_reorderer_key_types(schedule, &payload, &reorderer.config.order_by)?;
            let mut section = SectionLayout {
                section: ProcessorStateSection::Pending,
                payload,
                complete_fields: Vec::new(),
                sensitive_keys,
                key: Vec::new(),
            };
            section.complete_fields = section_fields(&section, &key_types, &cancellation)?;
            Ok(ProcessorLayout {
                scheduled: reorderer.placed.cloned(),
                moving_partitions: None,
                _metadata: None,
                sections: vec![section],
            })
        }
        ModelKind::Correlator => {
            let correlator = scheduled
                .scheduled::<CreateCorrelator>(processor.identifier.clone())
                .ok_or(StateInspectionRejection::UnknownEntity)?;
            let left = relay_schema_fields(schedule, correlator.config.left.relays())?;
            let right = relay_schema_fields(schedule, correlator.config.right.relays())?;
            let key = schedule
                .configured::<CreateSchema>(&correlator.config.correlate_by.schema)
                .ok_or(StateInspectionRejection::NotReady)?
                .fields
                .clone();
            let mut key_types = Vec::with_capacity(key.len());
            for field in &key {
                key_types.push((field.ty.clone(), field.optional));
            }
            let mut left_section = SectionLayout {
                section: ProcessorStateSection::Left,
                payload: left,
                complete_fields: Vec::new(),
                sensitive_keys: Vec::new(),
                key: key.clone(),
            };
            left_section.complete_fields =
                section_fields(&left_section, &key_types, &cancellation)?;
            let mut right_section = SectionLayout {
                section: ProcessorStateSection::Right,
                payload: right,
                complete_fields: Vec::new(),
                sensitive_keys: Vec::new(),
                key,
            };
            right_section.complete_fields =
                section_fields(&right_section, &key_types, &cancellation)?;
            Ok(ProcessorLayout {
                scheduled: correlator.placed.cloned(),
                moving_partitions: None,
                _metadata: None,
                sections: vec![left_section, right_section],
            })
        }
        ModelKind::Deduplicator => {
            let deduplicator = scheduled
                .scheduled::<CreateDeduplicator>(processor.identifier.clone())
                .ok_or(StateInspectionRejection::UnknownEntity)?;
            let key_schema = schedule
                .configured::<CreateSchema>(&deduplicator.config.deduplicate_on.schema)
                .ok_or(StateInspectionRejection::NotReady)?;
            let key_types: Vec<(ParseAsType, bool)> = key_schema
                .fields
                .iter()
                .map(|field| (field.ty.clone(), field.optional))
                .collect();
            let mut section = SectionLayout {
                section: ProcessorStateSection::Keys,
                payload: key_schema.fields.clone(),
                complete_fields: Vec::new(),
                sensitive_keys: Vec::new(),
                key: Vec::new(),
            };
            section.complete_fields = section_fields(&section, &key_types, &cancellation)?;
            Ok(ProcessorLayout {
                scheduled: deduplicator.placed.cloned(),
                moving_partitions: None,
                _metadata: None,
                sections: vec![section],
            })
        }
        ModelKind::WindowProcessor => window_layout(scheduled, processor),
        _ => Err(StateInspectionRejection::UnknownEntity),
    }?;
    if let ModelKind::Deduplicator | ModelKind::WindowProcessor = processor.kind
        && let Some(ResolvedParametrization::Parametrized {
            parametrizer,
            partitions,
            ..
        }) = &layout.scheduled.node.resolved_parametrization
        && schedule.partition_transition_of(parametrizer).is_some()
    {
        layout.moving_partitions = Some(*partitions);
    }
    Ok(layout)
}

fn window_layout(
    scheduled: &ScheduledDomain,
    processor: &NodeRef,
) -> Result<ProcessorLayout, StateInspectionRejection> {
    let schedule = &scheduled.schedule;
    let window = scheduled
        .scheduled::<CreateWindowProcessor>(processor.identifier.clone())
        .ok_or(StateInspectionRejection::UnknownEntity)?;
    let payload = relay_schema_fields(schedule, window.config.from.relays())?;
    let mut secrets = Vec::new();
    for field in &payload {
        if field.sensitive {
            secrets.push(field.name.as_str());
        }
    }
    let sensitivity = nervix_vm::SchemaSensitivity::from_sensitive_fields(secrets);
    let input = nervix_primitives::sync::StdArc::new(SchemaField::arrow_schema(&payload));
    let options = nervix_vm::CompileOptions {
        udf_signatures: domain_udf_signatures(schedule),
        ..nervix_vm::CompileOptions::default()
    };
    let mut sensitive_keys = Vec::new();
    let mut arg_types = Vec::new();
    for output in window.config.output_routes.outputs() {
        let fields = relay_schema_fields(schedule, std::slice::from_ref(&output.relay))?;
        let output_schema = SchemaField::arrow_schema(&fields);
        let program =
            nervix_vm::window::lower_window_assignments(&output.construction, &output_schema)
                .map_err(|error| inspection_refusal(error, StateInspectionRejection::NotReady))?;
        let inferred = nervix_vm::window::CompiledWindowRoute::argument_inspection_fields(
            &program.inner,
            &input,
            &sensitivity,
            &options,
        )
        .map_err(|error| inspection_refusal(error, StateInspectionRejection::NotReady))?;
        for field in inferred {
            let ty = crate::runtime_schema::parse_as_type_from_arrow(&field.data_type)
                .map_err(|error| inspection_refusal(error, StateInspectionRejection::NotReady))?;
            arg_types.push((ty, field.nullable));
            sensitive_keys.push(field.sensitive);
        }
    }
    let cancellation = nervix_execution::Cancellation::cooperative();
    let mut rows_section = SectionLayout {
        section: ProcessorStateSection::Rows,
        payload,
        complete_fields: Vec::new(),
        sensitive_keys,
        key: Vec::new(),
    };
    rows_section.complete_fields = section_fields(&rows_section, &arg_types, &cancellation)?;
    let mut sections = vec![rows_section];
    for section in [
        ProcessorStateSection::Header,
        ProcessorStateSection::Accumulators,
    ] {
        let fields = section.metadata_fields();
        sections.push(SectionLayout {
            section,
            complete_fields: fields.clone(),
            payload: fields,
            sensitive_keys: Vec::new(),
            key: Vec::new(),
        });
    }
    Ok(ProcessorLayout {
        scheduled: window.placed.cloned(),
        moving_partitions: None,
        _metadata: None,
        sections,
    })
}

/// The node reference a `SHOW <kind> <name> STATE` names.
fn inspected_node(processor: &StateInspectedProcessor) -> NodeRef {
    match processor {
        StateInspectedProcessor::Inferencer(name) => {
            NodeRef::new(ModelKind::Inferencer, name.clone())
        }
        StateInspectedProcessor::Reorderer(name) => {
            NodeRef::new(ModelKind::Reorderer, name.clone())
        }
        StateInspectedProcessor::Correlator(name) => {
            NodeRef::new(ModelKind::Correlator, name.clone())
        }
        StateInspectedProcessor::Deduplicator(name) => {
            NodeRef::new(ModelKind::Deduplicator, name.clone())
        }
        StateInspectedProcessor::WindowProcessor(name) => {
            NodeRef::new(ModelKind::WindowProcessor, name.clone())
        }
    }
}

struct ProcessorInspectionPlan {
    domain: DomainName,
    processor: NodeRef,
    table: FieldName,
    section: ProcessorStateSection,
    where_clause: Option<Expression>,
    lookup: DirectStateTableLookup,
    columns: Vec<StateTableColumn>,
    layout: ProcessorLayout,
    control_revision: u64,
    parametrization: Option<RowParametrization>,
    selection: StateInspectionBranchSelection,
    rows: usize,
    cursor: Option<StateInspectionCursor>,
    /// The continuation secret this node applied when the read was planned, which seals the
    /// continuation the read issues.
    secret: Option<nervix_consensus::ContinuationSecret>,
    /// The read a continuation of this plan belongs to.
    continuation_scope: ContinuationScope,
    limits: SessionLimits,
    /// The read's deadline: when it began plus the serving node's `state-inspection-read-timeout`. Each
    /// page's exchange and the owner's page end at it, never at a limit of their own.
    deadline: nervix_primitives::time::Instant,
}

/// The remaining capacity belongs to the entire reply, across all execution units.
struct InspectionBudget {
    rows: usize,
    bytes: usize,
}

impl InspectionBudget {
    /// The rows the next unit may return: none once the reply is closed, the continuation already
    /// read the unit, or no byte is left.
    fn allowed_rows(&self, closed: bool, skip: bool) -> usize {
        if closed || skip || self.bytes == 0 {
            0
        } else {
            self.rows
        }
    }

    /// Charges what one unit's encoded rows took of the reply.
    fn spend(&mut self, encoded: &EncodedOwnerPage) -> Result<(), StateInspectionRejection> {
        self.bytes = self
            .bytes
            .checked_sub(encoded.bytes)
            .ok_or(StateInspectionRejection::NotReady)?;
        self.rows = self
            .rows
            .checked_sub(encoded.rows)
            .ok_or(StateInspectionRejection::NotReady)?;
        Ok(())
    }
}

/// Where a reply stands as it visits the units in order: whether it closed, whether rows remain,
/// and the position a continuation resumes from.
struct ReplyProgress {
    closed: bool,
    more: bool,
    position: Option<StateInspectionPosition>,
}

impl ReplyProgress {
    /// After a unit that returned no row: a unit the reply read in full moves the position past it,
    /// and one that still holds rows closes the reply with more to read.
    fn passed_without_rows(&mut self, unit: Unit, skip: bool, unit_more: bool) {
        if self.closed || skip {
            return;
        }
        if unit_more {
            self.more = true;
            self.closed = true;
        } else {
            self.position = Some(StateInspectionPosition::AfterUnit(unit));
        }
    }

    /// After a unit whose rows the reply encoded: one with rows left closes the reply, resuming
    /// after its last returned row, and one returned in full moves the position past it.
    fn passed_with_rows(
        &mut self,
        unit: Unit,
        after: Option<(Option<BranchKeyFingerprint>, u64)>,
        descriptor: &ProcessorStatePageDescriptor,
        encoded: &EncodedOwnerPage,
        filtered_supplied: Option<usize>,
        unit_more: bool,
    ) -> Result<(), StateInspectionRejection> {
        if !unit_more {
            self.position = Some(StateInspectionPosition::AfterUnit(unit));
            return Ok(());
        }
        self.more = true;
        self.closed = true;
        if encoded.rows != 0 {
            let next_offset = if let Some(supplied) = filtered_supplied {
                if encoded.rows < supplied {
                    let Some(&offset) = descriptor.examined_offsets.get(encoded.rows - 1) else {
                        return Err(StateInspectionRejection::ReplyTooLarge);
                    };
                    let Some(next) = offset.checked_add(1) else {
                        return Err(StateInspectionRejection::ReplyTooLarge);
                    };
                    next
                } else {
                    descriptor.offset
                }
            } else {
                let start = match after {
                    Some((_, offset)) => offset,
                    None => 0,
                };
                let returned = u64::try_from(encoded.rows).assured("bounded row counts fit u64");
                start
                    .checked_add(returned)
                    .ok_or(StateInspectionRejection::ReplyTooLarge)?
            };
            self.position = Some(StateInspectionPosition::Rows {
                unit,
                branch: encoded.last_branch,
                offset: next_offset,
            });
        }
        Ok(())
    }
}

/// The replicas a unit's envelope names: none for a processor that runs on every node, and
/// otherwise the unit's replica nodes other than its owner.
fn unit_replicas(
    node: &ScheduledNode,
    placement: &nervix_models::ScheduledUnit,
    owner: &nervix_models::ClusterNodeName,
) -> Vec<nervix_models::ClusterNodeName> {
    if node.executes_on_every_cluster_node() {
        return Vec::new();
    }
    placement
        .replica_nodes()
        .into_iter()
        .filter(|node| *node != owner)
        .cloned()
        .collect()
}

/// Adds one unit's captured identity to the reply's source fingerprint, length first.
fn digest_unit_identity(
    fingerprint: &mut nervix_crypto::digest::Sha256,
    unit: Unit,
    owner: &nervix_models::ClusterNodeName,
    replicas: &[nervix_models::ClusterNodeName],
    origin: &StateInspectionOrigin,
) {
    let identity = serde_json::to_vec(&(unit, owner, replicas, origin))
        .assured("captured identities are JSON values");
    fingerprint.update(
        &u64::try_from(identity.len())
            .assured("a bounded identity fits u64")
            .to_be_bytes(),
    );
    fingerprint.update(&identity);
}

/// Whether a continuation that opened for this read was issued under the state it reads now: the
/// same schema and control revision, at a unit the processor still has. The seal already bound it
/// to the domain, the processor, the table, and the `WHERE` condition.
fn cursor_reads_this_state(
    cursor: &StateInspectionCursor,
    scheduled: &NodeSchedule,
    revision: u64,
) -> bool {
    let (StateInspectionPosition::AfterUnit(unit) | StateInspectionPosition::Rows { unit, .. }) =
        &cursor.position;
    cursor.schema == scheduled.node.schema_fingerprint
        && cursor.control_revision == revision
        && scheduled.placement.unit(*unit).is_some()
}

/// One section of an owner's page projected into its complete fields: the columns of its returned
/// rows in that field order.
pub(in crate::application) struct OwnerSection {
    section: ProcessorStateSection,
    fields: Vec<SchemaField>,
    rows: u64,
    /// The section's returned rows, in row order across the batches they arrived in; empty when
    /// the page returned none of them.
    batches: Vec<RecordBatch>,
}

/// A run of consecutive returned rows of one section and one branch, in the unit's row order.
pub(in crate::application) struct OwnerRun {
    section: ProcessorStateSection,
    branch: Option<BranchKey>,
    rows: usize,
}

/// One owner page as the coordinator encodes it, whether it was read here or received.
pub(in crate::application) struct OwnerPage {
    descriptor: ProcessorStatePageDescriptor,
    runs: Vec<OwnerRun>,
    sections: Vec<OwnerSection>,
    /// Retains the published reader's allocation admission through projection and encoding, with
    /// what a page read for another node set aside for its reply.
    memory: Option<crate::runtime::ProcessorStatePageMemory>,
}

impl SessionServiceImpl {
    /// The layout of `processor`'s sections. An inferencer's is charged to `class`, taken through
    /// `executor`.
    async fn prepared_processor_layout(
        &self,
        executor: &nervix_execution::Executor,
        class: nervix_execution::MemoryClass,
        schedule: ClusterSchedule,
        domain: &DomainName,
        processor: &NodeRef,
    ) -> Result<ProcessorLayout, StateInspectionRejection> {
        match processor.kind {
            ModelKind::Inferencer => {
                inferencer::prepare(executor, class, schedule, domain, processor).await
            }
            ModelKind::Deduplicator | ModelKind::WindowProcessor => {
                let charge = executor.charge_nothing(nervix_execution::MemoryClass::Bulk);
                let domain = domain.clone();
                let processor = processor.clone();
                executor
                    .run(
                        nervix_execution::CpuForm::Inline,
                        charge,
                        move |_charge, cancellation| {
                            cancellation.check().map_err(|error| {
                                inspection_refusal(error, StateInspectionRejection::Deadline)
                            })?;
                            let domain = schedule
                                .domain(&domain)
                                .ok_or(StateInspectionRejection::UnknownEntity)?;
                            processor_layout(domain, &processor)
                        },
                    )
                    .await
                    .map_err(|error| {
                        inspection_refusal(error, StateInspectionRejection::NotReady)
                    })?
            }
            _ => {
                let domain = schedule
                    .domain(domain)
                    .ok_or(StateInspectionRejection::UnknownEntity)?;
                processor_layout(domain, processor)
            }
        }
    }
    pub(in crate::application) async fn show_processor_state(
        &self,
        domain: &DomainName,
        show: ShowProcessorState,
    ) -> CommandResult {
        let node = inspected_node(&show.processor);
        let entity = DomainNodeRef::node_in(domain.clone(), node.kind, node.identifier);
        let settings = self.inner.runtime.state_inspection_settings();
        let deadline = nervix_primitives::time::Instant::now()
            .checked_add(*settings.read_timeout.value())
            .assured("the inspection read deadline is a bounded setting");
        let result = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout_at(
                deadline,
                self.inspect_processor_state(domain, &show, deadline),
            )
        )
        .await;
        let state = StateInspection {
            entity: entity.into(),
            result: match result {
                Ok(Ok(table)) => StateInspectionResult::Table(table),
                Ok(Err(refusal)) => StateInspectionResult::Rejected(refusal),
                Err(_) => {
                    StateInspectionResult::Rejected(StateInspectionRejection::Deadline.into())
                }
            },
        };
        rendered_inspection(state, show.format, &self.inner.session_limits)
    }

    /// The plan of a read, whose layout the read keeps from one unit's page to the next: what it
    /// keeps is charged to the state-read class, taken through `executor`.
    async fn processor_inspection_plan(
        &self,
        executor: &nervix_execution::Executor,
        domain: &DomainName,
        show: &ShowProcessorState,
        deadline: nervix_primitives::time::Instant,
    ) -> Result<ProcessorInspectionPlan, StateInspectionRefusal> {
        let processor = inspected_node(&show.processor);
        let state = self.inner.consensus.current_runtime_state().await;
        let udf_signatures = match state.schedule.domain(domain) {
            Some(scheduled) => domain_udf_signatures(&scheduled.schedule),
            None => Default::default(),
        };
        let layout = self
            .prepared_processor_layout(
                executor,
                nervix_execution::MemoryClass::StateRead,
                state.schedule,
                domain,
                &processor,
            )
            .await
            .map_err(StateInspectionRefusal::new)?;
        let inferencer_tensors = if processor.kind == ModelKind::Inferencer {
            layout
                .sections
                .iter()
                .filter(|section| matches!(section.section, ProcessorStateSection::Tensor(_)))
                .count()
        } else {
            0
        };
        let Some(section) = ProcessorStateSection::from_table_name(
            processor.kind,
            show.table.as_str(),
            inferencer_tensors,
        ) else {
            return Err(StateInspectionRefusal::with_detail(
                StateInspectionRejection::UnknownTable,
                unknown_table_detail(processor.kind, &show.table, inferencer_tensors),
            ));
        };
        let section_layout = layout
            .sections
            .iter()
            .find(|entry| entry.section == section)
            .ok_or_else(|| StateInspectionRefusal::new(StateInspectionRejection::NotReady))?;
        let parametrization = layout
            .scheduled
            .node
            .resolved_parametrization
            .as_ref()
            .ok_or_else(|| StateInspectionRefusal::new(StateInspectionRejection::NotReady))?;
        let (parametrized, branch_fields, row_parametrization) = match parametrization {
            ResolvedParametrization::Unparametrized => (false, Vec::new(), None),
            ResolvedParametrization::Parametrized {
                parametrizer,
                schema,
                ..
            }
            | ResolvedParametrization::AwaitingTopology {
                parametrizer,
                schema,
            } => {
                let row_param =
                    RowParametrization::new(parametrizer.clone(), schema.fields.clone()).map_err(
                        |error| {
                            StateInspectionRefusal::new(inspection_refusal(
                                error,
                                StateInspectionRejection::NotReady,
                            ))
                        },
                    )?;
                (true, schema.fields.clone(), Some(row_param))
            }
        };
        if let Some(where_clause) = &show.where_clause {
            validate_state_table_where(
                where_clause,
                parametrized,
                &branch_fields,
                &section_layout.complete_fields,
                udf_signatures,
            )?;
        }
        let lookup = plan_direct_lookup(
            show.where_clause.as_ref(),
            parametrization,
            layout.moving_partitions.is_some(),
        );
        let selection = lookup.owner_selection(parametrized);
        let columns = state_table_columns(
            parametrized,
            &branch_fields,
            &section_layout.complete_fields,
        );
        let limits = self.inner.session_limits;
        let settings = self.inner.runtime.state_inspection_settings();
        let rows = match &show.page {
            Some(page) => usize::try_from(page.limit.get()).map_err(|error| {
                StateInspectionRefusal::new(inspection_refusal(
                    error,
                    StateInspectionRejection::InvalidLimit,
                ))
            })?,
            None => settings
                .max_rows
                .value()
                .get()
                .min(limits.collection_entries()),
        };
        if rows > settings.max_rows.value().get() || rows > limits.collection_entries() {
            return Err(StateInspectionRefusal::new(
                StateInspectionRejection::InvalidLimit,
            ));
        }
        let token = match &show.page {
            Some(page) => page.after.as_deref(),
            None => None,
        };
        let secret = self.inner.consensus.continuation_secret();
        let where_canonical = show
            .where_clause
            .as_ref()
            .map(|expr| {
                expression_to_plexus(expr).map_err(|error| {
                    StateInspectionRefusal::new(inspection_refusal(
                        error,
                        StateInspectionRejection::InvalidCondition,
                    ))
                })
            })
            .transpose()?;
        let scope = ContinuationScope::for_table(
            InspectedState::Processor,
            domain.clone(),
            processor.clone(),
            selection,
            show.table.clone(),
            where_canonical,
        );
        let cursor = match token {
            Some(token) => Some(
                self.open_continuation::<StateInspectionCursor>(
                    secret.as_ref(),
                    &scope,
                    token,
                    limits.string_bytes(),
                )
                .map_err(StateInspectionRefusal::new)?,
            ),
            None => None,
        };
        if let Some(cursor) = &cursor
            && !cursor_reads_this_state(cursor, &layout.scheduled, state.revision)
        {
            return Err(StateInspectionRefusal::new(
                StateInspectionRejection::StaleContinuation,
            ));
        }
        Ok(ProcessorInspectionPlan {
            domain: domain.clone(),
            processor,
            table: show.table.clone(),
            section,
            where_clause: show.where_clause.clone(),
            lookup,
            columns,
            layout,
            control_revision: state.revision,
            parametrization: row_parametrization,
            selection,
            rows,
            cursor,
            secret,
            continuation_scope: scope,
            limits,
            deadline,
        })
    }

    async fn inspect_processor_state(
        &self,
        domain: &DomainName,
        show: &ShowProcessorState,
        deadline: nervix_primitives::time::Instant,
    ) -> Result<StateTablePage, StateInspectionRefusal> {
        let executor = self.inner.runtime.inspection_executor();
        // Validate table name and WHERE condition once before entering memory retries or
        // contacting any owner so typed refusals carry full detail.
        let initial_plan = self
            .processor_inspection_plan(executor, domain, show, deadline)
            .await?;
        if initial_plan.lookup.is_empty() && initial_plan.cursor.is_none() {
            return Ok(StateTablePage {
                table: initial_plan.table,
                columns: initial_plan.columns,
                frames: Vec::new(),
                rows: 0,
                continuation: None,
            });
        }
        drop(initial_plan);
        within_read_memory(executor, |memory| {
            self.read_processor_state(memory, domain, show, deadline)
        })
        .await
        .map_err(StateInspectionRefusal::new)
    }

    /// One attempt at a whole read, within `memory`.
    async fn read_processor_state(
        &self,
        memory: ReadMemory,
        domain: &DomainName,
        show: &ShowProcessorState,
        deadline: nervix_primitives::time::Instant,
    ) -> Result<ReadAttempt<StateTablePage>, StateInspectionRejection> {
        let ReadMemory { pages, census } = memory;
        let plan = self
            .processor_inspection_plan(&pages, domain, show, deadline)
            .await
            .map_err(|refusal| refusal.reason)?;
        let incarnations = self.live_node_incarnations().await;
        let captured = self
            .capture_partition_inspection(&pages, census, &plan, &incarnations)
            .await?;
        match captured {
            partition::CensusCapture::Captured(partitions) => {
                let page = self
                    .read_processor_units(&pages, plan, partitions, &incarnations)
                    .await?;
                Ok(ReadAttempt::Finished(page))
            }
            partition::CensusCapture::Short { needed } => Ok(ReadAttempt::CensusShort { needed }),
        }
    }

    /// The page of the units `plan` selects, read one after another up to the reply's bounds, each
    /// without the copies of a moving branch `partitions` finds elsewhere. The pages this node
    /// serves itself take their charges through `pages`.
    async fn read_processor_units(
        &self,
        pages: &nervix_execution::Executor,
        plan: ProcessorInspectionPlan,
        partitions: Option<partition::PartitionInspection>,
        incarnations: &BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
    ) -> Result<StateTablePage, StateInspectionRejection> {
        let local = self.inner.consensus.local_node_id();
        let scheduled = &plan.layout.scheduled;
        let units = &scheduled.placement.units;
        let mut frames = Vec::new();
        let mut returned_rows = 0_u64;
        let mut fingerprint = nervix_crypto::digest::Sha256::new();
        fingerprint.update(b"nervix/state-inspection/processor-owners");
        fingerprint.update(scheduled.node.schema_fingerprint.as_digest());
        let mut budget = InspectionBudget {
            rows: plan.rows,
            bytes: plan.limits.transfer_bytes(),
        };
        let mut progress = ReplyProgress {
            closed: false,
            more: false,
            position: plan.cursor.as_ref().map(|cursor| cursor.position.clone()),
        };
        for (&unit, placement) in units {
            if !plan.lookup.partition.matches_unit(unit) {
                continue;
            }
            let owner = inspection_owner(scheduled, unit, local)?;
            let incarnation = incarnations
                .get(&owner)
                .copied()
                .ok_or(StateInspectionRejection::OwnerUnavailable)?;
            let (skip, after) = resume_position(plan.cursor.as_ref(), unit);
            let allowed = budget.allowed_rows(progress.closed, skip);
            let partition_exclusions = match &partitions {
                Some(partitions) => Some(partitions.exclusions(unit)?),
                None => None,
            };
            let request = ReadProcessorStatePage {
                domain: plan.domain.clone(),
                processor: plan.processor.clone(),
                unit,
                control_revision: plan.control_revision,
                schema: scheduled.node.schema_fingerprint,
                selection: plan.selection,
                table: Some(plan.section),
                where_clause: plan.where_clause.clone(),
                partition_exclusions,
                after,
                max_rows: u64::try_from(allowed).assured("a row limit fits u64"),
                max_bytes: u32::try_from(budget.bytes).assured("the session byte limit fits u32"),
                preferred_body_bytes: 0,
                remaining: None,
                target: ClusterNodeIdentity::new(owner.clone(), incarnation),
            };
            let page = self.processor_unit_page(pages, request, &plan).await?;
            if let Some(partitions) = &partitions {
                partitions.validate(unit, &page.descriptor.partition_catalog)?;
            }
            let replicas = unit_replicas(&scheduled.node, placement, &owner);
            let descriptor = &page.descriptor;
            digest_unit_identity(
                &mut fingerprint,
                unit,
                &owner,
                &replicas,
                &descriptor.origin,
            );
            let mut supplied = 0_usize;
            for run in &page.runs {
                if run.section == plan.section {
                    supplied = supplied
                        .checked_add(run.rows)
                        .assured("a unit page holds at most the rows it was asked for");
                }
            }
            if progress.closed || skip || supplied == 0 {
                let unit_more = descriptor.more;
                progress.passed_without_rows(unit, skip, unit_more);
                continue;
            }
            let descriptor_clone = descriptor.clone();
            let partition = partition_number_of_unit(unit);
            let encoded = self
                .encode_owner_page(&plan, partition, page, budget.bytes)
                .await?;
            budget.spend(&encoded)?;
            let unit_more = encoded.more || encoded.rows < supplied;
            let filtered_supplied = plan.where_clause.is_some().then_some(supplied);
            progress.passed_with_rows(
                unit,
                after,
                &descriptor_clone,
                &encoded,
                filtered_supplied,
                unit_more,
            )?;
            frames.extend(encoded.frames);
            returned_rows = returned_rows
                .checked_add(u64::try_from(encoded.rows).assured("bounded row counts fit u64"))
                .ok_or(StateInspectionRejection::ReplyTooLarge)?;
        }
        let more = progress.more;
        let position = progress.position;
        if more && budget.rows == plan.rows {
            return Err(StateInspectionRejection::ReplyTooLarge);
        }
        let generations = fingerprint.finish();
        if let Some(cursor) = &plan.cursor
            && cursor.generations != generations
        {
            return Err(StateInspectionRejection::StaleContinuation);
        }
        let continuation = if more {
            let cursor = StateInspectionCursor {
                schema: plan.layout.scheduled.node.schema_fingerprint,
                control_revision: plan.control_revision,
                generations,
                position: position.ok_or(StateInspectionRejection::ReplyTooLarge)?,
            };
            Some(
                self.seal_continuation(
                    plan.secret.as_ref(),
                    &plan.continuation_scope,
                    &cursor,
                    plan.limits.string_bytes(),
                )
                .await?,
            )
        } else {
            None
        };
        Ok(StateTablePage {
            table: plan.table,
            columns: plan.columns,
            frames,
            rows: returned_rows,
            continuation,
        })
    }

    /// One unit's owner page: read here when this node owns the unit, its charges taken through
    /// `pages`, otherwise received from the owner through the bounded page operation.
    async fn processor_unit_page(
        &self,
        pages: &nervix_execution::Executor,
        mut request: ReadProcessorStatePage,
        plan: &ProcessorInspectionPlan,
    ) -> Result<OwnerPage, StateInspectionRejection> {
        if request.target.node_id() == self.inner.consensus.local_node_id() {
            return self
                .native_processor_state_page(pages, request, PageReply::Local)
                .await;
        }
        if request.max_rows != 0 {
            request.preferred_body_bytes =
                PageReply::preferred_body_bytes(self.inner.runtime.inspection_executor());
        }
        let read_deadline = plan.deadline;
        request.remaining =
            Some(read_deadline.saturating_duration_since(nervix_primitives::time::Instant::now()));
        let target = request.target.clone();
        let stream = match self
            .inner
            .interconnect
            .request_stream_by(
                request.target.node_id(),
                request.clone(),
                nervix_interconnect::ExchangeDeadline::Caller(read_deadline),
            )
            .await
        {
            Ok(stream) => stream,
            Err(error) => {
                return Err(inspection_refusal(
                    error,
                    StateInspectionRejection::OwnerUnavailable,
                ));
            }
        };
        let payload: Vec<(ProcessorStateSection, Vec<SchemaField>)> = match request.table {
            Some(table) => plan
                .layout
                .sections
                .iter()
                .filter(|section| section.section == table)
                .map(|section| (section.section, section.payload.clone()))
                .collect(),
            None => Vec::new(),
        };
        let received: ReceivedProcessorPage = match receive_processor_page(
            self.inner.runtime.inspection_executor(),
            stream,
            &request,
            &payload,
            Some(read_deadline),
        )
        .await
        {
            Ok(page) => page?,
            Err(error) => {
                return Err(inspection_refusal(
                    error,
                    StateInspectionRejection::OwnerUnavailable,
                ));
            }
        };
        if received.descriptor.origin.node != target {
            return Err(StateInspectionRejection::OwnerUnavailable);
        }
        let mut runs = Vec::with_capacity(received.descriptor.runs.len());
        for run in &received.descriptor.runs {
            let branch = BranchKey::from_remote_key(run.branch.clone()).map_err(|error| {
                inspection_refusal(error, StateInspectionRejection::OwnerUnavailable)
            })?;
            let rows = usize::try_from(run.rows).map_err(|error| {
                inspection_refusal(error, StateInspectionRejection::OwnerUnavailable)
            })?;
            runs.push(OwnerRun {
                section: run.section,
                branch,
                rows,
            });
        }
        let sections = received
            .sections
            .into_iter()
            .map(|section| OwnerSection {
                section: section.section,
                fields: section.fields,
                rows: section.rows,
                batches: section.batches,
            })
            .collect();
        Ok(OwnerPage {
            descriptor: received.descriptor,
            runs,
            sections,
            memory: received.memory,
        })
    }

    /// Writes an owner page's returned rows into flat Row frames, in the unit's row order, within
    /// the reply's remaining bytes.
    async fn encode_owner_page(
        &self,
        plan: &ProcessorInspectionPlan,
        partition: u32,
        page: OwnerPage,
        byte_limit: usize,
    ) -> Result<EncodedOwnerPage, StateInspectionRejection> {
        let parametrization = plan.parametrization.clone();
        let limits = plan.limits;
        let section = plan.section;
        let executor = self.inner.runtime.inspection_executor();
        let admission = executor.charge_nothing(nervix_execution::MemoryClass::Bulk);
        executor
            .run(
                nervix_execution::CpuForm::Behind(nervix_execution::CpuSemaphore::Control),
                admission,
                move |_charge, cancellation| {
                    encode_table_page(
                        page,
                        section,
                        partition,
                        parametrization.as_ref(),
                        &limits,
                        byte_limit,
                        cancellation,
                    )
                },
            )
            .await
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::NotReady))?
    }

    /// Reads one page of a local unit's processor state within the allowances it draws every
    /// charge from ([`within_owner_page_shares`]), taken through `executor`, and projects its
    /// columns into the sections' complete fields. `reply` says how the page reaches its reader.
    async fn native_processor_state_page(
        &self,
        executor: &nervix_execution::Executor,
        request: ReadProcessorStatePage,
        reply: PageReply,
    ) -> Result<OwnerPage, StateInspectionRejection> {
        let request = &request;
        let share = reply.initial_share(executor, request.max_rows, u64::from(request.max_bytes));
        let read = within_owner_page_shares(executor, share, |page_executor| async move {
            self.native_processor_state_page_with(&page_executor, request, reply)
                .await
        })
        .await;
        match read {
            Ok(page) => page,
            Err(refusal) => Err(owner_page_refusal(refusal)),
        }
    }

    /// One attempt at this node's page of a processor unit's state, every charge drawn through
    /// `executor`, the page's allowance.
    async fn native_processor_state_page_with(
        &self,
        executor: &nervix_execution::Executor,
        request: &ReadProcessorStatePage,
        reply: PageReply,
    ) -> Result<OwnerPage, StateInspectionRejection> {
        #[cfg(feature = "testing")]
        if request.max_rows == 0 {
            let entity = DomainNodeRef::node_in(
                request.domain.clone(),
                request.processor.kind,
                request.processor.identifier.clone(),
            );
            self.inner
                .runtime
                .fault_injection()
                .pause_state_count_answer_if_armed(entity, request.unit)
                .await;
        }
        let local = ClusterNodeIdentity::new(
            self.inner.consensus.local_node_id().clone(),
            self.inner.cluster.local_incarnation(),
        );
        if request.target != local {
            return Err(StateInspectionRejection::OwnerUnavailable);
        }
        let state = self.inner.consensus.current_runtime_state().await;
        if state.revision != request.control_revision {
            return Err(StateInspectionRejection::StaleContinuation);
        }
        let layout = self
            .prepared_processor_layout(
                executor,
                nervix_execution::MemoryClass::Bulk,
                state.schedule,
                &request.domain,
                &request.processor,
            )
            .await?;
        if layout.scheduled.node.schema_fingerprint != request.schema {
            return Err(StateInspectionRejection::StaleContinuation);
        }
        if !layout
            .scheduled
            .placed()
            .unit_executes_on(request.unit, local.node_id())
        {
            return Err(StateInspectionRejection::OwnerUnavailable);
        }
        let settings = self.inner.runtime.state_inspection_settings();
        let rows = usize::try_from(request.max_rows)
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::InvalidLimit))?
            .min(settings.max_rows.value().get());
        let selected_sections: Vec<SectionLayout> = match request.table {
            Some(table) => {
                let single = layout
                    .sections
                    .iter()
                    .find(|entry| entry.section == table)
                    .cloned()
                    .ok_or(StateInspectionRejection::UnknownTable)?;
                vec![single]
            }
            None => layout.sections.clone(),
        };
        let where_filter = if let Some(where_clause) = &request.where_clause {
            let single = selected_sections
                .first()
                .ok_or(StateInspectionRejection::UnknownTable)?;
            let parametrization = layout
                .scheduled
                .node
                .resolved_parametrization
                .as_ref()
                .ok_or(StateInspectionRejection::NotReady)?;
            let (parametrized, branch_fields) = match parametrization {
                ResolvedParametrization::Unparametrized => (false, Vec::new()),
                ResolvedParametrization::Parametrized { schema, .. }
                | ResolvedParametrization::AwaitingTopology { schema, .. } => {
                    (true, schema.fields.clone())
                }
            };
            let udfs = self.inner.runtime.udf_executor(&request.domain);
            let filter = CompiledStateTableFilter::compile(
                where_clause,
                parametrized,
                &branch_fields,
                &single.complete_fields,
                udfs.as_ref(),
            )
            .map_err(|error| {
                inspection_refusal(error, StateInspectionRejection::InvalidCondition)
            })?;
            let now = self
                .inner
                .runtime
                .state_inspection_domain_time(&request.domain)
                .map_err(|error| inspection_refusal(error, StateInspectionRejection::NotReady))?;
            Some(ProcessorStateTableFilter {
                filter,
                partition: partition_number_of_unit(request.unit),
                now,
            })
        } else {
            None
        };
        let page = match self
            .inner
            .runtime
            .local_processor_state_page(
                executor,
                ProcessorStatePageRead {
                    domain: &request.domain,
                    processor: &request.processor,
                    unit: request.unit,
                    selection: ProcessorStateSelection {
                        branch: request.selection,
                        partition_exclusions: request.partition_exclusions.clone(),
                    },
                    table: request.table,
                    where_filter,
                    after: request.after,
                    bounds: ProcessorStatePageBounds {
                        rows,
                        bytes: u64::from(request.max_bytes).min(
                            u64::try_from(SessionLimits::DEFAULT.transfer_bytes())
                                .assured("session limits fit u64"),
                        ),
                        reply,
                    },
                },
            )
            .await
        {
            Ok(page) => page,
            Err(error) => {
                let reason = StateInspectionRejection::from(error.current_context());
                return Err(inspection_refusal(error, reason));
            }
        };
        let sections = if request.max_rows == 0 && request.table.is_none() {
            Vec::new()
        } else {
            let admission = executor.charge_nothing(nervix_execution::MemoryClass::Bulk);
            let sections_layout = selected_sections;
            let page_sections = page.sections;
            executor
                .run(
                    nervix_execution::CpuForm::Inline,
                    admission,
                    move |_charge, cancellation| {
                        project_sections(&sections_layout, page_sections, cancellation)
                    },
                )
                .await
                .map_err(|error| inspection_refusal(error, StateInspectionRejection::NotReady))??
        };
        let mut runs = Vec::with_capacity(page.runs.len());
        let mut transfer_runs = Vec::with_capacity(page.runs.len());
        for run in page.runs {
            transfer_runs.push(ProcessorStateRunTransfer {
                section: run.section,
                branch: BranchKey::to_remote_key(&run.branch),
                rows: u64::try_from(run.rows).assured("a bounded row count fits u64"),
            });
            runs.push(OwnerRun {
                section: run.section,
                branch: run.branch,
                rows: run.rows,
            });
        }
        let descriptor = ProcessorStatePageDescriptor {
            partition_catalog: page.partition_catalog,
            origin: StateInspectionOrigin {
                node: local,
                fingerprint: page.fingerprint,
                generation: page.generation,
                revision: state.revision,
                stage: StateInspectionStage::Live,
            },
            counts: page.counts,
            offset: page.offset,
            last_branch: page.last_branch,
            more: page.more,
            examined_offsets: page.examined_offsets,
            runs: transfer_runs,
            sections: sections
                .iter()
                .map(|section| ProcessorStateSectionTransfer {
                    section: section.section,
                    rows: section.rows,
                    fields: section.fields.clone(),
                    bodies: Vec::new(),
                })
                .collect(),
        };
        Ok(OwnerPage {
            descriptor,
            runs,
            sections,
            memory: page.memory,
        })
    }

    /// Answer the processor state pages other nodes request from this one.
    pub(in crate::application) fn register_processor_inspection_interconnect_handler(
        &self,
    ) -> error_stack::Result<(), AppError> {
        let processor_inspection_service = self.clone();
        self.inner
            .interconnect
            .register_stream_handler::<nervix_interconnect::ReadProcessorStatePage, _, _>(
                move |_context, request| {
                    let service = processor_inspection_service.clone();
                    async move { service.stream_processor_inspection_page(request).await }
                },
            )
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        Ok(())
    }

    pub(in crate::application) async fn stream_processor_inspection_page(
        &self,
        request: ReadProcessorStatePage,
    ) -> Result<StreamingResponse, Report<StreamHandlerError>> {
        let max_bytes = u64::from(request.max_bytes).min(
            u64::try_from(SessionLimits::DEFAULT.transfer_bytes())
                .assured("session limits fit u64"),
        );
        let executor = self.inner.runtime.inspection_executor();
        // The page travels to another node, so admitting its rows also sets aside its reply. The
        // read and its stream are one attempt within the page's allowances: the stream encodes
        // while the page holds its charges, so both draw from the shares.
        let reply = PageReply::remote(executor, request.preferred_body_bytes);
        let share = reply.initial_share(executor, request.max_rows, max_bytes);
        let request = &request;
        let page = within_owner_page_shares(executor, share, |page_executor| async move {
            let read = self
                .native_processor_state_page_with(&page_executor, request, reply)
                .await;
            let mut memory = None;
            let result = match read {
                Ok(page) => {
                    memory = page.memory;
                    Ok((
                        page.descriptor,
                        page.sections
                            .into_iter()
                            .map(|section| ProcessorPageSection {
                                batches: section.batches,
                            })
                            .collect::<Vec<_>>(),
                    ))
                }
                Err(reason) => Err(reason),
            };
            stream_processor_page(&page_executor, result, max_bytes, memory).await
        });
        // The page ends when its caller stops waiting for it, and only then: a read with a
        // deadline sends what remains of it, and a count with none waits as long as this node lives.
        let answered = match request.remaining {
            Some(remaining) => {
                nervix_primitives::declare_timer!(
                    deadline,
                    "Bounds the wait by the operation's deadline",
                    timeout(remaining, page)
                )
                .await
            }
            None => Ok(page.await),
        };
        let refusal = match answered {
            Ok(Ok(streamed)) => return streamed,
            Ok(Err(refusal)) => owner_page_refusal(refusal),
            Err(_) => StateInspectionRejection::Deadline,
        };
        stream_processor_page(executor, Err(refusal), max_bytes, None).await
    }

    /// One part per unit of a deduplicator, window processor, reorderer or correlator: its
    /// `branches:`, `rows:` or `keys:` and `state bytes:` lines, read from its owner without
    /// returning any row. Each unit's owner is asked at once and waited for with no limit of its
    /// own, so a slow owner that is alive costs time, never its counts; a unit whose owner is gone
    /// reports the typed refusal, once liveness or membership says so.
    pub(super) async fn processor_unit_summaries(
        &self,
        domain: &DomainName,
        processor: NodeRef,
        scheduled: &NodeSchedule,
    ) -> Vec<PendingPart<'_>> {
        let state = self.inner.consensus.current_runtime_state().await;
        let incarnations = self.live_node_incarnations().await;
        let local = self.inner.consensus.local_node_id().clone();
        let partitioned = scheduled.placement.is_partitioned();
        let label = if processor.kind == ModelKind::Deduplicator {
            "keys"
        } else {
            "rows"
        };
        let mut parts: Vec<PendingPart<'_>> = Vec::new();
        for &unit in scheduled.placement.units.keys() {
            let prefix = if partitioned {
                format!("{} ", unit.label_suffix().trim_start())
            } else {
                String::new()
            };
            let owner = inspection_owner(scheduled, unit, &local);
            let request = match &owner {
                Ok(owner) => match incarnations.get(owner).copied() {
                    Some(incarnation) => Ok(ReadProcessorStatePage {
                        domain: domain.clone(),
                        processor: processor.clone(),
                        unit,
                        control_revision: state.revision,
                        schema: scheduled.node.schema_fingerprint,
                        selection: StateInspectionBranchSelection::All,
                        table: None,
                        where_clause: None,
                        partition_exclusions: None,
                        after: None,
                        max_rows: 0,
                        max_bytes: 0,
                        preferred_body_bytes: 0,
                        remaining: None,
                        target: ClusterNodeIdentity::new(owner.clone(), incarnation),
                    }),
                    None => Err(StateInspectionRejection::OwnerUnavailable),
                },
                Err(reason) => Err(*reason),
            };
            let owner = owner.ok();
            parts.push(Box::pin(async move {
                let counts = match request {
                    Ok(request) => self.processor_unit_counts(request).await,
                    Err(reason) => Err(reason),
                };
                let mut lines = Vec::new();
                let result = match counts {
                    Ok(counts) => {
                        lines.push(format!("{prefix}branches: {}", counts.branches));
                        lines.push(format!("{prefix}{label}: {}", counts.rows));
                        lines.push(format!("{prefix}state bytes: {}", counts.bytes));
                        super::inspection_pages::append_resident_memory(
                            &mut lines,
                            &prefix,
                            counts.resident_memory,
                        );
                        DescribeUnitResult::Counts(counts)
                    }
                    Err(reason) => {
                        for line in ["branches", label, "state bytes"] {
                            lines
                                .push(format!("{prefix}{line}: unavailable ({})", reason.as_ref()));
                        }
                        DescribeUnitResult::Refused(reason)
                    }
                };
                SummaryPart::Unit(UnitSummary {
                    unit,
                    owner,
                    result,
                    lines,
                })
            }));
        }
        parts
    }

    async fn processor_unit_counts(
        &self,
        request: ReadProcessorStatePage,
    ) -> Result<StateInspectionCounts, StateInspectionRejection> {
        if request.target.node_id() == self.inner.consensus.local_node_id() {
            let executor = self.inner.runtime.inspection_executor();
            let page = self
                .native_processor_state_page(executor, request, PageReply::Local)
                .await?;
            return Ok(page.descriptor.counts);
        }
        // A count waits for its owner for as long as the owner lives: liveness and membership end
        // the exchange when the owner is gone, and nothing else does.
        let stream = self
            .inner
            .interconnect
            .request_stream(request.target.node_id(), request.clone())
            .await
            .map_err(|error| {
                inspection_refusal(error, StateInspectionRejection::OwnerUnavailable)
            })?;
        let received = receive_processor_page(
            self.inner.runtime.inspection_executor(),
            stream,
            &request,
            &[],
            None,
        )
        .await
        .map_err(|error| inspection_refusal(error, StateInspectionRejection::OwnerUnavailable))??;
        Ok(received.descriptor.counts)
    }
}

/// The typed refusal an inspection reports when a unit's owner could not read its page. A
/// continuation position the unit's state no longer holds is stale. A unit task this node no
/// longer runs, or a branch task that could not answer, leaves the owner unavailable. A processor
/// still restoring its branches, or a page the node could not admit or gather, is not ready yet.
impl From<&ProcessorStatePageError> for StateInspectionRejection {
    fn from(error: &ProcessorStatePageError) -> Self {
        match error {
            ProcessorStatePageError::Position => Self::StaleContinuation,
            ProcessorStatePageError::Unavailable | ProcessorStatePageError::Branch => {
                Self::OwnerUnavailable
            }
            ProcessorStatePageError::Unrestored
            | ProcessorStatePageError::Admission
            | ProcessorStatePageError::Columns
            | ProcessorStatePageError::Filter => Self::NotReady,
            ProcessorStatePageError::TooLarge => Self::ReplyTooLarge,
        }
    }
}

/// Projects a data-plane page's columns into each section's complete fields, appending the
/// owner's columns with the types its programs produce.
fn project_sections(
    layout: &[SectionLayout],
    sections: Vec<crate::runtime::ProcessorStateSectionColumns>,
    cancellation: &nervix_execution::Cancellation,
) -> Result<Vec<OwnerSection>, StateInspectionRejection> {
    if layout.len() != sections.len() {
        return Err(StateInspectionRejection::NotReady);
    }
    let mut projected = Vec::with_capacity(sections.len());
    for (layout, section) in layout.iter().zip(sections) {
        cancellation
            .check()
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::Deadline))?;
        if layout.section != section.section {
            return Err(StateInspectionRejection::NotReady);
        }
        let returned = match section.payload.first() {
            Some(column) => column.len(),
            None => match section.appended.first() {
                Some(column) => column.len(),
                None => 0,
            },
        };
        if returned == 0 {
            // Nothing of this section was returned: the page carries only its complete count.
            projected.push(OwnerSection {
                section: section.section,
                fields: Vec::new(),
                rows: section.rows,
                batches: Vec::new(),
            });
            continue;
        }
        let mut key_types = Vec::with_capacity(section.key_fields.len());
        for field in &section.key_fields {
            let ty = crate::runtime_schema::parse_as_type_from_arrow(field.data_type())
                .map_err(|error| inspection_refusal(error, StateInspectionRejection::NotReady))?;
            key_types.push((ty, field.is_nullable()));
        }
        let fields = section_fields(layout, &key_types, cancellation)?;
        let mut columns = section.payload;
        columns.extend(section.appended);
        let schema = nervix_primitives::sync::StdArc::new(SchemaField::arrow_schema(&fields));
        let batch = RecordBatch::try_new(schema, columns)
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::NotReady))?;
        projected.push(OwnerSection {
            section: section.section,
            fields,
            rows: section.rows,
            batches: vec![batch],
        });
    }
    Ok(projected)
}

/// One unit's encoded flat table rows and what they consumed of the reply.
struct EncodedOwnerPage {
    frames: Vec<StateRowFrame>,
    rows: usize,
    bytes: usize,
    more: bool,
    last_branch: Option<BranchKeyFingerprint>,
}

/// Writes the page's returned rows of `target_section` into one flat unparametrized Row frame
/// each, in the unit's row order, stopping at the first row whose frame no longer fits the reply.
fn encode_table_page(
    page: OwnerPage,
    target_section: ProcessorStateSection,
    partition: u32,
    parametrization: Option<&RowParametrization>,
    limits: &SessionLimits,
    byte_limit: usize,
    cancellation: &nervix_execution::Cancellation,
) -> Result<EncodedOwnerPage, StateInspectionRejection> {
    let OwnerPage {
        descriptor,
        runs,
        sections,
        memory: _memory,
    } = page;
    let Some(section) = sections
        .iter()
        .find(|section| section.section == target_section)
    else {
        return Err(StateInspectionRejection::NotReady);
    };
    let schema = RowSchema {
        fields: section.fields.clone(),
        parametrization: None,
    };
    let mut section_rows = SectionRows::new(&schema, &section.batches)?;
    let mut frames = Vec::new();
    let mut frame_bytes = 0_usize;
    let mut rows = 0_usize;
    let mut last_branch = None;
    let mut full = false;
    'runs: for run in &runs {
        if run.section != target_section {
            continue;
        }
        let key = &run.branch;
        for _ in 0..run.rows {
            cancellation
                .check()
                .map_err(|error| inspection_refusal(error, StateInspectionRejection::Deadline))?;
            let Some((columns, row)) = section_rows.next() else {
                return Err(StateInspectionRejection::NotReady);
            };
            if let (Some(parametrization), Some(key)) = (parametrization, key) {
                key.conform_to(parametrization.fields()).map_err(|error| {
                    inspection_refusal(error, StateInspectionRejection::NotReady)
                })?;
            } else if parametrization.is_some() != key.is_some() {
                return Err(StateInspectionRejection::NotReady);
            }
            let mut encoder = StateRowsEncoder::unparametrized(limits);
            encoder
                .push_row(|writer| {
                    if let (Some(parametrization), Some(key)) = (parametrization, key) {
                        writer.push_u32(partition)?;
                        for field in parametrization.fields() {
                            if field.sensitive {
                                writer.push_redacted()?;
                            } else {
                                let value = key
                                    .field_value(field.name.as_str())
                                    .verified("the branch key conforms to its declared fields");
                                write_runtime_value(value, writer)?;
                            }
                        }
                    }
                    columns.write_row(row, writer)
                })
                .map_err(|error| {
                    inspection_refusal(error, StateInspectionRejection::ReplyTooLarge)
                })?;
            let frame = encoder.finish(limits).map_err(|error| {
                inspection_refusal(error, StateInspectionRejection::ReplyTooLarge)
            })?;
            let Some(total) = frame_bytes
                .checked_add(frame.bytes().len())
                .filter(|&bytes| bytes <= byte_limit)
            else {
                full = true;
                break 'runs;
            };
            frame_bytes = total;
            frames.push(frame);
            section_rows.advance();
            rows = rows
                .checked_add(1)
                .assured("a page's rows are counted by addressable batches");
            last_branch = key.as_ref().map(BranchKey::fingerprint);
        }
    }
    Ok(EncodedOwnerPage {
        frames,
        rows,
        bytes: frame_bytes,
        more: descriptor.more || full,
        last_branch,
    })
}

/// One section's returned rows in Row presentation, in the batches they arrived in, read in
/// order.
struct SectionRows<'a> {
    batches: Vec<SectionBatch<'a>>,
    /// The batch holding the section's next row, and that row's index in it.
    batch: usize,
    row: usize,
}

/// One batch of a section's returned rows and how many rows it holds.
struct SectionBatch<'a> {
    columns: ArrowRowBatch<'a>,
    rows: usize,
}

impl<'a> SectionRows<'a> {
    fn new(
        schema: &'a RowSchema,
        batches: &'a [RecordBatch],
    ) -> Result<Self, StateInspectionRejection> {
        let mut presented = Vec::with_capacity(batches.len());
        for batch in batches {
            let columns = ArrowRowBatch::new(schema, batch)
                .map_err(|error| inspection_refusal(error, StateInspectionRejection::NotReady))?;
            presented.push(SectionBatch {
                columns,
                rows: batch.num_rows(),
            });
        }
        Ok(Self {
            batches: presented,
            batch: 0,
            row: 0,
        })
    }

    /// The section's next row, as its batch's columns and its index there, moving on to the next
    /// batch once one is written out; `None` once every returned row is written.
    fn next(&mut self) -> Option<(&ArrowRowBatch<'a>, usize)> {
        loop {
            let current = self.batches.get(self.batch)?;
            if self.row < current.rows {
                break;
            }
            self.batch = self
                .batch
                .checked_add(1)
                .assured("a section holds fewer batches than usize::MAX");
            self.row = 0;
        }
        let current = self
            .batches
            .get(self.batch)
            .verified("the loop above stopped at the batch holding the row");
        Some((&current.columns, self.row))
    }

    /// Records the row [`Self::next`] returned as written.
    fn advance(&mut self) {
        self.row = self
            .row
            .checked_add(1)
            .assured("a section's rows are counted by addressable batches");
    }
}

#[cfg(test)]
#[path = "processor_state_tests.rs"]
mod tests;
