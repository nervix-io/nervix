//! The state tables of stateful processors, and the counts their descriptions show.
//!
//! Layer: control plane.
//! - **Owns.** The columns of every state table of a processor at one committed revision, the
//!   counts of its units a description asks for, and this node's answers to the counts other nodes
//!   ask for.
//! - **Depends on.** The committed schedule, the data plane's counts, the count messages between
//!   nodes and typed outcomes.
//! - **Must not know.** How branch tasks hold, release or match the rows they keep, or how a table
//!   is read.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the boundary declared above")
)]

use std::collections::BTreeSet;

use error_stack::ResultExt as _;
use meticulous::ResultExt as _;
use nervix_execution::ADMISSION_TOKEN_BYTES;
use nervix_interconnect::{CountProcessorState, StateCountsResponse};
use nervix_models::{
    ClusterNodeIdentity, ClusterSchedule, CreateCorrelator, CreateDeduplicator, CreateRelay,
    CreateReorderer, CreateSchema, CreateWindowProcessor, DomainName, DomainSchedule, ModelKind,
    NodeRef, NodeSchedule, NodeUnitRef, ParseAsType, ProcessorStateSection,
    ResolvedParametrization, ScheduledDomain, SchemaField, StateInspectionCounts,
    StateInspectionRejection,
};

use super::{
    describe_stream::{PendingPart, SummaryPart, UnitSummary},
    inspection_pages::{
        InspectionGrowth, deduplicator_key_columns, distinct_field, domain_udf_signatures,
        grow_inspection, inspection_owner, inspection_refusal, owner_page_refusal,
        within_owner_page_shares,
    },
    state_counts::{CountLabels, CountedEntity, CountedUnit},
};
use crate::{
    application::{AppError, session_service::SessionServiceImpl},
    runtime::ProcessorStatePageError,
};

mod inferencer;
pub(super) mod partition;

/// One section of a processor's state: which section it is, the payload fields its rows carry, the
/// complete disambiguated `state` columns for `WHERE` and flat-table presentation, for a reorderer
/// or a correlator side the fields of its key, which its rows carry after every `state` column, and
/// for a window whether each evaluated argument carries sensitive input.
#[derive(Debug, Clone)]
pub(super) struct SectionLayout {
    pub(super) section: ProcessorStateSection,
    payload: Vec<SchemaField>,
    pub(super) complete_fields: Vec<SchemaField>,
    /// The fields of a reorderer's or a correlator side's key, as its key schema declares them:
    /// the table's `ordering_key` or `correlation_key` columns, under their declared names.
    pub(super) key: Vec<SchemaField>,
    sensitive_keys: Vec<bool>,
}

/// The state tables of one processor at one committed revision.
pub(super) struct ProcessorLayout {
    pub(super) scheduled: NodeSchedule,
    pub(super) sections: Vec<SectionLayout>,
    /// What an inferencer's sections are laid out within.
    pub(super) metadata: Option<nervix_execution::Reservation>,
}

/// A section's complete fields, with the columns that follow its payload under names of their own.
fn section_fields(
    layout: &SectionLayout,
    key_types: &[(ParseAsType, bool)],
    cancellation: &nervix_execution::Cancellation,
) -> Result<Vec<SchemaField>, StateInspectionRejection> {
    let mut fields = layout.payload.clone();
    let mut appended = Vec::new();
    match layout.section {
        ProcessorStateSection::Pending => {
            // The route and timing columns; the key's fields are the table's `ordering_key`
            // columns, which keep their declared names apart from these.
            appended.push(("output".to_string(), ParseAsType::U32, false, false));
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
            fields = deduplicator_key_columns(&fields);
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
        | ProcessorStateSection::State => {}
        ProcessorStateSection::Left | ProcessorStateSection::Right => {
            // The timing columns; the key a record waits under is the table's `correlation_key`
            // columns, which keep their declared names apart from these.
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

/// The scheduled processor an inspection names, with the sections its state is read as.
fn processor_layout(
    scheduled: &ScheduledDomain,
    processor: &NodeRef,
) -> Result<ProcessorLayout, StateInspectionRejection> {
    let schedule = &scheduled.schedule;
    let cancellation = nervix_execution::Cancellation::cooperative();
    match processor.kind {
        ModelKind::Reorderer => {
            let reorderer = scheduled
                .scheduled::<CreateReorderer>(processor.identifier.clone())
                .ok_or(StateInspectionRejection::UnknownEntity)?;
            let payload = relay_schema_fields(schedule, reorderer.config.from.relays())?;
            let key_schema = schedule
                .configured::<CreateSchema>(&reorderer.config.order_by.schema)
                .ok_or(StateInspectionRejection::NotReady)?;
            let mut section = SectionLayout {
                section: ProcessorStateSection::Pending,
                payload,
                complete_fields: Vec::new(),
                key: key_schema.fields.clone(),
                sensitive_keys: Vec::new(),
            };
            section.complete_fields = section_fields(&section, &[], &cancellation)?;
            Ok(ProcessorLayout {
                scheduled: reorderer.placed.cloned(),
                metadata: None,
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
            let mut left_section = SectionLayout {
                section: ProcessorStateSection::Left,
                payload: left,
                complete_fields: Vec::new(),
                key: key.clone(),
                sensitive_keys: Vec::new(),
            };
            left_section.complete_fields = section_fields(&left_section, &[], &cancellation)?;
            let mut right_section = SectionLayout {
                section: ProcessorStateSection::Right,
                payload: right,
                complete_fields: Vec::new(),
                key,
                sensitive_keys: Vec::new(),
            };
            right_section.complete_fields = section_fields(&right_section, &[], &cancellation)?;
            Ok(ProcessorLayout {
                scheduled: correlator.placed.cloned(),
                metadata: None,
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
                key: Vec::new(),
                sensitive_keys: Vec::new(),
            };
            section.complete_fields = section_fields(&section, &key_types, &cancellation)?;
            Ok(ProcessorLayout {
                scheduled: deduplicator.placed.cloned(),
                metadata: None,
                sections: vec![section],
            })
        }
        ModelKind::WindowProcessor => window_layout(scheduled, processor),
        _ => Err(StateInspectionRejection::UnknownEntity),
    }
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
        key: Vec::new(),
        sensitive_keys,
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
            key: Vec::new(),
            sensitive_keys: Vec::new(),
        });
    }
    Ok(ProcessorLayout {
        scheduled: window.placed.cloned(),
        metadata: None,
        sections,
    })
}

impl SessionServiceImpl {
    /// The layout of `processor`'s sections. An inferencer's is charged to `class`, taken through
    /// `executor`.
    pub(super) async fn prepared_processor_layout(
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
                let charge = executor.charge_nothing(nervix_execution::MemoryClass::Commands);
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

    /// One part per unit of a deduplicator, window processor, reorderer or correlator: its
    /// `branches:`, `rows:` or `keys:` and `state bytes:` lines, counted by its owner. Each unit's
    /// owner is asked at once, and its answer is waited for with no limit of its own, so a slow
    /// owner that is alive costs time, never its counts. A unit whose owner is gone reports the
    /// typed refusal, once liveness or membership says so.
    pub(super) async fn processor_unit_summaries(
        &self,
        domain: &DomainName,
        processor: NodeRef,
        scheduled: &NodeSchedule,
    ) -> Vec<PendingPart<'_>> {
        let state = self.inner.consensus.current_runtime_state().await;
        let counted = CountedEntity::of(&state, domain, &processor);
        let basis = counted.map(|counted| counted.basis);
        let incarnations = self.live_node_incarnations().await;
        let local = self.inner.consensus.local_node_id();
        let partitioned = scheduled.placement.is_partitioned();
        let rows = if processor.kind == ModelKind::Deduplicator {
            "keys"
        } else {
            "rows"
        };
        let mut parts: Vec<PendingPart<'_>> = Vec::new();
        for unit in scheduled.placement.units.keys().copied() {
            let prefix = if partitioned {
                format!("{} ", unit.label_suffix().trim_start())
            } else {
                String::new()
            };
            let owner = inspection_owner(scheduled, unit, local);
            let request = match (&owner, basis) {
                (Ok(owner), Some(basis)) => match incarnations.get(owner) {
                    Some(incarnation) => Ok(CountProcessorState {
                        domain: domain.clone(),
                        processor: processor.clone(),
                        unit,
                        basis,
                        target: ClusterNodeIdentity::new(owner.clone(), *incarnation),
                    }),
                    None => Err(StateInspectionRejection::OwnerUnavailable),
                },
                (Err(reason), _) => Err(*reason),
                (Ok(_), None) => Err(StateInspectionRejection::UnknownEntity),
            };
            let owner = owner.ok();
            parts.push(Box::pin(async move {
                let counts = match request {
                    Ok(request) => self.processor_unit_counts(request).await,
                    Err(reason) => Err(reason),
                };
                let labels = CountLabels {
                    prefix: &prefix,
                    rows,
                };
                SummaryPart::Unit(UnitSummary::counted(unit, owner, labels, counts))
            }));
        }
        parts
    }

    /// The counts of one unit, from the node that keeps it, once that node has installed the unit.
    async fn processor_unit_counts(
        &self,
        request: CountProcessorState,
    ) -> Result<StateInspectionCounts, StateInspectionRejection> {
        let owners = BTreeSet::from([request.target.node_id().clone()]);
        self.counted_once_installed(&owners, request.basis.control_revision, || {
            self.asked_processor_counts(request.clone())
        })
        .await
    }

    /// The counts of one unit, as the node `request` names answers them.
    async fn asked_processor_counts(
        &self,
        request: CountProcessorState,
    ) -> Result<StateInspectionCounts, StateInspectionRejection> {
        let owner = request.target.node_id().clone();
        if owner == *self.inner.consensus.local_node_id() {
            self.local_processor_counts(request).await
        } else {
            self.remote_counts(&owner, request).await
        }
    }

    /// Counts the state of a processor unit this node runs.
    async fn local_processor_counts(
        &self,
        request: CountProcessorState,
    ) -> Result<StateInspectionCounts, StateInspectionRejection> {
        let CountProcessorState {
            domain,
            processor,
            unit,
            basis,
            target,
        } = &request;
        self.check_counted_unit(CountedUnit {
            domain,
            entity: processor,
            unit: *unit,
            basis,
            target,
        })
        .await?;
        let unit = &NodeUnitRef::new(processor.clone(), *unit);
        let executor = self.inner.runtime.inspection_executor();
        let counted =
            within_owner_page_shares(executor, ADMISSION_TOKEN_BYTES, |share| async move {
                self.inner
                    .runtime
                    .count_processor_state(&share, domain, unit)
                    .await
            })
            .await;
        match counted {
            Ok(Ok(counts)) => Ok(counts),
            Ok(Err(error)) => {
                let reason = StateInspectionRejection::from(error.current_context());
                Err(inspection_refusal(error, reason))
            }
            Err(refusal) => Err(owner_page_refusal(refusal)),
        }
    }

    /// Answers the counts of stateful processors other nodes ask this one for.
    pub(in crate::application) fn register_processor_inspection_interconnect_handler(
        &self,
    ) -> error_stack::Result<(), AppError> {
        let service = self.clone();
        self.inner
            .interconnect
            .register_handler::<CountProcessorState, _, _>(move |_context, request| {
                let service = service.clone();
                async move {
                    StateCountsResponse {
                        result: service.local_processor_counts(request).await,
                    }
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        Ok(())
    }
}

/// The typed refusal an inspection reports when a unit's owner could not read or count its state.
/// A continuation position of another kind of row is stale. A unit task this node no longer runs,
/// or a branch task that could not answer, leaves the owner unavailable. A processor still
/// restoring its branches, a node that has not applied the graph the read was planned under or has
/// yet to get a branch table, or a page the node could not admit or gather, is not ready yet.
impl From<&ProcessorStatePageError> for StateInspectionRejection {
    fn from(error: &ProcessorStatePageError) -> Self {
        match error {
            ProcessorStatePageError::Position => Self::StaleContinuation,
            ProcessorStatePageError::Unavailable | ProcessorStatePageError::Branch => {
                Self::OwnerUnavailable
            }
            ProcessorStatePageError::NoSuchTable => Self::UnknownTable,
            ProcessorStatePageError::Unrestored
            | ProcessorStatePageError::Unlisted
            | ProcessorStatePageError::Unapplied
            | ProcessorStatePageError::Stored
            | ProcessorStatePageError::Admission
            | ProcessorStatePageError::Columns
            | ProcessorStatePageError::Filter => Self::NotReady,
            ProcessorStatePageError::TooLarge => Self::ReplyTooLarge,
        }
    }
}

#[cfg(test)]
#[path = "processor_state_tests.rs"]
mod tests;
