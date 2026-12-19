//! Typed materialized relay inspections coordinated against captured unit owners.
//!
//! Layer: control plane.
//! - **Owns.** Schedule validation, per-unit routing, cursor fencing and bounded inspection assembly.
//! - **Depends on.** Committed vocabulary, native owner pages, shared Row codecs and typed outcomes.
//! - **Must not know.** How materialized rows execute, persist, replicate or are installed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the boundary declared above")
)]

use std::collections::BTreeMap;

use error_stack::{Report, ResultExt as _};
use futures_util::{StreamExt as _, stream::FuturesUnordered};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    DescribeUnitResult, RowParametrization, RowSchema, SessionLimits, StateInspection,
    StateInspectionRefusal, StateInspectionResult, StateRowFrame, StateRowsEncoder,
    StateTableColumn, StateTablePage,
};
use nervix_consensus::ConsensusRuntimeState;
use nervix_interconnect::{
    MaterializedStatePageDescriptor, ReadMaterializedStatePage, StreamHandlerError,
    StreamingResponse,
};
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName, CreateRelay, CreateSchema,
    DomainName, DomainNodeRef, Expression, FieldName, MATERIALIZED_RELAY_STATE_TABLE, ModelKind,
    NodeRef, NodeSchedule, RelayName, ResolvedParametrization, ShowRelayMaterializedState,
    StateInspectionBranchSelection, StateInspectionCounts, StateInspectionOrigin,
    StateInspectionPageRequest, StateInspectionPosition, StateInspectionRejection, Unit, UnitKind,
    expression_to_plexus,
};
use nervix_primitives::{
    stream::wrappers::ReceiverStream,
    sync::mpsc,
    time::{timeout, timeout_at},
};

use super::{
    describe_stream::{StreamedDescribe, SummaryPart, UnitSummary},
    inspection_pages::{
        ReadAttempt, ReadMemory, domain_udf_signatures, inspection_owner, inspection_refusal,
        materialized_record_fields, owner_page_refusal, rendered_inspection, resume_position,
        validate_state_table_where, within_owner_page_shares, within_read_memory,
    },
    processor_state::partition::{CensusCapture, PartitionInspection, RecordedCensus},
    state_table_plan::{
        DirectStateTableLookup, partition_number_of_unit, plan_direct_lookup, state_table_columns,
        unknown_table_detail,
    },
};
use crate::{
    application::{
        AppError,
        command_result::{CommandRecordOutput, CommandResult},
        describe_output::format_relay_describe_output,
        model_mutation::{command_error, command_ok},
        session_service::SessionServiceImpl,
    },
    client_row::{ArrowRowBatch, write_runtime_value},
    runtime::{
        MaterializedGenerationRecord, MaterializedInspectionPage, MaterializedPageReply,
        MaterializedStateCapture, MaterializedStateTableFilter, StatePageReadError,
        state_inspection_exchange::{receive_materialized_page, stream_materialized_page},
        state_table_filter::{CompiledStateTableFilter, StateTableScopes},
    },
    state_inspection_cursor::{ContinuationScope, InspectedState, StateInspectionCursor},
};

/// A channel holds at least one message, even for a relay with no unit to report.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a bounded channel needs room for at least one message; a summary with no unit \
                  sends nothing through it"
    )
)]
const LEAST_CHANNEL_CAPACITY: usize = 1;

fn resume_offset(after: Option<(Option<nervix_models::BranchKeyFingerprint>, u64)>) -> u64 {
    match after {
        Some((_, offset)) => offset,
        None => 0,
    }
}

struct MaterializedPlanRequest<'a> {
    domain: &'a DomainName,
    relay: &'a RelayName,
    table: &'a FieldName,
    where_clause: Option<&'a Expression>,
    page: Option<&'a StateInspectionPageRequest>,
    deadline: Option<nervix_primitives::time::Instant>,
}

struct InspectionPlan {
    domain: DomainName,
    relay: RelayName,
    table: FieldName,
    where_clause: Option<Expression>,
    lookup: DirectStateTableLookup,
    columns: Vec<StateTableColumn>,
    scheduled: NodeSchedule,
    control_revision: u64,
    schema: RowSchema,
    selection: StateInspectionBranchSelection,
    rows: usize,
    cursor: Option<StateInspectionCursor>,
    /// The continuation secret this node applied when the read was planned, which seals the
    /// continuation the read issues.
    secret: Option<nervix_consensus::ContinuationSecret>,
    /// The read a continuation of this plan belongs to.
    continuation_scope: ContinuationScope,
    limits: SessionLimits,
    moving_partitions: Option<nervix_models::ResolvedParametrizerPartitions>,
    /// The read's deadline, which each page's exchange and the owner's capture end at; absent for a
    /// `DESCRIBE` count, which waits for each owner for as long as it lives.
    deadline: Option<nervix_primitives::time::Instant>,
}

impl InspectionPlan {
    fn zero_row_read(
        &self,
        unit: Unit,
        target: ClusterNodeIdentity,
        max_bytes: u64,
    ) -> ReadMaterializedStatePage {
        ReadMaterializedStatePage {
            domain: self.domain.clone(),
            relay: self.relay.clone(),
            unit,
            control_revision: self.control_revision,
            schema: self.scheduled.node.schema_fingerprint,
            selection: self.selection,
            where_clause: None,
            after: None,
            max_rows: 0,
            max_bytes,
            remaining: None,
            target,
        }
    }
}

struct NativeMaterializedCapture {
    descriptor: MaterializedStatePageDescriptor,
    state: MaterializedStateCapture,
}

/// The remaining capacity belongs to the entire reply, across all execution units.
struct InspectionBudget {
    rows: usize,
    bytes: usize,
}

impl InspectionBudget {
    fn allowed_rows(&self, closed: bool, skip: bool) -> usize {
        if closed || skip || self.bytes == 0 {
            0
        } else {
            self.rows
        }
    }
}

enum InspectionUnitRows {
    Local(MaterializedInspectionPage),
    Remote(crate::runtime::state_inspection_exchange::ReceivedMaterializedPage),
}

impl InspectionUnitRows {
    fn records(&self) -> impl Iterator<Item = MaterializedGenerationRecord> + '_ {
        let mut next = 0;
        std::iter::from_fn(move || {
            let record = match self {
                Self::Local(page) => page.generation.records().get(next).cloned(),
                Self::Remote(page) => page.record(next),
            };
            next += usize::from(record.is_some());
            record
        })
    }
    fn len(&self) -> usize {
        match self {
            Self::Local(page) => page.generation.records().len(),
            Self::Remote(page) => page.len(),
        }
    }
}

impl SessionServiceImpl {
    /// Which unit holds each key of a relay whose partitions are moving, grown from `memory`. The
    /// pages it is built from on this node take their charges through `pages`.
    async fn capture_materialized_partition_inspection(
        &self,
        pages: &nervix_execution::Executor,
        memory: Option<nervix_execution::Reservation>,
        plan: &InspectionPlan,
        incarnations: &BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
    ) -> Result<CensusCapture, StateInspectionRejection> {
        let Some(partitions) = plan.moving_partitions else {
            return Ok(CensusCapture::Captured(None));
        };
        let Some(charge) = memory else {
            return Ok(CensusCapture::NOT_ADMITTED);
        };
        let maximum =
            u64::try_from(plan.limits.transfer_bytes()).assured("session byte limits fit u64");
        let mut inspection = PartitionInspection::new(partitions, charge, maximum);
        for unit in plan.scheduled.placement.units.keys() {
            nervix_primitives::task::consume_budget().await;
            let local = self.inner.consensus.local_node_id();
            let owner = inspection_owner(&plan.scheduled, *unit, local)?;
            let incarnation = incarnations
                .get(&owner)
                .copied()
                .ok_or(StateInspectionRejection::OwnerUnavailable)?;
            let read = plan.zero_row_read(
                *unit,
                ClusterNodeIdentity::new(owner.clone(), incarnation),
                maximum,
            );
            let catalog = if &owner == self.inner.consensus.local_node_id() {
                self.materialized_key_catalog(pages, read).await?
            } else {
                let response = self
                    .inner
                    .interconnect
                    .request(
                        &owner,
                        nervix_interconnect::ReadMaterializedKeyCatalog { read },
                    )
                    .await
                    .map_err(|error| {
                        inspection_refusal(error, StateInspectionRejection::OwnerUnavailable)
                    })?;
                response.result?
            };
            match inspection.recorded(*unit, catalog).await? {
                RecordedCensus::Grown(grown) => inspection = grown,
                RecordedCensus::Short { needed } => return Ok(CensusCapture::Short { needed }),
            }
        }
        Ok(CensusCapture::Captured(Some(inspection)))
    }

    pub(in crate::application) async fn show_stream_materialized_state(
        &self,
        domain: &DomainName,
        show: ShowRelayMaterializedState,
    ) -> CommandResult {
        let entity = DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, &show.relay);
        let settings = self.inner.runtime.state_inspection_settings();
        let deadline = nervix_primitives::time::Instant::now()
            .checked_add(*settings.read_timeout.value())
            .assured("the inspection read deadline is a bounded setting");
        let result = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout_at(
                deadline,
                self.inspect_materialized_state(domain, &show, deadline),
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

    /// A materialized relay's description, streamed: what needs no owner at once, then each
    /// unit's counts and the buffer metrics as soon as each is ready. Every unit is asked at once
    /// and waited for with no limit of its own; a unit whose owner is gone reports the typed
    /// refusal, once liveness or membership says so. The final reply holds every unit in order.
    pub(super) async fn describe_materialized_relay(
        &self,
        domain: &DomainName,
        relay: &CreateRelay,
        parametrization: &ResolvedParametrization,
        output: &mut CommandRecordOutput<'_>,
    ) -> CommandResult {
        let state = self.inner.consensus.current_runtime_state().await;
        let identity = NodeRef::new(ModelKind::Relay, relay.name.clone());
        let placed = state
            .schedule
            .domain(domain)
            .and_then(|scheduled| scheduled.node(&identity));
        let scheduled = placed.map(|placed| placed.cloned());
        let scheduled = scheduled.as_ref();
        let head = format_relay_describe_output(relay, parametrization, scheduled);
        let units = match scheduled {
            Some(node) => node.placement.units.keys().copied().collect::<Vec<_>>(),
            None => Vec::new(),
        };
        let unit_count = units.len();
        // Each attempt of the read sends each unit's answer once, so the channel never holds more
        // answers than one attempt has units.
        let (answers, received) = mpsc::channel(unit_count.max(LEAST_CHANNEL_CAPACITY));
        let state = &state;
        let units = &units;
        let read = async move {
            if scheduled.is_some() {
                self.read_materialized_unit_counts(state, domain, &relay.name, units, &answers)
                    .await;
            }
        };
        let metrics = async move {
            let metrics = self
                .describe_metrics_for_scheduled_node(
                    domain,
                    ModelKind::Relay,
                    &relay.name,
                    scheduled,
                )
                .await;
            match metrics {
                Ok(lines) => SummaryPart::Metrics(Ok(lines)),
                Err(failure) => {
                    tracing::debug!(
                        failure = %format_args!("{failure:#}"),
                        "materialized relay buffer metrics unavailable"
                    );
                    SummaryPart::Metrics(Ok(vec!["buffer metrics: unavailable".to_string()]))
                }
            }
        };
        let read = futures_util::stream::once(read).filter_map(|()| std::future::ready(None));
        let parts = futures_util::stream::select(
            ReceiverStream::new(received),
            futures_util::stream::select(read, futures_util::stream::once(metrics)),
        );
        let streamed = StreamedDescribe {
            entity: DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, &relay.name),
            head,
            unit_count,
            parts: Box::pin(parts),
        };
        match streamed.run(output).await {
            Ok(text) => command_ok(text),
            Err(failure) => command_error(format!("{failure:#}")),
        }
    }

    /// Asks every one of `units` for its counts at once and sends each answer as soon as it is
    /// recorded. During a repartition, the owner census keeps counts from including both copies of a
    /// moving branch. A read that runs short of memory starts over and sends its units again; a read
    /// that cannot begin or take its census sends the refusal for every unit.
    async fn read_materialized_unit_counts(
        &self,
        state: &ConsensusRuntimeState,
        domain: &DomainName,
        relay: &RelayName,
        units: &[Unit],
        answers: &mpsc::Sender<SummaryPart>,
    ) {
        let record_table = FieldName::parse(MATERIALIZED_RELAY_STATE_TABLE)
            .assured("record is a valid state table name");
        let plan = match self.inspection_plan(
            state,
            MaterializedPlanRequest {
                domain,
                relay,
                table: &record_table,
                where_clause: None,
                page: None,
                deadline: None,
            },
        ) {
            Ok(plan) => plan,
            Err(refusal) => {
                send_refusals(units, refusal.reason, answers).await;
                return;
            }
        };
        let plan = &plan;
        let incarnations = &self.live_node_incarnations().await;
        let executor = self.inner.runtime.inspection_executor();
        let read = within_read_memory(executor, |memory| async move {
            let ReadMemory { pages, census } = memory;
            let captured = self
                .capture_materialized_partition_inspection(&pages, census, plan, incarnations)
                .await?;
            let census = match captured {
                CensusCapture::Captured(census) => census,
                CensusCapture::Short { needed } => {
                    return Ok(ReadAttempt::CensusShort { needed });
                }
            };
            let census = census.as_ref();
            let pages = &pages;
            let mut pending = FuturesUnordered::new();
            for unit in units {
                let unit = *unit;
                pending.push(async move {
                    let counts = self
                        .materialized_unit_counts(pages, plan, incarnations, census, unit)
                        .await;
                    (unit, counts)
                });
            }
            while let Some((unit, counts)) = pending.next().await {
                nervix_primitives::task::consume_budget().await;
                if ReadMemory::ran_short(pages) {
                    break;
                }
                let owner =
                    inspection_owner(&plan.scheduled, unit, self.inner.consensus.local_node_id())
                        .ok();
                let summary = relay_unit_summary(unit, owner, counts);
                if answers.send(SummaryPart::Unit(summary)).await.is_err() {
                    break;
                }
            }
            Ok(ReadAttempt::Finished(()))
        })
        .await;
        if let Err(reason) = read {
            send_refusals(units, reason, answers).await;
        }
    }

    async fn materialized_unit_counts(
        &self,
        pages: &nervix_execution::Executor,
        plan: &InspectionPlan,
        incarnations: &BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
        census: Option<&PartitionInspection>,
        unit: Unit,
    ) -> Result<StateInspectionCounts, StateInspectionRejection> {
        let owner = inspection_owner(&plan.scheduled, unit, self.inner.consensus.local_node_id())?;
        let Some(&incarnation) = incarnations.get(&owner) else {
            return Err(StateInspectionRejection::OwnerUnavailable);
        };
        let (filter, max_bytes) = match census {
            Some(census) => {
                // The owner rebuilds its key catalog to check the filter against the census.
                let max_bytes = u64::try_from(plan.limits.transfer_bytes())
                    .assured("the session byte limit fits u64");
                (Some(census.filter(unit)?), max_bytes)
            }
            None => (None, 0),
        };
        let request = plan.zero_row_read(
            unit,
            ClusterNodeIdentity::new(owner, incarnation),
            max_bytes,
        );
        let (descriptor, _) = self
            .inspection_unit_page(pages, &request, plan, filter)
            .await?;
        Ok(descriptor.counts)
    }

    fn inspection_plan(
        &self,
        state: &ConsensusRuntimeState,
        request: MaterializedPlanRequest<'_>,
    ) -> Result<InspectionPlan, StateInspectionRefusal> {
        let MaterializedPlanRequest {
            domain,
            relay: name,
            table,
            where_clause,
            page,
            deadline,
        } = request;
        let domain_schedule = state
            .schedule
            .domain(domain)
            .ok_or_else(|| StateInspectionRefusal::new(StateInspectionRejection::UnknownEntity))?;
        let relay = domain_schedule
            .scheduled::<CreateRelay>(name)
            .ok_or_else(|| StateInspectionRefusal::new(StateInspectionRejection::UnknownEntity))?;
        if relay.config.materialized_state.is_none() {
            return Err(StateInspectionRefusal::new(
                StateInspectionRejection::NotMaterialized,
            ));
        }
        if table.as_str() != MATERIALIZED_RELAY_STATE_TABLE {
            return Err(StateInspectionRefusal::with_detail(
                StateInspectionRejection::UnknownTable,
                unknown_table_detail(ModelKind::Relay, table, 0),
            ));
        }
        let schema = domain_schedule
            .schedule
            .configured::<CreateSchema>(&relay.config.schema)
            .ok_or_else(|| StateInspectionRefusal::new(StateInspectionRejection::NotReady))?;
        let parametrization = relay
            .placed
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
        let state_fields = materialized_record_fields(
            &schema.fields,
            &nervix_execution::Cancellation::cooperative(),
        )
        .map_err(StateInspectionRefusal::new)?;
        if let Some(where_clause) = where_clause {
            let udf_signatures = domain_udf_signatures(&domain_schedule.schedule);
            validate_state_table_where(
                where_clause,
                StateTableScopes {
                    parametrized,
                    branch: &branch_fields,
                    state: &state_fields,
                    ordering_key: &[],
                },
                udf_signatures,
            )?;
        }
        let moving_partitions = if let Some(parametrizer) =
            relay.placed.node.partition_parametrizer()
            && let Some(epoch) = domain_schedule.schedule.partition_epochs.get(parametrizer)
            && epoch.transition.is_some()
        {
            Some(epoch.partitions)
        } else {
            None
        };
        let lookup = plan_direct_lookup(where_clause, parametrization, moving_partitions.is_some());
        let selection = lookup.owner_selection(parametrized);
        let columns = state_table_columns(parametrized, &branch_fields, &state_fields, &[]);
        let limits = self.inner.session_limits;
        let settings = self.inner.runtime.state_inspection_settings();
        let rows = match page {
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
        let token = page.and_then(|page| page.after.as_deref());
        let secret = self.inner.consensus.continuation_secret();
        let where_canonical = where_clause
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
            InspectedState::MaterializedRelay,
            domain.clone(),
            NodeRef::new(ModelKind::Relay, name.clone()),
            selection,
            table.clone(),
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
        if cursor.as_ref().is_some_and(|cursor| {
            cursor.schema != relay.placed.node.schema_fingerprint
                || cursor.control_revision != state.revision
        }) {
            return Err(StateInspectionRefusal::new(
                StateInspectionRejection::StaleContinuation,
            ));
        }
        if cursor.as_ref().is_some_and(|cursor| {
            let (StateInspectionPosition::AfterUnit(unit)
            | StateInspectionPosition::Rows { unit, .. }) = &cursor.position;
            relay.placed.placement.unit(*unit).is_none()
        }) {
            return Err(StateInspectionRefusal::new(
                StateInspectionRejection::StaleContinuation,
            ));
        }
        Ok(InspectionPlan {
            domain: domain.clone(),
            relay: name.clone(),
            table: table.clone(),
            where_clause: where_clause.cloned(),
            lookup,
            columns,
            scheduled: relay.placed.cloned(),
            control_revision: state.revision,
            schema: RowSchema {
                fields: schema.fields.clone(),
                parametrization: row_parametrization,
            },
            selection,
            rows,
            cursor,
            secret,
            continuation_scope: scope,
            limits,
            moving_partitions,
            deadline,
        })
    }

    async fn inspect_materialized_state(
        &self,
        domain: &DomainName,
        show: &ShowRelayMaterializedState,
        deadline: nervix_primitives::time::Instant,
    ) -> Result<StateTablePage, StateInspectionRefusal> {
        let state = self.inner.consensus.current_runtime_state().await;
        let plan = &self.inspection_plan(
            &state,
            MaterializedPlanRequest {
                domain,
                relay: &show.relay,
                table: &show.table,
                where_clause: show.where_clause.as_ref(),
                page: show.page.as_ref(),
                deadline: Some(deadline),
            },
        )?;
        if plan.lookup.is_empty() && plan.cursor.is_none() {
            return Ok(StateTablePage {
                table: plan.table.clone(),
                columns: plan.columns.clone(),
                frames: Vec::new(),
                rows: 0,
                continuation: None,
            });
        }
        let incarnations = &self.live_node_incarnations().await;
        let executor = self.inner.runtime.inspection_executor();
        within_read_memory(executor, |memory| {
            self.read_materialized_state(memory, plan, incarnations)
        })
        .await
        .map_err(StateInspectionRefusal::new)
    }

    /// One attempt at the whole read `plan` describes, within `memory`.
    async fn read_materialized_state(
        &self,
        memory: ReadMemory,
        plan: &InspectionPlan,
        incarnations: &BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
    ) -> Result<ReadAttempt<StateTablePage>, StateInspectionRejection> {
        let ReadMemory { pages, census } = memory;
        let captured = self
            .capture_materialized_partition_inspection(&pages, census, plan, incarnations)
            .await?;
        let partition_inspection = match captured {
            CensusCapture::Captured(census) => census,
            CensusCapture::Short { needed } => return Ok(ReadAttempt::CensusShort { needed }),
        };
        let local = self.inner.consensus.local_node_id();
        let units = &plan.scheduled.placement.units;
        let mut frames = Vec::new();
        let mut returned_rows = 0_u64;
        let mut fingerprint = nervix_crypto::digest::Sha256::new();
        fingerprint.update(b"nervix/state-inspection/owners");
        fingerprint.update(plan.scheduled.node.schema_fingerprint.as_digest());
        let mut budget = InspectionBudget {
            rows: plan.rows,
            bytes: plan.limits.transfer_bytes(),
        };
        let mut closed = false;
        let mut more = false;
        let mut position = plan.cursor.as_ref().map(|cursor| cursor.position.clone());
        for (&unit, placement) in units {
            if !plan.lookup.partition.matches_unit(unit) {
                continue;
            }
            let owner = inspection_owner(&plan.scheduled, unit, local)?;
            let incarnation = incarnations
                .get(&owner)
                .copied()
                .ok_or(StateInspectionRejection::OwnerUnavailable)?;
            let target = ClusterNodeIdentity::new(owner.clone(), incarnation);
            let (skip, after) = resume_position(plan.cursor.as_ref(), unit);
            let allowed = budget.allowed_rows(closed, skip);
            let request = ReadMaterializedStatePage {
                domain: plan.domain.clone(),
                relay: plan.relay.clone(),
                unit,
                schema: plan.scheduled.node.schema_fingerprint,
                control_revision: plan.control_revision,
                selection: plan.selection,
                where_clause: plan.where_clause.clone(),
                after,
                max_rows: u64::try_from(allowed).assured("a row limit fits u64"),
                max_bytes: u64::try_from(budget.bytes).assured("the session byte limit fits u64"),
                remaining: None,
                target,
            };
            let filter = partition_inspection
                .as_ref()
                .map(|inspection| inspection.filter(unit))
                .transpose()?;
            let (descriptor, records) = self
                .inspection_unit_page(&pages, &request, plan, filter)
                .await?;
            let replicas = unit_replicas(plan, placement, &owner);
            update_owner_fingerprint(&mut fingerprint, unit, &owner, &replicas, &descriptor);
            if closed || skip {
                continue;
            }
            let supplied = records.len();
            let mut returned = 0;
            let mut last_branch = None;
            if supplied != 0 {
                let encoded = self
                    .encode_materialized_table_unit(plan, unit, records, budget.bytes)
                    .await?;
                returned = encoded.rows;
                last_branch = encoded.last_branch;
                budget.bytes = budget
                    .bytes
                    .checked_sub(encoded.bytes)
                    .ok_or(StateInspectionRejection::NotReady)?;
                frames.extend(encoded.frames);
                returned_rows = returned_rows
                    .checked_add(u64::try_from(returned).assured("bounded row counts fit u64"))
                    .ok_or(StateInspectionRejection::ReplyTooLarge)?;
            }
            budget.rows = budget
                .rows
                .checked_sub(returned)
                .ok_or(StateInspectionRejection::NotReady)?;
            if descriptor.more || returned < supplied {
                more = true;
                closed = true;
                position = next_materialized_position(MaterializedPositionStep {
                    current: position,
                    filtered: plan.where_clause.is_some(),
                    unit,
                    after,
                    descriptor: &descriptor,
                    supplied,
                    returned,
                    last_branch,
                })?;
            } else {
                position = Some(StateInspectionPosition::AfterUnit(unit));
            }
        }
        if more && budget.rows == plan.rows {
            return Err(StateInspectionRejection::ReplyTooLarge);
        }
        let generations = fingerprint.finish();
        if plan
            .cursor
            .as_ref()
            .is_some_and(|cursor| cursor.generations != generations)
        {
            return Err(StateInspectionRejection::StaleContinuation);
        }
        let continuation = if more {
            let cursor = StateInspectionCursor {
                schema: plan.scheduled.node.schema_fingerprint,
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
        Ok(ReadAttempt::Finished(StateTablePage {
            table: plan.table.clone(),
            columns: plan.columns.clone(),
            frames,
            rows: returned_rows,
            continuation,
        }))
    }

    async fn encode_materialized_table_unit(
        &self,
        plan: &InspectionPlan,
        unit: Unit,
        records: InspectionUnitRows,
        byte_limit: usize,
    ) -> Result<EncodedTableRows, StateInspectionRejection> {
        let schema = plan.schema.clone();
        let limits = plan.limits;
        let partition = partition_number_of_unit(unit);
        let executor = self.inner.runtime.inspection_executor();
        let admission = executor.charge_nothing(nervix_execution::MemoryClass::Bulk);
        executor
            .run(
                nervix_execution::CpuForm::Behind(nervix_execution::CpuSemaphore::Control),
                admission,
                move |_charge, cancellation| {
                    encode_table_records(
                        &schema,
                        partition,
                        &records,
                        &limits,
                        byte_limit,
                        cancellation,
                    )
                },
            )
            .await
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::NotReady))?
    }

    /// One unit's owner page: read here when this node owns the unit, its charges taken through
    /// `pages`, otherwise received from its owner.
    async fn inspection_unit_page(
        &self,
        pages: &nervix_execution::Executor,
        request: &ReadMaterializedStatePage,
        plan: &InspectionPlan,
        filter: Option<nervix_interconnect::MaterializedPartitionFilter>,
    ) -> Result<(MaterializedStatePageDescriptor, InspectionUnitRows), StateInspectionRejection>
    {
        if request.target.node_id() == self.inner.consensus.local_node_id() {
            let capture = self
                .native_materialized_capture(
                    pages,
                    request.clone(),
                    filter.is_some(),
                    filter,
                    MaterializedPageReply::Local,
                )
                .await?;
            let rows = InspectionUnitRows::Local(capture.state.page);
            return Ok((capture.descriptor, rows));
        }
        let read_deadline = plan.deadline;
        let mut request = request.clone();
        let now = nervix_primitives::time::Instant::now();
        request.remaining = read_deadline.map(|deadline| deadline.saturating_duration_since(now));
        let request = &request;
        let interconnect = &self.inner.interconnect;
        let node = request.target.node_id();
        let opened = match (filter, read_deadline) {
            (Some(filter), Some(deadline)) => {
                let read = nervix_interconnect::ReadPartitionedMaterializedStatePage {
                    read: request.clone(),
                    filter,
                };
                let deadline = nervix_interconnect::ExchangeDeadline::Caller(deadline);
                interconnect.request_stream_by(node, read, deadline).await
            }
            (Some(filter), None) => {
                let read = nervix_interconnect::ReadPartitionedMaterializedStatePage {
                    read: request.clone(),
                    filter,
                };
                interconnect.request_stream(node, read).await
            }
            (None, Some(deadline)) => {
                let deadline = nervix_interconnect::ExchangeDeadline::Caller(deadline);
                interconnect
                    .request_stream_by(node, request.clone(), deadline)
                    .await
            }
            (None, None) => interconnect.request_stream(node, request.clone()).await,
        };
        let stream = match opened {
            Ok(stream) => stream,
            Err(error) => {
                return Err(inspection_refusal(
                    error,
                    StateInspectionRejection::OwnerUnavailable,
                ));
            }
        };
        let schema = crate::runtime_schema::compile_schema(&nervix_models::SchemaDefinition {
            name: nervix_models::SchemaName::parse("inspection")
                .assured("the fixed schema name is valid"),
            fields: plan.schema.fields.clone(),
        })
        .arrow_schema();
        let page = match receive_materialized_page(
            self.inner.runtime.inspection_executor(),
            stream,
            &schema,
            request,
            read_deadline,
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
        if page.descriptor.origin.node != request.target {
            return Err(StateInspectionRejection::OwnerUnavailable);
        }
        Ok((page.descriptor.clone(), InspectionUnitRows::Remote(page)))
    }

    /// Captures this node's page of a materialized relay's state within the allowances it draws
    /// every charge from ([`within_owner_page_shares`]), taken through `executor`.
    async fn native_materialized_capture(
        &self,
        executor: &nervix_execution::Executor,
        request: ReadMaterializedStatePage,
        catalog: bool,
        filter: Option<nervix_interconnect::MaterializedPartitionFilter>,
        reply: MaterializedPageReply,
    ) -> Result<NativeMaterializedCapture, StateInspectionRejection> {
        let request = &request;
        let filter = &filter;
        let share = self.inner.runtime.materialized_page_share(
            executor,
            &request.domain,
            &request.relay,
            reply,
            request.max_rows,
            request.max_bytes,
        );
        let captured = within_owner_page_shares(executor, share, |page_executor| async move {
            self.native_materialized_capture_with(&page_executor, request, catalog, filter, reply)
                .await
        })
        .await;
        match captured {
            Ok(captured) => captured,
            Err(refusal) => Err(owner_page_refusal(refusal)),
        }
    }

    /// One attempt at this node's page of a materialized relay's state, every charge drawn through
    /// `executor`, the page's allowance.
    async fn native_materialized_capture_with(
        &self,
        executor: &nervix_execution::Executor,
        request: &ReadMaterializedStatePage,
        catalog: bool,
        filter: &Option<nervix_interconnect::MaterializedPartitionFilter>,
        reply: MaterializedPageReply,
    ) -> Result<NativeMaterializedCapture, StateInspectionRejection> {
        #[cfg(feature = "testing")]
        if request.max_rows == 0 {
            let entity =
                DomainNodeRef::node_in(request.domain.clone(), ModelKind::Relay, &request.relay);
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
        let schedule = state.schedule;
        let domain = schedule
            .domain(&request.domain)
            .ok_or(StateInspectionRejection::UnknownEntity)?;
        let relay = domain
            .scheduled::<CreateRelay>(&request.relay)
            .ok_or(StateInspectionRejection::UnknownEntity)?;
        if relay.config.materialized_state.is_none() {
            return Err(StateInspectionRejection::NotMaterialized);
        }
        if relay.placed.node.schema_fingerprint != request.schema {
            return Err(StateInspectionRejection::StaleContinuation);
        }
        if !relay.placed.unit_executes_on(request.unit, local.node_id()) {
            return Err(StateInspectionRejection::OwnerUnavailable);
        }
        let settings = self.inner.runtime.state_inspection_settings();
        let rows = usize::try_from(request.max_rows)
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::InvalidLimit))?
            .min(settings.max_rows.value().get());
        let where_filter = if let Some(where_clause) = &request.where_clause {
            let schema = domain
                .schedule
                .configured::<CreateSchema>(&relay.config.schema)
                .ok_or(StateInspectionRejection::NotReady)?;
            let parametrization = relay
                .placed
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
            let state_fields = materialized_record_fields(
                &schema.fields,
                &nervix_execution::Cancellation::cooperative(),
            )?;
            let udfs = self.inner.runtime.udf_executor(&request.domain);
            let filter = CompiledStateTableFilter::compile(
                where_clause,
                StateTableScopes {
                    parametrized,
                    branch: &branch_fields,
                    state: &state_fields,
                    ordering_key: &[],
                },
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
            let payload_columns = schema.fields.len();
            Some(MaterializedStateTableFilter {
                filter,
                partition: partition_number_of_unit(request.unit),
                now,
                payload_columns,
                low_watermark_col: payload_columns,
                high_watermark_col: payload_columns + 1,
            })
        } else {
            None
        };
        let captured = match self
            .inner
            .runtime
            .capture_materialized_state_page(
                executor,
                &request.domain,
                &request.relay,
                crate::runtime::MaterializedPageQuery {
                    unit: request.unit,
                    selection: request.selection,
                    after: request.after,
                    bounds: crate::runtime::MaterializedPageBounds {
                        rows,
                        bytes: request.max_bytes.min(
                            u64::try_from(SessionLimits::DEFAULT.transfer_bytes())
                                .assured("session limits fit u64"),
                        ),
                    },
                    catalog_requested: catalog,
                    filter: filter.clone(),
                    where_filter,
                    reply,
                },
            )
            .await
        {
            Ok(page) => page,
            Err(error) => {
                let reason = match error.current_context() {
                    StatePageReadError::Position => StateInspectionRejection::StaleContinuation,
                    StatePageReadError::RowTooLarge | StatePageReadError::CaptureTooLarge => {
                        StateInspectionRejection::ReplyTooLarge
                    }
                    _ => StateInspectionRejection::NotReady,
                };
                return Err(inspection_refusal(error, reason));
            }
        };
        let page = &captured.page;
        let descriptor = MaterializedStatePageDescriptor {
            origin: StateInspectionOrigin {
                node: local,
                fingerprint: page.fingerprint,
                generation: page.generation.branch_generation(),
                revision: page.generation.revision(),
                stage: page.stage,
            },
            fence: page.generation.fence(),
            counts: page.counts,
            offset: page.offset,
            last_branch: page.last_branch,
            more: page.more,
            examined_offsets: page.examined_offsets.clone(),
        };
        Ok(NativeMaterializedCapture {
            descriptor,
            state: captured,
        })
    }

    /// Answer the materialized state reads other nodes send this one: whole and
    /// partition-filtered inspection pages, and the key catalog of a partition that is moving.
    pub(in crate::application) fn register_materialized_inspection_interconnect_handlers(
        &self,
    ) -> error_stack::Result<(), AppError> {
        let inspection_service = self.clone();
        self.inner
            .interconnect
            .register_stream_handler::<ReadMaterializedStatePage, _, _>(move |_context, request| {
                let service = inspection_service.clone();
                async move { service.stream_materialized_inspection_page(request).await }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        let partitioned_inspection_service = self.clone();
        self.inner
            .interconnect
            .register_stream_handler::<nervix_interconnect::ReadPartitionedMaterializedStatePage, _, _>(
                move |_context, request| {
                    let service = partitioned_inspection_service.clone();
                    async move {
                        service
                            .stream_partitioned_materialized_inspection_page(request)
                            .await
                    }
                },
            )
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        let materialized_catalog_service = self.clone();
        self.inner
            .interconnect
            .register_handler::<nervix_interconnect::ReadMaterializedKeyCatalog, _, _>(
                move |_context, request| {
                    let service = materialized_catalog_service.clone();
                    async move { service.handle_materialized_key_catalog(request).await }
                },
            )
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        Ok(())
    }

    pub(in crate::application) async fn handle_materialized_key_catalog(
        &self,
        request: nervix_interconnect::ReadMaterializedKeyCatalog,
    ) -> nervix_interconnect::MaterializedKeyCatalogResponse {
        let executor = self.inner.runtime.inspection_executor();
        let result = self.materialized_key_catalog(executor, request.read).await;
        nervix_interconnect::MaterializedKeyCatalogResponse { result }
    }

    /// The keys a unit this node executes holds of a relay whose partitions are moving.
    async fn materialized_key_catalog(
        &self,
        executor: &nervix_execution::Executor,
        read: ReadMaterializedStatePage,
    ) -> Result<nervix_models::StateInspectionKeyCatalog, StateInspectionRejection> {
        let capture = self
            .native_materialized_capture(executor, read, true, None, MaterializedPageReply::Local)
            .await?;
        Ok(capture.state.catalog)
    }

    pub(in crate::application) async fn stream_partitioned_materialized_inspection_page(
        &self,
        request: nervix_interconnect::ReadPartitionedMaterializedStatePage,
    ) -> Result<StreamingResponse, Report<StreamHandlerError>> {
        self.stream_materialized_inspection_capture(request.read, Some(request.filter))
            .await
    }

    pub(in crate::application) async fn stream_materialized_inspection_page(
        &self,
        request: ReadMaterializedStatePage,
    ) -> Result<StreamingResponse, Report<StreamHandlerError>> {
        self.stream_materialized_inspection_capture(request, None)
            .await
    }

    async fn stream_materialized_inspection_capture(
        &self,
        request: ReadMaterializedStatePage,
        filter: Option<nervix_interconnect::MaterializedPartitionFilter>,
    ) -> Result<StreamingResponse, Report<StreamHandlerError>> {
        let max_bytes = request.max_bytes.min(
            u64::try_from(SessionLimits::DEFAULT.transfer_bytes())
                .assured("session limits fit u64"),
        );
        let executor = self.inner.runtime.inspection_executor();
        // The page travels to another node, so selecting its rows sets their reply aside. The
        // capture and its stream are one attempt within the page's allowances: the stream encodes
        // while the captured page holds its charges, so both draw from the shares.
        let reply = MaterializedPageReply::Remote {
            descriptor: crate::runtime::PageReply::descriptor_share(executor),
        };
        let share = self.inner.runtime.materialized_page_share(
            executor,
            &request.domain,
            &request.relay,
            reply,
            request.max_rows,
            max_bytes,
        );
        let request = &request;
        let filter = &filter;
        let capture = within_owner_page_shares(executor, share, |page_executor| async move {
            let result = self
                .native_materialized_capture_with(
                    &page_executor,
                    request,
                    filter.is_some(),
                    filter,
                    reply,
                )
                .await
                .map(|capture| (capture.descriptor, capture.state.page));
            stream_materialized_page(&page_executor, result, max_bytes).await
        });
        // The capture ends when its caller stops waiting for it, and only then: a read with a
        // deadline sends what remains of it, and a count with none waits as long as this node lives.
        let answered = match request.remaining {
            Some(remaining) => {
                nervix_primitives::declare_timer!(
                    deadline,
                    "Bounds the wait by the operation's deadline",
                    timeout(remaining, capture)
                )
                .await
            }
            None => Ok(capture.await),
        };
        let refusal = match answered {
            Ok(Ok(streamed)) => return streamed,
            Ok(Err(refusal)) => owner_page_refusal(refusal),
            Err(_) => StateInspectionRejection::Deadline,
        };
        stream_materialized_page(executor, Err(refusal), max_bytes).await
    }
}

/// The lines and typed result of one unit of a materialized relay's summary. A partition prefixes
/// each line with the label of its placement line.
fn relay_unit_summary(
    unit: Unit,
    owner: Option<ClusterNodeName>,
    counts: Result<StateInspectionCounts, StateInspectionRejection>,
) -> UnitSummary {
    let prefix = match unit.kind() {
        UnitKind::Partition(partition) => format!("partition {partition}: "),
        UnitKind::Single | UnitKind::Instance(_) => String::new(),
    };
    let mut lines = Vec::new();
    let result = match counts {
        Ok(counts) => {
            lines.push(format!("{prefix}branches: {}", counts.branches));
            lines.push(format!("{prefix}rows: {}", counts.rows));
            lines.push(format!("{prefix}state bytes: {}", counts.bytes));
            super::inspection_pages::append_resident_memory(
                &mut lines,
                &prefix,
                counts.resident_memory,
            );
            DescribeUnitResult::Counts(counts)
        }
        Err(reason) => {
            for label in ["branches", "rows", "state bytes"] {
                lines.push(format!(
                    "{prefix}{label}: unavailable ({})",
                    reason.as_ref()
                ));
            }
            DescribeUnitResult::Refused(reason)
        }
    };
    UnitSummary {
        unit,
        owner,
        result,
        lines,
    }
}

/// Sends `reason` in place of every unit's counts, when the read could not begin or take its
/// census.
async fn send_refusals(
    units: &[Unit],
    reason: StateInspectionRejection,
    answers: &mpsc::Sender<SummaryPart>,
) {
    for unit in units {
        let summary = relay_unit_summary(*unit, None, Err(reason));
        if answers.send(SummaryPart::Unit(summary)).await.is_err() {
            return;
        }
    }
}

struct EncodedTableRows {
    frames: Vec<StateRowFrame>,
    rows: usize,
    bytes: usize,
    last_branch: Option<nervix_models::BranchKeyFingerprint>,
}

fn encode_table_records(
    payload_schema: &RowSchema,
    partition: u32,
    records: &InspectionUnitRows,
    limits: &SessionLimits,
    byte_limit: usize,
    cancellation: &nervix_execution::Cancellation,
) -> Result<EncodedTableRows, StateInspectionRejection> {
    let mut frames = Vec::with_capacity(records.len());
    let mut frame_bytes = 0_usize;
    let mut last_branch = None;
    for record in records.records() {
        cancellation
            .check()
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::Deadline))?;
        let columns = ArrowRowBatch::new(payload_schema, record.row.batch().batch())
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::NotReady))?;
        if let (Some(parametrization), Some(key)) =
            (&payload_schema.parametrization, &record.branch)
        {
            key.conform_to(parametrization.fields())
                .map_err(|error| inspection_refusal(error, StateInspectionRejection::NotReady))?;
        } else if payload_schema.parametrization.is_some() != record.branch.is_some() {
            return Err(StateInspectionRejection::NotReady);
        }
        let mut encoder = StateRowsEncoder::unparametrized(limits);
        encoder
            .push_row(|writer| {
                if let (Some(parametrization), Some(key)) =
                    (&payload_schema.parametrization, &record.branch)
                {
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
                columns.write_row(record.row.row_index(), writer)?;
                writer.push_datetime(record.row.metadata().ingested_at_low_watermark())?;
                writer.push_datetime(record.row.metadata().ingested_at_high_watermark())
            })
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::ReplyTooLarge))?;
        let frame = encoder
            .finish(limits)
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::ReplyTooLarge))?;
        let Some(total) = frame_bytes
            .checked_add(frame.bytes().len())
            .filter(|&bytes| bytes <= byte_limit)
        else {
            break;
        };
        frame_bytes = total;
        last_branch = record.branch.as_ref().map(|branch| branch.fingerprint());
        frames.push(frame);
    }
    let rows = frames.len();
    Ok(EncodedTableRows {
        frames,
        rows,
        bytes: frame_bytes,
        last_branch,
    })
}

fn unit_replicas(
    plan: &InspectionPlan,
    placement: &nervix_models::ScheduledUnit,
    owner: &ClusterNodeName,
) -> Vec<ClusterNodeName> {
    if plan.scheduled.node.executes_on_every_cluster_node() {
        Vec::new()
    } else {
        placement
            .replica_nodes()
            .into_iter()
            .filter(|node| **node != *owner)
            .cloned()
            .collect()
    }
}

fn update_owner_fingerprint(
    fingerprint: &mut nervix_crypto::digest::Sha256,
    unit: Unit,
    owner: &ClusterNodeName,
    replicas: &[ClusterNodeName],
    descriptor: &MaterializedStatePageDescriptor,
) {
    let identity =
        serde_json::to_vec(&(unit, owner, replicas, &descriptor.origin, descriptor.fence))
            .assured("captured identities are JSON values");
    fingerprint.update(
        &u64::try_from(identity.len())
            .assured("a bounded identity fits u64")
            .to_be_bytes(),
    );
    fingerprint.update(&identity);
}

struct MaterializedPositionStep<'a> {
    current: Option<StateInspectionPosition>,
    filtered: bool,
    unit: Unit,
    after: Option<(Option<nervix_models::BranchKeyFingerprint>, u64)>,
    descriptor: &'a MaterializedStatePageDescriptor,
    supplied: usize,
    returned: usize,
    last_branch: Option<nervix_models::BranchKeyFingerprint>,
}

fn next_materialized_position(
    step: MaterializedPositionStep<'_>,
) -> Result<Option<StateInspectionPosition>, StateInspectionRejection> {
    if step.returned == 0 {
        return Ok(step.current);
    }
    let next_offset = if step.filtered {
        if step.returned < step.supplied {
            let Some(&offset) = step.descriptor.examined_offsets.get(step.returned - 1) else {
                return Err(StateInspectionRejection::ReplyTooLarge);
            };
            let Some(next) = offset.checked_add(1) else {
                return Err(StateInspectionRejection::ReplyTooLarge);
            };
            next
        } else {
            step.descriptor.offset
        }
    } else {
        resume_offset(step.after)
            .checked_add(u64::try_from(step.returned).assured("bounded row counts fit u64"))
            .ok_or(StateInspectionRejection::ReplyTooLarge)?
    };
    Ok(Some(StateInspectionPosition::Rows {
        unit: step.unit,
        branch: step.last_branch,
        offset: next_offset,
    }))
}
