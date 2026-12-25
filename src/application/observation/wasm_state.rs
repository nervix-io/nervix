//! Typed WASM processor guest-state inspections assembled from their unit owners' bounded pages, and
//! what a description prints of a WASM processor's units.
//!
//! Layer: control plane.
//! - **Owns.** WASM state read planning, per-unit owner routing, continuation fencing, the owner's
//!   bounded page of committed lifetimes, sampled checkpoints and guest-state descriptions, the
//!   entry, section, byte and render-time budgets that bound a reply, and each owner's report of
//!   its units for a description.
//! - **Depends on.** The committed schedule, the runtime's checkpoint samples and description
//!   renders, the WASM state page and processor description operations and the shared inspection
//!   envelope.
//! - **Must not know.** Guest bytes, checkpoint storage or replication, or how a guest executes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the boundary declared above")
)]

use std::{cmp::Ordering, collections::BTreeMap};

use error_stack::{Report, ResultExt as _};
use futures_util::{
    StreamExt as _,
    stream::{self, BoxStream},
};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    SessionLimits, StateInspection, StateInspectionResult, StateInspectionUnit, WasmStateRecord,
    encoded_wasm_branch_entry_bytes, max_encoded_wasm_branch_entry_bytes,
};
use nervix_consensus::ConsensusRuntimeState;
use nervix_execution::Executor;
use nervix_interconnect::{
    DescribeWasmProcessorUnits, DuplexResponses, ReadWasmStatePage, RemoteOperationFailure,
    RemoteOperationSubject, WasmProcessorDescriptionFrame, WasmStatePageFrame,
};
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeName, CreateWasmProcessor, DomainName, DomainNodeRef,
    InspectionFormat, ModelKind, ModelName, NodeRef, NodeSchedule, PlacedNode,
    ResolvedParametrization, ResolvedStateBranchSelection, ScheduledUnit, ShowWasmProcessorState,
    StateInspectionBranchSelection, StateInspectionCounts, StateInspectionOrigin,
    StateInspectionRejection, StateInspectionStage, Unit, WasmBranchRecovery,
    WasmBranchStateInspection, WasmCheckpointInspection, WasmProcessorName, WasmStateBinding,
    WasmStateEntryKey, WasmStateInspectionError, WasmStateInspectionFormat, WasmUnitDescription,
    WasmUnitGuests, WasmUnitStateInspection, WasmUnitStateSelection,
};
use nervix_primitives::time::{Instant, timeout_at};

use super::{
    ObservationError,
    inspection_pages::{add_counts, inspection_owner, inspection_refusal, rendered_inspection},
};
use crate::{
    application::{
        AppError,
        command_result::{CommandRecord, CommandRecordOutput, CommandResult},
        model_mutation::command_ok,
        session_service::SessionServiceImpl,
    },
    runtime::{WasmDescriptionPlan, WasmDescriptionSize, WasmDescriptionSource},
    state_inspection_cursor::{ContinuationScope, InspectedState, WasmStateInspectionCursor},
};

/// One read's committed processor schedule, its resolved selection and its budgets.
struct WasmInspectionPlan {
    domain: DomainName,
    processor: WasmProcessorName,
    scheduled: NodeSchedule,
    binding: WasmStateBinding,
    parametrized: bool,
    control_revision: u64,
    selection: StateInspectionBranchSelection,
    entries: usize,
    /// The most guest-state sections the reply carries.
    sections: usize,
    cursor: Option<WasmStateInspectionCursor>,
    /// The continuation secret this node applied when the read was planned, which seals the
    /// continuation of every returned entry.
    secret: Option<nervix_consensus::ContinuationSecret>,
    /// The read a continuation of this plan belongs to.
    continuation_scope: ContinuationScope,
    limits: SessionLimits,
}

/// What a reply still has room for as it visits the units in order.
struct WasmReplyBudget {
    entries: usize,
    sections: usize,
    bytes: usize,
}

impl WasmReplyBudget {
    /// Charges one streamed entry, measured the same way at its owner and coordinator.
    fn spend(
        &mut self,
        entry: &WasmBranchStateInspection,
        limits: &SessionLimits,
    ) -> Result<(), StateInspectionRejection> {
        let bytes = encoded_wasm_branch_entry_bytes(entry, limits)
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::ReplyTooLarge))?;
        let sections = match &entry.description {
            Some(description) => description.sections().len(),
            None => 0,
        };
        self.entries = self
            .entries
            .checked_sub(1)
            .ok_or(StateInspectionRejection::ReplyTooLarge)?;
        self.sections = self
            .sections
            .checked_sub(sections)
            .ok_or(StateInspectionRejection::ReplyTooLarge)?;
        self.bytes = self
            .bytes
            .checked_sub(bytes)
            .ok_or(StateInspectionRejection::ReplyTooLarge)?;
        Ok(())
    }

    /// Leaves no room for another entry, once a unit reported entries beyond its page.
    fn close(&mut self) {
        self.entries = 0;
    }
}

/// What an owner's page still has room for as it renders its entries in order.
struct WasmPageRoom {
    sections: usize,
    session_bytes: u64,
    archived_bytes: u64,
}

/// What one entry takes of a page.
#[derive(Clone, Copy)]
struct WasmEntrySize {
    sections: usize,
    /// The entry's session-encoded bytes, or `None` when the session cannot carry it at all, such
    /// as a guest field type nested deeper than its nesting bound.
    session_bytes: Option<u64>,
    archived_bytes: u64,
}

impl WasmEntrySize {
    fn of(entry: &WasmBranchStateInspection, limits: &SessionLimits) -> Self {
        let mut sections = 0;
        if let Some(description) = &entry.description {
            sections = description.sections().len();
        }
        let mut session_bytes = None;
        match encoded_wasm_branch_entry_bytes(entry, limits) {
            Ok(encoded) => {
                session_bytes = Some(u64::try_from(encoded).assured("an encoded size fits u64"));
            }
            Err(error) => {
                tracing::debug!(
                    error = %format_args!("{error:#}"),
                    "a WASM branch entry does not encode within the session's limits"
                );
            }
        }
        Self {
            sections,
            session_bytes,
            archived_bytes: WasmStatePageFrame::archived_entry_bytes(entry),
        }
    }

    /// Whether the entry fits room of this size.
    fn fits(self, room: &WasmPageRoom) -> bool {
        let Some(session_bytes) = self.session_bytes else {
            return false;
        };
        self.sections <= room.sections
            && session_bytes <= room.session_bytes
            && self.archived_bytes <= room.archived_bytes
    }

    /// The larger of the entry's encoded sizes, which a diagnostic reports.
    fn bytes(self) -> u64 {
        match self.session_bytes {
            Some(session_bytes) => session_bytes.max(self.archived_bytes),
            None => self.archived_bytes,
        }
    }
}

impl WasmPageRoom {
    fn spend(&mut self, size: WasmEntrySize) {
        let session_bytes = size
            .session_bytes
            .verified("an entry is spent only after it was found to fit, which needs its size");
        self.sections = self
            .sections
            .checked_sub(size.sections)
            .verified("an entry is spent only after it was found to fit");
        self.session_bytes = self
            .session_bytes
            .checked_sub(session_bytes)
            .verified("an entry is spent only after it was found to fit");
        self.archived_bytes = self
            .archived_bytes
            .checked_sub(size.archived_bytes)
            .verified("an entry is spent only after it was found to fit");
    }
}

/// Where one unit's entries start in this read.
struct UnitResume {
    /// Every entry of the unit was returned by an earlier page.
    skip: bool,
    after: Option<WasmStateEntryKey>,
}

impl UnitResume {
    fn of(cursor: Option<&WasmStateInspectionCursor>, unit: Unit) -> Self {
        let Some(cursor) = cursor else {
            return Self {
                skip: false,
                after: None,
            };
        };
        match unit.cmp(&cursor.unit) {
            Ordering::Less => Self {
                skip: true,
                after: None,
            },
            Ordering::Equal => Self {
                skip: false,
                after: Some(cursor.after),
            },
            Ordering::Greater => Self {
                skip: false,
                after: None,
            },
        }
    }
}

/// The render source of the entry `key`, among sources in entry order.
fn wasm_description_source(
    sources: &[WasmDescriptionSource],
    key: WasmStateEntryKey,
) -> Option<&WasmDescriptionSource> {
    let index = sources
        .binary_search_by_key(&key, WasmDescriptionSource::key)
        .ok()?;
    sources.get(index)
}

/// The read origin of one unit's complete selection on its owner: an exact fingerprint of every
/// selected fact, the newest lifetime and the newest saved revision among them.
fn wasm_origin(
    node: ClusterNodeIdentity,
    selection: &WasmUnitStateSelection,
) -> StateInspectionOrigin {
    let mut fingerprint = nervix_crypto::digest::Sha256::new();
    fingerprint.update(b"nervix/state-inspection/wasm");
    let header = serde_json::to_vec(&(selection.default_generation(), selection.reset()))
        .assured("lifetime facts are JSON values");
    fingerprint.update(
        &u64::try_from(header.len())
            .assured("a bounded header fits u64")
            .to_be_bytes(),
    );
    fingerprint.update(&header);
    let mut generation = u64::from(selection.default_generation());
    let mut revision = 0;
    for entry in selection.entries() {
        let bytes = serde_json::to_vec(entry).assured("branch entries are JSON values");
        fingerprint.update(
            &u64::try_from(bytes.len())
                .assured("a bounded entry fits u64")
                .to_be_bytes(),
        );
        fingerprint.update(&bytes);
        let Some(checkpoint) = &entry.checkpoint else {
            continue;
        };
        generation = generation.max(u64::from(checkpoint.generation));
        if let Some(published) = checkpoint.published_revision {
            revision = revision.max(published.get());
        }
    }
    StateInspectionOrigin {
        node,
        fingerprint: fingerprint.finish(),
        generation,
        revision,
        stage: StateInspectionStage::Live,
    }
}

/// The lifetimes of one unit and its counts over all of the branches `checkpoints` name, with the
/// recovery attempts `branch_recoveries` its branches' partition entries record, without branch
/// entries.
fn unit_state(
    scheduled: &ScheduledUnit,
    checkpoints: Vec<WasmCheckpointInspection>,
    branch_recoveries: Vec<WasmBranchRecovery>,
) -> Result<WasmUnitStateInspection, WasmStateInspectionError> {
    let selection = WasmUnitStateSelection::of_unit(
        scheduled,
        checkpoints,
        branch_recoveries,
        StateInspectionBranchSelection::All,
    )?;
    Ok(selection.page(None, 0).state)
}

/// What one owner reports of a WASM processor for its description.
#[derive(Default)]
struct WasmOwnerReport {
    metrics: Vec<String>,
    units: Vec<WasmUnitDescription>,
}

impl WasmOwnerReport {
    /// What `owner` reports of `placed`: the lines of its `metrics`, and for each unit it executes
    /// the unit's lifetimes, its counts over the branches whose `checkpoints` the unit holds and the
    /// `recoveries` its branches' partition entries record, and what its live `guests` hold.
    ///
    /// A branch counts in the unit that holds its state, whichever unit its key belongs to. While
    /// a partition count changes, a key's state stays in its former unit until its new one claims
    /// it, and the owners of the two units can be different nodes: only the former one knows the
    /// branch. The owner counts, so what it reports of a unit is as large for one branch as for all
    /// of them.
    fn of(
        placed: PlacedNode<'_>,
        owner: &ClusterNodeName,
        metrics: Vec<String>,
        mut checkpoints: BTreeMap<Unit, Vec<WasmCheckpointInspection>>,
        mut recoveries: BTreeMap<Unit, Vec<WasmBranchRecovery>>,
        mut guests: BTreeMap<Unit, WasmUnitGuests>,
    ) -> Result<Self, WasmStateInspectionError> {
        let mut units = Vec::new();
        for (unit, scheduled) in &placed.placement.units {
            if !placed.unit_executes_on(*unit, owner) {
                continue;
            }
            // A unit whose execution does not run holds no branch and no guest.
            let held = checkpoints.remove(unit).unwrap_or_default();
            let branch_recoveries = recoveries.remove(unit).unwrap_or_default();
            let guests = guests.remove(unit).unwrap_or_default();
            units.push(WasmUnitDescription {
                unit: *unit,
                state: unit_state(scheduled, held, branch_recoveries)?,
                guests,
            });
        }
        Ok(Self { metrics, units })
    }

    /// The records that carry this report to the node that asked for it, each within `executor`'s
    /// payload limit of the operation's class.
    fn into_frames(self, executor: &Executor) -> Vec<WasmProcessorDescriptionFrame> {
        let mut frames = WasmProcessorDescriptionFrame::metrics(self.metrics, executor);
        for described in self.units {
            frames.push(WasmProcessorDescriptionFrame::Unit(described));
        }
        frames
    }
}

/// What the owners of a WASM processor's units reported for its description.
struct WasmReports<'a> {
    placed: PlacedNode<'a>,
    metrics: Vec<String>,
    units: BTreeMap<Unit, WasmUnitDescription>,
}

impl<'a> WasmReports<'a> {
    fn of(placed: PlacedNode<'a>) -> Self {
        Self {
            placed,
            metrics: Vec::new(),
            units: BTreeMap::new(),
        }
    }

    /// Adds what `owner` reported. While a unit moves, its former and its new owner can both
    /// report it, and this schedule decides whose report counts.
    fn add(&mut self, owner: &ClusterNodeName, report: WasmOwnerReport) {
        self.metrics.extend(report.metrics);
        for described in report.units {
            if self.placed.unit_executes_on(described.unit, owner) {
                self.units.insert(described.unit, described);
            }
        }
    }

    /// The description of every scheduled unit, in unit order. A unit its owner left out, because
    /// it runs other units of the processor and has not applied the schedule that gives it this one,
    /// has its scheduled lifetimes and counts nothing.
    fn into_description(mut self) -> Result<WasmProcessorDescription, WasmStateInspectionError> {
        let scheduled_units = &self.placed.placement.units;
        let mut units = Vec::with_capacity(scheduled_units.len());
        for (unit, scheduled) in scheduled_units {
            let described = match self.units.remove(unit) {
                Some(reported) => reported,
                None => WasmUnitDescription {
                    unit: *unit,
                    state: unit_state(scheduled, Vec::new(), Vec::new())?,
                    guests: WasmUnitGuests::default(),
                },
            };
            units.push(described);
        }
        Ok(WasmProcessorDescription {
            scheduled: Some(self.placed.cloned()),
            units,
            metrics: self.metrics,
        })
    }
}

/// What `DESCRIBE` prints of a WASM processor beside its configuration.
pub(super) struct WasmProcessorDescription {
    /// The schedule entry that places the processor, while its domain is scheduled.
    pub(super) scheduled: Option<NodeSchedule>,
    /// Every scheduled unit, in unit order.
    pub(super) units: Vec<WasmUnitDescription>,
    /// The metric lines of the processor's owners, owner by owner.
    pub(super) metrics: Vec<String>,
}

impl SessionServiceImpl {
    /// What the owners of `processor`'s units report for its description. Each owner is asked once,
    /// and answers from its own committed schedule.
    pub(super) async fn wasm_processor_description(
        &self,
        domain: &DomainName,
        processor: &WasmProcessorName,
    ) -> error_stack::Result<WasmProcessorDescription, ObservationError> {
        let schedule = self.inner.consensus.current_schedule().await;
        let mut scheduled = None;
        if let Some(scheduled_domain) = schedule.domain(domain)
            && let Some(placed) = scheduled_domain.scheduled::<CreateWasmProcessor>(processor)
        {
            scheduled = Some(placed.placed);
        }
        let name = ModelName::from(processor);
        let Some(placed) = scheduled else {
            return Ok(WasmProcessorDescription {
                scheduled: None,
                units: Vec::new(),
                metrics: self.local_metrics(domain, ModelKind::WasmProcessor, &name),
            });
        };
        let summarizing = || ObservationError::SummarizeGuestState {
            domain: domain.clone(),
            processor: processor.clone(),
        };
        let local = self.inner.consensus.local_node_id();
        let owners = placed.execution_nodes();
        let mut reports = WasmReports::of(placed);
        if owners.is_empty() {
            reports.metrics = self.local_metrics(domain, ModelKind::WasmProcessor, &name);
        }
        for owner in owners {
            nervix_primitives::task::consume_budget().await;
            let report = if &owner == local {
                self.own_wasm_report(domain, placed)
                    .change_context_lazy(summarizing)?
            } else {
                self.remote_wasm_report(domain, processor, &owner).await?
            };
            reports.add(&owner, report);
        }
        reports.into_description().change_context_lazy(summarizing)
    }

    /// What this node reports of `domain`'s WASM processor `placed` for its description.
    fn own_wasm_report(
        &self,
        domain: &DomainName,
        placed: PlacedNode<'_>,
    ) -> Result<WasmOwnerReport, WasmStateInspectionError> {
        let runtime = &self.inner.runtime;
        let processor = &placed.node.identifier;
        WasmOwnerReport::of(
            placed,
            self.inner.consensus.local_node_id(),
            self.local_metrics(domain, ModelKind::WasmProcessor, processor),
            runtime.wasm_checkpoints_by_unit(domain, processor),
            runtime.wasm_branch_recoveries_by_unit(domain, processor),
            runtime.wasm_unit_guests_for(domain, processor),
        )
    }

    /// What `owner` reports of `processor` for its description.
    async fn remote_wasm_report(
        &self,
        domain: &DomainName,
        processor: &WasmProcessorName,
        owner: &ClusterNodeName,
    ) -> error_stack::Result<WasmOwnerReport, ObservationError> {
        let asking = || ObservationError::RemoteDescribeRequest {
            domain: domain.clone(),
            entity: NodeRef::new(ModelKind::WasmProcessor, processor),
            node: owner.clone(),
        };
        let request = DescribeWasmProcessorUnits {
            domain: domain.clone(),
            processor: processor.clone(),
        };
        let mut frames = self
            .inner
            .interconnect
            .request_response_frames(owner, request)
            .await
            .change_context_lazy(asking)?;
        let mut report = WasmOwnerReport::default();
        while let Some(frame) = frames.next().await.change_context_lazy(asking)? {
            nervix_primitives::task::consume_budget().await;
            match frame {
                WasmProcessorDescriptionFrame::Metrics(lines) => report.metrics.extend(lines),
                WasmProcessorDescriptionFrame::Unit(described) => report.units.push(described),
                WasmProcessorDescriptionFrame::Refused(failure) => {
                    return Err(Report::new(ObservationError::RemoteDescribeFailure {
                        failure,
                    }));
                }
            }
        }
        Ok(report)
    }

    /// Answers another node's request for the units of a WASM processor this node executes, from
    /// this node's own committed schedule.
    async fn requested_wasm_report(
        &self,
        request: DescribeWasmProcessorUnits,
    ) -> Result<WasmOwnerReport, RemoteOperationFailure> {
        self.prepare_control_request_domain(&request.domain).await?;
        let subject = RemoteOperationSubject::entity(
            &request.domain,
            ModelKind::WasmProcessor,
            &request.processor,
        );
        let schedule = self.inner.consensus.current_schedule().await;
        let Some(domain) = schedule.domain(&request.domain) else {
            return Err(RemoteOperationFailure::unavailable(subject));
        };
        let Some(scheduled) = domain.scheduled::<CreateWasmProcessor>(&request.processor) else {
            return Err(RemoteOperationFailure::unavailable(subject));
        };
        let placed = scheduled.placed;
        if !placed.executes_on(self.inner.consensus.local_node_id()) {
            return Err(RemoteOperationFailure::rejected(subject));
        }
        self.own_wasm_report(&request.domain, placed)
            .map_err(|error| RemoteOperationFailure::failed(subject, error.to_string()))
    }

    pub(in crate::application) async fn show_wasm_processor_state(
        &self,
        domain: &DomainName,
        show: ShowWasmProcessorState,
        output: &mut CommandRecordOutput<'_>,
    ) -> CommandResult {
        let entity =
            DomainNodeRef::node_in(domain.clone(), ModelKind::WasmProcessor, &show.processor);
        let settings = self.inner.runtime.state_inspection_settings();
        let deadline = Instant::now()
            .checked_add(*settings.read_timeout.value())
            .assured("the inspection read timeout is bounded");
        let read = self.inspect_wasm_state(&show, &entity, deadline, output);
        let reason = match nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout_at(deadline, read)
        )
        .await
        {
            Ok(Ok(())) => return command_ok(String::new()),
            Ok(Err(reason)) => reason,
            Err(_) => StateInspectionRejection::Deadline,
        };
        let state = StateInspection {
            entity: entity.into(),
            result: StateInspectionResult::Rejected(reason.into()),
        };
        let mut result = rendered_inspection(
            state.clone(),
            InspectionFormat::Text,
            &self.inner.session_limits,
        );
        if show.format == WasmStateInspectionFormat::Jsonl {
            result.message = serde_json::to_string(&state)
                .assured("a typed refusal serializes as one JSON line");
        }
        result
    }

    async fn wasm_inspection_plan(
        &self,
        domain: &DomainName,
        show: &ShowWasmProcessorState,
    ) -> Result<WasmInspectionPlan, StateInspectionRejection> {
        let state = self.inner.consensus.current_runtime_state().await;
        let domain_schedule = state
            .schedule
            .domain(domain)
            .ok_or(StateInspectionRejection::UnknownEntity)?;
        let processor = domain_schedule
            .scheduled::<CreateWasmProcessor>(&show.processor)
            .ok_or(StateInspectionRejection::UnknownEntity)?;
        let binding = WasmStateBinding::of_scheduled(processor.placed.node)
            .ok_or(StateInspectionRejection::NotReady)?;
        let parametrization = processor
            .placed
            .node
            .resolved_parametrization
            .as_ref()
            .ok_or(StateInspectionRejection::NotReady)?;
        let selection = match &show.selection {
            None => StateInspectionBranchSelection::All,
            Some(selection) => match selection.resolve(parametrization).map_err(|error| {
                inspection_refusal(error, StateInspectionRejection::InvalidSelection)
            })? {
                ResolvedStateBranchSelection::AllBranches => StateInspectionBranchSelection::All,
                ResolvedStateBranchSelection::Unparametrized => {
                    StateInspectionBranchSelection::Unparametrized
                }
                ResolvedStateBranchSelection::Branch { fingerprint, .. } => {
                    StateInspectionBranchSelection::Branch(fingerprint)
                }
            },
        };
        let limits = SessionLimits::DEFAULT;
        let settings = self.inner.runtime.state_inspection_settings();
        // An entry lists the replicas of its unit, so the unit with the most of them sets the bound.
        let mut replicas = 0;
        for scheduled in processor.placed.placement.units.values() {
            replicas = replicas.max(scheduled.replica_nodes().len());
        }
        // Every returned entry's own facts fit their encoded bound, so a reply of this many entries
        // stays within the session's transfer bound by construction before descriptions, which the
        // byte budget charges as measured.
        let maximum = settings
            .max_rows
            .value()
            .get()
            .min(limits.collection_entries())
            .min(limits.transfer_bytes() / max_encoded_wasm_branch_entry_bytes(replicas));
        let entries = match &show.page {
            Some(page) => usize::try_from(page.limit.get()).map_err(|error| {
                inspection_refusal(error, StateInspectionRejection::InvalidLimit)
            })?,
            None => maximum,
        };
        if entries > maximum {
            return Err(StateInspectionRejection::InvalidLimit);
        }
        let token = show.page.as_ref().and_then(|page| page.after.as_deref());
        let secret = self.inner.consensus.continuation_secret();
        let scope = ContinuationScope::new(
            InspectedState::WasmProcessor,
            domain.clone(),
            nervix_models::NodeRef::new(ModelKind::WasmProcessor, show.processor.clone()),
            selection,
        );
        let cursor = match token {
            Some(token) => Some(self.open_continuation::<WasmStateInspectionCursor>(
                secret.as_ref(),
                &scope,
                token,
                limits.string_bytes(),
            )?),
            None => None,
        };
        // The seal bound the continuation to this domain, processor and selector.
        if let Some(cursor) = &cursor
            && (cursor.control_revision != state.revision
                || processor.placed.placement.unit(cursor.unit).is_none())
        {
            return Err(StateInspectionRejection::StaleContinuation);
        }
        let sections = settings
            .max_sections
            .value()
            .get()
            .min(limits.collection_entries());
        Ok(WasmInspectionPlan {
            domain: domain.clone(),
            processor: show.processor.clone(),
            scheduled: processor.placed.cloned(),
            binding,
            parametrized: matches!(
                parametrization,
                ResolvedParametrization::Parametrized { .. }
            ),
            control_revision: state.revision,
            selection,
            entries,
            sections,
            cursor,
            secret,
            continuation_scope: scope,
            limits,
        })
    }

    async fn inspect_wasm_state(
        &self,
        show: &ShowWasmProcessorState,
        entity: &DomainNodeRef,
        deadline: Instant,
        output: &mut CommandRecordOutput<'_>,
    ) -> Result<(), StateInspectionRejection> {
        let plan = self.wasm_inspection_plan(&entity.domain, show).await?;
        let incarnations = self.live_node_incarnations().await;
        let local = self.inner.consensus.local_node_id();
        let units = &plan.scheduled.placement.units;
        output(
            CommandRecord::WasmState(WasmStateRecord::Started {
                entity: entity.clone(),
                binding: plan.binding.clone(),
                unit_count: u64::try_from(units.len()).assured("a bounded unit count fits u64"),
                statement: 0,
                format: show.format,
            }),
            Some(deadline),
        )
        .await?;
        let mut counts = StateInspectionCounts::default();
        let mut budget = WasmReplyBudget {
            entries: plan.entries,
            sections: plan.sections,
            bytes: plan.limits.transfer_bytes(),
        };
        let mut more = false;
        let mut position = None;
        for (&unit, placement) in units {
            let owner = inspection_owner(&plan.scheduled, unit, local)?;
            let incarnation = incarnations
                .get(&owner)
                .copied()
                .ok_or(StateInspectionRejection::OwnerUnavailable)?;
            let resume = UnitResume::of(plan.cursor.as_ref(), unit);
            let allowed = if resume.skip { 0 } else { budget.entries };
            let target = ClusterNodeIdentity::new(owner.clone(), incarnation);
            let request = ReadWasmStatePage {
                domain: plan.domain.clone(),
                processor: plan.processor.clone(),
                unit,
                control_revision: plan.control_revision,
                selection: plan.selection,
                after: resume.after,
                max_entries: u64::try_from(allowed).assured("an entry budget fits u64"),
                max_sections: u64::try_from(budget.sections).assured("a section budget fits u64"),
                max_bytes: u64::try_from(budget.bytes).assured("a byte budget fits u64"),
                read_remaining: deadline
                    .checked_duration_since(Instant::now())
                    .ok_or(StateInspectionRejection::Deadline)?,
                target: target.clone(),
            };
            let mut frames = self.wasm_state_unit_frames(request, deadline).await?;
            let (origin, state) = read_wasm_unit_header(&mut frames, &target).await?;
            let replicas = placement
                .replica_nodes()
                .into_iter()
                .filter(|node| **node != owner)
                .cloned()
                .collect();
            let unit_counts = StateInspectionCounts {
                branches: if plan.parametrized {
                    u64::try_from(state.entries).assured("a bounded entry count fits u64")
                } else {
                    0
                },
                rows: 0,
                bytes: 0,
                resident_memory: None,
            };
            add_counts(&mut counts, unit_counts)?;
            output(
                CommandRecord::WasmState(WasmStateRecord::Unit(Box::new(StateInspectionUnit {
                    unit,
                    owner,
                    replicas,
                    origin,
                    counts: unit_counts,
                    sections: Vec::new(),
                    wasm: Some(state),
                }))),
                Some(deadline),
            )
            .await?;
            let mut last = resume.after;
            let unit_more = loop {
                match read_wasm_frame(&mut frames).await? {
                    WasmStatePageFrame::Branch(entry)
                        if allowed > 0
                            && entry.has_state()
                            && last.is_none_or(|key| key < entry.key()) =>
                    {
                        budget.spend(&entry, &plan.limits)?;
                        last = Some(entry.key());
                        let continuation = self.wasm_continuation(&plan, unit, entry.key()).await?;
                        output(
                            CommandRecord::WasmState(WasmStateRecord::Branch {
                                unit,
                                entry: Box::new(entry),
                                continuation: continuation.clone(),
                            }),
                            Some(deadline),
                        )
                        .await?;
                        position = Some(continuation);
                    }
                    WasmStatePageFrame::End { more } => break more,
                    WasmStatePageFrame::Refused(reason) => return Err(reason),
                    _ => return Err(StateInspectionRejection::NotReady),
                }
            };
            if unit_more && !resume.skip {
                if allowed > 0 && position.is_none() {
                    return Err(StateInspectionRejection::ReplyTooLarge);
                }
                more = true;
                budget.close();
            }
        }
        let continuation = if more {
            Some(position.ok_or(StateInspectionRejection::ReplyTooLarge)?)
        } else {
            None
        };
        output(
            CommandRecord::WasmState(WasmStateRecord::Completed {
                counts,
                continuation,
            }),
            Some(deadline),
        )
        .await
    }

    async fn wasm_state_unit_frames(
        &self,
        request: ReadWasmStatePage,
        deadline: Instant,
    ) -> Result<WasmUnitFrames, StateInspectionRejection> {
        let owner = request.target.node_id().clone();
        if &owner == self.inner.consensus.local_node_id() {
            let frames = self.native_wasm_state_frames(request, deadline).await?;
            return Ok(frames.map(Ok).boxed());
        }
        let receiver = self
            .inner
            .interconnect
            .request_response_frames(&owner, request)
            .await
            .map_err(remote_wasm_failure)?;
        Ok(stream::try_unfold(receiver, |mut receiver| async move {
            let frame = receiver.next().await.map_err(remote_wasm_failure)?;
            Ok(frame.map(|frame| (frame, receiver)))
        })
        .boxed())
    }

    /// The runtime state at exactly `revision`, waiting while this node has not applied it yet.
    /// A node already past it cannot serve a read the coordinator planned at that revision.
    async fn runtime_state_at(
        &self,
        revision: u64,
    ) -> Result<ConsensusRuntimeState, StateInspectionRejection> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let state = self.inner.consensus.current_runtime_state().await;
            match state.revision.cmp(&revision) {
                Ordering::Equal => return Ok(state),
                Ordering::Greater => return Err(StateInspectionRejection::StaleContinuation),
                Ordering::Less => {
                    if self
                        .inner
                        .consensus
                        .wait_for_runtime_revision_after(state.revision)
                        .await
                        .is_none()
                    {
                        return Err(StateInspectionRejection::OwnerUnavailable);
                    }
                }
            }
        }
    }

    /// One unit's page read at its owner from the committed lifetimes at the request's revision
    /// and the checkpoints this node samples for the unit.
    async fn native_wasm_state_frames(
        &self,
        request: ReadWasmStatePage,
        deadline: Instant,
    ) -> Result<BoxStream<'static, WasmStatePageFrame>, StateInspectionRejection> {
        let local = ClusterNodeIdentity::new(
            self.inner.consensus.local_node_id().clone(),
            self.inner.cluster.local_incarnation(),
        );
        if request.target != local {
            return Err(StateInspectionRejection::OwnerUnavailable);
        }
        let state = self.runtime_state_at(request.control_revision).await?;
        let domain_schedule = state
            .schedule
            .domain(&request.domain)
            .ok_or(StateInspectionRejection::UnknownEntity)?;
        let scheduled_processor = domain_schedule
            .scheduled::<CreateWasmProcessor>(&request.processor)
            .ok_or(StateInspectionRejection::UnknownEntity)?;
        let placed = scheduled_processor.placed;
        if !placed.unit_executes_on(request.unit, local.node_id()) {
            return Err(StateInspectionRejection::OwnerUnavailable);
        }
        let scheduled = placed
            .placement
            .unit(request.unit)
            .ok_or(StateInspectionRejection::StaleContinuation)?;
        let epoch = placed
            .node
            .partition_parametrizer()
            .and_then(|parametrizer| domain_schedule.schedule.partition_epochs.get(parametrizer));
        let inherited = placed.node.has_inherited_partition_state(epoch);
        let processor = ModelName::from(&request.processor);
        let mut checkpoints = Vec::new();
        let mut sources = Vec::new();
        for sample in self
            .inner
            .runtime
            .sample_wasm_processor_checkpoints(&request.domain, &processor)
        {
            // An inherited key's lifetimes are the unit's whose placement holds them; otherwise
            // a branch belongs to the unit the schedule assigns its key to.
            let belongs = if inherited {
                sample.unit == request.unit
            } else {
                placed.unit_of_branch(sample.checkpoint.branch.as_ref()) == Some(request.unit)
            };
            if belongs {
                checkpoints.push(sample.checkpoint);
                sources.push(sample.source);
            }
        }
        let branch_recoveries = self
            .inner
            .runtime
            .wasm_branch_recoveries_by_unit(&request.domain, &processor)
            .remove(&request.unit)
            .unwrap_or_default();
        let selection = WasmUnitStateSelection::of_unit(
            scheduled,
            checkpoints,
            branch_recoveries,
            request.selection,
        )
        .map_err(|error| inspection_refusal(error, StateInspectionRejection::NotReady))?;
        let origin = wasm_origin(local, &selection);
        let executor = self.inner.runtime.inspection_executor();
        let replicas = scheduled.replica_nodes().len();
        let capacity = ReadWasmStatePage::entry_capacity(executor, replicas);
        let limit = usize::try_from(request.max_entries.min(capacity))
            .assured("an entry capacity bounded by one reply fits usize");
        let mut page = selection.page(request.after, limit);
        let entries = std::mem::take(&mut page.state.branches);
        let read = self.wasm_description_read_size(&SessionLimits::DEFAULT, replicas);
        let read_sections = u64::try_from(read.sections).assured("a section bound fits u64");
        let whole_read = WasmPageRoom {
            sections: read.sections,
            session_bytes: read.bytes,
            archived_bytes: ReadWasmStatePage::entry_room(executor, replicas),
        };
        let room = WasmPageRoom {
            sections: usize::try_from(request.max_sections.min(read_sections))
                .assured("a section budget bounded by the node's section bound fits usize"),
            session_bytes: request.max_bytes.min(read.bytes),
            archived_bytes: whole_read.archived_bytes,
        };
        let render_plan = if entries.iter().any(|entry| entry.checkpoint.is_some()) {
            Some(
                self.inner
                    .runtime
                    .wasm_description_plan(&request.domain, &processor)
                    .ok_or(StateInspectionRejection::OwnerUnavailable)?,
            )
        } else {
            None
        };
        let header = WasmStatePageFrame::Unit {
            origin,
            state: page.state,
        };
        let records = WasmOwnerRecords {
            service: self.clone(),
            render_plan,
            sources,
            entries: entries.into_iter(),
            room,
            whole_read,
            read,
            deadline,
            more: page.more,
            ended: false,
            wrote_entry: false,
        };
        // The test stream carries the fault selector alongside the reader.
        #[cfg(feature = "testing")]
        let records = stream::unfold(
            (records, request.domain, processor),
            |(mut owner, domain, processor)| async move {
                let record = owner.next(&domain, &processor).await?;
                Some((record, (owner, domain, processor)))
            },
        );
        #[cfg(not(feature = "testing"))]
        let records = stream::unfold(records, |mut owner| async move {
            owner.next().await.map(|record| (record, owner))
        });
        Ok(stream::once(std::future::ready(header))
            .chain(records)
            .boxed())
    }

    /// The most guest-state sections and bytes one entry's description may take in any read this
    /// node serves of a unit with `replicas` assigned replicas: its section bound, and the smaller
    /// of the session's transfer bound and the room one owner reply leaves for entries.
    fn wasm_description_read_size(
        &self,
        limits: &SessionLimits,
        replicas: usize,
    ) -> WasmDescriptionSize {
        let runtime = &self.inner.runtime;
        let session_bytes =
            u64::try_from(limits.transfer_bytes()).assured("a session limit fits u64");
        let entry_room = ReadWasmStatePage::entry_room(runtime.inspection_executor(), replicas);
        WasmDescriptionSize {
            sections: runtime
                .state_inspection_settings()
                .max_sections
                .value()
                .get(),
            bytes: session_bytes.min(entry_room),
        }
    }

    /// Answer what other nodes ask this one about the WASM processors it executes: state pages, and
    /// its report for a description.
    pub(in crate::application) fn register_wasm_state_inspection_interconnect_handlers(
        &self,
    ) -> error_stack::Result<(), AppError> {
        let wasm_state_page_service = self.clone();
        self.inner
            .interconnect
            .register_duplex_handler::<ReadWasmStatePage, _, _>(move |_context, request, _items| {
                let service = wasm_state_page_service.clone();
                async move {
                    let deadline = Instant::now()
                        .checked_add(request.read_remaining)
                        .ok_or_else(|| {
                            error_stack::Report::new(nervix_interconnect::StreamHandlerError::new(
                                "WASM state read duration cannot be represented",
                            ))
                        })?;
                    let records = match nervix_primitives::declare_timer!(
                        deadline,
                        "Bounds the wait by the operation's deadline",
                        timeout_at(
                            deadline,
                            service.native_wasm_state_frames(request, deadline),
                        )
                    )
                    .await
                    {
                        Ok(Ok(records)) => records,
                        result => stream::once(std::future::ready(WasmStatePageFrame::Refused(
                            match result {
                                Ok(Err(reason)) => reason,
                                _ => StateInspectionRejection::Deadline,
                            },
                        )))
                        .boxed(),
                    };
                    Ok(DuplexResponses::new(records.map(Ok)))
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        let description_service = self.clone();
        self.inner
            .interconnect
            .register_duplex_handler::<DescribeWasmProcessorUnits, _, _>(
                move |_context, request, _items| {
                    let service = description_service.clone();
                    async move {
                        let frames = match service.requested_wasm_report(request).await {
                            Ok(report) => {
                                report.into_frames(service.inner.runtime.inspection_executor())
                            }
                            Err(failure) => vec![WasmProcessorDescriptionFrame::Refused(failure)],
                        };
                        Ok(DuplexResponses::new(stream::iter(frames).map(Ok)))
                    }
                },
            )
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        Ok(())
    }
}

type WasmUnitFrames = BoxStream<'static, Result<WasmStatePageFrame, StateInspectionRejection>>;

impl SessionServiceImpl {
    /// The continuation that resumes `plan` after the entry `after` of `unit`.
    async fn wasm_continuation(
        &self,
        plan: &WasmInspectionPlan,
        unit: Unit,
        after: WasmStateEntryKey,
    ) -> Result<String, StateInspectionRejection> {
        let cursor = WasmStateInspectionCursor {
            control_revision: plan.control_revision,
            unit,
            after,
        };
        self.seal_continuation(
            plan.secret.as_ref(),
            &plan.continuation_scope,
            &cursor,
            plan.limits.string_bytes(),
        )
        .await
    }
}

fn remote_wasm_failure(
    error: error_stack::Report<nervix_interconnect::RequestError>,
) -> StateInspectionRejection {
    inspection_refusal(error, StateInspectionRejection::OwnerUnavailable)
}

async fn read_wasm_frame(
    stream: &mut WasmUnitFrames,
) -> Result<WasmStatePageFrame, StateInspectionRejection> {
    stream
        .next()
        .await
        .ok_or(StateInspectionRejection::OwnerUnavailable)?
}

async fn read_wasm_unit_header(
    stream: &mut WasmUnitFrames,
    target: &ClusterNodeIdentity,
) -> Result<(StateInspectionOrigin, WasmUnitStateInspection), StateInspectionRejection> {
    match read_wasm_frame(stream).await? {
        WasmStatePageFrame::Unit { origin, state }
            if origin.node == *target && state.branches.is_empty() =>
        {
            Ok((origin, state))
        }
        WasmStatePageFrame::Refused(reason) => Err(reason),
        _ => Err(StateInspectionRejection::OwnerUnavailable),
    }
}

/// Captured unit facts and the entries that have yet to be delivered.
struct WasmOwnerRecords {
    service: SessionServiceImpl,
    render_plan: Option<WasmDescriptionPlan>,
    sources: Vec<WasmDescriptionSource>,
    entries: std::vec::IntoIter<WasmBranchStateInspection>,
    room: WasmPageRoom,
    whole_read: WasmPageRoom,
    read: WasmDescriptionSize,
    deadline: Instant,
    more: bool,
    ended: bool,
    wrote_entry: bool,
}

impl WasmOwnerRecords {
    async fn next(
        &mut self,
        #[cfg(feature = "testing")] domain: &DomainName,
        #[cfg(feature = "testing")] processor: &ModelName,
    ) -> Option<WasmStatePageFrame> {
        #[cfg(feature = "testing")]
        use crate::WasmStatePageFault;

        nervix_primitives::task::consume_budget().await;
        if self.ended {
            return None;
        }
        if Instant::now() >= self.deadline {
            return Some(self.refuse(StateInspectionRejection::Deadline));
        }
        #[cfg(feature = "testing")]
        let fault = self
            .service
            .inner
            .runtime
            .fault_injection()
            .wasm_state_page_fault(domain, processor);
        #[cfg(feature = "testing")]
        if fault == Some(WasmStatePageFault::EveryReply) {
            return Some(self.refuse(StateInspectionRejection::ReplyTooLarge));
        }
        let Some(mut entry) = self.entries.next() else {
            return Some(self.end(self.more));
        };
        #[cfg(feature = "testing")]
        if self.wrote_entry {
            match fault {
                Some(WasmStatePageFault::BeyondOneEntry) => return Some(self.end(true)),
                Some(WasmStatePageFault::HoldAfterFirstEntry) => {
                    nervix_primitives::declare_timer!(
                        deadline,
                        "The injected hold ends at the inspection request's deadline",
                        nervix_primitives::time::sleep_until(self.deadline)
                    )
                    .await;
                    return Some(self.refuse(StateInspectionRejection::Deadline));
                }
                _ => {}
            }
        }
        let source = if let Some(plan) = &self.render_plan
            && entry.checkpoint.is_some()
        {
            let source = wasm_description_source(&self.sources, entry.key())
                .verified("a captured entry keeps its checkpoint source");
            entry.description = Some(
                self.service
                    .inner
                    .runtime
                    .render_wasm_state_description(plan, source, self.deadline)
                    .await,
            );
            Some((source, plan))
        } else {
            None
        };
        if Instant::now() >= self.deadline {
            return Some(self.refuse(StateInspectionRejection::Deadline));
        }
        let limits = SessionLimits::DEFAULT;
        let mut size = WasmEntrySize::of(&entry, &limits);
        #[cfg(not(feature = "testing"))]
        let reject_description = false;
        #[cfg(feature = "testing")]
        let reject_description = fault == Some(WasmStatePageFault::DescribedEntry)
            && entry.description.as_ref().is_some_and(|description| {
                matches!(
                    description.render,
                    nervix_models::WasmGuestStateRender::Described { .. }
                )
            });
        if let Some((source, plan)) = source
            && (!size.fits(&self.whole_read) || reject_description)
        {
            if self.wrote_entry && reject_description {
                return Some(self.end(true));
            }
            let measured = WasmDescriptionSize {
                sections: size.sections,
                bytes: size.bytes(),
            };
            entry.description = Some(source.exceeding_read(plan, measured, self.read));
            size = WasmEntrySize::of(&entry, &limits);
        }
        if size.session_bytes.is_none() {
            return Some(self.refuse(StateInspectionRejection::ReplyTooLarge));
        }
        if !size.fits(&self.room) {
            return Some(self.end(true));
        }
        self.room.spend(size);
        self.wrote_entry = true;
        Some(WasmStatePageFrame::Branch(entry))
    }

    fn end(&mut self, more: bool) -> WasmStatePageFrame {
        self.ended = true;
        WasmStatePageFrame::End { more }
    }

    fn refuse(&mut self, reason: StateInspectionRejection) -> WasmStatePageFrame {
        self.ended = true;
        WasmStatePageFrame::Refused(reason)
    }
}

#[cfg(all(test, feature = "testing"))]
#[path = "wasm_state_reply_tests.rs"]
mod reply_tests;

#[cfg(test)]
#[path = "wasm_state_description_tests.rs"]
mod description_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::num::NonZeroU64;

    use nervix_models::{
        FieldName, ParseAsType, WasmCheckpointState, WasmGuestStateDescription,
        WasmGuestStateField, WasmGuestStateRender, WasmGuestStateSection, WasmStateGeneration,
    };

    use super::*;

    /// An unparametrized entry whose newest save has revision 2, with a description of `sections`
    /// one-field sections when `sections` is `Some`.
    fn entry(sections: Option<usize>) -> WasmBranchStateInspection {
        let revision = NonZeroU64::new(2);
        let mut description = None;
        if let Some(count) = sections {
            let mut described = Vec::with_capacity(count);
            for index in 0..count {
                described.push(WasmGuestStateSection {
                    name: FieldName::parse(&format!("section_{index}"))
                        .assured("a generated section name follows the name rules"),
                    fields: vec![WasmGuestStateField {
                        name: FieldName::parse("count")
                            .assured("a literal field name follows the name rules"),
                        ty: ParseAsType::U32,
                        optional: false,
                    }],
                    rows: 1,
                });
            }
            description = Some(WasmGuestStateDescription {
                generation: WasmStateGeneration::FIRST,
                revision,
                render: WasmGuestStateRender::Described {
                    sections: described,
                },
            });
        }
        WasmBranchStateInspection {
            branch: None,
            checkpoint: Some(WasmCheckpointState {
                generation: WasmStateGeneration::FIRST,
                published_revision: revision,
                persisted_revision: None,
                replicas: Vec::new(),
                latest_save_failed: false,
            }),
            recovery: None,
            description,
        }
    }

    #[test]
    fn a_reply_budget_charges_each_returned_entry_and_refuses_an_owner_beyond_it() {
        let limits = SessionLimits::DEFAULT;
        let entries = [entry(Some(2)), entry(None)];
        let described_bytes = encoded_wasm_branch_entry_bytes(&entries[0], &limits)
            .assured("a described fixture entry encodes");
        let plain_bytes = encoded_wasm_branch_entry_bytes(&entries[1], &limits)
            .assured("a plain fixture entry encodes");
        let bytes = described_bytes
            .checked_add(plain_bytes)
            .assured("two fixture entries are a few hundred bytes");

        let mut budget = WasmReplyBudget {
            entries: 3,
            sections: 5,
            bytes: bytes.checked_add(10).assured("a fixture budget is small"),
        };
        let spend = |budget: &mut WasmReplyBudget| {
            entries
                .iter()
                .try_for_each(|entry| budget.spend(entry, &limits))
        };
        assert_eq!(spend(&mut budget), Ok(()));
        assert_eq!(budget.entries, 1);
        assert_eq!(budget.sections, 3);
        assert_eq!(budget.bytes, 10);

        let mut few_entries = WasmReplyBudget {
            entries: 1,
            sections: 2,
            bytes,
        };
        assert_eq!(
            spend(&mut few_entries),
            Err(StateInspectionRejection::ReplyTooLarge)
        );
        let mut few_sections = WasmReplyBudget {
            entries: 2,
            sections: 1,
            bytes,
        };
        assert_eq!(
            spend(&mut few_sections),
            Err(StateInspectionRejection::ReplyTooLarge)
        );
        let mut few_bytes = WasmReplyBudget {
            entries: 2,
            sections: 2,
            bytes: bytes
                .checked_sub(1)
                .assured("an encoded entry is not empty"),
        };
        assert_eq!(
            spend(&mut few_bytes),
            Err(StateInspectionRejection::ReplyTooLarge)
        );
    }

    #[test]
    fn an_entry_takes_its_sections_and_both_encoded_sizes_of_a_page() {
        let limits = SessionLimits::DEFAULT;
        let described = entry(Some(2));
        let size = WasmEntrySize::of(&described, &limits);
        assert_eq!(size.sections, 2);
        assert_eq!(
            size.session_bytes,
            Some(
                u64::try_from(
                    encoded_wasm_branch_entry_bytes(&described, &limits)
                        .assured("a described fixture entry encodes")
                )
                .assured("an encoded size fits u64")
            )
        );
        assert_eq!(
            size.archived_bytes,
            WasmStatePageFrame::archived_entry_bytes(&described)
        );
        assert_eq!(WasmEntrySize::of(&entry(None), &limits).sections, 0);

        let exact = WasmEntrySize {
            sections: 2,
            session_bytes: Some(100),
            archived_bytes: 120,
        };
        let room = WasmPageRoom {
            sections: 2,
            session_bytes: 100,
            archived_bytes: 120,
        };
        assert!(exact.fits(&room));
        assert!(!exact.fits(&WasmPageRoom {
            sections: 1,
            ..room
        }));
        assert!(!exact.fits(&WasmPageRoom {
            session_bytes: 99,
            ..room
        }));
        assert!(!exact.fits(&WasmPageRoom {
            archived_bytes: 119,
            ..room
        }));
        let unencodable = WasmEntrySize {
            session_bytes: None,
            ..exact
        };
        assert!(!unencodable.fits(&room));
        assert_eq!(exact.bytes(), 120);
        assert_eq!(unencodable.bytes(), 120);
        let session_larger = WasmEntrySize {
            session_bytes: Some(150),
            ..exact
        };
        assert_eq!(session_larger.bytes(), 150);

        let mut left = WasmPageRoom {
            sections: 3,
            session_bytes: 250,
            archived_bytes: 300,
        };
        left.spend(exact);
        assert_eq!(left.sections, 1);
        assert_eq!(left.session_bytes, 150);
        assert_eq!(left.archived_bytes, 180);
    }
}
