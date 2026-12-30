//! What `DESCRIBE WASM PROCESSOR` reports about a WASM processor's execution units across owners.
//!
//! Layer: control plane.
//! - **Owns.** Asking each owner of a WASM processor's units for its live metrics, unit checkpoint
//!   counts and live guest tallies, and answering other nodes' `DescribeWasmProcessorUnits`
//!   requests.
//! - **Depends on.** The committed schedule, the runtime's per-unit checkpoint summaries and live
//!   guest tallies, and the `DescribeWasmProcessorUnits` interconnect duplex request.
//! - **Must not know.** Guest bytes, checkpoint storage or replication, state-table scanning or
//!   how a guest executes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the boundary declared above")
)]

use std::collections::BTreeMap;

use error_stack::{Report, ResultExt as _};
use futures_util::{StreamExt as _, stream};
use nervix_execution::Executor;
use nervix_interconnect::{
    DescribeWasmProcessorUnits, DuplexResponses, RemoteOperationFailure, RemoteOperationSubject,
    WasmProcessorDescriptionFrame,
};
use nervix_models::{
    ClusterNodeName, CreateWasmProcessor, DomainName, ModelKind, ModelName, NodeRef, NodeSchedule,
    PlacedNode, ScheduledUnit, StateInspectionBranchSelection, Unit, WasmBranchRecovery,
    WasmCheckpointInspection, WasmProcessorName, WasmStateInspectionError, WasmUnitDescription,
    WasmUnitGuests, WasmUnitStateInspection, WasmUnitStateSelection,
};

use super::ObservationError;
use crate::application::{AppError, session_service::SessionServiceImpl};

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

    /// The description of every scheduled unit, in unit order.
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

    /// Answer what other nodes ask this one about the WASM processors it executes for `DESCRIBE`.
    pub(in crate::application) fn register_wasm_state_inspection_interconnect_handlers(
        &self,
    ) -> error_stack::Result<(), AppError> {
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

#[cfg(all(
    test,
    feature = "testing",
    not(any(feature = "shuttle", feature = "loom"))
))]
#[path = "wasm_state_description_tests.rs"]
mod description_tests;
