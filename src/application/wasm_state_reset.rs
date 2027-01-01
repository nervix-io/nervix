//! Leader-side coordination of durable WASM guest-state lifetime replacement.
//!
//! Layer: control plane.
//!
//! - **Owns.** Reset validation, cluster fencing, owner preparation, generation publication, and
//!   the readiness publication once the owner saved the first state of every fresh guest.
//! - **Depends on.** Consensus schedules, entity gates, the application revision barrier, the
//!   interconnect, and the runtime command that replaces branch-local guest instances.
//! - **Must not know.** Guest memory layout, checkpoint bytes, relay queues, or Plexus syntax.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::collections::BTreeSet;

use error_stack::{Report, ResultExt as _};
use futures_util::future::try_join_all;
use meticulous::OptionExt as _;
use nervix_consensus::{
    ConsensusError, DomainMutationLease, DomainPlanningInputs, ReplicatedTransaction,
};
use nervix_interconnect::{
    CoordinateWasmStateResetRequest, CoordinateWasmStateResetResponse, EntityGatePurpose,
    RemoteOperationSubject, WasmStateResetRuntimeAction as RemoteWasmStateResetRuntimeAction,
    WasmStateResetRuntimeRequest as RemoteWasmStateResetRuntimeRequest,
    WasmStateResetRuntimeResponse as RemoteWasmStateResetRuntimeResponse, WasmStateResetTarget,
};
use nervix_models::{
    ChangeDependencies, ClusterNodeName, CommandExecutionReference, DomainName, DomainStatus,
    ModelKind, ModelName, NodeRef, NodeUnitRef, RelayName, ResetWasmState, ResolvedParametrization,
    ResolvedStateBranchSelection, ScheduledDomain, WasmStateResetPhase, WasmStateResetReason,
    WasmStateResetScope,
};
#[cfg(feature = "testing")]
use nervix_recovery::NoReceiver as _;
use tracing::{debug, info, warn};

use super::{
    AppError,
    completion::ApplicationRevisionParticipants,
    entity_gate::{ClusterEntityGate, ClusterEntityGateScope, EntityGateParticipants, GateHolder},
    session_service::SessionServiceImpl,
};
use crate::{
    registry::{EntityGateEngagementOrder, RecordCarriers},
    runtime::{GuestWasmStateResetRequest, Runtime, WasmStateResetPreparation},
};

#[derive(Debug, thiserror::Error)]
pub(in crate::application) enum WasmStateResetError {
    #[error("another alteration is active in domain '{}'", .domain.as_str())]
    ConcurrentAlter { domain: DomainName },
    #[error("domain '{}' does not exist", .domain.as_str())]
    DomainUnavailable { domain: DomainName },
    #[error("domain '{}' is not running", .domain.as_str())]
    DomainNotRunning { domain: DomainName },
    #[error("WASM processor '{}' does not exist in domain '{}'", .processor.as_str(), .domain.as_str())]
    ProcessorUnavailable {
        domain: DomainName,
        processor: ModelName,
    },
    #[error("WASM processor '{}' has no execution owner in domain '{}'", .processor.as_str(), .domain.as_str())]
    OwnerUnavailable {
        domain: DomainName,
        processor: ModelName,
    },
    #[error("reset target does not match WASM processor '{}' parametrization in domain '{}'", .processor.as_str(), .domain.as_str())]
    InvalidTarget {
        domain: DomainName,
        processor: ModelName,
    },
    #[error("reset request '{}' conflicts with the reset already publishing for WASM processor '{}'", .request, .processor.as_str())]
    RequestConflict {
        processor: ModelName,
        request: CommandExecutionReference,
    },
    #[error("failed to establish the reset fence for WASM processor '{}'", .processor.as_str())]
    Gate { processor: ModelName },
    #[error("failed to prepare fresh guest state for WASM processor '{}'", .processor.as_str())]
    Prepare { processor: ModelName },
    #[error("failed to publish a new guest-state generation for WASM processor '{}'", .processor.as_str())]
    Publish { processor: ModelName },
    #[error("failed to abort the unpublished guest-state reset for WASM processor '{}'", .processor.as_str())]
    Abort { processor: ModelName },
    #[error("WASM processor '{}' reset was committed but its new lifetime is not usable", .processor.as_str())]
    CommittedNotUsable { processor: ModelName },
    #[error("WASM processor '{}' state reset was not coordinated", .processor.as_str())]
    Coordinator { processor: ModelName },
}

struct WasmStateResetPlan {
    inputs: DomainPlanningInputs,
    scheduled: ScheduledDomain,
    owners: Vec<ClusterNodeName>,
    relays: Vec<RelayName>,
    entity: NodeRef,
    scope: WasmStateResetScope,
    reason: WasmStateResetReason,
    branch_key: nervix_models::RemoteBranchKey,
    published: bool,
    ready: bool,
}

/// The cluster-wide gate that keeps new input of a reset's scope back while the reset runs.
#[derive(Clone, Copy)]
struct ClosedResetScope<'a> {
    gate: &'a ClusterEntityGate,
    /// When the gate opens by itself, whatever has become of the reset.
    deadline: nervix_primitives::time::Instant,
}

/// How the activation of a committed phase of a reset ended.
#[derive(Clone, Copy, PartialEq, Eq)]
enum PhaseActivation {
    /// Every node of the gate activated the phase.
    Activated,
    /// The gate opened by itself while an owner had yet to learn of the phase. No node acts on the
    /// coordinator's request any more, so each of them carries the committed phases out on its own.
    GateOver,
}

impl SessionServiceImpl {
    /// Apply the reset effect of one durable transaction step to the processor of the domain the
    /// transaction is bound to. Its request reference belongs to the queued statement and survives
    /// reconnects and leader changes unchanged.
    pub(in crate::application) async fn apply_transaction_wasm_state_reset(
        &self,
        transaction: &ReplicatedTransaction,
        reset: &ResetWasmState,
        request: &CommandExecutionReference,
    ) -> error_stack::Result<(), WasmStateResetError> {
        let domain = &transaction.domain;
        let processor = ModelName::from(&reset.processor);
        let inputs = self.inner.consensus.domain_planning_inputs(domain).await;
        let entity = NodeRef::new(ModelKind::WasmProcessor, processor.clone());
        let scheduled_node = inputs
            .schedule()
            .and_then(|schedule| schedule.nodes.get(&entity));
        let scheduled_node = scheduled_node.ok_or_else(|| {
            Report::new(WasmStateResetError::ProcessorUnavailable {
                domain: domain.clone(),
                processor: processor.clone(),
            })
        })?;
        let parametrization = scheduled_node
            .resolved_parametrization
            .as_ref()
            .ok_or_else(|| {
                Report::new(WasmStateResetError::ProcessorUnavailable {
                    domain: domain.clone(),
                    processor: processor.clone(),
                })
            })?;
        let selection = reset.scope.resolve(parametrization).map_err(|error| {
            error.change_context(WasmStateResetError::InvalidTarget {
                domain: domain.clone(),
                processor: processor.clone(),
            })
        })?;
        let target = match selection {
            ResolvedStateBranchSelection::Unparametrized => WasmStateResetTarget::Unparametrized,
            ResolvedStateBranchSelection::AllBranches => WasmStateResetTarget::AllBranches,
            ResolvedStateBranchSelection::Branch { fields, .. } => {
                WasmStateResetTarget::Branch(nervix_models::RemoteBranchKey::Direct(fields.into()))
            }
        };
        self.reset_wasm_processor_state(
            domain,
            &processor,
            request.clone(),
            target,
            WasmStateResetReason::Transaction,
            transaction.domain_mutation(),
        )
        .await
    }

    /// Register everything this node runs for coordinated WASM state resets: the interconnect
    /// handlers that carry one between nodes, and the coordinator that turns a guest's request
    /// into one.
    pub(super) fn register_wasm_state_reset_service(
        &self,
        shutdown: nervix_primitives::sync::CancellationToken,
    ) -> error_stack::Result<(), AppError> {
        self.register_guest_wasm_state_reset_coordinator(shutdown);
        let service = self.clone();
        self.inner
            .interconnect
            .register_handler::<RemoteWasmStateResetRuntimeRequest, _, _>(
                move |_context, request| {
                    let service = service.clone();
                    async move {
                        RemoteWasmStateResetRuntimeResponse {
                            result: service
                                .handle_wasm_state_reset_runtime_request(request)
                                .await,
                        }
                    }
                },
            )
            .change_context(AppError::RegisterInterconnectRequestHandler)?;

        let service = self.clone();
        self.inner
            .interconnect
            .register_handler::<CoordinateWasmStateResetRequest, _, _>(move |_context, request| {
                let service = service.clone();
                async move {
                    let subject = RemoteOperationSubject::entity(
                        &request.domain,
                        ModelKind::WasmProcessor,
                        request.processor.clone(),
                    );
                    let result = service
                        .reset_wasm_processor_state(
                            &request.domain,
                            &request.processor,
                            request.request,
                            request.target,
                            request.reason,
                            None,
                        )
                        .await
                        .map_err(|error| {
                            nervix_interconnect::RemoteOperationFailure::failed(
                                subject,
                                format!("{error:#}"),
                            )
                        });
                    CoordinateWasmStateResetResponse { result }
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)
    }

    #[cfg(feature = "testing")]
    pub(super) fn register_wasm_state_reset_test_coordinator(
        &self,
        fault_injection: &crate::fault_injection::FaultInjection,
        shutdown: nervix_primitives::sync::CancellationToken,
    ) {
        let mut reset_requests = fault_injection
            .register_wasm_state_reset_coordinator(self.inner.consensus.local_node_id().clone());
        let service = self.clone();
        self.inner.service_tasks.spawn(async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                let request = nervix_primitives::select! {
                    _ = shutdown.cancelled() => break,
                    request = reset_requests.recv() => request,
                };
                let Some(request) = request else {
                    break;
                };
                let result = service
                    .handle_wasm_state_reset_test_request(
                        request.domain,
                        request.processor,
                        request.reference,
                        request.target,
                    )
                    .await;
                request
                    .response
                    .send(result)
                    .means_peer_left("WASM state reset test requester");
            }
        });
    }

    #[cfg(feature = "testing")]
    async fn handle_wasm_state_reset_test_request(
        &self,
        domain: DomainName,
        processor: ModelName,
        reference: CommandExecutionReference,
        target: crate::fault_injection::WasmStateResetRequestTarget,
    ) -> error_stack::Result<(), crate::fault_injection::WasmStateResetRequestError> {
        let target = match target {
            crate::fault_injection::WasmStateResetRequestTarget::Unparametrized => {
                WasmStateResetTarget::Unparametrized
            }
            crate::fault_injection::WasmStateResetRequestTarget::Branch(branch) => {
                WasmStateResetTarget::Branch(nervix_models::RemoteBranchKey::Direct(branch.into()))
            }
            crate::fault_injection::WasmStateResetRequestTarget::AllBranches => {
                WasmStateResetTarget::AllBranches
            }
        };
        let failed = || crate::fault_injection::WasmStateResetRequestError::ResetFailed {
            processor: processor.clone(),
        };
        self.coordinate_wasm_state_reset(
            &domain,
            &processor,
            reference,
            target,
            WasmStateResetReason::Operator,
        )
        .await
        .change_context_lazy(failed)
    }

    /// Run one reset where it is coordinated: on the leader, which serializes it with every other
    /// mutation of the domain. A request that starts on another node is forwarded there.
    pub(in crate::application) async fn coordinate_wasm_state_reset(
        &self,
        domain: &DomainName,
        processor: &ModelName,
        request: CommandExecutionReference,
        target: WasmStateResetTarget,
        reason: WasmStateResetReason,
    ) -> error_stack::Result<(), WasmStateResetError> {
        let uncoordinated = || WasmStateResetError::Coordinator {
            processor: processor.clone(),
        };
        if let Some(leader) = self.inner.consensus.current_leader().await
            && &leader != self.inner.consensus.local_node_id()
        {
            let response = self
                .inner
                .interconnect
                .request(
                    &leader,
                    CoordinateWasmStateResetRequest {
                        domain: domain.clone(),
                        processor: processor.clone(),
                        request,
                        target,
                        reason,
                    },
                )
                .await
                .change_context_lazy(uncoordinated)?;
            // The coordinator's own answer is what a caller acts on, so it stays a context of its
            // own rather than an attachment the rendered error drops.
            return response
                .result
                .map_err(Report::new)
                .change_context_lazy(uncoordinated);
        }
        self.reset_wasm_processor_state(domain, processor, request, target, reason, None)
            .await
    }

    /// Start the task that coordinates the state resets this node's WASM guests ask for.
    ///
    /// A branch task fences itself and hands its request to the runtime; this task is what turns
    /// that request into the one coordinated reset every trigger shares, so a guest-requested reset
    /// gives the same guarantees as an operator's.
    fn register_guest_wasm_state_reset_coordinator(
        &self,
        shutdown: nervix_primitives::sync::CancellationToken,
    ) {
        let mut requests = self
            .inner
            .runtime
            .attach_guest_wasm_state_reset_coordinator();
        let service = self.clone();
        self.inner.service_tasks.spawn(async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                let request = nervix_primitives::select! {
                    _ = shutdown.cancelled() => break,
                    request = requests.next() => request,
                };
                let Some(request) = request else {
                    break;
                };
                service.coordinate_guest_wasm_state_reset(request).await;
            }
        });
    }

    /// Replace the guest-state lifetime one branch asked to leave behind.
    ///
    /// A failure that never reached the branch leaves it fenced, and the next input that branch
    /// refuses re-states the request, so nothing is retried here. A failure the owner reported
    /// after it stopped the branch has already restored it, and the guest that continues in the
    /// lifetime the reset could not replace asks again from its next callback. Either way, asking
    /// was never proof that a new lifetime began, so the failure is reported.
    async fn coordinate_guest_wasm_state_reset(&self, request: GuestWasmStateResetRequest) {
        if self.guest_wasm_state_reset_is_obsolete(&request).await {
            debug!(
                domain = request.domain().as_str(),
                processor = request.processor().as_str(),
                generation = %request.generation(),
                "skipped a WASM guest state reset whose generation was already replaced"
            );
            return;
        }
        let result = self
            .coordinate_wasm_state_reset(
                request.domain(),
                request.processor(),
                request.reference(),
                request.target(),
                WasmStateResetReason::Guest,
            )
            .await;
        if let Err(error) = result {
            self.inner.runtime.report_error(format!(
                "wasm processor '{}' in domain '{}' could not replace the guest-state lifetime \
                 its guest requested: {error:#}",
                request.processor().as_str(),
                request.domain().as_str(),
            ));
        }
    }

    /// Whether the lifetime this request asked to leave behind is already gone, which is the one
    /// way a guest's request stops meaning anything. Coordinating it then would replace the
    /// lifetime that replaced it instead. The branch's own generation is its partition's record,
    /// which this node, the one whose branch asked, reads from its view of the partition.
    async fn guest_wasm_state_reset_is_obsolete(
        &self,
        request: &GuestWasmStateResetRequest,
    ) -> bool {
        let inputs = self
            .inner
            .consensus
            .domain_planning_inputs(request.domain())
            .await;
        let Some(scheduled) = inputs.scheduled() else {
            return true;
        };
        let entity = NodeRef::new(ModelKind::WasmProcessor, request.processor().clone());
        let Some(placed) = scheduled.node(&entity) else {
            return true;
        };
        let Some(generations) =
            placed.wasm_state_generations_of_key(request.branch_fingerprint(), request.unit())
        else {
            return true;
        };
        let own = match request.key() {
            Some(key) => self.inner.runtime.current_branch_wasm_generation(
                request.domain(),
                request.processor(),
                key,
            ),
            None => None,
        };
        generations.of_branch(own) != request.generation()
    }

    pub(in crate::application) async fn reset_wasm_processor_state(
        &self,
        domain: &DomainName,
        processor: &ModelName,
        request: CommandExecutionReference,
        target: WasmStateResetTarget,
        reason: WasmStateResetReason,
        mutation: Option<&DomainMutationLease>,
    ) -> error_stack::Result<(), WasmStateResetError> {
        let Some(_alter_guard) = self.inner.runtime.try_begin_domain_alter(domain) else {
            return Err(Report::new(WasmStateResetError::ConcurrentAlter {
                domain: domain.clone(),
            }));
        };
        let mut plan = self
            .plan_wasm_state_reset(domain, processor, &request, target.clone(), reason)
            .await?;
        // A Publishing schedule whose owner could not start its fresh guests cannot pass the normal
        // cluster-wide application barrier: that same owner is the node the barrier is waiting
        // for. Its processor scope is already fenced by the published reset, so the matching
        // request re-enters coordination directly and repairs that revision under a new cluster
        // gate. Every other request first catches this node up in the usual way.
        if !plan.published {
            self.apply_current_cluster_state()
                .await
                .change_context_lazy(|| WasmStateResetError::Prepare {
                    processor: processor.clone(),
                })?;
            plan = self
                .plan_wasm_state_reset(domain, processor, &request, target, reason)
                .await?;
        }
        let purpose = EntityGatePurpose::WasmStateReset(plan.scope);
        let deadline = nervix_primitives::time::Instant::now()
            .checked_add(self.inner.runtime.entity_gate_deadline())
            .assured("the configured entity-gate duration stays within the monotonic clock");
        let gate = self
            .engage_cluster_entity_gates(
                ClusterEntityGateScope {
                    domain,
                    relays: &plan.relays,
                    targets: &nervix_models::EntityGateTargets::Entities(vec![plan.entity.clone()]),
                    purpose,
                    holder: GateHolder::Coordinator,
                    participants: EntityGateParticipants::EveryAvailableNode,
                    required_live_nodes: &[],
                    // The gate fences dispatch only and waits for no ingestor's records.
                    carriers: &RecordCarriers::default(),
                    engagement_order: &EntityGateEngagementOrder::of(&plan.scheduled, &plan.relays),
                },
                deadline,
                None,
            )
            .await
            .change_context_lazy(|| WasmStateResetError::Gate {
                processor: processor.clone(),
            })?;

        #[cfg(feature = "testing")]
        self.inner.runtime.pause_entity_gate_if_armed(domain).await;

        // Engagement publishes a branch-selective gate and waits for every dispatch permit that
        // entered that scope before publication. The processor's unit then lets each selected
        // branch run what already waits for it before it replaces the branch's task, so waiting on
        // domain-wide counters here would unnecessarily stop sibling branches.
        let closed = ClosedResetScope {
            gate: &gate,
            deadline,
        };
        let result = self
            .reset_wasm_processor_state_while_gated(
                domain, processor, &request, plan, closed, mutation,
            )
            .await;
        self.release_cluster_entity_gates(gate).await;
        result
    }

    async fn plan_wasm_state_reset(
        &self,
        domain: &DomainName,
        processor: &ModelName,
        request: &CommandExecutionReference,
        target: WasmStateResetTarget,
        reason: WasmStateResetReason,
    ) -> error_stack::Result<WasmStateResetPlan, WasmStateResetError> {
        let inputs = self.inner.consensus.domain_planning_inputs(domain).await;
        let Some(state) = inputs.state() else {
            return Err(Report::new(WasmStateResetError::DomainUnavailable {
                domain: domain.clone(),
            }));
        };
        if state.status != DomainStatus::Running {
            return Err(Report::new(WasmStateResetError::DomainNotRunning {
                domain: domain.clone(),
            }));
        }
        let Some(scheduled) = inputs.scheduled().cloned() else {
            return Err(Report::new(WasmStateResetError::ProcessorUnavailable {
                domain: domain.clone(),
                processor: processor.clone(),
            }));
        };
        let entity = NodeRef::new(ModelKind::WasmProcessor, processor.clone());
        let Some(placed) = scheduled.node(&entity) else {
            return Err(Report::new(WasmStateResetError::ProcessorUnavailable {
                domain: domain.clone(),
                processor: processor.clone(),
            }));
        };
        let units = &placed.placement.units;
        let Some(wasm) = placed.node.wasm_processor() else {
            return Err(Report::new(WasmStateResetError::ProcessorUnavailable {
                domain: domain.clone(),
                processor: processor.clone(),
            }));
        };
        let (scope, branch_key) = Self::resolve_wasm_state_reset_target(
            domain,
            processor,
            placed.node.resolved_parametrization.as_ref(),
            target,
        )?;
        let selected_units = placed.units_for_wasm_state_scope(&scope);
        if units
            .values()
            .filter_map(|unit| unit.wasm_state_reset.as_ref())
            .any(|current| {
                (current.request() == request
                    && (current.scope() != &scope || current.reason() != reason))
                    || (current.request() != request
                        && current.phase() == WasmStateResetPhase::Publishing)
            })
        {
            return Err(Report::new(WasmStateResetError::RequestConflict {
                processor: processor.clone(),
                request: request.clone(),
            }));
        }
        let mut published_units = 0usize;
        let mut ready_units = 0usize;
        for unit in &selected_units {
            if let Some(current) = units[unit].wasm_state_reset.as_ref() {
                if current.request() == request {
                    if current.scope() != &scope || current.reason() != reason {
                        return Err(Report::new(WasmStateResetError::RequestConflict {
                            processor: processor.clone(),
                            request: request.clone(),
                        }));
                    }
                    published_units += 1;
                    if current.phase() == WasmStateResetPhase::Ready {
                        ready_units += 1;
                    }
                } else if current.phase() == WasmStateResetPhase::Publishing {
                    return Err(Report::new(WasmStateResetError::RequestConflict {
                        processor: processor.clone(),
                        request: request.clone(),
                    }));
                }
            }
        }
        if selected_units.is_empty() {
            return Err(Report::new(WasmStateResetError::InvalidTarget {
                domain: domain.clone(),
                processor: processor.clone(),
            }));
        }
        let published = published_units == selected_units.len();
        let ready = ready_units == selected_units.len();
        let mut owners = BTreeSet::new();
        for unit in selected_units {
            let owner = units[&unit].execution_node().cloned().ok_or_else(|| {
                Report::new(WasmStateResetError::OwnerUnavailable {
                    domain: domain.clone(),
                    processor: processor.clone(),
                })
            })?;
            owners.insert(owner);
        }
        let owners = owners.into_iter().collect();
        let relays = wasm.from.relays().to_vec();
        Ok(WasmStateResetPlan {
            inputs,
            scheduled,
            owners,
            relays,
            entity,
            scope,
            reason,
            branch_key,
            published,
            ready,
        })
    }

    fn resolve_wasm_state_reset_target(
        domain: &DomainName,
        processor: &ModelName,
        parametrization: Option<&ResolvedParametrization>,
        target: WasmStateResetTarget,
    ) -> error_stack::Result<
        (WasmStateResetScope, nervix_models::RemoteBranchKey),
        WasmStateResetError,
    > {
        let invalid = || WasmStateResetError::InvalidTarget {
            domain: domain.clone(),
            processor: processor.clone(),
        };
        let target = match target {
            WasmStateResetTarget::BranchInUnit { key, .. } => WasmStateResetTarget::Branch(*key),
            target => target,
        };
        match (parametrization, target) {
            (
                Some(ResolvedParametrization::Unparametrized),
                WasmStateResetTarget::Unparametrized,
            ) => Ok((
                WasmStateResetScope::Unparametrized,
                nervix_models::RemoteBranchKey::Unparametrized,
            )),
            (
                Some(ResolvedParametrization::Parametrized { schema, .. }),
                WasmStateResetTarget::AllBranches,
            ) if !schema.fields.is_empty() => Ok((
                WasmStateResetScope::AllBranches,
                nervix_models::RemoteBranchKey::Unparametrized,
            )),
            (
                Some(ResolvedParametrization::Parametrized { schema, .. }),
                WasmStateResetTarget::Branch(fields),
            ) if !schema.fields.is_empty() => {
                let Some(key_fields) = fields.fields() else {
                    return Err(Report::new(invalid()));
                };
                let supplied = key_fields
                    .iter()
                    .map(|field| field.name.as_str())
                    .collect::<BTreeSet<_>>();
                let expected = schema
                    .fields
                    .iter()
                    .map(|field| field.name.as_str())
                    .collect::<BTreeSet<_>>();
                if supplied.len() != key_fields.len() || supplied != expected {
                    return Err(Report::new(invalid()));
                }
                let scope = Runtime::wasm_state_reset_branch_scope(processor, fields.clone())
                    .change_context_lazy(invalid)?;
                Ok((scope, fields))
            }
            _ => Err(Report::new(invalid())),
        }
    }

    async fn reset_wasm_processor_state_while_gated(
        &self,
        domain: &DomainName,
        processor: &ModelName,
        request: &CommandExecutionReference,
        mut plan: WasmStateResetPlan,
        closed: ClosedResetScope<'_>,
        mutation: Option<&DomainMutationLease>,
    ) -> error_stack::Result<(), WasmStateResetError> {
        let gate = closed.gate;
        let reason = plan.reason;
        if plan.ready {
            self.activate_wasm_state_reset_schedule(
                closed,
                &plan.owners,
                processor,
                request,
                plan.scope,
            )
            .await
            .change_context_lazy(|| WasmStateResetError::CommittedNotUsable {
                processor: processor.clone(),
            })?;
            return Ok(());
        }

        self.send_wasm_state_reset_actions(
            &plan.owners,
            gate,
            processor,
            request,
            plan.scope,
            RemoteWasmStateResetRuntimeAction::Prepare {
                branch_key: plan.branch_key.clone(),
                published: plan.published,
            },
        )
        .await
        .change_context_lazy(|| WasmStateResetError::Prepare {
            processor: processor.clone(),
        })?;

        if !plan.published {
            let ScheduledDomain {
                schedule,
                placement,
            } = &mut plan.scheduled;
            let node = schedule
                .nodes
                .get(&plan.entity)
                .verified("the reset plan retained the WASM node it resolved");
            let began = placement
                .of_mut(&plan.entity)
                .verified("the reset plan selected units of the WASM node it resolved")
                .begin_wasm_state_reset(
                    request.clone(),
                    plan.scope,
                    reason,
                    node.resolved_parametrization.as_ref(),
                );
            if !began {
                self.abort_unpublished_wasm_state_reset(
                    &plan.owners,
                    gate,
                    processor,
                    request,
                    plan.scope,
                )
                .await?;
                return Err(Report::new(WasmStateResetError::Publish {
                    processor: processor.clone(),
                }));
            }
            if self
                .inner
                .runtime
                .wasm_reset_publication_failure_is_enabled(domain)
            {
                self.abort_unpublished_wasm_state_reset(
                    &plan.owners,
                    gate,
                    processor,
                    request,
                    plan.scope,
                )
                .await?;
                self.inner
                    .runtime
                    .deliver_wasm_reset_publication_failure(domain);
                return Err(Report::new(WasmStateResetError::Publish {
                    processor: processor.clone(),
                }));
            }
            #[cfg(feature = "testing")]
            if self
                .inner
                .runtime
                .take_armed_schedule_publication_fault(domain)
            {
                self.abort_unpublished_wasm_state_reset(
                    &plan.owners,
                    gate,
                    processor,
                    request,
                    plan.scope,
                )
                .await?;
                return Err(Report::new(WasmStateResetError::Publish {
                    processor: processor.clone(),
                }));
            }
            let publication = if self
                .inner
                .runtime
                .take_wasm_reset_publication_authority_loss(domain)
            {
                Err(Report::new(ConsensusError::LeadershipLost {
                    observed: nervix_consensus::LeadershipObservation::NoLeader,
                }))
            } else {
                // The reset can only be activated by the runs that hold its gate, and it is the only
                // one its processor has in progress.
                let units = plan.scheduled.placement.of(&plan.entity).units.keys();
                let held = ChangeDependencies {
                    units: units
                        .map(|unit| NodeUnitRef::new(plan.entity.clone(), *unit))
                        .collect(),
                    runs: gate.nodes().into_iter().collect(),
                };
                let reset = plan.inputs.guest_state_change(&plan.scheduled);
                self.inner
                    .consensus
                    .change_domain_schedule(plan.inputs.depending_on(reset, &held), mutation)
                    .await
            };
            if let Err(error) = publication {
                let observed = self.inner.consensus.domain_planning_inputs(domain).await;
                if Self::schedule_has_wasm_reset(
                    observed.scheduled(),
                    &plan.entity,
                    request,
                    plan.scope,
                    WasmStateResetPhase::Publishing,
                ) {
                    plan.published = true;
                } else {
                    self.abort_unpublished_wasm_state_reset(
                        &plan.owners,
                        gate,
                        processor,
                        request,
                        plan.scope,
                    )
                    .await?;
                    return Err(error.change_context(WasmStateResetError::Publish {
                        processor: processor.clone(),
                    }));
                }
            } else {
                plan.published = true;
                info!(
                    domain = domain.as_str(),
                    processor = processor.as_str(),
                    scope = plan.scope.kind(),
                    reason = reason.as_ref(),
                    "WASM guest-state reset generation published"
                );
            }
        }

        let publication = self
            .activate_wasm_state_reset_schedule(
                closed,
                &plan.owners,
                processor,
                request,
                plan.scope,
            )
            .await
            .change_context_lazy(|| WasmStateResetError::CommittedNotUsable {
                processor: processor.clone(),
            })?;

        let ready_inputs = self.inner.consensus.domain_planning_inputs(domain).await;
        let ready_already_committed = Self::schedule_has_wasm_reset(
            ready_inputs.scheduled(),
            &plan.entity,
            request,
            plan.scope,
            WasmStateResetPhase::Ready,
        );
        if !ready_already_committed {
            let mut ready = ready_inputs.scheduled().cloned().ok_or_else(|| {
                Report::new(WasmStateResetError::CommittedNotUsable {
                    processor: processor.clone(),
                })
            })?;
            let placement = ready.placement.of_mut(&plan.entity).ok_or_else(|| {
                Report::new(WasmStateResetError::CommittedNotUsable {
                    processor: processor.clone(),
                })
            })?;
            if !placement.complete_wasm_state_reset(request) {
                return Err(Report::new(WasmStateResetError::CommittedNotUsable {
                    processor: processor.clone(),
                }));
            }
            #[cfg(feature = "testing")]
            if self
                .inner
                .runtime
                .take_wasm_reset_readiness_publication_failure(domain)
            {
                return Err(Report::new(WasmStateResetError::CommittedNotUsable {
                    processor: processor.clone(),
                }));
            }
            if let Err(error) = self
                .inner
                .consensus
                .change_domain_schedule(ready_inputs.guest_state_change(&ready), mutation)
                .await
            {
                let observed = self.inner.consensus.domain_planning_inputs(domain).await;
                if !Self::schedule_has_wasm_reset(
                    observed.scheduled(),
                    &plan.entity,
                    request,
                    plan.scope,
                    WasmStateResetPhase::Ready,
                ) {
                    return Err(
                        error.change_context(WasmStateResetError::CommittedNotUsable {
                            processor: processor.clone(),
                        }),
                    );
                }
            }
        }

        // Without its gate the reset ends here: `Ready` is committed, so an owner that is behind
        // carries the whole reset out once it learns of it.
        if publication == PhaseActivation::GateOver {
            return Ok(());
        }
        let readiness = self
            .activate_wasm_state_reset_schedule(
                closed,
                &plan.owners,
                processor,
                request,
                plan.scope,
            )
            .await
            .change_context_lazy(|| WasmStateResetError::CommittedNotUsable {
                processor: processor.clone(),
            })?;
        if readiness == PhaseActivation::GateOver {
            return Ok(());
        }
        info!(
            domain = domain.as_str(),
            processor = processor.as_str(),
            scope = plan.scope.kind(),
            reason = reason.as_ref(),
            "WASM guest-state reset became usable"
        );
        Ok(())
    }

    fn schedule_has_wasm_reset(
        scheduled: Option<&ScheduledDomain>,
        entity: &NodeRef,
        request: &CommandExecutionReference,
        scope: WasmStateResetScope,
        phase: WasmStateResetPhase,
    ) -> bool {
        let Some(scheduled) = scheduled else {
            return false;
        };
        let Some(placed) = scheduled.node(entity) else {
            return false;
        };
        let selected = placed.units_for_wasm_state_scope(&scope);
        !selected.is_empty()
            && selected.iter().all(|unit| {
                placed.placement.units[unit]
                    .wasm_state_reset
                    .as_ref()
                    .is_some_and(|reset| {
                        reset.request() == request
                            && reset.scope() == &scope
                            && reset.phase() == phase
                    })
            })
    }

    async fn abort_unpublished_wasm_state_reset(
        &self,
        owners: &[ClusterNodeName],
        gate: &ClusterEntityGate,
        processor: &ModelName,
        request: &CommandExecutionReference,
        scope: WasmStateResetScope,
    ) -> error_stack::Result<(), WasmStateResetError> {
        self.send_wasm_state_reset_actions(
            owners,
            gate,
            processor,
            request,
            scope,
            RemoteWasmStateResetRuntimeAction::Abort,
        )
        .await
        .change_context_lazy(|| WasmStateResetError::Abort {
            processor: processor.clone(),
        })
    }

    /// Activates the phase of the reset this leader committed last on every node of the gate, the
    /// replicas before the owners.
    ///
    /// A node learns of a commit a moment after the leader. Asked before that, it finds nothing new
    /// to apply and answers as if it had activated the phase. A replica may be that late, since it
    /// installs the schedule on its own. An owner may not: the gate opens once the last phase is
    /// activated, and an owner that finds it open before it knows that its reset is ready takes the
    /// reset for stopped and refuses the input it kept waiting. So the owners are asked only once
    /// each of them applied the commit. A wait that outlasts the gate has nothing left to hold back
    /// for them, and leaves the phase to the owners.
    async fn activate_wasm_state_reset_schedule(
        &self,
        closed: ClosedResetScope<'_>,
        owners: &[ClusterNodeName],
        processor: &ModelName,
        request: &CommandExecutionReference,
        scope: WasmStateResetScope,
    ) -> error_stack::Result<PhaseActivation, WasmStateResetError> {
        let gate = closed.gate;
        let committed = self.inner.consensus.current_runtime_revision().await;
        let nodes = gate.nodes();
        let replica_activations =
            nodes
                .iter()
                .filter(|node| !owners.contains(node))
                .map(|node| async move {
                    self.send_wasm_state_reset_action(
                        node,
                        gate,
                        processor,
                        request,
                        scope,
                        RemoteWasmStateResetRuntimeAction::ActivateCommittedSchedule,
                    )
                    .await
                    .change_context_lazy(|| {
                        WasmStateResetError::CommittedNotUsable {
                            processor: processor.clone(),
                        }
                    })
                });
        try_join_all(replica_activations).await?;
        let owning_nodes = owners.iter().cloned().collect::<BTreeSet<_>>();
        let applied = self
            .wait_until_revision_applied(
                committed,
                ApplicationRevisionParticipants::LiveAmong(&owning_nodes),
                closed.deadline,
            )
            .await;
        if let Err(error) = applied {
            warn!(
                domain = gate.domain.as_str(),
                processor = processor.as_str(),
                error = %format_args!("{error:#}"),
                "the gate of a WASM guest-state reset opened before every owner had learned of \
                 the reset; an owner refuses the input the reset covers until it has carried the \
                 reset out"
            );
            return Ok(PhaseActivation::GateOver);
        }
        self.send_wasm_state_reset_actions(
            owners,
            gate,
            processor,
            request,
            scope,
            RemoteWasmStateResetRuntimeAction::ActivateCommittedSchedule,
        )
        .await
        .change_context_lazy(|| WasmStateResetError::CommittedNotUsable {
            processor: processor.clone(),
        })?;
        Ok(PhaseActivation::Activated)
    }

    async fn send_wasm_state_reset_actions(
        &self,
        nodes: &[ClusterNodeName],
        gate: &ClusterEntityGate,
        processor: &ModelName,
        request: &CommandExecutionReference,
        scope: WasmStateResetScope,
        action: RemoteWasmStateResetRuntimeAction,
    ) -> error_stack::Result<(), WasmStateResetError> {
        let mut abort_failure: Option<Report<WasmStateResetError>> = None;
        for (index, node) in nodes.iter().enumerate() {
            nervix_primitives::task::consume_budget().await;
            if let Err(mut error) = self
                .send_wasm_state_reset_action(node, gate, processor, request, scope, action.clone())
                .await
            {
                if matches!(action, RemoteWasmStateResetRuntimeAction::Abort) {
                    match &mut abort_failure {
                        Some(failure) => failure.extend_one(error),
                        None => abort_failure = Some(error),
                    }
                    continue;
                }
                if matches!(
                    action,
                    RemoteWasmStateResetRuntimeAction::Prepare {
                        published: false,
                        ..
                    }
                ) {
                    // An unpublished preparation can be rolled back. Include the failing peer:
                    // its response can be lost after it prepared its local units.
                    for prepared in &nodes[..=index] {
                        nervix_primitives::task::consume_budget().await;
                        if let Err(abort) = self
                            .send_wasm_state_reset_action(
                                prepared,
                                gate,
                                processor,
                                request,
                                scope,
                                RemoteWasmStateResetRuntimeAction::Abort,
                            )
                            .await
                        {
                            error.extend_one(abort);
                        }
                    }
                }
                return Err(error);
            }
        }
        if let Some(error) = abort_failure {
            return Err(error);
        }
        Ok(())
    }

    async fn send_wasm_state_reset_action(
        &self,
        node: &ClusterNodeName,
        gate: &ClusterEntityGate,
        processor: &ModelName,
        request: &CommandExecutionReference,
        scope: WasmStateResetScope,
        action: RemoteWasmStateResetRuntimeAction,
    ) -> error_stack::Result<(), WasmStateResetError> {
        if node == self.inner.consensus.local_node_id() {
            return match action {
                RemoteWasmStateResetRuntimeAction::Prepare {
                    branch_key,
                    published,
                } => {
                    let preparation = WasmStateResetPreparation::from_remote(
                        processor,
                        request.clone(),
                        scope,
                        branch_key,
                        published,
                    )
                    .change_context_lazy(|| WasmStateResetError::Prepare {
                        processor: processor.clone(),
                    })?;
                    self.inner
                        .runtime
                        .prepare_wasm_state_reset(
                            gate.coordination(),
                            &gate.domain,
                            processor,
                            preparation,
                        )
                        .await
                        .change_context_lazy(|| WasmStateResetError::Prepare {
                            processor: processor.clone(),
                        })
                }
                RemoteWasmStateResetRuntimeAction::ActivateCommittedSchedule => {
                    self.inner
                        .runtime
                        .verify_wasm_state_reset_gate(
                            gate.coordination(),
                            &gate.domain,
                            processor,
                            scope,
                        )
                        .change_context_lazy(|| WasmStateResetError::Gate {
                            processor: processor.clone(),
                        })?;
                    self.apply_committed_wasm_state_reset_schedule_locally()
                        .await
                        .change_context_lazy(|| WasmStateResetError::CommittedNotUsable {
                            processor: processor.clone(),
                        })
                }
                RemoteWasmStateResetRuntimeAction::Abort => self
                    .inner
                    .runtime
                    .abort_wasm_state_reset(
                        gate.coordination(),
                        &gate.domain,
                        processor,
                        request.clone(),
                        scope,
                    )
                    .await
                    .change_context_lazy(|| WasmStateResetError::Abort {
                        processor: processor.clone(),
                    }),
            };
        }
        enum FailurePhase {
            Preparation,
            Committed,
            Abort,
        }
        let failure_phase = match &action {
            RemoteWasmStateResetRuntimeAction::Prepare {
                published: false, ..
            } => FailurePhase::Preparation,
            RemoteWasmStateResetRuntimeAction::Prepare {
                published: true, ..
            }
            | RemoteWasmStateResetRuntimeAction::ActivateCommittedSchedule => {
                FailurePhase::Committed
            }
            RemoteWasmStateResetRuntimeAction::Abort => FailurePhase::Abort,
        };
        let failure_context = || match failure_phase {
            FailurePhase::Preparation => WasmStateResetError::Prepare {
                processor: processor.clone(),
            },
            FailurePhase::Committed => WasmStateResetError::CommittedNotUsable {
                processor: processor.clone(),
            },
            FailurePhase::Abort => WasmStateResetError::Abort {
                processor: processor.clone(),
            },
        };
        let response = self
            .inner
            .interconnect
            .request(
                node,
                RemoteWasmStateResetRuntimeRequest {
                    coordination: gate.coordination().clone(),
                    domain: gate.domain.clone(),
                    processor: processor.clone(),
                    request: request.clone(),
                    scope,
                    action,
                },
            )
            .await;
        match response {
            Ok(response) => response
                .result
                .map_err(|failure| Report::new(failure).change_context(failure_context())),
            Err(error) => Err(error.change_context(failure_context())),
        }
    }

    pub(in crate::application) async fn handle_wasm_state_reset_runtime_request(
        &self,
        request: RemoteWasmStateResetRuntimeRequest,
    ) -> Result<(), nervix_interconnect::RemoteOperationFailure> {
        let subject = RemoteOperationSubject::entity(
            &request.domain,
            ModelKind::WasmProcessor,
            request.processor.clone(),
        );
        let result = match request.action {
            RemoteWasmStateResetRuntimeAction::Prepare {
                branch_key,
                published,
            } => {
                if !self
                    .inner
                    .runtime_admission
                    .verify_still_admitted(&self.inner.consensus)
                {
                    Err(
                        "node does not hold a valid run-bound scheduler admission decision for \
                         WASM state reset preparation"
                            .to_owned(),
                    )
                } else {
                    let preparation = WasmStateResetPreparation::from_remote(
                        &request.processor,
                        request.request,
                        request.scope,
                        branch_key,
                        published,
                    );
                    match preparation {
                        Ok(preparation) => self
                            .inner
                            .runtime
                            .prepare_wasm_state_reset(
                                &request.coordination,
                                &request.domain,
                                &request.processor,
                                preparation,
                            )
                            .await
                            .map_err(|error| format!("{error:#}")),
                        Err(error) => Err(format!("{error:#}")),
                    }
                }
            }
            RemoteWasmStateResetRuntimeAction::ActivateCommittedSchedule => {
                if !self
                    .inner
                    .runtime_admission
                    .verify_still_admitted(&self.inner.consensus)
                {
                    Err(
                        "node does not hold a valid run-bound scheduler admission decision for \
                         WASM state reset activation"
                            .to_owned(),
                    )
                } else {
                    let verification = self.inner.runtime.verify_wasm_state_reset_gate(
                        &request.coordination,
                        &request.domain,
                        &request.processor,
                        request.scope,
                    );
                    match verification {
                        Ok(()) => self
                            .apply_committed_wasm_state_reset_schedule_locally()
                            .await
                            .map_err(|error| format!("{error:#}")),
                        Err(error) => Err(format!("{error:#}")),
                    }
                }
            }
            RemoteWasmStateResetRuntimeAction::Abort => self
                .inner
                .runtime
                .abort_wasm_state_reset(
                    &request.coordination,
                    &request.domain,
                    &request.processor,
                    request.request,
                    request.scope,
                )
                .await
                .map_err(|error| format!("{error:#}")),
        };
        result
            .map_err(|reason| nervix_interconnect::RemoteOperationFailure::failed(subject, reason))
    }

    /// Apply the committed reset schedule to this node without joining the ordinary cluster-wide
    /// runtime-revision barrier. This applies what the node's copy of the cluster state holds, so
    /// the coordinator asks an owner only once that copy holds the phase it committed. The reset
    /// coordinator orders every live replica before the owner, and an owner that could not start
    /// its fresh guests is precisely what prevents that ordinary barrier from completing. The
    /// background runtime applicator remains the sole publisher of this node's prepared and ready
    /// revision observations.
    async fn apply_committed_wasm_state_reset_schedule_locally(
        &self,
    ) -> error_stack::Result<(), crate::runtime::RuntimeError> {
        if !self
            .inner
            .runtime_admission
            .verify_still_admitted(&self.inner.consensus)
        {
            return Ok(());
        }
        let state = self.inner.consensus.current_runtime_state().await;
        self.inner
            .runtime_admission
            .apply_planned_cluster_state(
                &self.inner.runtime,
                self.inner.consensus.local_node_id(),
                &state,
            )
            .await
    }
}
