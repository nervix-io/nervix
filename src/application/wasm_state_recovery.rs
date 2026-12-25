//! Decisions about refused WASM guest-state lifetimes.
//!
//! Layer: control plane.
//!
//! - **Owns.** Whether a refused lifetime still has its one recovery attempt, the durable record of
//!   that decision, and the coordinated reset an admitted attempt drives. The leader records the
//!   attempt of a processor's unparametrized execution in the schedule; a branch's attempt is its
//!   parametrizer partition's record, which the node running the branch asks the partition's
//!   owner to admit and settle.
//! - **Depends on.** Consensus schedules, the interconnect, the parametrizer partition's
//!   guest-state records, and the coordinated reset operation.
//! - **Must not know.** Guest memory, snapshot bytes, or how a branch discovered its state was
//!   refused.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use error_stack::{Report, ResultExt as _};
use nervix_interconnect::{
    RecoverWasmProcessorStateRequest, RecoverWasmProcessorStateResponse, RemoteOperationSubject,
    WasmStateResetTarget,
};
use nervix_models::{
    CommandExecutionReference, DomainName, DomainStatus, ModelKind, ModelName, NodeRef,
    NodeUnitRef, ScheduledDomain, Unit, WasmRejectedStatePolicy, WasmSavedStateRejection,
    WasmStateGeneration, WasmStateRecoveryAdmission, WasmStateRecoveryOutcome,
    WasmStateResetReason, WasmStateResetScope,
};
use tracing::info;

use super::{AppError, session_service::SessionServiceImpl};
use crate::runtime::{BranchKey, BranchWasmLifetime, Runtime, WasmStateRecoveryRequest};

#[derive(Debug, thiserror::Error)]
pub(in crate::application) enum WasmStateRecoveryError {
    #[error("domain '{}' is not running", .domain.as_str())]
    DomainNotRunning { domain: DomainName },
    #[error("WASM processor '{}' does not exist in domain '{}'", .processor.as_str(), .domain.as_str())]
    ProcessorUnavailable {
        domain: DomainName,
        processor: ModelName,
    },
    #[error(
        "WASM processor '{}' does not opt in to discarding a rejected snapshot",
        .processor.as_str()
    )]
    PolicyPreservesState { processor: ModelName },
    #[error("recovery target does not match WASM processor '{}' parametrization", .processor.as_str())]
    InvalidTarget { processor: ModelName },
    #[error(
        "reported guest-state generation of WASM processor '{}' is not a generation number",
        .processor.as_str()
    )]
    InvalidGeneration { processor: ModelName },
    #[error(
        "WASM processor '{}' already spent the recovery attempt of guest-state generation \
         {generation}",
        .processor.as_str()
    )]
    Exhausted {
        processor: ModelName,
        generation: WasmStateGeneration,
    },
    #[error("failed to record the recovery attempt of WASM processor '{}'", .processor.as_str())]
    Record { processor: ModelName },
    #[error("failed to replace the rejected guest state of WASM processor '{}'", .processor.as_str())]
    Reset { processor: ModelName },
    #[error("failed to reach the leader that decides WASM processor '{}' recovery", .processor.as_str())]
    Leader { processor: ModelName },
}

impl WasmStateRecoveryError {
    /// The result of an attempt whose reset ran and whose outcome was then recorded. A reset that
    /// failed and an outcome that was not recorded are both failures, and the unrecorded outcome
    /// is the one that decides what happens next: without it the lifetime's next record asks for
    /// another reset. Report it first, with the reset's own failure beside it.
    fn settled(
        reset: error_stack::Result<(), Self>,
        recorded: error_stack::Result<(), Self>,
    ) -> error_stack::Result<(), Self> {
        let Err(failure) = reset else {
            return recorded;
        };
        match recorded {
            Ok(()) => Err(failure),
            Err(mut unrecorded) => {
                unrecorded.extend_one(failure);
                Err(unrecorded)
            }
        }
    }
}

/// One reported refusal, resolved against the committed schedule.
enum WasmStateRecoveryPlan {
    /// The lifetime the owner was refused is still the one the schedule names for that branch, so
    /// it can spend its attempt.
    Refused {
        entity: NodeRef,
        scope: WasmStateResetScope,
        generation: WasmStateGeneration,
        unit: Option<Unit>,
    },
    /// The branch has already left the lifetime that was refused, so there is nothing to discard.
    /// A report that raced a transition lands here rather than discarding the lifetime that
    /// replaced it.
    Superseded,
}

impl SessionServiceImpl {
    /// Answer refused guest-state lifetimes this node's branches raise, for as long as it serves.
    ///
    /// The owner raises; the leader decides. A node that is not the leader forwards, so one refused
    /// lifetime reaches exactly one decision wherever its branch happens to run.
    pub(super) fn register_wasm_state_recovery_coordinator(
        &self,
        shutdown: nervix_primitives::sync::CancellationToken,
    ) {
        let mut requests = self.inner.runtime.attach_wasm_state_recovery_coordinator();
        let service = self.clone();
        self.inner.service_tasks.spawn(async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                let request = nervix_primitives::select! {
                    _ = shutdown.cancelled() => break,
                    request = requests.recv() => request,
                };
                let Some(request) = request else {
                    break;
                };
                service.answer_wasm_state_recovery(request).await;
            }
        });
    }

    /// Decide one refused lifetime and report what the decision was.
    async fn answer_wasm_state_recovery(&self, request: WasmStateRecoveryRequest) {
        let placement = request.placement().clone();
        let outcome = self.decide_wasm_state_recovery(&request).await;
        if let Err(error) = outcome {
            self.inner
                .runtime
                .report_wasm_state_recovery_failure(&placement, &format!("{error:#}"));
        }
        // The decision is durable, so the end of this request cannot turn a spent attempt into a
        // second reset. It only lets a branch that is refused again ask once more and be told the
        // same.
        drop(request);
    }

    async fn decide_wasm_state_recovery(
        &self,
        request: &WasmStateRecoveryRequest,
    ) -> error_stack::Result<(), WasmStateRecoveryError> {
        if let Some(key) = request.key() {
            return self.decide_branch_wasm_state_recovery(request, key).await;
        }
        let domain = request.domain().clone();
        let processor = request.processor().clone();
        let target = request.target();
        if let Some(leader) = self.inner.consensus.current_leader().await
            && &leader != self.inner.consensus.local_node_id()
        {
            let response = self
                .inner
                .interconnect
                .request(
                    &leader,
                    RecoverWasmProcessorStateRequest {
                        domain,
                        processor: processor.clone(),
                        target,
                        generation: request.generation().into(),
                        rejection: request.rejection(),
                    },
                )
                .await
                .change_context_lazy(|| WasmStateRecoveryError::Leader {
                    processor: processor.clone(),
                })?;
            return response
                .result
                .map_err(Report::new)
                .change_context_lazy(|| WasmStateRecoveryError::Reset {
                    processor: processor.clone(),
                });
        }
        self.recover_wasm_processor_state(
            &domain,
            &processor,
            target,
            request.generation(),
            request.rejection(),
        )
        .await
    }

    /// Decide one branch's refused lifetime. Its recovery attempt is its partition's record, so
    /// this node, which runs the branch and follows the partition, asks the partition's owner to
    /// admit the attempt, has the leader coordinate the reset it drives, and asks the owner to
    /// settle it.
    async fn decide_branch_wasm_state_recovery(
        &self,
        request: &WasmStateRecoveryRequest,
        key: &BranchKey,
    ) -> error_stack::Result<(), WasmStateRecoveryError> {
        let domain = request.domain();
        let processor = request.processor();
        let refused = request.generation();
        let record = || WasmStateRecoveryError::Record {
            processor: processor.clone(),
        };
        if !self
            .wasm_state_recovery_applies(domain, processor, request.placement_unit(), refused)
            .await?
        {
            return Ok(());
        }
        let incarnation = request.incarnation().ok_or_else(|| Report::new(record()))?;
        let parametrizer = self
            .inner
            .runtime
            .wasm_processor_parametrizer(domain, processor)
            .ok_or_else(|| Report::new(record()))?;
        let admission = self
            .inner
            .runtime
            .admit_branch_wasm_recovery(
                BranchWasmLifetime {
                    domain,
                    parametrizer: &parametrizer,
                    key,
                    incarnation,
                    processor: processor.clone(),
                },
                refused,
                request.rejection(),
            )
            .await
            .change_context_lazy(record)?;
        let reset_request = match admission {
            WasmStateRecoveryAdmission::Admitted(reset_request) => {
                info!(
                    domain = domain.as_str(),
                    processor = processor.as_str(),
                    scope = "branch",
                    generation = %refused,
                    rejection = %request.rejection(),
                    "WASM rejected-state recovery admitted"
                );
                reset_request
            }
            WasmStateRecoveryAdmission::Resumed(reset_request) => reset_request,
            WasmStateRecoveryAdmission::AlreadyRecovered => return Ok(()),
            WasmStateRecoveryAdmission::Exhausted => {
                return Err(Report::new(WasmStateRecoveryError::Exhausted {
                    processor: processor.clone(),
                    generation: refused,
                }));
            }
        };
        let reset = self
            .coordinate_wasm_state_reset(
                domain,
                processor,
                reset_request.clone(),
                request.target(),
                WasmStateResetReason::RejectedSnapshot,
            )
            .await
            .change_context_lazy(|| WasmStateRecoveryError::Reset {
                processor: processor.clone(),
            });
        let outcome = match &reset {
            Ok(()) => WasmStateRecoveryOutcome::Recovered,
            Err(_) => WasmStateRecoveryOutcome::Failed,
        };
        let recorded = self
            .inner
            .runtime
            .settle_branch_wasm_recovery(
                BranchWasmLifetime {
                    domain,
                    parametrizer: &parametrizer,
                    key,
                    incarnation,
                    processor: processor.clone(),
                },
                reset_request,
                outcome,
            )
            .await
            .change_context_lazy(record)
            .map(|settled| {
                if settled {
                    info!(
                        domain = domain.as_str(),
                        processor = processor.as_str(),
                        scope = "branch",
                        %outcome,
                        "WASM rejected-state recovery settled"
                    );
                }
            });
        WasmStateRecoveryError::settled(reset, recorded)
    }

    /// Whether a refused `generation` of `processor`'s `unit` can spend a recovery attempt: the
    /// domain runs, the processor opts in to discarding a rejected snapshot, and the generation is
    /// one the unit's schedule still admits. A generation every branch has left was replaced
    /// already.
    async fn wasm_state_recovery_applies(
        &self,
        domain: &DomainName,
        processor: &ModelName,
        unit: Unit,
        refused: WasmStateGeneration,
    ) -> error_stack::Result<bool, WasmStateRecoveryError> {
        let inputs = self.inner.consensus.domain_planning_inputs(domain).await;
        let unavailable = || WasmStateRecoveryError::ProcessorUnavailable {
            domain: domain.clone(),
            processor: processor.clone(),
        };
        let Some(state) = inputs.state() else {
            return Err(Report::new(unavailable()));
        };
        if state.status != DomainStatus::Running {
            return Err(Report::new(WasmStateRecoveryError::DomainNotRunning {
                domain: domain.clone(),
            }));
        }
        let entity = NodeRef::new(ModelKind::WasmProcessor, processor.clone());
        let Some(scheduled) = inputs.scheduled() else {
            return Err(Report::new(unavailable()));
        };
        let placed = scheduled
            .node(&entity)
            .ok_or_else(|| Report::new(unavailable()))?;
        let wasm = placed
            .node
            .wasm_processor()
            .ok_or_else(|| Report::new(unavailable()))?;
        if wasm.rejected_state_policy != WasmRejectedStatePolicy::Reset {
            return Err(Report::new(WasmStateRecoveryError::PolicyPreservesState {
                processor: processor.clone(),
            }));
        }
        let admitted = placed
            .placement
            .unit(unit)
            .and_then(|scheduled| scheduled.wasm_state_generations.as_ref())
            .is_some_and(|generations| generations.admits(refused));
        Ok(admitted)
    }

    pub(super) fn register_wasm_state_recovery_interconnect_handler(
        &self,
    ) -> error_stack::Result<(), AppError> {
        let service = self.clone();
        self.inner
            .interconnect
            .register_handler::<RecoverWasmProcessorStateRequest, _, _>(move |_context, request| {
                let service = service.clone();
                async move {
                    let subject = RemoteOperationSubject::entity(
                        &request.domain,
                        ModelKind::WasmProcessor,
                        request.processor.clone(),
                    );
                    let result = match WasmStateGeneration::try_from(request.generation) {
                        Ok(generation) => {
                            service
                                .recover_wasm_processor_state(
                                    &request.domain,
                                    &request.processor,
                                    request.target,
                                    generation,
                                    request.rejection,
                                )
                                .await
                        }
                        Err(error) => Err(Report::new(error).change_context(
                            WasmStateRecoveryError::InvalidGeneration {
                                processor: request.processor.clone(),
                            },
                        )),
                    };
                    RecoverWasmProcessorStateResponse {
                        result: result.map_err(|error| {
                            nervix_interconnect::RemoteOperationFailure::failed(
                                subject,
                                format!("{error:#}"),
                            )
                        }),
                    }
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)
    }

    /// Spend the one recovery attempt the refused lifetime of `target` is worth.
    ///
    /// `refused` names the lifetime the reporting owner was handed. It is checked against the one
    /// the committed schedule names, so a report that raced a transition is answered with that
    /// transition instead of discarding the lifetime that replaced it.
    pub(in crate::application) async fn recover_wasm_processor_state(
        &self,
        domain: &DomainName,
        processor: &ModelName,
        target: WasmStateResetTarget,
        refused: WasmStateGeneration,
        rejection: WasmSavedStateRejection,
    ) -> error_stack::Result<(), WasmStateRecoveryError> {
        let plan = self
            .plan_wasm_state_recovery(domain, processor, target.clone(), refused)
            .await?;
        let WasmStateRecoveryPlan::Refused {
            entity,
            scope,
            generation,
            unit,
        } = plan
        else {
            return Ok(());
        };
        let admission = self
            .admit_wasm_state_recovery(domain, &entity, scope, generation, rejection, unit)
            .await?;
        let request = match admission {
            WasmStateRecoveryAdmission::Admitted(request)
            | WasmStateRecoveryAdmission::Resumed(request) => request,
            WasmStateRecoveryAdmission::AlreadyRecovered => return Ok(()),
            WasmStateRecoveryAdmission::Exhausted => {
                return Err(Report::new(WasmStateRecoveryError::Exhausted {
                    processor: processor.clone(),
                    generation,
                }));
            }
        };

        let reset = self
            .reset_wasm_processor_state(
                domain,
                processor,
                request.clone(),
                target,
                WasmStateResetReason::RejectedSnapshot,
                None,
            )
            .await
            .change_context_lazy(|| WasmStateRecoveryError::Reset {
                processor: processor.clone(),
            });
        let outcome = match &reset {
            Ok(()) => WasmStateRecoveryOutcome::Recovered,
            Err(_) => WasmStateRecoveryOutcome::Failed,
        };
        let recorded = self
            .settle_wasm_state_recovery(domain, &entity, &scope, &request, outcome, unit)
            .await;
        WasmStateRecoveryError::settled(reset, recorded)
    }

    async fn plan_wasm_state_recovery(
        &self,
        domain: &DomainName,
        processor: &ModelName,
        target: WasmStateResetTarget,
        refused: WasmStateGeneration,
    ) -> error_stack::Result<WasmStateRecoveryPlan, WasmStateRecoveryError> {
        let inputs = self.inner.consensus.domain_planning_inputs(domain).await;
        let unavailable = || WasmStateRecoveryError::ProcessorUnavailable {
            domain: domain.clone(),
            processor: processor.clone(),
        };
        let Some(state) = inputs.state() else {
            return Err(Report::new(unavailable()));
        };
        if state.status != DomainStatus::Running {
            return Err(Report::new(WasmStateRecoveryError::DomainNotRunning {
                domain: domain.clone(),
            }));
        }
        let entity = NodeRef::new(ModelKind::WasmProcessor, processor.clone());
        let Some(scheduled) = inputs.scheduled() else {
            return Err(Report::new(unavailable()));
        };
        let Some(placed) = scheduled.node(&entity) else {
            return Err(Report::new(unavailable()));
        };
        let wasm = placed
            .node
            .wasm_processor()
            .ok_or_else(|| Report::new(unavailable()))?;
        if wasm.rejected_state_policy != WasmRejectedStatePolicy::Reset {
            return Err(Report::new(WasmStateRecoveryError::PolicyPreservesState {
                processor: processor.clone(),
            }));
        }
        let unit = match &target {
            WasmStateResetTarget::Branch(key) => key.inherited_origin().map(|origin| origin.unit),
            WasmStateResetTarget::BranchInUnit { unit, .. } => Some(*unit),
            _ => None,
        };
        let scope = Self::resolve_wasm_state_recovery_scope(processor, target)?;
        let generations = placed
            .wasm_state_generations_of_key(
                match &scope {
                    WasmStateResetScope::Branch(branch) => Some(branch),
                    _ => None,
                },
                unit,
            )
            .ok_or_else(|| Report::new(unavailable()))?;
        // A branch's refused lifetime is decided at its partition by the node that runs it, so
        // the leader decides only the unparametrized execution's.
        let generation = match &scope {
            WasmStateResetScope::Unparametrized => generations.default_generation(),
            WasmStateResetScope::Branch(_) | WasmStateResetScope::AllBranches => {
                return Err(Report::new(WasmStateRecoveryError::InvalidTarget {
                    processor: processor.clone(),
                }));
            }
        };
        if generation != refused {
            return Ok(WasmStateRecoveryPlan::Superseded);
        }
        Ok(WasmStateRecoveryPlan::Refused {
            entity,
            scope,
            generation,
            unit,
        })
    }

    /// The scope one refused branch selects. A refusal always names one execution, so the
    /// all-branches target a coordinated reset accepts is not a recovery target.
    fn resolve_wasm_state_recovery_scope(
        processor: &ModelName,
        target: WasmStateResetTarget,
    ) -> error_stack::Result<WasmStateResetScope, WasmStateRecoveryError> {
        let fields = match target {
            WasmStateResetTarget::Unparametrized => return Ok(WasmStateResetScope::Unparametrized),
            WasmStateResetTarget::Branch(fields) => fields,
            WasmStateResetTarget::BranchInUnit { key, .. } => *key,
            WasmStateResetTarget::AllBranches => {
                return Err(Report::new(WasmStateRecoveryError::InvalidTarget {
                    processor: processor.clone(),
                }));
            }
        };
        Runtime::wasm_state_reset_branch_scope(processor, fields).change_context_lazy(|| {
            WasmStateRecoveryError::InvalidTarget {
                processor: processor.clone(),
            }
        })
    }

    /// The unit whose lifetime was refused: the one the refusal names, or the one that owns the
    /// branch of `scope`.
    fn refused_unit(
        scheduled: &ScheduledDomain,
        entity: &NodeRef,
        scope: &WasmStateResetScope,
        unit: Option<Unit>,
    ) -> Option<Unit> {
        match unit {
            Some(unit) => Some(unit),
            None => scheduled.node(entity)?.unit_of_wasm_state_scope(scope),
        }
    }

    /// Record that this refused lifetime is spending its attempt, before anything is reset.
    ///
    /// Recording first is what makes a failure that happens before the new generation is published
    /// still count: the attempt is already durable, so the branch that keeps being refused is told
    /// the budget is spent instead of asking for another reset.
    async fn admit_wasm_state_recovery(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        scope: WasmStateResetScope,
        generation: WasmStateGeneration,
        rejection: WasmSavedStateRejection,
        unit: Option<Unit>,
    ) -> error_stack::Result<WasmStateRecoveryAdmission, WasmStateRecoveryError> {
        let processor = &entity.identifier;
        let record = || WasmStateRecoveryError::Record {
            processor: processor.clone(),
        };
        let inputs = self.inner.consensus.domain_planning_inputs(domain).await;
        let mut scheduled = inputs
            .scheduled()
            .cloned()
            .ok_or_else(|| Report::new(record()))?;
        let unit = Self::refused_unit(&scheduled, entity, &scope, unit)
            .ok_or_else(|| Report::new(record()))?;
        let placement = scheduled
            .placement
            .of_mut(entity)
            .ok_or_else(|| Report::new(record()))?;
        let admission = placement
            .admit_wasm_state_recovery(generation, rejection, unit)
            .ok_or_else(|| Report::new(record()))?;
        let WasmStateRecoveryAdmission::Admitted(_) = &admission else {
            return Ok(admission);
        };
        // The owner whose run refused its saved state asked for this recovery.
        let asked = inputs.answered_by([NodeUnitRef::new(entity.clone(), unit)]);
        let recovery = inputs.guest_state_change(&scheduled);
        self.inner
            .consensus
            .change_domain_schedule(inputs.depending_on(recovery, &asked), None)
            .await
            .change_context_lazy(record)?;
        info!(
            domain = domain.as_str(),
            processor = processor.as_str(),
            scope = scope.kind(),
            %generation,
            %rejection,
            "WASM rejected-state recovery admitted"
        );
        Ok(admission)
    }

    /// Record what the attempt achieved, so the next refusal of the same lifetime is answered from
    /// committed state rather than by resetting again.
    async fn settle_wasm_state_recovery(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        scope: &WasmStateResetScope,
        request: &CommandExecutionReference,
        outcome: WasmStateRecoveryOutcome,
        unit: Option<Unit>,
    ) -> error_stack::Result<(), WasmStateRecoveryError> {
        let processor = &entity.identifier;
        let record = || WasmStateRecoveryError::Record {
            processor: processor.clone(),
        };
        let inputs = self.inner.consensus.domain_planning_inputs(domain).await;
        let mut scheduled = inputs
            .scheduled()
            .cloned()
            .ok_or_else(|| Report::new(record()))?;
        let unit = Self::refused_unit(&scheduled, entity, scope, unit)
            .ok_or_else(|| Report::new(record()))?;
        let placement = scheduled
            .placement
            .of_mut(entity)
            .ok_or_else(|| Report::new(record()))?;
        if !placement.settle_wasm_state_recovery(request, outcome, unit) {
            // Another coordinator settled the same attempt first, and it settled it with the same
            // reset's outcome. There is nothing left to publish.
            return Ok(());
        }
        self.inner
            .consensus
            .change_domain_schedule(inputs.guest_state_change(&scheduled), None)
            .await
            .change_context_lazy(record)?;
        info!(
            domain = domain.as_str(),
            processor = processor.as_str(),
            scope = scope.kind(),
            %outcome,
            "WASM rejected-state recovery settled"
        );
        Ok(())
    }
}
