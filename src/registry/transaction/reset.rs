//! Pure ordered planning for a WASM guest-state reset.
//!
//! Layer: decisions.
//! - **Owns.** Validation and the branch-exact impact of one scheduled reset step.
//! - **Depends on.** Captured Models, schedules, and transaction impact vocabulary.
//! - **Must not know.** Runtime branch tasks, consensus proposals, or interconnect commands.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use error_stack::Report;
use nervix_models::{
    AttributedGateBoundary, AttributedImpactNode, BranchCoverage, CanonicalImpactSet,
    CommandExecutionReference, DomainName, DomainStatus, ImpactAttribution, ImpactEffects,
    ImpactGateBoundary, ImpactNodeCoverage, ModelIndex, ModelKind, NodeRef, NodeUnitRef,
    OperationImpactReason, PauseRequirement, QuiesceSubgraph, ResetWasmState,
    ResolvedParametrization, ScheduledDomain, StatePurge, StateResetImpact, TransactionOperation,
    WasmStateResetPhase, WasmStateResetScope,
};

use super::TransactionPlanningError;
use crate::registry::Registry;

pub(super) struct PlannedWasmReset {
    pub(super) operation: TransactionOperation,
    pub(super) reasons: Vec<OperationImpactReason>,
    pub(super) effects: ImpactEffects,
    pub(super) pause: PauseRequirement,
    /// The units whose guest state the step resets.
    pub(super) units: Vec<NodeUnitRef>,
    /// The domain as the step leaves it.
    pub(super) schedule: ScheduledDomain,
}

impl Registry {
    pub(super) fn plan_wasm_state_reset(
        reset: &ResetWasmState,
        domain: &DomainName,
        status: DomainStatus,
        models: &ModelIndex,
        current_schedule: Option<&ScheduledDomain>,
        request: &CommandExecutionReference,
        attribution: &ImpactAttribution,
    ) -> error_stack::Result<PlannedWasmReset, TransactionPlanningError> {
        if status != DomainStatus::Running {
            return Err(Report::new(
                TransactionPlanningError::ResetProcessorNotRunning {
                    domain: domain.clone(),
                    processor: reset.processor.clone(),
                },
            ));
        }
        let entity = NodeRef::new(ModelKind::WasmProcessor, &reset.processor);
        if models.get(&entity).is_none() {
            return Err(Report::new(
                TransactionPlanningError::ResetProcessorNotFound {
                    domain: domain.clone(),
                    processor: reset.processor.clone(),
                },
            ));
        }
        let Some(mut schedule) = current_schedule.cloned() else {
            return Err(Report::new(
                TransactionPlanningError::ResetProcessorNotRunning {
                    domain: domain.clone(),
                    processor: reset.processor.clone(),
                },
            ));
        };
        let ScheduledDomain {
            schedule: scheduled_models,
            placement,
        } = &mut schedule;
        let (Some(node), Some(placement)) = (
            scheduled_models.nodes.get(&entity),
            placement.of_mut(&entity),
        ) else {
            return Err(Report::new(
                TransactionPlanningError::ResetProcessorNotRunning {
                    domain: domain.clone(),
                    processor: reset.processor.clone(),
                },
            ));
        };
        let Some(wasm) = node.wasm_processor() else {
            return Err(Report::new(
                TransactionPlanningError::ResetProcessorNotFound {
                    domain: domain.clone(),
                    processor: reset.processor.clone(),
                },
            ));
        };
        if placement
            .units
            .values()
            .any(|unit| unit.execution_node().is_none() || unit.wasm_state_generations.is_none())
        {
            return Err(Report::new(
                TransactionPlanningError::ResetProcessorNotRunning {
                    domain: domain.clone(),
                    processor: reset.processor.clone(),
                },
            ));
        }
        let relays = wasm.from.relays().to_vec();
        let parametrization = node.resolved_parametrization.as_ref().ok_or_else(|| {
            Report::new(TransactionPlanningError::ResetProcessorNotRunning {
                domain: domain.clone(),
                processor: reset.processor.clone(),
            })
        })?;
        let selection = reset.scope.resolve(parametrization).map_err(|error| {
            Report::new(TransactionPlanningError::ResetInvalidScope {
                processor: reset.processor.clone(),
                error,
            })
        })?;
        let scope = selection.reset_scope();
        let selected_units = placement.units_for_wasm_state_scope(&scope, Some(parametrization));
        if placement.units.values().any(|unit| {
            unit.wasm_state_reset.as_ref().is_some_and(|current| {
                current.phase() == WasmStateResetPhase::Publishing
                    && (current.request() != request || current.scope() != &scope)
            })
        }) {
            return Err(Report::new(TransactionPlanningError::ResetInProgress {
                processor: reset.processor.clone(),
            }));
        }
        let coverage =
            match (parametrization, scope) {
                (ResolvedParametrization::Unparametrized, WasmStateResetScope::Unparametrized) => {
                    BranchCoverage::Unparametrized
                }
                (
                    ResolvedParametrization::Parametrized { parametrizer, .. },
                    WasmStateResetScope::AllBranches,
                ) => BranchCoverage::AllOfParametrizer {
                    parametrizer: parametrizer.clone(),
                },
                (
                    ResolvedParametrization::Parametrized { parametrizer, .. },
                    WasmStateResetScope::Branch(fingerprint),
                ) => BranchCoverage::selected(parametrizer.clone(), [fingerprint]).map_err(
                    |error| Report::new(TransactionPlanningError::InvalidImpactReport { error }),
                )?,
                _ => {
                    return Err(Report::new(TransactionPlanningError::ResetInvalidScope {
                        processor: reset.processor.clone(),
                        error: Report::new(nervix_models::StateBranchSelectionError::InvalidScope),
                    }));
                }
            };
        let covered = ImpactNodeCoverage::execution(entity.clone(), coverage.clone());
        let gate_boundaries = relays.into_iter().map(|relay| AttributedGateBoundary {
            boundary: ImpactGateBoundary {
                relay,
                branches: coverage.clone(),
            },
            attribution: attribution.clone(),
        });
        let pause = PauseRequirement::Subgraph {
            scope: QuiesceSubgraph::new(
                domain.clone(),
                [AttributedImpactNode {
                    coverage: covered.clone(),
                    attribution: attribution.clone(),
                }],
                gate_boundaries,
            ),
        };
        let effects = ImpactEffects {
            state_resets: CanonicalImpactSet::new([StateResetImpact {
                node: covered,
                state: StatePurge::WasmGuestState,
                attribution: attribution.clone(),
            }]),
            ..ImpactEffects::default()
        };
        if placement.begin_wasm_state_reset(
            request.clone(),
            scope,
            nervix_models::WasmStateResetReason::Transaction,
            Some(parametrization),
        ) {
            placement.complete_wasm_state_reset(request);
        } else if selected_units.is_empty()
            || selected_units.iter().any(|unit| {
                placement.units[unit]
                    .wasm_state_reset
                    .as_ref()
                    .is_none_or(|current| current.request() != request || current.scope() != &scope)
            })
        {
            return Err(Report::new(
                TransactionPlanningError::ResetProcessorNotRunning {
                    domain: domain.clone(),
                    processor: reset.processor.clone(),
                },
            ));
        } else {
            placement.complete_wasm_state_reset(request);
        }
        let units = selected_units
            .into_iter()
            .map(|unit| NodeUnitRef::new(entity.clone(), unit))
            .collect();
        Ok(PlannedWasmReset {
            operation: TransactionOperation::ResetWasmState {
                domain: domain.clone(),
                processor: reset.processor.clone(),
            },
            reasons: vec![OperationImpactReason::WasmStateReset { node: entity }],
            effects,
            pause,
            units,
            schedule,
        })
    }
}
