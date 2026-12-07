//! Conversion from a complete registry transaction decision into its durable commit plan.
//!
//! Layer: decisions.
//!
//! - **Owns.** Projection of planned steps, model transitions and entity gates for admission.
//! - **Depends on.** The parent transaction planner and public transaction-plan vocabulary.
//! - **Must not know.** Consensus storage, runtime execution, sessions, Tokio or locks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use meticulous::OptionExt as _;
use nervix_models::{
    DomainWrites, NodeUnitRef, OwnershipMoveImpact, OwnershipStateRecoveryOutcome,
    OwnershipTransition, ScheduledDomain, TransactionCommitPlan, TransactionCommitPlanStep,
    TransactionCommitStepKind, TransactionEntityGatePlan, TransactionModelTransition,
    TransactionOperationNumber, TransactionPreviewIdentity,
};

use super::{PlannedTransaction, PlannedTransactionStepKind};
use crate::registry::{EntityGatePlan, PlannedMutations};

impl PlannedTransaction {
    pub(crate) fn commit_plan(
        &self,
        transaction_id: String,
        ownership_transition_ids: &BTreeMap<TransactionOperationNumber, String>,
    ) -> TransactionCommitPlan {
        let steps = self
            .steps
            .iter()
            .map(|step| TransactionCommitPlanStep {
                impact: step.impact.clone(),
                kind: step.kind.commit_step_kind(
                    step.impact.operations().first(),
                    step.impact.planned().effects.ownership_moves.as_slice(),
                    ownership_transition_ids,
                ),
            })
            .collect();
        TransactionCommitPlan {
            preview: TransactionPreviewIdentity {
                transaction_id,
                position: self.position,
                planning_basis: self.basis,
            },
            steps,
        }
    }
}

impl PlannedTransactionStepKind {
    fn commit_step_kind(
        &self,
        operation: TransactionOperationNumber,
        ownership_moves: &[OwnershipMoveImpact],
        ownership_transition_ids: &BTreeMap<TransactionOperationNumber, String>,
    ) -> TransactionCommitStepKind {
        let ownership_transition_id = ownership_transition_ids.get(&operation).map(String::as_str);
        match self {
            Self::Models { plan } => {
                let planned = plan
                    .planned
                    .as_ref()
                    .verified("a complete commit plan cannot contain an incomplete model run");
                let committed = Self::committed_schedule(
                    plan.schedule.clone(),
                    ownership_moves,
                    ownership_transition_id,
                );
                let writes =
                    DomainWrites::between(plan.expected_schedule.as_ref(), committed.as_ref());
                TransactionCommitStepKind::Models {
                    transitions: planned.model_transitions(),
                    writes: Box::new(writes),
                    depends_on: plan.depends_on.clone(),
                    no_op_operations: plan.no_op_operations.iter().copied().collect(),
                    model_gate: plan.model_gate.commit_gate_plan(),
                    ownership_gate: plan.ownership_gate.commit_gate_plan(),
                }
            }
            Self::CreateResource {
                resource,
                labels,
                already_existed,
            } => TransactionCommitStepKind::CreateResource {
                resource: resource.clone(),
                labels: labels.clone(),
                already_existed: *already_existed,
            },
            Self::EditResourceLabels { resource, labels } => {
                TransactionCommitStepKind::EditResourceLabels {
                    resource: resource.clone(),
                    labels: labels.clone(),
                }
            }
            Self::ResetWasmState {
                reset,
                request,
                units,
            } => TransactionCommitStepKind::ResetWasmState {
                reset: reset.clone(),
                request: request.clone(),
                units: units.clone(),
            },
        }
    }

    /// `schedule` with the ownership transition of every unit it moves.
    fn committed_schedule(
        schedule: Option<ScheduledDomain>,
        ownership_moves: &[OwnershipMoveImpact],
        transition_id: Option<&str>,
    ) -> Option<ScheduledDomain> {
        let mut schedule = schedule?;
        if ownership_moves.is_empty() {
            return Some(schedule);
        }
        let transition_id = transition_id.verified(
            "commit preparation assigns one transition id to every step with ownership moves",
        );
        for moved in ownership_moves {
            let unit = NodeUnitRef::new(moved.node.node.clone(), moved.unit);
            let unit = schedule
                .placement
                .unit_mut(&unit)
                .verified("an admitted ownership move names a unit of its exact target schedule");
            unit.ownership_transition = Some(OwnershipTransition {
                id: transition_id.to_string(),
                source: moved.source.clone(),
                destination: moved.destination.clone(),
                state_recovery: OwnershipStateRecoveryOutcome::Complete,
                resets: Vec::new(),
            });
        }
        Some(schedule)
    }
}

impl PlannedMutations {
    fn model_transitions(&self) -> Vec<TransactionModelTransition> {
        let nodes = self
            .base_models
            .nodes()
            .chain(self.domain_state.models.nodes())
            .cloned()
            .collect::<BTreeSet<_>>();
        let mut transitions = Vec::new();
        for node in nodes {
            match (
                self.base_models.get(&node),
                self.domain_state.models.get(&node),
            ) {
                (None, Some(after)) => transitions.push(TransactionModelTransition::Create {
                    model: Box::new(after.clone()),
                }),
                (Some(before), Some(after)) if before != after => {
                    transitions.push(TransactionModelTransition::Replace {
                        before: Box::new(before.clone()),
                        after: Box::new(after.clone()),
                    });
                }
                (Some(before), None) => transitions.push(TransactionModelTransition::Drop {
                    model: Box::new(before.clone()),
                }),
                (Some(_), Some(_)) | (None, None) => {}
            }
        }
        transitions
    }
}

impl EntityGatePlan {
    fn commit_gate_plan(&self) -> TransactionEntityGatePlan {
        TransactionEntityGatePlan {
            targets: self.targets().clone(),
            relays: self.relays().to_vec(),
        }
    }
}
