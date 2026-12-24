//! Keyed persistence for admitted transaction commit plans.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Durable sectioning and exact retrieval of an admitted decision with its inputs.
//! - **Depends on.** Replicated transaction plan vocabulary and keyed consensus records.
//! - **Must not know.** Planning, runtime execution, parsing or presentation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::io;

use error_stack::Report;
use fjall::Keyspace;
#[cfg(test)]
use meticulous::ResultExt as _;
use nervix_models::{
    ClusterNodeIdentity, DomainName, TransactionCommitPlan, TransactionCommitPlanStep,
    TransactionCommitStepKind, TransactionPreviewIdentity,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{
    CountedNodes, DomainChange, DomainPlanningInputs, DomainReads, PlanningInputSet,
    TransactionStepEffect, durable_batch::DurableBatch, records::Records,
};

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "stored commit plan headers sit under this record-family tag byte in the \
                  persisted consensus state keyspace"
    )
)]
const COMMIT_PLAN_HEADER_TAG: u8 = b'P';
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "stored commit plan steps sit under this record-family tag byte in the persisted \
                  consensus state keyspace"
    )
)]
const COMMIT_PLAN_STEP_TAG: u8 = b'p';

/// Volatile node liveness and incarnation inputs consumed by the admitted schedule decisions: the
/// runs, among the nodes those decisions use, that kept their work and that took new work.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct TransactionScheduleEligibility {
    domain: DomainName,
    nodes: CountedNodes,
    live_identities: PlanningInputSet<ClusterNodeIdentity>,
    placement_candidate_identities: PlanningInputSet<ClusterNodeIdentity>,
}

impl TransactionScheduleEligibility {
    /// What `live_identities` and `placement_candidate_identities` say about `nodes`.
    pub fn of_nodes<'a>(
        domain: DomainName,
        nodes: CountedNodes,
        live_identities: impl IntoIterator<Item = &'a ClusterNodeIdentity>,
        placement_candidate_identities: impl IntoIterator<Item = &'a ClusterNodeIdentity>,
    ) -> Self {
        let live_identities = live_identities
            .into_iter()
            .filter(|identity| nodes.counts_run_of(identity.node_id()))
            .cloned()
            .collect();
        let placement_candidate_identities = placement_candidate_identities
            .into_iter()
            .filter(|identity| nodes.uses(identity.node_id()))
            .cloned()
            .collect();
        Self {
            domain,
            nodes,
            live_identities,
            placement_candidate_identities,
        }
    }

    /// What this eligibility says about the nodes one step, which depends on `reads`, counts on.
    fn of_step(&self, reads: &DomainReads) -> Self {
        Self::of_nodes(
            self.domain.clone(),
            reads.counted_nodes(),
            self.live_identities.as_slice(),
            self.placement_candidate_identities.as_slice(),
        )
    }

    pub fn domain(&self) -> &DomainName {
        &self.domain
    }

    /// The nodes whose runs the decisions count on.
    pub fn nodes(&self) -> &CountedNodes {
        &self.nodes
    }

    pub fn live_identities(&self) -> &[ClusterNodeIdentity] {
        self.live_identities.as_slice()
    }

    pub fn placement_candidate_identities(&self) -> &[ClusterNodeIdentity] {
        self.placement_candidate_identities.as_slice()
    }
}

/// The complete decision proposed at commit admission, with what each of its steps depends on.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct TransactionCommitAdmissionPlan {
    decision: TransactionCommitPlan,
    /// What each step depends on, with the domain as the steps before it leave it.
    reads: Vec<DomainReads>,
    eligibility: TransactionScheduleEligibility,
}

impl TransactionCommitAdmissionPlan {
    /// The plan of `decision`, decided from `inputs` while the runs of `live_identities` kept their
    /// work and those of `placement_candidate_identities` took new work.
    pub fn capture<'a>(
        decision: TransactionCommitPlan,
        inputs: DomainPlanningInputs,
        live_identities: impl IntoIterator<Item = &'a ClusterNodeIdentity>,
        placement_candidate_identities: impl IntoIterator<Item = &'a ClusterNodeIdentity>,
    ) -> Self {
        let domain = inputs.domain().clone();
        let reads = Self::step_reads(&decision, inputs);
        let eligibility = TransactionScheduleEligibility::of_nodes(
            domain,
            CountedNodes::of(&reads),
            live_identities,
            placement_candidate_identities,
        );
        Self {
            decision,
            reads,
            eligibility,
        }
    }

    pub fn decision(&self) -> &TransactionCommitPlan {
        &self.decision
    }

    /// What each step depends on, in step order.
    pub fn reads(&self) -> &[DomainReads] {
        &self.reads
    }

    pub fn eligibility(&self) -> &TransactionScheduleEligibility {
        &self.eligibility
    }

    /// What each step of `decision` depends on when it is decided from `inputs`.
    fn step_reads(
        decision: &TransactionCommitPlan,
        inputs: DomainPlanningInputs,
    ) -> Vec<DomainReads> {
        let mut expected = inputs;
        let mut reads = Vec::with_capacity(decision.steps.len());
        for step in &decision.steps {
            reads.push(Self::reads_of(&expected, step));
            expected = Self::after_step(expected, step);
        }
        reads
    }

    /// What each step of this plan's decision depends on when it is decided from `inputs`.
    pub(crate) fn reads_from(&self, inputs: DomainPlanningInputs) -> Vec<DomainReads> {
        Self::step_reads(&self.decision, inputs)
    }

    fn reads_of(inputs: &DomainPlanningInputs, step: &TransactionCommitPlanStep) -> DomainReads {
        match &step.kind {
            TransactionCommitStepKind::Models {
                writes, depends_on, ..
            } => inputs.model_step_reads(writes, depends_on),
            TransactionCommitStepKind::CreateResource { .. }
            | TransactionCommitStepKind::EditResourceLabels { .. } => inputs.catalog_reads(),
            TransactionCommitStepKind::ResetWasmState { units, .. } => inputs.reset_reads(units),
        }
    }

    fn after_step(
        inputs: DomainPlanningInputs,
        step: &TransactionCommitPlanStep,
    ) -> DomainPlanningInputs {
        match &step.kind {
            TransactionCommitStepKind::Models { writes, .. } => inputs.after_writes(writes),
            TransactionCommitStepKind::CreateResource {
                resource,
                labels,
                already_existed,
            } => {
                if *already_existed {
                    inputs
                } else {
                    inputs.after_resource_catalog(resource.clone(), labels.clone())
                }
            }
            TransactionCommitStepKind::EditResourceLabels { resource, labels } => {
                inputs.after_resource_catalog(resource.clone(), labels.clone())
            }
            TransactionCommitStepKind::ResetWasmState { units, .. } => {
                inputs.after_guest_state_reset(units)
            }
        }
    }
}

/// One recovered step with every value execution may consume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrozenTransactionCommitStep {
    pub decision: TransactionCommitPlanStep,
    pub reads: DomainReads,
    /// The eligibility the transaction was admitted under of the nodes this step counts on.
    pub eligibility: TransactionScheduleEligibility,
}

impl FrozenTransactionCommitStep {
    /// What the step's effect depends on, once the step's own pause took effect.
    fn effect_reads(&self) -> DomainReads {
        if matches!(
            &self.decision.kind,
            TransactionCommitStepKind::Models { .. }
        ) && self
            .decision
            .impact
            .planned()
            .pause
            .level()
            .requires_domain_pause()
        {
            self.reads.clone().after_domain_pause()
        } else {
            self.reads.clone()
        }
    }

    /// The change a model step makes of the domain's schedule, before the step's own pause. Absent
    /// for every other step.
    pub fn change(&self) -> Option<DomainChange> {
        match &self.decision.kind {
            TransactionCommitStepKind::Models { writes, .. } => Some(DomainChange {
                reads: self.reads.clone(),
                writes: (**writes).clone(),
            }),
            TransactionCommitStepKind::CreateResource { .. }
            | TransactionCommitStepKind::EditResourceLabels { .. }
            | TransactionCommitStepKind::ResetWasmState { .. } => None,
        }
    }

    pub(crate) fn matches_effect(
        &self,
        success: bool,
        effect: Option<&TransactionStepEffect>,
    ) -> bool {
        if !success {
            return effect.is_none();
        }
        let expected_reads = self.effect_reads();
        match (&self.decision.kind, effect) {
            (
                TransactionCommitStepKind::Models { writes, .. },
                Some(TransactionStepEffect::ChangeDomainSchedule { change }),
            ) => change.reads == expected_reads && change.writes.switch_moves_beside(writes),
            (
                TransactionCommitStepKind::CreateResource {
                    resource,
                    labels,
                    already_existed: false,
                },
                Some(TransactionStepEffect::CreateResourceCatalog {
                    reads,
                    identifier,
                    labels: applied,
                }),
            ) => **reads == expected_reads && identifier == resource && applied == labels,
            (
                TransactionCommitStepKind::EditResourceLabels { resource, labels },
                Some(TransactionStepEffect::EditResourceLabels {
                    reads,
                    identifier,
                    labels: applied,
                }),
            ) => **reads == expected_reads && identifier == resource && applied == labels,
            (
                TransactionCommitStepKind::ResetWasmState { reset, request, .. },
                Some(TransactionStepEffect::ResetWasmState {
                    reads,
                    reset: applied_reset,
                    request: applied_request,
                }),
            ) => **reads == expected_reads && reset == applied_reset && request == applied_request,
            (TransactionCommitStepKind::Models { transitions, .. }, None) => transitions.is_empty(),
            (
                TransactionCommitStepKind::CreateResource {
                    already_existed: true,
                    ..
                },
                None,
            ) => true,
            _ => false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct TransactionCommitPlanStepKey {
    transaction_id: String,
    index: usize,
}

impl TransactionCommitPlanStepKey {
    fn new(transaction_id: &str, index: usize) -> Self {
        Self {
            transaction_id: transaction_id.to_string(),
            index,
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
struct TransactionCommitPlanRecordHeader {
    preview: TransactionPreviewIdentity,
    #[rkyv(with = nervix_models::CountAsU64)]
    step_count: usize,
    eligibility: TransactionScheduleEligibility,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
struct TransactionCommitPlanRecordStep {
    decision: TransactionCommitPlanStep,
    reads: DomainReads,
}

impl crate::records::StoredUnder<String> for TransactionCommitPlanRecordHeader {
    fn is_stored_under(&self, transaction_id: &String) -> bool {
        self.preview.transaction_id == *transaction_id
    }
}

impl crate::records::StoredUnder<TransactionCommitPlanStepKey> for TransactionCommitPlanRecordStep {
    fn is_stored_under(&self, _: &TransactionCommitPlanStepKey) -> bool {
        true
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TransactionCommitPlanRecords {
    headers: Records<String, TransactionCommitPlanRecordHeader>,
    steps: Records<TransactionCommitPlanStepKey, TransactionCommitPlanRecordStep>,
}

impl TransactionCommitPlanRecords {
    pub(crate) fn load(
        keyspace: &Keyspace,
        failures: &nervix_models::LocalDatabaseFailures,
    ) -> io::Result<Self> {
        Ok(Self {
            headers: Records::load(COMMIT_PLAN_HEADER_TAG, keyspace, failures)?,
            steps: Records::load(COMMIT_PLAN_STEP_TAG, keyspace, failures)?,
        })
    }

    /// How many keyed records the commit plans store.
    pub(crate) fn stored_records(&self) -> Option<usize> {
        self.headers.len().checked_add(self.steps.len())
    }

    pub(crate) fn write_changes(
        &self,
        preceding: &Self,
        batch: &mut DurableBatch<'_>,
        keyspace: &Keyspace,
    ) -> io::Result<()> {
        self.headers
            .write_changes(&preceding.headers, COMMIT_PLAN_HEADER_TAG, batch, keyspace)?;
        self.steps
            .write_changes(&preceding.steps, COMMIT_PLAN_STEP_TAG, batch, keyspace)
    }

    pub(crate) fn insert(
        &mut self,
        plan: &TransactionCommitAdmissionPlan,
    ) -> error_stack::Result<(), TransactionCommitPlanStoreError> {
        let decision = plan.decision();
        if decision.steps.len() != plan.reads().len() {
            return Err(Report::new(TransactionCommitPlanStoreError::ReadCount {
                steps: decision.steps.len(),
                reads: plan.reads().len(),
            }));
        }
        let transaction_id = &decision.preview.transaction_id;
        let header = TransactionCommitPlanRecordHeader {
            preview: decision.preview.clone(),
            step_count: decision.steps.len(),
            eligibility: plan.eligibility().clone(),
        };
        if self
            .headers
            .get(transaction_id)
            .is_some_and(|existing| existing != &header)
        {
            return Err(Report::new(
                TransactionCommitPlanStoreError::ConflictingPlan,
            ));
        }
        for (index, (decision, reads)) in decision.steps.iter().zip(plan.reads()).enumerate() {
            let key = TransactionCommitPlanStepKey::new(transaction_id, index);
            let step = TransactionCommitPlanRecordStep {
                decision: decision.clone(),
                reads: reads.clone(),
            };
            if self
                .steps
                .get(&key)
                .is_some_and(|existing| existing != &step)
            {
                return Err(Report::new(
                    TransactionCommitPlanStoreError::ConflictingPlan,
                ));
            }
        }

        self.headers.insert(transaction_id.clone(), header);
        for (index, (decision, reads)) in decision
            .steps
            .iter()
            .cloned()
            .zip(plan.reads().iter().cloned())
            .enumerate()
        {
            self.steps.insert(
                TransactionCommitPlanStepKey::new(transaction_id, index),
                TransactionCommitPlanRecordStep { decision, reads },
            );
        }
        Ok(())
    }

    pub(crate) fn matches_admission(&self, plan: &TransactionCommitAdmissionPlan) -> bool {
        let decision = plan.decision();
        let transaction_id = &decision.preview.transaction_id;
        let header = TransactionCommitPlanRecordHeader {
            preview: decision.preview.clone(),
            step_count: decision.steps.len(),
            eligibility: plan.eligibility().clone(),
        };
        if self.headers.get(transaction_id) != Some(&header)
            || decision.steps.len() != plan.reads().len()
        {
            return false;
        }
        decision
            .steps
            .iter()
            .zip(plan.reads())
            .enumerate()
            .all(|(index, (decision, reads))| {
                self.steps
                    .get(&TransactionCommitPlanStepKey::new(transaction_id, index))
                    == Some(&TransactionCommitPlanRecordStep {
                        decision: decision.clone(),
                        reads: reads.clone(),
                    })
            })
    }

    pub(crate) fn step(
        &self,
        transaction_id: &str,
        index: usize,
    ) -> error_stack::Result<FrozenTransactionCommitStep, TransactionCommitPlanReadError> {
        let header = self
            .headers
            .get(transaction_id)
            .ok_or_else(|| Report::new(TransactionCommitPlanReadError::MissingHeader))?;
        if index >= header.step_count {
            return Err(Report::new(TransactionCommitPlanReadError::MissingStep {
                index,
            }));
        }
        let step = self
            .steps
            .get(&TransactionCommitPlanStepKey::new(transaction_id, index))
            .ok_or_else(|| Report::new(TransactionCommitPlanReadError::MissingStep { index }))?;
        Ok(FrozenTransactionCommitStep {
            decision: step.decision.clone(),
            reads: step.reads.clone(),
            eligibility: header.eligibility.of_step(&step.reads),
        })
    }

    pub(crate) fn remove(&mut self, transaction_id: &str) {
        self.headers.remove(transaction_id);
        self.steps
            .retain(|key, _| key.transaction_id != transaction_id);
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TransactionCommitPlanStoreError {
    #[error("transaction commit plan has {steps} step(s) and {reads} captured read set(s)")]
    ReadCount { steps: usize, reads: usize },
    #[error("transaction commit plan conflicts with retained plan content")]
    ConflictingPlan,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TransactionCommitPlanReadError {
    #[error("transaction commit plan header is missing")]
    MissingHeader,
    #[error("transaction commit plan is missing step {index}")]
    MissingStep { index: usize },
}

#[cfg(test)]
pub(crate) fn test_admission_plan(
    state: &crate::StateMachineData,
    domain: &DomainName,
    decision: TransactionCommitPlan,
) -> TransactionCommitAdmissionPlan {
    let inputs = state.domain_planning_inputs(domain);
    TransactionCommitAdmissionPlan::capture(decision, inputs, [], [])
}

#[cfg(test)]
pub(crate) fn assert_count_archives(count: usize) {
    use crate::archive_count_tests::assert_round_trip;

    let domain = DomainName::parse("tenant").assured("the literal follows the name rule");
    let header = TransactionCommitPlanRecordHeader {
        preview: crate::transaction::test_commit_plan("count-transaction", 1).preview,
        step_count: count,
        eligibility: TransactionScheduleEligibility::of_nodes(
            domain,
            CountedNodes::default(),
            [],
            [],
        ),
    };
    assert_round_trip(&header);
}

#[cfg(test)]
mod tests {
    use nervix_models::{DomainName, ResourceName};

    use super::*;
    use crate::{StateMachineData, TransactionCommitStepKind, transaction::test_commit_plan};

    fn admission_plan(
        transaction_id: &str,
        operation_count: usize,
    ) -> TransactionCommitAdmissionPlan {
        let decision = test_commit_plan(transaction_id, operation_count);
        let domain =
            DomainName::parse("tenant").assured("the test domain is an identifier-shaped literal");
        let state = StateMachineData::default();
        test_admission_plan(&state, &domain, decision)
    }

    #[test]
    fn plan_steps_are_exact_idempotent_and_removed_as_one_transaction() {
        let plan = admission_plan("tx", 2);
        let mut records = TransactionCommitPlanRecords::default();
        records
            .insert(&plan)
            .assured("the test plan has matching captured inputs");
        records
            .insert(&plan)
            .assured("replaying the identical plan is idempotent");

        assert_eq!(
            records
                .step("tx", 0)
                .assured("the first retained step exists")
                .decision,
            plan.decision.steps[0]
        );
        assert_eq!(
            records
                .step("tx", 1)
                .assured("the second retained step exists")
                .decision,
            plan.decision.steps[1]
        );
        let Err(error) = records.step("tx", 2) else {
            panic!("the plan has only two steps");
        };
        assert_eq!(
            error.current_context(),
            &TransactionCommitPlanReadError::MissingStep { index: 2 }
        );

        let mut conflicting = plan.clone();
        conflicting.decision.steps[1].kind = TransactionCommitStepKind::CreateResource {
            labels: nervix_models::EntityLabels::default(),
            resource: ResourceName::parse("different")
                .assured("the test resource is an identifier-shaped literal"),
            already_existed: false,
        };
        let conflicting = test_admission_plan(
            &StateMachineData::default(),
            plan.eligibility.domain(),
            conflicting.decision,
        );
        let preceding = records.clone();
        let Err(error) = records.insert(&conflicting) else {
            panic!("the retained address must reject different plan content");
        };
        assert_eq!(
            error.current_context(),
            &TransactionCommitPlanStoreError::ConflictingPlan
        );
        assert_eq!(records, preceding);

        records.remove("tx");
        let Err(error) = records.step("tx", 0) else {
            panic!("removing a transaction removes its plan header");
        };
        assert_eq!(
            error.current_context(),
            &TransactionCommitPlanReadError::MissingHeader
        );
    }
}
