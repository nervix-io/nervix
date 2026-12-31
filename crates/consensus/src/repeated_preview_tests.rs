//! Two plans of one preview can see different runs and different room on the servers.
//!
//! Layer: test harness.
//! - **Owns.** What a commit keeps of the memory its plan assessed, and which later plans of the
//!   same preview join it.
//! - **Depends on.** Current consensus commands, transaction reports and commit plans.
//! - **Must not know.** How a plan chooses servers, runtime installation or session timing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests repeated transaction commit admission")
)]

use nervix_models::{
    ActualExecutionStepImpact, ClusterNodeIncarnation, EntityLabels, ExecutionStepImpactReport,
    MemoryAssessment, MemoryRoom, MemoryRoomBound, PauseRequirement, PlannedServerRoom, Timestamp,
    TransactionCommitPlan, TransactionImpactReport, TransactionPreviewIdentity,
};

use super::*;
use crate::{
    transaction_plan::TransactionCommitAdmissionPlan,
    transaction_report::{TransactionReportArchive, test_report},
};

const TRANSACTION: &str = "tx-memory";

fn domain() -> DomainName {
    DomainName::parse("tenant").assured("the test domain is an identifier-shaped literal")
}

fn owner() -> UserName {
    UserName::parse("app_user").assured("the test owner is an identifier-shaped literal")
}

fn activity(at: i64) -> TransactionActivity {
    TransactionActivity::from_timeout(Timestamp::from_unix_nanos(at), Duration::from_nanos(10))
}

fn server() -> ClusterNodeName {
    ClusterNodeName::parse("node-1").assured("the test server is an identifier-shaped literal")
}

/// The assessment of a change that adds nothing to a server with `bytes` of room.
fn assessment(bytes: u64) -> MemoryAssessment {
    let room = MemoryRoom {
        bytes,
        bound: MemoryRoomBound::Data,
        missing: Vec::new(),
    };
    MemoryAssessment {
        nodes: Vec::new(),
        servers: BTreeMap::from([(server(), PlannedServerRoom::Read(room))]),
        crowded: Vec::new(),
    }
}

/// One plan of the test transaction, whose one statement creates a resource.
struct Planned {
    report: TransactionReportArchive,
    decision: TransactionCommitPlan,
}

impl Planned {
    /// The plan with `memory` assessed for its step.
    fn assessing(memory: Option<MemoryAssessment>) -> Self {
        Self::with_step(|step| step.with_memory(memory))
    }

    fn with_step(
        change: impl FnOnce(ExecutionStepImpactReport) -> ExecutionStepImpactReport,
    ) -> Self {
        let mut decision = crate::transaction::test_commit_plan(TRANSACTION, 1);
        let report = test_report(&domain(), 1);
        let [step] = decision.steps.as_mut_slice() else {
            panic!("one statement is one step");
        };
        step.impact = change(step.impact.clone());
        let report = TransactionImpactReport::new(
            report.domain().clone(),
            report.position(),
            report.planning_basis(),
            report.completeness().clone(),
            report.operations().to_vec(),
            vec![step.impact.clone()],
        )
        .assured("only the step's own figures differ from the test report");
        let report = TransactionReportArchive::new(TRANSACTION.to_string(), report)
            .assured("the test report topology can be archived");
        Self { report, decision }
    }

    fn preview(&self) -> &TransactionPreviewIdentity {
        self.report.identity()
    }

    /// The commit of this plan, made while `live` ran.
    fn commit(&self, state: &StateMachineData, live: &[ClusterNodeIdentity]) -> ConsensusCommand {
        let inputs = state.domain_planning_inputs(&domain());
        let plan = TransactionCommitAdmissionPlan::capture(self.decision.clone(), inputs, live, []);
        ConsensusCommand::StartTransactionCommit {
            id: TRANSACTION.to_string(),
            owner: owner(),
            activity: activity(3),
            expected_preview: self.preview().clone(),
            report: Box::new(self.report.clone()),
            plan: Box::new(plan),
        }
    }
}

/// A state whose open transaction holds one statement, queued by a plan that read no memory.
fn queued() -> StateMachineData {
    let mut state = StateMachineData::default();
    let transaction =
        ReplicatedTransaction::open(TRANSACTION.to_string(), domain(), owner(), activity(1));
    apply_consensus_command(
        &mut state,
        &ConsensusCommand::OpenTransaction {
            transaction: Box::new(transaction),
            max_open_transactions: 4,
        },
    );
    let queued = apply_consensus_command(
        &mut state,
        &ConsensusCommand::QueueTransactionStatement {
            id: TRANSACTION.to_string(),
            owner: owner(),
            domain: domain(),
            activity: activity(2),
            statement: Box::new(TransactionStatement::test_admitted(
                TransactionStatementRequest {
                    request_reference: nervix_models::CommandExecutionReference::parse(
                        "queue-resource",
                    )
                    .assured("the test request reference is an accepted literal"),
                    expected_position: 0,
                    source: "CREATE RESOURCE resource_0".to_string(),
                    statement: Statement::CreateResource(nervix_models::CreateStatement::new(
                        nervix_models::CreateResource {
                            identifier: ResourceName::parse("resource_0")
                                .assured("the test resource is an identifier-shaped literal"),
                            labels: EntityLabels::default(),
                        },
                        false,
                    )),
                },
            )),
            report: Box::new(Planned::assessing(None).report),
            limits: TransactionQueueLimits {
                max_statements: 4,
                max_source_bytes: 1024,
            },
        },
    );
    applied(queued).assured("the statement is queued with a matching report");
    state
}

fn applied(
    command: AppliedConsensusCommand,
) -> Result<ReplicatedTransaction, TransactionMutationError> {
    let ConsensusResponse::Transaction(response) = command.response else {
        panic!("a transaction command answers with its transaction");
    };
    response.result
}

/// What the retained report of the test transaction says about memory.
fn retained_memory(state: &StateMachineData) -> Option<MemoryAssessment> {
    let report = state
        .transaction_reports
        .report(Planned::assessing(None).preview())
        .assured("the transaction keeps the report of its preview");
    report.execution_steps()[0].memory().cloned()
}

fn frozen_memory(state: &StateMachineData) -> Option<MemoryAssessment> {
    let step = state
        .transaction_commit_plans
        .step(TRANSACTION, 0)
        .assured("the admission freezes its step");
    step.decision.impact.memory().cloned()
}

#[test]
fn a_commit_keeps_the_memory_its_own_plan_assessed_under_the_queued_preview() {
    let mut state = queued();
    assert_eq!(retained_memory(&state), None);
    let planned = Planned::assessing(Some(assessment(1_024)));
    let start = planned.commit(&state, &[]);
    let started = applied(apply_consensus_command(&mut state, &start))
        .assured("the room of a server is no part of the preview");
    assert!(matches!(started.state, TransactionState::Committing(_)));
    assert_eq!(retained_memory(&state), Some(assessment(1_024)));
    assert_eq!(frozen_memory(&state), Some(assessment(1_024)));
}

#[test]
fn a_repeated_commit_that_read_other_memory_and_runs_joins_the_admitted_one() {
    let mut state = queued();
    let first = Planned::assessing(Some(assessment(1_024)));
    let start = first.commit(&state, &[]);
    let started = applied(apply_consensus_command(&mut state, &start))
        .assured("the first commit is admitted");
    let admitted = state.clone();

    let run = ClusterNodeIdentity::new(server(), ClusterNodeIncarnation::new(7));
    let again = Planned::assessing(Some(assessment(9_999)));
    let repeated = again.commit(&state, std::slice::from_ref(&run));
    let joined = applied(apply_consensus_command(&mut state, &repeated))
        .assured("the repeated commit joins the first one");
    assert_eq!(joined, started);
    assert_eq!(state, admitted, "the admitted plan and its figures stay");

    let otherwise = Planned::with_step(|step| {
        let mut planned = step.planned().clone();
        planned.pause = PauseRequirement::Domain { domain: domain() };
        ExecutionStepImpactReport::new(step.operations(), planned, step.actual().clone())
    });
    let conflicting = otherwise.commit(&state, &[]);
    let refused = applied(apply_consensus_command(&mut state, &conflicting));
    assert!(matches!(
        refused,
        Err(TransactionMutationError::InvalidCommitPlan { id }) if id == TRANSACTION
    ));
    assert_eq!(state, admitted);
}

#[test]
fn a_step_reports_the_memory_it_was_admitted_with() {
    let mut state = queued();
    let planned = Planned::assessing(Some(assessment(1_024)));
    let start = planned.commit(&state, &[]);
    applied(apply_consensus_command(&mut state, &start)).assured("the commit is admitted");
    let admitted = state.clone();
    let step = |memory: Option<MemoryAssessment>| {
        let mut impact = planned.decision.steps[0].impact.clone().with_memory(memory);
        *impact.actual_mut() = ActualExecutionStepImpact::applying();
        ConsensusCommand::AdvanceTransactionCommit {
            tenure: None,
            id: TRANSACTION.to_string(),
            expected_next_statement: 0,
            next_statement: 1,
            at: Timestamp::from_unix_nanos(4),
            result: Box::new(TransactionStepResult {
                published_drop: None,
                impact,
                result: TransactionCommandResult {
                    success: true,
                    message: "created resource 'resource_0'".to_string(),
                    diagnostics: Vec::new(),
                    already_existed: false,
                    admission: None,
                },
            }),
            effect: Some(Box::new(TransactionStepEffect::CreateResourceCatalog {
                reads: Box::new(admitted.domain_planning_inputs(&domain()).catalog_reads()),
                identifier: ResourceName::parse("resource_0")
                    .assured("the test resource is an identifier-shaped literal"),
                labels: EntityLabels::default(),
            })),
            completion: Some(TransactionOutcome::Committed),
        }
    };
    for other in [None, Some(assessment(9_999))] {
        let refused = applied(apply_consensus_command(&mut state, &step(other)));
        assert!(matches!(
            refused,
            Err(TransactionMutationError::InvalidStepResult { id }) if id == TRANSACTION
        ));
    }
    let advanced = step(Some(assessment(1_024)));
    applied(apply_consensus_command(&mut state, &advanced))
        .assured("the step reports what it was admitted with");
    assert_eq!(retained_memory(&state), Some(assessment(1_024)));
}
