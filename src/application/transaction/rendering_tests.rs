//! Transaction inspection rendering tests.
//!
//! Test harness outside the product layer order.
//! - **Owns.** Assertions that TEXT and JSON render the same inspected report and that selecting
//!   an operation reorders the report without narrowing it.
//! - **Depends on.** The rendering under test and hand-built impact reports.
//! - **Must not know.** Production ownership beyond the parent module under test.

use std::collections::{BTreeMap, BTreeSet};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    ActivationAction, ActivationImpact, ActualExecutionStepImpact, ActualQuiescence,
    AffectedTopology, AssessedNode, AttributedGateBoundary, AttributedImpactNode, BranchCoverage,
    BranchKeyFingerprint, CanonicalImpactSet, ClusterNodeName, ConfigurationImpact,
    ConfigurationTransition, DomainName, ExecutionStepImpactReport, ExecutionStepOutcome,
    ForceFlushImpact, HeldPer, HoldingLimit, ImpactAttribution, ImpactDiagnostic,
    ImpactDiagnosticKind, ImpactEffects, ImpactGateBoundary, ImpactNodeCoverage,
    ImpactPlanningBasis, ImpactReportCompleteness, ImpactTopology, InspectionFormat,
    MemoryAssessment, MemoryRoom, MemoryRoomBound, ModelChangeAspect, ModelKind, NodeMemoryPlan,
    NodeMemoryPlanParts, NodeRef, OperationImpactReason, OperationImpactReport,
    OwnershipMoveImpact, ParametrizerName, PauseRequirement, PlannedExecutionStepImpact,
    PlannedHolding, PlannedHoldingKind, PlannedServerRoom, PlannedUnitRange, PlannedUnitRun,
    PlannedUnits, QuiesceSubgraph, QuiescenceOutcome, RebuildImpact, RebuildReason, RelayName,
    RequestedResourceVersion, ResourceBindingImpact, ResourceCatalogAction, ResourceCatalogImpact,
    ResourceName, RunningCopies, StatePurge, StateResetImpact, TransactionImpactReport,
    TransactionInspection, TransactionLifecycle, TransactionOperation, TransactionOperationNumber,
    TransactionOperationRange, TransactionPosition, TransactionStatus, UnitsOnServer,
    WasmProcessorName,
};
use nonzero_ext::nonzero;

use super::InspectionRendering;

fn operation(number: usize) -> TransactionOperationNumber {
    TransactionOperationNumber::from_index(
        number
            .checked_sub(1)
            .assured("a test operation number is one-based"),
    )
    .assured("a test operation number is addressable")
}

fn domain() -> DomainName {
    DomainName::parse("payments").assured("the fixture domain is an accepted literal")
}

fn node(kind: ModelKind, name: &str) -> NodeRef {
    NodeRef::new(
        kind,
        nervix_models::ModelName::parse(name).assured("the fixture names are accepted literals"),
    )
}

fn step_range(first: usize, last: usize) -> TransactionOperationRange {
    TransactionOperationRange::new(operation(first), operation(last))
        .assured("the fixture ranges are ordered")
}

/// Two operations applied as one entity-paused step, and a third that creates a resource alone.
fn three_operation_report(completeness: ImpactReportCompleteness) -> TransactionImpactReport {
    let schema = node(ModelKind::Schema, "orders");
    let junction = node(ModelKind::Junction, "enrich");
    let paused_step = step_range(1, 2);
    let catalog_step = step_range(3, 3);
    let models = resource("models");
    let created = ConfigurationImpact {
        transition: ConfigurationTransition::Created {
            node: schema.clone(),
        },
        attribution: ImpactAttribution::single(operation(1)),
    };
    let changed = ConfigurationImpact {
        transition: ConfigurationTransition::Changed {
            node: junction.clone(),
        },
        attribution: ImpactAttribution::single(operation(2)),
    };
    let rebuild = RebuildImpact {
        node: ImpactNodeCoverage::all_executions(junction.clone()),
        reason: RebuildReason::Configuration,
        attribution: ImpactAttribution::single(operation(2)),
    };
    let scope = QuiesceSubgraph::new(
        domain(),
        [AttributedImpactNode {
            coverage: ImpactNodeCoverage::all_executions(junction.clone()),
            attribution: ImpactAttribution::single(operation(2)),
        }],
        [AttributedGateBoundary {
            boundary: ImpactGateBoundary {
                relay: RelayName::parse("orders_in").assured("the fixture relay is accepted"),
                branches: BranchCoverage::All,
            },
            attribution: ImpactAttribution::single(operation(2)),
        }],
    );
    let operations = vec![
        OperationImpactReport {
            number: operation(1),
            operation: TransactionOperation::CreateConfiguration {
                domain: domain(),
                node: schema,
            },
            execution_step: paused_step,
            completeness: ImpactReportCompleteness::Complete,
            reasons: Vec::new(),
            contribution: ImpactEffects {
                changed_configuration: CanonicalImpactSet::new([created.clone()]),
                ..ImpactEffects::default()
            },
        },
        OperationImpactReport {
            number: operation(2),
            operation: TransactionOperation::AlterConfiguration {
                domain: domain(),
                node: junction.clone(),
            },
            execution_step: paused_step,
            completeness: ImpactReportCompleteness::Complete,
            reasons: vec![OperationImpactReason::Configuration {
                node: junction,
                aspect: ModelChangeAspect::ProcessorRoutes,
            }],
            contribution: ImpactEffects {
                changed_configuration: CanonicalImpactSet::new([changed.clone()]),
                rebuilds: CanonicalImpactSet::new([rebuild.clone()]),
                ..ImpactEffects::default()
            },
        },
        OperationImpactReport {
            number: operation(3),
            operation: TransactionOperation::CreateResource {
                domain: domain(),
                resource: models.clone(),
            },
            execution_step: catalog_step,
            completeness: ImpactReportCompleteness::Complete,
            reasons: vec![OperationImpactReason::ResourceCatalog { resource: models }],
            contribution: ImpactEffects::default(),
        },
    ];
    let steps = vec![
        ExecutionStepImpactReport::new(
            paused_step,
            PlannedExecutionStepImpact {
                completeness: ImpactReportCompleteness::Complete,
                pause: PauseRequirement::Subgraph { scope },
                effects: ImpactEffects {
                    changed_configuration: CanonicalImpactSet::new([created, changed]),
                    rebuilds: CanonicalImpactSet::new([rebuild]),
                    ..ImpactEffects::default()
                },
            },
            ActualExecutionStepImpact::unattempted(),
        ),
        ExecutionStepImpactReport::new(
            catalog_step,
            PlannedExecutionStepImpact {
                completeness: ImpactReportCompleteness::Complete,
                pause: PauseRequirement::NoPause,
                effects: ImpactEffects::default(),
            },
            ActualExecutionStepImpact::unattempted(),
        ),
    ];
    TransactionImpactReport::new(
        domain(),
        TransactionPosition::new(3),
        ImpactPlanningBasis::new([0xab; 32]),
        completeness,
        operations,
        steps,
    )
    .assured("the fixture numbers its operations in order and covers each with one step")
}

fn inspection(
    lifecycle: TransactionLifecycle,
    applied_operations: usize,
    selected: Option<TransactionOperationNumber>,
    report: TransactionImpactReport,
) -> TransactionInspection {
    let transaction = TransactionStatus::new(
        "0199c1a0-7c1e".to_string(),
        domain(),
        lifecycle,
        report.position(),
        applied_operations,
    )
    .assured("the fixture never applies more operations than it accepted");
    TransactionInspection {
        transaction,
        operation: selected,
        report,
    }
}

fn planning_basis_line() -> String {
    format!("planning basis: {}", "ab".repeat(32))
}

#[test]
fn text_renders_identity_scope_operations_and_steps_in_order() {
    let inspection = inspection(
        TransactionLifecycle::Open,
        0,
        None,
        three_operation_report(ImpactReportCompleteness::Complete),
    );

    let text = InspectionRendering::new(&inspection).render(InspectionFormat::Text);

    let expected = [
        "transaction: 0199c1a0-7c1e",
        "domain: payments",
        "state: OPEN",
        "operations: 3 accepted, 0 applied, 3 pending",
        "report: COMPLETE",
        &planning_basis_line(),
        "quiesce level: ENTITY_PAUSE",
        "pause: SUBGRAPH nodes=1 gates=1",
        "  node kind=junction name=enrich branches=ALL operations=2",
        "  gate relay=orders_in branches=ALL operations=2",
        "operation 1: CREATE_CONFIGURATION kind=schema name=orders",
        "  execution step: 1-2",
        "operation 2: ALTER_CONFIGURATION kind=junction name=enrich",
        "  execution step: 1-2",
        "  reason: CONFIGURATION kind=junction name=enrich aspect=PROCESSOR_ROUTES",
        "operation 3: CREATE_RESOURCE resource=models",
        "  execution step: 3",
        "  reason: RESOURCE_CATALOG resource=models",
        "execution step 1-2: planned ENTITY_PAUSE, actual DYNAMIC, outcome UNATTEMPTED",
        "  pause: SUBGRAPH nodes=1 gates=1",
        "    node kind=junction name=enrich branches=ALL operations=2",
        "    gate relay=orders_in branches=ALL operations=2",
        "  effect: configuration CREATED kind=schema name=orders operations=1",
        "  effect: configuration CHANGED kind=junction name=enrich operations=2",
        "  effect: rebuild CONFIGURATION kind=junction name=enrich branches=ALL operations=2",
        "execution step 3: planned DYNAMIC, actual DYNAMIC, outcome UNATTEMPTED",
        "  pause: NO_PAUSE",
    ]
    .join("\n");
    assert_eq!(text, expected);
}

#[test]
fn a_selected_operation_leads_with_its_contribution_and_step_without_narrowing_the_report() {
    let inspection = inspection(
        TransactionLifecycle::Open,
        0,
        Some(operation(2)),
        three_operation_report(ImpactReportCompleteness::Complete),
    );

    let text = InspectionRendering::new(&inspection).render(InspectionFormat::Text);
    let lines = text.lines().collect::<Vec<_>>();

    let selected = lines
        .iter()
        .position(|line| *line == "inspected operation: 2")
        .verified("the selected operation is named");
    assert_eq!(
        &lines[selected + 1..selected + 6],
        [
            "operation 2: ALTER_CONFIGURATION kind=junction name=enrich",
            "  execution step: 1-2",
            "  reason: CONFIGURATION kind=junction name=enrich aspect=PROCESSOR_ROUTES",
            "  contribution: configuration CHANGED kind=junction name=enrich operations=2",
            "  contribution: rebuild CONFIGURATION kind=junction name=enrich branches=ALL \
             operations=2",
        ]
    );
    assert_eq!(
        lines[selected + 6],
        "execution step 1-2: planned ENTITY_PAUSE, actual DYNAMIC, outcome UNATTEMPTED"
    );
    let summary = lines
        .iter()
        .position(|line| *line == "quiesce level: ENTITY_PAUSE")
        .verified("the whole transaction's requirement is still reported");
    assert!(summary > selected, "the selected operation comes first");
    for rest in [
        "operation 1: CREATE_CONFIGURATION kind=schema name=orders",
        "operation 3: CREATE_RESOURCE resource=models",
        "execution step 3: planned DYNAMIC, actual DYNAMIC, outcome UNATTEMPTED",
    ] {
        assert_eq!(
            lines.iter().filter(|line| **line == rest).count(),
            1,
            "{rest:?} is reported exactly once"
        );
    }
    assert_eq!(
        lines
            .iter()
            .filter(|line| line.starts_with("operation 2:"))
            .count(),
        1,
        "the selected operation is not repeated"
    );
}

/// The junction `enrich` on `node-1`, which sends `enriched` at `limit` bytes, beside a room of
/// 1 MiB.
fn planned_output(limit: u64) -> MemoryAssessment {
    let server = ClusterNodeName::parse("node-1").assured("the test server is an accepted literal");
    let plan = NodeMemoryPlan::new(NodeMemoryPlanParts {
        node: node(ModelKind::Junction, "enrich"),
        request: None,
        copies: RunningCopies {
            parametrizers: BTreeSet::new(),
            outside_branches: true,
        },
        holdings: vec![PlannedHolding {
            kind: PlannedHoldingKind::RouteOutput {
                relay: RelayName::parse("enriched").assured("the test relay is accepted"),
                buffers: nonzero!(1u64),
            },
            per: HeldPer::Unit,
            limit: HoldingLimit::Bytes(limit),
        }],
        units: PlannedUnits::Scheduled {
            runs: vec![PlannedUnitRun {
                range: PlannedUnitRange::Single,
                branches: BTreeMap::new(),
                partitions: BTreeMap::new(),
                servers: BTreeMap::from([(
                    server.clone(),
                    UnitsOnServer {
                        units: nonzero!(1u64),
                        added: 1,
                    },
                )]),
            }],
        },
    })
    .assured("the test plan names no branches it does not count");
    let room = MemoryRoom {
        bytes: 1_048_576,
        bound: MemoryRoomBound::Data,
        missing: Vec::new(),
    };
    MemoryAssessment {
        nodes: vec![AssessedNode {
            plan,
            elsewhere: BTreeMap::new(),
        }],
        servers: BTreeMap::from([(server, PlannedServerRoom::Read(room))]),
        crowded: Vec::new(),
    }
}

/// `report` with what each of its steps adds up to on the servers.
fn with_memory(
    report: &TransactionImpactReport,
    assessments: [Option<MemoryAssessment>; 2],
) -> TransactionImpactReport {
    let mut steps = Vec::new();
    for (step, memory) in report.execution_steps().iter().zip(assessments) {
        steps.push(step.clone().with_memory(memory));
    }
    TransactionImpactReport::new(
        report.domain().clone(),
        report.position(),
        report.planning_basis(),
        report.completeness().clone(),
        report.operations().to_vec(),
        steps,
    )
    .assured("an assessment changes no operation and no step range")
}

#[test]
fn text_shows_the_memory_of_the_whole_transaction_once_after_its_summary() {
    let report = three_operation_report(ImpactReportCompleteness::Complete);
    let last = Some(planned_output(2_097_152));
    for (selected, assessments) in [
        (None, [Some(planned_output(1_024)), last.clone()]),
        (None, [last.clone(), None]),
        (Some(operation(2)), [last, None]),
    ] {
        let inspection = inspection(
            TransactionLifecycle::Open,
            0,
            selected,
            with_memory(&report, assessments),
        );
        let text = InspectionRendering::new(&inspection).render(InspectionFormat::Text);
        let lines = text.lines().collect::<Vec<_>>();
        let summary = lines
            .iter()
            .position(|line| *line == "  gate relay=orders_in branches=ALL operations=2")
            .verified("the summary ends with the gate of the one paused step");
        assert_eq!(
            &lines[summary + 1..summary + 6],
            [
                "memory plan:",
                "  junction enrich: planned 2MiB, the most it can hold",
                "    once, output to enriched: 2MiB",
                "    its one unit: planned 2MiB, on node-1",
                "  server node-1: planned 2MiB, room 1MiB limited by data, short by 1MiB",
            ]
        );
        let plans = lines.iter().filter(|line| **line == "memory plan:").count();
        assert_eq!(plans, 1, "the plan of the last step stands for every step");
    }
}

#[test]
fn text_leaves_out_a_memory_plan_that_names_no_graph_node() {
    let nothing_planned = MemoryAssessment {
        nodes: Vec::new(),
        ..planned_output(1_024)
    };
    let inspection = inspection(
        TransactionLifecycle::Open,
        0,
        None,
        with_memory(
            &three_operation_report(ImpactReportCompleteness::Complete),
            [Some(nothing_planned), None],
        ),
    );
    let text = InspectionRendering::new(&inspection).render(InspectionFormat::Text);
    assert!(!text.contains("memory plan:"), "{text}");
}

#[test]
fn json_shows_the_memory_of_each_step_with_every_sum() {
    let report = three_operation_report(ImpactReportCompleteness::Complete);
    let inspection = inspection(
        TransactionLifecycle::Open,
        0,
        None,
        with_memory(&report, [Some(planned_output(2_097_152)), None]),
    );
    let json = InspectionRendering::new(&inspection).render(InspectionFormat::Json);
    let document: serde_json::Value =
        serde_json::from_str(&json).assured("FORMAT JSON prints one JSON document");
    let steps = &document["report"]["execution_steps"];
    let on_server = &steps[0]["memory"]["servers"]["node-1"];
    assert_eq!(on_server["planned"]["bytes"], 2_097_152);
    assert_eq!(on_server["short_by"]["bytes"], 1_048_576);
    assert!(
        steps[1].get("memory").is_none(),
        "a step that was not assessed has no memory"
    );
    let read_back: TransactionImpactReport = serde_json::from_value(document["report"].clone())
        .assured("the JSON report is the typed report's own representation");
    assert_eq!(read_back, inspection.report);
}

#[test]
fn a_failed_transaction_and_an_incomplete_report_say_so() {
    let diagnostic = ImpactDiagnostic {
        kind: ImpactDiagnosticKind::Topology,
        operation: Some(operation(2)),
        message: "relay 'orders_in' is not yet resolved".to_string(),
    };
    let completeness = ImpactReportCompleteness::incomplete(vec![diagnostic])
        .assured("the fixture names what remains unresolved");
    let mut failed = inspection(
        TransactionLifecycle::Failed {
            failing_operation: operation(3),
            error: "resource creation refused".to_string(),
        },
        2,
        None,
        three_operation_report(completeness),
    );
    let steps = failed.report.execution_steps().to_vec();
    let mut applied = steps[0].actual().clone();
    applied.outcome = ExecutionStepOutcome::Applied;
    let mut refused = steps[1].actual().clone();
    refused.outcome = ExecutionStepOutcome::Failed {
        diagnostic: ImpactDiagnostic {
            kind: ImpactDiagnosticKind::Application,
            operation: Some(operation(3)),
            message: "resource creation refused".to_string(),
        },
    };
    let mut recorded = Vec::with_capacity(steps.len());
    for (mut step, actual) in steps.into_iter().zip([applied, refused]) {
        *step.actual_mut() = actual;
        recorded.push(step);
    }
    failed.report = TransactionImpactReport::new(
        failed.report.domain().clone(),
        failed.report.position(),
        failed.report.planning_basis(),
        failed.report.completeness().clone(),
        failed.report.operations().to_vec(),
        recorded,
    )
    .assured("recording outcomes keeps the report's numbering");

    let text = InspectionRendering::new(&failed).render(InspectionFormat::Text);

    for expected in [
        "state: FAILED",
        "failing operation: 3",
        "error: resource creation refused",
        "operations: 3 accepted, 2 applied, 0 pending",
        "report: INCOMPLETE",
        "- kind=TOPOLOGY operation=2 relay 'orders_in' is not yet resolved",
        "execution step 1-2: planned ENTITY_PAUSE, actual DYNAMIC, outcome APPLIED",
        "execution step 3: planned DYNAMIC, actual DYNAMIC, outcome FAILED",
        "  failure: kind=APPLICATION operation=3 resource creation refused",
    ] {
        assert!(
            text.lines().any(|line| line == expected),
            "{expected:?} missing from:\n{text}"
        );
    }
}

#[test]
fn json_renders_the_same_typed_inspection() {
    let inspection = inspection(
        TransactionLifecycle::Open,
        0,
        Some(operation(2)),
        three_operation_report(ImpactReportCompleteness::Complete),
    );

    let json = InspectionRendering::new(&inspection).render(InspectionFormat::Json);
    let document: serde_json::Value =
        serde_json::from_str(&json).assured("FORMAT JSON prints one JSON document");

    assert_eq!(document["transaction"]["transaction_id"], "0199c1a0-7c1e");
    assert_eq!(document["transaction"]["domain"], "payments");
    assert_eq!(document["transaction"]["state"], "OPEN");
    assert_eq!(document["transaction"]["accepted_operations"], 3);
    assert_eq!(document["transaction"]["applied_operations"], 0);
    assert_eq!(document["operation"], 2);
    assert_eq!(
        document["report"]["planning_basis"],
        "ab".repeat(32),
        "JSON spells the planning basis the way TEXT does"
    );
    let report: TransactionImpactReport = serde_json::from_value(document["report"].clone())
        .assured("the JSON report is the typed report's own representation");
    assert_eq!(report, inspection.report);
}

#[test]
fn json_names_a_failure_inline_and_an_unselected_operation_as_null() {
    let inspection = inspection(
        TransactionLifecycle::Failed {
            failing_operation: operation(3),
            error: "resource creation refused".to_string(),
        },
        2,
        None,
        three_operation_report(ImpactReportCompleteness::Complete),
    );

    let json = InspectionRendering::new(&inspection).render(InspectionFormat::Json);
    let document: serde_json::Value =
        serde_json::from_str(&json).assured("FORMAT JSON prints one JSON document");

    assert_eq!(document["transaction"]["state"], "FAILED");
    assert_eq!(document["transaction"]["failing_operation"], 3);
    assert_eq!(
        document["transaction"]["error"],
        "resource creation refused"
    );
    assert!(document["operation"].is_null());
}

fn relay_node(name: &str) -> NodeRef {
    node(ModelKind::Relay, name)
}

fn resource(name: &str) -> ResourceName {
    ResourceName::parse(name).assured("the fixture resource name is an accepted literal")
}

fn parametrizer(name: &str) -> ParametrizerName {
    ParametrizerName::parse(name).assured("the fixture parametrizer name is an accepted literal")
}

fn cluster_node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the fixture node name is an accepted literal")
}

fn unresolved(operation: Option<TransactionOperationNumber>) -> ImpactReportCompleteness {
    ImpactReportCompleteness::incomplete(vec![ImpactDiagnostic {
        kind: ImpactDiagnosticKind::Planning,
        operation,
        message: "the prefix is still being planned".to_string(),
    }])
    .assured("the fixture names what remains unresolved")
}

/// One operation for each operation kind the text names, each executed as its own step, with every
/// effect, coverage and actual outcome a step can carry.
fn every_kind_report() -> TransactionImpactReport {
    let dropped = relay_node("retired_events");
    let rebound = node(ModelKind::Inferencer, "score");
    let enrich = node(ModelKind::Junction, "enrich");
    let guest = node(ModelKind::WasmProcessor, "guest");
    let bundle = resource("bundle");
    let selected = BranchCoverage::selected(
        parametrizer("tenant"),
        [
            BranchKeyFingerprint::new([1; 32]),
            BranchKeyFingerprint::new([2; 32]),
        ],
    )
    .assured("the fixture selects two branch keys");
    let operations = vec![
        OperationImpactReport {
            number: operation(1),
            operation: TransactionOperation::DropConfiguration {
                domain: domain(),
                node: dropped.clone(),
            },
            execution_step: step_range(1, 1),
            completeness: unresolved(Some(operation(1))),
            reasons: vec![OperationImpactReason::Configuration {
                node: dropped.clone(),
                aspect: ModelChangeAspect::RelaySchema,
            }],
            contribution: ImpactEffects::default(),
        },
        OperationImpactReport {
            number: operation(2),
            operation: TransactionOperation::ResetWasmState {
                domain: domain(),
                processor: WasmProcessorName::parse("guest")
                    .assured("the fixture processor name is an accepted literal"),
            },
            execution_step: step_range(2, 2),
            completeness: ImpactReportCompleteness::Complete,
            reasons: vec![OperationImpactReason::WasmStateReset {
                node: guest.clone(),
            }],
            contribution: ImpactEffects::default(),
        },
        OperationImpactReport {
            number: operation(3),
            operation: TransactionOperation::CreateResource {
                domain: domain(),
                resource: bundle.clone(),
            },
            execution_step: step_range(3, 3),
            completeness: ImpactReportCompleteness::Complete,
            reasons: vec![OperationImpactReason::ResourceCatalog {
                resource: bundle.clone(),
            }],
            contribution: ImpactEffects::default(),
        },
        OperationImpactReport {
            number: operation(4),
            operation: TransactionOperation::RebindResource {
                domain: domain(),
                resource: bundle.clone(),
                requested: RequestedResourceVersion::Latest,
                version: 3,
            },
            execution_step: step_range(4, 4),
            completeness: ImpactReportCompleteness::Complete,
            reasons: vec![OperationImpactReason::ResourceRebinding {
                node: rebound.clone(),
                resource: bundle.clone(),
                from_version: 2,
                to_version: 3,
            }],
            contribution: ImpactEffects::default(),
        },
    ];
    let first_effects = ImpactEffects {
        changed_configuration: CanonicalImpactSet::new([ConfigurationImpact {
            transition: ConfigurationTransition::Dropped {
                node: dropped.clone(),
            },
            attribution: ImpactAttribution::single(operation(1)),
        }]),
        topology: AffectedTopology {
            before: ImpactTopology {
                nodes: CanonicalImpactSet::new([AttributedImpactNode {
                    coverage: ImpactNodeCoverage::configuration(dropped.clone()),
                    attribution: ImpactAttribution::single(operation(1)),
                }]),
                edges: CanonicalImpactSet::default(),
            },
            after: ImpactTopology::default(),
        },
        ownership_moves: CanonicalImpactSet::new([OwnershipMoveImpact {
            node: ImpactNodeCoverage::execution(
                enrich.clone(),
                BranchCoverage::AllOfParametrizer {
                    parametrizer: parametrizer("tenant"),
                },
            ),
            unit: nervix_models::Unit::SINGLE,
            source: cluster_node("node-1"),
            destination: cluster_node("node-2"),
            attribution: ImpactAttribution::single(operation(1)),
        }]),
        activations: CanonicalImpactSet::new([ActivationImpact {
            node: ImpactNodeCoverage::execution(dropped.clone(), BranchCoverage::Unparametrized),
            action: ActivationAction::Deactivate,
            attribution: ImpactAttribution::single(operation(1)),
        }]),
        rebuilds: CanonicalImpactSet::new([RebuildImpact {
            node: ImpactNodeCoverage::execution(enrich.clone(), selected),
            reason: RebuildReason::Ownership,
            attribution: ImpactAttribution::single(operation(1)),
        }]),
        state_resets: CanonicalImpactSet::new([StateResetImpact {
            node: ImpactNodeCoverage::all_executions(enrich.clone()),
            state: StatePurge::WindowAccumulator,
            attribution: ImpactAttribution::single(operation(1)),
        }]),
        force_flushes: CanonicalImpactSet::new([ForceFlushImpact {
            node: ImpactNodeCoverage::configuration(enrich),
            attribution: ImpactAttribution::single(operation(1)),
        }]),
        ..ImpactEffects::default()
    };
    let reset_effects = ImpactEffects {
        state_resets: CanonicalImpactSet::new([StateResetImpact {
            node: ImpactNodeCoverage::all_executions(guest),
            state: StatePurge::WasmGuestState,
            attribution: ImpactAttribution::single(operation(2)),
        }]),
        ..ImpactEffects::default()
    };
    let catalog_effects = ImpactEffects {
        resource_catalog: CanonicalImpactSet::new([ResourceCatalogImpact {
            resource: bundle.clone(),
            action: ResourceCatalogAction::Create,
            attribution: ImpactAttribution::single(operation(3)),
        }]),
        ..ImpactEffects::default()
    };
    let binding_effects = ImpactEffects {
        resource_bindings: CanonicalImpactSet::new([ResourceBindingImpact {
            node: rebound,
            resource: bundle,
            requested: RequestedResourceVersion::Latest,
            version: 3,
            attribution: ImpactAttribution::single(operation(4)),
        }]),
        ..ImpactEffects::default()
    };
    let domain_pause = PauseRequirement::Domain { domain: domain() };
    let applied = ActualExecutionStepImpact {
        outcome: ExecutionStepOutcome::Applied,
        quiescence: vec![ActualQuiescence {
            requirement: domain_pause.clone(),
            outcomes: vec![
                QuiescenceOutcome::Requested,
                QuiescenceOutcome::Confirmed,
                QuiescenceOutcome::Released,
            ],
        }],
        effects: ImpactEffects::default(),
    };
    let uncertain = ActualExecutionStepImpact {
        outcome: ExecutionStepOutcome::Applying,
        quiescence: vec![ActualQuiescence {
            requirement: domain_pause.clone(),
            outcomes: vec![QuiescenceOutcome::Uncertain {
                diagnostic: ImpactDiagnostic {
                    kind: ImpactDiagnosticKind::Recovery,
                    operation: None,
                    message: "leadership changed".to_string(),
                },
            }],
        }],
        effects: ImpactEffects::default(),
    };
    let planned = |pause: PauseRequirement, effects: ImpactEffects| PlannedExecutionStepImpact {
        completeness: ImpactReportCompleteness::Complete,
        pause,
        effects,
    };
    let steps = vec![
        ExecutionStepImpactReport::new(
            step_range(1, 1),
            PlannedExecutionStepImpact {
                completeness: unresolved(Some(operation(1))),
                pause: domain_pause.clone(),
                effects: first_effects,
            },
            applied,
        ),
        ExecutionStepImpactReport::new(
            step_range(2, 2),
            planned(domain_pause, reset_effects),
            uncertain,
        ),
        ExecutionStepImpactReport::new(
            step_range(3, 3),
            planned(PauseRequirement::NoPause, catalog_effects),
            ActualExecutionStepImpact::unattempted(),
        ),
        ExecutionStepImpactReport::new(
            step_range(4, 4),
            planned(PauseRequirement::NoPause, binding_effects),
            ActualExecutionStepImpact::unattempted(),
        ),
    ];
    TransactionImpactReport::new(
        domain(),
        TransactionPosition::new(4),
        ImpactPlanningBasis::new([0xcd; 32]),
        unresolved(None),
        operations,
        steps,
    )
    .assured("the fixture numbers its operations in order and covers each with one step")
}

#[test]
fn text_names_every_operation_reason_effect_and_outcome() {
    let inspection = inspection(
        TransactionLifecycle::Committing,
        1,
        None,
        every_kind_report(),
    );

    let text = InspectionRendering::new(&inspection).render(InspectionFormat::Text);

    for expected in [
        "state: COMMITTING",
        "operations: 4 accepted, 1 applied, 3 pending",
        "report: INCOMPLETE",
        "- kind=PLANNING the prefix is still being planned",
        "quiesce level: DOMAIN_PAUSE",
        "pause: DOMAIN domain=payments",
        "operation 1: DROP_CONFIGURATION kind=relay name=retired_events",
        "  incomplete: kind=PLANNING operation=1 the prefix is still being planned",
        "  reason: CONFIGURATION kind=relay name=retired_events aspect=RELAY_SCHEMA",
        "operation 2: RESET_WASM_STATE domain=payments processor=guest",
        "  reason: WASM_STATE_RESET kind=wasm_processor name=guest",
        "operation 3: CREATE_RESOURCE resource=bundle",
        "  reason: RESOURCE_CATALOG resource=bundle",
        "operation 4: REBIND_RESOURCE resource=bundle version=3 requested=LATEST",
        "  reason: RESOURCE_REBINDING kind=inferencer name=score resource=bundle from=2 to=3",
        "execution step 1: planned DOMAIN_PAUSE, actual DOMAIN_PAUSE, outcome APPLIED",
        "  pause: DOMAIN domain=payments",
        "  effect: configuration DROPPED kind=relay name=retired_events operations=1",
        "  effect: topology before nodes=1 edges=0 after nodes=0 edges=0",
        "  effect: ownership move kind=junction name=enrich branches=ALL_OF_PARAMETRIZER \
         parametrizer=tenant from=node-1 to=node-2 operations=1",
        "  effect: activation DEACTIVATE kind=relay name=retired_events branches=UNPARAMETRIZED \
         operations=1",
        "  effect: rebuild OWNERSHIP kind=junction name=enrich branches=SELECTED \
         parametrizer=tenant keys=2 operations=1",
        "  effect: state reset WINDOW_ACCUMULATOR kind=junction name=enrich branches=ALL \
         operations=1",
        "  effect: force flush kind=junction name=enrich operations=1",
        "  quiescence: DOMAIN domain=payments REQUESTED, CONFIRMED, RELEASED",
        "execution step 2: planned DOMAIN_PAUSE, actual DOMAIN_PAUSE, outcome APPLYING",
        "  effect: state reset WASM_GUEST_STATE kind=wasm_processor name=guest branches=ALL \
         operations=2",
        "  quiescence: DOMAIN domain=payments UNCERTAIN (leadership changed)",
        "execution step 3: planned DYNAMIC, actual DYNAMIC, outcome UNATTEMPTED",
        "  effect: resource CREATE resource=bundle operations=3",
        "execution step 4: planned DYNAMIC, actual DYNAMIC, outcome UNATTEMPTED",
        "  effect: resource binding kind=inferencer name=score resource=bundle version=3 \
         requested=LATEST operations=4",
    ] {
        assert!(
            text.lines().any(|line| line == expected),
            "{expected:?} missing from:\n{text}"
        );
    }
    let step_one = text
        .lines()
        .position(|line| line.starts_with("execution step 1:"))
        .verified("the first step is rendered");
    assert_eq!(
        text.lines().nth(step_one + 2),
        Some("  incomplete: kind=PLANNING operation=1 the prefix is still being planned"),
        "an incomplete step says what it could not resolve"
    );
}

#[test]
fn json_keeps_every_kind_of_the_same_report() {
    let inspection = inspection(
        TransactionLifecycle::Committing,
        1,
        Some(operation(4)),
        every_kind_report(),
    );

    let json = InspectionRendering::new(&inspection).render(InspectionFormat::Json);
    let document: serde_json::Value =
        serde_json::from_str(&json).assured("FORMAT JSON prints one JSON document");
    let report: TransactionImpactReport = serde_json::from_value(document["report"].clone())
        .assured("the JSON report is the typed report's own representation");

    assert_eq!(report, inspection.report);
    assert_eq!(document["transaction"]["state"], "COMMITTING");
    assert_eq!(document["operation"], 4);
    let rebuild_keys = &document["report"]["execution_steps"][0]["planned"]["effects"]["rebuilds"]
        [0]["node"]["branches"]["keys"];
    assert_eq!(
        rebuild_keys[0],
        "01".repeat(32),
        "branch-key fingerprints are hexadecimal like the planning basis"
    );
}
