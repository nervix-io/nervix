//! Transaction-planner tests.
//!
//! Test harness outside the product layer order.

use std::collections::{BTreeMap, BTreeSet};

use nervix_models::{
    AckMode, AlterJunction, AlterProcessorOperation, AlterRelay, AlterRelayOperation, AlterSchema,
    AlterSchemaOperation, BranchCoverage, ClusterNodeName, CommandExecutionReference,
    CreateResource, CreateStatement, CreateVhost, DomainConfig, DomainPace, DomainStartPoint,
    DropModel, FieldName, ImpactEdgeKind, ImpactPlanningBasis, Model, ModelKind,
    NodeParametrization, ParseAsType, RelayName, ResetWasmState, ResourceId, ResourceName,
    ResourceUpload, ResourceUploadIdentity, ResourceUploadKey, ResourceUploadState,
    RouteParametrization, SchemaField, StateBranchField, StateBranchSelection, Statement, UserName,
    VhostTlsResource,
};
use nonzero_ext::nonzero;

use super::*;
use crate::registry::test_fixtures::{
    branch_schema_with_types, client_model, codec, ingestor, junction, named, parametrizer, relay,
    relay_parametrized_by, schema, wasm_processor_parametrized_by, wire_schema,
};

fn domain_state(status: DomainStatus) -> ControlDomainState {
    ControlDomainState {
        id: named("default"),
        config: DomainConfig {
            pace: DomainPace::Unpaced,
        },
        labels: nervix_models::EntityLabels::default(),
        status,
        start_version: 0,
        last_start: DomainStartPoint::Resume,
        clock: None,
        stop: None,
    }
}

pub(super) fn snapshot(
    status: DomainStatus,
    models: impl IntoIterator<Item = Model>,
) -> TransactionPlanningSnapshot {
    TransactionPlanningSnapshot {
        parameters: nervix_models::ClusterParameterValues::default(),
        domain: domain_state(status),
        models: models.into_iter().collect(),
        resources: BTreeMap::new(),
        resource_uploads: ResourceUploads::default(),
        schedule: None,
        basis: ImpactPlanningBasis::new([7; 32]),
        operation_references: Vec::new(),
        hostname_owners: nervix_models::HostnameOwners::default(),
    }
}

pub(super) fn scheduled_snapshot(
    status: DomainStatus,
    models: impl IntoIterator<Item = Model>,
) -> TransactionPlanningSnapshot {
    let domain = named("default");
    let models = models.into_iter().collect::<ModelIndex>();
    let graph = crate::registry::domain_state::DomainState::build(&domain, &models)
        .assured("the transaction test graph is valid")
        .graph;
    let node = ClusterNodeName::parse("node-a")
        .assured("the scheduler fixture node is an identifier-shaped literal");
    let schedule = graph
        .schedule_for_domain(
            &domain,
            std::slice::from_ref(&node),
            0,
            None,
            &crate::registry::uniform_records(std::slice::from_ref(&node)),
        )
        .assured("the fixture topology resolves");
    TransactionPlanningSnapshot {
        parameters: nervix_models::ClusterParameterValues::default(),
        domain: domain_state(status),
        models,
        resources: BTreeMap::new(),
        resource_uploads: ResourceUploads::default(),
        schedule: Some(schedule),
        basis: ImpactPlanningBasis::new([7; 32]),
        operation_references: Vec::new(),
        hostname_owners: nervix_models::HostnameOwners::default(),
    }
}

pub(super) fn unparametrized_junction(name: &str, input: &str, output: &str) -> Model {
    let mut model = junction(name, &[input], output);
    let Model::Junction(junction) = &mut model else {
        unreachable!("the junction fixture constructs a junction model");
    };
    junction.parametrized_by = NodeParametrization::unparametrized();
    for route in &mut junction.output_routes.routes {
        route.parametrization = Some(RouteParametrization::Unparametrized);
    }
    model
}

pub(super) fn node_ref(kind: ModelKind, name: &str) -> NodeRef {
    NodeRef::new(kind, named::<nervix_models::ModelName>(name))
}

pub(super) fn preserve_schedule(
    _graph: Option<ActiveGraph>,
    current: Option<&ScheduledDomain>,
    _attribution: &ImpactAttribution,
) -> Result<TransactionScheduleDecision, error_stack::Report<crate::registry::RegistryError>> {
    Ok(TransactionScheduleDecision {
        schedule: current.cloned(),
        ownership_moves: CanonicalImpactSet::default(),
        depends_on: ChangeDependencies::default(),
    })
}

fn set_partitions(count: std::num::NonZeroU16) -> Statement {
    Statement::AlterParametrizer(nervix_models::AlterParametrizer {
        parametrizer: named("by_tenant"),
        operations: vec![nervix_models::AlterParametrizerOperation::SetPartitions {
            partitions: nervix_models::ParametrizerPartitions::Direct(count),
        }],
    })
}

fn schedule_moving_by_tenant_from_four_to_eight() -> ScheduledDomain {
    ScheduledDomain::new(named("default"), Vec::new(), Vec::new()).with_partition_epochs(
        std::collections::BTreeMap::from([(
            named("by_tenant"),
            nervix_models::ParametrizerPartitionEpoch::changed(
                None,
                nervix_models::ResolvedParametrizerPartitions::Direct(nonzero!(4u16)),
                nervix_models::ResolvedParametrizerPartitions::Direct(nonzero!(8u16)),
            ),
        )]),
    )
}

#[test]
fn a_partition_count_change_is_planned_while_no_previous_count_is_moving() {
    let operation = TransactionOperationNumber::from_index(0).assured("the first index fits");
    let domain = named("default");
    ensure_parametrizer_partitions_change_is_settled(
        &domain,
        None,
        &set_partitions(nonzero!(2u16)),
        operation,
    )
    .expect("a domain without a schedule accepts a partition count change");
    let settled = ScheduledDomain::new(named("default"), Vec::new(), Vec::new());
    ensure_parametrizer_partitions_change_is_settled(
        &domain,
        Some(&settled.schedule),
        &set_partitions(nonzero!(2u16)),
        operation,
    )
    .expect("a parametrizer in its first epoch accepts a partition count change");
    let retired_schedule = schedule_moving_by_tenant_from_four_to_eight();
    let mut retired = retired_schedule.schedule.clone();
    for epoch in retired.partition_epochs.values_mut() {
        *epoch = epoch.retired();
    }
    ensure_parametrizer_partitions_change_is_settled(
        &domain,
        Some(&retired),
        &set_partitions(nonzero!(16u16)),
        operation,
    )
    .expect("a retired transition accepts the next partition count change");
}

#[test]
fn a_partition_count_change_is_refused_while_the_previous_count_still_moves_keys() {
    let operation = TransactionOperationNumber::from_index(0).assured("the first index fits");
    let domain = named("default");
    let moving = schedule_moving_by_tenant_from_four_to_eight().schedule;
    let error = ensure_parametrizer_partitions_change_is_settled(
        &domain,
        Some(&moving),
        &set_partitions(nonzero!(16u16)),
        operation,
    )
    .expect_err("a moving parametrizer keeps its count until its transition retires");
    let TransactionPlanningError::ParametrizerPartitionsStillMoving {
        parametrizer,
        domain: refused_domain,
        previous,
        current,
        ..
    } = error.current_context()
    else {
        panic!("the refusal names the moving transition: {error:?}");
    };
    assert_eq!(parametrizer.as_str(), "by_tenant");
    assert_eq!(refused_domain.as_str(), "default");
    assert_eq!((*previous, *current), (4, 8));
    assert!(
        format!("{error:#}").contains(
            "parametrizer 'by_tenant' in domain 'default' is still moving keys placed under its \
             previous partition count 4 to its current count 8"
        ),
        "{error:#}"
    );
    ensure_parametrizer_partitions_change_is_settled(
        &domain,
        Some(&moving),
        &set_partitions(nonzero!(8u16)),
        operation,
    )
    .expect("setting the count already in force changes nothing and is accepted");
}

fn wasm_reset_fixture() -> (
    TransactionPlanningSnapshot,
    Statement,
    CommandExecutionReference,
) {
    let mut captured = scheduled_snapshot(
        DomainStatus::Running,
        [
            schema("event_schema"),
            branch_schema_with_types("tenant_schema", &[("tenant", ParseAsType::String)]),
            parametrizer("by_tenant", "tenant_schema"),
            relay_parametrized_by("raw_events", "event_schema", "by_tenant"),
            relay_parametrized_by("filtered_events", "event_schema", "by_tenant"),
            wasm_processor_parametrized_by(
                "filter_events",
                "raw_events",
                "filtered_events",
                "by_tenant",
            ),
        ],
    );
    let request = CommandExecutionReference::parse("reset-filter-alpha")
        .assured("the fixed reference satisfies the command identity grammar");
    captured.operation_references.push(request.clone());
    let statement = Statement::ResetWasmState(ResetWasmState {
        processor: named("filter_events"),
        scope: StateBranchSelection::Branch(vec![StateBranchField {
            name: named("tenant"),
            value: nervix_models::Literal::String("alpha".to_string()),
        }]),
    });
    (captured, statement, request)
}

#[test]
fn reset_is_an_ordered_effect_and_replanning_the_same_identity_keeps_its_generation() {
    let (mut captured, statement, request) = wasm_reset_fixture();
    let plan = Registry::plan_transaction(
        captured.clone(),
        std::slice::from_ref(&statement),
        0,
        false,
        preserve_schedule,
    )
    .assured("the captured schedule has the selected WASM processor");
    assert_eq!(
        plan.operations()[0].operation,
        TransactionOperation::ResetWasmState {
            domain: captured.domain.id.clone(),
            processor: named("filter_events"),
        },
        "a reset acts on the domain its transaction is bound to"
    );
    let step = plan
        .first_step()
        .verified("one reset forms one ordered execution step");
    assert_eq!(
        step.impact.planned().effects.state_resets.as_slice().len(),
        1
    );
    assert!(matches!(
        &step.impact.planned().effects.state_resets.as_slice()[0]
            .node
            .branches,
        Some(BranchCoverage::Selected { .. })
    ));
    let PlannedTransactionStepKind::ResetWasmState { units, .. } = &step.kind else {
        panic!("the reset must stay an effect even when no Model changes");
    };
    let Statement::ResetWasmState(reset) = &statement else {
        panic!("the fixture is a WASM state reset");
    };
    let published = plan_fixture_reset(&captured, reset, &request);
    assert_ne!(
        Some(&published),
        captured.schedule.as_ref(),
        "a reset begins another generation of the state it clears"
    );
    captured.schedule = Some(published.clone());
    assert_eq!(
        plan_fixture_reset(&captured, reset, &request),
        published,
        "the same request never begins another generation"
    );
    let repeated = Registry::plan_transaction(
        captured,
        std::slice::from_ref(&statement),
        0,
        false,
        preserve_schedule,
    )
    .assured("the same request can be planned again after publication");
    let repeated_step = repeated
        .first_step()
        .verified("one repeated reset forms one execution step");
    let PlannedTransactionStepKind::ResetWasmState {
        units: repeated_units,
        ..
    } = &repeated_step.kind
    else {
        panic!("a repeated reset retains its typed step");
    };
    assert_eq!(repeated_units, units);
}

/// The domain of `captured` as a step that resets its processor under `request` leaves it.
fn plan_fixture_reset(
    captured: &TransactionPlanningSnapshot,
    reset: &ResetWasmState,
    request: &CommandExecutionReference,
) -> ScheduledDomain {
    let operation = TransactionOperationNumber::from_index(0).assured("the first index fits");
    Registry::plan_wasm_state_reset(
        reset,
        &captured.domain.id,
        captured.domain.status.clone(),
        &captured.models,
        captured.schedule.as_ref(),
        request,
        &ImpactAttribution::single(operation),
    )
    .assured("the captured schedule has the selected WASM processor")
    .schedule
}

#[test]
fn reset_planning_requires_a_running_scheduled_processor() {
    let (captured, statement, _) = wasm_reset_fixture();
    let mut stopped = captured.clone();
    stopped.domain.status = DomainStatus::Stopped;
    let error = Registry::plan_transaction(
        stopped,
        std::slice::from_ref(&statement),
        0,
        false,
        preserve_schedule,
    )
    .expect_err("a stopped domain cannot apply a state reset");
    assert!(matches!(
        error.current_context(),
        TransactionPlanningError::ResetProcessorNotRunning { .. }
    ));

    let mut unscheduled = captured.clone();
    unscheduled.schedule = None;
    let error = Registry::plan_transaction(
        unscheduled,
        std::slice::from_ref(&statement),
        0,
        false,
        preserve_schedule,
    )
    .expect_err("a processor without an active schedule cannot be reset");
    assert!(matches!(
        error.current_context(),
        TransactionPlanningError::ResetProcessorNotRunning { .. }
    ));

    let mut missing_execution = captured.clone();
    missing_execution
        .schedule
        .as_mut()
        .assured("the fixture has a captured schedule")
        .take_node(&node_ref(ModelKind::WasmProcessor, "filter_events"))
        .assured("the fixture schedules the named WASM processor");
    let error = Registry::plan_transaction(
        missing_execution,
        std::slice::from_ref(&statement),
        0,
        false,
        preserve_schedule,
    )
    .expect_err("a stale schedule without the processor cannot reset it");
    assert!(matches!(
        error.current_context(),
        TransactionPlanningError::ResetProcessorNotRunning { .. }
    ));

    let Statement::ResetWasmState(mut absent) = statement else {
        panic!("the fixture is a WASM state reset");
    };
    absent.processor = named("absent_processor");
    let error = Registry::plan_transaction(
        captured,
        &[Statement::ResetWasmState(absent)],
        0,
        false,
        preserve_schedule,
    )
    .expect_err("the named processor must exist in the captured models");
    assert!(matches!(
        error.current_context(),
        TransactionPlanningError::ResetProcessorNotFound { .. }
    ));
}

#[test]
fn reset_planning_rejects_a_second_identity_while_the_first_is_publishing() {
    let (mut captured, statement, first_request) = wasm_reset_fixture();
    let Statement::ResetWasmState(reset) = &statement else {
        panic!("the fixture is a WASM state reset");
    };
    let entity = node_ref(ModelKind::WasmProcessor, "filter_events");
    let schedule = captured
        .schedule
        .as_mut()
        .assured("the fixture has a scheduled WASM processor");
    let parametrization = schedule
        .schedule
        .nodes
        .get(&entity)
        .assured("the fixture schedules the named WASM processor")
        .resolved_parametrization
        .clone()
        .assured("the fixture resolves the WASM processor branch");
    let selected = reset
        .scope
        .resolve(&parametrization)
        .assured("the fixture selects the declared branch field");
    let processor = schedule
        .placement
        .of_mut(&entity)
        .assured("the fixture places the named WASM processor");
    assert!(processor.begin_wasm_state_reset(
        first_request,
        selected.reset_scope(),
        nervix_models::WasmStateResetReason::Transaction,
        Some(&parametrization),
    ));
    captured.operation_references[0] = CommandExecutionReference::parse("reset-filter-again")
        .assured("the second fixed reference satisfies the command identity grammar");

    let error = Registry::plan_transaction(captured, &[statement], 0, false, preserve_schedule)
        .expect_err("a second command cannot supersede an in-progress state reset");
    assert!(matches!(
        error.current_context(),
        TransactionPlanningError::ResetInProgress { .. }
    ));
}

fn add_note() -> Statement {
    Statement::AlterSchema(AlterSchema {
        schema: named("events"),
        operations: vec![AlterSchemaOperation::AddField {
            field: SchemaField {
                name: FieldName::parse("note")
                    .assured("the fixture field is an identifier-shaped literal"),
                ty: ParseAsType::String,
                optional: true,
                sensitive: false,
            },
        }],
    })
}

fn drop_note() -> Statement {
    Statement::AlterSchema(AlterSchema {
        schema: named("events"),
        operations: vec![AlterSchemaOperation::DropField {
            field: named("note"),
        }],
    })
}

fn create_relay(name: &str) -> Statement {
    Statement::Create(CreateStatement::new(
        Box::new(relay(name, "event_schema").into()),
        false,
    ))
}

fn create_resource(name: &str) -> Statement {
    Statement::CreateResource(CreateStatement::new(
        CreateResource {
            labels: nervix_models::EntityLabels::default(),
            identifier: ResourceName::parse(name)
                .assured("the resource fixture is an identifier-shaped literal"),
        },
        false,
    ))
}

/// A resource leaves the schedule as it is. A reset and every run of Model statements work on it.
#[test]
fn a_transaction_schedules_in_as_many_steps_as_the_planner_makes() {
    let (mut captured, reset, request) = wasm_reset_fixture();
    captured.operation_references = vec![request; 4];
    let only_resources = vec![create_resource("notes"), create_resource("terms")];
    let one_run = vec![
        create_resource("notes"),
        create_relay("audit"),
        create_relay("archive"),
        create_resource("terms"),
    ];
    let two_runs = vec![
        create_relay("audit"),
        create_resource("notes"),
        create_relay("archive"),
    ];
    let run_and_reset = vec![create_relay("audit"), reset];
    for (statements, several) in [
        (only_resources, false),
        (one_run, false),
        (two_runs, true),
        (run_and_reset, true),
    ] {
        let plan =
            Registry::plan_transaction(captured.clone(), &statements, 0, false, preserve_schedule)
                .assured("each statement is valid after the ones before it");
        let on_the_schedule = plan.steps().iter().filter(|step| match &step.kind {
            PlannedTransactionStepKind::Models { .. }
            | PlannedTransactionStepKind::ResetWasmState { .. } => true,
            PlannedTransactionStepKind::CreateResource { .. }
            | PlannedTransactionStepKind::EditResourceLabels { .. } => false,
        });
        assert_eq!(on_the_schedule.count() > 1, several, "{statements:?}");
        assert_eq!(
            Registry::schedules_in_several_steps(&statements),
            several,
            "{statements:?}"
        );
    }
}

/// The plan of a transaction that adds a relay in each of its two model runs, where each run leaves
/// everything on the server named for it.
fn plan_leaving_runs_on(servers: [&str; 2]) -> PlannedTransaction {
    let domain = named("default");
    let mut servers = servers.into_iter();
    Registry::plan_transaction(
        snapshot(DomainStatus::Running, [schema("event_schema")]),
        &[
            create_relay("events"),
            create_resource("notes"),
            create_relay("audit"),
        ],
        0,
        false,
        |graph, current, attribution| {
            let server = servers
                .next()
                .assured("the transaction has two model runs, and a server is named for each");
            let server = ClusterNodeName::parse(server)
                .assured("the server fixture is an identifier-shaped literal");
            let schedule = graph
                .assured("a run that creates a relay leaves a graph")
                .schedule_for_domain(
                    &domain,
                    std::slice::from_ref(&server),
                    0,
                    None,
                    &crate::registry::uniform_records(std::slice::from_ref(&server)),
                )
                .assured("the fixture topology resolves");
            let mut moves = Vec::new();
            if let Some(current) = current {
                for (unit, placed) in current.placement.units() {
                    let source = placed
                        .execution_node()
                        .assured("the earlier run placed every relay on one server");
                    if source != &server {
                        moves.push(OwnershipMoveImpact {
                            node: nervix_models::ImpactNodeCoverage::all_executions(unit.node),
                            unit: unit.unit,
                            source: source.clone(),
                            destination: server.clone(),
                            attribution: attribution.clone(),
                        });
                    }
                }
            }
            Ok(TransactionScheduleDecision {
                schedule: Some(schedule),
                ownership_moves: CanonicalImpactSet::new(moves),
                depends_on: ChangeDependencies::default(),
            })
        },
    )
    .assured("both relays read the schema the domain has")
}

/// No report names the server of what a step adds. It names where a later step moves it from.
#[test]
fn two_plans_report_the_same_until_a_later_step_moves_what_an_earlier_one_placed() {
    let on_first = plan_leaving_runs_on(["node-a", "node-a"]);
    let on_second = plan_leaving_runs_on(["node-b", "node-b"]);
    let schedule_of = |plan: &PlannedTransaction| {
        let step = plan.first_step().verified("the plan starts with a run");
        let PlannedTransactionStepKind::Models { plan } = &step.kind else {
            unreachable!("a run that creates a relay is a model step");
        };
        plan.schedule.clone()
    };
    assert_ne!(schedule_of(&on_first), schedule_of(&on_second));
    assert!(on_first.reports_the_same_as(&on_second));

    let moved = plan_leaving_runs_on(["node-b", "node-a"]);
    assert_eq!(schedule_of(&moved), schedule_of(&on_second));
    assert!(!moved.reports_the_same_as(&on_first));
    assert!(!on_first.reports_the_same_as(&moved));
}

#[test]
fn an_incomplete_model_run_cannot_be_repaired_after_a_resource_boundary() {
    let statements = vec![
        Statement::Create(CreateStatement::new(
            Box::new(relay("events", "missing_schema").into()),
            false,
        )),
        create_resource("weights"),
        Statement::Create(CreateStatement::new(
            Box::new(schema("missing_schema").into()),
            false,
        )),
    ];

    let error = Registry::plan_transaction(
        snapshot(DomainStatus::Running, []),
        &statements,
        0,
        true,
        preserve_schedule,
    )
    .expect_err("a later run cannot repair the invalid earlier run");
    assert!(matches!(
        error.current_context(),
        TransactionPlanningError::ModelPreflight { operation, .. }
            if operation.get() == 1
    ));
}

#[test]
fn a_queued_vhost_that_claims_a_hostname_another_domain_serves_is_refused() {
    let mut captured = snapshot(DomainStatus::Running, []);
    captured.hostname_owners.record(
        &named("orders"),
        [&CreateVhost {
            labels: nervix_models::EntityLabels::default(),
            name: named("web"),
            hostnames: vec!["shop.example.com".to_string()],
            tls: None,
        }],
    );
    let claim: Model = Model::Vhost(CreateVhost {
        labels: nervix_models::EntityLabels::default(),
        name: named("edge"),
        hostnames: vec!["shop.example.com".to_string()],
        tls: None,
    });
    let statements = vec![Statement::Create(CreateStatement::new(
        Box::new(claim.into()),
        false,
    ))];

    let error = Registry::plan_transaction(captured, &statements, 0, true, preserve_schedule)
        .expect_err("a queued vhost cannot claim a hostname another domain serves");

    assert!(matches!(
        error.current_context(),
        TransactionPlanningError::ModelPreflight { .. }
    ));
    assert!(matches!(
        error.downcast_ref::<crate::registry::RegistryError>(),
        Some(crate::registry::RegistryError::HostnameServedByAnotherDomain { owner_domain, .. })
            if owner_domain.as_str() == "orders"
    ));
}

#[test]
fn drop_and_recreate_classifies_the_model_run_from_base_to_final() {
    let mut replacement = schema("events");
    let Model::Schema(replacement_schema) = &mut replacement else {
        unreachable!("the schema fixture constructs a schema model");
    };
    replacement_schema.fields.push(SchemaField {
        name: named("note"),
        ty: ParseAsType::String,
        optional: true,
        sensitive: false,
    });
    let statements = vec![
        Statement::Drop(DropModel {
            kind: ModelKind::Schema,
            name: named("events"),
        }),
        Statement::Create(CreateStatement::new(Box::new(replacement.into()), false)),
    ];

    let plan = Registry::plan_transaction(
        snapshot(DomainStatus::Running, [schema("events")]),
        &statements,
        0,
        false,
        preserve_schedule,
    )
    .assured("the final replacement schema is valid");
    let report = plan
        .report()
        .assured("the complete plan has a valid report");
    assert_eq!(report.execution_steps().len(), 1);
    assert_eq!(report.summary().level(), QuiesceLevel::DomainPause);
    let changes = report.execution_steps()[0]
        .planned()
        .effects
        .changed_configuration
        .as_slice();
    assert_eq!(changes.len(), 1);
    assert!(matches!(
        changes[0].transition,
        ConfigurationTransition::Changed { .. }
    ));
    assert!(matches!(
        report.operations()[0]
            .contribution
            .changed_configuration
            .as_slice()[0]
            .transition,
        ConfigurationTransition::Dropped { .. }
    ));
    assert!(matches!(
        report.operations()[1]
            .contribution
            .changed_configuration
            .as_slice()[0]
            .transition,
        ConfigurationTransition::Created { .. }
    ));
}

#[test]
fn cancelling_alters_make_the_atomic_run_a_noop() {
    let plan = Registry::plan_transaction(
        snapshot(DomainStatus::Running, [schema("events")]),
        &[add_note(), drop_note()],
        0,
        false,
        preserve_schedule,
    )
    .assured("the two valid alterations cancel");

    let step = plan
        .first_step()
        .verified("the two alterations form one model run");
    assert_eq!(step.impact.planned().pause.level(), QuiesceLevel::Dynamic);
    assert!(
        step.impact
            .planned()
            .effects
            .changed_configuration
            .is_empty()
    );
    let PlannedTransactionStepKind::Models { plan } = &step.kind else {
        unreachable!("the alterations produce a complete model plan");
    };
    let Some(planned) = &plan.planned else {
        unreachable!("the alterations produce a complete model plan");
    };
    assert!(planned.is_noop());
}

#[test]
fn ownership_moves_raise_a_running_step_to_entity_pause() {
    let moved = relay("events", "event_schema").node_ref();
    let source = nervix_models::ClusterNodeName::parse("node-a")
        .assured("the source node fixture is an identifier-shaped literal");
    let destination = nervix_models::ClusterNodeName::parse("node-b")
        .assured("the destination node fixture is an identifier-shaped literal");
    let statement = Statement::Create(CreateStatement::new(
        Box::new(relay("events", "event_schema").into()),
        false,
    ));
    let plan = Registry::plan_transaction(
        snapshot(DomainStatus::Running, [schema("event_schema")]),
        &[statement],
        0,
        false,
        move |_graph, current, attribution| {
            Ok(TransactionScheduleDecision {
                schedule: current.cloned(),
                ownership_moves: CanonicalImpactSet::new([OwnershipMoveImpact {
                    node: nervix_models::ImpactNodeCoverage::all_executions(moved.clone()),
                    unit: nervix_models::Unit::SINGLE,
                    source: source.clone(),
                    destination: destination.clone(),
                    attribution: attribution.clone(),
                }]),
                depends_on: ChangeDependencies::default(),
            })
        },
    )
    .assured("the model creation and captured schedule decision are valid");

    let report = plan
        .report()
        .assured("the complete plan has a valid report");
    assert_eq!(report.summary().level(), QuiesceLevel::EntityPause);
    assert_eq!(
        report.execution_steps()[0]
            .planned()
            .effects
            .ownership_moves
            .len(),
        1
    );
}

#[test]
fn stopped_schedule_move_keeps_the_execution_gate_without_reporting_a_pause() {
    let domain = named("default");
    let moved = node_ref(ModelKind::Relay, "events");
    let expected_moved = moved.clone();
    let source = ClusterNodeName::parse("node-a")
        .assured("the source node fixture is an identifier-shaped literal");
    let destination = ClusterNodeName::parse("node-b")
        .assured("the destination node fixture is an identifier-shaped literal");
    let depends_on = ChangeDependencies {
        units: BTreeSet::from([NodeUnitRef::new(
            node_ref(ModelKind::Junction, "judged"),
            nervix_models::Unit::SINGLE,
        )]),
        runs: BTreeSet::from([source.clone(), destination.clone()]),
    };
    let decided = depends_on.clone();
    let statement = Statement::AlterRelay(AlterRelay {
        relay: named("events"),
        operations: vec![AlterRelayOperation::SetCapacity {
            capacity: nonzero!(32usize),
        }],
    });
    let plan = Registry::plan_transaction(
        scheduled_snapshot(
            DomainStatus::Stopped,
            [schema("event_schema"), relay("events", "event_schema")],
        ),
        &[statement],
        0,
        false,
        move |graph, _current, attribution| {
            Ok(TransactionScheduleDecision {
                schedule: graph.map(|graph| {
                    graph
                        .schedule_for_domain(
                            &domain,
                            std::slice::from_ref(&destination),
                            0,
                            None,
                            &crate::registry::uniform_records(std::slice::from_ref(&destination)),
                        )
                        .assured("the fixture topology resolves")
                }),
                ownership_moves: CanonicalImpactSet::new([OwnershipMoveImpact {
                    node: ImpactNodeCoverage::all_executions(moved.clone()),
                    unit: nervix_models::Unit::SINGLE,
                    source: source.clone(),
                    destination: destination.clone(),
                    attribution: attribution.clone(),
                }]),
                depends_on: decided.clone(),
            })
        },
    )
    .assured("the stopped relay change has a captured ownership transition");
    let step = plan
        .first_step()
        .verified("the relay alteration produces one execution step");
    assert_eq!(step.impact.planned().pause, PauseRequirement::NoPause);
    let PlannedTransactionStepKind::Models { plan: model_plan } = &step.kind else {
        unreachable!("the relay alteration produces a model step");
    };
    assert_eq!(
        model_plan.ownership_gate.affected_entities(),
        std::slice::from_ref(&expected_moved)
    );
    assert_eq!(model_plan.ownership_gate.relays(), &[named("events")]);

    let ownership_transition_ids =
        BTreeMap::from([(step.impact.operations().first(), "transition-1".to_string())]);
    let commit = plan.commit_plan("tx".to_string(), &ownership_transition_ids);
    let TransactionCommitStepKind::Models {
        writes,
        depends_on: frozen,
        ..
    } = &commit.steps[0].kind
    else {
        unreachable!("the relay alteration commits one model step");
    };
    assert_eq!(
        frozen, &depends_on,
        "the admitted step freezes what its decision depends on besides its writes"
    );
    let moved = nervix_models::NodeUnitRef::new(expected_moved, nervix_models::Unit::SINGLE);
    let Some(nervix_models::UnitWrite::Place(placed)) = writes.units.get(&moved) else {
        unreachable!("the scheduled relay alteration places the unit it moves");
    };
    let transition = placed
        .ownership_transition
        .as_ref()
        .verified("the admitted writes freeze the ownership transition");
    assert_eq!(transition.source.as_str(), "node-a");
    assert_eq!(transition.destination.as_str(), "node-b");
    assert_eq!(transition.state_recovery.as_ref(), "complete");
    assert_eq!(transition.id, "transition-1");
}

fn label_map(entries: serde_json::Value) -> nervix_models::EntityLabels {
    serde_json::from_value(entries).assured("the fixture label map has valid keys and values")
}

/// One `SET LABELS` edit that sets every label `entries` names on the Model.
fn set_model_labels(kind: ModelKind, name: &str, entries: serde_json::Value) -> Statement {
    let edits = label_map(entries)
        .iter()
        .map(|(key, value)| nervix_models::LabelEdit {
            key: key.clone(),
            change: nervix_models::LabelChange::Set(value.to_owned()),
        })
        .collect::<Vec<_>>();
    Statement::MutateEntityLabels(nervix_models::MutateEntityLabels {
        entity: nervix_models::EntityLabelTarget::Model(node_ref(kind, name)),
        mutation: nervix_models::EntityLabelMutation::try_from(edits)
            .assured("a label map names each key once"),
    })
}

/// Placement would move every unit to another node, as it does once the current owner is no
/// longer schedulable. A run that changes only labels never asks it and keeps the current
/// placement, carrying the edited definitions.
#[test]
fn a_run_that_changes_only_labels_keeps_every_unit_where_the_current_schedule_placed_it() {
    let snapshot = scheduled_snapshot(
        DomainStatus::Stopped,
        [schema("event_schema"), relay("events", "event_schema")],
    );
    let current = snapshot
        .schedule
        .clone()
        .assured("the scheduled fixture carries its schedule");
    let schema_node = node_ref(ModelKind::Schema, "event_schema");
    let relay_node = node_ref(ModelKind::Relay, "events");
    let statements = [
        set_model_labels(
            ModelKind::Schema,
            "event_schema",
            serde_json::json!({ "owner": "Platform" }),
        ),
        set_model_labels(
            ModelKind::Relay,
            "events",
            serde_json::json!({ "owner": "Platform", "unit": "kept" }),
        ),
    ];
    let plan = Registry::plan_transaction(
        snapshot,
        &statements,
        0,
        false,
        |_graph, _current, _attribution| -> Result<TransactionScheduleDecision, _> {
            panic!("a run that changes only labels asks placement for no schedule")
        },
    )
    .assured("the label edits are valid");

    let step = plan
        .first_step()
        .verified("the label edits produce one execution step");
    assert!(step.impact.planned().effects.ownership_moves.is_empty());
    assert_eq!(step.impact.planned().pause, PauseRequirement::NoPause);
    let PlannedTransactionStepKind::Models { plan: model_plan } = &step.kind else {
        unreachable!("label edits on domain Models produce a model step");
    };
    let mut expected = current;
    expected
        .schedule
        .nodes
        .get_mut(&schema_node)
        .assured("the fixture schedules its schema")
        .config
        .labels_mut()
        .clone_from(&label_map(serde_json::json!({ "owner": "Platform" })));
    expected
        .schedule
        .nodes
        .get_mut(&relay_node)
        .assured("the fixture schedules its relay")
        .config
        .labels_mut()
        .clone_from(&label_map(
            serde_json::json!({ "owner": "Platform", "unit": "kept" }),
        ));
    assert_eq!(model_plan.schedule.as_ref(), Some(&expected));
    let report = plan
        .report()
        .assured("the complete plan has a valid report");
    assert_eq!(report.summary().level(), QuiesceLevel::Dynamic);
}

/// A label edit beside a configuration change is no metadata-only run: placement plans the run
/// under the rules every configuration change follows.
#[test]
fn a_run_that_changes_labels_and_configuration_asks_placement() {
    let mut asked = 0_usize;
    let statements = [
        set_model_labels(
            ModelKind::Relay,
            "events",
            serde_json::json!({ "owner": "Platform" }),
        ),
        Statement::AlterRelay(AlterRelay {
            relay: named("events"),
            operations: vec![AlterRelayOperation::SetCapacity {
                capacity: nonzero!(32usize),
            }],
        }),
    ];
    Registry::plan_transaction(
        scheduled_snapshot(
            DomainStatus::Stopped,
            [schema("event_schema"), relay("events", "event_schema")],
        ),
        &statements,
        0,
        false,
        |graph, current, attribution| {
            asked = asked
                .checked_add(1)
                .assured("a two-statement run asks placement a bounded number of times");
            preserve_schedule(graph, current, attribution)
        },
    )
    .assured("the label edit and the relay alteration are valid");
    assert_eq!(asked, 1);
}

/// A run that relabels one Model and drops another changes the graph, so placement decides its
/// schedule: keeping the current placement would keep the dropped Model scheduled.
#[test]
fn a_run_that_changes_labels_and_drops_a_model_asks_placement() {
    let mut asked = 0_usize;
    let statements = [
        set_model_labels(
            ModelKind::Relay,
            "events",
            serde_json::json!({ "owner": "Platform" }),
        ),
        Statement::Drop(DropModel {
            kind: ModelKind::Relay,
            name: named("audit"),
        }),
    ];
    let plan = Registry::plan_transaction(
        scheduled_snapshot(
            DomainStatus::Stopped,
            [
                schema("event_schema"),
                relay("events", "event_schema"),
                relay("audit", "event_schema"),
            ],
        ),
        &statements,
        0,
        false,
        |graph, current, attribution| {
            asked = asked
                .checked_add(1)
                .assured("a two-statement run asks placement a bounded number of times");
            preserve_schedule(graph, current, attribution)
        },
    )
    .assured("the label edit and the relay drop are valid");
    let report = plan
        .report()
        .assured("the complete plan has a valid report");
    assert_eq!(
        report.execution_steps().len(),
        1,
        "the label edit and the drop share one model run"
    );
    assert_eq!(asked, 1);
}

#[test]
fn entity_pause_report_and_execution_share_the_exact_affected_graph() {
    let domain = named("default");
    let cluster_node = ClusterNodeName::parse("node-a")
        .assured("the scheduler fixture node is an identifier-shaped literal");
    let models = [
        schema("event_schema"),
        wire_schema("event_wire"),
        codec("event_codec", "event_schema"),
        client_model("input_client"),
        client_model("disjoint_client"),
        relay("input", "event_schema"),
        relay("middle", "event_schema"),
        relay("output", "event_schema"),
        relay("disjoint_input", "event_schema"),
        relay("disjoint_output", "event_schema"),
        ingestor("input_ingestor", "input", "event_codec", "input_client"),
        ingestor(
            "disjoint_ingestor",
            "disjoint_input",
            "event_codec",
            "disjoint_client",
        ),
        unparametrized_junction("changed", "input", "middle"),
        unparametrized_junction("downstream", "middle", "output"),
        unparametrized_junction("disjoint", "disjoint_input", "disjoint_output"),
    ];
    let statements = [
        Statement::AlterJunction(AlterJunction {
            junction: named("changed"),
            operations: vec![AlterProcessorOperation::SetMode {
                mode: AckMode::Detached,
            }],
        }),
        Statement::AlterRelay(AlterRelay {
            relay: named("disjoint_input"),
            operations: vec![AlterRelayOperation::SetCapacity {
                capacity: nonzero!(32usize),
            }],
        }),
    ];
    let plan = Registry::plan_transaction(
        scheduled_snapshot(DomainStatus::Running, models),
        &statements,
        0,
        false,
        move |graph, _current, _attribution| {
            Ok(TransactionScheduleDecision {
                schedule: graph.map(|graph| {
                    graph
                        .schedule_for_domain(
                            &domain,
                            std::slice::from_ref(&cluster_node),
                            0,
                            None,
                            &crate::registry::uniform_records(std::slice::from_ref(&cluster_node)),
                        )
                        .assured("the fixture topology resolves")
                }),
                ownership_moves: CanonicalImpactSet::default(),
                depends_on: ChangeDependencies::default(),
            })
        },
    )
    .assured("the junction mode change has a complete scheduled plan");
    let step = plan
        .first_step()
        .verified("the single alteration produces one execution step");
    assert!(step.impact.planned().completeness.is_complete());
    let PauseRequirement::Subgraph { scope } = &step.impact.planned().pause else {
        unreachable!("changing junction acknowledgement mode requires an entity pause");
    };
    let expected_nodes = BTreeSet::from([
        node_ref(ModelKind::Junction, "changed"),
        node_ref(ModelKind::Relay, "middle"),
        node_ref(ModelKind::Junction, "downstream"),
        node_ref(ModelKind::Relay, "output"),
    ]);
    let paused_nodes = scope
        .nodes()
        .iter()
        .map(|node| {
            assert_eq!(node.coverage.branches, Some(BranchCoverage::Unparametrized));
            node.coverage.node.clone()
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(paused_nodes, expected_nodes);
    assert!(!paused_nodes.contains(&node_ref(ModelKind::Ingestor, "input_ingestor")));
    assert!(!paused_nodes.contains(&node_ref(ModelKind::Ingestor, "disjoint_ingestor")));
    assert!(!paused_nodes.contains(&node_ref(ModelKind::Relay, "disjoint_input")));
    let expected_relays = BTreeSet::from([named("input")]);
    let gate_relays = scope
        .gate_boundaries()
        .iter()
        .map(|gate| gate.boundary.relay.clone())
        .collect::<BTreeSet<_>>();
    assert_eq!(gate_relays, expected_relays);

    let PlannedTransactionStepKind::Models { plan: model_plan } = &step.kind else {
        unreachable!("the alteration produces a model step");
    };
    assert_eq!(
        model_plan
            .model_gate
            .affected_entities()
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>(),
        expected_nodes
    );
    assert_eq!(
        model_plan
            .model_gate
            .relays()
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>(),
        expected_relays
    );

    let effects = &step.impact.planned().effects;
    let topology_nodes = effects
        .topology
        .before
        .nodes
        .as_slice()
        .iter()
        .map(|node| node.coverage.node.clone())
        .collect::<BTreeSet<_>>();
    assert!(topology_nodes.contains(&node_ref(ModelKind::Relay, "input")));
    assert!(!topology_nodes.contains(&node_ref(ModelKind::Junction, "disjoint")));
    let input_edge_kinds = effects
        .topology
        .before
        .edges
        .as_slice()
        .iter()
        .filter(|edge| {
            edge.source.node == node_ref(ModelKind::Relay, "input")
                && edge.target.node == node_ref(ModelKind::Junction, "changed")
        })
        .map(|edge| edge.kind)
        .collect::<BTreeSet<_>>();
    assert_eq!(
        input_edge_kinds,
        BTreeSet::from([
            ImpactEdgeKind::ConfigurationDependency,
            ImpactEdgeKind::Dataflow,
        ])
    );
    let force_flushed_nodes = effects
        .force_flushes
        .as_slice()
        .iter()
        .map(|flush| flush.node.node.clone())
        .collect::<BTreeSet<_>>();
    assert!(force_flushed_nodes.contains(&node_ref(ModelKind::Junction, "disjoint")));
}

#[test]
fn schedule_reassignment_raises_a_dynamic_change_to_an_entity_pause() {
    let domain = named("default");
    let destination = ClusterNodeName::parse("node-b")
        .assured("the scheduler fixture node is an identifier-shaped literal");
    let statement = Statement::AlterRelay(AlterRelay {
        relay: named("events"),
        operations: vec![AlterRelayOperation::SetCapacity {
            capacity: nonzero!(32usize),
        }],
    });
    let plan = Registry::plan_transaction(
        scheduled_snapshot(
            DomainStatus::Running,
            [schema("event_schema"), relay("events", "event_schema")],
        ),
        &[statement],
        0,
        false,
        move |graph, _current, _attribution| {
            Ok(TransactionScheduleDecision {
                schedule: graph.map(|graph| {
                    graph
                        .schedule_for_domain(
                            &domain,
                            std::slice::from_ref(&destination),
                            0,
                            None,
                            &crate::registry::uniform_records(std::slice::from_ref(&destination)),
                        )
                        .assured("the fixture topology resolves")
                }),
                ownership_moves: CanonicalImpactSet::default(),
                depends_on: ChangeDependencies::default(),
            })
        },
    )
    .assured("the dynamic relay change has a captured reassignment");
    let step = plan
        .first_step()
        .verified("the relay alteration produces one execution step");
    let PauseRequirement::Subgraph { scope } = &step.impact.planned().pause else {
        unreachable!("a scheduled entity swap requires an entity pause");
    };
    let relay = node_ref(ModelKind::Relay, "events");
    assert_eq!(
        scope
            .nodes()
            .iter()
            .map(|node| node.coverage.node.clone())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([relay.clone()])
    );
    assert_eq!(
        scope
            .gate_boundaries()
            .iter()
            .map(|gate| gate.boundary.relay.clone())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([named("events")])
    );
    let PlannedTransactionStepKind::Models { plan } = &step.kind else {
        unreachable!("the relay alteration produces a model step");
    };
    assert_eq!(plan.model_gate.affected_entities(), &[relay]);
}

/// What a change does to the units of a domain that node-a runs alone.
#[derive(Clone, Default)]
struct UnitChanges {
    /// The nodes that node-b runs from then on.
    moved: Vec<NodeRef>,
    /// The nodes that node-a goes on running, and that get a replica on node-b.
    replicated: Vec<NodeRef>,
}

/// The step of `statements` in the running domain of `models`, when the change also does `units`.
fn step_that_places(
    units: UnitChanges,
    models: impl IntoIterator<Item = Model>,
    statements: &[Statement],
) -> PlannedTransactionStep {
    let domain = named("default");
    let [source, destination] = ["node-a", "node-b"].map(named::<ClusterNodeName>);
    let plan = Registry::plan_transaction(
        scheduled_snapshot(DomainStatus::Running, models),
        statements,
        0,
        false,
        move |graph, _current, attribution| {
            let mut schedule = graph
                .assured("the domain keeps its graph")
                .schedule_for_domain(
                    &domain,
                    std::slice::from_ref(&source),
                    0,
                    None,
                    &crate::registry::uniform_records(std::slice::from_ref(&source)),
                )
                .assured("the fixture topology resolves");
            let mut moves = Vec::new();
            for node in &units.moved {
                schedule
                    .placement
                    .of_mut(node)
                    .assured("the domain runs the moved node")
                    .place_every_unit(Some(destination.clone()), vec![destination.clone()]);
                moves.push(OwnershipMoveImpact {
                    node: ImpactNodeCoverage::all_executions(node.clone()),
                    unit: nervix_models::Unit::SINGLE,
                    source: source.clone(),
                    destination: destination.clone(),
                    attribution: attribution.clone(),
                });
            }
            for node in &units.replicated {
                schedule
                    .placement
                    .of_mut(node)
                    .assured("the domain runs the replicated node")
                    .place_every_unit(
                        Some(source.clone()),
                        vec![source.clone(), destination.clone()],
                    );
            }
            Ok(TransactionScheduleDecision {
                schedule: Some(schedule),
                ownership_moves: CanonicalImpactSet::new(moves),
                depends_on: ChangeDependencies::default(),
            })
        },
    )
    .assured("the change plans");
    plan.first_step()
        .verified("the statements produce one execution step")
        .clone()
}

/// The gate of the change itself would wait for every reader of the relay, also for one that stays.
/// A relay that only gains a replica runs on through the change, so nothing holds it.
#[test]
fn a_change_that_replaces_nothing_leaves_the_relay_it_moves_to_the_gate_of_the_move() {
    let moved = node_ref(ModelKind::Relay, "events");
    let replicated = node_ref(ModelKind::Relay, "replicated");
    for replicated in [Vec::new(), vec![replicated]] {
        let step = step_that_places(
            UnitChanges {
                moved: vec![moved.clone()],
                replicated,
            },
            [
                schema("event_schema"),
                relay("events", "event_schema"),
                relay("replicated", "event_schema"),
            ],
            &[Statement::AlterRelay(AlterRelay {
                relay: named("events"),
                operations: vec![AlterRelayOperation::SetCapacity {
                    capacity: nonzero!(32usize),
                }],
            })],
        );

        let PauseRequirement::Subgraph { scope } = &step.impact.planned().pause else {
            unreachable!("a planned move requires an entity pause");
        };
        let mut paused = scope.nodes().iter().map(|node| &node.coverage.node);
        assert_eq!(paused.next(), Some(&moved));
        assert_eq!(paused.next(), None);
        let mut closed = scope
            .gate_boundaries()
            .iter()
            .map(|gate| &gate.boundary.relay);
        assert_eq!(closed.next(), Some(&named("events")));
        assert_eq!(closed.next(), None);

        let PlannedTransactionStepKind::Models { plan } = &step.kind else {
            unreachable!("the relay alteration produces a model step");
        };
        assert_eq!(plan.model_gate, EntityGatePlan::default());
        assert_eq!(plan.ownership_gate.affected_entities(), vec![moved.clone()]);
        assert_eq!(plan.ownership_gate.relays(), [named::<RelayName>("events")]);
    }
}

/// The junction `feeding`, which reads the moved relay, writes into the relay that the change closes.
/// So the moved relay has to be empty before that one closes, and both belong to one hold.
#[test]
fn a_change_that_replaces_a_node_holds_the_relay_it_moves_beside_it() {
    let moved = node_ref(ModelKind::Relay, "raw");
    let step = step_that_places(
        UnitChanges {
            moved: vec![moved.clone()],
            replicated: Vec::new(),
        },
        [
            schema("event_schema"),
            relay("raw", "event_schema"),
            relay("input", "event_schema"),
            relay("output", "event_schema"),
            unparametrized_junction("feeding", "raw", "input"),
            unparametrized_junction("changed", "input", "output"),
        ],
        &[Statement::AlterJunction(AlterJunction {
            junction: named("changed"),
            operations: vec![AlterProcessorOperation::SetMode {
                mode: AckMode::Detached,
            }],
        })],
    );

    let PlannedTransactionStepKind::Models { plan } = &step.kind else {
        unreachable!("the junction alteration produces a model step");
    };
    assert_eq!(
        BTreeSet::from_iter(plan.model_gate.affected_entities()),
        BTreeSet::from([
            node_ref(ModelKind::Junction, "changed"),
            node_ref(ModelKind::Relay, "output"),
            moved.clone(),
        ])
    );
    assert_eq!(
        plan.model_gate.relays(),
        ["input", "raw"].map(named::<RelayName>)
    );
    assert_eq!(plan.ownership_gate.affected_entities(), [moved]);
}

/// The junction `dropped` ends with what it has queued of the relay. The gate of the change waits for
/// every reader, so the junction has taken those rows in before it goes.
#[test]
fn a_change_that_drops_a_node_holds_the_relay_it_moves_itself() {
    let moved = node_ref(ModelKind::Relay, "events");
    let step = step_that_places(
        UnitChanges {
            moved: vec![moved.clone()],
            replicated: Vec::new(),
        },
        [
            schema("event_schema"),
            relay("events", "event_schema"),
            relay("output", "event_schema"),
            unparametrized_junction("dropped", "events", "output"),
        ],
        &[Statement::Drop(DropModel {
            kind: ModelKind::Junction,
            name: named("dropped"),
        })],
    );

    let PlannedTransactionStepKind::Models { plan } = &step.kind else {
        unreachable!("the drop produces a model step");
    };
    for gate in [&plan.model_gate, &plan.ownership_gate] {
        assert_eq!(gate.affected_entities(), vec![moved.clone()]);
        assert_eq!(gate.relays(), [named::<RelayName>("events")]);
    }
}

/// The relay runs on where it runs while node-b starts to follow it. So the change pauses, flushes
/// and starts no more than it does without the replica.
#[test]
fn a_change_that_only_adds_a_replica_beside_it_does_no_more_than_the_change() {
    let step = |units| {
        step_that_places(
            units,
            [
                schema("event_schema"),
                relay("events", "event_schema"),
                relay("output", "event_schema"),
                unparametrized_junction("forward", "events", "output"),
            ],
            &[Statement::AlterRelay(AlterRelay {
                relay: named("events"),
                operations: vec![AlterRelayOperation::SetCapacity {
                    capacity: nonzero!(32usize),
                }],
            })],
        )
    };
    let alone = step(UnitChanges::default());
    let replicated = step(UnitChanges {
        moved: Vec::new(),
        replicated: vec![
            node_ref(ModelKind::Relay, "events"),
            node_ref(ModelKind::Junction, "forward"),
        ],
    });

    assert_eq!(replicated.impact.planned().pause, PauseRequirement::NoPause);
    assert_eq!(replicated.impact, alone.impact);
    let PlannedTransactionStepKind::Models { plan } = &replicated.kind else {
        unreachable!("the relay alteration produces a model step");
    };
    for gate in [&plan.model_gate, &plan.ownership_gate] {
        assert!(gate.affected_entities().is_empty());
        assert!(gate.relays().is_empty());
    }
}

#[test]
fn schedule_rebuild_raises_entity_creation_to_a_domain_pause() {
    let domain = named("default");
    let cluster_node = ClusterNodeName::parse("node-a")
        .assured("the scheduler fixture node is an identifier-shaped literal");
    let statement = Statement::Create(CreateStatement::new(
        Box::new(relay("events", "event_schema").into()),
        false,
    ));
    let plan = Registry::plan_transaction(
        scheduled_snapshot(DomainStatus::Running, [schema("event_schema")]),
        &[statement],
        0,
        false,
        move |graph, _current, _attribution| {
            Ok(TransactionScheduleDecision {
                schedule: graph.map(|graph| {
                    graph
                        .schedule_for_domain(
                            &domain,
                            std::slice::from_ref(&cluster_node),
                            0,
                            None,
                            &crate::registry::uniform_records(std::slice::from_ref(&cluster_node)),
                        )
                        .assured("the fixture topology resolves")
                }),
                ownership_moves: CanonicalImpactSet::default(),
                depends_on: ChangeDependencies::default(),
            })
        },
    )
    .assured("the relay creation has a captured schedule rebuild");
    let step = plan
        .first_step()
        .verified("the relay creation produces one execution step");
    assert_eq!(
        step.impact.planned().pause,
        PauseRequirement::Domain {
            domain: named("default")
        }
    );
    assert!(
        step.impact
            .planned()
            .effects
            .rebuilds
            .as_slice()
            .iter()
            .any(|rebuild| rebuild.node.node == node_ref(ModelKind::Relay, "events"))
    );
    let PlannedTransactionStepKind::Models { plan } = &step.kind else {
        unreachable!("the relay creation produces a model step");
    };
    assert!(plan.model_gate.affected_entities().is_empty());
}

#[test]
fn drop_recreate_retains_both_sides_of_a_rewired_graph() {
    let domain = named("default");
    let cluster_node = ClusterNodeName::parse("node-a")
        .assured("the scheduler fixture node is an identifier-shaped literal");
    let replacement = unparametrized_junction("changed", "input", "new_output");
    let statements = [
        Statement::Drop(DropModel {
            kind: ModelKind::Junction,
            name: named("changed"),
        }),
        Statement::Create(CreateStatement::new(Box::new(replacement.into()), false)),
    ];
    let plan = Registry::plan_transaction(
        scheduled_snapshot(
            DomainStatus::Running,
            [
                schema("event_schema"),
                relay("input", "event_schema"),
                relay("old_output", "event_schema"),
                relay("new_output", "event_schema"),
                unparametrized_junction("changed", "input", "old_output"),
            ],
        ),
        &statements,
        0,
        false,
        move |graph, _current, _attribution| {
            Ok(TransactionScheduleDecision {
                schedule: graph.map(|graph| {
                    graph
                        .schedule_for_domain(
                            &domain,
                            std::slice::from_ref(&cluster_node),
                            0,
                            None,
                            &crate::registry::uniform_records(std::slice::from_ref(&cluster_node)),
                        )
                        .assured("the fixture topology resolves")
                }),
                ownership_moves: CanonicalImpactSet::default(),
                depends_on: ChangeDependencies::default(),
            })
        },
    )
    .assured("the junction replacement leaves a valid graph");
    let effects = &plan
        .first_step()
        .verified("the replacement produces one execution step")
        .impact
        .planned()
        .effects;
    let changed = node_ref(ModelKind::Junction, "changed");
    let old_output = node_ref(ModelKind::Relay, "old_output");
    let new_output = node_ref(ModelKind::Relay, "new_output");
    assert!(effects.topology.before.edges.as_slice().iter().any(|edge| {
        edge.source.node == changed
            && edge.target.node == old_output
            && edge.kind == ImpactEdgeKind::Dataflow
            && edge.attribution.operations()
                == [
                    TransactionOperationNumber::from_index(0)
                        .assured("the first fixture operation is addressable"),
                    TransactionOperationNumber::from_index(1)
                        .assured("the second fixture operation is addressable"),
                ]
    }));
    assert!(effects.topology.after.edges.as_slice().iter().any(|edge| {
        edge.source.node == changed
            && edge.target.node == new_output
            && edge.kind == ImpactEdgeKind::Dataflow
    }));
    assert!(
        !effects
            .topology
            .before
            .nodes
            .as_slice()
            .iter()
            .any(|node| { node.coverage.node == new_output })
    );
    assert!(
        !effects
            .topology
            .after
            .nodes
            .as_slice()
            .iter()
            .any(|node| { node.coverage.node == old_output })
    );
}

#[test]
fn if_not_exists_uses_the_ordered_prefix_and_keeps_operation_positions() {
    let statements = [
        Statement::Create(CreateStatement::new(
            Box::new(schema("events").into()),
            false,
        )),
        Statement::Create(CreateStatement::new(
            Box::new(schema("events").into()),
            true,
        )),
    ];
    let plan = Registry::plan_transaction(
        snapshot(DomainStatus::Running, []),
        &statements,
        0,
        false,
        preserve_schedule,
    )
    .assured("the second create is an ordered no-op");

    let step = plan.first_step().verified("the creates form one model run");
    assert_eq!(step.impact.operations().first().get(), 1);
    assert_eq!(step.impact.operations().last().get(), 2);
    let PlannedTransactionStepKind::Models { plan: model_plan } = &step.kind else {
        unreachable!("the creates produce a model plan");
    };
    assert_eq!(
        &model_plan.no_op_operations,
        &BTreeSet::from([TransactionOperationNumber::from_index(1)
            .assured("the second fixture operation is addressable")])
    );
}

/// The outcome of one fixture upload of the `tls_bundle` resource.
pub(super) enum FixtureUploadOutcome {
    Completed,
    Applying,
}

pub(super) fn tls_bundle_uploads(uploads: &[(u64, FixtureUploadOutcome)]) -> ResourceUploads {
    fixture_uploads("tls_bundle", uploads)
}

pub(super) fn fixture_uploads(
    resource: &str,
    uploads: &[(u64, FixtureUploadOutcome)],
) -> ResourceUploads {
    let domain = named::<DomainName>("default");
    let mut records = Vec::new();
    for (version, outcome) in uploads {
        let root_checksum = format!("root-{version}");
        let state = match outcome {
            FixtureUploadOutcome::Completed => ResourceUploadState::Completed {
                root_checksum,
                outcome_revision: *version,
            },
            FixtureUploadOutcome::Applying => ResourceUploadState::Applying { root_checksum },
        };
        records.push(ResourceUpload {
            key: ResourceUploadKey::new(
                UserName::parse("default")
                    .assured("the fixture owner is an identifier-shaped literal"),
                domain.clone(),
                named(resource),
                ResourceUploadIdentity::parse(format!("upload-{version}"))
                    .assured("fixture upload identities use accepted characters"),
            ),
            version: *version,
            state,
        });
    }
    ResourceUploads::try_from_uploads(records)
        .assured("fixture uploads have unique identities and versions")
}

fn create_tls_vhost(version: RequestedResourceVersion, if_not_exists: bool) -> Statement {
    Statement::Create(CreateStatement::new(
        Box::new(Model::Vhost(CreateVhost {
            labels: Default::default(),
            name: named("edge"),
            hostnames: vec!["edge.example.com".to_string()],
            tls: Some(VhostTlsResource {
                resource: named("tls_bundle"),
                version,
            }),
        })),
        if_not_exists,
    ))
}

pub(super) fn stored_tls_vhost(name: &str, version: u64) -> Model {
    Model::Vhost(CreateVhost {
        labels: Default::default(),
        name: named(name),
        hostnames: vec![format!("{name}.example.com")],
        tls: Some(VhostTlsResource {
            resource: named("tls_bundle"),
            version,
        }),
    })
}

fn operation(number: usize) -> TransactionOperationNumber {
    TransactionOperationNumber::from_index(
        number
            .checked_sub(1)
            .assured("fixture operation numbers are one-based"),
    )
    .assured("fixture operation numbers are addressable")
}

#[test]
fn latest_binds_the_highest_version_completed_in_the_captured_uploads() {
    let mut snapshot = snapshot(DomainStatus::Stopped, []);
    snapshot.resource_uploads = tls_bundle_uploads(&[
        (1, FixtureUploadOutcome::Completed),
        (2, FixtureUploadOutcome::Completed),
        (3, FixtureUploadOutcome::Applying),
    ]);
    let statements = vec![create_tls_vhost(RequestedResourceVersion::Latest, false)];

    let plan = Registry::plan_transaction(snapshot, &statements, 0, false, preserve_schedule)
        .assured("the latest completed version is bindable");

    let binding = ResourceBindingImpact {
        node: node_ref(ModelKind::Vhost, "edge"),
        resource: named("tls_bundle"),
        requested: RequestedResourceVersion::Latest,
        version: 2,
        attribution: ImpactAttribution::single(operation(1)),
    };
    let step = plan.first_step().verified("the create forms one model run");
    assert_eq!(
        step.impact.planned().effects.resource_bindings.as_slice(),
        std::slice::from_ref(&binding)
    );
    let report = plan
        .report()
        .assured("a plan from the first operation has a whole-transaction report");
    assert_eq!(
        report.operations()[0]
            .contribution
            .resource_bindings
            .as_slice(),
        std::slice::from_ref(&binding)
    );
    let PlannedTransactionStepKind::Models { plan: model_plan } = &step.kind else {
        unreachable!("the create produces a model plan");
    };
    let planned = model_plan
        .planned
        .as_ref()
        .verified("a complete model run carries its planned mutations");
    let [Model::Vhost(vhost)] = planned.changed_models().as_slice() else {
        panic!("the plan persists exactly the created VHOST");
    };
    let tls = vhost.tls.as_ref().verified("the created VHOST binds TLS");
    assert_eq!(tls.version, 2);
}

#[test]
fn an_incomplete_version_fails_the_operation_that_names_it() {
    let mut snapshot = snapshot(DomainStatus::Stopped, []);
    snapshot.resource_uploads = tls_bundle_uploads(&[
        (1, FixtureUploadOutcome::Completed),
        (2, FixtureUploadOutcome::Applying),
    ]);
    let statements = vec![
        Statement::Create(CreateStatement::new(
            Box::new(schema("events").into()),
            false,
        )),
        create_tls_vhost(RequestedResourceVersion::Number(2), false),
    ];

    let error = Registry::plan_transaction(snapshot, &statements, 0, false, preserve_schedule)
        .expect_err("an applying version is not bindable");

    assert!(matches!(
        error.current_context(),
        TransactionPlanningError::ResourceVersion {
            operation,
            error: ResourceVersionResolutionError::NotCompleted(id),
        } if operation.get() == 2
            && id == &ResourceId::new(named("default"), named("tls_bundle"), 2)
    ));
    assert!(
        error
            .to_string()
            .contains("resource 'tls_bundle@2' is not a completed version in domain 'default'")
    );
}

#[test]
fn an_existing_model_skipped_by_if_not_exists_resolves_no_version() {
    let existing: Model = Model::Vhost(CreateVhost {
        labels: Default::default(),
        name: named("edge"),
        hostnames: vec!["edge.example.com".to_string()],
        tls: Some(VhostTlsResource {
            resource: named("tls_bundle"),
            version: 1,
        }),
    });
    let statements = vec![create_tls_vhost(RequestedResourceVersion::Latest, true)];

    let plan = Registry::plan_transaction(
        snapshot(DomainStatus::Stopped, [existing]),
        &statements,
        0,
        false,
        preserve_schedule,
    )
    .assured("an IF NOT EXISTS no-op does not need a completed version");

    let step = plan.first_step().verified("the create forms one model run");
    assert!(step.impact.planned().effects.resource_bindings.is_empty());
    let PlannedTransactionStepKind::Models { plan: model_plan } = &step.kind else {
        unreachable!("the create produces a model plan");
    };
    assert!(model_plan.no_op_operations.contains(&operation(1)));
}

#[test]
fn a_binding_dropped_later_in_the_run_is_not_reported_by_its_step() {
    let mut snapshot = snapshot(DomainStatus::Stopped, []);
    snapshot.resource_uploads = tls_bundle_uploads(&[(1, FixtureUploadOutcome::Completed)]);
    let statements = vec![
        create_tls_vhost(RequestedResourceVersion::Latest, false),
        Statement::Drop(DropModel {
            kind: ModelKind::Vhost,
            name: named("edge"),
        }),
    ];

    let plan = Registry::plan_transaction(snapshot, &statements, 0, false, preserve_schedule)
        .assured("creating and dropping a VHOST is a valid run");

    let step = plan
        .first_step()
        .verified("both statements form one model run");
    assert!(step.impact.planned().effects.resource_bindings.is_empty());
    let report = plan
        .report()
        .assured("a plan from the first operation has a whole-transaction report");
    assert_eq!(
        report.operations()[0].contribution.resource_bindings.len(),
        1,
        "the create still reports the version it resolved"
    );
}
