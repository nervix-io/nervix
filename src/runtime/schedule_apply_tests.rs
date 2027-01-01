//! Applying committed schedules to this node's runtime.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests of schedule application: placement-derived state, paused and stale
//!   schedules, applied revisions and the owner routes that name them, standalone processor nodes,
//!   entity swaps, moves of a unit that no longer runs here and the announcement of a revision a
//!   dynamic update installs.
//! - **Depends on.** The production schedule application path and the runtime's test fixtures.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeMap;

use nervix_models::{
    AckMode, ClusterNodeName, ClusterSchedule, CreateDeduplicator, CreateJunction, CreateRelay,
    CreateSchema, DeduplicatorName, DomainConfig, DomainPace, DomainState, DomainStatus,
    IngestorName, ModelKind, ModelName, NodeParametrization, NodeRef, NodeSchedule, ParseAsType,
    ProcessorInputs, ProcessorOutputs, RelayName, RelayParametrization, ScheduledDomain,
    SchemaField, SchemaName,
};
use nonzero_ext::nonzero;

use super::*;
use crate::runtime::runtime_lifecycle::ExecutionsStop;

#[nervix_primitives::test]
async fn scheduled_relay_placement_does_not_create_metric_replication_state() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named::<RelayName>("events");
    let schema = named::<SchemaName>("event");
    runtime.sync_domains(&BTreeMap::from([(
        domain.clone(),
        DomainState {
            labels: nervix_models::EntityLabels::default(),
            id: domain.clone(),
            config: DomainConfig {
                pace: DomainPace::Unpaced,
            },
            status: DomainStatus::Running,
            start_version: 1,
            last_start: nervix_models::DomainStartPoint::Resume,
            clock: None,
            stop: None,
        },
    )]));
    let schedule = ClusterSchedule::from_iter([ScheduledDomain::new(
        domain.clone(),
        vec![
            NodeSchedule::new(
                nervix_models::Model::Schema(CreateSchema {
                    labels: Default::default(),
                    name: schema.clone(),
                    fields: vec![SchemaField {
                        name: named("value"),
                        ty: ParseAsType::I64,
                        optional: false,
                        sensitive: false,
                    }],
                }),
                SchemaFingerprint::from_digest([1; 32]),
            ),
            scheduled_model(nervix_models::Model::Relay(CreateRelay {
                labels: Default::default(),
                memory_request: None,
                name: relay.clone(),
                schema,
                buffer: nonzero!(2usize),
                parametrization: RelayParametrization::unparametrized(),
                materialized_state: None,
            })),
        ],
        Vec::new(),
    )]);

    runtime
        .apply_cluster_schedule(
            &ClusterNodeName::parse("node-1").expect("valid name"),
            &schedule,
        )
        .await
        .expect("relay schedule should build");

    assert!(
        !runtime
            .inner
            .replicated_branch_aggregated_states
            .iter()
            .any(|state| state.key().kind == ModelKind::Relay),
        "relay metrics must remain volatile owner-only state"
    );
}

#[nervix_primitives::test]
async fn paused_schedule_keeps_full_execution_without_rebuilding_unchanged_graph() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let schema = named::<SchemaName>("notification");
    let relay = named::<RelayName>("notifications");
    let running = DomainState {
        labels: nervix_models::EntityLabels::default(),
        id: domain.clone(),
        config: DomainConfig {
            pace: DomainPace::Unpaced,
        },
        status: DomainStatus::Running,
        start_version: 1,
        last_start: nervix_models::DomainStartPoint::Resume,
        clock: None,
        stop: None,
    };
    runtime.sync_domains(&BTreeMap::from([(domain.clone(), running.clone())]));
    let schedule = ClusterSchedule::from_iter([ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_model(nervix_models::Model::Schema(CreateSchema {
                labels: Default::default(),
                name: schema.clone(),
                fields: vec![SchemaField {
                    name: named("user_id"),
                    ty: ParseAsType::I64,
                    optional: false,
                    sensitive: false,
                }],
            })),
            scheduled_model(nervix_models::Model::Relay(CreateRelay {
                labels: Default::default(),
                memory_request: None,
                name: relay.clone(),
                schema,
                buffer: nonzero!(2usize),
                parametrization: RelayParametrization::unparametrized(),
                materialized_state: None,
            })),
        ],
        Vec::new(),
    )]);
    runtime
        .apply_cluster_schedule(
            &ClusterNodeName::parse("node-1").expect("valid name"),
            &schedule,
        )
        .await
        .expect("running schedule should build");
    let revision_before_pause = runtime
        .inner
        .executions
        .get(&domain)
        .assured("the running domain has an installed revision")
        .revision
        .clone();

    let mut paused = running;
    paused.status = DomainStatus::Paused;
    runtime.sync_domains(&BTreeMap::from([(domain.clone(), paused)]));
    runtime
        .apply_cluster_schedule(
            &ClusterNodeName::parse("node-1").expect("valid name"),
            &schedule,
        )
        .await
        .expect("paused schedule should remain active");

    let execution = runtime
        .inner
        .executions
        .get(&domain)
        .expect("paused execution should remain");
    assert!(!execution.passive_only);
    assert!(Arc::ptr_eq(&revision_before_pause, &execution.revision));
    assert!(execution.relay_services.contains_key(&relay));
}

#[nervix_primitives::test]
async fn stale_cluster_state_cannot_replace_a_newer_runtime_schedule() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let schema = named::<SchemaName>("notification");
    let relay = named::<RelayName>("notifications");
    let domains = BTreeMap::from([(
        domain.clone(),
        DomainState {
            labels: nervix_models::EntityLabels::default(),
            id: domain.clone(),
            config: DomainConfig {
                pace: DomainPace::Unpaced,
            },
            status: DomainStatus::Running,
            start_version: 1,
            last_start: nervix_models::DomainStartPoint::Resume,
            clock: None,
            stop: None,
        },
    )]);
    let schema_node = scheduled_model(nervix_models::Model::Schema(CreateSchema {
        labels: Default::default(),
        name: schema.clone(),
        fields: vec![SchemaField {
            name: named("user_id"),
            ty: ParseAsType::I64,
            optional: false,
            sensitive: false,
        }],
    }));
    let stale_schedule = ClusterSchedule::from_iter([ScheduledDomain::new(
        domain.clone(),
        vec![schema_node.clone()],
        Vec::new(),
    )]);
    let current_schedule = ClusterSchedule::from_iter([ScheduledDomain::new(
        domain.clone(),
        vec![
            schema_node,
            scheduled_model(nervix_models::Model::Relay(CreateRelay {
                labels: Default::default(),
                memory_request: None,
                name: relay.clone(),
                schema,
                buffer: nonzero!(2usize),
                parametrization: RelayParametrization::unparametrized(),
                materialized_state: None,
            })),
        ],
        Vec::new(),
    )]);

    runtime
        .apply_cluster_state(
            &ClusterNodeName::parse("node-1").expect("valid name"),
            2,
            &domains,
            &BTreeMap::new(),
            &current_schedule,
        )
        .await
        .expect("current cluster state should build");
    runtime
        .apply_cluster_state(
            &ClusterNodeName::parse("node-1").expect("valid name"),
            1,
            &domains,
            &BTreeMap::new(),
            &stale_schedule,
        )
        .await
        .expect("stale cluster state should be ignored");

    let execution = runtime
        .inner
        .executions
        .get(&domain)
        .expect("current execution should remain");
    assert_eq!(
        execution.revision.source_digest,
        ExecutionRevision::from_scheduled(
            current_schedule
                .domains
                .get(&domain)
                .assured("the current schedule has the domain")
        )
        .assured("the current schedule has a complete execution revision")
        .source_digest
    );
    assert!(execution.relay_services.contains_key(&relay));
}

#[nervix_primitives::test]
async fn the_largest_revision_still_suppresses_a_later_stale_cluster_state() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let schema = named::<SchemaName>("notification");
    let relay = named::<RelayName>("notifications");
    let domains = BTreeMap::from([(domain.clone(), unpaced_domain_state(domain.as_str()))]);
    let schema_node = scheduled_model(nervix_models::Model::Schema(CreateSchema {
        labels: Default::default(),
        name: schema.clone(),
        fields: vec![SchemaField {
            name: named("user_id"),
            ty: ParseAsType::I64,
            optional: false,
            sensitive: false,
        }],
    }));
    let stale_schedule = ClusterSchedule::from_iter([ScheduledDomain::new(
        domain.clone(),
        vec![schema_node.clone()],
        Vec::new(),
    )]);
    let current_schedule = ClusterSchedule::from_iter([ScheduledDomain::new(
        domain.clone(),
        vec![
            schema_node,
            scheduled_model(nervix_models::Model::Relay(CreateRelay {
                labels: Default::default(),
                memory_request: None,
                name: relay.clone(),
                schema,
                buffer: nonzero!(2usize),
                parametrization: RelayParametrization::unparametrized(),
                materialized_state: None,
            })),
        ],
        Vec::new(),
    )]);

    runtime
        .apply_cluster_state(
            &ClusterNodeName::parse("node-1").expect("valid name"),
            u64::MAX,
            &domains,
            &BTreeMap::new(),
            &current_schedule,
        )
        .await
        .expect("current cluster state should build");
    runtime
        .apply_cluster_state(
            &ClusterNodeName::parse("node-1").expect("valid name"),
            1,
            &domains,
            &BTreeMap::new(),
            &stale_schedule,
        )
        .await
        .expect("stale cluster state should be ignored");

    let execution = runtime
        .inner
        .executions
        .get(&domain)
        .expect("current execution should remain");
    assert_eq!(
        execution.revision.source_digest,
        ExecutionRevision::from_scheduled(
            current_schedule
                .domains
                .get(&domain)
                .assured("the current schedule has the domain")
        )
        .assured("the current schedule has a complete execution revision")
        .source_digest
    );
    assert!(execution.relay_services.contains_key(&relay));
}

#[nervix_primitives::test]
async fn a_failed_application_leaves_its_revision_ready_to_apply_again() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let schema = named::<SchemaName>("notification");
    let relay = named::<RelayName>("notifications");
    let domains = BTreeMap::from([(domain.clone(), unpaced_domain_state(domain.as_str()))]);
    let relay_node = scheduled_model(nervix_models::Model::Relay(CreateRelay {
        labels: Default::default(),
        memory_request: None,
        name: relay.clone(),
        schema: schema.clone(),
        buffer: nonzero!(2usize),
        parametrization: RelayParametrization::unparametrized(),
        materialized_state: None,
    }));
    let unbuildable_schedule = ClusterSchedule::from_iter([ScheduledDomain::new(
        domain.clone(),
        vec![relay_node.clone()],
        Vec::new(),
    )]);
    let buildable_schedule = ClusterSchedule::from_iter([ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_model(nervix_models::Model::Schema(CreateSchema {
                labels: Default::default(),
                name: schema,
                fields: vec![SchemaField {
                    name: named("user_id"),
                    ty: ParseAsType::I64,
                    optional: false,
                    sensitive: false,
                }],
            })),
            relay_node,
        ],
        Vec::new(),
    )]);

    let failure = runtime
        .apply_cluster_state(
            &ClusterNodeName::parse("node-1").expect("valid name"),
            4,
            &domains,
            &BTreeMap::new(),
            &unbuildable_schedule,
        )
        .await
        .expect_err("a relay without its schema should fail to plan");
    assert!(
        matches!(
            failure.current_context(),
            RuntimeError::PlanScheduleRevision
        ),
        "{failure:?}"
    );
    runtime
        .apply_cluster_state(
            &ClusterNodeName::parse("node-1").expect("valid name"),
            4,
            &domains,
            &BTreeMap::new(),
            &buildable_schedule,
        )
        .await
        .expect("the revision that failed should be applied again");

    let execution = runtime
        .inner
        .executions
        .get(&domain)
        .expect("the reapplied execution should exist");
    assert!(execution.relay_services.contains_key(&relay));
}

/// The route to a relay's owner names the committed revision that installed it on this node, both
/// when the revision built the domain here and when it moved the owner within the running domain.
#[nervix_primitives::test]
async fn an_installed_owner_route_names_the_committed_revision_it_came_from() {
    let runtime = Runtime::default();
    let local = named::<ClusterNodeName>("node-1");
    attach_loopback_cluster(&runtime, &local).await;
    let domain = domain("default");
    let domains = BTreeMap::from([(domain.clone(), unpaced_domain_state(domain.as_str()))]);
    let relay = named::<RelayName>("events");
    let schema = named::<SchemaName>("event");
    let owned_by = |owner: &ClusterNodeName| {
        let mut scheduled = ScheduledDomain::new(
            domain.clone(),
            vec![
                scheduled_model(nervix_models::Model::Schema(CreateSchema {
                    labels: Default::default(),
                    name: schema.clone(),
                    fields: vec![SchemaField {
                        name: named("user_id"),
                        ty: ParseAsType::I64,
                        optional: false,
                        sensitive: false,
                    }],
                })),
                scheduled_model(nervix_models::Model::Relay(CreateRelay {
                    labels: Default::default(),
                    memory_request: None,
                    name: relay.clone(),
                    schema: schema.clone(),
                    buffer: nonzero!(2usize),
                    parametrization: RelayParametrization::unparametrized(),
                    materialized_state: None,
                })),
            ],
            Vec::new(),
        );
        for (_, placement) in scheduled.placement.nodes_mut() {
            placement.place_every_unit(Some(owner.clone()), vec![owner.clone()]);
        }
        ClusterSchedule::from_iter([scheduled])
    };

    let mut built = None;
    for (revision, owner) in [
        (4, named::<ClusterNodeName>("node-2")),
        (6, named::<ClusterNodeName>("node-3")),
    ] {
        runtime
            .apply_cluster_state(
                &local,
                revision,
                &domains,
                &BTreeMap::new(),
                &owned_by(&owner),
            )
            .await
            .expect("the domain reaches the committed revision");
        let execution = runtime
            .inner
            .executions
            .get(&domain)
            .expect("the domain runs on this node");
        built.get_or_insert_with(|| execution.shutdown.subscribe());
        let services = execution
            .relay_services
            .get(&relay)
            .expect("the domain's execution has the relay");
        let route = services
            .unit(Unit::SINGLE)
            .expect("an unparametrized relay is one unit")
            .owner_route();
        assert_eq!(route.owner(), Some(&owner));
        assert_eq!(route.installed_by(), Some(revision));
    }
    let built = built.assured("the loop above applied two revisions");
    assert!(
        matches!(built.has_changed(), Ok(false)),
        "the later revision moved the owner within the execution the earlier one built"
    );
}

#[nervix_primitives::test]
async fn branch_preserving_processors_build_standalone_schedule_nodes() {
    let runtime = Runtime::default();
    let domain = domain("default");
    runtime.sync_domains(&BTreeMap::from([(
        domain.clone(),
        unpaced_domain_state(domain.as_str()),
    )]));
    let order_schema = named::<SchemaName>("order_event");
    let order_relay = |name: &str| {
        scheduled_model(nervix_models::Model::Relay(CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: named(name),
            schema: order_schema.clone(),
            buffer: nonzero!(2usize),
            parametrization: RelayParametrization::unparametrized(),
            materialized_state: None,
        }))
    };
    let processor_routes = |name: &str| {
        let mut routes = ProcessorOutputs::single(named(name));
        routes.routes[0].construction.inherit = Some(nervix_models::Inheritance::All);
        routes.with_flush_policy(FlushPolicy::Each {
            interval: "100ms".to_string(),
            max_batch_size: "1MiB".to_string(),
        })
    };
    let schedule = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_model(nervix_models::Model::Schema(CreateSchema {
                labels: Default::default(),
                name: order_schema.clone(),
                fields: vec![SchemaField {
                    name: named("order_id"),
                    ty: ParseAsType::I64,
                    optional: false,
                    sensitive: false,
                }],
            })),
            order_relay("orders"),
            order_relay("projected_orders"),
            order_relay("left_orders"),
            order_relay("right_orders"),
            order_relay("joined_orders"),
            scheduled_model(nervix_models::Model::Deduplicator(CreateDeduplicator {
                labels: Default::default(),
                memory_request: None,
                name: named("dedup_orders"),
                from: ProcessorInputs::single(named("orders")),
                output_routes: processor_routes("projected_orders"),
                parametrized_by: NodeParametrization::unparametrized(),
                deduplicate_on: test_key_declaration(order_schema.as_str(), "INHERIT ALL"),
                max_time: "10m".to_string(),
                mode: AckMode::Attached,
                filter_where: None,
                materialized_state: Vec::new(),
                error_arms: nervix_models::ErrorArms::NONE,
            })),
            scheduled_model(nervix_models::Model::Junction(CreateJunction {
                labels: Default::default(),
                memory_request: None,
                name: named("join_orders"),
                from: ProcessorInputs::new(
                    vec![named("left_orders"), named("right_orders")],
                    Vec::new(),
                ),
                output_routes: processor_routes("joined_orders"),
                parametrized_by: NodeParametrization::unparametrized(),
                mode: AckMode::Attached,
                filter_where: None,
                materialized_state: Vec::new(),
                error_arms: nervix_models::ErrorArms::NONE,
            })),
        ],
        Vec::new(),
    );

    runtime
        .rebuild_domain_from_schedule(
            &ClusterNodeName::parse("node-1").expect("valid name"),
            &domain,
            Some(schedule),
            true,
        )
        .await
        .expect("standalone parametrization-preserving processors must build");
    runtime
        .rebuild_domain_from_schedule(
            &ClusterNodeName::parse("node-1").expect("valid name"),
            &domain,
            None,
            true,
        )
        .await
        .expect("domain teardown must stop processor runtimes");
}

#[nervix_primitives::test]
async fn scheduled_processor_entity_swap_is_not_junction_specific() {
    let runtime = Runtime::default();
    attach_loopback_cluster(
        &runtime,
        &ClusterNodeName::parse("node-1").expect("valid name"),
    )
    .await;
    let domain = domain("default");
    runtime.sync_domains(&BTreeMap::from([(
        domain.clone(),
        unpaced_domain_state(domain.as_str()),
    )]));
    let event_schema = named::<SchemaName>("event");
    let processor = named::<DeduplicatorName>("deduplicate_events");
    let schedule = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_model(nervix_models::Model::Schema(CreateSchema {
                labels: Default::default(),
                name: event_schema.clone(),
                fields: vec![SchemaField {
                    name: named("event_id"),
                    ty: ParseAsType::I64,
                    optional: false,
                    sensitive: false,
                }],
            })),
            scheduled_model(nervix_models::Model::Relay(CreateRelay {
                labels: Default::default(),
                memory_request: None,
                name: named("events"),
                schema: event_schema.clone(),
                buffer: nonzero!(2usize),
                parametrization: RelayParametrization::unparametrized(),
                materialized_state: None,
            })),
            scheduled_model(nervix_models::Model::Relay(CreateRelay {
                labels: Default::default(),
                memory_request: None,
                name: named("unique_events"),
                schema: event_schema.clone(),
                buffer: nonzero!(2usize),
                parametrization: RelayParametrization::unparametrized(),
                materialized_state: None,
            })),
            scheduled_model(nervix_models::Model::Deduplicator(CreateDeduplicator {
                labels: Default::default(),
                memory_request: None,
                name: processor.clone(),
                from: ProcessorInputs::single(named("events")),
                output_routes: with_inherit_all(ProcessorOutputs::single(named("unique_events")))
                    .with_flush_policy(FlushPolicy::Each {
                        interval: "100ms".to_string(),
                        max_batch_size: "1MiB".to_string(),
                    }),
                parametrized_by: NodeParametrization::unparametrized(),
                deduplicate_on: test_key_declaration(event_schema.as_str(), "INHERIT ALL"),
                max_time: "10m".to_string(),
                mode: AckMode::Attached,
                filter_where: None,
                materialized_state: Vec::new(),
                error_arms: nervix_models::ErrorArms::NONE,
            })),
        ],
        Vec::new(),
    );

    runtime
        .rebuild_domain_from_schedule(
            &ClusterNodeName::parse("node-1").expect("valid name"),
            &domain,
            Some(schedule.clone()),
            true,
        )
        .await
        .expect("scheduled deduplicator must build");
    let entity = NodeRef {
        kind: ModelKind::Deduplicator,
        identifier: ModelName::from(&processor),
    };
    assert_eq!(
        runtime.entity_pause_relays(
            &domain,
            &nervix_models::EntityGateTargets::Entities((std::slice::from_ref(&entity)).to_vec())
        ),
        vec![named("events")],
        "every scheduled processor swap must gate its input relays"
    );

    let mut desired = schedule;
    let nervix_models::Model::Deduplicator(config) = desired
        .schedule
        .nodes
        .values_mut()
        .find(|node| node.kind() == ModelKind::Deduplicator)
        .expect("schedule must contain the processor")
        .config
        .as_mut()
    else {
        panic!("scheduled processor must contain a deduplicator model");
    };
    config.mode = AckMode::Detached;

    let desired_revision = ExecutionRevision::from_scheduled(&desired)
        .assured("the changed processor has a complete execution revision");
    runtime
        .swap_scheduled_nodes(
            &domain,
            desired_revision.clone(),
            &EntitySwapExecution {
                entities: vec![entity],
                reassignments: Vec::new(),
                dynamic_updates: Vec::new(),
                state_purges: BTreeMap::new(),
                gate_relays: Vec::new(),
                forced_recovery_relays: Vec::new(),
                stop_order: crate::registry::SwapStopOrder::default(),
                state_left_behind: crate::registry::StateLeftBehind::default(),
            },
        )
        .await
        .expect("non-junction scheduled processors must use the shared swap path");
    let execution = runtime
        .inner
        .executions
        .get(&domain)
        .expect("domain execution must remain installed");
    assert_eq!(
        execution.revision.source_digest,
        desired_revision.source_digest
    );
    assert!(execution.node_tasks.contains_key(&NodeUnitRef::new(
        NodeRef {
            kind: ModelKind::Deduplicator,
            identifier: ModelName::from(&processor),
        },
        Unit::SINGLE
    )));
    drop(execution);
}

/// The save of a stopping node closes the node's ingestors before its last look, and lets the node
/// go on installing when that look finds work in motion. What the node installs then can move an
/// ingestor that has closed already.
#[nervix_primitives::test]
async fn an_ingestor_the_nodes_save_closed_moves_to_another_node() {
    let runtime = Runtime::default();
    let node = named::<ClusterNodeName>("node-1");
    attach_loopback_cluster(&runtime, &node).await;
    let domain = domain("default");
    runtime.sync_domains(&BTreeMap::from([(
        domain.clone(),
        unpaced_domain_state(domain.as_str()),
    )]));
    let read_by = |owner: &ClusterNodeName| {
        let mut nodes = Vec::new();
        for statement in [
            "CREATE SCHEMA event (value I64)",
            "CREATE WIRE JSON SCHEMA event_wire MODE STRICT (value integer)",
            "CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event",
            "CREATE RELAY events SCHEMA event UNPARAMETRIZED",
            "CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '127.0.0.1:9092' }",
        ] {
            nodes.push(scheduled_statement(statement));
        }
        let reader = scheduled_statement(
            "CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'events' OFFSET BY CONSUMER \
             GROUP 'group' START AT EARLIEST MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY \
             BACKOFF 200ms MAX 5s ON QUIESCE SUSPEND DECODE USING event_codec TO events INHERIT \
             ALL UNPARAMETRIZED FLUSH IMMEDIATE",
        );
        nodes.push(reader.placed_on(Some(owner.clone()), vec![owner.clone()]));
        let mut schedule = ScheduledDomain::new(domain.clone(), nodes, Vec::new());
        // A suspended reader opens no consumer, so the test needs no broker.
        schedule
            .schedule
            .partition_topology
            .suspended
            .insert(named("source"));
        ClusterSchedule::from_iter([schedule])
    };
    runtime
        .apply_cluster_schedule(&node, &read_by(&node))
        .await
        .assured("the node installs a revision that runs the ingestor here");
    assert_eq!(runtime.inner.ingestors.len(), 1, "the ingestor runs here");

    runtime.close_execution_sources(ExecutionsStop::Save).await;
    assert!(
        runtime.inner.ingestors.is_empty(),
        "the save closed the ingestor"
    );

    let next_owner = named::<ClusterNodeName>("node-2");
    runtime
        .apply_cluster_schedule(&node, &read_by(&next_owner))
        .await
        .assured("the node installs the move of an ingestor that has closed already");
    let execution = runtime
        .inner
        .executions
        .get(&domain)
        .assured("the domain runs on this node");
    let source = NodeRef::new(ModelKind::Ingestor, named::<IngestorName>("source"));
    let installed = Runtime::scheduled_node(&execution.revision, &source)
        .assured("the revision schedules the ingestor");
    assert!(
        installed.executes_on(&next_owner),
        "the installed revision runs the ingestor on its next node"
    );
    assert!(
        runtime.inner.ingestors.is_empty(),
        "the ingestor runs here no more"
    );
}

#[nervix_primitives::test]
async fn scheduled_entity_swap_reinstalls_state_schema_fingerprints() {
    let runtime = Runtime::default();
    attach_loopback_cluster(
        &runtime,
        &ClusterNodeName::parse("node-1").expect("valid name"),
    )
    .await;
    let domain = domain("default");
    runtime.sync_domains(&BTreeMap::from([(
        domain.clone(),
        unpaced_domain_state(domain.as_str()),
    )]));
    let event_schema = named::<SchemaName>("event");
    let processor = named::<DeduplicatorName>("deduplicate_events");
    let schedule = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_model(nervix_models::Model::Schema(CreateSchema {
                labels: Default::default(),
                name: event_schema.clone(),
                fields: vec![SchemaField {
                    name: named("event_id"),
                    ty: ParseAsType::I64,
                    optional: false,
                    sensitive: false,
                }],
            })),
            scheduled_model(nervix_models::Model::Relay(CreateRelay {
                labels: Default::default(),
                memory_request: None,
                name: named("events"),
                schema: event_schema.clone(),
                buffer: nonzero!(2usize),
                parametrization: RelayParametrization::unparametrized(),
                materialized_state: None,
            })),
            scheduled_model(nervix_models::Model::Relay(CreateRelay {
                labels: Default::default(),
                memory_request: None,
                name: named("unique_events"),
                schema: event_schema.clone(),
                buffer: nonzero!(2usize),
                parametrization: RelayParametrization::unparametrized(),
                materialized_state: None,
            })),
            scheduled_model(nervix_models::Model::Deduplicator(CreateDeduplicator {
                labels: Default::default(),
                memory_request: None,
                name: processor.clone(),
                from: ProcessorInputs::single(named("events")),
                output_routes: with_inherit_all(ProcessorOutputs::single(named("unique_events")))
                    .with_flush_policy(FlushPolicy::Each {
                        interval: "100ms".to_string(),
                        max_batch_size: "1MiB".to_string(),
                    }),
                parametrized_by: NodeParametrization::unparametrized(),
                deduplicate_on: test_key_declaration(event_schema.as_str(), "INHERIT ALL"),
                max_time: "10m".to_string(),
                mode: AckMode::Attached,
                filter_where: None,
                materialized_state: Vec::new(),
                error_arms: nervix_models::ErrorArms::NONE,
            })),
        ],
        Vec::new(),
    );

    runtime
        .rebuild_domain_from_schedule(
            &ClusterNodeName::parse("node-1").expect("valid name"),
            &domain,
            Some(schedule.clone()),
            true,
        )
        .await
        .expect("scheduled deduplicator must build");

    let mut desired = schedule;
    let processor_node = desired
        .schedule
        .nodes
        .values_mut()
        .find(|node| node.kind() == ModelKind::Deduplicator)
        .expect("schedule must contain the processor");
    processor_node.schema_fingerprint = SchemaFingerprint::from_digest([7; 32]);
    let nervix_models::Model::Deduplicator(config) = processor_node.config.as_mut() else {
        panic!("scheduled processor must contain a deduplicator model");
    };
    config.mode = AckMode::Detached;
    let entity = NodeRef {
        kind: ModelKind::Deduplicator,
        identifier: ModelName::from(&processor),
    };

    let desired_revision = ExecutionRevision::from_scheduled(&desired)
        .assured("the changed processor has a complete execution revision");
    runtime
        .swap_scheduled_nodes(
            &domain,
            desired_revision,
            &EntitySwapExecution {
                entities: vec![entity],
                reassignments: Vec::new(),
                dynamic_updates: Vec::new(),
                state_purges: BTreeMap::new(),
                gate_relays: Vec::new(),
                forced_recovery_relays: Vec::new(),
                stop_order: crate::registry::SwapStopOrder::default(),
                state_left_behind: crate::registry::StateLeftBehind::default(),
            },
        )
        .await
        .expect("entity swap must apply");

    let installed = runtime
        .inner
        .state_identities
        .get(&DomainNodeUnitRef::single(DomainNodeRef::node_in(
            domain,
            ModelKind::Deduplicator,
            ModelName::from(&processor),
        )))
        .and_then(|slot| {
            slot.load_full()
                .map(|assignment| assignment.identity.schema_fingerprint)
        });
    assert_eq!(
        installed,
        Some(SchemaFingerprint::from_digest([7; 32])),
        "an entity swap must reinstall the schedule's state schema fingerprints so persisted \
         runtime state is not stranded under the pre-swap fingerprint"
    );
}

/// A dynamic update installs its revision in place, and announces it to the waits on what the
/// installed revision commits, exactly once, as every other installation does.
#[nervix_primitives::test]
async fn a_dynamic_update_announces_the_revision_it_installs() {
    let runtime = Runtime::default();
    let domain = domain("default");
    runtime.sync_domains(&BTreeMap::from([(
        domain.clone(),
        DomainState {
            labels: nervix_models::EntityLabels::default(),
            id: domain.clone(),
            config: DomainConfig {
                pace: DomainPace::Unpaced,
            },
            status: DomainStatus::Running,
            start_version: 1,
            last_start: nervix_models::DomainStartPoint::Resume,
            clock: None,
            stop: None,
        },
    )]));
    let revision = test_topology_revision(&domain, nervix_models::PartitionTopology::default());
    install_test_domain_revision(
        &runtime,
        &domain,
        revision.clone(),
        DomainRoutingSnapshot::default(),
    );
    let mut installed = runtime
        .installed_revisions(&domain)
        .assured("the synced domain keeps its announcements");
    let announced = *installed.borrow_and_update();

    runtime
        .apply_dynamic_schedule_update(&domain, revision, &[])
        .await
        .assured("a dynamic update applies to the installed execution");

    assert_eq!(
        Some(*installed.borrow_and_update()),
        announced.checked_add(1),
        "the dynamic update announces the revision it installs once"
    );
}
