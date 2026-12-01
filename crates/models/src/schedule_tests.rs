use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain};
use nonzero_ext::nonzero;

use crate::{
    AckMode, BranchKeyFingerprint, ClusterNodeName, ClusterSchedule, CommandExecutionReference,
    CreateIngestor, CreateJunction, CreateRelay, CreateSchema, DomainName, DomainSchedule,
    EndpointIngestMode, FlushPolicy, GeneralErrorPolicy, HttpEndpointIngestor, HttpIngestor,
    IngestQuiesceMode, IngestorEntity, Model, NodeParametrization, OwnershipStateComponent,
    ParseAsType, ProcessorInputs, ProcessorOutput, ProcessorOutputs, RelayParametrization,
    ResolvedParametrization, ScheduledNode, SchemaField, SchemaFingerprint, SyslogIngestMode,
    SyslogIngestor, SyslogListenerIngestor, Unit, WasmStateResetReason, WasmStateResetScope,
};

#[test]
fn execution_unit_has_bounded_native_and_archived_storage() {
    assert_eq!(std::mem::size_of::<Unit>(), 8);
    assert_eq!(std::mem::size_of::<rkyv::Archived<Unit>>(), 8);
    assert_eq!(std::mem::align_of::<rkyv::Archived<Unit>>(), 4);
}

#[test]
fn execution_units_preserve_order_and_round_trip_every_boundary() {
    let mut units = vec![Unit::SINGLE, Unit::partition(0), Unit::partition(u32::MAX)];
    for index in [
        0,
        1,
        u64::from(u32::MAX),
        u64::from(u32::MAX) + 1,
        Unit::MAX_INSTANCE_INDEX,
    ] {
        let unit = Unit::try_instance(index).assured("the selected index is within the unit range");
        assert_eq!(unit.kind(), crate::UnitKind::Instance(index));
        units.push(unit);
    }
    assert!(units.windows(2).all(|pair| pair[0] < pair[1]));
    for unit in units {
        let json = serde_json::to_vec(&unit).assured("a unit has a JSON representation");
        assert_eq!(
            serde_json::from_slice::<Unit>(&json).assured("a unit decodes"),
            unit
        );
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&unit).assured("a unit archives");
        assert_eq!(bytes.len(), 8);
        assert_eq!(
            rkyv::from_bytes::<Unit, rkyv::rancor::Error>(&bytes).assured("a unit decodes"),
            unit
        );
    }
}

#[test]
fn execution_unit_range_contains_every_addressable_vector_position() {
    let largest_position =
        u64::try_from(isize::MAX).assured("supported targets have at most 64-bit pointers");
    assert!(largest_position <= Unit::MAX_INSTANCE_INDEX);
    assert!(Unit::try_instance(largest_position).is_ok());
    let outside = Unit::MAX_INSTANCE_INDEX
        .checked_add(1)
        .assured("the unit rank reserves kind values");
    assert!(matches!(Unit::try_instance(outside), Err(cause) if cause.index == outside));
    let json =
        serde_json::to_vec(&crate::UnitKind::Instance(outside)).assured("a boundary input encodes");
    assert!(serde_json::from_slice::<Unit>(&json).is_err());
}

#[test]
fn bolero_scheduled_units_round_trip_through_current_storage_shape() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(128)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
            // The generator links the vocabulary library; this unit test is a separate crate
            // instance. Read the generated current value into this instance before varying it.
            let generated = arbitrary.scheduled_node();
            let generated = rkyv::to_bytes::<rkyv::rancor::Error>(&generated)
                .assured("the generated current node archives");
            let mut node = rkyv::from_bytes::<ScheduledNode, rkyv::rancor::Error>(&generated)
                .assured("the generated current node reads in the tested crate instance");
            assert!(
                node.units_match_declaration(&[]),
                "the generator must construct the node's declared current units"
            );
            for placement in node.units.values_mut() {
                let owner = named::<ClusterNodeName>(if arbitrary.entropy().flag() {
                    "node-a"
                } else {
                    "node-b"
                });
                placement.primary_node = Some(owner.clone());
                placement.assigned_nodes = vec![owner.clone()];
                if let Some(transition) = placement.ownership_transition.as_mut() {
                    transition.destination = owner;
                }
            }
            let schedule = DomainSchedule::new(domain("prod"), [node], Vec::new())
                .with_partition_epochs(generated_partition_epochs(&mut arbitrary));
            let archived = rkyv::to_bytes::<rkyv::rancor::Error>(&schedule)
                .expect("a current schedule archives");
            let decoded = rkyv::from_bytes::<DomainSchedule, rkyv::rancor::Error>(&archived)
                .expect("a current schedule reads from its archive");
            assert_eq!(decoded, schedule);
        });
}

/// A branch's partition count of one to sixteen partitions, the boundaries included.
fn generated_partitions(arbitrary: &mut Arbitrary<'_>) -> crate::ResolvedParametrizerPartitions {
    let count = arbitrary.entropy().boundary_biased(1..=16);
    let count = u16::try_from(count).assured("a count of at most sixteen fits u16");
    crate::ResolvedParametrizerPartitions::Direct(
        std::num::NonZeroU16::new(count).assured("the generated count is at least one"),
    )
}

/// The partition epochs of up to two branches: each in a later epoch, settled or in a transition
/// from another count.
fn generated_partition_epochs(
    arbitrary: &mut Arbitrary<'_>,
) -> std::collections::BTreeMap<crate::ParametrizerName, crate::ParametrizerPartitionEpoch> {
    let mut epochs = std::collections::BTreeMap::new();
    for name in ["by_tenant", "by_region"] {
        if !arbitrary.entropy().flag() {
            continue;
        }
        let number = arbitrary.entropy().boundary_biased(2..=u64::MAX);
        let number = crate::PartitionEpochNumber::new(
            std::num::NonZeroU64::new(number).assured("the generated epoch is at least two"),
        );
        let partitions = generated_partitions(arbitrary);
        let transition = if arbitrary.entropy().flag() {
            Some(crate::PartitionTransition {
                previous: generated_partitions(arbitrary),
            })
        } else {
            None
        };
        epochs.insert(
            named::<crate::ParametrizerName>(name),
            crate::ParametrizerPartitionEpoch {
                number,
                partitions,
                transition,
            },
        );
    }
    epochs
}

fn named<N>(raw: &str) -> N
where
    N: for<'a> TryFrom<&'a str>,
    for<'a> <N as TryFrom<&'a str>>::Error: std::fmt::Debug,
{
    N::try_from(raw).expect("valid name")
}

fn domain(raw: &str) -> DomainName {
    DomainName::try_from(raw).expect("valid domain")
}

#[test]
fn cluster_schedule_returns_matching_domain() {
    let alpha = DomainSchedule::new(domain("alpha"), Vec::new(), Vec::new());
    let beta = DomainSchedule::new(domain("beta"), Vec::new(), Vec::new());
    let schedule = ClusterSchedule::from_iter([alpha.clone(), beta]);

    assert_eq!(schedule.domain(&domain("alpha")), Some(&alpha));
    assert_eq!(schedule.domain(&domain("gamma")), None);
}

#[test]
fn scheduled_node_assignment_checks_exact_node_id() {
    let node = ScheduledNode::new(
        Model::Schema(CreateSchema {
            labels: Default::default(),
            name: named("orders"),
            fields: vec![SchemaField {
                name: named("tenant"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            }],
        }),
        SchemaFingerprint::from_digest([1; 32]),
    )
    .with_resolved_parametrization(Some(ResolvedParametrization::unparametrized()))
    .placed_on(
        Some(named::<ClusterNodeName>("node-a")),
        vec![named::<ClusterNodeName>("node-a")],
    );

    assert!(node.is_assigned_to(&named::<ClusterNodeName>("node-a")));
    assert!(!node.is_assigned_to(&named::<ClusterNodeName>("node-b")));
    assert!(
        !node
            .clone()
            .placed_on(Some(named::<ClusterNodeName>("node-a")), Vec::new())
            .is_assigned_to(&named::<ClusterNodeName>("node-a"))
    );
}

#[test]
fn scheduled_node_single_assignment_only_when_exactly_one_node_is_present() {
    let node = ScheduledNode::new(
        Model::Schema(CreateSchema {
            labels: Default::default(),
            name: named("orders"),
            fields: vec![SchemaField {
                name: named("tenant"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            }],
        }),
        SchemaFingerprint::from_digest([1; 32]),
    )
    .placed_on(
        Some(named::<ClusterNodeName>("node-a")),
        vec![named::<ClusterNodeName>("node-a")],
    );

    assert_eq!(node.assigned_single_node(), Some(&named("node-a")));
    assert_eq!(
        node.clone()
            .placed_on(
                Some(named::<ClusterNodeName>("node-a")),
                vec![
                    named::<ClusterNodeName>("node-a"),
                    named::<ClusterNodeName>("node-b")
                ]
            )
            .assigned_single_node(),
        None
    );
    assert_eq!(
        node.placed_on(Some(named::<ClusterNodeName>("node-a")), Vec::new())
            .assigned_single_node(),
        None
    );
}

#[test]
fn scheduled_node_exposes_primary_and_replicas() {
    let node = ScheduledNode::new(
        Model::Schema(CreateSchema {
            labels: Default::default(),
            name: named("orders"),
            fields: vec![SchemaField {
                name: named("tenant"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            }],
        }),
        SchemaFingerprint::from_digest([1; 32]),
    )
    .placed_on(
        Some(named::<ClusterNodeName>("node-a")),
        vec![
            named::<ClusterNodeName>("node-a"),
            named::<ClusterNodeName>("node-b"),
            named::<ClusterNodeName>("node-c"),
        ],
    );

    assert_eq!(node.primary_node(), Some(&named("node-a")));
    assert_eq!(
        node.replica_nodes(),
        vec![&named("node-b"), &named("node-c")]
    );
    assert!(node.is_primary_on(&named::<ClusterNodeName>("node-a")));
    assert!(!node.is_primary_on(&named::<ClusterNodeName>("node-b")));
}

#[test]
fn scheduled_node_execution_uses_primary_except_for_server_listener_ingestors() {
    let replicated_junction = ScheduledNode::new(
        Model::Junction(CreateJunction {
            labels: Default::default(),
            name: named("orders_merge"),
            from: ProcessorInputs::new(
                vec![named("orders_in_a"), named("orders_in_b")],
                Vec::new(),
            ),
            output_routes: ProcessorOutputs::new(vec![ProcessorOutput::with_flush_policy(
                named("orders_out"),
                FlushPolicy::Each {
                    interval: "100ms".to_string(),
                    max_batch_size: "1MiB".to_string(),
                },
            )]),
            parametrized_by: NodeParametrization::unparametrized(),
            mode: AckMode::Attached,
            filter_where: None,
            materialized_state: Vec::new(),
        }),
        SchemaFingerprint::from_digest([1; 32]),
    )
    .placed_on(
        Some(named::<ClusterNodeName>("node-a")),
        vec![
            named::<ClusterNodeName>("node-a"),
            named::<ClusterNodeName>("node-b"),
        ],
    );
    let endpoint_ingestor = ScheduledNode::new(
        Model::Ingestor(CreateIngestor {
            labels: Default::default(),
            name: named("orders_http"),
            output_routes: ProcessorOutputs::new(vec![ProcessorOutput::with_flush_policy(
                named("orders_out"),
                FlushPolicy::Each {
                    interval: "100ms".to_string(),
                    max_batch_size: "1MiB".to_string(),
                },
            )]),
            input: crate::IngestorInput::Transport(crate::TransportIngestorInput {
                source: IngestorEntity::Http(HttpIngestor::Endpoint(HttpEndpointIngestor {
                    endpoint: named("public_http"),
                    mode: EndpointIngestMode::NoAck,
                    quiesce: IngestQuiesceMode::EndpointBuffer {
                        max_size: "1MiB".to_string(),
                        response: crate::EndpointPauseResponse::Immediate,
                    },
                })),
                codec: named("codec"),
            }),
            timestamp_source: None,
            general_error_policy: GeneralErrorPolicy::Log,

            filter_where: None,
        }),
        SchemaFingerprint::from_digest([1; 32]),
    )
    .placed_on(
        Some(named::<ClusterNodeName>("node-a")),
        vec![
            named::<ClusterNodeName>("node-a"),
            named::<ClusterNodeName>("node-b"),
        ],
    );
    let syslog_ingestor = ScheduledNode::new(
        Model::Ingestor(CreateIngestor {
            labels: Default::default(),
            name: named("orders_syslog"),
            output_routes: ProcessorOutputs::new(vec![ProcessorOutput::with_flush_policy(
                named("orders_out"),
                FlushPolicy::Each {
                    interval: "100ms".to_string(),
                    max_batch_size: "1MiB".to_string(),
                },
            )]),
            input: crate::IngestorInput::Transport(crate::TransportIngestorInput {
                source: IngestorEntity::Syslog(SyslogIngestor::Listener(SyslogListenerIngestor {
                    client: named("syslog_listener"),
                    mode: SyslogIngestMode::NoAck,
                    rate_limits: crate::RateLimits::NONE,
                    quiesce: IngestQuiesceMode::Suspend,
                })),
                codec: named("codec"),
            }),
            timestamp_source: None,
            general_error_policy: GeneralErrorPolicy::Log,
            filter_where: None,
        }),
        SchemaFingerprint::from_digest([1; 32]),
    )
    .placed_on(
        Some(named::<ClusterNodeName>("node-a")),
        vec![
            named::<ClusterNodeName>("node-a"),
            named::<ClusterNodeName>("node-b"),
        ],
    );

    let both_nodes = [
        named::<ClusterNodeName>("node-a"),
        named::<ClusterNodeName>("node-b"),
    ];
    let unprimaried_junction = replicated_junction
        .clone()
        .placed_on(None, both_nodes.to_vec());
    let unplaced_junction = replicated_junction.clone().placed_on(None, Vec::new());

    assert_eq!(replicated_junction.execution_node(), Some(&named("node-a")));
    assert!(replicated_junction.executes_on(&named::<ClusterNodeName>("node-a")));
    assert!(!replicated_junction.executes_on(&named::<ClusterNodeName>("node-b")));
    assert_eq!(
        replicated_junction.execution_nodes(),
        [named::<ClusterNodeName>("node-a")]
    );

    assert!(unprimaried_junction.executes_on(&named::<ClusterNodeName>("node-a")));
    assert!(unprimaried_junction.executes_on(&named::<ClusterNodeName>("node-b")));
    assert_eq!(unprimaried_junction.execution_nodes(), both_nodes);
    assert!(unplaced_junction.execution_nodes().is_empty());

    assert_eq!(endpoint_ingestor.execution_node(), None);
    assert!(endpoint_ingestor.executes_on(&named::<ClusterNodeName>("node-a")));
    assert!(endpoint_ingestor.executes_on(&named::<ClusterNodeName>("node-b")));
    assert_eq!(endpoint_ingestor.execution_nodes(), both_nodes);

    assert_eq!(syslog_ingestor.execution_node(), None);
    assert!(syslog_ingestor.executes_on(&named::<ClusterNodeName>("node-a")));
    assert!(syslog_ingestor.executes_on(&named::<ClusterNodeName>("node-b")));
    assert_eq!(syslog_ingestor.execution_nodes(), both_nodes);
}

fn placed_schema(raw: &str, primary: &str, assigned: &[&str]) -> ScheduledNode {
    let assigned = assigned
        .iter()
        .map(|node| named::<ClusterNodeName>(node))
        .collect();
    ScheduledNode::new(
        Model::Schema(CreateSchema {
            labels: Default::default(),
            name: named(raw),
            fields: Vec::new(),
        }),
        SchemaFingerprint::from_digest([1; 32]),
    )
    .placed_on(Some(named(primary)), assigned)
}

#[test]
fn a_domain_schedule_names_the_units_a_node_is_the_primary_of_in_schedule_order() {
    let schedule = DomainSchedule::new(
        domain("alpha"),
        vec![
            placed_schema("orders", "node-b", &["node-b", "node-a"]),
            placed_schema("payments", "node-a", &["node-a", "node-b"]),
            placed_schema("refunds", "node-b", &["node-b"]),
        ],
        Vec::new(),
    );

    let primaries = schedule.primary_units_on(&named("node-b"));
    let names = primaries
        .iter()
        .map(|unit| (unit.node.identifier.as_str(), unit.unit))
        .collect::<Vec<_>>();
    assert_eq!(
        names,
        vec![("orders", Unit::SINGLE), ("refunds", Unit::SINGLE)]
    );
    assert!(schedule.primary_units_on(&named("node-c")).is_empty());
}

#[test]
fn a_domain_schedule_names_where_it_places_the_owner_of_each_unit_a_gate_holds() {
    let schedule = DomainSchedule::new(
        domain("prod"),
        [
            placed_schema("owned", "node-a", &["node-a", "node-b"]),
            placed_schema("other", "node-b", &["node-b"]),
        ],
        Vec::new(),
    );
    let member = |raw: &str| {
        crate::NodeUnitRef::new(
            crate::NodeRef::new(crate::ModelKind::Schema, named(raw)),
            Unit::SINGLE,
        )
    };
    let owner = |raw: &str| Some(named::<ClusterNodeName>(raw));

    assert_eq!(
        schedule.unit_owners(&crate::EntityGateTargets::Units(vec![
            member("owned"),
            member("unscheduled"),
        ])),
        std::collections::BTreeMap::from([(member("owned"), owner("node-a"))]),
        "a unit the schedule does not schedule has no entry"
    );
    assert_eq!(
        schedule.unit_owners(&crate::EntityGateTargets::Entities(vec![
            member("owned").node,
            member("other").node,
            member("unscheduled").node,
        ])),
        std::collections::BTreeMap::from([
            (member("other"), owner("node-b")),
            (member("owned"), owner("node-a")),
        ]),
        "an entity stands for every unit it is scheduled as"
    );
    let mut unplaced = schedule;
    for node in unplaced.nodes.values_mut() {
        assert!(node.place_unit(Unit::SINGLE, None, Vec::new()));
    }
    assert_eq!(
        unplaced.unit_owners(&crate::EntityGateTargets::Units(vec![member("owned")])),
        std::collections::BTreeMap::from([(member("owned"), None)]),
        "a unit without an owner keeps its entry"
    );
}

#[test]
fn every_ownership_component_but_branch_aggregated_metrics_is_archived() {
    assert!(!OwnershipStateComponent::BranchAggregated.is_archived());
    for component in [
        OwnershipStateComponent::BranchLifecycle,
        OwnershipStateComponent::Deduplicator,
        OwnershipStateComponent::KafkaOffsets,
        OwnershipStateComponent::MaterializedRelay,
        OwnershipStateComponent::WasmProcessor,
        OwnershipStateComponent::WindowProcessor,
    ] {
        assert!(component.is_archived(), "{component:?}");
    }
}

#[test]
fn a_relay_scheduled_as_partitions_takes_no_guest_state_lifetime_or_reset() {
    let owner = named::<ClusterNodeName>("node-a");
    let mut relay = ScheduledNode::new(
        Model::Relay(CreateRelay {
            labels: Default::default(),
            name: named("tenant_events"),
            schema: named("event"),
            buffer: nonzero!(1usize),
            parametrization: RelayParametrization::unparametrized(),
            materialized_state: None,
        }),
        SchemaFingerprint::from_digest([1; 32]),
    )
    .placed_on(Some(owner.clone()), vec![owner.clone()]);
    let single = relay
        .units
        .shift_remove(&Unit::SINGLE)
        .expect("the fixture starts with one unit");
    relay.units.insert(Unit::partition(0), single.clone());
    relay.units.insert(Unit::partition(1), single);
    let before = relay.clone();

    // Failover and drain begin a new guest-state lifetime for every node they move, so these run
    // for each partition of a relay too, which holds no guest state of any unit.
    relay.begin_wasm_state_generation();
    relay.begin_wasm_branch_state_generation(BranchKeyFingerprint::new([7; 32]));
    let request = CommandExecutionReference::parse("reset-tenant-events")
        .expect("the reset reference must be valid");
    let published = relay.begin_wasm_state_reset(
        request.clone(),
        WasmStateResetScope::Unparametrized,
        WasmStateResetReason::Operator,
    );
    let completed = relay.complete_wasm_state_reset(&request);

    assert!(!published);
    assert!(!completed);
    assert_eq!(relay, before);
    assert_eq!(relay.wasm_state_generations(), None);
    assert_eq!(relay.wasm_state_reset(), None);
}
