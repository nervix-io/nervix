use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain};
use nonzero_ext::nonzero;

use crate::{
    AckMode, BranchKeyFingerprint, ClusterNodeIncarnation, ClusterNodeName, ClusterSchedule,
    CommandExecutionReference, CreateIngestor, CreateJunction, CreateRelay, CreateSchema,
    DomainName, DomainSchedule, DomainWrites, EndpointIngestMode, FlushPolicy,
    HttpEndpointIngestor, HttpIngestor, IngestQuiesceMode, IngestorEntity, Model, ModelKind,
    MoveId, MoveKind, MovePhase, MoveRecord, NodeParametrization, NodeRef, NodeRun, NodeSchedule,
    NodeUnitRef, PlacementGroup, ProcessorInputs, ProcessorOutput, ProcessorOutputs,
    RelayParametrization, ResolvedParametrization, ScheduledDomain, ScheduledNode,
    SchemaFingerprint, SyslogIngestMode, SyslogIngestor, SyslogListenerIngestor, Unit, UnitMove,
    UnitRecord, WasmStateResetReason, WasmStateResetScope,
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
fn only_a_partition_has_a_partition_number() {
    for index in [0, 7, u32::MAX] {
        assert_eq!(Unit::partition(index).partition_index(), Some(index));
    }
    assert_eq!(Unit::SINGLE.partition_index(), None);
    for index in [0, 7] {
        let instance = Unit::try_instance(index).assured("the index is within the unit range");
        assert_eq!(instance.partition_index(), None);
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

/// A generated value as this crate instance reads it. The generator links the vocabulary library,
/// and this unit test is a separate crate instance.
fn in_this_instance<G, T>(generated: &G) -> T
where
    G: for<'a> rkyv::Serialize<
            rkyv::api::high::HighSerializer<
                rkyv::util::AlignedVec,
                rkyv::ser::allocator::ArenaHandle<'a>,
                rkyv::rancor::Error,
            >,
        >,
    T: rkyv::Archive,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>>
        + rkyv::Deserialize<T, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
{
    let archived = rkyv::to_bytes::<rkyv::rancor::Error>(generated)
        .assured("the generated current value archives");
    rkyv::from_bytes::<T, rkyv::rancor::Error>(&archived)
        .assured("the generated current value reads in the tested crate instance")
}

/// A generated node and where its units run, as this crate instance reads them.
fn generated_node(arbitrary: &mut Arbitrary<'_>) -> NodeSchedule {
    let generated = arbitrary.scheduled_node();
    let node: ScheduledNode = in_this_instance(&generated.node);
    let mut placement = crate::NodePlacement::default();
    for (unit, scheduled) in &generated.placement.units {
        placement
            .units
            .insert(in_this_instance(unit), in_this_instance(scheduled));
    }
    NodeSchedule { node, placement }
}

/// A generated domain of up to three nodes, a placement group of any of their units and partition
/// epochs.
fn generated_domain(arbitrary: &mut Arbitrary<'_>, name: &DomainName) -> ScheduledDomain {
    let mut nodes = Vec::new();
    for _ in 0..arbitrary.entropy().count(3) {
        nodes.push(generated_node(arbitrary));
    }
    let mut scheduled = ScheduledDomain::new(name.clone(), nodes, Vec::new());
    let mut members = Vec::new();
    for (unit, _) in scheduled.placement.units() {
        if arbitrary.entropy().flag() {
            members.push(unit);
        }
    }
    scheduled
        .schedule
        .placement_groups
        .push(PlacementGroup { members });
    scheduled.with_partition_epochs(generated_partition_epochs(arbitrary))
}

#[test]
fn bolero_scheduled_units_round_trip_through_current_storage_shape() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(128)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
            let NodeSchedule {
                node,
                mut placement,
            } = generated_node(&mut arbitrary);
            let declared = NodeSchedule {
                node: node.clone(),
                placement: placement.clone(),
            };
            assert!(
                declared.placed().units_match_declaration(&[]),
                "the generator must construct the node's declared current units"
            );
            for unit in placement.units.values_mut() {
                let owner = named::<ClusterNodeName>(if arbitrary.entropy().flag() {
                    "node-a"
                } else {
                    "node-b"
                });
                unit.primary_node = Some(owner.clone());
                unit.assigned_nodes = vec![owner.clone()];
                if let Some(transition) = unit.ownership_transition.as_mut() {
                    transition.destination = owner;
                }
            }
            let schedule = DomainSchedule::new(domain("prod"), [node], Vec::new())
                .with_partition_epochs(generated_partition_epochs(&mut arbitrary));
            let decoded: DomainSchedule = in_this_instance(&schedule);
            assert_eq!(decoded, schedule);
            for (unit, scheduled) in &placement.units {
                let decoded_unit: Unit = in_this_instance(unit);
                assert_eq!(decoded_unit, *unit);
                let moving = if arbitrary.entropy().flag() {
                    Some(in_this_instance(&arbitrary.recorded_move()))
                } else {
                    None
                };
                let record = UnitRecord {
                    owner_revision: arbitrary.entropy().any_u64(),
                    generation: in_this_instance(&arbitrary.record_generation()),
                    actual: scheduled.clone(),
                    moving,
                };
                let decoded: UnitRecord = in_this_instance(&record);
                assert_eq!(decoded, record);
            }
        });
}

#[test]
fn bolero_domain_writes_turn_one_domain_into_another_and_name_nothing_else() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(512)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
            let name = domain("prod");
            let before = if arbitrary.entropy().flag() {
                Some(generated_domain(&mut arbitrary, &name))
            } else {
                None
            };
            let after = match arbitrary.entropy().byte() % 4 {
                0 => None,
                1 => before.clone(),
                // A change that moves one unit and leaves the Models as they are.
                2 => {
                    let mut moved = before.clone();
                    if let Some(moved) = &mut moved {
                        let units = moved
                            .placement
                            .units()
                            .map(|(unit, _)| unit)
                            .collect::<Vec<_>>();
                        if let Some(count) = std::num::NonZeroUsize::new(units.len()) {
                            let chosen = arbitrary.entropy().index(count);
                            let unit = moved
                                .placement
                                .unit_mut(&units[chosen])
                                .verified("the unit was listed by the same placement");
                            unit.primary_node = Some(named("node-c"));
                        }
                    }
                    moved
                }
                _ => Some(generated_domain(&mut arbitrary, &name)),
            };

            let writes = DomainWrites::between(before.as_ref(), after.as_ref());

            assert_eq!(writes.applied_to(before.as_ref()), after);
            assert_eq!(writes.is_empty(), before == after);
            let restored: DomainWrites = in_this_instance(&writes);
            assert_eq!(restored, writes);
            // A unit both domains place alike is named by no write.
            if let (Some(before), Some(after)) = (&before, &after) {
                for (unit, placed) in before.placement.units() {
                    if after.placement.unit(&unit) == Some(placed) {
                        assert!(!writes.units.contains_key(&unit), "{unit:?}");
                    }
                }
            }

            let whole = DomainWrites::between(None, before.as_ref());
            assert_eq!(
                whole.applied_to(None),
                before,
                "the writes that create a domain hold the whole of it"
            );
        });
}

#[test]
fn a_node_is_defined_otherwise_by_anything_but_its_labels() {
    let before = ScheduledDomain::new(
        domain("alpha"),
        vec![
            placed_relay("labelled", "node-a", &["node-a"]),
            placed_relay("resolved", "node-a", &["node-a"]),
            placed_relay("dropped", "node-a", &["node-a"]),
        ],
        Vec::new(),
    )
    .schedule;
    let relay = |raw: &str| NodeRef::new(ModelKind::Relay, named::<crate::ModelName>(raw));
    let mut after = before.clone();
    let labelled = after
        .nodes
        .get_mut(&relay("labelled"))
        .verified("the fixture declares this relay");
    *labelled.config.labels_mut() =
        serde_json::from_value(serde_json::json!({ "owner": "platform" }))
            .assured("the label is one valid key");
    after
        .nodes
        .get_mut(&relay("resolved"))
        .verified("the fixture declares this relay")
        .resolved_parametrization = Some(crate::ResolvedParametrization::unparametrized());
    after.nodes.shift_remove(&relay("dropped"));
    let created = placed_relay("created", "node-a", &["node-a"]).node;
    after.nodes.insert(created.identity(), created);

    assert_eq!(
        before
            .nodes_defined_otherwise_than(&after)
            .into_iter()
            .cloned()
            .collect::<Vec<_>>(),
        [relay("created"), relay("dropped"), relay("resolved")]
    );
    assert!(before.nodes_defined_otherwise_than(&before).is_empty());
}

/// A parametrizer's partition count of one to sixteen partitions, the boundaries included.
fn generated_partitions(arbitrary: &mut Arbitrary<'_>) -> crate::ResolvedParametrizerPartitions {
    let count = arbitrary.entropy().boundary_biased(1..=16);
    let count = u16::try_from(count).assured("a count of at most sixteen fits u16");
    crate::ResolvedParametrizerPartitions::Direct(
        std::num::NonZeroU16::new(count).assured("the generated count is at least one"),
    )
}

/// The partition epochs of up to two parametrizers: each in a later epoch, settled or in a
/// transition from another count.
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
    let alpha = ScheduledDomain::new(domain("alpha"), Vec::new(), Vec::new());
    let beta = ScheduledDomain::new(domain("beta"), Vec::new(), Vec::new());
    let schedule = ClusterSchedule::from_iter([alpha.clone(), beta]);

    assert_eq!(schedule.domain(&domain("alpha")), Some(&alpha));
    assert_eq!(schedule.domain(&domain("gamma")), None);
}

#[test]
fn a_node_is_assigned_only_to_the_nodes_its_units_name() {
    let node = placed_relay("orders", "node-a", &["node-a"]);

    assert!(node.placement.is_assigned_to(&named("node-a")));
    assert!(!node.placement.is_assigned_to(&named("node-b")));
    assert!(
        !node
            .placed_on(Some(named("node-a")), Vec::new())
            .placement
            .is_assigned_to(&named("node-a"))
    );
}

/// A listener's units run on each of several nodes, so no single one executes them. They wait for
/// none either.
#[test]
fn a_domain_has_an_unassigned_unit_only_while_no_node_has_it() {
    let orders = placed_relay("orders", "node-a", &["node-a"]);
    let on_several = orders
        .clone()
        .placed_on(None, vec![named("node-a"), named("node-b")]);
    let waiting = orders.clone().placed_on(None, Vec::new());
    let beside_another = |orders: NodeSchedule| {
        ScheduledDomain::new(
            domain("alpha"),
            vec![orders, placed_relay("payments", "node-b", &["node-b"])],
            Vec::new(),
        )
        .placement
    };

    assert!(!beside_another(orders).has_unassigned_unit());
    assert!(!beside_another(on_several).has_unassigned_unit());
    assert!(beside_another(waiting).has_unassigned_unit());
}

#[test]
fn a_node_has_a_single_assignment_only_when_exactly_one_node_is_present() {
    let node = placed_relay("orders", "node-a", &["node-a"]);

    assert_eq!(
        node.placement.assigned_single_node(),
        Some(&named("node-a"))
    );
    assert_eq!(
        node.clone()
            .placed_on(
                Some(named("node-a")),
                vec![named("node-a"), named("node-b")]
            )
            .placement
            .assigned_single_node(),
        None
    );
    assert_eq!(
        node.placed_on(Some(named("node-a")), Vec::new())
            .placement
            .assigned_single_node(),
        None
    );
}

#[test]
fn a_node_exposes_its_primary_and_replicas() {
    let node = placed_relay("orders", "node-a", &["node-a", "node-b", "node-c"]);

    assert_eq!(node.placement.primary_node(), Some(&named("node-a")));
    assert_eq!(
        node.placement.replica_nodes(),
        vec![&named("node-b"), &named("node-c")]
    );
    assert!(node.placement.is_primary_on(&named("node-a")));
    assert!(!node.placement.is_primary_on(&named("node-b")));
}

#[test]
fn a_model_nothing_schedules_has_no_units() {
    let schema = NodeSchedule::new(
        Model::Schema(CreateSchema {
            labels: Default::default(),
            name: named("orders"),
            fields: Vec::new(),
        }),
        SchemaFingerprint::from_digest([1; 32]),
    )
    .with_resolved_parametrization(Some(ResolvedParametrization::unparametrized()))
    .placed_on(Some(named("node-a")), vec![named("node-a")]);
    let identity = schema.identity();
    let scheduled = ScheduledDomain::new(domain("alpha"), [schema], Vec::new());

    assert!(scheduled.schedule.nodes.contains_key(&identity));
    assert!(scheduled.placement.of(&identity).units.is_empty());
    assert_eq!(scheduled.placement.units().count(), 0);
}

#[test]
fn scheduled_node_execution_uses_primary_except_for_server_listener_ingestors() {
    let replicated_junction = NodeSchedule::new(
        Model::Junction(CreateJunction {
            labels: Default::default(),
            memory_request: None,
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
            error_arms: crate::ErrorArms::NONE,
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
    let endpoint_ingestor = NodeSchedule::new(
        Model::Ingestor(CreateIngestor {
            labels: Default::default(),
            memory_request: None,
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
            error_arms: crate::ErrorArms::NONE,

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
    let syslog_ingestor = NodeSchedule::new(
        Model::Ingestor(CreateIngestor {
            labels: Default::default(),
            memory_request: None,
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
            error_arms: crate::ErrorArms::NONE,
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

    assert_eq!(
        replicated_junction.placed().execution_node(),
        Some(&named("node-a"))
    );
    assert!(
        replicated_junction
            .placed()
            .executes_on(&named::<ClusterNodeName>("node-a"))
    );
    assert!(
        !replicated_junction
            .placed()
            .executes_on(&named::<ClusterNodeName>("node-b"))
    );
    assert_eq!(
        replicated_junction.placed().execution_nodes(),
        [named::<ClusterNodeName>("node-a")]
    );

    assert!(
        unprimaried_junction
            .placed()
            .executes_on(&named::<ClusterNodeName>("node-a"))
    );
    assert!(
        unprimaried_junction
            .placed()
            .executes_on(&named::<ClusterNodeName>("node-b"))
    );
    assert_eq!(unprimaried_junction.placed().execution_nodes(), both_nodes);
    assert!(unplaced_junction.placed().execution_nodes().is_empty());

    assert_eq!(endpoint_ingestor.placed().execution_node(), None);
    assert!(
        endpoint_ingestor
            .placed()
            .executes_on(&named::<ClusterNodeName>("node-a"))
    );
    assert!(
        endpoint_ingestor
            .placed()
            .executes_on(&named::<ClusterNodeName>("node-b"))
    );
    assert_eq!(endpoint_ingestor.placed().execution_nodes(), both_nodes);

    assert_eq!(syslog_ingestor.placed().execution_node(), None);
    assert!(
        syslog_ingestor
            .placed()
            .executes_on(&named::<ClusterNodeName>("node-a"))
    );
    assert!(
        syslog_ingestor
            .placed()
            .executes_on(&named::<ClusterNodeName>("node-b"))
    );
    assert_eq!(syslog_ingestor.placed().execution_nodes(), both_nodes);
}

fn placed_relay(raw: &str, primary: &str, assigned: &[&str]) -> NodeSchedule {
    let assigned = assigned
        .iter()
        .map(|node| named::<ClusterNodeName>(node))
        .collect();
    NodeSchedule::new(
        Model::Relay(CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: named(raw),
            schema: named("event"),
            buffer: nonzero!(1usize),
            parametrization: RelayParametrization::unparametrized(),
            materialized_state: None,
        }),
        SchemaFingerprint::from_digest([1; 32]),
    )
    .placed_on(Some(named(primary)), assigned)
}

/// One record of a key waits in a unit for another unit of the same node only while an external
/// topic decides which partition the key belongs to, and only where the node keeps state per key.
#[test]
fn units_wait_for_moved_keys_only_while_an_external_topic_moves_them() {
    use crate::{
        MaterializedRelayState, ParametrizerName, ParametrizerPartitionEpoch,
        ResolvedParametrizerPartitions::{Direct, Inherited},
    };

    let relay = |parametrization: RelayParametrization, state: Option<MaterializedRelayState>| {
        let resolved = match parametrization.parametrizer() {
            Some(parametrizer) => {
                let key = CreateSchema {
                    labels: Default::default(),
                    name: named("tenant_key"),
                    fields: Vec::new(),
                };
                ResolvedParametrization::parametrized(
                    parametrizer.clone(),
                    key,
                    Inherited(nonzero!(4u16)),
                )
            }
            None => ResolvedParametrization::Unparametrized,
        };
        let relay = Model::Relay(CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: named("profiles"),
            schema: named("event"),
            buffer: nonzero!(1usize),
            parametrization,
            materialized_state: state,
        });
        NodeSchedule::new(relay, SchemaFingerprint::from_digest([1; 32]))
            .with_resolved_parametrization(Some(resolved))
    };
    let waits = |relay: &NodeSchedule, epoch: Option<&ParametrizerPartitionEpoch>| {
        let mut epochs = std::collections::BTreeMap::new();
        if let Some(epoch) = epoch {
            epochs.insert(named::<ParametrizerName>("by_tenant"), epoch.clone());
        }
        let scheduled = ScheduledDomain::new(domain("alpha"), vec![relay.clone()], Vec::new())
            .with_partition_epochs(epochs);
        let node = scheduled
            .schedule
            .nodes
            .get(&relay.identity())
            .assured("the schedule holds the relay it was built from");
        scheduled.schedule.units_wait_for_moved_keys(node)
    };

    let by_tenant = || RelayParametrization::parametrized_by(named("by_tenant"));
    let materialized = relay(by_tenant(), Some(MaterializedRelayState::LastByTimestamp));
    let changed = |from, to| ParametrizerPartitionEpoch::changed(None, from, to);
    let [two, four] = [nonzero!(2u16), nonzero!(4u16)];
    let grown = changed(Inherited(two), Inherited(four));

    assert!(waits(&materialized, Some(&grown)));
    assert!(waits(
        &materialized,
        Some(&changed(Direct(two), Inherited(four)))
    ));
    assert!(waits(
        &materialized,
        Some(&changed(Inherited(two), Direct(four)))
    ));
    assert!(
        !waits(&materialized, Some(&changed(Direct(two), Direct(four)))),
        "a declared count sends every record of a key to one partition"
    );
    assert!(
        !waits(&materialized, Some(&grown.retired())),
        "every key lies in its partition again"
    );
    assert!(!waits(&materialized, None), "the count never changed");

    let plain = relay(by_tenant(), None);
    assert!(
        !waits(&plain, Some(&grown)),
        "a relay without records keeps nothing of a key"
    );
    let whole = relay(
        RelayParametrization::unparametrized(),
        Some(MaterializedRelayState::LastByTimestamp),
    );
    assert!(
        !waits(&whole, Some(&grown)),
        "unparametrized work has no key"
    );
}

#[test]
fn a_domain_names_the_units_a_node_is_the_primary_of_by_node() {
    let scheduled = ScheduledDomain::new(
        domain("alpha"),
        vec![
            placed_relay("refunds", "node-b", &["node-b"]),
            placed_relay("payments", "node-a", &["node-a", "node-b"]),
            placed_relay("orders", "node-b", &["node-b", "node-a"]),
        ],
        Vec::new(),
    );

    let primaries = scheduled.placement.primary_units_on(&named("node-b"));
    let names = primaries
        .iter()
        .map(|unit| (unit.node.identifier.as_str(), unit.unit))
        .collect::<Vec<_>>();
    assert_eq!(
        names,
        vec![("orders", Unit::SINGLE), ("refunds", Unit::SINGLE)]
    );
    assert!(
        scheduled
            .placement
            .primary_units_on(&named("node-c"))
            .is_empty()
    );
}

#[test]
fn a_group_runs_on_the_primary_of_its_first_member() {
    let scheduled = ScheduledDomain::new(
        domain("alpha"),
        vec![
            placed_relay("orders", "node-b", &["node-b"]),
            placed_relay("payments", "node-b", &["node-b"]),
        ],
        Vec::new(),
    );
    let mut members = scheduled
        .placement
        .units()
        .map(|(unit, _)| unit)
        .collect::<Vec<_>>();
    let group = PlacementGroup {
        members: members.clone(),
    };
    assert_eq!(
        scheduled.placement.group_primary(&group),
        Some(&named("node-b"))
    );
    members.clear();
    assert_eq!(
        scheduled
            .placement
            .group_primary(&PlacementGroup { members }),
        None
    );
}

#[test]
fn a_domain_names_the_owner_of_each_unit_a_gate_holds() {
    let mut scheduled = ScheduledDomain::new(
        domain("alpha"),
        vec![
            placed_relay("orders", "node-a", &["node-a", "node-b"]),
            placed_relay("payments", "node-b", &["node-b"]),
        ],
        Vec::new(),
    );
    let member = |raw: &str| {
        crate::NodeUnitRef::new(
            crate::NodeRef::new(crate::ModelKind::Relay, named::<crate::ModelName>(raw)),
            Unit::SINGLE,
        )
    };
    let owner = |raw: &str| Some(named::<ClusterNodeName>(raw));

    assert_eq!(
        scheduled
            .placement
            .unit_owners(&crate::EntityGateTargets::Units(vec![
                member("orders"),
                member("unscheduled"),
            ])),
        std::collections::BTreeMap::from([(member("orders"), owner("node-a"))]),
        "a unit the domain does not schedule has no entry"
    );
    assert_eq!(
        scheduled
            .placement
            .unit_owners(&crate::EntityGateTargets::Entities(vec![
                member("orders").node,
                member("payments").node,
                member("unscheduled").node,
            ])),
        std::collections::BTreeMap::from([
            (member("orders"), owner("node-a")),
            (member("payments"), owner("node-b")),
        ]),
        "an entity stands for every unit it is scheduled as"
    );
    scheduled
        .placement
        .of_mut(&member("orders").node)
        .assured("the fixture places the relay")
        .place_every_unit(None, Vec::new());
    assert_eq!(
        scheduled
            .placement
            .unit_owners(&crate::EntityGateTargets::Units(vec![member("orders")])),
        std::collections::BTreeMap::from([(member("orders"), None)]),
        "a unit without an owner keeps its entry"
    );
}

#[test]
fn a_relay_scheduled_as_partitions_takes_no_guest_state_lifetime_or_reset() {
    let mut relay = placed_relay("tenant_events", "node-a", &["node-a"])
        .with_units(&[Unit::partition(0), Unit::partition(1)])
        .placed_on(Some(named("node-a")), vec![named("node-a")]);
    let before = relay.clone();

    // Failover and drain begin a new guest-state lifetime for every node they move, so these run
    // for each partition of a relay too, which holds no guest state of any unit.
    relay.placement.begin_wasm_state_generation();
    relay
        .placement
        .begin_wasm_unit_state_generation(Unit::partition(0));
    let request = CommandExecutionReference::parse("reset-tenant-events")
        .expect("the reset reference must be valid");
    let published = relay.placement.begin_wasm_state_reset(
        request.clone(),
        WasmStateResetScope::Unparametrized,
        WasmStateResetReason::Operator,
        None,
    );
    let completed = relay.placement.complete_wasm_state_reset(&request);

    assert!(!published);
    assert!(!completed);
    assert_eq!(relay, before);
    assert_eq!(relay.placement.wasm_state_generations(), None);
    assert_eq!(relay.placement.wasm_state_reset(), None);
}

/// A move record finds whether a node takes part in it by the node's own units, whichever unit
/// comes first, and never by a unit of a node beside it in the order.
#[test]
fn a_move_record_finds_a_nodes_units_by_key() {
    let relay = |name: &str| NodeRef::new(ModelKind::Relay, named::<crate::ModelName>(name));
    let run = |node: &str| NodeRun {
        node: named(node),
        incarnation: ClusterNodeIncarnation::new(1),
    };
    let unit_move = UnitMove {
        id: MoveId::from_u128(1),
        kind: MoveKind::Planned,
        source: run("node-a"),
        destination: Some(run("node-b")),
        planned_against: None,
        origin: None,
    };
    let record = |units: &[NodeUnitRef]| MoveRecord {
        domain: domain("tenant"),
        phase: MovePhase::Preparing,
        begun_at: 1,
        units: units
            .iter()
            .map(|unit| (unit.clone(), unit_move.clone()))
            .collect(),
    };

    let partitioned = record(&[
        NodeUnitRef::new(relay("events"), Unit::partition(3)),
        NodeUnitRef::new(relay("events"), Unit::partition(7)),
        NodeUnitRef::new(relay("orders"), Unit::SINGLE),
    ]);
    assert!(partitioned.moves_node(&relay("events")));
    assert!(partitioned.moves_node(&relay("orders")));
    assert!(!partitioned.moves_node(&relay("audit")));
    assert!(!partitioned.moves_node(&relay("payments")));
    assert!(!partitioned.moves_node(&relay("zeta")));
    assert!(!record(&[]).moves_node(&relay("events")));
}

/// The write of a transaction's step is its planned writes and, beside them, the switch of the move
/// that carries its units; nothing else the plan did not name passes for it.
#[test]
fn a_steps_write_adds_only_switches_to_its_plan() {
    let relay = |name: &str| NodeRef::new(ModelKind::Relay, named::<crate::ModelName>(name));
    let unit = NodeUnitRef::new(relay("events"), Unit::SINGLE);
    let run = |node: &str| NodeRun {
        node: named(node),
        incarnation: ClusterNodeIncarnation::new(1),
    };
    let unit_move = UnitMove {
        id: MoveId::from_u128(1),
        kind: MoveKind::Planned,
        source: run("node-a"),
        destination: Some(run("node-b")),
        planned_against: None,
        origin: None,
    };
    let planned = DomainWrites {
        models: crate::ModelsWrite::Keep,
        units: std::collections::BTreeMap::from([(unit.clone(), crate::UnitWrite::Remove)]),
        moves: std::collections::BTreeMap::new(),
    };
    assert!(planned.switch_moves_beside(&planned));

    let with = |write: crate::MoveWrite| DomainWrites {
        moves: std::collections::BTreeMap::from([(unit.clone(), write)]),
        ..planned.clone()
    };
    assert!(
        with(crate::MoveWrite::Switch(Box::new(unit_move.clone()))).switch_moves_beside(&planned)
    );
    assert!(
        !with(crate::MoveWrite::Begin(Box::new(unit_move.clone()))).switch_moves_beside(&planned)
    );
    assert!(
        !with(crate::MoveWrite::End {
            id: unit_move.id,
            from: MovePhase::Preparing,
        })
        .switch_moves_beside(&planned)
    );

    let other_units = DomainWrites {
        units: std::collections::BTreeMap::new(),
        ..with(crate::MoveWrite::Switch(Box::new(unit_move.clone())))
    };
    assert!(!other_units.switch_moves_beside(&planned));
    let planned_switch = with(crate::MoveWrite::Switch(Box::new(unit_move)));
    assert!(planned_switch.switch_moves_beside(&planned_switch));
    assert!(!planned.switch_moves_beside(&planned_switch));
}
