//! Instance placement decisions exercised from semantic inputs.
//!
//! Layer: test harness.
//! - **Owns.** Pure graph, unit-group, placement and unit-layout invariants.
//! - **Depends on.** The production registry decisions and typed Model fixtures.
//! - **Must not know.** Runtime tasks, storage or connector drivers.

use std::collections::BTreeSet;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    ClientName, IngestQuiesceMode, IngestorEntity, IngestorInput, KafkaIngestor, KafkaOffsetMode,
    Model, ModelKind, NodeRef, NodeUnitRef, ParametrizerPartitions, PulsarIngestMode,
    PulsarIngestor, PulsarSubscription, PulsarSubscriptionOwnership, PulsarSubscriptionType,
    PulsarTopicIngestor, RateLimits,
};
use nonzero_ext::nonzero;

use super::*;
use crate::registry::{
    domain_state::DomainState, test_fixtures::*, unit_placement::UnitPlacementGroups,
};

#[test]
fn an_unaddressable_instance_count_is_refused_before_unit_materialization() {
    let mut source = ingestor_statement("source", "events", "json", "broker", &[]);
    let IngestorInput::Transport(input) = &mut source.input else {
        unreachable!("the fixture reads Kafka")
    };
    let IngestorEntity::Kafka(KafkaIngestor::Topic(input)) = &mut input.source else {
        unreachable!("the fixture reads Kafka")
    };
    input.instances = IngestorInstances::Count(NonZeroU64::MAX);
    let error = IngestorUnits::decide(&named("instances"), &source, &ModelIndex::default())
        .expect_err("a count whose unit entries are unaddressable is refused without allocation");
    assert!(matches!(
        error.current_context(),
        RegistryError::IngestorInstancing { .. }
    ));
    assert!(matches!(
        error.downcast_ref::<IngestorInstancingError>(),
        Some(IngestorInstancingError::UnaddressableCount { count })
            if *count == NonZeroU64::MAX
    ));
    assert!(
        error.contains::<std::alloc::LayoutError>()
            || error.contains::<std::num::TryFromIntError>()
    );
}

/// A Model reaches the registry whole, after an alteration of one part such as `SET OFFSET BY`, so
/// the registry refuses a transport-partition form beside choices its entity does not accept for
/// it, as the entity declares the requirement and naming it, before it resolves any route.
#[test]
fn a_transport_partition_form_beside_choices_its_entity_does_not_accept_is_refused() {
    let mut source = ingestor_statement("source", "events", "json", "broker", &["value"]);
    let IngestorInput::Transport(input) = &mut source.input else {
        unreachable!("the fixture reads Kafka")
    };
    let IngestorEntity::Kafka(KafkaIngestor::Topic(topic)) = &mut input.source else {
        unreachable!("the fixture reads Kafka")
    };
    assert!(matches!(
        topic.offset_mode,
        KafkaOffsetMode::ConsumerGroup { .. }
    ));
    topic.instances = IngestorInstances::PerTransportPartition;
    let declared = source
        .input
        .unmet_instancing()
        .assured("a consumer group leaves the declared requirement unmet");

    let error = IngestorUnits::decide(&named("instances"), &source, &ModelIndex::default())
        .expect_err("the declaration requires the domain's offsets for the form");
    assert!(matches!(
        error.current_context(),
        RegistryError::IngestorInstancing { .. }
    ));
    let Some(IngestorInstancingError::Requirement(unmet)) =
        error.downcast_ref::<IngestorInstancingError>()
    else {
        panic!("the refusal names the declared requirement: {error:?}");
    };
    assert_eq!(unmet, &declared);
    assert_eq!(
        unmet.to_string(),
        "KAFKA TOPIC ingestors write INSTANCES PER TRANSPORT PARTITION only with OFFSET BY \
         DOMAIN; the statement writes OFFSET BY CONSUMER GROUP START AT EARLIEST"
    );
}

/// A Model reaches the registry whole, after an alteration of one part such as `SET TYPE`, so the
/// registry refuses a count above one beside a Pulsar subscription type that reads through one
/// consumer, as the `PULSAR TOPIC` declaration requires and naming it, and keeps one instance beside
/// every type and every count beside a type more than one consumer reads.
#[test]
fn a_count_above_one_beside_a_type_its_entity_does_not_accept_is_refused() {
    for (kind, count, refused) in [
        (PulsarSubscriptionType::Shared, nonzero!(3u64), false),
        (PulsarSubscriptionType::KeyShared, nonzero!(3u64), false),
        (PulsarSubscriptionType::Failover, nonzero!(1u64), false),
        (PulsarSubscriptionType::Exclusive, nonzero!(1u64), false),
        (PulsarSubscriptionType::Failover, nonzero!(2u64), true),
        (PulsarSubscriptionType::Exclusive, nonzero!(3u64), true),
    ] {
        let mut source = ingestor_statement("source", "events", "json", "broker", &[]);
        let IngestorInput::Transport(input) = &mut source.input else {
            unreachable!("the fixture builds a transport ingestor")
        };
        input.source = IngestorEntity::Pulsar(PulsarIngestor::Topic(PulsarTopicIngestor {
            client: ClientName::parse("pulsar_main").assured("the fixture name is valid"),
            topic: named("orders"),
            subscription: PulsarSubscription {
                name: named("readers"),
                ownership: PulsarSubscriptionOwnership::Provisioned,
                kind,
            },
            instances: IngestorInstances::Count(count),
            mode: PulsarIngestMode::NoAck,
            rate_limits: RateLimits::NONE,
            quiesce: IngestQuiesceMode::Suspend,
        }));

        let decided = IngestorUnits::decide(&named("instances"), &source, &ModelIndex::default());
        if !refused {
            let units = decided.verified("this type reads this many instances");
            assert!(
                matches!(units, IngestorUnits::Instances(declared) if declared == count),
                "{kind} INSTANCES {count}: {units:?}"
            );
            continue;
        }
        let error = decided.expect_err("this type reads through one consumer");
        assert!(matches!(
            error.current_context(),
            RegistryError::IngestorInstancing { .. }
        ));
        let Some(IngestorInstancingError::Requirement(unmet)) =
            error.downcast_ref::<IngestorInstancingError>()
        else {
            panic!("the refusal names the declared requirement: {error:?}");
        };
        assert_eq!(
            unmet.to_string(),
            format!(
                "PULSAR TOPIC ingestors write INSTANCES {count} only with TYPE SHARED or \
                 KEY_SHARED; the statement writes TYPE {kind}"
            )
        );
    }
}

fn graph(instances: IngestorInstances, parametrized: bool) -> super::super::graph::ActiveGraph {
    let mut source = ingestor_statement(
        "source",
        "events",
        "json",
        "broker",
        if parametrized { &["value"] } else { &[] },
    );
    let IngestorInput::Transport(input) = &mut source.input else {
        unreachable!("the fixture reads Kafka")
    };
    let IngestorEntity::Kafka(KafkaIngestor::Topic(input)) = &mut input.source else {
        unreachable!("the fixture reads Kafka")
    };
    input.instances = instances;
    input.offset_mode = KafkaOffsetMode::Domain;
    let mut models = vec![
        wire_schema("event_wire"),
        schema("row"),
        codec("json", "row"),
        client_model("broker"),
        Model::Ingestor(source),
    ];
    if parametrized {
        let mut parametrizer = parametrizer_for_relay("events", "row");
        let Model::Parametrizer(declaration) = &mut parametrizer else {
            unreachable!("the fixture declares a parametrizer")
        };
        declaration.partitions = ParametrizerPartitions::Direct(nonzero!(4u16));
        models.extend([
            parametrizer,
            relay_parametrized_by_relay_parametrizer("events", "row"),
        ]);
    } else {
        models.push(relay("events", "row"));
    }
    DomainState::build(&named("instances"), &models.into_iter().collect())
        .expect("the source graph validates")
        .graph
}

#[test]
fn one_instance_exposes_its_single_execution_and_several_instances_keep_distinct_placements() {
    let owner = named::<nervix_models::ClusterNodeName>("node-1");
    let single_graph = graph(IngestorInstances::ONE, false);
    let mut schedule = single_graph
        .schedule_for_domain(
            &named("instances"),
            std::slice::from_ref(&owner),
            0,
            None,
            &crate::registry::uniform_records(std::slice::from_ref(&owner)),
        )
        .assured("the fixture topology resolves");
    let identity = NodeRef::new(ModelKind::Ingestor, named::<ModelName>("source"));
    let source = schedule
        .placement
        .of_mut(&identity)
        .expect("the source is scheduled");
    assert_eq!(
        source.units.keys().copied().collect::<Vec<_>>(),
        [Unit::FIRST_INSTANCE]
    );
    assert_eq!(source.assigned_single_node(), Some(&owner));
    assert_eq!(source.primary_node(), Some(&owner));
    assert_eq!(
        source.single_unit(),
        source.unit(Unit::FIRST_INSTANCE).unwrap()
    );
    source.single_unit_mut().primary_node = Some(named("node-2"));
    assert_eq!(
        source.sole_unit().unwrap().primary_node,
        Some(named("node-2"))
    );

    let multiple_graph = graph(IngestorInstances::Count(nonzero!(3u64)), false);
    let schedule = multiple_graph
        .schedule_for_domain(
            &named("instances"),
            std::slice::from_ref(&owner),
            0,
            None,
            &crate::registry::uniform_records(std::slice::from_ref(&owner)),
        )
        .assured("the fixture topology resolves");
    let source = schedule.placement.of(&identity);
    assert!(source.sole_unit().is_none());
    assert!(source.assigned_single_node().is_none());
    assert_eq!(source.units.len(), 3);
}

#[test]
fn independent_instances_spread_primaries_and_keep_their_own_replicas() {
    let graph = graph(IngestorInstances::Count(nonzero!(3u64)), false);
    let nodes = [named("node-1"), named("node-2"), named("node-3")];
    let schedule = graph
        .schedule_for_domain(
            &named("instances"),
            &nodes,
            1,
            None,
            &crate::registry::uniform_records(&nodes),
        )
        .assured("the fixture topology resolves");
    let source = node_placement(&schedule, ModelKind::Ingestor, "source");
    assert_eq!(
        source.units.keys().copied().collect::<Vec<_>>(),
        (0..3)
            .map(|index| Unit::try_instance(index)
                .assured("the validated allocation layout bounds the instance index"))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        source
            .units
            .values()
            .filter_map(|unit| unit.primary_node.clone())
            .collect::<BTreeSet<_>>(),
        nodes.into_iter().collect()
    );
    for unit in source.units.values() {
        assert_eq!(unit.assigned_nodes.len(), 2);
        assert_eq!(unit.assigned_nodes.first(), unit.primary_node.as_ref());
    }
}

#[test]
fn per_partition_groups_bind_only_the_corresponding_instance_and_relay_unit() {
    let graph = graph(IngestorInstances::PerTransportPartition, true);
    let groups = UnitPlacementGroups::decide(&graph, &graph.placement.effective());
    assert_eq!(groups.groups.len(), 4);
    for index in 0..4 {
        let source = NodeUnitRef::new(
            NodeRef::new(ModelKind::Ingestor, named::<ModelName>("source")),
            Unit::try_instance(index).assured("the fixture index fits the execution-unit range"),
        );
        let relay = NodeUnitRef::new(
            NodeRef::new(ModelKind::Relay, named::<ModelName>("events")),
            Unit::partition(u32::try_from(index).expect("the four fixture partitions fit u32")),
        );
        assert_eq!(
            groups.groups[groups.by_member[&source]]
                .iter()
                .cloned()
                .collect::<BTreeSet<_>>(),
            [source, relay].into_iter().collect()
        );
    }
    let schedule = graph
        .schedule_for_domain(
            &named("instances"),
            &[named("node-1"), named("node-2"), named("node-3")],
            1,
            None,
            &crate::registry::uniform_records(&[named("node-1"), named("node-2"), named("node-3")]),
        )
        .assured("the fixture topology resolves");
    let groups = &schedule.schedule.placement_groups;
    assert_eq!(groups.len(), 4);
    for group in groups {
        for member in &group.members {
            assert_eq!(
                schedule
                    .placement
                    .unit(member)
                    .expect("every group member is scheduled")
                    .primary_node
                    .as_ref(),
                schedule.placement.group_primary(group)
            );
        }
    }
    assert_eq!(
        groups
            .iter()
            .filter_map(|group| schedule.placement.group_primary(group).cloned())
            .collect::<BTreeSet<_>>()
            .len(),
        3
    );
}
