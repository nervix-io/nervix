//! Kafka startup through the production runtime coordinator and native durable state.
//!
//! Layer: test harness.
//! - **Owns.** A delayed unit's canonical positions, competing offers and generation resumption, and
//!   the offsets a layout change or a failed swap leaves the units it keeps.
//! - **Depends on.** Current Plexus fixtures, installed plans, a loopback node and native storage.
//! - **Must not know.** Kafka driver internals or a copied startup algorithm.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests the production Kafka start boundary")
)]

use nervix_models::{
    DomainStartPoint, DomainStatus, DomainTimeRate, IngestorEntity, IngestorInput,
    IngestorInstances, KafkaIngestor, Model, NodeUnitRef, ScheduledDomain, Statement,
};

use super::{
    entity_swap::EntitySwapContext, entity_swap_restore::EntitySwapJournal,
    relay_readers::KeptReaders, *,
};
use crate::runtime::state_replication::{
    OwnershipHandoffActivation, OwnershipHandoffActivationAuthorization,
};

#[test]
fn connector_diagnostics_name_kafka_start_failures() {
    for (error, expected) in [
        (
            KafkaStartError::Frozen,
            "the KAFKA intake unit is frozen for ownership capture",
        ),
        (
            KafkaStartError::IdentityExhausted,
            "the KAFKA start candidate identity space is exhausted",
        ),
        (
            KafkaStartError::Bounds,
            "the KAFKA start candidate exceeds the admitted allocation range",
        ),
        (
            KafkaStartError::OfferEnded,
            "the selected KAFKA start candidate is no longer offered",
        ),
        (
            KafkaStartError::Reply,
            "the KAFKA start reply does not identify a current canonical cut",
        ),
    ] {
        assert_eq!(error.to_string(), expected);
    }
}

struct Fixture {
    runtime: Runtime,
    states: Vec<KafkaOffsetStateOriginator>,
    domain: DomainName,
    schedule: ScheduledDomain,
    _directory: tempfile::TempDir,
}

impl Fixture {
    async fn new(instances: u64) -> Self {
        let directory = tempfile::tempdir().assured("the test owns an empty database directory");
        let database = Database::builder(directory.path())
            .open()
            .assured("the empty database opens");
        let runtime = Runtime::with_persistence(Some(database), Duration::from_secs(30))
            .assured("current runtime storage initializes");
        let node = ClusterNodeName::parse("node-1").assured("the loopback node has a valid name");
        let incarnation = attach_loopback_cluster(&runtime, &node).await;
        let dispatcher = runtime
            .inner
            .remote_dispatcher
            .load_full()
            .assured("the loopback dispatcher is installed");
        assert!(
            dispatcher.is_live_node_identity(&ClusterNodeIdentity::new(node.clone(), incarnation,)),
            "the current local run is known before gossip publishes membership"
        );
        let domain = DomainName::parse("starts").assured("the fixture domain name is valid");
        let mut lifecycle = unpaced_domain_state(domain.as_str());
        lifecycle.status = DomainStatus::Stopped;
        lifecycle.start_version = 7;
        lifecycle.last_start = DomainStartPoint::At {
            timestamp: "2100-01-01T00:00:00Z"
                .parse()
                .assured("the future start is a timestamp"),
            time_rate: DomainTimeRate::ONE,
        };
        runtime.sync_domains(&BTreeMap::from([(domain.clone(), lifecycle.clone())]));
        let mut nodes = Vec::new();
        let source_statement = format!(
            "CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'events' OFFSET BY DOMAIN \
             INSTANCES {instances} MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec TO \
             events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE"
        );
        for source in [
            "CREATE SCHEMA event (value I64)",
            "CREATE WIRE JSON SCHEMA event_wire MODE STRICT (value integer)",
            "CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event",
            "CREATE RELAY events SCHEMA event UNPARAMETRIZED",
            "CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '127.0.0.1:9092' }",
            &source_statement,
        ] {
            let Statement::Create(statement) = nervix_plexus::statement::parse_statement(source)
                .assured("the fixture uses complete current statements")
            else {
                panic!("the fixture only creates graph Models");
            };
            let model: nervix_models::Model = (*statement.body)
                .try_map_resource_versions(|_, _| -> Result<u64, std::convert::Infallible> {
                    unreachable!("these literal statements bind no resources")
                })
                .assured("models without resource references need no resolution");
            nodes.push(scheduled_model(model));
        }
        let schedule = ScheduledDomain::new(domain.clone(), nodes, Vec::new());
        runtime
            .rebuild_domain_from_schedule(&node, &domain, Some(schedule.clone()), false)
            .await
            .assured("the stopped graph installs native ownership without opening consumers");
        lifecycle.status = DomainStatus::Running;
        runtime.sync_domains(&BTreeMap::from([(domain.clone(), lifecycle)]));
        let mut states = Vec::new();
        for index in 0..instances {
            let placement = RuntimeStatePlacement {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
                domain: domain.clone(),
                state: RuntimeState::KafkaOffset,
                kind: ModelKind::Ingestor,
                identifier: ModelName::parse("source").assured("the source name is valid"),
                unit: Unit::try_instance(index)
                    .assured("the fixture index fits the execution-unit range"),
                branch_key: None,
            };
            states.push(
                runtime
                    .replicated_kafka_offset_state(
                        placement,
                        Some(node.clone()),
                        Vec::new(),
                        0,
                        Some(&node),
                    )
                    .assured("the assigned unit's native state installs")
                    .originator
                    .assured("the primary receives its current originator"),
            );
        }
        Self {
            runtime,
            states,
            domain,
            schedule,
            _directory: directory,
        }
    }

    /// The schedule of this domain with one instance of the source fewer: the last unit is gone,
    /// and every other one stays where it is.
    fn smaller_layout(&self) -> ScheduledDomain {
        let retired = self
            .states
            .last()
            .assured("the fixture schedules a unit of the source")
            .placement();
        let mut desired = self.schedule.clone();
        let mut scheduled_source = desired
            .take_node(&retired.unit_ref().entity.node)
            .assured("the fixture schedules the source");
        let units = scheduled_source
            .placement
            .units
            .keys()
            .copied()
            .filter(|unit| *unit != retired.unit)
            .collect::<Vec<_>>();
        let Model::Ingestor(ingestor) = scheduled_source.node.config.as_mut() else {
            panic!("the source is an ingestor");
        };
        let IngestorInput::Transport(input) = &mut ingestor.input else {
            panic!("the source uses a transport");
        };
        let IngestorEntity::Kafka(KafkaIngestor::Topic(kafka)) = &mut input.source else {
            panic!("the source reads a Kafka topic");
        };
        kafka.instances = IngestorInstances::Count(
            u64::try_from(units.len())
                .ok()
                .and_then(std::num::NonZeroU64::new)
                .assured("a smaller layout keeps at least one unit"),
        );
        let scheduled_source = scheduled_source.with_units(&units);
        desired
            .placement
            .place(scheduled_source.identity(), scheduled_source.placement);
        desired
            .schedule
            .nodes
            .insert(scheduled_source.node.identity(), scheduled_source.node);
        desired
    }

    fn persisted(&self, index: usize) -> KafkaOffsetStateRead {
        let placement = self.states[index].placement().clone();
        let checkpoint = self
            .runtime
            .stored_runtime_state_snapshot(&placement)
            .assured("the native checkpoint reads")
            .assured("initialization persists before confirming adoption");
        let state = Arc::new(
            ReplicatedKafkaOffsetState::new(placement, Some(checkpoint))
                .assured("the persisted current checkpoint loads"),
        );
        ReplicatedKafkaOffsetState::read(&state)
    }
}

#[nervix_primitives::test]
async fn regroup_reinstalls_prepared_offsets_on_a_unit_that_keeps_its_owner() {
    regroup_reinstalls_prepared_offsets(None).await;
}

/// The leader can commit what it observed of the topic behind the regroup, before this node
/// installs either. The node then installs both at once, and the offsets it prepared are as good as
/// they were: the observation moves none of them to another unit.
#[nervix_primitives::test]
async fn regroup_reinstalls_prepared_offsets_together_with_a_later_observation() {
    regroup_reinstalls_prepared_offsets(Some(nervix_models::SourcePartitionObservation {
        configuration: nervix_models::PartitionSourceFingerprint::from_digest([1; 32]),
        partitions: Some(nervix_models::ExternalPartitionSet::Partitioned(
            nonzero_ext::nonzero!(5u32),
        )),
        epoch: 1,
    }))
    .await;
}

/// Prepares the offsets of a unit that keeps its owner for a smaller layout, then installs that
/// layout, together with what the leader `observed` behind it when it did.
async fn regroup_reinstalls_prepared_offsets(
    observed: Option<nervix_models::SourcePartitionObservation>,
) {
    let fixture = Fixture::new(3).await;
    let runtime = &fixture.runtime;
    let source = &fixture.states[0];
    let placement = source.placement().clone();
    let unit_ref = placement.unit_ref();
    let dispatcher = runtime
        .inner
        .remote_dispatcher
        .load_full()
        .assured("the fixture has a loopback dispatcher");
    let node = dispatcher.local_node_id();
    let incarnation = dispatcher.local_node_incarnation();
    let retired = &fixture.states[2];
    let retired_unit = NodeUnitRef::new(unit_ref.entity.node.clone(), retired.placement().unit);
    let mut desired = fixture.smaller_layout();
    let source_unit = NodeUnitRef::new(unit_ref.entity.node.clone(), unit_ref.unit);
    let target = ExecutionRevision::from_scheduled(&desired)
        .assured("the smaller layout has a complete execution plan")
        .ownership_target(&source_unit);
    if let Some(observed) = observed {
        desired.schedule.partition_topology.sources.insert(
            nervix_models::IngestorName::from(&unit_ref.entity.node.identifier),
            observed,
        );
    }
    let installed_revision = ExecutionRevision::from_scheduled(&desired)
        .assured("the installed layout has a complete execution plan");
    // The fixture starts with a passive graph, so give the removed unit its live checkpoint task.
    let retired_writer = runtime
        .spawn_kafka_offset_snapshot_task(retired.persistence())
        .assured("the removed unit has a native offset checkpoint writer");
    let base = {
        let mut execution = runtime
            .inner
            .executions
            .get_mut(&fixture.domain)
            .assured("the fixture installed the previous layout");
        execution
            .placement_tasks
            .entry(retired_unit.clone())
            .or_default()
            .checkpoints
            .push(retired_writer);
        execution.revision.ownership_base(&source_unit)
    };

    // This retained unit still owns partition 0 after the regroup. The prepared checkpoint
    // carries its committed next offset into the new layout.
    runtime
        .commit_domain_kafka_offset(
            &UnitOffsetOriginator::new(source.clone()),
            DomainOffsetPosition {
                topic: "events".to_owned(),
                partition: 0,
                offset: 41,
            },
        )
        .await
        .assured("the old unit can commit through its originator");
    let snapshot = source
        .read()
        .latest_snapshot()
        .assured("the offset state can be captured");
    let coordination = nervix_models::CoordinationIdentity::new(node.clone(), 1, 1);
    let transition = RuntimeStateHandoffTransition {
        coordination: &coordination,
        operation_id: "regroup",
        source: node,
        destination: node,
        source_incarnation: incarnation,
        destination_incarnation: incarnation,
        entity: &unit_ref.entity,
        unit: unit_ref.unit,
        base_schedule_fingerprint: base,
        target_schedule_fingerprint: target,
    };
    let store = runtime
        .inner
        .state_store
        .as_ref()
        .assured("the fixture uses native storage");
    let checkpoints = vec![(
        placement.clone(),
        store
            .held_copy_of(&placement, &snapshot)
            .assured("the regroup checkpoint is written"),
    )];
    store
        .persist_handoff_preparation(&transition, &checkpoints)
        .assured("the regroup checkpoint is durably prepared");
    runtime.inner.prepared_runtime_state_handoffs.insert(
        unit_ref.clone(),
        PreparedRuntimeStateHandoff {
            coordination,
            operation_id: "regroup".to_owned(),
            source: node.clone(),
            destination: node.clone(),
            source_incarnation: incarnation,
            destination_incarnation: incarnation,
            unit: unit_ref.unit,
            base_schedule_fingerprint: base,
            target_schedule_fingerprint: target,
            activation_authorization:
                OwnershipHandoffActivationAuthorization::AuthorizedByPreparation,
            activation: watch::channel(OwnershipHandoffActivation::Prepared).0,
            checkpoints,
        },
    );

    runtime
        .rebind_reassigned_nodes(
            EntitySwapContext {
                domain: &fixture.domain,
                revision: &installed_revision,
                installed: None,
                local_node_id: Some(node),
            },
            std::slice::from_ref(&unit_ref.entity.node),
            &BTreeSet::new(),
            &mut EntitySwapJournal::new(None, KeptReaders::default()),
        )
        .await
        .assured("the remaining units can install the regrouped layout");
    assert!(
        runtime
            .inner
            .activated_runtime_state_handoffs
            .contains_key(&unit_ref),
        "the installed layout activates the offsets prepared for it"
    );
    assert!(
        !runtime
            .inner
            .prepared_runtime_state_handoffs
            .contains_key(&unit_ref),
        "the activated offsets leave no preparation behind"
    );
    let installed = runtime
        .inner
        .replicated_kafka_offset_states
        .get(&placement)
        .assured("the regroup reinstalled the retained unit's offsets before restarting it");
    let originator = ReplicatedKafkaOffsetState::current_originator(installed.value())
        .assured("the retained unit can commit on its unchanged owner");
    assert_eq!(originator.read().next_offset("events", 0), Some(41));
    drop(installed);
    assert!(
        !runtime
            .inner
            .executions
            .get(&fixture.domain)
            .assured("the regroup kept the existing domain execution")
            .placement_tasks
            .contains_key(&retired_unit)
    );
    runtime.shutdown().await;
}

/// The swap that installs the source's smaller layout beside a changed relay, and its revision.
fn swap_to_smaller_layout(fixture: &Fixture) -> (Arc<ExecutionRevision>, EntitySwapExecution) {
    let revision = ExecutionRevision::from_scheduled(&fixture.smaller_layout())
        .assured("the smaller layout has a complete execution plan");
    let entities = SortedSet::from_unsorted(vec![relay_of_the_source(), source_node()]).into_vec();
    let held =
        crate::registry::entity_pause_relays_for_schedule(&fixture.schedule.schedule, &entities);
    let change = EntitySwapExecution {
        stop_order: SwapStopOrder::plan(&fixture.schedule.schedule, &entities, &held),
        entities,
        reassignments: Vec::new(),
        dynamic_updates: Vec::new(),
        state_purges: BTreeMap::new(),
        gate_relays: Vec::new(),
        forced_recovery_relays: Vec::new(),
    };
    (revision, change)
}

fn source_node() -> NodeRef {
    NodeRef::new(ModelKind::Ingestor, named::<ModelName>("source"))
}

fn relay_of_the_source() -> NodeRef {
    NodeRef::new(ModelKind::Relay, named::<ModelName>("events"))
}

/// A change drops a unit of the source and replaces its relay, and the swap fails at the relay.
/// The dropped unit runs again then, with the offsets it had, which its replicas still learn of.
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn a_failed_swap_keeps_the_offsets_of_a_unit_it_would_have_dropped() {
    let fixture = Fixture::new(3).await;
    let runtime = &fixture.runtime;
    let node = ClusterNodeName::parse("node-1").assured("the loopback node has a valid name");
    let retired = fixture.states[2].placement().clone();
    let (revision, change) = swap_to_smaller_layout(&fixture);
    runtime
        .inner
        .fault_injection
        .fail_entity_swaps_while_replacing_on(&node, &fixture.domain, relay_of_the_source());

    let error = runtime
        .swap_scheduled_nodes(&fixture.domain, revision, &change)
        .await
        .expect_err("the armed relay fails the swap");
    assert!(
        format!("{error:#}").ends_with("injected entity-level schedule apply failure"),
        "everything the swap changed came back: {error:#}"
    );

    let route = runtime
        .inner
        .state_replication_routing
        .resolve(&retired)
        .assured("the offsets of the unit that came back have a route to their replicas");
    assert!(route.is_current());
    runtime.shutdown().await;
}

/// The same change ends what this node keeps for the dropped unit once the swap applies.
#[nervix_primitives::test]
async fn a_swap_ends_the_offsets_of_a_unit_it_drops() {
    let fixture = Fixture::new(3).await;
    let runtime = &fixture.runtime;
    let retired = fixture.states[2].placement().clone();
    let (revision, change) = swap_to_smaller_layout(&fixture);

    runtime
        .swap_scheduled_nodes(&fixture.domain, revision, &change)
        .await
        .assured("the smaller layout applies");

    assert!(!runtime.runtime_state_placement_is_current(&retired));
    assert!(
        !runtime
            .inner
            .replicated_kafka_offset_states
            .contains_key(&retired),
        "the offsets of the dropped unit end with it"
    );
    for kept in &fixture.states[..2] {
        assert!(
            runtime.runtime_state_placement_is_current(kept.placement()),
            "the other units stay"
        );
    }
    runtime.shutdown().await;
}

/// A swap replaces the replicas of both units and fails while it places the second one, whose
/// stored offsets do not read. It had bound the first unit's offsets to their new replica by then,
/// and the restore binds them back. The first unit keeps running throughout, so both bindings hand
/// it the originator they issue and refuse none of its commits.
#[nervix_primitives::test]
async fn a_failed_swap_refuses_no_commit_of_a_unit_it_kept_running() {
    let fixture = Fixture::new(2).await;
    let runtime = &fixture.runtime;
    let dispatcher = runtime
        .inner
        .remote_dispatcher
        .load_full()
        .assured("the fixture has a loopback dispatcher");
    let node = dispatcher.local_node_id();
    let kept = StdArc::new(UnitOffsetOriginator::new(fixture.states[0].clone()));
    let unit_ref = kept.placement().unit_ref();
    let (shutdown, _) = watch::channel(false);
    runtime.inner.ingestors.insert(
        unit_ref.clone(),
        IngestorRuntime {
            shutdown: StdArc::new(shutdown),
            cut: CancellationToken::new(),
            parametrized: Vec::new(),
            tasks: Vec::new(),
            endpoint_intake: None,
            domain_offsets: Some(kept.clone()),
        },
    );
    let next_offset = |offset| DomainOffsetPosition {
        topic: "events".to_owned(),
        partition: 0,
        offset,
    };
    kept.apply_committed_offset(&next_offset(1))
        .assured("the unit commits under the binding it started with");

    let unreadable = fixture.states[1].placement();
    runtime
        .inner
        .replicated_kafka_offset_states
        .remove(unreadable);
    runtime
        .inner
        .state_store
        .as_ref()
        .assured("the fixture uses native storage")
        .persist_latest_snapshot(unreadable, 1, b"not an offset checkpoint")
        .assured("the checkpoint is stored as it is given");
    let replica = ClusterNodeName::parse("node-2").assured("the replica name is valid");
    let mut desired = fixture.schedule.clone();
    let mut source = desired
        .take_node(&unit_ref.entity.node)
        .assured("the fixture schedules the source");
    source
        .placement
        .place_every_unit(Some(node.clone()), vec![node.clone(), replica]);
    desired.placement.place(source.identity(), source.placement);
    desired
        .schedule
        .nodes
        .insert(source.node.identity(), source.node);
    let revision = ExecutionRevision::from_scheduled(&desired)
        .assured("the replicated source has a complete execution plan");
    let previous = runtime
        .inner
        .executions
        .get(&fixture.domain)
        .assured("the fixture installed the domain")
        .revision
        .clone();
    let mut journal = EntitySwapJournal::new(
        Some(previous.clone()),
        runtime.keep_domain_readers(&fixture.domain),
    );

    let started = kept.current();
    let swapped = runtime
        .rebind_reassigned_nodes(
            EntitySwapContext {
                domain: &fixture.domain,
                revision: &revision,
                installed: Some(&previous),
                local_node_id: Some(node),
            },
            std::slice::from_ref(&unit_ref.entity.node),
            &BTreeSet::new(),
            &mut journal,
        )
        .await;
    assert!(
        swapped.is_err(),
        "the second unit's stored offsets do not read"
    );
    assert!(
        started.apply_committed_offset(&next_offset(9)).is_err(),
        "the swap bound the first unit's offsets to their new replica before it failed"
    );
    kept.apply_committed_offset(&next_offset(2))
        .assured("the kept unit commits under the binding of the failed swap");

    let swapped_to = kept.current();
    assert!(
        !runtime.restore_entity_swap(&fixture.domain, journal).await,
        "the second unit's stored offsets still do not read"
    );
    assert!(
        swapped_to.apply_committed_offset(&next_offset(9)).is_err(),
        "the restore bound the first unit's offsets to their previous roles"
    );
    kept.apply_committed_offset(&next_offset(3))
        .assured("the kept unit commits under the binding of the restore");
    assert_eq!(fixture.states[0].read().required_replica_acks(), 0);
    assert_eq!(fixture.states[0].read().next_offset("events", 0), Some(3));
    runtime.shutdown().await;
}

#[nervix_primitives::test]
async fn a_single_unit_selects_and_persists_its_canonical_start_directly() {
    let fixture = Fixture::new(1).await;
    for offset in [4, 99] {
        fixture
            .runtime
            .start_single_kafka_unit(
                &fixture.states[0],
                7,
                vec![DomainOffsetPosition {
                    topic: "events".to_owned(),
                    partition: 0,
                    offset,
                }],
            )
            .await
            .assured("the single native owner initializes durably");
        let persisted = fixture.persisted(0);
        assert_eq!(persisted.applied_start_generation(), Some(7));
        assert_eq!(persisted.next_offset("events", 0), Some(4));
    }
    fixture.runtime.shutdown().await;
}

#[nervix_primitives::test]
async fn a_late_unit_adopts_the_canonical_cut_after_a_plain_resume() {
    let fixture = Fixture::new(3).await;
    let starts = [4, 7, 9]
        .into_iter()
        .enumerate()
        .map(|(partition, offset)| DomainOffsetPosition {
            topic: "events".to_owned(),
            partition: i32::try_from(partition).assured("the fixture has three partitions"),
            offset,
        })
        .collect::<Vec<_>>();
    fixture
        .runtime
        .propose_kafka_start(&fixture.states[1], 7, starts.clone())
        .await
        .assured("a nonzero instance can select the first cut before unit zero opens");
    assert_eq!(fixture.persisted(1).next_offset("events", 1), Some(7));
    assert_eq!(fixture.persisted(0).applied_start_generation(), Some(7));
    assert_eq!(fixture.states[2].read().applied_start_generation(), None);
    fixture
        .runtime
        .commit_domain_kafka_offset(
            &UnitOffsetOriginator::new(fixture.states[1].clone()),
            DomainOffsetPosition {
                topic: "events".to_owned(),
                partition: 1,
                offset: 41,
            },
        )
        .await
        .assured("the initialized unit commits through its own owner");
    let competing = starts
        .into_iter()
        .map(|position| DomainOffsetPosition {
            offset: 99,
            ..position
        })
        .collect();
    fixture
        .runtime
        .propose_kafka_start(&fixture.states[0], 7, competing)
        .await
        .assured("a late independently resolved candidate uses the accepted cut");
    assert_eq!(fixture.states[0].read().next_offset("events", 0), Some(4));
    assert_eq!(fixture.states[1].read().next_offset("events", 1), Some(41));
    assert!(
        fixture.states[0]
            .read()
            .start_coordination()
            .offer
            .load_full()
            .is_none()
    );
    let mut lifecycle = unpaced_domain_state(fixture.domain.as_str());
    lifecycle.status = DomainStatus::Stopped;
    lifecycle.start_version = 7;
    fixture.runtime.sync_domains(&BTreeMap::from([(
        fixture.domain.clone(),
        lifecycle.clone(),
    )]));
    assert!(
        fixture
            .runtime
            .synchronize_kafka_start(&fixture.states[2], 7)
            .await
            .is_err()
    );
    lifecycle.status = DomainStatus::Running;
    lifecycle.start_version = 8;
    lifecycle.last_start = DomainStartPoint::Resume;
    fixture
        .runtime
        .sync_domains(&BTreeMap::from([(fixture.domain.clone(), lifecycle)]));
    let clock = fixture
        .runtime
        .domain_clock_lifecycle(&fixture.domain)
        .assured("the resumed domain owns its lifecycle")
        .bind()
        .assured("the resumed lifecycle is installed");
    {
        let mut execution = fixture
            .runtime
            .inner
            .executions
            .get_mut(&fixture.domain)
            .assured("the typed graph remains installed");
        execution.start_version = 8;
        execution.domain_clock = clock;
    }
    fixture
        .runtime
        .synchronize_kafka_start(&fixture.states[2], 8)
        .await
        .assured("a delayed unit adopts pending explicit-start seeds during a plain resume");
    assert_eq!(fixture.states[2].read().next_offset("events", 2), Some(9));
    assert_eq!(fixture.persisted(2).next_offset("events", 2), Some(9));
    assert_eq!(fixture.persisted(2).applied_start_generation(), Some(7));
    assert_eq!(fixture.states[1].read().next_offset("events", 1), Some(41));
    fixture.runtime.shutdown().await;
}

/// How long a test waits for work that nothing it left held can keep from finishing.
const PROGRESS: Duration = Duration::from_secs(20);

/// Three instances whose explicit start instance one selected, so that instance two has yet to
/// adopt the seed the first instance keeps for it.
async fn fixture_with_a_pending_seed() -> Fixture {
    let fixture = Fixture::new(3).await;
    let starts = [4, 7, 9]
        .into_iter()
        .enumerate()
        .map(|(partition, offset)| DomainOffsetPosition {
            topic: "events".to_owned(),
            partition: i32::try_from(partition).assured("the fixture has three partitions"),
            offset,
        })
        .collect::<Vec<_>>();
    fixture
        .runtime
        .propose_kafka_start(&fixture.states[1], 7, starts)
        .await
        .assured("a nonzero instance selects the first cut");
    fixture
}

/// The node every instance of the fixture runs on.
fn local_node() -> ClusterNodeName {
    ClusterNodeName::parse("node-1").assured("the loopback node has a valid name")
}

/// The description of the checkpoint `fixture`'s runtime keeps for `placement`, read from its store.
fn stored_description(
    fixture: &Fixture,
    placement: &RuntimeStatePlacement,
) -> nervix_interconnect::StateSnapshotEnvelope {
    let copy = fixture
        .runtime
        .inner
        .state_store
        .as_ref()
        .assured("the fixture's runtime has a state store")
        .selected_copy(placement)
        .assured("the stored checkpoint reads")
        .assured("the instance persisted its start");
    crate::runtime::state_checkpoint_transfer::envelope_of(copy.metadata)
}

/// A node that fetches a checkpoint it holds itself describes it within the share its caller holds.
/// A class full but for that share never makes the fetch wait beside it, where what the fetch waits
/// for can be what another such fetch holds.
#[nervix_primitives::test]
async fn a_checkpoint_this_node_holds_is_fetched_within_the_share_its_caller_holds() {
    let fixture = fixture_with_a_pending_seed().await;
    let placement = fixture.states[1].placement().clone();
    let stored = fixture
        .runtime
        .stored_runtime_state_snapshot(&placement)
        .assured("the native checkpoint reads")
        .assured("the instance persisted its start");
    let descriptor = stored_description(&fixture, &placement);
    let executor = fixture.runtime.inner.executor.clone();
    let class = MemoryClass::RestoreMetadata;
    let share = executor
        .reserve_allowance(class, descriptor.length)
        .await
        .assured("an untouched class grants the fetch its share");
    let held = executor
        .try_reserve(class, executor.memory(class).available_bytes())
        .assured("the test holds the class but the fetch's share");

    let (fetched, charge) = nervix_primitives::time::timeout(
        PROGRESS,
        fixture.runtime.fetch_state_checkpoint_charged(
            &share,
            &local_node(),
            &placement,
            &descriptor,
            StateCheckpointRead::HandoffCapture,
        ),
    )
    .await
    .expect("the fetch draws the checkpoint from its share instead of waiting beside it")
    .assured("the stored checkpoint is fetched");

    assert_eq!(fetched.lsm, stored.lsm);
    assert_eq!(fetched.payload, stored.payload);
    assert_eq!(charge.bytes(), descriptor.length);
    drop((charge, share, held));
    assert_eq!(executor.memory(class).reserved_bytes, 0);
    fixture.runtime.shutdown().await;
}

/// A checkpoint of another length than its descriptor names is refused before it is charged, so the
/// fetch never asks its caller for a share that holds it.
#[nervix_primitives::test]
async fn a_checkpoint_of_another_length_than_its_descriptor_names_is_refused_uncharged() {
    let fixture = fixture_with_a_pending_seed().await;
    let placement = fixture.states[1].placement().clone();
    let stored = fixture
        .runtime
        .stored_runtime_state_snapshot(&placement)
        .assured("the native checkpoint reads")
        .assured("the instance persisted its start");
    let mut descriptor = stored_description(&fixture, &placement);
    assert_eq!(
        Some(descriptor.length),
        u64::try_from(stored.payload.len()).ok()
    );
    descriptor.length = 1;
    let executor = fixture.runtime.inner.executor.clone();
    let class = MemoryClass::RestoreMetadata;
    let share = executor
        .reserve_allowance(class, descriptor.length)
        .await
        .assured("an untouched class grants the fetch its share");

    let failure = fixture
        .runtime
        .fetch_state_checkpoint_charged(
            &share,
            &local_node(),
            &placement,
            &descriptor,
            StateCheckpointRead::HandoffCapture,
        )
        .await
        .err()
        .assured("the stored checkpoint is longer than its descriptor names");

    assert!(
        nervix_execution::Shortfall::beneath(&failure).is_none(),
        "the checkpoint is refused for its length, not for room: {failure:?}"
    );
    drop(share);
    assert_eq!(executor.memory(class).reserved_bytes, 0);
    fixture.runtime.shutdown().await;
}

/// A seed this node keeps for one of its own instances is captured, and written to its store,
/// within the share the instance holds for it, and the instance fetches it from that store within
/// the same share.
#[nervix_primitives::test]
async fn a_seed_this_node_keeps_is_captured_within_the_share_its_instance_holds() {
    let fixture = fixture_with_a_pending_seed().await;
    let root = fixture.states[0].placement().clone();
    let selection = IngestorUnitSelection {
        unit: fixture.states[2].placement().unit,
        count: std::num::NonZeroU64::new(3).assured("the fixture has three instances"),
    };
    let executor = fixture.runtime.inner.executor.clone();
    let class = MemoryClass::RestoreMetadata;
    let share = executor
        .reserve_allowance(class, 1024 * 1024)
        .await
        .assured("an untouched class grants the instance its share");
    let held = executor
        .try_reserve(class, executor.memory(class).available_bytes())
        .assured("the test holds the class but the instance's share");
    let seed = nervix_primitives::time::timeout(
        PROGRESS,
        fixture
            .runtime
            .kafka_start_seed_copy(&share, &root, 7, selection),
    )
    .await
    .expect("the seed is captured from the share instead of waiting beside it")
    .assured("the first instance keeps the seed");
    let descriptor = crate::runtime::state_checkpoint_transfer::envelope_of(seed.metadata());

    let (fetched, charge) = nervix_primitives::time::timeout(
        PROGRESS,
        fixture.runtime.fetch_state_checkpoint_charged(
            &share,
            &local_node(),
            &root,
            &descriptor,
            StateCheckpointRead::KafkaStartSeed {
                generation: 7,
                selection,
            },
        ),
    )
    .await
    .expect("the stored seed is fetched within the share instead of waiting beside it")
    .assured("the seed is fetched");

    assert_eq!(
        u64::try_from(fetched.payload.len()).ok(),
        Some(descriptor.length)
    );
    drop((charge, seed, share, held));
    assert_eq!(executor.memory(class).reserved_bytes, 0);
    fixture.runtime.shutdown().await;
}

/// An instance that adopts a seed its own node keeps takes the capture, the copy and the decoding
/// from one share it waits for while it holds nothing. A class with room for the capture alone never
/// makes it wait for the capture beside a share it already holds.
#[nervix_primitives::test]
async fn a_seed_this_node_keeps_is_adopted_with_room_for_its_capture_alone() {
    let fixture = fixture_with_a_pending_seed().await;
    let captured = fixture.states[0]
        .read()
        .capture_after(None)
        .assured("an unfiltered capture always retains the table");
    let (encoded, scratch) = captured
        .bounds()
        .assured("the small table's encoding is bounded");
    let capture = encoded
        .checked_mul(3)
        .assured("the small table's encoding fits 64 bits")
        .checked_add(scratch)
        .assured("the small table's capture fits 64 bits");
    drop(captured);
    let executor = fixture.runtime.inner.executor.clone();
    let class = MemoryClass::RestoreMetadata;
    let available = executor.memory(class).available_bytes();
    let held = executor
        .try_reserve(
            class,
            available
                .checked_sub(capture)
                .assured("the default class holds more than one capture"),
        )
        .assured("the test leaves room for one capture");

    nervix_primitives::time::timeout(
        PROGRESS,
        fixture
            .runtime
            .synchronize_kafka_start(&fixture.states[2], 7),
    )
    .await
    .expect("the instance never waits beside the share it holds")
    .assured("the instance adopts the seed its node keeps");

    assert_eq!(
        fixture.states[2].read().applied_start_generation(),
        Some(7),
        "the instance applied the selected start"
    );
    assert_eq!(fixture.states[2].read().next_offset("events", 2), Some(9));
    drop(held);
    assert_eq!(executor.memory(class).reserved_bytes, 0);
    fixture.runtime.shutdown().await;
}
