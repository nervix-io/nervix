//! Layer: test harness.
//! Owns: what a node keeps for a unit whose state identity ends and then returns, as a schema
//! change that is taken back or a graph node that is dropped and created again brings about.
//! May depend on: runtime state replication fixtures in the parent test module.
//! Must not know: edge protocols or production scheduling decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

/// The schema a deduplicator reads before an operator alters it, and after the change is taken
/// back.
fn first_schema() -> SchemaFingerprint {
    SchemaFingerprint::from_digest([7; 32])
}

/// The schema the deduplicator reads between the two alterations.
fn altered_schema() -> SchemaFingerprint {
    SchemaFingerprint::from_digest([9; 32])
}

fn owner() -> ClusterNodeName {
    named("node-1")
}

fn replica() -> ClusterNodeName {
    named("node-2")
}

/// The node that runs a deduplicator, whose copies another node keeps.
struct DeduplicatorOwner {
    runtime: Runtime,
    domain: DomainName,
    deduplicator: ModelName,
    _directory: tempfile::TempDir,
}

impl DeduplicatorOwner {
    fn new() -> Self {
        let directory = tempdir().expect("the state directory opens");
        let database = Database::builder(directory.path())
            .open()
            .expect("the state database opens");
        Self {
            runtime: Runtime::with_persistence(Some(database), Duration::from_secs(3_600))
                .expect("the runtime opens its state store"),
            domain: domain("default"),
            deduplicator: named("dedup_orders"),
            _directory: directory,
        }
    }

    fn deduplicator(&self, schema: SchemaFingerprint) -> NodeSchedule {
        deduplicator_node(&self.deduplicator, schema)
            .placed_on(Some(owner()), vec![owner(), replica()])
    }

    /// Installs a schedule of `nodes`, as this node does whether or not the domain runs.
    fn install(&self, nodes: Vec<NodeSchedule>) {
        self.runtime
            .install_schedule_state_identities(&ScheduledDomain::new(
                self.domain.clone(),
                nodes,
                Vec::new(),
            ));
    }

    /// Applies a schedule of `nodes` to the running domain, which ends with the removal of what
    /// the schedule no longer names.
    fn apply(&self, nodes: Vec<NodeSchedule>) {
        self.install(nodes);
        self.runtime
            .purge_stale_runtime_state(&self.domain)
            .expect("the node removes what its schedule no longer names");
    }

    fn placement(
        &self,
        state: RuntimeStateKind,
        branch: Option<BranchKey>,
    ) -> RuntimeStatePlacement {
        self.runtime
            .state_placement(
                &self.domain,
                state,
                ModelKind::Deduplicator,
                &self.deduplicator,
                branch,
            )
            .expect("the installed schedule names the deduplicator's state")
    }

    /// Saves the list of the deduplicator's branches at revision `lsm`, as its task does when a
    /// branch begins or ends.
    fn save_list(&self, list: &RuntimeStatePlacement, lsm: u64, tenants: &[&str]) {
        let branches = tenants
            .iter()
            .map(|tenant| string_branch_key("tenant", tenant))
            .collect::<Vec<_>>();
        self.runtime
            .persist_branch_lru_snapshot(list.clone(), branch_lifecycle_snapshot(lsm, &branches))
            .expect("the deduplicator saves its list of branches");
    }

    /// The nodes the state of `placement` is offered to, nothing when it is offered to nobody.
    fn offered_to(&self, placement: &RuntimeStatePlacement) -> Option<BTreeSet<ClusterNodeName>> {
        self.runtime
            .inner
            .state_replication_routing
            .resolve(placement)?
            .owned_replicas(&owner())
    }

    /// The revision of the list a restart of the deduplicator goes on from.
    fn restorable_list(&self, list: &RuntimeStatePlacement) -> Option<u64> {
        self.runtime
            .restorable_branch_lru_snapshot(list)
            .expect("the node reads the list it holds")
            .map(|restorable| restorable.snapshot.lsm)
    }
}

/// An operator adds a field to a schema and removes it again while the domain runs. The
/// deduplicator that reads the schema has its first identity again then, and offers its list of
/// branches to its replica as it did before the change.
#[nervix_primitives::test]
async fn a_unit_whose_first_schema_returned_offers_its_list_again() {
    let node = DeduplicatorOwner::new();
    node.apply(vec![node.deduplicator(first_schema())]);
    let list = node.placement(RuntimeStateKind::BranchLru, None);
    node.save_list(&list, 7, &["acme"]);
    assert_eq!(node.offered_to(&list), Some(BTreeSet::from([replica()])));

    node.apply(vec![node.deduplicator(altered_schema())]);
    node.apply(vec![node.deduplicator(first_schema())]);
    assert_eq!(
        node.placement(RuntimeStateKind::BranchLru, None),
        list,
        "taking the change back gives the deduplicator its first identity"
    );
    assert_eq!(
        node.restorable_list(&list),
        None,
        "the list from before the change ended with the identity it was saved under"
    );

    node.save_list(&list, 1, &["globex"]);
    assert_eq!(
        node.offered_to(&list),
        Some(BTreeSet::from([replica()])),
        "the list of the returned identity is offered to the replica"
    );
    assert_eq!(node.restorable_list(&list), Some(1));
}

/// The list of a replaced identity, and the record that a transfer left a copy for it, end when
/// the node removes the state of that identity.
#[nervix_primitives::test]
async fn nothing_kept_for_a_replaced_identity_outlives_it() {
    let node = DeduplicatorOwner::new();
    node.apply(vec![node.deduplicator(first_schema())]);
    let list = node.placement(RuntimeStateKind::BranchLru, None);
    node.save_list(&list, 7, &["acme"]);
    let copied = node.placement(
        RuntimeStateKind::Deduplicator,
        string_branch_key("tenant", "acme"),
    );
    node.runtime.inner.passive_runtime_state_snapshots.insert(
        copied.clone(),
        CheckpointMetadata {
            lineage: nervix_models::CheckpointLineage::new(0),
            lsm: 3,
            length: 0,
            digest: *blake3::hash(&[]).as_bytes(),
        },
    );

    node.apply(vec![node.deduplicator(altered_schema())]);

    assert!(
        !node
            .runtime
            .inner
            .replicated_branch_lifecycles
            .contains_key(&list),
        "the list of the replaced identity is gone"
    );
    assert!(
        !node
            .runtime
            .inner
            .passive_runtime_state_snapshots
            .contains_key(&copied),
        "so is the record of a copy a transfer left for it"
    );
}

/// A schema change of a stopped domain replaces the identity too, and nothing of the first one
/// ends before the domain runs again: when the change is taken back first, the deduplicator goes
/// on from the list it stopped with.
#[nervix_primitives::test]
async fn a_change_taken_back_while_the_domain_is_stopped_keeps_the_list() {
    let node = DeduplicatorOwner::new();
    node.apply(vec![node.deduplicator(first_schema())]);
    let list = node.placement(RuntimeStateKind::BranchLru, None);
    node.save_list(&list, 7, &["acme"]);

    node.install(vec![node.deduplicator(altered_schema())]);
    node.install(vec![node.deduplicator(first_schema())]);

    assert_eq!(node.offered_to(&list), Some(BTreeSet::from([replica()])));
    assert_eq!(node.restorable_list(&list), Some(7));
}

/// A graph node that is dropped and created again under the same name has the identity it had
/// before, even when nothing ran in between, as in a stopped domain. Its list has a route to the
/// replicas then, like the list of any other graph node.
#[nervix_primitives::test]
async fn a_graph_node_created_again_offers_its_list() {
    let node = DeduplicatorOwner::new();
    node.apply(vec![node.deduplicator(first_schema())]);
    let list = node.placement(RuntimeStateKind::BranchLru, None);
    node.save_list(&list, 7, &["acme"]);

    node.install(Vec::new());
    node.install(vec![node.deduplicator(first_schema())]);
    node.save_list(&list, 8, &["acme", "globex"]);

    assert_eq!(
        node.offered_to(&list),
        Some(BTreeSet::from([replica()])),
        "the list of the graph node created again is offered to the replica"
    );
}

/// The identity a committed schedule gives the graph node of `placement`, which node-1 runs and
/// node-2 keeps copies of.
fn scheduled_assignment(placement: &RuntimeStatePlacement) -> ScheduledStateAssignment {
    let mut wasm_state_generations = None;
    if let RuntimeState::WasmProcessor { .. } = placement.state {
        wasm_state_generations = Some(nervix_models::WasmStateGenerations::first());
    }
    ScheduledStateAssignment {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
        identity: ScheduledStateIdentity {
            inferencer_model: None,
            schema_fingerprint: first_schema(),
            wasm_state_generations,
        },
        checkpoint_owners: Some(CheckpointOwners {
            primary: Some(owner()),
            executors: BTreeSet::from([owner()]),
            replicas: BTreeSet::from([replica()]),
        }),
    }
}

fn placement(
    state: RuntimeState,
    kind: ModelKind,
    identifier: &str,
    branch_key: Option<BranchKey>,
) -> RuntimeStatePlacement {
    RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state,
        kind,
        identifier: named(identifier),
        unit: nervix_models::Unit::SINGLE,
        branch_key,
    }
}

/// One placement of every state that a registry of the node holds, each on a graph node of its
/// own.
fn placement_of_every_registered_state() -> Vec<RuntimeStatePlacement> {
    let schema = first_schema();
    let branch = string_branch_key("tenant", "acme");
    vec![
        placement(
            RuntimeState::BranchLru { schema },
            ModelKind::Deduplicator,
            "listed_orders",
            None,
        ),
        placement(
            RuntimeState::Deduplicator { schema },
            ModelKind::Deduplicator,
            "dedup_orders",
            branch.clone(),
        ),
        placement(
            RuntimeState::WindowProcessor { schema },
            ModelKind::WindowProcessor,
            "window_orders",
            branch.clone(),
        ),
        placement(
            RuntimeState::WasmProcessor {
                schema,
                generation: nervix_models::WasmStateGeneration::FIRST,
            },
            ModelKind::WasmProcessor,
            "guest",
            branch,
        ),
        placement(
            RuntimeState::MaterializedRelay { schema },
            ModelKind::Relay,
            "latest_orders",
            None,
        ),
        placement(
            RuntimeState::KafkaOffset,
            ModelKind::Ingestor,
            "orders",
            None,
        ),
        placement(
            RuntimeState::BranchAggregated,
            ModelKind::Reorderer,
            "counted_orders",
            None,
        ),
    ]
}

/// Installs the state `placement` places on `runtime`, as the unit that has it does when it starts
/// there.
fn start_state(runtime: &Runtime, placement: &RuntimeStatePlacement) {
    match placement.state {
        RuntimeState::BranchLru { .. } => {
            runtime.replicated_branch_lifecycle(placement);
        }
        RuntimeState::Deduplicator { .. } => {
            runtime
                .replicated_deduplicator_state(placement.clone())
                .expect("the deduplicator state starts");
        }
        RuntimeState::WindowProcessor { .. } => {
            runtime
                .replicated_window_processor_state(placement.clone())
                .expect("the window state starts");
        }
        RuntimeState::WasmProcessor { .. } => {
            runtime
                .replicated_wasm_processor_state(placement.clone())
                .expect("the guest state starts");
        }
        RuntimeState::MaterializedRelay { .. } => {
            runtime.replicated_materialized_stream_state(
                placement.clone(),
                nervix_primitives::sync::StdArc::new(arrow_schema::Schema::empty()),
                Some(owner()),
                vec![replica()],
                Some(&owner()),
            );
        }
        RuntimeState::KafkaOffset => {
            runtime
                .replicated_kafka_offset_state(
                    placement.clone(),
                    Some(owner()),
                    vec![replica()],
                    0,
                    Some(&owner()),
                )
                .expect("the offsets start");
        }
        RuntimeState::BranchAggregated => {
            runtime
                .replicated_branch_aggregated_state(placement.clone(), Some(owner()), true)
                .expect("the metric totals start");
        }
        RuntimeState::Correlator { .. }
        | RuntimeState::Inferencer { .. }
        | RuntimeState::Reorderer { .. } => {
            panic!("no registry holds the state of {placement}")
        }
    }
}

/// Dropping the last graph node of a domain withdraws every unit without a purge, and so does any
/// drop from a stopped domain. What the node keeps for a unit ends there, whichever state it is,
/// so a unit that returns has a state with a route to its replicas and an identity of its own.
#[nervix_primitives::test]
async fn every_state_of_a_unit_that_returns_has_a_route_to_its_replicas() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let placements = placement_of_every_registered_state();
    let publish = || {
        for placement in &placements {
            runtime.publish_state_assignment(placement.entity(), scheduled_assignment(placement));
        }
    };
    let unrouted = || {
        placements
            .iter()
            .filter(|placement| {
                !runtime
                    .inner
                    .state_replication_routing
                    .resolve(placement)
                    .is_some_and(|route| {
                        route.owned_replicas(&owner()) == Some(BTreeSet::from([replica()]))
                    })
            })
            .map(ToString::to_string)
            .collect::<Vec<_>>()
    };

    publish();
    for placement in &placements {
        start_state(&runtime, placement);
    }
    assert_eq!(unrouted(), Vec::<String>::new());

    runtime.clear_state_identities(&domain);
    publish();
    for placement in &placements {
        start_state(&runtime, placement);
    }
    assert_eq!(
        unrouted(),
        Vec::<String>::new(),
        "every state of a unit that returned is offered to its replicas"
    );
}

/// A guest state remembers the identity it was built under, and refuses to save under any other. A
/// WASM processor that is dropped from a stopped domain and created again saves under the identity
/// it was created with, so its input is acknowledged. Whatever still waits to write the dropped
/// one's last save finds nothing to store, so the processor created again never starts from it.
#[nervix_primitives::test]
async fn a_wasm_processor_created_again_saves_its_guest_state() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let schedule = |nodes| ScheduledDomain::new(domain.clone(), nodes, Vec::new());
    runtime.install_schedule_state_identities(&schedule(vec![wasm_processor_node()]));
    let placement = guest_state_placement(&runtime, &domain, string_branch_key("tenant", "acme"));
    let dropped = runtime
        .replicated_wasm_processor_state(placement.clone())
        .expect("the guest state starts");
    assert!(runtime.check_wasm_state_authority(&dropped).is_ok());
    dropped.save(vec![1], nervix_branches::BranchLifetime::new(Some(1)));
    assert!(dropped.held_revision().is_some());

    runtime.install_schedule_state_identities(&schedule(Vec::new()));
    assert!(
        runtime.check_wasm_state_authority(&dropped).is_err(),
        "a processor that is dropped saves nothing any more"
    );
    assert_eq!(
        dropped.held_revision(),
        None,
        "nothing writes the save of a dropped processor any more"
    );

    runtime.install_schedule_state_identities(&schedule(vec![wasm_processor_node()]));
    let created_again = runtime
        .replicated_wasm_processor_state(placement)
        .expect("the guest state starts again");
    assert!(
        runtime.check_wasm_state_authority(&created_again).is_ok(),
        "the processor created again saves its guest state"
    );
}

/// The processors of [`copied_schedule`]. The key of the first two and the model of the third are
/// part of their identity.
fn copied_processors() -> [NodeRef; 3] {
    [
        NodeRef::new(ModelKind::Deduplicator, named::<ModelName>("dedup_orders")),
        NodeRef::new(ModelKind::Reorderer, named::<ModelName>("sorted_orders")),
        NodeRef::new(ModelKind::Inferencer, named::<ModelName>("running_total")),
    ]
}

/// A deduplicator and a reorderer with `field` of their input as the key, and an inferencer that
/// carries a sum with version `model_version` of its model. node-1 runs them and node-2 keeps their
/// copies. `fingerprint` is the identity the key gives the first two.
fn copied_schedule(
    domain: &DomainName,
    field: &str,
    fingerprint: SchemaFingerprint,
    model_version: u64,
) -> ScheduledDomain {
    let schema = |name: &str, ty: ParseAsType, fields: &[&str]| {
        scheduled_model(nervix_models::Model::Schema(CreateSchema {
            labels: Default::default(),
            name: named(name),
            fields: fields
                .iter()
                .map(|field| SchemaField {
                    name: named(field),
                    ty: ty.clone(),
                    optional: false,
                    sensitive: false,
                })
                .collect(),
        }))
    };
    let tensor = |len| ParseAsType::Array {
        element: Box::new(ParseAsType::F32),
        len,
    };
    let relay = |name: &str, schema: &str| {
        scheduled_model(nervix_models::Model::Relay(CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: named(name),
            schema: named(schema),
            buffer: nonzero!(2usize),
            parametrization: RelayParametrization::unparametrized(),
            materialized_state: None,
        }))
    };
    let routes = |relay: &str| {
        with_inherit_all(nervix_models::ProcessorOutputs::single(named(relay)))
            .with_flush_policy(nervix_models::FlushPolicy::Immediate)
    };
    let copied = |model, fingerprint| {
        NodeSchedule::new(model, fingerprint)
            .with_resolved_parametrization(Some(ResolvedParametrization::unparametrized()))
            .placed_on(Some(owner()), vec![owner(), replica()])
    };
    let key = test_key_declaration("seen_key", &format!("SET seen = input.{field}"));
    let mut inferencer = crate::registry::test_fixtures::inferencer_from_plexus(
        "CREATE INFERENCER running_total FROM readings USING RESOURCE summing VERSION 1 FILE \
         'models/running_sum.onnx' WORKING MEMORY RELEASED INPUTS { 'features' DENSE \
         TENSOR<F32>[2] = input.vector, 'state_in' DENSE TENSOR<F32>[2] = state.total } STATE \
         SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' DENSE \
         TENSOR<F32>[2] } OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] } UNPARAMETRIZED TO totals \
         SET score = score FLUSH IMMEDIATE;",
    );
    inferencer.resource_version = model_version;
    ScheduledDomain::new(
        domain.clone(),
        vec![
            schema("order", ParseAsType::I64, &["order_id", "device_id"]),
            schema("seen_key", ParseAsType::I64, &["seen"]),
            schema("reading", tensor(nonzero!(2u32)), &["vector"]),
            schema("running_state", tensor(nonzero!(2u32)), &["total"]),
            schema("total", tensor(nonzero!(1u32)), &["score"]),
            relay("orders", "order"),
            relay("unique_orders", "order"),
            relay("ordered_orders", "order"),
            relay("readings", "reading"),
            relay("totals", "total"),
            copied(
                nervix_models::Model::Deduplicator(nervix_models::CreateDeduplicator {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("dedup_orders"),
                    from: nervix_models::ProcessorInputs::single(named("orders")),
                    output_routes: routes("unique_orders"),
                    parametrized_by: nervix_models::NodeParametrization::unparametrized(),
                    deduplicate_on: key.clone(),
                    max_time: "10m".to_string(),
                    mode: nervix_models::AckMode::Attached,
                    filter_where: None,
                    materialized_state: Vec::new(),
                    error_arms: nervix_models::ErrorArms::NONE,
                }),
                fingerprint,
            ),
            copied(
                nervix_models::Model::Reorderer(nervix_models::CreateReorderer {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("sorted_orders"),
                    from: nervix_models::ProcessorInputs::single(named("orders")),
                    output_routes: routes("ordered_orders"),
                    parametrized_by: nervix_models::NodeParametrization::unparametrized(),
                    order_by: key,
                    max_time: "10m".to_string(),
                    mode: nervix_models::AckMode::Attached,
                    filter_where: None,
                    materialized_state: Vec::new(),
                    error_arms: nervix_models::ErrorArms::NONE,
                }),
                fingerprint,
            ),
            copied(nervix_models::Model::Inferencer(inferencer), first_schema()),
        ],
        Vec::new(),
    )
}

/// The key of a deduplicator and of a reorderer and the model of an inferencer change while the
/// rest of the domain runs on. The node that keeps the copies runs nothing of these processors, and
/// follows the change all the same: the list of branches that the owner offers afterwards finds
/// this node ready, and so does the list once the change is taken back. Nothing here goes on
/// copying what it copied before the change, so whatever the owner offered before this node knew
/// the change is read again.
#[nervix_primitives::test]
async fn a_node_follows_a_change_in_place_of_a_processor_whose_copies_it_keeps() {
    let runtime = Runtime::default();
    attach_loopback_cluster(&runtime, &replica()).await;
    let domain = domain("default");
    let domains = BTreeMap::from([(domain.clone(), unpaced_domain_state(domain.as_str()))]);
    let changes = [
        copied_schedule(&domain, "order_id", first_schema(), 1),
        copied_schedule(&domain, "device_id", altered_schema(), 2),
        copied_schedule(&domain, "order_id", first_schema(), 1),
    ];
    let mut followed = Vec::new();
    for (revision, schedule) in (1..).zip(changes) {
        runtime
            .apply_cluster_state(
                &replica(),
                revision,
                &domains,
                &BTreeMap::new(),
                &ClusterSchedule::from_iter([schedule]),
            )
            .await
            .expect("the node applies the schedule");
        let mut unready = Vec::new();
        let mut lists = Vec::new();
        for processor in copied_processors() {
            let list = runtime
                .state_placement(
                    &domain,
                    RuntimeStateKind::BranchLru,
                    processor.kind,
                    &processor.identifier,
                    None,
                )
                .expect("the schedule names the processor's list of branches");
            match runtime.branch_lifecycle(&list) {
                Some(lifecycle) => lists.push(lifecycle),
                None => unready.push(processor),
            }
        }
        assert_eq!(
            unready,
            Vec::<NodeRef>::new(),
            "after revision {revision} the node takes every list the owner offers"
        );
        for before in std::mem::replace(&mut followed, lists) {
            timeout(Duration::from_secs(10), async {
                while !Arc::is_unique(&before) {
                    nervix_primitives::task::yield_now().await;
                }
            })
            .await
            .expect("nothing goes on copying what it copied before the change");
        }
    }
}
