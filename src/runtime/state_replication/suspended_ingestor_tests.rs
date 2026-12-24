//! Layer: test harness.
//! Owns: focused verification of the branch lifecycle an ingestor unit carries while its installed
//! plan keeps it suspended, of the checkpoint a handoff or backup asks of such a unit, and of the
//! one lifecycle an ingestor unit's routes save between them.
//! May depend on: runtime internals, current Plexus fixtures, a loopback node and test-only storage.
//! Must not know: production control-plane orchestration or edge protocols.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeMap, time::Duration};

use fjall::Database;
use nervix_models::{
    ClusterNodeName, CoordinationIdentity, ModelKind, NodeRef, ScheduledDomain, SchemaFingerprint,
    Statement, Unit,
};
use tempfile::{TempDir, tempdir};

use super::*;

/// A running domain on a loopback node whose Kafka reader `source` has three units, all on this
/// node, and whose committed partition topology keeps the reader suspended. Each unit is registered
/// without an entry point, as a count disagreement of an inherited parametrizer's sources leaves it.
pub(super) struct SuspendedReaderDomain {
    _dir: TempDir,
    pub(super) runtime: Runtime,
    pub(super) domain: DomainName,
    pub(super) source: NodeRef,
}

impl SuspendedReaderDomain {
    pub(super) async fn start() -> Self {
        let dir = tempdir().assured("the test can create a state directory");
        let db = Database::builder(dir.path())
            .open()
            .assured("the state database opens");
        let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
            .assured("the runtime opens its state store");
        let node = named::<ClusterNodeName>("node-1");
        attach_loopback_cluster(&runtime, &node).await;
        let domain = domain("suspends");
        runtime.sync_domains(&BTreeMap::from([(
            domain.clone(),
            unpaced_domain_state(domain.as_str()),
        )]));
        let mut nodes = Vec::new();
        for source in [
            "CREATE SCHEMA event (value I64)",
            "CREATE WIRE JSON SCHEMA event_wire MODE STRICT (value integer)",
            "CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event",
            "CREATE RELAY events SCHEMA event UNPARAMETRIZED",
            "CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '127.0.0.1:9092' }",
            "CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'events' OFFSET BY DOMAIN \
             INSTANCES 3 MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec TO events \
             INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE",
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
        let mut schedule = ScheduledDomain::new(domain.clone(), nodes, Vec::new());
        schedule
            .schedule
            .partition_topology
            .suspended
            .insert(named("source"));
        runtime
            .rebuild_domain_from_schedule(&node, &domain, Some(schedule), true)
            .await
            .assured("a suspended reader starts without opening its consumer");
        Self {
            _dir: dir,
            runtime,
            domain,
            source: NodeRef::new(ModelKind::Ingestor, named::<ModelName>("source")),
        }
    }
}

/// The checkpoint an ownership handoff or a backup cut asks of a suspended reader's unit is the
/// branch lifecycle the unit kept, though the unit runs no entry point to checkpoint.
#[nervix_primitives::test]
async fn a_suspended_reader_unit_checkpoints_the_branch_lifecycle_it_kept() {
    let fixture = SuspendedReaderDomain::start().await;
    let unit = Unit::try_instance(1).assured("instance 1 is an execution unit");
    let placement = fixture
        .runtime
        .owner_state_placement_for_unit(
            &fixture.domain,
            RuntimeStateKind::BranchLru,
            ModelKind::Ingestor,
            fixture.source.identifier.clone(),
            unit,
            None,
        )
        .assured("the scheduled reader's branch lifecycle is placed");
    let kept = branch_lifecycle_snapshot(5, &[None]);
    fixture
        .runtime
        .publish_branch_lru_snapshot(placement, kept.clone());

    let checkpoint = fixture
        .runtime
        .checkpoint_entrypoint_branch_lifecycle(&fixture.domain, &fixture.source, unit)
        .await
        .assured("a suspended unit's checkpoint needs no running entry point")
        .assured("a running domain checkpoints the entry points it schedules");

    assert_eq!(checkpoint, kept);
}

/// One instance of the ingestor `reader` on a persisting runtime, whose identity is published so its
/// branch lifecycle can be placed, as a committed schedule publishes it.
struct SuspendedReader {
    _dir: TempDir,
    runtime: Runtime,
    domain: DomainName,
    entity: NodeRef,
    unit: Unit,
    placement: RuntimeStatePlacement,
}

impl SuspendedReader {
    fn new() -> Self {
        let dir = tempdir().assured("the test can create a state directory");
        let db = Database::builder(dir.path())
            .open()
            .assured("the state database opens");
        let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
            .assured("the runtime opens its state store");
        let domain = domain("default");
        let entity = NodeRef::new(ModelKind::Ingestor, named::<ModelName>("reader"));
        let unit = Unit::try_instance(3).assured("instance 3 is an execution unit");
        runtime.publish_unit_state_assignment(
            DomainNodeUnitRef::new(entity.in_domain(&domain), unit),
            ScheduledStateAssignment {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
                identity: ScheduledStateIdentity {
                    inferencer_model: None,
                    schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
                    wasm_state_generations: None,
                },
                checkpoint_owners: None,
            },
        );
        let placement = runtime
            .owner_state_placement_for_unit(
                &domain,
                RuntimeStateKind::BranchLru,
                ModelKind::Ingestor,
                entity.identifier.clone(),
                unit,
                None,
            )
            .assured("the published identity places the reader's branch lifecycle");
        Self {
            _dir: dir,
            runtime,
            domain,
            entity,
            unit,
            placement,
        }
    }

    /// The branch lifecycle the suspended unit carries.
    fn carried(&self) -> PersistedRuntimeStateEntry {
        self.runtime
            .suspended_ingestor_branch_lifecycle(&self.domain, &self.entity, self.unit)
            .assured("the published identity places the lifecycle and the store reads it")
    }

    /// Writes `snapshot` to the unit's storage only, as a lifecycle an earlier lifetime of this
    /// node kept.
    fn store(&self, snapshot: &PersistedRuntimeStateEntry) {
        self.runtime
            .inner
            .state_store
            .as_ref()
            .assured("the runtime has a state store")
            .persist_latest_snapshot(&self.placement, snapshot.lsm, &snapshot.payload)
            .assured("the stored lifecycle is stored");
    }

    /// Leaves `snapshot` as a handoff that moved the unit here leaves it for a start of the unit
    /// on this node: stored as the unit's checkpoint, and recorded as the copy that start reads.
    fn transfer(&self, snapshot: &PersistedRuntimeStateEntry) {
        self.store(snapshot);
        self.runtime.inner.prepared_runtime_state_snapshots.insert(
            self.placement.clone(),
            PreparedRuntimeStateSnapshot {
                preparation: RuntimeStatePreparationIdentity::OwnershipHandoff {
                    coordination: CoordinationIdentity::new(named("node-2"), 1, 1),
                    operation_id: "move-here".to_string(),
                },
                copy: CheckpointMetadata {
                    lineage: nervix_models::CheckpointLineage::new(0),
                    lsm: snapshot.lsm,
                    length: u64::try_from(snapshot.payload.len())
                        .assured("a test lifecycle's length fits u64"),
                    digest: *blake3::hash(&snapshot.payload).as_bytes(),
                },
            },
        );
    }
}

/// A suspended reader carries the copy a handoff left for the unit's start rather than an older
/// lifecycle this node holds, as that start would restore it. The capture reads the copy without
/// consuming it, so the start still finds it.
#[nervix_primitives::test]
async fn a_suspended_ingestor_unit_carries_the_copy_a_handoff_left_for_its_start() {
    let reader = SuspendedReader::new();
    reader.runtime.publish_branch_lru_snapshot(
        reader.placement.clone(),
        branch_lifecycle_snapshot(4, &[string_branch_key("tenant", "acme")]),
    );
    let transferred = branch_lifecycle_snapshot(
        6,
        &[
            string_branch_key("tenant", "acme"),
            string_branch_key("tenant", "initech"),
        ],
    );
    reader.transfer(&transferred);

    assert_eq!(reader.carried(), transferred);
    assert!(
        reader
            .runtime
            .inner
            .prepared_runtime_state_snapshots
            .contains_key(&reader.placement),
        "the capture leaves the copy for the unit's start"
    );
}

/// A suspended reader carries the lifecycle this node holds for it, which is newer than what its
/// storage kept: it is the lifecycle a start of the unit would restore.
#[nervix_primitives::test]
async fn a_suspended_ingestor_unit_carries_the_branch_lifecycle_this_node_holds() {
    let reader = SuspendedReader::new();
    reader.store(&branch_lifecycle_snapshot(
        1,
        &[string_branch_key("tenant", "acme")],
    ));
    let held = branch_lifecycle_snapshot(
        4,
        &[
            string_branch_key("tenant", "acme"),
            string_branch_key("tenant", "globex"),
        ],
    );
    reader
        .runtime
        .publish_branch_lru_snapshot(reader.placement.clone(), held.clone());

    assert_eq!(reader.carried(), held);
}

/// Without a lifecycle held in memory, as after a restart of the node, a suspended reader carries
/// the lifecycle its storage keeps.
#[nervix_primitives::test]
async fn a_suspended_ingestor_unit_without_a_held_lifecycle_carries_the_stored_one() {
    let reader = SuspendedReader::new();
    let stored = branch_lifecycle_snapshot(2, &[string_branch_key("tenant", "acme")]);
    reader.store(&stored);

    assert_eq!(reader.carried(), stored);
}

/// The routes of an ingestor without a parametrizer save one lifecycle between them and number
/// their saves apart, so one can save a lower number after another saved a higher one. The storage
/// keeps the newer lifecycle, and a replica is only ever sent the one that is published and stored.
/// The node therefore keeps publishing the newer one: with the lower one in its place, a replica
/// that asks would be sent nothing until some route's number passed the stored one.
#[nervix_primitives::test]
async fn a_lower_numbered_save_of_another_route_leaves_replicas_the_newer_lifecycle() {
    let reader = SuspendedReader::new();
    for lsm in [5, 3] {
        reader
            .runtime
            .persist_branch_lru_snapshot(
                reader.placement.clone(),
                branch_lifecycle_snapshot(lsm, &[None]),
            )
            .assured("the reader's storage takes each route's save");
    }

    let sent = reader
        .runtime
        .capture_state_checkpoint(&reader.placement, None)
        .await
        .assured("the reader's storage reads the lifecycle")
        .assured("a replica that holds nothing is sent the lifecycle");
    assert_eq!(sent.describe().await.lsm, 5);
}

/// A suspended reader that kept no lifecycle has no branches, and carries an empty lifecycle
/// rather than failing the operation that asked for it.
#[nervix_primitives::test]
async fn a_suspended_ingestor_unit_that_kept_no_lifecycle_carries_no_branches() {
    let reader = SuspendedReader::new();

    let carried = reader.carried();

    assert_eq!(carried.lsm, 0);
    assert!(
        decode_branch_lru_snapshot(&carried.payload)
            .assured("the carried lifecycle decodes")
            .is_empty()
    );
}
