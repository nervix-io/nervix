//! Starting a relay whose materialized rows are split into several units, in a state-read class
//! that holds few of them.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** That a relay starts whenever each of its units fits the class, that a unit prepared
//!   for its start keeps no room of it, which units a node prepares and from which snapshot, and
//!   when what it prepared and never started is dropped.
//! - **Depends on.** The runtime's domain rebuild, its state store and executor, and the sealed
//!   container's encoder.
//! - **Must not know.** How a snapshot travelled, placement decisions or connectors.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeMap, time::Duration};

use arrow_schema::Schema as ArrowSchema;
use fjall::Database;
use nervix_execution::{ExecutionConfig, Executor, MemoryBudgets, MemoryClass, OperationLimits};
use nervix_models::{
    ClusterNodeName, CreateParametrizer, CreateRelay, CreateSchema, MaterializedRelayState, Model,
    ModelKind, NodeSchedule, ParametrizerName, ParametrizerPartitions, ParseAsType, RelayName,
    RelayParametrization, ResolvedParametrization, ResolvedParametrizerPartitions, ScheduledDomain,
    SchemaField, SchemaFingerprint, Unit,
};
use nervix_primitives::{sync::StdArc, time::timeout};
use nonzero_ext::nonzero;
use tempfile::tempdir;
use ubyte::ByteUnit;

use super::{tests::unchanged_schema_fingerprint, *};
use crate::{
    runtime::{
        MaterializedGeneration, MaterializedGenerationRecord, RuntimeEnvironment, RuntimeSettings,
        RuntimeState, named, string_branch_key, test_schema, unpaced_domain_state,
    },
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// How long a test waits for work that nothing it left held can keep from finishing.
const PROGRESS: Duration = Duration::from_secs(30);

/// How many rows each unit keeps, and how many payload bytes each row carries.
const ROWS: u32 = 4;
const PAYLOAD_BYTES: usize = 4 * 1024;

/// A relay with materialized state whose parametrizer has two partitions.
struct PartitionedRelay {
    domain: DomainName,
    relay: RelayName,
    rows: StdArc<ArrowSchema>,
}

impl PartitionedRelay {
    fn new() -> Self {
        let rows = test_schema(&[
            ("tenant", ParseAsType::String),
            ("revision", ParseAsType::I64),
            ("payload", ParseAsType::String),
        ]);
        Self {
            domain: crate::runtime::domain("default"),
            relay: named("latest_orders"),
            rows: rows.arrow_schema(),
        }
    }

    /// The key a node stores and runs `unit`'s rows under. A materialized relay's state is named by
    /// its schema in the start of the domain that wrote it.
    fn placement(&self, unit: Unit) -> RuntimeStatePlacement {
        let start = unpaced_domain_state(self.domain.as_str()).start_version;
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: self.domain.clone(),
            state: RuntimeState::MaterializedRelay {
                schema: unchanged_schema_fingerprint().materialized_at(start),
            },
            kind: ModelKind::Relay,
            identifier: nervix_models::ModelName::from(&self.relay),
            unit,
            branch_key: None,
        }
    }

    /// The container a node seals `unit`'s rows in at `revision`.
    async fn container(&self, unit: Unit, revision: u64) -> Vec<u8> {
        let mut records = Vec::new();
        for index in 0..ROWS {
            let tenant = format!("{unit:?}-{index}");
            records.push(MaterializedGenerationRecord {
                _identity: None,
                branch: string_branch_key("tenant", &tenant),
                standing: Default::default(),
                row: test_runtime_row([
                    ("tenant".to_string(), RuntimeValue::String(tenant)),
                    (
                        "revision".to_string(),
                        RuntimeValue::I64(
                            i64::try_from(revision).assured("a test revision fits i64"),
                        ),
                    ),
                    (
                        "payload".to_string(),
                        RuntimeValue::String("r".repeat(PAYLOAD_BYTES)),
                    ),
                ]),
            });
        }
        MaterializedGeneration::new(revision, 1, self.rows.clone(), records)
            .encode_resident_container(&Executor::default())
            .await
            .assured("a bounded generation encodes")
            .as_ref()
            .to_vec()
    }

    /// What one opened unit keeps of the state-read class, as its container declares it.
    async fn kept_by_one_unit(&self) -> u64 {
        let executor = Executor::default();
        let payload = self.container(Unit::partition(0), 1).await;
        crate::runtime::materialized_snapshot::ContainerOpening::of_container(
            &executor,
            &self.rows,
            &payload,
            crate::runtime::materialized_snapshot::RestoredRows::Relay,
        )
        .assured("a sealed container declares what its opening takes")
        .kept()
        .assured("a bounded container's rows fit u64")
    }

    /// The relay's schedule with each unit on the node `owners` names for it.
    fn schedule(&self, owners: [&ClusterNodeName; 2]) -> ScheduledDomain {
        let field = |name: &str, ty: ParseAsType| SchemaField {
            name: named(name),
            ty,
            optional: false,
            sensitive: false,
        };
        let order = CreateSchema {
            labels: Default::default(),
            name: named("order"),
            fields: vec![
                field("tenant", ParseAsType::String),
                field("revision", ParseAsType::I64),
                field("payload", ParseAsType::String),
            ],
        };
        let key = CreateSchema {
            labels: Default::default(),
            name: named("tenant_key"),
            fields: vec![field("tenant", ParseAsType::String)],
        };
        let parametrizer = named::<ParametrizerName>("by_tenant");
        let partitions = ResolvedParametrizerPartitions::Direct(nonzero!(2u16));
        let other = SchemaFingerprint::from_digest([1; 32]);
        let mut relay = NodeSchedule::new(
            Model::Relay(CreateRelay {
                labels: Default::default(),
                memory_request: None,
                name: self.relay.clone(),
                schema: order.name.clone(),
                buffer: nonzero!(4usize),
                parametrization: RelayParametrization::parametrized_by(parametrizer.clone()),
                materialized_state: Some(MaterializedRelayState::LastByTimestamp),
            }),
            unchanged_schema_fingerprint(),
        )
        .with_resolved_parametrization(Some(ResolvedParametrization::parametrized(
            parametrizer.clone(),
            key.clone(),
            partitions,
        )));
        for (index, owner) in owners.into_iter().enumerate() {
            let partition = u32::try_from(index).assured("the relay has two partitions");
            assert!(
                relay.placement.place_unit(
                    Unit::partition(partition),
                    Some(owner.clone()),
                    vec![owner.clone()],
                ),
                "the relay is scheduled as two partition units"
            );
        }
        let mut parametrizer_node =
            NodeSchedule::new(
                Model::Parametrizer(CreateParametrizer {
                    labels: Default::default(),
                    name: parametrizer.clone(),
                    schema: key.name.clone(),
                    ttl: "5m".to_string(),
                    partitions: ParametrizerPartitions::Direct(partitions.count()),
                    max_branches: nonzero_ext::nonzero!(1024u64),
                }),
                other,
            )
            .with_resolved_parametrization(Some(
                ResolvedParametrization::parametrized(parametrizer, key.clone(), partitions),
            ));
        for (index, owner) in owners.into_iter().enumerate() {
            let partition = u32::try_from(index).assured("the parametrizer has two partitions");
            assert!(
                parametrizer_node.placement.place_unit(
                    Unit::partition(partition),
                    Some(owner.clone()),
                    vec![owner.clone()],
                ),
                "the parametrizer is scheduled as two partition units"
            );
        }
        let nodes = vec![
            NodeSchedule::new(Model::Schema(order), other),
            NodeSchedule::new(Model::Schema(key.clone()), other),
            parametrizer_node,
            relay,
        ];
        ScheduledDomain::new(self.domain.clone(), nodes, Vec::new())
    }

    /// A runtime over the state database in `directory`, whose admitted work goes through
    /// `executor`, with the relay's domain running.
    fn runtime(&self, executor: Executor, directory: &tempfile::TempDir) -> Runtime {
        let database = Database::builder(directory.path())
            .open()
            .assured("the state database opens");
        let environment = RuntimeEnvironment {
            db: Some(database),
            ..RuntimeEnvironment::transient(executor)
        };
        let settings = RuntimeSettings::resolve(Some(Duration::from_secs(3_600)), None)
            .assured("the runtime settings declare no validation");
        let runtime = Runtime::with_environment(environment, settings)
            .assured("the runtime opens its state store");
        runtime.sync_domains(&BTreeMap::from([(
            self.domain.clone(),
            unpaced_domain_state(self.domain.as_str()),
        )]));
        runtime
    }

    /// Stores `unit`'s rows at `revision` on this node, as it did while it owned the unit.
    async fn store(&self, runtime: &Runtime, unit: Unit, revision: u64) {
        let payload = self.container(unit, revision).await;
        self.store_payload(runtime, unit, revision, &payload);
    }

    fn store_payload(&self, runtime: &Runtime, unit: Unit, revision: u64, payload: &[u8]) {
        runtime
            .inner
            .state_store
            .as_ref()
            .assured("the runtime has a state store")
            .persist_latest_snapshot(&self.placement(unit), revision, payload)
            .assured("the unit's checkpoint is stored");
    }

    /// Leaves the rows of `placement`'s unit at `revision` as a transfer to this node does: the copy
    /// becomes the placement's stored checkpoint, and the transfer records it.
    async fn transfer(
        &self,
        runtime: &Runtime,
        placement: &RuntimeStatePlacement,
        revision: u64,
    ) -> CheckpointMetadata {
        let payload = self.container(placement.unit, revision).await;
        runtime
            .inner
            .state_store
            .as_ref()
            .assured("the runtime has a state store")
            .persist_latest_snapshot(placement, revision, &payload)
            .assured("the transferred copy is stored");
        CheckpointMetadata {
            lineage: nervix_models::CheckpointLineage::new(0),
            lsm: revision,
            length: u64::try_from(payload.len()).assured("a test payload length fits u64"),
            digest: *blake3::hash(&payload).as_bytes(),
        }
    }

    /// Prepares the rows a snapshot moved to this node holds for `placement`, as a unit's start
    /// does.
    async fn prepare(&self, runtime: &Runtime, placement: &RuntimeStatePlacement) {
        let copy = self.transfer(runtime, placement, 7).await;
        runtime
            .inner
            .passive_runtime_state_snapshots
            .insert(placement.clone(), copy);
        runtime
            .prepare_materialized_stream_restore(placement, &self.rows)
            .await
            .assured("a moved snapshot is prepared");
    }

    /// Applies `schedule` on `node` by rebuilding the domain, as a node that starts does.
    async fn rebuild(
        &self,
        runtime: &Runtime,
        node: &ClusterNodeName,
        schedule: ScheduledDomain,
    ) -> error_stack::Result<(), crate::runtime::RuntimeError> {
        let executor = runtime.executor().clone();
        timeout(
            PROGRESS,
            runtime.rebuild_domain_from_schedule(node, &self.domain, Some(schedule), false),
        )
        .await
        .unwrap_or_else(|_| {
            let state_read = executor.memory(MemoryClass::StateRead);
            panic!(
                "the relay does not start: its units hold {} of the state-read class's {} bytes \
                 and wait for more",
                state_read.reserved_bytes, state_read.capacity_bytes
            )
        })
    }

    /// How many rows the state this node runs for `unit` holds, and the revision it restored.
    fn restored(&self, runtime: &Runtime, unit: Unit) -> Option<RestoredUnit> {
        let state = runtime
            .inner
            .replicated_materialized_stream_states
            .get(&self.placement(unit))?;
        let read = ReplicatedMaterializedRelayState::read(&state);
        Some(RestoredUnit {
            rows: read.records().len(),
            revision: read.current_lsm(),
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
struct RestoredUnit {
    rows: usize,
    revision: u64,
}

impl RestoredUnit {
    fn whole_at(revision: u64) -> Self {
        Self {
            rows: usize::try_from(ROWS).assured("a small row count addresses"),
            revision,
        }
    }
}

/// An executor whose state-read class holds exactly `bytes`.
fn executor_with_state_read(bytes: u64) -> Executor {
    Executor::new(ExecutionConfig {
        budgets: MemoryBudgets {
            state_read: ByteUnit::Byte(bytes),
            ..MemoryBudgets::default()
        },
        limits: OperationLimits {
            relay_encoded_bytes: ByteUnit::Kibibyte(1),
            relay_decoded_bytes: ByteUnit::Kibibyte(1),
            relay_scratch_bytes: ByteUnit::Kibibyte(1),
            ..OperationLimits::default()
        },
        ..ExecutionConfig::default()
    })
    .assured("a state-read class above two small relay operations is valid")
}

fn node(name: &str) -> ClusterNodeName {
    named(name)
}

/// A relay's units start one after another, however much they keep together: the second unit's
/// restore never waits for room the first unit's restore holds until the relay runs.
#[nervix_primitives::test]
async fn a_relay_starts_in_a_class_that_holds_each_of_its_units_alone() {
    let relay = PartitionedRelay::new();
    let directory = tempdir().assured("the test can create a state directory");
    let executor = executor_with_state_read(relay.kept_by_one_unit().await);
    let runtime = relay.runtime(executor.clone(), &directory);
    let units = [Unit::partition(0), Unit::partition(1)];
    for unit in units {
        relay.store(&runtime, unit, 7).await;
    }
    let local = node("node-1");

    relay
        .rebuild(&runtime, &local, relay.schedule([&local, &local]))
        .await
        .assured("the relay starts");

    for unit in units {
        assert_eq!(
            relay.restored(&runtime, unit),
            Some(RestoredUnit::whole_at(7)),
            "{unit:?} starts from its stored rows"
        );
    }
    assert_eq!(
        executor.memory(MemoryClass::StateRead).reserved_bytes,
        0,
        "a relay that started holds no room it restored in"
    );
}

/// A node may still store the rows of a unit that moved away from it. It runs nothing of that unit,
/// so starting the relay reads none of them and keeps no room for them.
#[nervix_primitives::test]
async fn a_node_prepares_only_the_units_it_places() {
    let relay = PartitionedRelay::new();
    let directory = tempdir().assured("the test can create a state directory");
    let executor = Executor::default();
    let runtime = relay.runtime(executor.clone(), &directory);
    for unit in [Unit::partition(0), Unit::partition(1)] {
        relay.store(&runtime, unit, 7).await;
    }
    let local = node("node-1");
    let remote = node("node-2");

    relay
        .rebuild(&runtime, &local, relay.schedule([&local, &remote]))
        .await
        .assured("the relay starts");

    assert_eq!(
        relay.restored(&runtime, Unit::partition(0)),
        Some(RestoredUnit::whole_at(7)),
        "the unit this node places starts from its stored rows"
    );
    assert!(
        relay.restored(&runtime, Unit::partition(1)).is_none(),
        "a unit another node runs has no state here"
    );
    assert!(
        runtime.inner.restored_materialized_stream_states.is_empty(),
        "starting the relay leaves nothing prepared"
    );
    assert_eq!(
        executor.memory(MemoryClass::StateRead).reserved_bytes,
        0,
        "rows nothing here runs hold no room"
    );
}

/// A unit that moves back to a node starts from the rows it was moved with, whatever older rows the
/// node stored before the unit left it.
#[nervix_primitives::test]
async fn a_unit_that_moves_back_starts_from_the_rows_it_was_moved_with() {
    let relay = PartitionedRelay::new();
    let directory = tempdir().assured("the test can create a state directory");
    let runtime = relay.runtime(Executor::default(), &directory);
    let unit = Unit::partition(1);
    let local = node("node-1");
    let remote = node("node-2");
    // The rows this node stored while it owned the unit.
    relay.store(&runtime, unit, 7).await;
    relay
        .rebuild(&runtime, &local, relay.schedule([&local, &remote]))
        .await
        .assured("the relay starts without the unit");

    let copy = relay.transfer(&runtime, &relay.placement(unit), 11).await;
    runtime.inner.prepared_runtime_state_snapshots.insert(
        relay.placement(unit),
        PreparedRuntimeStateSnapshot {
            preparation: RuntimeStatePreparationIdentity::OwnershipHandoff {
                coordination: nervix_models::CoordinationIdentity::new(remote.clone(), 1, 1),
                operation_id: "move-back".to_string(),
            },
            copy,
        },
    );
    relay
        .rebuild(&runtime, &local, relay.schedule([&local, &local]))
        .await
        .assured("the relay starts with the unit");

    assert_eq!(
        relay.restored(&runtime, unit),
        Some(RestoredUnit::whole_at(11)),
        "the unit starts from the rows it was moved with"
    );
}

/// A snapshot moved here after a unit was prepared replaces what was prepared before it.
#[nervix_primitives::test]
async fn a_moved_snapshot_replaces_what_was_prepared_for_its_unit_before() {
    let relay = PartitionedRelay::new();
    let directory = tempdir().assured("the test can create a state directory");
    let executor = Executor::default();
    let runtime = relay.runtime(executor.clone(), &directory);
    let unit = Unit::partition(0);
    relay.store(&runtime, unit, 7).await;
    let placement = relay.placement(unit);
    runtime
        .prepare_materialized_stream_restore(&placement, &relay.rows)
        .await
        .assured("the stored rows are prepared");
    assert_eq!(
        executor.memory(MemoryClass::StateRead).reserved_bytes,
        0,
        "a prepared unit keeps no room it was opened in"
    );

    let copy = relay.transfer(&runtime, &relay.placement(unit), 11).await;
    runtime
        .inner
        .passive_runtime_state_snapshots
        .insert(placement.clone(), copy);
    runtime
        .prepare_materialized_stream_restore(&placement, &relay.rows)
        .await
        .assured("the moved rows are prepared");
    runtime.replicated_materialized_stream_state(
        placement,
        relay.rows.clone(),
        None,
        Vec::new(),
        None,
    );

    assert_eq!(
        relay.restored(&runtime, unit),
        Some(RestoredUnit::whole_at(11)),
        "the unit starts from the rows moved here last"
    );
}

/// A relay one of whose units cannot be opened does not start, and holds no room while it waits for
/// the next attempt. The units prepared before it start with that attempt.
#[nervix_primitives::test]
async fn a_relay_whose_later_unit_fails_holds_no_room_and_starts_on_the_next_attempt() {
    let relay = PartitionedRelay::new();
    let directory = tempdir().assured("the test can create a state directory");
    let executor = executor_with_state_read(relay.kept_by_one_unit().await);
    let runtime = relay.runtime(executor.clone(), &directory);
    let units = [Unit::partition(0), Unit::partition(1)];
    relay.store(&runtime, units[0], 7).await;
    relay.store_payload(&runtime, units[1], 7, b"not a sealed container");
    let local = node("node-1");

    let refusal = relay
        .rebuild(&runtime, &local, relay.schedule([&local, &local]))
        .await
        .expect_err("a damaged unit keeps the relay from starting");
    assert!(
        matches!(
            refusal.downcast_ref::<RuntimePersistenceError>(),
            Some(RuntimePersistenceError::DecodeState)
        ),
        "the damaged unit's rows are refused as rows that cannot be read: {refusal:?}"
    );
    assert_eq!(
        executor.memory(MemoryClass::StateRead).reserved_bytes,
        0,
        "a start that failed holds no room"
    );

    relay.store(&runtime, units[1], 8).await;
    relay
        .rebuild(&runtime, &local, relay.schedule([&local, &local]))
        .await
        .assured("the relay starts once the unit's rows can be read");
    assert_eq!(
        relay.restored(&runtime, units[0]),
        Some(RestoredUnit::whole_at(7)),
        "the unit prepared before the failure starts from its rows"
    );
    assert_eq!(
        relay.restored(&runtime, units[1]),
        Some(RestoredUnit::whole_at(8)),
        "the unit that failed starts from the rows stored since"
    );
}

/// What a node prepared for a relay's units and never started goes with the relay or its domain,
/// and with the next schedule application that succeeds. A branch's own preparation stays: its
/// branch installs it, and no application prepares it.
#[nervix_primitives::test]
async fn prepared_units_that_never_started_go_with_their_relay_their_domain_or_the_next_application()
 {
    let relay = PartitionedRelay::new();
    let directory = tempdir().assured("the test can create a state directory");
    let runtime = relay.runtime(Executor::default(), &directory);
    let first = relay.placement(Unit::partition(0));
    let second = relay.placement(Unit::partition(1));
    let other_domain = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: crate::runtime::domain("other"),
        ..first.clone()
    };
    let branch = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        branch_key: string_branch_key("tenant", "acme"),
        ..second.clone()
    };
    let prepared = |placement: &RuntimeStatePlacement| {
        runtime
            .inner
            .restored_materialized_stream_states
            .contains_key(placement)
    };

    relay.prepare(&runtime, &first).await;
    relay.prepare(&runtime, &second).await;
    relay.prepare(&runtime, &other_domain).await;
    runtime.purge_materialized_relay_state(&relay.domain, &relay.relay);
    assert!(
        !prepared(&first) && !prepared(&second),
        "a relay's units go with it"
    );
    assert!(
        prepared(&other_domain),
        "the relay of the same name in another domain keeps its units"
    );

    relay.prepare(&runtime, &first).await;
    runtime.clear_runtime_state_for_domain(&relay.domain);
    assert!(!prepared(&first), "a domain's units go with it");
    assert!(prepared(&other_domain));

    let local = node("node-1");
    runtime.install_schedule_state_identities(&relay.schedule([&local, &local]));
    relay.prepare(&runtime, &first).await;
    runtime.install_schedule_state_identities(&ScheduledDomain::new(
        relay.domain.clone(),
        Vec::new(),
        Vec::new(),
    ));
    assert!(
        !prepared(&first),
        "a relay's units go with it when the schedule no longer names it"
    );
    assert!(prepared(&other_domain));

    relay.prepare(&runtime, &first).await;
    relay.prepare(&runtime, &branch).await;
    runtime
        .purge_stale_runtime_state(&relay.domain)
        .assured("the purge of a domain without stored state ends");
    assert!(
        !prepared(&first),
        "what a failed application prepared goes with the next one that succeeds"
    );
    assert!(
        prepared(&branch),
        "a branch installs what it prepared itself"
    );
    assert!(prepared(&other_domain));
}

#[cfg(feature = "shuttle")]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "checks the order relays that start beside each other take their memory in"
    )
)]
mod shuttle_checks {
    use nervix_model_harness::shuttle::check_random_and_pct;

    use super::*;
    use crate::runtime::materialized_snapshot::{ContainerOpening, RestoredRows};

    impl PartitionedRelay {
        /// What opening one of `units`' sealed containers at `revision` admits of the state-read
        /// class before it decodes anything: the largest such share. The opening reserves this
        /// share up front, which can be more than it keeps once open.
        async fn admitted_by_one_unit(&self, units: &[Unit], revision: u64) -> u64 {
            let executor = Executor::default();
            let mut largest = 0;
            for unit in units {
                let container = self.container(*unit, revision).await;
                let opening = ContainerOpening::of_container(
                    &executor,
                    &self.rows,
                    &container,
                    RestoredRows::Relay,
                )
                .assured("a container the fixture seals opens");
                let admitted = opening
                    .kept()
                    .assured("a fixture container's share is a few kibibytes");
                largest = largest.max(admitted);
            }
            largest
        }
    }

    /// Two relays of two units each are prepared beside each other in a class that holds one unit,
    /// each unit from its sealed rows, as a unit's start opens them from its store. Each unit is
    /// prepared, whichever relay takes room first. Before any of them runs, the class and the
    /// transient decoding charges are free again, and only the installed rows remain charged.
    fn relays_prepared_beside_each_other() {
        shuttle::future::block_on(async {
            let relay = PartitionedRelay::new();
            let revision = 7;
            let relay_units = [Unit::partition(0), Unit::partition(1)];
            let executor =
                executor_with_state_read(relay.admitted_by_one_unit(&relay_units, revision).await);
            let runtime = Runtime::with_executor(executor.clone());
            let mut placements = Vec::new();
            for domain in ["first", "second"] {
                let mut units = Vec::new();
                for unit in relay_units {
                    let placement = RuntimeStatePlacement {
                        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
                        domain: crate::runtime::domain(domain),
                        ..relay.placement(unit)
                    };
                    units.push((placement, relay.container(unit, revision).await));
                }
                placements.push(units);
            }
            let mut starts = Vec::new();
            for units in &placements {
                let units = units.clone();
                let runtime = runtime.clone();
                let rows = relay.rows.clone();
                starts.push(nervix_primitives::task::spawn(async move {
                    let executor = runtime.inner.executor.clone();
                    for (unit, container) in &units {
                        nervix_primitives::task::consume_budget().await;
                        runtime
                            .install_materialized_stream_restore(
                                unit,
                                &rows,
                                unit.checkpoint_lineage.current(),
                                SealedSource::borrowed(&executor, container),
                            )
                            .await
                            .assured("a unit the class holds is prepared");
                    }
                }));
            }
            for start in starts {
                start
                    .await
                    .assured("a failing model participant fails the entire execution");
            }
            assert_eq!(executor.memory(MemoryClass::StateRead).reserved_bytes, 0);
            let memory = runtime.held_memory_report();
            let resident = memory
                .bytes_of(nervix_models::HeldMemoryHolder::State)
                .assured("the memory report includes the state held by the prepared relays");
            assert!(resident > 0, "the restored rows hold memory before startup");
            assert_eq!(
                memory.total_bytes, resident,
                "only the restored rows stay charged after preparation"
            );
            for (placement, _container) in placements.into_iter().flatten() {
                let mut assignment = runtime.replicated_materialized_stream_state(
                    placement,
                    relay.rows.clone(),
                    None,
                    Vec::new(),
                    None,
                );
                let originator = assignment
                    .originator
                    .take()
                    .assured("an unplaced unit runs on its own node");
                assert_eq!(
                    originator.read().records().len(),
                    usize::try_from(ROWS).assured("a small row count addresses"),
                    "the unit starts from every row it was prepared with"
                );
            }
            drop(runtime);
            assert_eq!(
                executor.snapshot().data.total_bytes,
                0,
                "retiring the restored relays returns all of their memory"
            );
        });
    }

    #[test]
    fn shuttle_relays_prepared_beside_each_other_all_end() {
        check_random_and_pct(relays_prepared_beside_each_other);
    }
}
