//! What a server's own checkpoint writer saves of the states whose copies it installs in memory:
//! Kafka domain offsets and materialized relays.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** The owner run a replica saves such a copy under once a later run of its owner numbers
//!   its changes from where it restarted, the one an owner saves what it restored under, and the
//!   one a recovery finds this server's own copy under.
//! - **Depends on.** The production checkpoint writers and replica installers, and a state store
//!   whose writes a test can fail.
//! - **Must not know.** How a copy travelled, placement decisions or connectors.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use fjall::Database;
use nervix_models::{CheckpointLineage, CheckpointRevision, LocalDatabase, ModelKind};

use super::{tests::unchanged_schema_fingerprint, *};
use crate::{
    local_database::testing::RecordedFailures,
    runtime::{
        CheckpointWriter, MaterializedGeneration, MaterializedGenerationRecord, RuntimeEnvironment,
        RuntimeSettings, RuntimeState, named,
    },
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// The owner's first run, which a replica saved more changes of than the next run has made yet.
const EARLIER_RUN: u64 = 10;
/// The owner's run after its restart, which goes on from the last save it found on its own disk.
const LATER_RUN: u64 = 11;

fn revision(run: u64, lsm: u64) -> CheckpointRevision {
    CheckpointRevision::new(CheckpointLineage::new(run), lsm)
}

/// A server that saves its states only when a test tells it to.
struct SavingServer {
    runtime: Runtime,
    local: ClusterNodeName,
    /// Fails a write of the server's store when a test asks for it.
    failures: StdArc<RecordedFailures>,
    _directory: tempfile::TempDir,
}

impl SavingServer {
    fn new() -> Self {
        let directory = tempfile::tempdir().assured("the test can create a state directory");
        let database = Database::builder(directory.path())
            .open()
            .assured("a new directory opens as a database");
        let failures = RecordedFailures::new();
        let environment = RuntimeEnvironment {
            db: Some(database),
            database_failures: failures.handle(LocalDatabase::Node),
            ..RuntimeEnvironment::transient(nervix_execution::Executor::default())
        };
        let settings = RuntimeSettings::resolve(Some(Duration::from_secs(3_600)), None)
            .assured("an hour is a valid snapshot interval");
        let runtime = Runtime::with_environment(environment, settings)
            .assured("the runtime opens its state store");
        Self {
            runtime,
            local: named("node-2"),
            failures,
            _directory: directory,
        }
    }

    fn store(&self) -> &RuntimeStateStore {
        self.runtime
            .inner
            .state_store
            .as_ref()
            .assured("the test runtime has a state store")
    }

    /// The offsets of a Kafka ingestor this server owns.
    fn owned_offsets(&self, run: u64) -> KafkaOffsetStateAssignment {
        self.runtime
            .replicated_kafka_offset_state(
                offsets(run),
                Some(self.local.clone()),
                Vec::new(),
                0,
                Some(&self.local),
            )
            .assured("the offset state initializes")
    }

    /// The offsets of a Kafka ingestor another server owns and this one replicates.
    fn replicated_offsets(&self, run: u64) -> KafkaOffsetStateAssignment {
        self.runtime
            .replicated_kafka_offset_state(
                offsets(run),
                Some(named("node-1")),
                vec![self.local.clone()],
                1,
                Some(&self.local),
            )
            .assured("the offset state initializes")
    }

    /// The rows of a materialized relay this server owns.
    fn owned_rows(&self, run: u64) -> MaterializedRelayStateAssignment {
        self.runtime.replicated_materialized_stream_state(
            rows(run),
            row(0).arrow_schema(),
            Some(self.local.clone()),
            Vec::new(),
            Some(&self.local),
        )
    }

    /// The rows of a materialized relay another server owns and this one replicates.
    async fn replicated_rows(&self, run: u64) -> MaterializedRelayStateAssignment {
        let schema = row(0).arrow_schema();
        self.runtime
            .prepare_materialized_stream_restore(&rows(run), &schema)
            .await
            .assured("the relay's stored rows open");
        self.runtime.replicated_materialized_stream_state(
            rows(run),
            schema,
            Some(named("node-1")),
            vec![self.local.clone()],
            Some(&self.local),
        )
    }

    /// The revision this server's store selects for `placement` once `writer` made its last write.
    async fn saved_by(
        &self,
        writer: Option<CheckpointWriter>,
        placement: &RuntimeStatePlacement,
    ) -> Option<CheckpointRevision> {
        writer
            .assured("a server with a state store starts the checkpoint writer")
            .write_last();
        self.runtime
            .inner
            .state_snapshot_tasks
            .wait_for_domain(&placement.domain)
            .await;
        self.store()
            .latest_checkpoint_revision(placement)
            .assured("the stored revision reads back")
    }

    async fn saved_offsets(
        &self,
        state: &KafkaOffsetStateAssignment,
    ) -> Option<CheckpointRevision> {
        let writer = self
            .runtime
            .spawn_kafka_offset_snapshot_task(state.persistence.clone());
        self.saved_by(writer, state.persistence.read().placement())
            .await
    }

    async fn saved_rows(
        &self,
        state: &MaterializedRelayStateAssignment,
    ) -> Option<CheckpointRevision> {
        let writer = self
            .runtime
            .spawn_materialized_stream_snapshot_task(state.persistence.clone());
        self.saved_by(writer, state.persistence.read().placement())
            .await
    }

    /// A copy of the relay's one row as the owner's run `run` sent it at revision `lsm`.
    fn copied_row(&self, run: u64, lsm: u64) -> RestoredMaterializedSnapshot {
        let row = row(lsm);
        let mut copy = RestoredMaterializedSnapshot::from_captured_generation(
            self.runtime.executor(),
            MaterializedGeneration::new(
                lsm,
                lsm,
                row.arrow_schema(),
                vec![MaterializedGenerationRecord {
                    _identity: None,
                    branch: None,
                    row,
                    standing: Default::default(),
                }],
            ),
        );
        copy.lineage = CheckpointLineage::new(run);
        copy
    }
}

fn placement(state: RuntimeState, kind: ModelKind, name: &str, run: u64) -> RuntimeStatePlacement {
    RuntimeStatePlacement {
        checkpoint_lineage: CheckpointLineage::new(run).into(),
        domain: crate::runtime::domain("default"),
        state,
        kind,
        identifier: named(name),
        unit: nervix_models::Unit::SINGLE,
        branch_key: None,
    }
}

fn offsets(run: u64) -> RuntimeStatePlacement {
    placement(
        RuntimeState::KafkaOffset,
        ModelKind::Ingestor,
        "orders",
        run,
    )
}

fn rows(run: u64) -> RuntimeStatePlacement {
    let state = RuntimeState::MaterializedRelay {
        schema: unchanged_schema_fingerprint(),
    };
    placement(state, ModelKind::Relay, "latest_orders", run)
}

fn row(value: u64) -> crate::runtime_schema::RuntimeRow {
    let value = i64::try_from(value).assured("a test revision fits i64");
    test_runtime_row([("value".to_string(), RuntimeValue::I64(value))])
}

/// The relay's row as change `value` leaves it, newer than the row of any change before.
fn newer_row(value: u64) -> crate::runtime_schema::RuntimeRow {
    let ingested_at = i64::try_from(value).assured("a test revision fits i64");
    row(value).with_ingested_at_watermarks(nervix_models::Timestamp::from_unix_nanos(ingested_at))
}

/// The offsets the owner's run `run` holds after it committed `commits` records.
fn owner_offsets(run: u64, commits: u64) -> PersistedRuntimeStateEntry {
    let state = Arc::new(
        ReplicatedKafkaOffsetState::new(offsets(run), None)
            .assured("an owner without a stored save starts empty"),
    );
    let owner =
        ReplicatedKafkaOffsetState::bind(&state, StateReplicationRoles::owned_by(None), None, 2)
            .originator
            .assured("the only server commits offsets");
    for offset in 0..commits {
        owner
            .apply_committed_offset(&DomainOffsetPosition {
                topic: "orders".to_owned(),
                partition: 0,
                offset: i64::try_from(offset).assured("a test offset fits i64"),
            })
            .assured("the owner keeps its assignment");
    }
    owner
        .read()
        .latest_snapshot()
        .assured("the owner's offsets encode")
}

/// A replica keeps its state while its owner restarts. The new run of the owner numbers its changes
/// from the last save it found on its own disk, so its copies can carry a lower number than the
/// copy the replica saved before. The replica's own save must write such a copy all the same, under
/// the run that made it: otherwise its disk keeps the ended run's offsets for good.
#[nervix_primitives::test]
async fn a_replica_saves_the_offsets_of_a_later_owner_run_that_numbers_lower() {
    let server = SavingServer::new();
    let state = server.replicated_offsets(EARLIER_RUN);
    let installer = state
        .installer
        .clone()
        .assured("the replica installs the owner's copies");
    for (run, commits) in [(EARLIER_RUN, 5), (LATER_RUN, 2)] {
        let copy = owner_offsets(run, commits);
        installer
            .install_cancellable_snapshot(
                copy.revision(),
                &copy.payload,
                &nervix_execution::Cancellation::cooperative(),
            )
            .assured("the replica takes the newer copy");
        assert_eq!(
            server.saved_offsets(&state).await,
            Some(revision(run, commits)),
            "the replica's disk holds the copy it installed last, under the run that made it"
        );
    }
}

/// The same for a materialized relay's rows.
#[nervix_primitives::test]
async fn a_replica_saves_the_rows_of_a_later_owner_run_that_numbers_lower() {
    let server = SavingServer::new();
    let state = server.replicated_rows(EARLIER_RUN).await;
    let installer = state
        .installer
        .clone()
        .assured("the replica installs the owner's copies");
    for (run, lsm) in [(EARLIER_RUN, 5), (LATER_RUN, 2)] {
        installer
            .install(server.copied_row(run, lsm))
            .assured("the replica takes the newer copy");
        assert_eq!(
            server.saved_rows(&state).await,
            Some(revision(run, lsm)),
            "the replica's disk holds the copy it installed last, under the run that made it"
        );
    }
}

/// A replica that restarts together with its owner loads its own save, a copy of the ended run, and
/// is placed under the new run. Until the new run's first copy arrives it holds nothing of that run,
/// so its writer must not file what it holds under it: the number of the ended run's copy would
/// then hide every copy of the new run that numbers lower.
#[nervix_primitives::test]
async fn a_restarted_replica_never_files_offsets_under_an_owner_run_that_did_not_make_them() {
    let server = SavingServer::new();
    server
        .store()
        .persist_captured_snapshot(&offsets(EARLIER_RUN), &owner_offsets(EARLIER_RUN, 5))
        .assured("the ended process saved its copy");
    let state = server.replicated_offsets(LATER_RUN);
    assert_eq!(
        server.saved_offsets(&state).await,
        Some(revision(EARLIER_RUN, 5))
    );
}

/// The same for a materialized relay's rows.
#[nervix_primitives::test]
async fn a_restarted_replica_never_files_rows_under_an_owner_run_that_did_not_make_them() {
    let server = SavingServer::new();
    let ended = server.replicated_rows(EARLIER_RUN).await;
    ended
        .installer
        .as_ref()
        .assured("the replica installs the owner's copies")
        .install(server.copied_row(EARLIER_RUN, 5))
        .assured("the replica takes the copy");
    assert_eq!(
        server.saved_rows(&ended).await,
        Some(revision(EARLIER_RUN, 5))
    );
    // The process ends: only its store is left.
    server
        .runtime
        .inner
        .replicated_materialized_stream_states
        .remove(&rows(EARLIER_RUN));

    let state = server.replicated_rows(LATER_RUN).await;
    assert_eq!(
        state.persistence.read().current_revision(),
        revision(EARLIER_RUN, 5)
    );
    assert_eq!(
        server.saved_rows(&state).await,
        Some(revision(EARLIER_RUN, 5))
    );
}

/// A server that owned the offsets and now replicates them still holds what it committed itself, and
/// saves it under its own run. The next owner numbers its run from the save it took over, so its
/// first copy can carry a lower number, and this server saves that one too.
#[nervix_primitives::test]
async fn a_former_owner_saves_its_own_offsets_and_then_the_next_owners_copy() {
    let server = SavingServer::new();
    let owned = server.owned_offsets(EARLIER_RUN);
    let originator = owned
        .originator
        .assured("the owner commits its own offsets");
    for offset in 0..5 {
        originator
            .apply_committed_offset(&DomainOffsetPosition {
                topic: "orders".to_owned(),
                partition: 0,
                offset,
            })
            .assured("the owner keeps its assignment");
    }

    let replicated = server.replicated_offsets(EARLIER_RUN);
    assert_eq!(
        server.saved_offsets(&replicated).await,
        Some(revision(EARLIER_RUN, 5)),
        "what the server committed as the owner stays in the run it committed it in"
    );
    let copy = owner_offsets(LATER_RUN, 2);
    replicated
        .installer
        .as_ref()
        .assured("the replica installs the next owner's copies")
        .install_cancellable_snapshot(
            copy.revision(),
            &copy.payload,
            &nervix_execution::Cancellation::cooperative(),
        )
        .assured("the replica takes the next owner's copy");
    assert_eq!(
        server.saved_offsets(&replicated).await,
        Some(revision(LATER_RUN, 2))
    );
}

/// The same for a materialized relay's rows. The rows this server applied as the owner have to keep
/// the run it applied them in: filed under any other, they would hide the next owner's copy, or lose
/// to an older one.
#[nervix_primitives::test]
async fn a_former_owner_saves_its_own_rows_and_then_the_next_owners_copy() {
    let server = SavingServer::new();
    let mut owned = server.owned_rows(EARLIER_RUN);
    let originator = owned
        .originator
        .as_mut()
        .assured("the owner keeps its own rows");
    for change in 1..=5 {
        originator
            .update_last_by_timestamp(&None, newer_row(change))
            .assured("the owner keeps its assignment")
            .assured("a newer row replaces the one before it");
    }

    let replicated = server.replicated_rows(EARLIER_RUN).await;
    assert_eq!(
        server.saved_rows(&replicated).await,
        Some(revision(EARLIER_RUN, 5)),
        "what the server applied as the owner stays in the run it applied it in"
    );
    replicated
        .installer
        .as_ref()
        .assured("the replica installs the next owner's copies")
        .install(server.copied_row(LATER_RUN, 2))
        .assured("the replica takes the next owner's copy");
    assert_eq!(
        server.saved_rows(&replicated).await,
        Some(revision(LATER_RUN, 2))
    );
}

/// A recovery of a lost owner's offsets compares the surviving copies by run and number, and this
/// server's own copy is one of them. It counts under the run that made it, although the server has
/// replicated the offsets since an earlier run of the owner. Filed under that earlier run, it would
/// lose to any older copy of the later run, or to nothing at all.
#[nervix_primitives::test]
async fn a_recovery_finds_this_servers_own_copy_under_the_owner_run_that_made_it() {
    let server = SavingServer::new();
    let state = server.replicated_offsets(EARLIER_RUN);
    let copy = owner_offsets(LATER_RUN, 2);
    state
        .installer
        .as_ref()
        .assured("the replica installs the owner's copies")
        .install_cancellable_snapshot(
            copy.revision(),
            &copy.payload,
            &nervix_execution::Cancellation::cooperative(),
        )
        .assured("the replica takes the copy of the owner's later run");
    let recovered = server
        .runtime
        .forced_recovery_checkpoint(
            &offsets(LATER_RUN),
            None,
            &[],
            Instant::now() + Duration::from_secs(60),
        )
        .await
        .assured("a recovery with one surviving copy completes");
    let found = recovered
        .copy
        .assured("the server's own copy survives the owner");
    assert_eq!(found.metadata().revision(), revision(LATER_RUN, 2));
}

/// The control: the owner itself goes on from its own save under its new run, and saves it so.
#[nervix_primitives::test]
async fn a_restarted_owner_saves_what_it_restored_under_its_new_run() {
    let server = SavingServer::new();
    server
        .store()
        .persist_captured_snapshot(&offsets(EARLIER_RUN), &owner_offsets(EARLIER_RUN, 5))
        .assured("the ended process saved its offsets");
    let state = server.owned_offsets(LATER_RUN);
    assert_eq!(
        server.saved_offsets(&state).await,
        Some(revision(LATER_RUN, 5))
    );
}

#[path = "asked_save_tests.rs"]
mod asked;

#[path = "empty_copy_tests.rs"]
mod empty_copies;

#[path = "equal_copy_tests.rs"]
mod equal_copies;
