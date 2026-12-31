//! What a replica of a materialized relay has on its disk once it said that it has the rows.
//!
//! Layer: test harness.
//! - **Owns.** Tests that a replica confirms the rows of a relay only once its store has them for
//!   good: when its power fails right after, when a write failed, when rows reached its memory
//!   alone, when its memory is ahead of what it stores, when something else left a newer copy in
//!   its store and when rows of its own would replace the copy. Also that it writes each copy
//!   once, as the rows' owner sent it, and forces it to disk once.
//! - **Depends on.** The two connected nodes, the production tasks that save, offer and copy a
//!   relay's rows, the wait of a unit for its replicas, and the nodes' state stores.
//! - **Must not know.** Which unit gives a row up once such a wait has ended, or how a failover
//!   chooses among copies.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{path::Path, time::Duration};

use fjall::Database;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    CheckpointLineage, CheckpointRevision, ClusterNodeName, LocalDatabase, LocalDatabaseOperation,
    LocalDatabaseStore, ModelKind, ModelName, ParseAsType, SchemaFingerprint, Timestamp, Unit,
};
use nervix_primitives::{
    sync::{Arc, CancellationToken, StdArc, watch},
    task::JoinHandle,
    time::{sleep, timeout},
};

use super::{
    Runtime, RuntimeStateKind, RuntimeStateStore,
    connected_pair_fixtures::{
        ConnectedPair, NEVER_PERIODIC, PATIENCE, forget_earlier_wakeups,
        materialized_relay_schedule, relay_unit,
    },
    replica_confirmation::{TakenOver, WhileMissing},
    stored_relay_copy::RelayReplica,
};
use crate::{
    runtime::{
        CheckpointMetadata, CheckpointWriter, MaterializedRelaySnapshotInstaller,
        MaterializedRelayStateAssignment, MaterializedRelayStateOriginator,
        MaterializedRelayStatePersistence, MaterializedRelayStateRead, PersistedRuntimeStateEntry,
        UnitCopies,
        state_store::copies::ReceivedCopy,
        test_fixtures::{domain, named, test_schema},
    },
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// The owner's run in which the relay takes its rows.
const RUN: CheckpointLineage = CheckpointLineage::new(10);

/// The run a promotion of the replica's node begins.
const LATER_RUN: CheckpointLineage = CheckpointLineage::new(11);

/// The latest row of one relay on the node that owns it and on the node that replicates it.
///
/// Each node's own writer runs, and its regular save is an hour away. The owner saves a row and
/// offers it to its replica as soon as the unit asks for that, as a unit does with a row it took
/// over from the partition the row's key moved out of.
struct CopiedRelay {
    pair: ConnectedPair,
    rows: MaterializedRelayStateOriginator,
    copy: MaterializedRelaySnapshotInstaller,
    /// What the replica has of the rows, for its writer and for the task that copies them.
    copied_rows: MaterializedRelayStatePersistence,
    /// Holds the owner's writer, which would make its last write without it.
    _owner_writer: CheckpointWriter,
    replica_writer: Option<CheckpointWriter>,
    stop: watch::Sender<bool>,
    copying: Option<JoinHandle<()>>,
}

impl CopiedRelay {
    /// The relay without a row. Its replica asks for none before [`Self::start_copying`].
    async fn placed() -> Self {
        let pair = ConnectedPair::start().await;
        let _plan = pair.install_schedule(
            materialized_relay_schedule(
                &pair.owner,
                &pair.replica,
                SchemaFingerprint::from_digest([7; 32]),
            ),
            &relay_unit(),
            RUN,
        );
        let owned = Self::assigned(&pair, &pair.owner_runtime, &pair.owner);
        let copied = Self::assigned(&pair, &pair.replica_runtime, &pair.replica);
        let owner_writer = pair
            .owner_runtime
            .spawn_materialized_stream_snapshot_task(owned.persistence)
            .assured("a node with a state store saves the relay's rows");
        let replica_writer = pair
            .replica_runtime
            .spawn_materialized_stream_snapshot_task(copied.persistence.clone())
            .assured("a node with a state store saves the relay's rows");
        let (stop, _) = watch::channel(false);
        Self {
            pair,
            rows: owned
                .originator
                .assured("the relay's owner takes its records"),
            copy: copied
                .installer
                .assured("the relay's replica installs copies"),
            copied_rows: copied.persistence,
            _owner_writer: owner_writer,
            replica_writer: Some(replica_writer),
            stop,
            copying: None,
        }
    }

    /// The part of the relay's state that the schedule of `pair` gives `node`, which `runtime` is.
    fn assigned(
        pair: &ConnectedPair,
        runtime: &Runtime,
        node: &ClusterNodeName,
    ) -> MaterializedRelayStateAssignment {
        let placement = runtime
            .owner_state_placement_for_unit(
                &domain("default"),
                RuntimeStateKind::MaterializedRelay,
                ModelKind::Relay,
                named::<ModelName>("latest_orders"),
                Unit::SINGLE,
                None,
            )
            .assured("the installed schedule places the relay on both nodes");
        runtime.replicated_materialized_stream_state(
            placement,
            Self::schema(),
            Some(pair.owner.clone()),
            vec![pair.replica.clone()],
            Some(node),
        )
    }

    fn schema() -> StdArc<arrow_schema::Schema> {
        test_schema(&[("value", ParseAsType::I64)]).arrow_schema()
    }

    /// Starts the replica's task, which copies the rows from their owner.
    fn start_copying(&mut self) {
        let copying = self
            .pair
            .replica_runtime
            .spawn_materialized_stream_replica_poll_task(
                &self.stop,
                self.copy.clone(),
                self.copied_rows.clone(),
                UnitCopies::default(),
            )
            .assured("the replica's assignment names the rows' owner");
        self.copying = Some(copying);
    }

    /// Gives the relay its next row, which holds `value`, and has the owner save and offer it.
    /// Returns the revision the owner saves the row as, which names its run.
    async fn take_row(&mut self, value: i64) -> CheckpointRevision {
        let row = test_runtime_row([("value".to_string(), RuntimeValue::I64(value))])
            .with_ingested_at_watermarks(Timestamp::from_unix_nanos(value));
        self.pair
            .owner_runtime
            .apply_materialized_stream_records(&mut self.rows, &None, [row])
            .await
            .assured("the relay's owner keeps its assignment");
        let lsm = self.rows.read().current_lsm();
        self.rows.request_offer(lsm);
        CheckpointRevision::new(RUN, lsm)
    }

    /// Waits until the owner saved `revision` and the replica's node heard of that.
    async fn until_offered(&mut self, revision: CheckpointRevision) {
        timeout(PATIENCE, async {
            loop {
                nervix_primitives::task::consume_budget().await;
                let offer = self
                    .pair
                    .observed_offers
                    .recv()
                    .await
                    .assured("the replica's node hears of offers until the test ends");
                if offer.checkpoint.revision() >= revision {
                    return;
                }
            }
        })
        .await
        .expect("the owner offers the row it saved");
    }

    /// Waits for the relay's replica as a unit does before the former partition of a row it took
    /// over may forget the row.
    async fn until_confirmed(&self, revision: CheckpointRevision) {
        let rows = self.rows.read();
        let taken = TakenOver::within(rows.placement().clone(), revision.lsm);
        let ended = CancellationToken::new();
        let held = timeout(
            PATIENCE,
            self.pair
                .owner_runtime
                .until_replicas_hold(&taken, WhileMissing::Wait, &ended),
        )
        .await
        .expect("the replica confirms the row");
        assert!(held.is_some(), "the owner still owns the relay's rows");
        let confirmed = rows
            .replication()
            .with_progress(|progress| progress.held(&self.pair.replica));
        assert!(
            confirmed >= Some(revision.lsm),
            "the wait for {revision:?} ended though the replica confirmed {confirmed:?}"
        );
    }

    /// The next revision the replica confirms to the rows' owner.
    async fn next_confirmation(&mut self) -> CheckpointRevision {
        timeout(PATIENCE, self.pair.observed_acks.recv())
            .await
            .expect("the replica says what it has of the rows")
            .assured("the owner's node hears of confirmations until the test ends")
    }

    /// The replica's part in the relay, for a test that takes the place of the replica's task.
    fn replica(&self) -> RelayReplica {
        RelayReplica::new(
            &self.pair.replica_runtime,
            self.copied_rows.clone(),
            self.copy.clone(),
        )
    }

    /// Makes one round of the replica's task, whose earlier rounds confirmed `on_disk`. Returns
    /// what the task would confirm next.
    async fn make_a_round(
        &self,
        on_disk: Option<CheckpointRevision>,
    ) -> Option<CheckpointRevision> {
        self.pair
            .replica_runtime
            .follow_relay_rows(&self.pair.owner, &self.replica(), on_disk)
            .await
            .assured("the rows' owner answers its replica")
    }

    /// Has the replica's node own the relay in [`LATER_RUN`] and then replicate it again, as a
    /// server does whose promotion failed once the schedule for it was committed. The rows in its
    /// memory belong to that run from here on.
    fn fail_a_promotion(&mut self) {
        let placement = self.copy.read().placement().clone();
        placement.checkpoint_lineage.store(LATER_RUN);
        let owner = &self.pair.owner;
        let replica = &self.pair.replica;
        let bind = |primary: &ClusterNodeName, replicating: &ClusterNodeName| {
            self.pair
                .replica_runtime
                .replicated_materialized_stream_state(
                    placement.clone(),
                    Self::schema(),
                    Some(primary.clone()),
                    vec![replicating.clone()],
                    Some(replica),
                )
        };
        let promoted = bind(replica, owner);
        assert!(
            promoted.originator.is_some(),
            "the promoted node owns the relay"
        );
        let demoted = bind(owner, replica);
        self.copy = demoted
            .installer
            .assured("the relay's replica installs copies");
        self.copied_rows = demoted.persistence;
    }

    /// Ends the replica's task, so nothing but its writer changes its store from here on.
    async fn stop_copying(&mut self) {
        self.stop.send_replace(true);
        if let Some(copying) = self.copying.take() {
            timeout(PATIENCE, copying)
                .await
                .expect("the replica's task ends when it is told to stop")
                .assured("nothing cancels the replica's task");
        }
    }

    /// Has the replica's own writer make its last save, and waits for it.
    async fn end_replica_writer(&mut self) {
        self.replica_writer
            .take()
            .assured("a test ends the replica's writer once")
            .write_last();
        self.pair
            .replica_runtime
            .inner
            .state_snapshot_tasks
            .wait_for_domain(&domain("default"))
            .await;
    }

    fn store_of(runtime: &Runtime) -> &Arc<RuntimeStateStore> {
        runtime
            .inner
            .state_store
            .as_ref()
            .assured("both nodes have a state store")
    }

    fn replica_store(&self) -> &Arc<RuntimeStateStore> {
        Self::store_of(&self.pair.replica_runtime)
    }

    /// What the store of `runtime` says about its copy of the rows `state` reads, if it has one.
    fn stored_copy(
        runtime: &Runtime,
        state: &MaterializedRelayStateRead,
    ) -> Option<CheckpointMetadata> {
        let selected = Self::store_of(runtime)
            .selected_copy(state.placement())
            .assured("the store reads back")?;
        Some(selected.metadata)
    }

    /// The copy the replica's store has, which is what a failover would find there.
    fn replica_copy(&self) -> Option<CheckpointMetadata> {
        Self::stored_copy(&self.pair.replica_runtime, self.copy.read())
    }

    fn owner_copy(&self) -> Option<CheckpointMetadata> {
        Self::stored_copy(&self.pair.owner_runtime, self.rows.read())
    }

    /// The copy the owner's store has, with every byte of it.
    fn stored_by_the_owner(&self) -> PersistedRuntimeStateEntry {
        let selected = Self::store_of(&self.pair.owner_runtime)
            .selected_copy(self.rows.read().placement())
            .assured("the owner's store reads back")
            .assured("the owner stored the row it offered");
        let revision = selected.metadata.revision();
        let mut reader = selected.reader;
        let mut payload = Vec::new();
        std::io::Read::read_to_end(&mut reader, &mut payload).assured("the owner's copy is whole");
        PersistedRuntimeStateEntry {
            lineage: revision.lineage,
            lsm: revision.lsm,
            payload,
        }
    }

    /// The copy the owner's store has, received into the replica's store up to its last byte, but
    /// not selected there yet.
    async fn received_from_the_owner(&self) -> ReceivedCopy {
        let sent = self.stored_by_the_owner();
        let mut copy = RuntimeStateStore::receive_copy(
            self.replica_store(),
            self.rows.read().placement(),
            CheckpointMetadata::of(&sent),
        )
        .await
        .assured("the replica's store begins the copy");
        copy.write(&sent.payload)
            .await
            .assured("the replica's store writes the copy");
        copy.finish()
            .await
            .assured("the copy has the bytes its description names")
    }

    /// Has the replica's node read the owner's newest rows into its memory, as a server does that
    /// is about to take the relay over. Returns the revision it read.
    async fn refresh_the_replicas_memory(&self) -> Option<CheckpointRevision> {
        self.pair
            .replica_runtime
            .install_materialized_snapshot_from(
                &self.pair.owner,
                self.copy.read(),
                &self.copy,
                None,
            )
            .await
            .assured("the rows' owner answers its replica")
    }

    /// The value of the relay's row on a server that starts over from `disk`, what is left of the
    /// replica's disk, or nothing when the server finds no row there.
    async fn value_left_on(&self, disk: &Path) -> Option<i64> {
        let database = Database::builder(disk)
            .open()
            .assured("what the disk kept opens as a database");
        let restarted = Runtime::with_persistence(Some(database), NEVER_PERIODIC)
            .assured("the server that starts over opens its state store");
        let placement = self.copy.read().placement().clone();
        restarted
            .prepare_materialized_stream_restore(&placement, &Self::schema())
            .await
            .assured("what the replica stored opens");
        let restored = restarted.replicated_materialized_stream_state(
            placement,
            Self::schema(),
            None,
            Vec::new(),
            None,
        );
        let record = restored.persistence.read().record(&None)?;
        let value = record
            .row
            .value_at(0)
            .assured("the relay's rows have one column");
        let Some(RuntimeValue::I64(value)) = value else {
            panic!("the relay's one column holds integers: {value:?}");
        };
        Some(value)
    }

    /// Has the replica's disk refuse the next write its store makes.
    fn refuse_the_next_write(&self) {
        self.pair.replica_failures.fail_next(
            LocalDatabase::Node,
            LocalDatabaseStore::RuntimeState,
            LocalDatabaseOperation::Write,
        );
    }

    /// Whether the replica's disk refused a write.
    fn has_refused_a_write(&self) -> bool {
        !self.pair.replica_failures.failures().is_empty()
    }

    /// Waits until the replica's store reported a failed write.
    async fn until_the_disk_refused(&self) {
        timeout(PATIENCE, async {
            while !self.has_refused_a_write() {
                nervix_primitives::task::consume_budget().await;
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the replica writes the row it was offered");
    }

    async fn shut_down(mut self) {
        self.stop_copying().await;
        self.pair.shut_down().await;
    }
}

/// The partition a row moved out of drops it once each replica of the row's new partition said that
/// it has the row, and a failover goes on from what a replica stored. So that word has to mean that
/// the row is on the replica's disk: here the replica's own regular save is an hour away, and its
/// power fails as soon as it spoke.
#[nervix_primitives::test]
async fn a_confirmed_row_is_on_the_replicas_disk_when_its_power_fails() {
    let mut relay = CopiedRelay::placed().await;
    relay
        .replica_store()
        .watch_disk(relay.pair.replica_directory());
    relay.start_copying();
    let taken = relay.take_row(10).await;

    relay.until_confirmed(taken).await;

    let disk = relay.replica_store().after_power_failure();
    assert_eq!(relay.value_left_on(disk.path()).await, Some(10));
    relay.shut_down().await;
}

/// A server that is about to take a relay over refreshes the rows it replicates from their owner,
/// into its memory. When that move fails, the server stays a replica and its task finds that the
/// owner has nothing newer than its memory. Its disk still lacks the rows then, so it stores them
/// before it says that it has them.
#[nervix_primitives::test]
async fn a_row_that_only_reached_the_replicas_memory_is_stored_before_it_is_confirmed() {
    let mut relay = CopiedRelay::placed().await;
    let taken = relay.take_row(10).await;
    assert_eq!(relay.refresh_the_replicas_memory().await, Some(taken));
    assert_eq!(relay.replica_copy(), None);

    relay.start_copying();
    relay.until_confirmed(taken).await;

    let stored = relay
        .replica_copy()
        .assured("the replica stored the row before it confirmed it");
    assert_eq!(stored.revision(), taken);
    relay.shut_down().await;
}

/// The same refresh can bring a newer row into the replica's memory while its task stores an
/// earlier one. The replica has the earlier row on its disk then, so it still confirms that one,
/// and its memory keeps the newer row.
#[nervix_primitives::test]
async fn a_replica_confirms_what_it_stored_while_its_memory_is_ahead() {
    let mut relay = CopiedRelay::placed().await;
    let stored = relay.take_row(10).await;
    relay.until_offered(stored).await;
    let received = relay.received_from_the_owner().await;
    let newer = relay.take_row(20).await;
    assert_eq!(relay.refresh_the_replicas_memory().await, Some(newer));

    let confirmable = relay
        .pair
        .replica_runtime
        .take_relay_copy(relay.replica_store(), &relay.replica(), received)
        .await
        .assured("the replica's store takes the copy");

    assert_eq!(confirmable, Some(stored));
    let copy = relay
        .replica_copy()
        .assured("the replica stored the row it may confirm");
    assert_eq!(copy.revision(), stored);
    assert_eq!(relay.copy.read().current_revision(), newer);
    relay.shut_down().await;
}

/// A planned move of the relay has the replica's store select the copy it prepared, and forces it
/// to disk only then. The replica's task can look at its store between the two. It finds a newer
/// copy there than the one it has just stored, and a power failure would still take that one away,
/// so the task forces it to disk before it says that it has it.
#[nervix_primitives::test]
async fn a_copy_that_something_else_left_in_the_store_is_on_disk_before_it_is_confirmed() {
    let mut relay = CopiedRelay::placed().await;
    relay
        .replica_store()
        .watch_disk(relay.pair.replica_directory());
    let offered = relay.take_row(10).await;
    relay.until_offered(offered).await;
    let forced = relay
        .received_from_the_owner()
        .await
        .install_if_newer()
        .await
        .assured("the replica's store takes the copy");
    assert_eq!(forced, Some(offered));
    let newer = relay.take_row(20).await;
    relay.until_offered(newer).await;
    let selected = relay
        .replica_store()
        .persist_captured_snapshot(relay.copy.read().placement(), &relay.stored_by_the_owner())
        .assured("the replica's store takes the newer copy");
    assert!(selected, "the replica's store selects the newer copy");

    let confirmable = relay
        .pair
        .replica_runtime
        .take_selected_rows(relay.replica_store(), &relay.replica(), offered, forced)
        .await
        .assured("the copy the replica's store selects opens");

    assert_eq!(confirmable, Some(newer));
    let disk = relay.replica_store().after_power_failure();
    assert_eq!(relay.value_left_on(disk.path()).await, Some(20));
    relay.shut_down().await;
}

/// A server whose promotion failed replicates the relay again, with rows in its memory that belong
/// to its own, later run. When the relay's owner goes on in the run before that, the server stores
/// the owner's next row. But its own writer then puts the rows from its memory in the place of that
/// copy, because theirs is the later run, and they lack the row. So the server never says that it
/// has it, neither in the round that brings the row nor in a later one.
#[nervix_primitives::test]
async fn a_replica_says_nothing_of_a_copy_that_its_own_later_rows_replace() {
    let mut relay = CopiedRelay::placed().await;
    let first = relay.take_row(10).await;
    relay.until_offered(first).await;
    assert_eq!(relay.make_a_round(None).await, Some(first));
    relay.fail_a_promotion();
    let next = relay.take_row(20).await;
    relay.until_offered(next).await;

    assert_eq!(relay.make_a_round(Some(first)).await, None);
    assert_eq!(relay.make_a_round(Some(first)).await, None);

    let stored = relay
        .replica_copy()
        .assured("the replica stored the owner's next row");
    assert_eq!(stored.revision(), next);
    relay.end_replica_writer().await;
    let replaced = relay
        .replica_copy()
        .assured("the replica's writer stored the rows from its memory");
    assert_eq!(
        replaced.revision(),
        CheckpointRevision::new(LATER_RUN, first.lsm)
    );
    relay.shut_down().await;
}

/// A replica's task forces the rows it confirms to disk once. The round that brings them does so,
/// and when the task is asked for the same rows again, it confirms them again without a write. Only
/// a task that has just started and finds the rows in its store forces them once more: its server
/// can have restarted, and the run before can have ended before anything forced them there.
#[nervix_primitives::test]
async fn a_replicas_task_forces_the_rows_it_confirms_to_disk_once() {
    let mut relay = CopiedRelay::placed().await;
    let taken = relay.take_row(10).await;
    relay.until_offered(taken).await;
    let before = relay.replica_store().synchronizations();
    // The task makes one round for this row and then waits, so the next one is the test's own.
    forget_earlier_wakeups(relay.copy.read().replication());
    relay.start_copying();
    assert_eq!(relay.next_confirmation().await, taken);
    let brought = relay.replica_store().synchronizations();
    assert_eq!(brought, before + 1);

    relay.copy.read().replication().announced();
    assert_eq!(relay.next_confirmation().await, taken);
    relay.stop_copying().await;
    assert_eq!(relay.replica_store().synchronizations(), brought);

    assert_eq!(relay.make_a_round(None).await, Some(taken));
    assert_eq!(relay.replica_store().synchronizations(), brought + 1);
    relay.shut_down().await;
}

/// A copy costs the replica one write. The bytes its owner sent go into its store, and its own
/// writer finds nothing left to save.
#[nervix_primitives::test]
async fn a_replica_writes_a_copy_once_as_its_owner_sent_it() {
    let mut relay = CopiedRelay::placed().await;
    relay.start_copying();
    let taken = relay.take_row(10).await;
    relay.until_confirmed(taken).await;
    relay.stop_copying().await;

    relay.refuse_the_next_write();
    relay.end_replica_writer().await;

    assert!(
        !relay.has_refused_a_write(),
        "the replica's own writer has nothing left to save of a copy it confirmed"
    );
    assert_eq!(relay.replica_copy(), relay.owner_copy());
    relay.shut_down().await;
}

/// A replica whose disk refused a copy says nothing about it. The next row its owner offers brings
/// the replica's copy up to date.
#[nervix_primitives::test]
async fn a_replica_says_nothing_of_a_row_its_disk_refused() {
    let mut relay = CopiedRelay::placed().await;
    let first = relay.take_row(10).await;
    relay.until_offered(first).await;
    // The task makes one round for this row and then waits. A round that it still owed could store
    // the refused row on a second try, and would be right to confirm it then.
    forget_earlier_wakeups(relay.copy.read().replication());
    relay.start_copying();
    relay.until_confirmed(first).await;

    relay.refuse_the_next_write();
    let refused = relay.take_row(20).await;
    relay.until_the_disk_refused().await;
    let next = relay.take_row(30).await;
    relay.until_confirmed(next).await;

    let mut confirmed = Vec::new();
    while let Ok(revision) = relay.pair.observed_acks.try_recv() {
        confirmed.push(revision);
    }
    assert!(confirmed.contains(&first), "{confirmed:?}");
    assert!(!confirmed.contains(&refused), "{confirmed:?}");
    let stored = relay
        .replica_copy()
        .assured("the replica stored the rows it confirmed");
    assert_eq!(stored.revision(), next);
    relay.shut_down().await;
}
