//! What a sync gets when it asks the one writer of a state to save it now: a Kafka ingestor's
//! offsets, a materialized relay's rows, or the totals of an ingestor's metrics.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** That such a writer answers once the store holds the state as it is, and writes only
//!   what it has not saved yet. How a save ends that the store refuses, or whose writer ends first.
//!   The owner run a replica files a copy under that it saves for a sync.
//! - **Depends on.** The server of the replica-save tests, whose store can fail a write, and the
//!   production writers with the originators and installers of their states.
//! - **Must not know.** Which sync asks, how a copy travelled, placement decisions or connectors.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_checkpoint_replication::SaveAnswer;
use nervix_models::{LocalDatabaseOperation, LocalDatabaseStore};
use nervix_primitives::time::timeout;

use super::*;
use crate::{
    metrics::{BatchMetricsHandle, NodeBatchMetricsSpec, RuntimeMetrics},
    runtime::row_value,
};

/// How long a test waits for a writer before it fails.
const WAIT: Duration = Duration::from_secs(30);

/// A state that one writer saves whole.
#[derive(Debug, Clone, Copy)]
enum SavedWhole {
    Offsets,
    Rows,
    Totals,
}

impl SavedWhole {
    const ALL: [Self; 3] = [Self::Offsets, Self::Rows, Self::Totals];

    fn kind(self) -> RuntimeStateKind {
        match self {
            Self::Offsets => RuntimeStateKind::KafkaOffset,
            Self::Rows => RuntimeStateKind::MaterializedRelay,
            Self::Totals => RuntimeStateKind::BranchAggregated,
        }
    }
}

/// What changes a state on the server that owns it.
enum StateOwner {
    /// The ingestor that commits its offsets.
    Offsets(KafkaOffsetStateAssignment),
    /// The task that keeps the relay's one row.
    Rows(MaterializedRelayStateAssignment),
    /// The ingestor that counts the messages it sent, and the state their total is saved from.
    Totals {
        sent: BatchMetricsHandle,
        state: Arc<ReplicatedBranchAggregatedState>,
    },
}

/// What the store holds of a state: the revision it filed the state under, and the number of the
/// newest change in it.
#[derive(Debug, PartialEq, Eq)]
struct StoredState {
    revision: CheckpointRevision,
    change: u64,
}

/// A state this server owns, on a server of its own.
///
/// Its changes are numbered from 1, and each leaves its number in the state: as the next offset of
/// the one partition, the value of the relay's one row, or the count of the messages sent.
struct OwnedState {
    server: SavingServer,
    owner: StateOwner,
    changes: u64,
}

impl OwnedState {
    /// A state that has not changed yet.
    fn new(saved: SavedWhole) -> Self {
        let server = SavingServer::new();
        let owner = match saved {
            SavedWhole::Offsets => StateOwner::Offsets(server.owned_offsets(EARLIER_RUN)),
            SavedWhole::Rows => StateOwner::Rows(server.owned_rows(EARLIER_RUN)),
            SavedWhole::Totals => server.owned_totals(EARLIER_RUN),
        };
        Self {
            server,
            owner,
            changes: 0,
        }
    }

    fn placement(&self) -> &RuntimeStatePlacement {
        match &self.owner {
            StateOwner::Offsets(offsets) => offsets.persistence.read().placement(),
            StateOwner::Rows(rows) => rows.persistence.read().placement(),
            StateOwner::Totals { state, .. } => &state.placement,
        }
    }

    /// Starts the writer that saves the state.
    fn start_writer(&self) -> CheckpointWriter {
        let runtime = &self.server.runtime;
        let writer = match &self.owner {
            StateOwner::Offsets(offsets) => {
                runtime.spawn_kafka_offset_snapshot_task(offsets.persistence.clone())
            }
            StateOwner::Rows(rows) => {
                runtime.spawn_materialized_stream_snapshot_task(rows.persistence.clone())
            }
            StateOwner::Totals { state, .. } => {
                runtime.spawn_branch_aggregated_snapshot_task(state.clone())
            }
        };
        writer.assured("a server with a state store starts the checkpoint writer")
    }

    /// Changes the state once more.
    fn change(&mut self) {
        let change = self
            .changes
            .checked_add(1)
            .assured("a test makes a handful of changes");
        match &mut self.owner {
            StateOwner::Offsets(offsets) => {
                offsets
                    .originator
                    .as_ref()
                    .assured("the owner commits its own offsets")
                    .apply_committed_offset(&DomainOffsetPosition {
                        topic: "orders".to_owned(),
                        partition: 0,
                        offset: i64::try_from(change).assured("a test offset fits i64"),
                    })
                    .assured("the owner keeps its assignment");
            }
            StateOwner::Rows(rows) => {
                rows.originator
                    .as_mut()
                    .assured("the owner keeps its own rows")
                    .update_last_by_timestamp(&None, newer_row(change))
                    .assured("the owner keeps its assignment")
                    .assured("a newer row replaces the one before it");
            }
            StateOwner::Totals { sent, state } => {
                sent.observe(1, 64, None);
                state.mark_metrics_updated();
            }
        }
        self.changes = change;
    }

    /// What the store holds once the state is saved as it is.
    fn as_it_is(&self) -> StoredState {
        StoredState {
            revision: revision(EARLIER_RUN, self.changes),
            change: self.changes,
        }
    }

    /// What the store holds of the state, or nothing before it took a save.
    async fn stored(&self) -> Option<StoredState> {
        let saved = self
            .server
            .store()
            .latest_snapshot(self.placement())
            .assured("the saved state reads back")?;
        let revision = saved.revision();
        let change = match &self.owner {
            StateOwner::Offsets(_) => self.saved_offset(saved),
            StateOwner::Rows(_) => self.saved_row(&saved).await,
            StateOwner::Totals { .. } => self.saved_total(saved),
        };
        Some(StoredState { revision, change })
    }

    /// Where the saved offsets have the partition resume.
    fn saved_offset(&self, saved: PersistedRuntimeStateEntry) -> u64 {
        let state = ReplicatedKafkaOffsetState::new(self.placement().clone(), Some(saved))
            .assured("the saved offsets decode");
        let offset = ReplicatedKafkaOffsetState::read(&Arc::new(state))
            .next_offset("orders", 0)
            .assured("the saved offsets name the partition");
        u64::try_from(offset).assured("a test commits no negative offset")
    }

    /// The value of the one saved row.
    async fn saved_row(&self, saved: &PersistedRuntimeStateEntry) -> u64 {
        let executor = self.server.runtime.executor();
        let rows = RestoredMaterializedSnapshot::open_relay(
            executor,
            &row(0).arrow_schema(),
            RelayContainerSource::Sealed(SealedSource::borrowed(executor, &saved.payload)),
        )
        .await
        .assured("the saved rows open");
        let [saved] = rows.records.as_slice() else {
            panic!("the relay keeps one row, found {}", rows.records.len());
        };
        let value = row_value(&saved.row, "value");
        let Some(RuntimeValue::I64(value)) = value else {
            panic!("a saved row holds an I64, found {value:?}");
        };
        u64::try_from(value).assured("a test row holds no negative value")
    }

    /// How many messages the saved totals count, as a server reads them that restarts from them.
    fn saved_total(&self, saved: PersistedRuntimeStateEntry) -> u64 {
        let placement = self.placement();
        let metrics = RuntimeMetrics::default();
        ReplicatedBranchAggregatedState::new(
            placement.clone(),
            Some(self.server.local.clone()),
            &metrics,
            Some(saved),
        )
        .assured("the saved totals decode");
        let mut total = 0_u64;
        for line in
            metrics.describe_global_target(&placement.domain, "INGESTOR", &placement.identifier)
        {
            let Some(counter) = line.trim_start().strip_prefix("messages_total sent ") else {
                continue;
            };
            let count = counter
                .split_whitespace()
                .find_map(|field| field.strip_prefix("total="))
                .assured("a counter names its total")
                .parse::<u64>()
                .assured("the total of a counter is a whole number");
            total = total
                .checked_add(count)
                .assured("a test counts a handful of messages");
        }
        total
    }

    /// Waits until every writer of the state has ended.
    async fn until_writers_end(&self) {
        let writers = &self.server.runtime.inner.state_snapshot_tasks;
        timeout(WAIT, writers.wait_for_domain(&self.placement().domain))
            .await
            .assured("a writer that was told to write last ends in time");
    }
}

impl SavingServer {
    /// The totals of an ingestor's metrics, which this server owns.
    fn owned_totals(&self, run: u64) -> StateOwner {
        let placement = placement(
            RuntimeState::BranchAggregated,
            ModelKind::Ingestor,
            "orders",
            run,
        );
        let relay = named::<RelayName>("received_orders");
        let sent = self
            .runtime
            .inner
            .metrics
            .resolve_node_batch_metrics(NodeBatchMetricsSpec {
                unit: placement.unit,
                domain: &placement.domain,
                kind: placement.kind,
                node: &placement.identifier,
                relay: &relay,
                physical_node_id: Some(&self.local),
                direction: "sent",
                branch: None,
            });
        let state = self
            .runtime
            .replicated_branch_aggregated_state(placement, Some(self.local.clone()), true)
            .assured("the totals initialize");
        StateOwner::Totals { sent, state }
    }

    /// Has the store report its next write as failed.
    fn fail_next_write(&self) {
        self.failures.fail_next(
            LocalDatabase::Node,
            LocalDatabaseStore::RuntimeState,
            LocalDatabaseOperation::Write,
        );
    }

    /// How many writes the store reported as failed.
    fn failed_writes(&self) -> usize {
        self.failures.failures().len()
    }
}

/// What a sync that waits for `asked` is told.
async fn answer_to(asked: &AskedUnitSave) -> SaveAnswer {
    timeout(WAIT, asked.answer())
        .await
        .assured("the writer answers a sync, or ends its save")
}

/// What a sync is told that asks `writer` to save its state now.
async fn answer_of(writer: &CheckpointWriter) -> SaveAnswer {
    let asked = writer.saves().ask();
    assert_eq!(asked.writers(), 1, "one writer saves the state");
    answer_to(&asked).await
}

/// A sync asks for the state as it is now. The writer saves it at once, however far away its own
/// next save is, and answers when the store has it. A writer that left the save to its own time, or
/// answered before the store had the copy, would have the sync report changes as saved that a crash
/// still loses. One that counted a state as saved for good would do so from the second sync on.
#[nervix_primitives::test]
async fn a_writer_answers_a_sync_once_the_store_holds_every_change() {
    for saved in SavedWhole::ALL {
        nervix_primitives::task::consume_budget().await;
        let mut state = OwnedState::new(saved);
        let writer = state.start_writer();
        assert_eq!(
            writer.state(),
            saved.kind(),
            "a sync tells the writer by the state it saves"
        );
        for _ in 0..2 {
            nervix_primitives::task::consume_budget().await;
            state.change();
            state.change();
            assert_eq!(answer_of(&writer).await, SaveAnswer::Saved, "{saved:?}");
            assert_eq!(
                state.stored().await,
                Some(state.as_it_is()),
                "{saved:?}: the store holds the state with its last change"
            );
        }
        writer.abort().await;
    }
}

/// A state that did not change since it was saved needs no write, however often a sync asks for it.
/// Here the store would report the next write as failed, and nothing fails. A writer that stored the
/// same copy again would have every sync of a quiet domain write all of its state.
#[nervix_primitives::test]
async fn a_writer_does_not_store_an_unchanged_state_again_for_a_sync() {
    for saved in SavedWhole::ALL {
        nervix_primitives::task::consume_budget().await;
        let mut state = OwnedState::new(saved);
        let writer = state.start_writer();
        state.change();
        assert_eq!(answer_of(&writer).await, SaveAnswer::Saved, "{saved:?}");

        state.server.fail_next_write();
        assert_eq!(answer_of(&writer).await, SaveAnswer::Saved, "{saved:?}");
        assert_eq!(
            state.server.failed_writes(),
            0,
            "{saved:?}: the writer has nothing to store"
        );
        writer.abort().await;
    }
}

/// A sync is told when the store refuses the state, and the next sync has it stored although it did
/// not change since. The store refuses it twice here: a writer that took a refused copy for a saved
/// one would answer the second sync without a write, and the state would be on the disk only after
/// its next change.
#[nervix_primitives::test]
async fn a_writer_stores_for_the_next_sync_what_the_store_refused() {
    for saved in SavedWhole::ALL {
        nervix_primitives::task::consume_budget().await;
        let mut state = OwnedState::new(saved);
        let writer = state.start_writer();
        state.change();
        for refused in 1..=2 {
            nervix_primitives::task::consume_budget().await;
            state.server.fail_next_write();
            assert_eq!(answer_of(&writer).await, SaveAnswer::Failed, "{saved:?}");
            assert_eq!(
                state.server.failed_writes(),
                refused,
                "{saved:?}: each sync has the writer try again"
            );
        }

        assert_eq!(answer_of(&writer).await, SaveAnswer::Saved, "{saved:?}");
        assert_eq!(
            state.stored().await,
            Some(state.as_it_is()),
            "{saved:?}: the store holds the state with its last change"
        );
        writer.abort().await;
    }
}

/// A reassignment ends a state's writer without a last write and starts another. The sync that
/// waits for the ended one hears of it and asks its successor, which saves what the first one left.
/// A writer that ended with its save open would have the sync wait forever, and one that answered as
/// it ended would have it report changes as saved that the store never had.
#[nervix_primitives::test]
async fn a_writer_that_is_replaced_leaves_a_sync_to_its_successor() {
    for saved in SavedWhole::ALL {
        nervix_primitives::task::consume_budget().await;
        let mut state = OwnedState::new(saved);
        state.change();
        let replaced = state.start_writer();
        // A writer hears of a save once the sync waits for the answer, which this one does only
        // after the writer is gone.
        let asked = replaced.saves().ask();
        replaced.abort().await;
        assert_eq!(
            answer_to(&asked).await,
            SaveAnswer::Interrupted,
            "{saved:?}"
        );
        assert_eq!(
            state.stored().await,
            None,
            "{saved:?}: the first writer saved nothing"
        );

        let successor = state.start_writer();
        assert_eq!(answer_of(&successor).await, SaveAnswer::Saved, "{saved:?}");
        assert_eq!(
            state.stored().await,
            Some(state.as_it_is()),
            "{saved:?}: the store holds the state with its last change"
        );
        successor.abort().await;
    }
}

/// The last write of a state that stops holds everything the state had, so it answers a sync that
/// waits. Without that answer the sync would look for another writer of a state that has none left.
#[nervix_primitives::test]
async fn a_writer_that_writes_last_answers_a_sync_with_that_write() {
    for saved in SavedWhole::ALL {
        nervix_primitives::task::consume_budget().await;
        let mut state = OwnedState::new(saved);
        state.change();
        let writer = state.start_writer();
        let asked = writer.saves().ask();

        writer.write_last();
        state.until_writers_end().await;

        assert_eq!(answer_to(&asked).await, SaveAnswer::Saved, "{saved:?}");
        assert_eq!(
            state.stored().await,
            Some(state.as_it_is()),
            "{saved:?}: the store holds the state with its last change"
        );
    }
}

/// A last write that the store refuses saved nothing, so the sync is not told that it did. A writer
/// that answered with whatever its last write was would have the sync report the last changes as
/// saved, and the restart after the stop would start without them.
#[nervix_primitives::test]
async fn a_writer_whose_last_write_fails_interrupts_a_sync() {
    for saved in SavedWhole::ALL {
        nervix_primitives::task::consume_budget().await;
        let mut state = OwnedState::new(saved);
        state.change();
        let writer = state.start_writer();
        let asked = writer.saves().ask();

        state.server.fail_next_write();
        writer.write_last();
        state.until_writers_end().await;

        assert_eq!(
            answer_to(&asked).await,
            SaveAnswer::Interrupted,
            "{saved:?}"
        );
        assert_eq!(
            state.server.failed_writes(),
            1,
            "{saved:?}: the last write failed"
        );
    }
}

/// A replica takes offsets and rows into memory, and a sync has it store them before the copy
/// counts. It files each copy under the owner run that made it. The owner's next run goes on from
/// the last save on its own disk, so it can number its changes lower than the run before. Filed
/// under the replica's own run, such a copy would lose to the older one, and the sync would wait for
/// a copy that the replica holds.
#[nervix_primitives::test]
async fn a_replica_files_what_it_saves_for_a_sync_under_the_run_that_made_it() {
    let server = SavingServer::new();
    let offsets = server.replicated_offsets(EARLIER_RUN);
    let rows = server.replicated_rows(EARLIER_RUN).await;
    let offsets_writer = server
        .runtime
        .spawn_kafka_offset_snapshot_task(offsets.persistence.clone())
        .assured("a server with a state store starts the checkpoint writer");
    let rows_writer = server
        .runtime
        .spawn_materialized_stream_snapshot_task(rows.persistence.clone())
        .assured("a server with a state store starts the checkpoint writer");
    for (run, changes) in [(EARLIER_RUN, 5), (LATER_RUN, 2)] {
        nervix_primitives::task::consume_budget().await;
        let copy = owner_offsets(run, changes);
        offsets
            .installer
            .as_ref()
            .assured("the replica installs the owner's offsets")
            .install_cancellable_snapshot(
                copy.revision(),
                &copy.payload,
                &nervix_execution::Cancellation::cooperative(),
            )
            .assured("the replica takes the newer offsets");
        rows.installer
            .as_ref()
            .assured("the replica installs the owner's rows")
            .install(server.copied_row(run, changes))
            .assured("the replica takes the newer rows");

        for (writer, read) in [
            (&offsets_writer, offsets.persistence.read().placement()),
            (&rows_writer, rows.persistence.read().placement()),
        ] {
            nervix_primitives::task::consume_budget().await;
            assert_eq!(answer_of(writer).await, SaveAnswer::Saved);
            assert_eq!(
                server
                    .store()
                    .latest_checkpoint_revision(read)
                    .assured("the stored revision reads back"),
                Some(revision(run, changes)),
                "{:?}: the replica's disk holds the copy it took last",
                writer.state()
            );
        }
    }
    offsets_writer.abort().await;
    rows_writer.abort().await;
}
