//! What a materialized relay's checkpoint writer stores, and what it tells the relay's replicas.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** Tests of the relay writer's saves and offers: that a save something waits for is made
//!   at once, that it tells the replicas nothing unless a sync or an offer is asked for as well,
//!   that it does not put the regular saves off, and what a writer offers that takes over from
//!   another or starts over restored rows.
//! - **Depends on.** The runtime's relay checkpoint writer, its state store, the relay's replicated
//!   state and the ledger of its offers.
//! - **Must not know.** What asks for a save or an offer, partition moves, or how an offer travels to
//!   a replica.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use fjall::Database;
use nervix_checkpoint_replication::SaveAnswer;
use nervix_models::{CheckpointLineage, ModelKind, ParseAsType, Timestamp};
use nervix_primitives::time::timeout;

use super::{tests::unchanged_schema_fingerprint, *};
use crate::{
    runtime::{
        MaterializedRelayStateOriginator, MaterializedRelayStatePersistence,
        MaterializedRelayStateRead, RuntimeState, ScheduledStateAssignment, ScheduledStateIdentity,
        domain, named, test_fixtures::RelayOffers, test_schema,
    },
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// How long a test waits for something that is due at once.
const AT_ONCE: Duration = Duration::from_secs(30);

/// A snapshot interval that no test sees the end of.
const MUCH_LATER: Duration = Duration::from_secs(3_600);

/// The rows of one relay on a node with a state store. The node has taken the relay's schedule, so
/// it offers the relay's replicas what the relay's writer tells it to.
struct StoredRelay {
    runtime: Runtime,
    placement: RuntimeStatePlacement,
    state: MaterializedRelayStateOriginator,
    persistence: MaterializedRelayStatePersistence,
    offers: RelayOffers,
    _directory: tempfile::TempDir,
}

impl StoredRelay {
    /// The relay without a row, on a node that saves it every `interval`.
    fn new(interval: Duration) -> Self {
        let directory = tempfile::tempdir().assured("the test host provides a temporary directory");
        let database = Database::builder(directory.path())
            .open()
            .assured("a new directory opens as a database");
        let runtime = Runtime::with_persistence(Some(database), interval)
            .assured("the runtime opens its state store");
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: CheckpointLineage::new(0).into(),
            domain: domain("default"),
            state: RuntimeState::MaterializedRelay {
                schema: unchanged_schema_fingerprint(),
            },
            kind: ModelKind::Relay,
            identifier: named("latest_orders"),
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        };
        runtime.publish_state_assignment(
            placement.entity(),
            ScheduledStateAssignment {
                identity: ScheduledStateIdentity {
                    inferencer_model: None,
                    schema_fingerprint: unchanged_schema_fingerprint(),
                    wasm_state_generations: None,
                },
                checkpoint_owners: None,
                checkpoint_lineage: CheckpointLineage::new(0),
            },
        );
        let (state, persistence) = Self::installed(&runtime, &placement);
        let offers = RelayOffers::of(state.read());
        Self {
            runtime,
            placement,
            state,
            persistence,
            offers,
            _directory: directory,
        }
    }

    /// The relay's state on `runtime`, over the rows prepared for it, if any were.
    fn installed(
        runtime: &Runtime,
        placement: &RuntimeStatePlacement,
    ) -> (
        MaterializedRelayStateOriginator,
        MaterializedRelayStatePersistence,
    ) {
        let assignment = runtime.replicated_materialized_stream_state(
            placement.clone(),
            test_schema(&[("value", ParseAsType::I64)]).arrow_schema(),
            None,
            Vec::new(),
            None,
        );
        let state = assignment
            .originator
            .assured("a relay without an owner is this process's own");
        (state, assignment.persistence)
    }

    /// Ends the relay's graph on its node and starts it again, which restores the stored rows.
    async fn restart(&mut self) {
        self.runtime
            .inner
            .replicated_materialized_stream_states
            .remove(&self.placement);
        self.runtime
            .prepare_materialized_stream_restore(
                &self.placement,
                &test_schema(&[("value", ParseAsType::I64)]).arrow_schema(),
            )
            .await
            .assured("the stored rows open");
        (self.state, self.persistence) = Self::installed(&self.runtime, &self.placement);
        self.offers = RelayOffers::of(self.state.read());
    }

    fn start_writer(&self) -> CheckpointWriter {
        self.runtime
            .spawn_materialized_stream_snapshot_task(self.persistence.clone())
            .assured("a node with a state store writes the relay's checkpoints")
    }

    /// Applies a row newer than every one before it.
    async fn take_row(&mut self) {
        let number = i64::try_from(self.state.read().current_lsm())
            .assured("a test relay takes a handful of rows");
        let row = test_runtime_row([("value".to_string(), RuntimeValue::I64(number))])
            .with_ingested_at_watermarks(Timestamp::from_unix_nanos(number));
        self.runtime
            .apply_materialized_stream_records(&mut self.state, &None, [row])
            .await
            .assured("the test relay's assignment stays authoritative");
    }

    /// Asks the relay's writer to save its newest revision now, and waits until it has.
    async fn save_now(&self) {
        let revision = self.state.read().current_lsm();
        self.state.request_save(revision);
        self.until(|read| read.persisted_lsm() == Some(revision))
            .await;
    }

    /// Asks the relay's writer to offer the replicas its newest revision now, and waits until it
    /// has.
    async fn offer_now(&self) {
        let revision = self.state.read().current_lsm();
        self.state.request_offer(revision);
        self.until(|read| read.offered_lsm() == Some(revision))
            .await;
    }

    /// Waits until the relay's writer has done what `done` looks for.
    async fn until(&self, done: impl Fn(&MaterializedRelayStateRead) -> bool) {
        let read = self.state.read();
        let mut saves = read.save_progress();
        timeout(AT_ONCE, async {
            while !done(read) {
                nervix_primitives::task::consume_budget().await;
                saves
                    .changed()
                    .await
                    .assured("the relay's state announces its saves while it is read here");
            }
        })
        .await
        .assured("the writer does not wait for its interval");
    }

    /// Has `writer` make its last write, which is a regular one, and waits for it.
    async fn end(&self, writer: CheckpointWriter) {
        writer.write_last();
        self.runtime
            .inner
            .state_snapshot_tasks
            .wait_for_domain(&self.placement.domain)
            .await;
    }
}

/// A relay's unit can ask for a save before the writer's task first runs. The writer still saves at
/// once, long before its interval ends.
#[nervix_primitives::test]
async fn a_save_asked_for_before_the_writer_first_runs_is_made_at_once() {
    let mut relay = StoredRelay::new(MUCH_LATER);
    relay.take_row().await;
    let _writer = relay.start_writer();
    // The test's runtime has one thread, so the writer's task has not run yet.
    relay.save_now().await;
    assert!(!relay.persistence.is_dirty());
}

/// A unit asks for a save to confirm that it forgot rows it gave away. Its replicas hear of that
/// only with the next regular save: the replicas of the unit that took the rows over may not hold
/// them yet, so the rows these replicas keep may be the last ones beside that unit's own.
#[nervix_primitives::test]
async fn a_save_that_was_asked_for_is_offered_to_the_replicas_with_the_next_regular_one() {
    let mut relay = StoredRelay::new(MUCH_LATER);
    let writer = relay.start_writer();
    relay.take_row().await;
    relay.save_now().await;
    assert_eq!(
        relay.offers.newest(),
        None,
        "a save made ahead of its time tells the replicas nothing"
    );

    relay.end(writer).await;
    assert_eq!(
        relay.offers.newest(),
        Some(1),
        "the regular save offers what is stored, though nothing was left to store"
    );
}

/// A sync wants what the relay holds on its replicas as well. So they are offered what is stored as
/// soon as the writer has saved for it, long before the next regular save, also when the unit had it
/// stored already to confirm that it forgot a row.
#[nervix_primitives::test]
async fn a_save_for_a_sync_is_offered_to_the_replicas_at_once() {
    let mut relay = StoredRelay::new(MUCH_LATER);
    let writer = relay.start_writer();
    relay.take_row().await;
    relay.save_now().await;
    assert_eq!(relay.offers.newest(), None);

    let answer = timeout(AT_ONCE, writer.saves().ask().answer())
        .await
        .assured("the writer does not wait for its interval");
    assert_eq!(answer, SaveAnswer::Saved);
    assert_eq!(
        relay.offers.newest(),
        Some(1),
        "the replicas hear of what is stored, though nothing was left to store"
    );
}

/// Another unit can wait until this one's replicas were offered a row. They then hear of the rows at
/// once, whether the node had stored them before or stores them for that.
#[nervix_primitives::test]
async fn an_offer_that_was_asked_for_is_made_at_once() {
    let mut relay = StoredRelay::new(MUCH_LATER);
    let _writer = relay.start_writer();
    relay.take_row().await;
    relay.save_now().await;
    assert_eq!(relay.offers.newest(), None);
    relay.offer_now().await;
    assert_eq!(relay.offers.newest(), Some(1));

    relay.take_row().await;
    relay.offer_now().await;
    assert_eq!(relay.offers.newest(), Some(2));
}

/// A unit asks for saves for as long as others take its keys over, and its replicas still hear of
/// its rows once every interval.
#[nervix_primitives::test]
async fn saves_that_are_asked_for_do_not_put_the_regular_ones_off() {
    let mut relay = StoredRelay::new(Duration::from_secs(1));
    let _writer = relay.start_writer();
    timeout(AT_ONCE, async {
        while relay.offers.newest().is_none() {
            nervix_primitives::task::consume_budget().await;
            relay.take_row().await;
            relay.save_now().await;
        }
    })
    .await
    .assured("a regular save comes in the middle of the ones asked for");
}

/// A writer that another one replaces ends without a last write. What it stored and never offered
/// is offered by the next one, although nothing is left to store.
#[nervix_primitives::test]
async fn a_writer_offers_what_the_one_before_it_only_stored() {
    let mut relay = StoredRelay::new(MUCH_LATER);
    let replaced = relay.start_writer();
    relay.take_row().await;
    relay.save_now().await;
    replaced.abort().await;
    assert_eq!(relay.offers.newest(), None);

    let writer = relay.start_writer();
    relay.end(writer).await;
    assert_eq!(relay.offers.newest(), Some(1));
}

/// A graph that starts again restores the rows it stored, and its replicas ask for them as they
/// start too. So the writer has nothing to offer until the rows change, or until the relay's owner
/// begins a later history, in which every replica has to hear of them again.
#[nervix_primitives::test]
async fn restored_rows_are_offered_once_their_owners_history_moved_on() {
    let mut relay = StoredRelay::new(MUCH_LATER);
    let writer = relay.start_writer();
    relay.take_row().await;
    relay.end(writer).await;
    assert_eq!(relay.offers.newest(), Some(1));

    relay.restart().await;
    let writer = relay.start_writer();
    relay.end(writer).await;
    assert_eq!(relay.offers.newest(), None);

    relay
        .placement
        .checkpoint_lineage
        .store(CheckpointLineage::new(5));
    let writer = relay.start_writer();
    relay.end(writer).await;
    assert_eq!(relay.offers.newest(), Some(1));
}
