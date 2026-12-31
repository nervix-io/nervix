//! A materialized relay unit's forgets racing the saves of the rows they wait for and the capture
//! of a planned move, explored under Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** Two invariants of a materialized holder. Whenever it is asked to forget rows and
//!   whenever its node stores the rows it has left, a forget is confirmed, and its row leaves the
//!   published holdings, only once the stored rows lack it; and every forget is confirmed.
//!   Whenever a planned move captures the unit, the captured rows lack the row of every forget the
//!   unit confirmed, and stay the unit's newest while the move holds it. A claimant the move had
//!   the unit refuse learns from what the unit publishes that it may ask again.
//! - **Depends on.** The holding relay unit of the state task tests, the production state task,
//!   partition moves, published holdings and requested saves, the node's answer to a claimant's
//!   requests, the freeze of a planned move, and the server Shuttle runner.
//! - **Must not know.** How a checkpoint is sealed or written, or how a move travels: the model
//!   stands in for the writer and stores the rows of the revision each save began with, and its
//!   move ends once it has captured the unit.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeSet;

use nervix_execution::Executor;
use nervix_interconnect::{
    PartitionCatalogKey, PartitionReleaseTime, PartitionTransitionAnswer,
    PartitionTransitionRequest,
};
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{BranchKeyFingerprint, CheckpointRevision};
use nervix_primitives::{
    sync::{Notify, blocking::Mutex, oneshot},
    task::AbortOnDropHandle,
};

use super::*;
use crate::runtime::{
    materialized_snapshot::MaterializedGeneration,
    test_fixtures::{FreezingMove, publish_unit_state_identity},
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

/// The rows one request has the holder forget beside a planned move. They are enough for the move
/// to begin and to capture the unit between the first deletion and the last.
const FORGOTTEN_TOGETHER: [&str; 4] = ["beta", "zeta", "eta", "theta"];

/// The key of one tenant's row.
fn tenant(name: &str) -> BranchKey {
    string_branch_key("tenant", name).assured("a tenant's key has a field")
}

/// The rows of `records`, by key.
fn rows_of(records: &[MaterializedGenerationRecord]) -> BTreeSet<BranchKeyFingerprint> {
    let mut rows = BTreeSet::new();
    for record in records {
        let key = record
            .branch
            .as_ref()
            .assured("the model relay is parametrized by tenant");
        rows.insert(key.fingerprint());
    }
    rows
}

/// The holder's node, and what its store would hold after a crash.
struct HoldingNode {
    runtime: Runtime,
    subject: PartitionClaimSubject,
    persistence: MaterializedRelayStatePersistence,
    /// The rows the node has stored, which a unit that crashed now would restore.
    stored: Mutex<BTreeSet<BranchKeyFingerprint>>,
}

impl HoldingNode {
    /// Answers a claimant's request to forget the rows of `tenants`. No crash may bring one of
    /// them back once it is confirmed.
    async fn answer_forget(
        &self,
        tenants: &[&str],
    ) -> Result<PartitionTransitionAnswer, RemoteOperationFailure> {
        let mut keys = Vec::with_capacity(tenants.len());
        for name in tenants {
            keys.push(PartitionCatalogKey::from(&tenant(name)));
        }
        let request = PartitionTransitionRequest::Forget {
            subject: self.subject.clone(),
            keys: keys.clone(),
            confirmation: nervix_interconnect::PartitionForgetConfirmation::Replicated,
        };
        let answer = self.runtime.answer_partition_transition(request).await;
        if answer.is_ok() {
            let stored = self.stored.lock();
            for key in keys {
                assert!(
                    !stored.contains(&key.fingerprint),
                    "a forget was confirmed while the stored rows still had its row"
                );
            }
        }
        answer
    }

    /// Has a claimant's request to forget the rows of `tenants` confirmed.
    async fn forget(&self, tenants: &[&str]) {
        let answer = self.answer_forget(tenants).await;
        assert_eq!(answer, Ok(PartitionTransitionAnswer::Forgotten));
    }

    /// The rows the unit still publishes as held, as a claimant that reads its catalog finds them.
    async fn published(&self) -> BTreeSet<BranchKeyFingerprint> {
        let request = PartitionTransitionRequest::CatalogShard {
            subject: self.subject.clone(),
            after: None,
        };
        let answer = self.runtime.answer_partition_transition(request).await;
        let Ok(PartitionTransitionAnswer::CatalogShard(shard)) = answer else {
            panic!("a unit whose state task runs has a catalog: {answer:?}");
        };
        shard
            .keys
            .iter()
            .map(|entry| entry.key.fingerprint)
            .collect()
    }

    /// Saves the holder's rows as they are now. Until the save ends a crash brings back the ones
    /// stored before, so the unit still has to publish them as held.
    async fn save(&self) {
        let rows = self.persistence.read().rows_lineage();
        let saving = self.persistence.read().capture();
        nervix_primitives::task::yield_now().await;
        let published = self.published().await;
        {
            let mut stored = self.stored.lock();
            assert!(
                stored.is_subset(&published),
                "a row that a crash would bring back left the published holdings"
            );
            *stored = rows_of(saving.records());
        }
        let lineage = self
            .persistence
            .read()
            .placement()
            .checkpoint_lineage
            .current();
        self.persistence
            .record_persisted(CheckpointRevision::new(lineage, saving.revision()), rows);
    }

    /// Begins a planned move of the unit and captures the rows its next owner starts from. A unit
    /// that still has work is not captured: its move would look again later.
    fn capture_for_a_move(&self) -> Option<CapturedUnit> {
        let moved = DomainNodeUnitRef::new(
            self.subject.entity.in_domain(&self.subject.domain),
            self.subject.holder,
        );
        let planned_move = FreezingMove::begin(&self.runtime, &moved)?;
        Some(CapturedUnit {
            planned_move,
            rows: self.persistence.read().capture(),
        })
    }
}

/// The holder while a planned move holds it, and the rows the move captured.
struct CapturedUnit {
    planned_move: FreezingMove,
    rows: MaterializedGeneration,
}

/// The holding unit as its node runs it, beside the model's writer of its rows.
struct RunningHolder {
    node: Arc<HoldingNode>,
    unit: RelayUnitRef,
    writer: AbortOnDropHandle<()>,
    /// Has the writer save once more, as the node's own cadence does.
    save_due: Arc<Notify>,
    /// Keeps the unit's input open.
    _input: RelayBroadcast<RelayRecordBatch>,
}

impl RunningHolder {
    /// Runs the holder of beta and of `others`, which all move away, on a node that has stored
    /// their rows.
    async fn start(database: fjall::Database, others: &[&str]) -> Self {
        let environment = RuntimeEnvironment {
            db: Some(database),
            ..RuntimeEnvironment::transient(Executor::default())
        };
        let settings = RuntimeSettings::resolve(Some(Duration::from_secs(3_600)), None)
            .assured("the runtime settings declare no validation");
        let runtime = Runtime::with_environment(environment, settings)
            .assured("the runtime opens its state store");
        let PreparedHolder {
            domain,
            unit:
                PreparedUnit {
                    mut spec,
                    input,
                    read,
                    persistence,
                    schema: _,
                },
            mut subject,
        } = prepare_holder(&runtime, None).await;
        // No partition removes a branch in the model, so the unit follows none.
        spec.parametrizer = None;
        // The change leaves one partition, so this unit goes and takes no key over. A unit that
        // stays would read the catalogs of the other units, and the model's node runs none.
        let change = spec
            .transition
            .as_mut()
            .assured("the holder's keys move under a changed count");
        change.current = partitioning(1);
        spec.partitioning = change.current;
        subject.claimant = Unit::SINGLE;
        for name in others {
            runtime
                .apply_materialized_stream_records(
                    &mut spec.state,
                    &Some(tenant(name)),
                    [relay_row(42, 1)],
                )
                .await
                .assured("the holder retains the other rows that will move");
        }
        persistence.record_persisted(read.current_revision(), read.rows_lineage());
        install_test_domain_revision(
            &runtime,
            &domain,
            test_execution_revision(&domain, Vec::new()),
            DomainRoutingSnapshot::default(),
        );
        publish_unit_state_identity(
            &runtime,
            DomainNodeUnitRef::new(
                NodeRef::new(ModelKind::Relay, &spec.relay).in_domain(&domain),
                spec.unit,
            ),
        );
        // The writer listens before the unit that asks for saves starts, as a node's does.
        let mut requested = persistence.requested_saves();
        let unit = RelayUnitRef::new(spec.relay.clone(), spec.unit);
        let task = runtime.spawn_relay_state_task(&domain, spec);
        runtime
            .inner
            .executions
            .get_mut(&domain)
            .assured("the model installed the domain's execution above")
            .relay_state_tasks
            .insert(unit.clone(), task);
        // The unit has published what it holds once it answers a request.
        let absent = PartitionTransitionRequest::Release {
            subject: subject.clone(),
            key: BranchKey::to_remote_key(&Some(tenant("lambda"))),
            time: PartitionReleaseTime::WorkFinished,
        };
        assert_eq!(
            runtime.answer_partition_transition(absent).await,
            Ok(PartitionTransitionAnswer::Claim(
                PartitionClaimOutcome::NotHeld
            ))
        );
        let stored = Mutex::new(rows_of(read.capture().records()));
        let node = Arc::new(HoldingNode {
            runtime,
            subject,
            persistence,
            stored,
        });

        let save_due = Arc::new(Notify::new());
        let writer = AbortOnDropHandle::new(spawn({
            let node = Arc::clone(&node);
            let save_due = Arc::clone(&save_due);
            async move {
                loop {
                    nervix_primitives::task::consume_budget().await;
                    nervix_primitives::select! {
                        biased;
                        () = requested.next() => {}
                        () = save_due.notified() => {}
                    }
                    node.save().await;
                }
            }
        }));
        Self {
            node,
            unit,
            writer,
            save_due,
            _input: input,
        }
    }

    /// Ends the unit and its node's writer.
    async fn end(self) {
        drop(self.writer);
        let ending = self
            .node
            .runtime
            .inner
            .executions
            .get_mut(&self.node.subject.domain)
            .assured("the model installed the domain's execution as it started the unit")
            .relay_state_tasks
            .remove(&self.unit)
            .assured("the model's execution runs the holder");
        ending.shutdown.send_replace(true);
        ending.task.await.assured(MODEL_TASK_JOINS);
    }
}

/// The holder is asked to forget both rows, and one of them twice, at any moment relative to the
/// saves it asks its node for and to one the node makes by itself. So a forget can come before a
/// save begins, while it runs or after it ended, and find its row gone already.
fn forgets_racing_the_saves_of_their_rows(database: fjall::Database) {
    shuttle::future::block_on(async {
        let holder = RunningHolder::start(database, &["zeta"]).await;
        let save_due = Arc::clone(&holder.save_due);
        spawn(async move { save_due.notify_one() });
        let once = spawn({
            let node = Arc::clone(&holder.node);
            async move { node.forget(&["beta"]).await }
        });
        let both = spawn({
            let node = Arc::clone(&holder.node);
            async move { node.forget(&["beta", "zeta"]).await }
        });

        // A forget that is never confirmed keeps its request waiting, which Shuttle reports as a
        // deadlock.
        once.await.assured(MODEL_TASK_JOINS);
        both.await.assured(MODEL_TASK_JOINS);
        assert!(
            holder.node.published().await.is_empty(),
            "a unit whose forgets are all confirmed still publishes a row as held"
        );
        holder.end().await;
    });
}

/// A planned move captures the holder at any moment relative to a forget of several rows, and the
/// unit's next owner starts from the captured rows. So the holder deletes them all before the
/// capture or refuses the forget, and its rows stay as they were captured while the move holds it.
/// A claimant that was refused asks again once the holder publishes, which it does when the move is
/// given up, and the holder takes the forget then.
fn a_forget_racing_the_capture_of_a_planned_move(database: fjall::Database) {
    shuttle::future::block_on(async {
        let [_, others @ ..] = &FORGOTTEN_TOGETHER;
        let holder = RunningHolder::start(database, others).await;
        let capturing = spawn({
            let node = Arc::clone(&holder.node);
            async move { node.capture_for_a_move() }
        });
        let (answered, first_answer) = oneshot::channel();
        let asking = spawn({
            let node = Arc::clone(&holder.node);
            async move {
                // Subscribed before it asks, as a claimant's step is.
                let mut published = node.runtime.inner.partition_holdings.subscribe();
                let confirmed = match node.answer_forget(&FORGOTTEN_TOGETHER).await {
                    Ok(PartitionTransitionAnswer::Forgotten) => true,
                    Err(RemoteOperationFailure::NotReady { .. }) => false,
                    answer => {
                        panic!("a holder confirms a forget or is not ready for it: {answer:?}")
                    }
                };
                answered
                    .send(confirmed)
                    .assured("the model waits for the first answer");
                if !confirmed {
                    published
                        .changed()
                        .await
                        .assured("the node keeps its registry of holdings while it runs units");
                    node.forget(&FORGOTTEN_TOGETHER).await;
                }
            }
        });

        let confirmed = first_answer
            .await
            .assured("the claimant reports the first answer it gets");
        let captured = capturing.await.assured(MODEL_TASK_JOINS);
        if let Some(CapturedUnit { planned_move, rows }) = captured {
            let mut asked_for = BTreeSet::new();
            if !confirmed {
                for name in FORGOTTEN_TOGETHER {
                    asked_for.insert(tenant(name).fingerprint());
                }
            }
            assert_eq!(
                rows_of(rows.records()),
                asked_for,
                "the next owner starts with a row whose forget was confirmed, or without one that \
                 its claimant still asks for"
            );
            assert_eq!(
                rows.revision(),
                holder.node.persistence.read().current_lsm(),
                "a unit changed its rows after a planned move captured them"
            );
            planned_move.give_up();
        }
        // A refused claimant that never learns of the end of the move leaves this waiting, which
        // Shuttle reports as a deadlock.
        asking.await.assured(MODEL_TASK_JOINS);
        holder.end().await;
    });
}

/// Explores `model` over one state store, which no execution writes to. A unit waits for its
/// node's store only on a node that has one.
fn check_on_a_storing_node(model: impl Fn(fjall::Database) + Send + Sync + 'static) {
    let directory = tempfile::tempdir().assured("the test host provides a temporary directory");
    let database = fjall::Database::builder(directory.path())
        .open()
        .assured("a new directory opens as a database");
    check_interleavings(move || model(database.clone()));
}

#[test]
fn shuttle_a_materialized_holder_confirms_a_forget_only_once_the_stored_rows_lack_its_row() {
    check_on_a_storing_node(forgets_racing_the_saves_of_their_rows);
}

#[test]
fn shuttle_a_planned_move_captures_no_row_whose_forget_its_materialized_holder_confirms() {
    check_on_a_storing_node(a_forget_racing_the_capture_of_a_planned_move);
}
