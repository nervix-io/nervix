//! Layer: test harness.
//! Owns: owner regressions for the round in which a replica task catches the branch states of an
//! entity up: the requests a round sends its owner, the branches it fetches, and the branches it
//! looks at again.
//! May depend on: runtime internals and an owner runtime the replica reaches in the same process.
//! Must not know: the interconnect, production control-plane orchestration or edge protocols.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_models::{
    CheckpointLineage, CheckpointRevision, DomainNodeRef, ModelKind, ModelName, SchemaFingerprint,
    Timestamp, WasmStateGenerations,
};
use nervix_primitives::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
    blocking::Mutex,
};

use super::*;

const DEDUPLICATOR: &str = "dedup_orders";

const GUEST: &str = "counting_guest";

/// The revision of the branch lifecycle the owner and its caught-up replica hold.
const LIFECYCLE: u64 = 1;

fn rev(lsm: u64) -> CheckpointRevision {
    CheckpointRevision::new(CheckpointLineage::new(0), lsm)
}

/// A request a replica round sent its owner.
#[derive(Debug, Clone, PartialEq, Eq)]
enum OwnerRequest {
    /// The entity's branch lifecycle, when newer than the revision the replica holds.
    Lifecycle { after_lsm: Option<u64> },
    /// One page of the owner's catalog of the entity's branch checkpoints.
    Listing,
    /// The checkpoint of one branch, when newer than the revision the replica holds.
    Checkpoint {
        branch: Option<BranchKey>,
        after_lsm: Option<u64>,
    },
}

/// An owner runtime a replica reaches in the same process, recording every request it answers.
struct InProcessOwner {
    runtime: Runtime,
    /// The replica whose store the owner's checkpoints are received into.
    replica: Runtime,
    node: ClusterNodeName,
    requests: Mutex<Vec<OwnerRequest>>,
    /// Whether every catalog read fails, as one does when the owner does not answer in time.
    listing_fails: AtomicBool,
}

impl InProcessOwner {
    fn record(&self, request: OwnerRequest) {
        self.requests.lock().push(request);
    }
}

impl StateOwner for InProcessOwner {
    fn node(&self) -> &ClusterNodeName {
        &self.node
    }

    async fn checkpoint_after(
        &self,
        placement: &RuntimeStatePlacement,
        after: Option<CheckpointRevision>,
    ) -> error_stack::Result<Option<ReceivedCopy>, StateReplicationError> {
        let after_lsm = after.map(|revision| revision.lsm);
        self.record(OwnerRequest::Checkpoint {
            branch: placement.branch_key.clone(),
            after_lsm,
        });
        let Some(source) = self
            .runtime
            .capture_state_checkpoint(placement, after_lsm)
            .await?
        else {
            return Ok(None);
        };
        self.replica
            .receive_in_process(&self.runtime, placement, source)
            .await
            .map(Some)
    }

    async fn lifecycle_after(
        &self,
        placement: &RuntimeStatePlacement,
        after: Option<CheckpointRevision>,
    ) -> error_stack::Result<
        Option<(PersistedRuntimeStateEntry, nervix_execution::Reservation)>,
        StateReplicationError,
    > {
        let after_lsm = after.map(|revision| revision.lsm);
        self.record(OwnerRequest::Lifecycle { after_lsm });
        let Some(source) = self
            .runtime
            .capture_state_checkpoint(placement, after_lsm)
            .await?
        else {
            return Ok(None);
        };
        self.runtime
            .read_in_process(source)
            .await
            .change_context(StateReplicationError::Capture {
                placement: placement.clone(),
            })
            .map(Some)
    }

    async fn checkpoint_listing(
        &self,
        lifecycle: &RuntimeStatePlacement,
        after: Option<BranchCheckpointCursor>,
    ) -> error_stack::Result<OwnerCheckpointListing, StateReplicationError> {
        self.record(OwnerRequest::Listing);
        if self.listing_fails.load(Ordering::Relaxed) {
            return Err(Report::new(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "the checkpoint catalog request timed out",
            ))
            .change_context(StateReplicationError::Request {
                target: self.node.clone(),
                placement: lifecycle.clone(),
            }));
        }
        Ok(self.runtime.branch_checkpoint_listing(lifecycle, after))
    }
}

#[nervix_primitives::test]
async fn runtime_report_chain_replica_catalog_failure() {
    use crate::runtime::report_observer::ReportLogObserver;

    let mut replica = CaughtUpReplica::new(1);
    replica.owner.listing_fails.store(true, Ordering::Relaxed);
    let mut logs = ReportLogObserver::new();
    let requests = logs.observe(replica.round()).await;
    assert!(requests.contains(&OwnerRequest::Listing));
    let record = logs.next("failed to read the owner's branch checkpoint catalog");
    assert_eq!(
        record.fields["error"],
        format!(
            "failed to request {} from node '{}': the checkpoint catalog request timed out",
            replica.branch_lru, replica.owner.node
        )
    );
}

/// The owner of a node whose branch lifecycle names a number of branches, and a replica holding
/// that lifecycle and a copy of every branch state the owner holds, as a replica does once it
/// caught up.
///
/// The replica holds no replica assignment, so it refuses every checkpoint it fetches: a unit test
/// observes what a round asks for, and the public replication scenarios what it installs.
struct CaughtUpReplica<State> {
    owner: InProcessOwner,
    replica: Runtime,
    branch_lru: RuntimeStatePlacement,
    /// The kind of state the owner keeps for each branch.
    branch_states: RuntimeStateKind,
    lifecycle: Arc<ReplicatedBranchLifecycle>,
    checkpoints: ReplicaBranchCheckpoints,
    branches: Vec<Option<BranchKey>>,
    states: Vec<Arc<State>>,
    /// The owner's and the replica's state directories, kept for as long as their stores.
    _directories: [tempfile::TempDir; 2],
}

impl<State> CaughtUpReplica<State> {
    /// The owner and a replica of the `kind` named `identifier`, both holding the lifecycle of its
    /// `branch_count` branches, and neither a state of any of them yet.
    fn of_branches(
        kind: ModelKind,
        identifier: &str,
        branch_states: RuntimeStateKind,
        branch_count: usize,
    ) -> Self {
        let domain = domain("default");
        let identifier = named::<ModelName>(identifier);
        let directories = [
            tempfile::tempdir().expect("the owner state directory opens"),
            tempfile::tempdir().expect("the replica state directory opens"),
        ];
        let [owner, replica] = directories.each_ref().map(|directory| {
            let db = fjall::Database::builder(directory.path())
                .open()
                .expect("the state database opens");
            Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
                .expect("the runtime opens its state store")
        });
        for runtime in [&owner, &replica] {
            publish_state_identity(runtime, &domain, kind, identifier.clone());
        }
        let branch_lru = owner
            .state_placement(&domain, RuntimeStateKind::BranchLru, kind, identifier, None)
            .expect("the published identity places the branch lifecycle");
        let lifecycle = replica.replicated_branch_lifecycle(&branch_lru);
        let mut branches = Vec::new();
        for index in 0..branch_count {
            branches.push(string_branch_key("tenant", &format!("tenant-{index}")));
        }
        let named_branches = branch_lifecycle_snapshot(LIFECYCLE, &branches);
        owner
            .replicated_branch_lifecycle(&branch_lru)
            .publish(named_branches.clone());
        replica
            .install_replica_branch_lru_snapshot(&branch_lru, &lifecycle, named_branches)
            .expect("the branch lifecycle installs");
        Self {
            owner: InProcessOwner {
                replica: replica.clone(),
                runtime: owner,
                node: ClusterNodeName::parse("node-1").expect("valid node name"),
                requests: Mutex::new(Vec::new()),
                listing_fails: AtomicBool::new(false),
            },
            replica,
            branch_lru,
            branch_states,
            lifecycle,
            checkpoints: ReplicaBranchCheckpoints::default(),
            branches,
            states: Vec::new(),
            _directories: directories,
        }
    }

    /// Where the schedule the owner installed places its state of branch `index`.
    fn owned_placement(&self, index: usize) -> RuntimeStatePlacement {
        self.owner
            .runtime
            .state_placement(
                &self.branch_lru.domain,
                self.branch_states,
                self.branch_lru.kind,
                self.branch_lru.identifier.clone(),
                self.branches[index].clone(),
            )
            .expect("the installed schedule places the state of every branch")
    }

    /// One round of the replica task that learns everything the owner holds, as the task's first
    /// round does, returning the requests it sent the owner in order.
    async fn round(&mut self) -> Vec<OwnerRequest> {
        self.round_started_by(CatchUpRound::First).await
    }

    /// One round the owner's offer starts, returning the requests it sent the owner in order.
    async fn offered_round(&mut self) -> Vec<OwnerRequest> {
        self.round_started_by(CatchUpRound::Offered).await
    }

    async fn round_started_by(&mut self, round: CatchUpRound) -> Vec<OwnerRequest> {
        self.replica
            .catch_up_replica_branches(
                &self.owner,
                &self.branch_lru,
                &self.lifecycle,
                &mut self.checkpoints,
                Some(self.branch_states),
                round,
            )
            .await;
        std::mem::take(&mut *self.owner.requests.lock())
    }

    /// Leave with the replica's lifecycle the owner's offer of the entity's changes as the owner
    /// holds them now: its newest lifecycle and how far its catalog reached.
    fn offer_owner_changes(&self) {
        let owner = self
            .owner
            .runtime
            .branch_lifecycle(&self.branch_lru)
            .expect("the owner keeps the entity's lifecycle");
        self.lifecycle.announce_branches_changed(
            owner.latest().map(|held| held.revision()),
            owner.catalog().cursor(),
        );
    }

    /// The requests of a round that finds nothing to fetch.
    fn quiet_round(&self) -> Vec<OwnerRequest> {
        vec![
            OwnerRequest::Lifecycle {
                after_lsm: Some(LIFECYCLE),
            },
            OwnerRequest::Listing,
        ]
    }
}

impl CaughtUpReplica<ReplicatedDeduplicatorState> {
    /// The owner of a deduplicator with `branch_count` branches, and a replica that holds a copy of
    /// each.
    fn new(branch_count: usize) -> Self {
        let mut replica = Self::of_branches(
            ModelKind::Deduplicator,
            DEDUPLICATOR,
            RuntimeStateKind::Deduplicator,
            branch_count,
        );
        for index in 0..branch_count {
            let placement = replica.owned_placement(index);
            let state = replica
                .owner
                .runtime
                .replicated_deduplicator_state(placement.clone())
                .expect("an empty deduplicator state initializes");
            let checkpoint = state
                .latest_snapshot()
                .expect("an empty deduplicator state encodes");
            replica
                .lifecycle
                .hold_passive_checkpoint(&placement, checkpoint.revision());
            replica.states.push(state);
        }
        replica
    }

    /// Publish a new generation of the owner's state of branch `index`, without announcing it, and
    /// return its revision.
    fn revise(&self, index: usize) -> u64 {
        let state = &self.states[index];
        let mut keyspace = ReplicatedDeduplicatorState::keyspace(state, 1);
        let reserved = keyspace.reserve_new_key(
            DeduplicatorKey::new(vec![ReorderKeyPart::Utf8(format!("txn-{index}"))]),
            Timestamp::from_unix_nanos(1),
            Duration::from_secs(600),
        );
        assert!(reserved, "a key the branch never saw is new");
        keyspace.publish();
        state.generations.load().revision
    }

    /// The state the owner keeps for every branch of the deduplicator.
    fn branch_state(&self) -> RuntimeState {
        RuntimeState::Deduplicator {
            schema: SchemaFingerprint::from_digest([7; 32]),
        }
    }
}

impl CaughtUpReplica<ReplicatedWasmProcessorState> {
    /// The owner of a guest whose one branch saved `saves` times, and a replica that holds the last
    /// of these saves.
    async fn of_guest(saves: u64) -> Self {
        let mut replica = Self::of_branches(
            ModelKind::WasmProcessor,
            GUEST,
            RuntimeStateKind::WasmProcessor,
            1,
        );
        replica.start_guest();
        for _ in 0..saves {
            nervix_primitives::task::consume_budget().await;
            replica.save_guest().await;
        }
        replica
            .lifecycle
            .hold_passive_checkpoint(&replica.owned_placement(0), rev(saves));
        replica
    }

    /// Start the owner's guest in the lifetime the schedule the owner installed names, in place of
    /// the one it ran.
    fn start_guest(&mut self) {
        let guest = self
            .owner
            .runtime
            .replicated_wasm_processor_state(self.owned_placement(0))
            .expect("the owner's store has nothing of the new lifetime");
        self.states = vec![guest];
    }

    /// Have the owner's guest save once, as it does before it acknowledges what a callback took.
    async fn save_guest(&self) {
        let owner = &self.owner.runtime;
        let guest = &self.states[0];
        let boundary = owner
            .wasm_checkpoint_boundary(guest)
            .expect("the installed schedule names the lifetime the guest runs in");
        let captured = guest.capture(b"counted".to_vec(), boundary);
        let durable = owner
            .persist_wasm_checkpoint(guest, captured)
            .await
            .expect("the owner's store takes the save");
        guest.commit(durable.completed());
    }

    /// Install on `runtime` the schedule of a reset that started the lifetimes `generations` names.
    fn install_reset(&self, runtime: &Runtime, generations: &WasmStateGenerations) {
        runtime.publish_state_assignment(
            self.branch_lru.entity(),
            ScheduledStateAssignment {
                checkpoint_lineage: CheckpointLineage::new(0),
                identity: ScheduledStateIdentity {
                    inferencer_model: None,
                    schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
                    wasm_state_generations: Some(generations.clone()),
                },
                checkpoint_owners: None,
            },
        );
        runtime
            .purge_stale_runtime_state(&self.branch_lru.domain)
            .expect("what the reset replaced is removed");
    }
}

/// A reset starts a guest over, and its new lifetime numbers its saves from the start. A replica
/// that holds a later save of the lifetime before holds none of the new one, so it fetches the
/// first.
#[nervix_primitives::test]
async fn a_replica_fetches_the_first_save_a_guest_makes_after_a_reset() {
    let mut replica = CaughtUpReplica::of_guest(5).await;
    assert_eq!(replica.round().await, replica.quiet_round());

    let mut generations = WasmStateGenerations::first();
    generations.begin_every_branch();
    replica.install_reset(&replica.owner.runtime, &generations);
    replica.install_reset(&replica.replica, &generations);
    replica.start_guest();
    replica.save_guest().await;
    replica.offer_owner_changes();

    assert_eq!(
        replica.offered_round().await,
        vec![
            OwnerRequest::Listing,
            OwnerRequest::Checkpoint {
                branch: replica.branches[0].clone(),
                after_lsm: None,
            },
        ]
    );
}

/// A reset can reach a replica after its owner. The replica then reads of a save of a lifetime its
/// own schedule does not name yet, and fetches that save once it installed the reset too.
#[nervix_primitives::test]
async fn a_replica_that_installs_a_reset_late_fetches_the_save_it_already_read_of() {
    let mut replica = CaughtUpReplica::of_guest(5).await;
    assert_eq!(replica.round().await, replica.quiet_round());

    let mut generations = WasmStateGenerations::first();
    generations.begin_every_branch();
    replica.install_reset(&replica.owner.runtime, &generations);
    replica.start_guest();
    replica.save_guest().await;
    replica.offer_owner_changes();
    assert_eq!(
        replica.offered_round().await,
        vec![OwnerRequest::Listing],
        "the replica's schedule does not name the new lifetime yet"
    );

    replica.install_reset(&replica.replica, &generations);
    replica.offer_owner_changes();
    assert_eq!(
        replica.offered_round().await,
        vec![OwnerRequest::Checkpoint {
            branch: replica.branches[0].clone(),
            after_lsm: None,
        }],
        "the owner answers a replica that is ready again with what it offered before"
    );
}

#[nervix_primitives::test]
async fn a_round_in_which_no_branch_changed_asks_the_owner_twice_however_many_branches_it_has() {
    for branch_count in [16, 300] {
        let mut replica = CaughtUpReplica::new(branch_count);

        let first_round = vec![
            OwnerRequest::Lifecycle {
                after_lsm: Some(LIFECYCLE),
            },
            OwnerRequest::Listing,
        ];
        assert_eq!(
            replica.round().await,
            first_round,
            "the first round reads the whole catalog, and fetches no branch this node holds"
        );
        for _ in 0..3 {
            assert_eq!(replica.round().await, replica.quiet_round());
        }
    }
}

/// A round the owner's offer of the entity's changes alone starts asks the owner for neither the
/// lifecycle nor the catalog when the replica holds both as far as the offer names, and reads only
/// the catalog, then fetches only the changed branch, when the offer names a newer catalog.
#[nervix_primitives::test]
async fn an_offer_of_the_entitys_changes_asks_only_for_what_the_replica_lacks() {
    let mut replica = CaughtUpReplica::new(16);
    replica.round().await;
    replica.offer_owner_changes();
    assert_eq!(
        replica.offered_round().await,
        Vec::new(),
        "an offer of nothing new costs the owner no request"
    );

    let revised = replica.revise(3);
    assert!(revised > 0, "the branch published a new generation");
    replica.offer_owner_changes();
    assert_eq!(
        replica.offered_round().await,
        vec![
            OwnerRequest::Listing,
            OwnerRequest::Checkpoint {
                branch: replica.branches[3].clone(),
                after_lsm: Some(0),
            },
        ],
        "an offer of a newer catalog reads it and fetches the branch that changed, and asks for \
         no lifecycle the replica holds"
    );
}

#[nervix_primitives::test]
async fn a_replica_fetches_only_the_branch_that_changed_and_again_until_it_holds_it() {
    let mut replica = CaughtUpReplica::new(16);
    replica.round().await;
    let revised = replica.revise(3);
    assert!(revised > 0, "the branch published a new generation");

    let mut fetches_revised_branch = replica.quiet_round();
    fetches_revised_branch.push(OwnerRequest::Checkpoint {
        branch: replica.branches[3].clone(),
        after_lsm: Some(0),
    });
    assert_eq!(
        replica.round().await,
        fetches_revised_branch,
        "the catalog lists the revision whose announcement was lost"
    );
    assert_eq!(
        replica.round().await,
        fetches_revised_branch,
        "a branch this node refused to install is fetched again, and no other"
    );
}

#[nervix_primitives::test]
async fn a_replica_drops_the_branches_of_a_state_its_schedule_no_longer_names() {
    let mut replica = CaughtUpReplica::new(4);
    replica.replica.publish_state_assignment(
        DomainNodeRef::node_in(
            domain("default"),
            ModelKind::Deduplicator,
            named::<ModelName>(DEDUPLICATOR),
        ),
        ScheduledStateAssignment {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
            identity: ScheduledStateIdentity {
                inferencer_model: None,
                schema_fingerprint: SchemaFingerprint::from_digest([8; 32]),
                wasm_state_generations: None,
            },
            checkpoint_owners: None,
        },
    );

    assert_eq!(replica.round().await, replica.quiet_round());
    replica.revise(2);
    assert_eq!(
        replica.round().await,
        replica.quiet_round(),
        "a revision of a state this node no longer places is never fetched"
    );
    let held = replica
        .lifecycle
        .latest()
        .expect("the replica holds the lifecycle");
    let named = held.branches().expect("the lifecycle decodes");
    assert!(
        replica.checkpoints.plan(named).is_empty(),
        "a dropped branch does not wait to be looked at again"
    );
}

#[nervix_primitives::test]
async fn an_announced_revision_the_replica_holds_is_not_fetched_again() {
    let mut replica = CaughtUpReplica::new(4);
    replica.round().await;

    replica.lifecycle.announce_lifecycle(rev(LIFECYCLE));
    replica.lifecycle.announce_branch(
        replica.branches[2].clone(),
        AnnouncedCheckpoint {
            state: replica.branch_state(),
            revision: rev(0),
        },
    );

    assert_eq!(replica.round().await, replica.quiet_round());
    assert_eq!(replica.round().await, replica.quiet_round());
}

#[nervix_primitives::test]
async fn an_announced_branch_is_fetched_while_the_catalog_cannot_be_read() {
    let mut replica = CaughtUpReplica::new(4);
    replica.round().await;
    let revised = replica.revise(1);
    replica.owner.listing_fails.store(true, Ordering::Relaxed);

    replica.lifecycle.announce_branch(
        replica.branches[1].clone(),
        AnnouncedCheckpoint {
            state: replica.branch_state(),
            revision: rev(revised),
        },
    );

    let mut fetches_announced_branch = replica.quiet_round();
    fetches_announced_branch.push(OwnerRequest::Checkpoint {
        branch: replica.branches[1].clone(),
        after_lsm: Some(0),
    });
    assert_eq!(replica.round().await, fetches_announced_branch);
    assert_eq!(
        replica.round().await,
        fetches_announced_branch,
        "an announcement this node could not acknowledge yet is kept for the next round"
    );
}
