//! Layer: test harness.
//! Owns: owner regressions for the round in which a replica task catches the branch states of an
//! entity up: the requests a round sends its owner, the branches it fetches, the branches it looks
//! at again, the schedules that start another round and the catalogs that take several, and what a
//! replica tells an owner of the copies it held before; and for when a replica drops its copy of a
//! branch its owner forgot.
//! May depend on: runtime internals and an owner runtime the replica reaches in the same process.
//! Must not know: the interconnect, production control-plane orchestration or edge protocols.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{pin::pin, time::Duration};

use nervix_execution::Executor;
use nervix_models::{
    CheckpointLineage, CheckpointRevision, DataPlaneSettingOverrides, DataPlaneSettings,
    DomainNodeRef, ModelKind, ModelName, SchemaFingerprint, Timestamp, WasmStateGeneration,
    WasmStateGenerations,
};
use nervix_primitives::{
    sync::{Arc, watch},
    time::timeout,
};

use super::{
    in_process_owner::{InProcessOwner, OwnerRequest},
    *,
};
use crate::runtime::{
    branch_checkpoint_catalog::BranchCheckpointCatalog,
    branch_lifecycle_state::ChangedBranches,
    branch_lru_state::decode_branch_lru_snapshot,
    claimed_lifecycle::{ClaimedLifecycleSave, DueSave, LifecycleSaveEnd},
    state_replication::tasks::FollowedEntity,
};

const DEDUPLICATOR: &str = "dedup_orders";

/// The revision of the branch lifecycle the owner and its caught-up replica hold.
const LIFECYCLE: u64 = 1;

/// How long a test waits for something that has to happen.
const PATIENCE: Duration = Duration::from_secs(30);

fn rev(lsm: u64) -> CheckpointRevision {
    CheckpointRevision::new(CheckpointLineage::new(0), lsm)
}

use super::in_process_owner::ReportedCopy;
#[nervix_primitives::test]
async fn runtime_report_chain_replica_catalog_failure() {
    use crate::runtime::report_observer::ReportLogObserver;

    let mut replica = CaughtUpReplica::new(1);
    replica.owner.fail_listings();
    let mut logs = ReportLogObserver::new();
    let requests = logs.observe(replica.round()).await;
    assert!(requests.contains(&OwnerRequest::Listing));
    let record = logs.next("failed to read the owner's branch checkpoint catalog");
    assert_eq!(
        record.fields["error"],
        format!(
            "failed to request {} from node '{}': the checkpoint catalog request timed out",
            replica.branch_lru,
            replica.owner.node()
        )
    );
}

/// The owner of a deduplicator whose branch lifecycle names a number of branches, and a replica
/// holding that lifecycle and a copy of every branch state the owner holds, as a replica does once
/// it caught up.
///
/// The replica holds no replica assignment, so it refuses every checkpoint it fetches: a unit test
/// observes what a round asks for, and the public replication scenarios what it installs.
struct CaughtUpReplica {
    owner: InProcessOwner,
    replica: Runtime,
    branch_lru: RuntimeStatePlacement,
    lifecycle: Arc<ReplicatedBranchLifecycle>,
    checkpoints: ReplicaBranchCheckpoints,
    branches: Vec<Option<BranchKey>>,
    states: Vec<Arc<ReplicatedDeduplicatorState>>,
    /// The state of each branch that the replica copies, or none where it copies the lifecycle alone.
    branch_states: Option<RuntimeStateKind>,
    /// The owner's and the replica's state directories, kept for as long as their stores.
    _directories: [tempfile::TempDir; 2],
}

impl CaughtUpReplica {
    fn new(branch_count: usize) -> Self {
        let domain = domain("default");
        let deduplicator = named::<ModelName>(DEDUPLICATOR);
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
            publish_state_identity(
                runtime,
                &domain,
                ModelKind::Deduplicator,
                deduplicator.clone(),
            );
        }
        let branch_lru = owner
            .state_placement(
                &domain,
                RuntimeStateKind::BranchLru,
                ModelKind::Deduplicator,
                deduplicator.clone(),
                None,
            )
            .expect("the published identity places the branch lifecycle");
        let lifecycle = replica.replicated_branch_lifecycle(&branch_lru);
        let mut branches = Vec::new();
        let mut states = Vec::new();
        for index in 0..branch_count {
            let branch = string_branch_key("tenant", &format!("tenant-{index}"));
            let placement = owner
                .state_placement(
                    &domain,
                    RuntimeStateKind::Deduplicator,
                    ModelKind::Deduplicator,
                    deduplicator.clone(),
                    branch.clone(),
                )
                .expect("the published identity places the branch state");
            let state = owner
                .replicated_deduplicator_state(placement.clone())
                .expect("an empty deduplicator state initializes");
            let checkpoint = state
                .latest_snapshot()
                .expect("an empty deduplicator state encodes");
            lifecycle.hold_passive_checkpoint(&placement, checkpoint.revision());
            branches.push(branch);
            states.push(state);
        }
        let named_branches = branch_lifecycle_snapshot(LIFECYCLE, &branches);
        owner
            .replicated_branch_lifecycle(&branch_lru)
            .publish(named_branches.clone());
        replica
            .install_replica_branch_lru_snapshot(&branch_lru, &lifecycle, named_branches)
            .expect("the branch lifecycle installs");
        Self {
            owner: InProcessOwner::new(owner, named("node-1"), replica.clone(), named("node-2")),
            replica,
            branch_lru,
            lifecycle,
            checkpoints: ReplicaBranchCheckpoints::default(),
            branches,
            states,
            branch_states: Some(RuntimeStateKind::Deduplicator),
            _directories: directories,
        }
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
                self.branch_states,
                round,
            )
            .await;
        self.owner.take_requests()
    }

    /// Where the owner and the replica keep the state of branch `index`.
    fn branch_placement(&self, index: usize) -> RuntimeStatePlacement {
        self.owner
            .runtime
            .state_placement(
                &domain("default"),
                RuntimeStateKind::Deduplicator,
                ModelKind::Deduplicator,
                named::<ModelName>(DEDUPLICATOR),
                self.branches[index].clone(),
            )
            .expect("the published identity places the branch state")
    }

    /// Asks the owner for a lifecycle later than the replica's and installs the one it gets, as an
    /// assigned replica does in a round.
    async fn take_owners_lifecycle(&self) {
        let held = self.lifecycle.latest().map(|held| held.revision());
        let answer = self
            .owner
            .lifecycle_after(&self.branch_lru, held)
            .await
            .expect("the owner answers the replica");
        if let Some((lifecycle, _charge)) = answer {
            self.replica
                .install_replica_branch_lru_snapshot(&self.branch_lru, &self.lifecycle, lifecycle)
                .expect("the owner's lifecycle installs");
        }
    }

    /// What the owner offers of the entity's changes as it holds them now: the lifecycle it tells its
    /// replicas of and how far its catalog reached.
    fn owner_changes(&self) -> ChangedBranches {
        let owner = self
            .owner
            .runtime
            .branch_lifecycle(&self.branch_lru)
            .expect("the owner keeps the entity's lifecycle");
        owner.changed_branches()
    }

    /// Leave `offered`, which the owner offered of the entity's changes, with the replica's
    /// lifecycle.
    fn offer(&self, offered: ChangedBranches) {
        self.lifecycle
            .announce_branches_changed(offered.lifecycle, offered.catalog);
    }

    /// Leave with the replica's lifecycle the owner's offer of the entity's changes as the owner
    /// holds them now.
    fn offer_owner_changes(&self) {
        self.owner.offer_changes(&self.branch_lru, &self.lifecycle);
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

    /// Install a schedule on the replica that names the deduplicator's state of `schema`. The owner
    /// keeps the state of [`Self::branch_state`].
    fn install_schedule(&self, schema: SchemaFingerprint) {
        self.replica.publish_state_assignment(
            DomainNodeRef::node_in(
                domain("default"),
                ModelKind::Deduplicator,
                named::<ModelName>(DEDUPLICATOR),
            ),
            ScheduledStateAssignment {
                checkpoint_lineage: CheckpointLineage::new(0),
                identity: ScheduledStateIdentity {
                    inferencer_model: None,
                    schema_fingerprint: schema,
                    wasm_state_generations: None,
                },
                checkpoint_owners: None,
            },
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

/// An owner can store the lifecycle without a branch only after it offered the branch's end. Its
/// next offer then names a newer lifecycle, and changes among the branches that the replica knows
/// already. The replica fetches the lifecycle and reads no catalog. So does the replica of an entity
/// whose branches keep no state for it to copy, as those of a junction.
#[nervix_primitives::test]
async fn an_offer_of_a_newer_lifecycle_alone_fetches_it_and_reads_no_catalog() {
    for branch_states in [Some(RuntimeStateKind::Deduplicator), None] {
        let mut replica = CaughtUpReplica::new(2);
        replica.branch_states = branch_states;
        replica.round().await;
        replica
            .owner
            .runtime
            .persist_branch_lru_snapshot(
                replica.branch_lru.clone(),
                branch_lifecycle_snapshot(LIFECYCLE + 1, &replica.branches[..1]),
            )
            .expect("the owner stores its lifecycle");
        replica.offer_owner_changes();
        assert_eq!(
            replica.offered_round().await,
            vec![OwnerRequest::Lifecycle {
                after_lsm: Some(LIFECYCLE),
            }]
        );
        let held = replica.lifecycle.latest();
        let held = held.expect("the replica installed the lifecycle it fetched");
        assert_eq!(held.revision(), rev(LIFECYCLE + 1));
    }
}

/// An offer the owner made before it saved for a sync can reach the replica together with that
/// sync, and the two then start one round. The offer names only what the replica holds already, so
/// the round goes by what the sync wants and asks the owner for its newest state.
#[nervix_primitives::test]
async fn a_round_a_sync_wants_asks_the_owner_whatever_an_earlier_offer_names() {
    for the_offer_arrives_first in [true, false] {
        let mut replica = CaughtUpReplica::new(2);
        replica.round().await;
        let earlier = replica.owner_changes();
        let saved = replica.revise(1);
        assert!(saved > 0, "the branch published a new generation");
        if the_offer_arrives_first {
            replica.offer(earlier);
        }
        replica.lifecycle.ask_for_newest();
        if !the_offer_arrives_first {
            replica.offer(earlier);
        }

        let fetches_saved_branch = OwnerRequest::Checkpoint {
            branch: replica.branches[1].clone(),
            after_lsm: Some(0),
        };
        let mut asks_for_everything = replica.quiet_round();
        asks_for_everything.push(fetches_saved_branch.clone());
        assert_eq!(
            replica.offered_round().await,
            asks_for_everything,
            "the round reads the owner's newest list and catalog, and fetches the branch that was \
             saved"
        );

        replica.offer_owner_changes();
        assert_eq!(
            replica.offered_round().await,
            vec![fetches_saved_branch],
            "the next round goes by its offer again, and only looks at the branch this node \
             refused to install"
        );
    }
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

/// A replica can hear of a state before its own node installs the schedule that names it.
#[nervix_primitives::test]
async fn a_state_the_schedule_does_not_name_yet_is_fetched_once_a_schedule_does() {
    let mut replica = CaughtUpReplica::new(4);
    replica.install_schedule(SchemaFingerprint::from_digest([8; 32]));
    assert_eq!(replica.round().await, replica.quiet_round());
    replica.revise(2);
    assert_eq!(
        replica.round().await,
        replica.quiet_round(),
        "a checkpoint of a state this node does not place is not fetched"
    );
    assert!(replica.checkpoints.awaits_schedule());

    replica.install_schedule(SchemaFingerprint::from_digest([7; 32]));
    let mut fetches_revised_branch = replica.quiet_round();
    fetches_revised_branch.push(OwnerRequest::Checkpoint {
        branch: replica.branches[2].clone(),
        after_lsm: Some(0),
    });
    assert_eq!(
        replica.round_started_by(CatchUpRound::Scheduled).await,
        fetches_revised_branch,
        "the branch waited for the schedule, although the owner catalogued it only once"
    );
}

/// A node refuses a checkpoint once its schedule stopped naming the state, or this node as a
/// replica, while the checkpoint was on its way. Only another schedule changes that, and the owner
/// has nothing more to offer.
#[nervix_primitives::test]
async fn a_checkpoint_this_nodes_schedule_refuses_waits_for_another_schedule() {
    let mut replica = CaughtUpReplica::new(4);
    replica.round().await;
    assert!(!replica.checkpoints.awaits_schedule());

    replica.revise(3);
    let mut fetches_revised_branch = replica.quiet_round();
    fetches_revised_branch.push(OwnerRequest::Checkpoint {
        branch: replica.branches[3].clone(),
        after_lsm: Some(0),
    });
    assert_eq!(replica.round().await, fetches_revised_branch);
    assert!(
        replica.checkpoints.awaits_schedule(),
        "the replica's schedule names it no replica, so it refused the checkpoint"
    );
}

/// The owner offers a state once. A replica task that read of it before its node's schedule named
/// it fetches it when the node installs a schedule that does, and needs no further offer.
#[nervix_primitives::test]
async fn a_replica_task_whose_branch_waits_for_a_schedule_follows_the_schedule() {
    let replica = CaughtUpReplica::new(4);
    replica.install_schedule(SchemaFingerprint::from_digest([8; 32]));
    replica.revise(2);
    let mut asked = replica.owner.watch_requests();
    let (_stop, stopping) = watch::channel(false);
    let runtime = &replica.replica;
    let followed = FollowedEntity {
        branch_lru: replica.branch_lru.clone(),
        lifecycle: replica.lifecycle.clone(),
        branch_states: Some(RuntimeStateKind::Deduplicator),
        copies: UnitCopies::default(),
    };
    let task = runtime.follow_branch_state_owner(
        &replica.owner,
        &followed,
        AssignmentWatch::new(
            runtime.state_assignment_for_unit(&replica.branch_lru.unit_ref()),
            runtime.state_assignment_publications(),
        ),
        stopping,
    );
    let fetched = async {
        asked
            .wait_for(|requests| requests.contains(&OwnerRequest::Listing))
            .await
            .expect("the owner keeps recording");
        replica.install_schedule(SchemaFingerprint::from_digest([7; 32]));
        let fetch = OwnerRequest::Checkpoint {
            branch: replica.branches[2].clone(),
            after_lsm: Some(0),
        };
        asked
            .wait_for(|requests| requests.contains(&fetch))
            .await
            .expect("the owner keeps recording");
    };
    nervix_primitives::select! {
        () = task => panic!("a replica task runs until it is told to stop"),
        fetched = timeout(Duration::from_secs(30), fetched) => {
            fetched.expect("the schedule that names the state starts a round that fetches it");
        }
    }
}

/// A replica of the WASM processor `counting_guest`, which holds the list of the processor's branches
/// and a copy of none of them.
struct GuestReplica {
    runtime: Runtime,
    processor: DomainNodeRef,
    branch_lru: RuntimeStatePlacement,
    lifecycle: Arc<ReplicatedBranchLifecycle>,
    /// The replica's state directory, kept for as long as its store.
    _directory: tempfile::TempDir,
}

impl GuestReplica {
    const SCHEMA: SchemaFingerprint = SchemaFingerprint::from_digest([7; 32]);

    /// The replica whose list names `branches`, under the first schedule of the processor.
    fn naming(branches: &[Option<BranchKey>]) -> Self {
        let name = named::<ModelName>("counting_guest");
        let processor =
            DomainNodeRef::node_in(domain("default"), ModelKind::WasmProcessor, name.clone());
        let directory = tempfile::tempdir().expect("the replica state directory opens");
        let db = fjall::Database::builder(directory.path())
            .open()
            .expect("the state database opens");
        let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
            .expect("the runtime opens its state store");
        Self::publish_schedule(&runtime, &processor, WasmStateGenerations::first());
        let branch_lru = runtime
            .state_placement(
                &domain("default"),
                RuntimeStateKind::BranchLru,
                ModelKind::WasmProcessor,
                name,
                None,
            )
            .expect("the published identity places the branch lifecycle");
        let lifecycle = runtime.replicated_branch_lifecycle(&branch_lru);
        runtime
            .install_replica_branch_lru_snapshot(
                &branch_lru,
                &lifecycle,
                branch_lifecycle_snapshot(LIFECYCLE, branches),
            )
            .expect("the branch lifecycle installs");
        Self {
            runtime,
            processor,
            branch_lru,
            lifecycle,
            _directory: directory,
        }
    }

    fn publish_schedule(
        runtime: &Runtime,
        processor: &DomainNodeRef,
        generations: WasmStateGenerations,
    ) {
        runtime.publish_state_assignment(
            processor.clone(),
            ScheduledStateAssignment {
                checkpoint_lineage: CheckpointLineage::new(0),
                identity: ScheduledStateIdentity {
                    inferencer_model: None,
                    schema_fingerprint: Self::SCHEMA,
                    wasm_state_generations: Some(generations),
                },
                checkpoint_owners: None,
            },
        );
    }

    /// Install the schedule that names `generations`.
    fn install_schedule(&self, generations: WasmStateGenerations) {
        Self::publish_schedule(&self.runtime, &self.processor, generations);
    }

    /// The state a guest keeps for each of its branches in `generation`.
    fn guest_state(generation: WasmStateGeneration) -> RuntimeState {
        RuntimeState::WasmProcessor {
            schema: Self::SCHEMA,
            generation,
        }
    }
}

/// The owner of a WASM processor that keeps the request for one branch's checkpoint open until a
/// test lets it go. It holds no checkpoint newer than the replica's, so nothing is installed.
struct SlowOwner {
    node: ClusterNodeName,
    replica: ClusterNodeName,
    catalog: BranchCheckpointCatalog,
    /// The branch whose request stays open until `released` says so.
    slow: Option<BranchKey>,
    released: watch::Sender<bool>,
    /// Every request, in the order they arrived.
    requests: watch::Sender<Vec<OwnerRequest>>,
}

impl SlowOwner {
    fn record(&self, request: OwnerRequest) {
        self.requests.send_modify(|requests| requests.push(request));
    }
}

impl StateOwner for SlowOwner {
    fn node(&self) -> &ClusterNodeName {
        &self.node
    }

    fn replica(&self) -> &ClusterNodeName {
        &self.replica
    }

    async fn checkpoint_after(
        &self,
        placement: &RuntimeStatePlacement,
        after: Option<CheckpointRevision>,
    ) -> error_stack::Result<Option<ReceivedCopy>, StateReplicationError> {
        self.record(OwnerRequest::Checkpoint {
            branch: placement.branch_key.clone(),
            after_lsm: after.map(|revision| revision.lsm),
        });
        if placement.branch_key == self.slow {
            self.released
                .subscribe()
                .wait_for(|released| *released)
                .await
                .expect("the owner keeps its switch");
        }
        Ok(None)
    }

    async fn lifecycle_after(
        &self,
        _placement: &RuntimeStatePlacement,
        after: Option<CheckpointRevision>,
    ) -> error_stack::Result<
        Option<(PersistedRuntimeStateEntry, nervix_execution::Reservation)>,
        StateReplicationError,
    > {
        self.record(OwnerRequest::Lifecycle {
            after_lsm: after.map(|revision| revision.lsm),
        });
        Ok(None)
    }

    async fn checkpoint_listing(
        &self,
        _lifecycle: &RuntimeStatePlacement,
        after: Option<BranchCheckpointCursor>,
    ) -> error_stack::Result<OwnerCheckpointListing, StateReplicationError> {
        self.record(OwnerRequest::Listing);
        let changes = self
            .catalog
            .changes_after(after, nonzero_ext::nonzero!(8_usize));
        Ok(OwnerCheckpointListing::Listed(changes))
    }

    /// The owner scripts what it is asked. What it is told changes none of its answers.
    fn acknowledge(&self, _placement: &RuntimeStatePlacement, _revision: CheckpointRevision) {}
}

/// A node installs the schedule of a branch's reset while its replica task still fetches another
/// branch, in the round that read of the reset's state. The round has left the reset branch to the
/// next schedule by then, so the task must know which schedule was installed before the round.
#[nervix_primitives::test]
async fn a_schedule_installed_while_a_round_runs_starts_the_next_one() {
    let kept = string_branch_key("tenant", "kept");
    let reset = string_branch_key("tenant", "reset");
    let replica = GuestReplica::naming(&[kept.clone(), reset.clone()]);
    let mut generations = WasmStateGenerations::first();
    let started = generations.begin_branch();
    let catalog = BranchCheckpointCatalog::with_epoch(1);
    let first = GuestReplica::guest_state(WasmStateGeneration::FIRST);
    let _kept_state = catalog.register(kept.clone(), first, 5);
    let _reset_state = catalog.register(reset.clone(), GuestReplica::guest_state(started), 1);
    let owner = SlowOwner {
        node: named("node-1"),
        replica: named("node-2"),
        catalog,
        slow: kept.clone(),
        released: watch::Sender::new(false),
        requests: watch::Sender::new(Vec::new()),
    };

    let fetch_of = |branch: &Option<BranchKey>| OwnerRequest::Checkpoint {
        branch: branch.clone(),
        after_lsm: None,
    };
    let mut asked = owner.requests.subscribe();
    let (_stop, stopping) = watch::channel(false);
    let runtime = &replica.runtime;
    let schedule = AssignmentWatch::new(
        runtime.state_assignment_for_unit(&replica.branch_lru.unit_ref()),
        runtime.state_assignment_publications(),
    );
    let followed = FollowedEntity {
        branch_lru: replica.branch_lru.clone(),
        lifecycle: replica.lifecycle.clone(),
        branch_states: Some(RuntimeStateKind::WasmProcessor),
        copies: UnitCopies::default(),
    };
    let task = runtime.follow_branch_state_owner(&owner, &followed, schedule, stopping);
    let fetched = async {
        asked
            .wait_for(|requests| requests.contains(&fetch_of(&kept)))
            .await
            .expect("the owner keeps recording");
        replica.install_schedule(generations);
        owner.released.send_replace(true);
        asked
            .wait_for(|requests| requests.contains(&fetch_of(&reset)))
            .await
            .expect("the owner keeps recording");
    };
    nervix_primitives::select! {
        () = task => panic!("a replica task runs until it is told to stop"),
        fetched = timeout(Duration::from_secs(30), fetched) => {
            fetched.expect("the schedule installed while the round ran starts the next one");
        }
    }

    let mut expected = Vec::new();
    for fetched in [&kept, &reset] {
        expected.push(OwnerRequest::Lifecycle {
            after_lsm: Some(LIFECYCLE),
        });
        expected.push(OwnerRequest::Listing);
        expected.push(fetch_of(fetched));
    }
    assert_eq!(
        *owner.requests.borrow(),
        expected,
        "the first round left the reset branch to the next schedule, and the second fetched it"
    );
}

/// The owner catalogues a guest's branch as the branch starts, before the guest has saved anything,
/// and answers a request for its copy with nothing, because there is nothing. A guest whose module
/// was replaced can stay like that until its next input. The replica has all there is of that branch
/// once it asked, so a sync that waits for copies does not wait for this one. A branch whose save the
/// owner did catalogue stays lacking for as long as the owner hands out no copy.
#[nervix_primitives::test]
async fn a_state_its_owner_has_saved_nothing_of_is_not_lacking() {
    let started_over = string_branch_key("tenant", "started-over");
    let saved = string_branch_key("tenant", "saved");
    let replica = GuestReplica::naming(&[started_over.clone(), saved.clone()]);
    let catalog = BranchCheckpointCatalog::with_epoch(1);
    let state = GuestReplica::guest_state(WasmStateGeneration::FIRST);
    let _nothing_saved = catalog.register(started_over.clone(), state, 0);
    let _one_save = catalog.register(saved.clone(), state, 1);
    let owner = SlowOwner {
        node: named("node-1"),
        replica: named("node-2"),
        catalog,
        slow: None,
        released: watch::Sender::new(false),
        requests: watch::Sender::new(Vec::new()),
    };

    let mut checkpoints = ReplicaBranchCheckpoints::default();
    for round in [CatchUpRound::First, CatchUpRound::Offered] {
        replica
            .runtime
            .catch_up_replica_branches(
                &owner,
                &replica.branch_lru,
                &replica.lifecycle,
                &mut checkpoints,
                Some(RuntimeStateKind::WasmProcessor),
                round,
            )
            .await;
        let held = checkpoints.held_after_round(&replica.lifecycle).await;
        assert_eq!(
            held.lacking, 1,
            "after the round {round:?} only the branch with a save is missing here"
        );
    }
    let mut asked_for = Vec::new();
    for request in owner.requests.borrow().iter() {
        if let OwnerRequest::Checkpoint { branch, .. } = request {
            asked_for.push(branch.clone());
        }
    }
    asked_for.sort_by(BranchKey::canonical_order);
    assert_eq!(
        asked_for,
        [saved.clone(), saved, started_over],
        "the second round asks only for the save that is missing here"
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
    replica.owner.fail_listings();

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

/// A replica drops its copy of a branch with the first lifecycle that no longer names it. A unit
/// that forgets the branch's key so that an older record can go on stores such a lifecycle before it
/// confirms the forget. Until the claim of the key settles, only its next regular save tells its
/// replicas of it, as of every other branch that ended. A replica that asks before gets the
/// lifecycle from before the forget, and keeps its copy.
#[nervix_primitives::test]
async fn a_replica_keeps_its_copy_of_a_forgotten_branch_until_the_owners_next_regular_save() {
    let replica = CaughtUpReplica::new(2);
    let [kept, forgotten] = [0, 1].map(|index| replica.branch_placement(index));
    let without_forgotten = branch_lifecycle_snapshot(LIFECYCLE + 1, &replica.branches[..1]);

    let mut save = ClaimedLifecycleSave::default();
    save.start(
        &replica.owner.runtime,
        replica.branch_lru.clone(),
        without_forgotten.lsm,
        decode_branch_lru_snapshot(&without_forgotten.payload).expect("the lifecycle decodes"),
        None,
        DueSave::ForNode,
    );
    let saved = save.until_ended().await;
    assert!(
        matches!(saved, Some(LifecycleSaveEnd::Stored { .. })),
        "the owner stores the lifecycle its forget waits for, found {saved:?}"
    );
    replica.take_owners_lifecycle().await;
    assert!(
        replica.lifecycle.passive_checkpoint(&forgotten).is_some(),
        "the replica dropped its copy before its owner's regular save told it of the lifecycle"
    );

    replica
        .owner
        .runtime
        .persist_branch_lru_snapshot(replica.branch_lru.clone(), without_forgotten)
        .expect("the owner's regular save stores its lifecycle");
    replica.take_owners_lifecycle().await;
    assert_eq!(replica.lifecycle.passive_checkpoint(&forgotten), None);
    assert!(replica.lifecycle.passive_checkpoint(&kept).is_some());
}

/// A runtime with a state store in `directory`, as each node of a cluster has.
fn node_with_store(directory: &tempfile::TempDir) -> Runtime {
    let database = fjall::Database::builder(directory.path())
        .open()
        .expect("the state database opens");
    Runtime::with_persistence(Some(database), Duration::from_secs(3_600))
        .expect("the runtime opens its state store")
}

/// Publishes on `runtime` what a schedule says of the deduplicator while it reads `schema`: node-1
/// runs it, and node-2 keeps its copies.
fn schedule_deduplicator(runtime: &Runtime, schema: SchemaFingerprint) {
    let owner = named::<ClusterNodeName>("node-1");
    runtime.publish_state_assignment(
        DomainNodeRef::node_in(
            domain("default"),
            ModelKind::Deduplicator,
            named::<ModelName>(DEDUPLICATOR),
        ),
        ScheduledStateAssignment {
            checkpoint_lineage: CheckpointLineage::new(0),
            identity: ScheduledStateIdentity {
                inferencer_model: None,
                schema_fingerprint: schema,
                wasm_state_generations: None,
            },
            checkpoint_owners: Some(CheckpointOwners {
                primary: Some(owner.clone()),
                executors: BTreeSet::from([owner]),
                replicas: BTreeSet::from([named("node-2")]),
            }),
        },
    );
}

fn deduplicator_placement(
    runtime: &Runtime,
    state: RuntimeStateKind,
    tenant: Option<&str>,
) -> RuntimeStatePlacement {
    let mut branch = None;
    if let Some(tenant) = tenant {
        branch = string_branch_key("tenant", tenant);
    }
    runtime
        .state_placement(
            &domain("default"),
            state,
            ModelKind::Deduplicator,
            named::<ModelName>(DEDUPLICATOR),
            branch,
        )
        .expect("the published schedule names the deduplicator's state")
}

/// The owner of a deduplicator that began under the schedule in force: its list of branches is at
/// revision `list` and names `tenants`, and the state of each of them is at revision `copies`.
fn owner_since_schedule(
    runtime: Runtime,
    replica: &Runtime,
    list: u64,
    copies: u64,
    tenants: &[&str],
) -> InProcessOwner {
    let branches = tenants
        .iter()
        .map(|tenant| string_branch_key("tenant", tenant))
        .collect::<Vec<_>>();
    runtime
        .persist_branch_lru_snapshot(
            deduplicator_placement(&runtime, RuntimeStateKind::BranchLru, None),
            branch_lifecycle_snapshot(list, &branches),
        )
        .expect("the owner saves its list of branches");
    for tenant in tenants {
        let state = runtime
            .replicated_deduplicator_state(deduplicator_placement(
                &runtime,
                RuntimeStateKind::Deduplicator,
                Some(tenant),
            ))
            .expect("the branch state starts");
        let mut keyspace = ReplicatedDeduplicatorState::keyspace(&state, 1);
        for revision in 1..=copies {
            assert!(
                keyspace.reserve_new_key(
                    DeduplicatorKey::new(vec![ReorderKeyPart::Utf8(format!("txn-{revision}"))]),
                    Timestamp::from_unix_nanos(1),
                    Duration::from_secs(600),
                ),
                "a key the branch never saw is new"
            );
            keyspace.publish();
        }
        assert_eq!(state.generations.load().revision, copies);
    }
    InProcessOwner::new(runtime, named("node-1"), replica.clone(), named("node-2"))
}

/// What a replica task of the deduplicator keeps from one round to the next.
struct ReplicaTask {
    list: RuntimeStatePlacement,
    lifecycle: Arc<ReplicatedBranchLifecycle>,
    checkpoints: ReplicaBranchCheckpoints,
}

impl ReplicaTask {
    async fn round_started_by(
        &mut self,
        replica: &Runtime,
        owner: &InProcessOwner,
        round: CatchUpRound,
    ) {
        replica
            .catch_up_replica_branches(
                owner,
                &self.list,
                &self.lifecycle,
                &mut self.checkpoints,
                Some(RuntimeStateKind::Deduplicator),
                round,
            )
            .await;
    }

    /// Runs the round that the owner's offer of what changed among the entity's branches starts.
    async fn take_offer(&mut self, replica: &Runtime, owner: &InProcessOwner) {
        owner.offer_changes(&self.list, &self.lifecycle);
        self.round_started_by(replica, owner, CatchUpRound::Offered)
            .await;
    }
}

/// Runs the first round of the replica task that `replica` starts for the deduplicator under the
/// schedule in force, and returns the task.
async fn start_replica_task(replica: &Runtime, owner: &InProcessOwner) -> ReplicaTask {
    let list = deduplicator_placement(replica, RuntimeStateKind::BranchLru, None);
    let lifecycle = replica.replicated_branch_lifecycle(&list);
    replica
        .restore_replica_branch_lifecycle(&list, &lifecycle)
        .expect("the replica reads the list its storage keeps");
    let mut task = ReplicaTask {
        list,
        lifecycle,
        checkpoints: ReplicaBranchCheckpoints::default(),
    };
    task.round_started_by(replica, owner, CatchUpRound::First)
        .await;
    task
}

/// What a replica holds of the deduplicator, as the node that takes over from its owner finds it.
#[derive(Debug, PartialEq, Eq)]
struct HeldCopies {
    /// The revision of the list of branches that the owner's announcements reach.
    list: Option<CheckpointRevision>,
    /// The stored copy of each tenant's state.
    tenants: Vec<Held>,
}

fn held_copies(replica: &Runtime, tenants: &[&str]) -> HeldCopies {
    let list = deduplicator_placement(replica, RuntimeStateKind::BranchLru, None);
    HeldCopies {
        list: replica
            .branch_lifecycle(&list)
            .and_then(|lifecycle| lifecycle.latest())
            .map(|held| held.revision()),
        tenants: tenants
            .iter()
            .map(|tenant| {
                replica
                    .stored_replica_checkpoint(&deduplicator_placement(
                        replica,
                        RuntimeStateKind::Deduplicator,
                        Some(tenant),
                    ))
                    .expect("the replica reads the copy its storage keeps")
            })
            .collect(),
    }
}

/// An operator adds a field to the schema a deduplicator reads and removes it again. The owner
/// starts from nothing after either change, in the same owner history, so what it offers next has
/// lower revisions than the copies the replica held before. The replica keeps nothing of that time,
/// so it takes the owner's list and copies like those of any other graph node.
#[nervix_primitives::test]
async fn a_replica_takes_the_copies_of_a_deduplicator_whose_first_schema_returned() {
    let first = SchemaFingerprint::from_digest([7; 32]);
    let altered = SchemaFingerprint::from_digest([9; 32]);
    let tenants = ["acme", "globex"];
    let directories = [(); 3].map(|()| tempfile::tempdir().expect("a state directory opens"));
    let [replica, owner_before, owner_after] = directories.each_ref().map(node_with_store);
    attach_loopback_cluster(&replica, &named("node-2")).await;
    for runtime in [&replica, &owner_before, &owner_after] {
        schedule_deduplicator(runtime, first);
    }
    let owner = owner_since_schedule(owner_before, &replica, 7, 3, &tenants);
    start_replica_task(&replica, &owner).await;
    assert_eq!(
        held_copies(&replica, &tenants),
        HeldCopies {
            list: Some(rev(7)),
            tenants: vec![Held::Revision(rev(3)); 2],
        }
    );

    for schema in [altered, first] {
        schedule_deduplicator(&replica, schema);
        replica
            .purge_stale_runtime_state(&domain("default"))
            .expect("the replica removes the state of the replaced schema");
    }
    // Only the replica lived through the change here, so nothing but what it kept can stand in the
    // way of the owner's copies.
    let owner = owner_since_schedule(owner_after, &replica, 1, 1, &tenants);
    start_replica_task(&replica, &owner).await;
    assert_eq!(
        held_copies(&replica, &tenants),
        HeldCopies {
            list: Some(rev(1)),
            tenants: vec![Held::Revision(rev(1)); 2],
        },
        "the replica holds what the owner saved since the change was taken back"
    );
}

/// The revision of the list that names the branches an owner took over, and the one it took the
/// state of each of them over at.
const NAMED_IN: u64 = 7;
const COPIED: u64 = 3;

/// The owner of a deduplicator that took branches over, beside a replica that holds the list that
/// names them and a copy of each. The owner heard of none of it.
struct UnheardReplica {
    owner: InProcessOwner,
    replica: Runtime,
    task: ReplicaTask,
    /// The directories of the nodes' stores, kept for as long as the stores.
    _directories: [tempfile::TempDir; 2],
}

impl UnheardReplica {
    async fn of(tenants: &[&str]) -> Self {
        let directories = [(); 2].map(|()| tempfile::tempdir().expect("a state directory opens"));
        let [owning, replica] = directories.each_ref().map(node_with_store);
        for (node, runtime) in [("node-1", &owning), ("node-2", &replica)] {
            attach_loopback_cluster(runtime, &named(node)).await;
            schedule_deduplicator(runtime, SchemaFingerprint::from_digest([7; 32]));
        }
        let owner = owner_since_schedule(owning, &replica, NAMED_IN, COPIED, tenants);
        owner.reports_are_lost.store(true, Ordering::Relaxed);
        let task = start_replica_task(&replica, &owner).await;
        assert_eq!(
            held_copies(&replica, tenants),
            HeldCopies {
                list: Some(rev(NAMED_IN)),
                tenants: vec![Held::Revision(rev(COPIED)); tenants.len()],
            }
        );
        owner.reports_are_lost.store(false, Ordering::Relaxed);
        owner.requests.send_replace(Vec::new());
        let list = deduplicator_placement(&owner.runtime, RuntimeStateKind::BranchLru, None);
        let lifecycle = owner
            .runtime
            .branch_lifecycle(&list)
            .expect("the owner keeps the entity's lifecycle");
        // No branch runs here, so the test says what one would, and makes the owner's offers.
        lifecycle.note_published_branch_state();
        Self {
            owner,
            replica,
            task,
            _directories: directories,
        }
    }

    /// The branch of `tenant`, which the owner's lists name from revision `since` on.
    fn taken_over(&self, tenant: &str, since: u64) -> TakenOver {
        let list = deduplicator_placement(&self.owner.runtime, RuntimeStateKind::BranchLru, None);
        let key = string_branch_key("tenant", tenant).expect("one field forms a branch key");
        TakenOver::branch(list, since, key)
    }
}

/// A replica tells its owner of a copy when it installs it. The task that was to repeat that until
/// the owner took it can end first, as when either server restarts, and nothing has the replica look
/// again at a branch without input. An owner that took the branch over waits for exactly that.
#[nervix_primitives::test]
async fn a_replica_task_that_starts_again_tells_its_owner_of_the_copy_it_waits_for() {
    let unheard = UnheardReplica::of(&["acme", "globex"]).await;
    let taken = unheard.taken_over("acme", NAMED_IN);
    let ended = CancellationToken::new();
    let owner = &unheard.owner;
    let mut waiting = pin!(
        owner
            .runtime
            .until_replicas_hold(&taken, WhileMissing::Wait, &ended)
    );
    assert!(
        futures_util::poll!(waiting.as_mut()).is_pending(),
        "the owner heard nothing of its replica's copies"
    );

    start_replica_task(&unheard.replica, owner).await;

    let held = timeout(PATIENCE, waiting)
        .await
        .expect("the owner hears that its replica has the branch");
    assert!(held.is_some(), "nothing ended the wait");
    assert_eq!(
        *owner.reports.borrow(),
        vec![
            ReportedCopy {
                branch: None,
                lsm: NAMED_IN,
            },
            ReportedCopy {
                branch: string_branch_key("tenant", "acme"),
                lsm: COPIED,
            },
        ],
        "a replica says nothing of a branch that its owner does not wait for"
    );
}

/// An owner that builds its unit again starts without what the replicas told the unit before, while
/// they go on with every copy they had. The replica learns from the owner's next offer that the
/// owner waits for a branch, and fetches nothing for it but the list that names it.
#[nervix_primitives::test]
async fn a_replica_that_has_a_copy_tells_an_owner_that_begins_to_wait_for_it() {
    let tenants = ["acme", "globex"];
    let mut unheard = UnheardReplica::of(&tenants).await;
    let named_again = NAMED_IN + 1;
    let taken = unheard.taken_over("acme", named_again);
    let owner = &unheard.owner;
    owner
        .runtime
        .persist_branch_lru_snapshot(
            unheard.task.list.clone(),
            branch_lifecycle_snapshot(
                named_again,
                &tenants.map(|tenant| string_branch_key("tenant", tenant)),
            ),
        )
        .expect("the owner saves its list of branches");
    let ended = CancellationToken::new();
    let mut waiting = pin!(
        owner
            .runtime
            .until_replicas_hold(&taken, WhileMissing::Wait, &ended)
    );
    assert!(
        futures_util::poll!(waiting.as_mut()).is_pending(),
        "the owner heard nothing of its replica's copies"
    );

    unheard.task.take_offer(&unheard.replica, owner).await;

    let held = timeout(PATIENCE, waiting)
        .await
        .expect("the owner hears that its replica has the branch");
    assert!(held.is_some(), "nothing ended the wait");
    assert_eq!(
        *owner.requests.borrow(),
        vec![
            OwnerRequest::Lifecycle {
                after_lsm: Some(NAMED_IN),
            },
            OwnerRequest::Listing,
        ]
    );
    assert_eq!(
        *owner.reports.borrow(),
        vec![
            ReportedCopy {
                branch: None,
                lsm: named_again,
            },
            ReportedCopy {
                branch: string_branch_key("tenant", "acme"),
                lsm: COPIED,
            },
        ]
    );
}

/// A node with a state store in `directory` whose replica tasks read one page of a catalog in a
/// round.
fn node_reading_a_page_a_round(directory: &tempfile::TempDir) -> Runtime {
    let database = fjall::Database::builder(directory.path())
        .open()
        .expect("the state database opens");
    let environment = RuntimeEnvironment {
        db: Some(database),
        ..RuntimeEnvironment::transient(Executor::default())
    };
    let mut settings = RuntimeSettings::resolve(Some(Duration::from_secs(3_600)), None)
        .expect("the runtime settings declare no validation");
    settings.data_plane = DataPlaneSettings::resolve(DataPlaneSettingOverrides {
        catch_up_pages: Some(1),
        ..Default::default()
    })
    .expect("a round may read a single page");
    Runtime::with_environment(environment, settings).expect("the runtime opens its state store")
}

/// How many pages of its catalog `requests` asked an owner for.
fn pages_read(requests: &watch::Sender<Vec<OwnerRequest>>) -> usize {
    let requests = requests.borrow();
    let pages = requests
        .iter()
        .filter(|request| **request == OwnerRequest::Listing);
    pages.count()
}

/// The owner of a quiet graph node offers its replicas nothing after the offer that started them.
/// So a replica that finds more branches there than a round reads goes on by itself, until it has
/// them all.
#[nervix_primitives::test]
async fn a_replica_copies_every_branch_of_a_catalog_longer_than_a_round_reads() {
    let tenants = ["acme", "globex", "hooli", "initech", "umbrella"];
    let directories = [(); 2].map(|()| tempfile::tempdir().expect("a state directory opens"));
    let replica = node_reading_a_page_a_round(&directories[0]);
    let owning = node_with_store(&directories[1]);
    attach_loopback_cluster(&replica, &named("node-2")).await;
    for runtime in [&replica, &owning] {
        schedule_deduplicator(runtime, SchemaFingerprint::from_digest([7; 32]));
    }
    let mut owner = owner_since_schedule(owning, &replica, NAMED_IN, COPIED, &tenants);
    owner.page = Some(nonzero_ext::nonzero!(2_usize));
    let list = deduplicator_placement(&replica, RuntimeStateKind::BranchLru, None);
    let lifecycle = replica.replicated_branch_lifecycle(&list);
    let mut reports = owner.reports.subscribe();
    let (stop, stopping) = watch::channel(false);
    let followed = FollowedEntity {
        branch_lru: list.clone(),
        lifecycle: lifecycle.clone(),
        branch_states: Some(RuntimeStateKind::Deduplicator),
        copies: crate::runtime::unit_sync::UnitCopies::default(),
    };
    let task = replica.follow_branch_state_owner(
        &owner,
        &followed,
        AssignmentWatch::new(
            replica.state_assignment_for_unit(&list.unit_ref()),
            replica.state_assignment_publications(),
        ),
        stopping,
    );
    let copied = async {
        reports
            .wait_for(|reports| {
                tenants.iter().all(|tenant| {
                    reports.contains(&ReportedCopy {
                        branch: string_branch_key("tenant", tenant),
                        lsm: COPIED,
                    })
                })
            })
            .await
            .expect("the owner keeps recording");
        stop.send_replace(true);
    };
    timeout(PATIENCE, futures_util::future::join(task, copied))
        .await
        .expect("the replica copies the branches of every page, although nothing changes");

    assert_eq!(
        held_copies(&replica, &tenants),
        HeldCopies {
            list: Some(rev(NAMED_IN)),
            tenants: vec![Held::Revision(rev(COPIED)); tenants.len()],
        }
    );
    assert_eq!(
        pages_read(&owner.requests),
        3,
        "each round read one page of two branches, and none read a page again"
    );
}

/// A node or domain that stops waits for its replica tasks, however much of a catalog they have
/// still to read.
#[nervix_primitives::test]
async fn a_replica_task_told_to_stop_leaves_the_rest_of_a_long_catalog_unread() {
    let directory = tempfile::tempdir().expect("the replica state directory opens");
    let replica = node_reading_a_page_a_round(&directory);
    publish_state_identity(
        &replica,
        &domain("default"),
        ModelKind::Deduplicator,
        named::<ModelName>(DEDUPLICATOR),
    );
    let mut tenants = Vec::new();
    for index in 0..20 {
        tenants.push(string_branch_key("tenant", &format!("tenant-{index}")));
    }
    let list = deduplicator_placement(&replica, RuntimeStateKind::BranchLru, None);
    let lifecycle = replica.replicated_branch_lifecycle(&list);
    replica
        .install_replica_branch_lru_snapshot(
            &list,
            &lifecycle,
            branch_lifecycle_snapshot(LIFECYCLE, &tenants),
        )
        .expect("the branch lifecycle installs");
    let catalog = BranchCheckpointCatalog::with_epoch(1);
    let mut states = Vec::new();
    for tenant in &tenants {
        let state = RuntimeState::Deduplicator {
            schema: SchemaFingerprint::from_digest([7; 32]),
        };
        states.push(catalog.register(tenant.clone(), state, 5));
    }
    let owner = SlowOwner {
        node: named("node-1"),
        replica: named("node-2"),
        catalog,
        slow: tenants[0].clone(),
        released: watch::Sender::new(false),
        requests: watch::Sender::new(Vec::new()),
    };
    let mut asked = owner.requests.subscribe();
    let (stop, stopping) = watch::channel(false);
    let followed = FollowedEntity {
        branch_lru: list.clone(),
        lifecycle: lifecycle.clone(),
        branch_states: Some(RuntimeStateKind::Deduplicator),
        copies: crate::runtime::unit_sync::UnitCopies::default(),
    };
    let task = replica.follow_branch_state_owner(
        &owner,
        &followed,
        AssignmentWatch::new(
            replica.state_assignment_for_unit(&list.unit_ref()),
            replica.state_assignment_publications(),
        ),
        stopping,
    );
    let stopped = async {
        let fetch = OwnerRequest::Checkpoint {
            branch: tenants[0].clone(),
            after_lsm: None,
        };
        asked
            .wait_for(|requests| requests.contains(&fetch))
            .await
            .expect("the owner keeps recording");
        stop.send_replace(true);
        owner.released.send_replace(true);
    };
    timeout(PATIENCE, futures_util::future::join(task, stopped))
        .await
        .expect("the task ends after the round it was in");

    assert_eq!(
        pages_read(&owner.requests),
        1,
        "the task read more of the catalog after it was told to stop"
    );
}

/// While a round fetches the branches of one catalog page, an earlier offer from the owner can
/// still arrive naming the cursor that page reached. The replica already knows the catalog has
/// further pages after that cursor, so that offer must not keep it from reading the rest.
#[nervix_primitives::test]
async fn an_offer_that_reached_no_further_than_the_last_page_does_not_stop_a_long_catalog() {
    let directory = tempfile::tempdir().expect("the replica state directory opens");
    let replica = node_reading_a_page_a_round(&directory);
    publish_state_identity(
        &replica,
        &domain("default"),
        ModelKind::Deduplicator,
        named::<ModelName>(DEDUPLICATOR),
    );
    let mut tenants = Vec::new();
    for index in 0..20 {
        tenants.push(string_branch_key("tenant", &format!("tenant-{index}")));
    }
    let list = deduplicator_placement(&replica, RuntimeStateKind::BranchLru, None);
    let lifecycle = replica.replicated_branch_lifecycle(&list);
    replica
        .install_replica_branch_lru_snapshot(
            &list,
            &lifecycle,
            branch_lifecycle_snapshot(LIFECYCLE, &tenants),
        )
        .expect("the branch lifecycle installs");
    let catalog = BranchCheckpointCatalog::with_epoch(1);
    let mut states = Vec::new();
    for tenant in &tenants {
        let state = RuntimeState::Deduplicator {
            schema: SchemaFingerprint::from_digest([7; 32]),
        };
        states.push(catalog.register(tenant.clone(), state, 5));
    }
    let first_page_cursor = match catalog.changes_after(None, nonzero_ext::nonzero!(8_usize)) {
        crate::runtime::branch_checkpoint_catalog::CheckpointListing::Restarted(page)
        | crate::runtime::branch_checkpoint_catalog::CheckpointListing::Continued(page) => {
            assert!(page.more, "the first page leaves further pages unread");
            page.cursor
        }
    };
    let owner = SlowOwner {
        node: named("node-1"),
        replica: named("node-2"),
        catalog,
        slow: tenants[0].clone(),
        released: watch::Sender::new(false),
        requests: watch::Sender::new(Vec::new()),
    };
    let mut asked = owner.requests.subscribe();
    let (stop, stopping) = watch::channel(false);
    let followed = FollowedEntity {
        branch_lru: list.clone(),
        lifecycle: lifecycle.clone(),
        branch_states: Some(RuntimeStateKind::Deduplicator),
        copies: crate::runtime::unit_sync::UnitCopies::default(),
    };
    let task = replica.follow_branch_state_owner(
        &owner,
        &followed,
        AssignmentWatch::new(
            replica.state_assignment_for_unit(&list.unit_ref()),
            replica.state_assignment_publications(),
        ),
        stopping,
    );
    let driver = async {
        let first_branch = OwnerRequest::Checkpoint {
            branch: tenants[0].clone(),
            after_lsm: None,
        };
        asked
            .wait_for(|requests| requests.contains(&first_branch))
            .await
            .expect("the owner keeps recording");
        // An offer that reached only the end of page 1 arrives while page 1 is being fetched.
        lifecycle.announce_branches_changed(Some(rev(LIFECYCLE)), first_page_cursor);
        owner.released.send_replace(true);
        let last_branch = OwnerRequest::Checkpoint {
            branch: tenants[19].clone(),
            after_lsm: None,
        };
        asked
            .wait_for(|requests| requests.contains(&last_branch))
            .await
            .expect("the owner keeps recording");
        stop.send_replace(true);
    };
    timeout(PATIENCE, futures_util::future::join(task, driver))
        .await
        .expect("an offer at page 1's cursor must not keep the replica from reading pages 2 and 3");

    assert_eq!(
        pages_read(&owner.requests),
        3,
        "the replica read all three pages despite the offer at page 1's cursor"
    );
}
