//! Layer: test harness.
//! Owns: owner regressions for the round in which a replica task catches the branch states of an
//! entity up: the requests a round sends its owner, the branches it fetches, the branches it looks
//! at again, and the schedules that start another round; and for when a replica drops its copy of a
//! branch its owner forgot.
//! May depend on: runtime internals and an owner runtime the replica reaches in the same process.
//! Must not know: the interconnect, production control-plane orchestration or edge protocols.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_models::{
    CheckpointLineage, CheckpointRevision, DomainNodeRef, ModelKind, ModelName, SchemaFingerprint,
    Timestamp, WasmStateGeneration, WasmStateGenerations,
};
use nervix_primitives::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        watch,
    },
    time::timeout,
};

use super::*;
use crate::runtime::{
    branch_checkpoint_catalog::BranchCheckpointCatalog,
    branch_lifecycle_state::LifecycleReach,
    branch_lru_state::decode_branch_lru_snapshot,
    claimed_lifecycle::{ClaimedLifecycleSave, LifecycleSaveEnd},
};

const DEDUPLICATOR: &str = "dedup_orders";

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
    /// The requests answered since a test last took them, which a test can also wait for.
    requests: watch::Sender<Vec<OwnerRequest>>,
    /// Whether every catalog read fails, as one does when the owner does not answer in time.
    listing_fails: AtomicBool,
}

impl InProcessOwner {
    fn record(&self, request: OwnerRequest) {
        self.requests.send_modify(|requests| requests.push(request));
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
            .receive_in_process(placement, source)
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

    /// No interconnect joins the two runtimes, so nothing carries an acknowledgement.
    fn acknowledge(&self, _placement: &RuntimeStatePlacement, _revision: CheckpointRevision) {}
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
            owner: InProcessOwner {
                replica: replica.clone(),
                runtime: owner,
                node: ClusterNodeName::parse("node-1").expect("valid node name"),
                requests: watch::Sender::new(Vec::new()),
                listing_fails: AtomicBool::new(false),
            },
            replica,
            branch_lru,
            lifecycle,
            checkpoints: ReplicaBranchCheckpoints::default(),
            branches,
            states,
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
                Some(RuntimeStateKind::Deduplicator),
                round,
            )
            .await;
        self.owner.requests.send_replace(Vec::new())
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

    /// Leave with the replica's lifecycle the owner's offer of the entity's changes as they are
    /// now: the lifecycle the owner tells its replicas of and how far its catalog reached.
    fn offer_owner_changes(&self) {
        let owner = self
            .owner
            .runtime
            .branch_lifecycle(&self.branch_lru)
            .expect("the owner keeps the entity's lifecycle");
        self.lifecycle.announce_branches_changed(
            owner.offered().map(|offered| offered.revision()),
            owner.catalog().cursor(),
        );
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
    let mut asked = replica.owner.requests.subscribe();
    let (_stop, stopping) = watch::channel(false);
    let runtime = &replica.replica;
    let task = runtime.follow_branch_state_owner(
        &replica.owner,
        &replica.branch_lru,
        &replica.lifecycle,
        Some(RuntimeStateKind::Deduplicator),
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

/// The owner of a WASM processor that keeps the request for one branch's checkpoint open until a
/// test lets it go. It holds no checkpoint newer than the replica's, so nothing is installed.
struct SlowOwner {
    node: ClusterNodeName,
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
    let processor = DomainNodeRef::node_in(
        domain("default"),
        ModelKind::WasmProcessor,
        named::<ModelName>("counting_guest"),
    );
    let schema = SchemaFingerprint::from_digest([7; 32]);
    let directory = tempfile::tempdir().expect("the replica state directory opens");
    let db = fjall::Database::builder(directory.path())
        .open()
        .expect("the state database opens");
    let replica = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("the runtime opens its state store");
    let install_schedule = |generations: WasmStateGenerations| {
        replica.publish_state_assignment(
            processor.clone(),
            ScheduledStateAssignment {
                checkpoint_lineage: CheckpointLineage::new(0),
                identity: ScheduledStateIdentity {
                    inferencer_model: None,
                    schema_fingerprint: schema,
                    wasm_state_generations: Some(generations),
                },
                checkpoint_owners: None,
            },
        );
    };
    let mut generations = WasmStateGenerations::first();
    install_schedule(generations.clone());
    let branch_lru = replica
        .state_placement(
            &domain("default"),
            RuntimeStateKind::BranchLru,
            ModelKind::WasmProcessor,
            named::<ModelName>("counting_guest"),
            None,
        )
        .expect("the published identity places the branch lifecycle");
    let lifecycle = replica.replicated_branch_lifecycle(&branch_lru);
    let kept = string_branch_key("tenant", "kept");
    let reset = string_branch_key("tenant", "reset");
    replica
        .install_replica_branch_lru_snapshot(
            &branch_lru,
            &lifecycle,
            branch_lifecycle_snapshot(LIFECYCLE, &[kept.clone(), reset.clone()]),
        )
        .expect("the branch lifecycle installs");

    let started = generations.begin_branch(
        reset
            .as_ref()
            .expect("a tenant has a branch key")
            .fingerprint(),
    );
    let guest_state =
        |generation: WasmStateGeneration| RuntimeState::WasmProcessor { schema, generation };
    let catalog = BranchCheckpointCatalog::with_epoch(1);
    let _kept_state = catalog.register(kept.clone(), guest_state(WasmStateGeneration::FIRST), 5);
    let _reset_state = catalog.register(reset.clone(), guest_state(started), 1);
    let owner = SlowOwner {
        node: ClusterNodeName::parse("node-1").expect("valid node name"),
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
    let task = replica.follow_branch_state_owner(
        &owner,
        &branch_lru,
        &lifecycle,
        Some(RuntimeStateKind::WasmProcessor),
        AssignmentWatch::new(
            replica.state_assignment_for_unit(&branch_lru.unit_ref()),
            replica.state_assignment_publications(),
        ),
        stopping,
    );
    let fetched = async {
        asked
            .wait_for(|requests| requests.contains(&fetch_of(&kept)))
            .await
            .expect("the owner keeps recording");
        install_schedule(generations);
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

/// A replica drops its copy of a branch with the first lifecycle that no longer names it. A unit
/// that gave the branch's key away stores such a lifecycle before it confirms the forget, and the
/// replica's copy can be the only one left beside the key's new owner then. So the replica keeps it
/// until the unit's next regular save, whose lifecycle its owner tells it of.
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
        LifecycleReach::Node,
    );
    let saved = save.until_ended().await;
    assert!(
        matches!(saved, Some(LifecycleSaveEnd::Stored { .. })),
        "the owner stores the lifecycle its forget waits for, found {saved:?}"
    );
    replica.take_owners_lifecycle().await;
    assert!(
        replica.lifecycle.passive_checkpoint(&forgotten).is_some(),
        "the replica dropped a copy that may be the only one left beside the key's new owner"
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
    InProcessOwner {
        runtime,
        replica: replica.clone(),
        node: named("node-1"),
        requests: watch::Sender::new(Vec::new()),
        listing_fails: AtomicBool::new(false),
    }
}

/// Runs the first round of the replica task that `replica` starts for the deduplicator under the
/// schedule in force.
async fn start_replica_task(replica: &Runtime, owner: &InProcessOwner) {
    let list = deduplicator_placement(replica, RuntimeStateKind::BranchLru, None);
    let lifecycle = replica.replicated_branch_lifecycle(&list);
    replica
        .restore_replica_branch_lifecycle(&list, &lifecycle)
        .expect("the replica reads the list its storage keeps");
    replica
        .catch_up_replica_branches(
            owner,
            &list,
            &lifecycle,
            &mut ReplicaBranchCheckpoints::default(),
            Some(RuntimeStateKind::Deduplicator),
            CatchUpRound::First,
        )
        .await;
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
