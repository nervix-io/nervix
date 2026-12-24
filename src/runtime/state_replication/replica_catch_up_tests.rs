//! Layer: test harness.
//! Owns: owner regressions for the round in which a replica task catches the branch states of an
//! entity up: the requests a round sends its owner, the branches it fetches, and the branches it
//! looks at again; and for when a replica drops its copy of a branch its owner forgot.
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
use nervix_primitives::sync::Arc;

use super::{
    in_process_owner::{InProcessOwner, OwnerRequest},
    *,
};
use crate::runtime::{
    branch_lifecycle_state::{ChangedBranches, LifecycleReach},
    branch_lru_state::decode_branch_lru_snapshot,
    claimed_lifecycle::{ClaimedLifecycleSave, LifecycleSaveEnd},
};

const DEDUPLICATOR: &str = "dedup_orders";

const GUEST: &str = "counting_guest";

/// The revision of the branch lifecycle the owner and its caught-up replica hold.
const LIFECYCLE: u64 = 1;

fn rev(lsm: u64) -> CheckpointRevision {
    CheckpointRevision::new(CheckpointLineage::new(0), lsm)
}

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
            owner: InProcessOwner::new(owner, named("node-1"), replica.clone(), named("node-2")),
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
        self.owner.take_requests()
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
        ChangedBranches {
            lifecycle: owner.offered().map(|offered| offered.revision()),
            catalog: owner.catalog().cursor(),
        }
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
        self.offer(self.owner_changes());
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
/// that gave the branch's key away stores such a lifecycle before it confirms the forget, and the
/// replica's copy can be the only one left beside the key's new owner then. So the replica keeps it
/// until the unit's next regular save, whose lifecycle its owner tells it of.
#[nervix_primitives::test]
async fn a_replica_keeps_its_copy_of_a_forgotten_branch_until_the_owners_next_regular_save() {
    let replica = CaughtUpReplica::new(2);
    let [kept, forgotten] = [0, 1].map(|index| replica.owned_placement(index));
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
    InProcessOwner::new(runtime, named("node-1"), replica.clone(), named("node-2"))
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
