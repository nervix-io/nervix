//! The saves of a guest beside everything that copies them, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The ordering invariants between a branch that saves its guest after every callback
//!   and the tasks that copy those saves. The disk and a replica only ever receive a whole save at
//!   its own revision, and never an earlier one after a later one. A replica finds the save it was
//!   described while the guest goes on. An ownership move takes the last save the guest made. A
//!   branch keeps its newest save and at most the one being written. A stop leaves the last save on
//!   the disk, a key that returns continues from it, and a reset's new lifetime shows nothing of
//!   the one it ended. A sync that saw the rows of a callback leaves that callback's save on the
//!   disk.
//! - **Depends on.** The production guest state, its snapshot task, the replica's answer and fetch,
//!   the capture of an ownership move, the reset's first save, a sync's request for a save, the
//!   state store, and the Shuttle runner of the model harness.
//! - **Must not know.** Guest execution, the interconnect, or how a stored checkpoint is laid out.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeSet, time::Duration};

use fjall::Database;
use nervix_checkpoint_replication::SaveAnswer;
use nervix_interconnect::{StateCheckpointRead, StateSnapshotEnvelope};
use nervix_model_harness::shuttle::{check_interleavings, check_random_and_pct};
use nervix_models::{
    CheckpointLineage, ClusterNodeName, DomainName, DomainNodeRef, HeldMemoryHolder, ModelKind,
    ModelName, SchemaFingerprint, Unit, WasmStateGenerations, WasmStateResetScope,
};
use nervix_primitives::{
    sync::{mpsc, watch},
    task::{JoinHandle, spawn, yield_now},
};

use super::{super::test_fixtures::*, *};
use crate::runtime::{
    BranchKey, PreparedWasmStateResetBranch, ProcessorSnapshotRequest, RuntimeStateKind,
    ScheduledStateIdentity, UnitSaves,
    state_assignment::{CheckpointOwners, ScheduledStateAssignment},
    state_replication::{PublishedBranchState, routing::StateReplicationRequest},
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";
const DOMAIN: &str = "guest_saves";
const PROCESSOR: &str = "counting_guest";
/// The branch of every schedule. A key drawn anew would change the order in which a purge visits a
/// branch's lifetimes, and the second run of a schedule would take other steps than the first.
const TENANT: &str = "acme";
/// The node that runs the branch, whose runtime the checks drive.
const OWNER: &str = "node-1";
const REPLICAS: [&str; 2] = ["node-2", "node-3"];
/// What each save returns: one byte more than the store writes at once, so the branch can save again
/// while a save is half written.
const SAVE_BYTES: usize = 64 * 1024 + 1;
/// The saves a branch makes in one schedule. A save can be the newest one, the one being written,
/// or a third that must be gone by then.
const SAVES: u8 = 3;
/// What a fresh guest saves first after a reset, unlike any save of the lifetime before it.
const FRESH: u8 = 200;
/// Longer than any schedule. A modeled timer that a task waits for fires whatever its deadline.
const SNAPSHOT_INTERVAL: Duration = Duration::from_secs(600);

/// The branch of [`TENANT`] on the node that runs it.
///
/// The schedules of a check share one state store, which opens outside the model. Each removes what
/// it stored before it ends, so none reads what another stored.
#[derive(Clone)]
struct OwnedBranch {
    runtime: Runtime,
    placement: RuntimeStatePlacement,
    state: Arc<ReplicatedWasmProcessorState>,
}

/// The lifetime of the branch of [`TENANT`], which every save of a check names.
const LIFETIME: BranchLifetime = BranchLifetime::new(Some(1));

/// What the guest returns from its save number `saved`, with the spare capacity its seal takes, as
/// the host asks a guest for it.
fn guest_bytes(saved: u8) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(SAVE_BYTES + SealedGuestSave::SEAL_CAPACITY);
    bytes.resize(SAVE_BYTES, saved);
    bytes
}

/// What the node stores for the guest's save number `saved`: its bytes sealed with [`LIFETIME`].
fn stored_bytes(saved: u8) -> Vec<u8> {
    SealedGuestSave::seal(guest_bytes(saved), LIFETIME).assured("a check's save seals")
}

/// Check that `copy` is the whole save of its own revision.
///
/// Non-security BLAKE3: compares a checkpoint's description with the save it must describe.
fn assert_describes_its_save(copy: &StateSnapshotEnvelope) {
    let saved = u8::try_from(copy.lsm).assured("a check saves a handful of times");
    let bytes = stored_bytes(saved);
    assert_eq!(
        usize::try_from(copy.length),
        Ok(bytes.len()),
        "revision {saved} was described with another length"
    );
    assert_eq!(
        &copy.digest,
        blake3::hash(&bytes).as_bytes(),
        "revision {saved} was described with another save's bytes"
    );
}

/// Give the processor's single unit to [`OWNER`], with both [`REPLICAS`], in the state lifetimes
/// `generations` names.
fn assign(runtime: &Runtime, generations: WasmStateGenerations) {
    let mut replicas = BTreeSet::new();
    for replica in REPLICAS {
        replicas.insert(named::<ClusterNodeName>(replica));
    }
    runtime.publish_state_assignment(
        DomainNodeRef::node_in(
            domain(DOMAIN),
            ModelKind::WasmProcessor,
            named::<ModelName>(PROCESSOR),
        ),
        ScheduledStateAssignment {
            checkpoint_lineage: CheckpointLineage::new(0),
            identity: ScheduledStateIdentity {
                inferencer_model: None,
                schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
                wasm_state_generations: Some(generations),
            },
            checkpoint_owners: Some(CheckpointOwners {
                primary: Some(named(OWNER)),
                executors: BTreeSet::from([named(OWNER)]),
                replicas,
            }),
        },
    );
}

fn store_of(runtime: &Runtime) -> &RuntimeStateStore {
    runtime
        .inner
        .state_store
        .as_ref()
        .assured("the runtime was started over a state store")
}

impl OwnedBranch {
    /// Start the branch, whose guest has saved nothing yet.
    fn start(database: &Database) -> Self {
        let runtime = Runtime::with_persistence(Some(database.clone()), SNAPSHOT_INTERVAL)
            .assured("the state store the checks share opens for every schedule");
        assign(&runtime, WasmStateGenerations::first());
        let placement = Self::current_placement(&runtime, string_branch_key("tenant", TENANT));
        let state = runtime
            .replicated_wasm_processor_state(placement.clone())
            .assured("the schedule before this one removed what it stored");
        Self {
            runtime,
            placement,
            state,
        }
    }

    /// Where the state of the branch `key` is placed in the lifetime the node is assigned now.
    fn current_placement(runtime: &Runtime, key: Option<BranchKey>) -> RuntimeStatePlacement {
        runtime
            .run_state_placement_for_unit(
                &domain(DOMAIN),
                RuntimeStateKind::WasmProcessor,
                ModelKind::WasmProcessor,
                named::<ModelName>(PROCESSOR),
                Unit::SINGLE,
                key,
            )
            .assured("the check assigned the processor before it asks where its state is placed")
    }

    fn store(&self) -> &RuntimeStateStore {
        store_of(&self.runtime)
    }

    /// Save as the guest's callback number `saved` does.
    fn save(&self, saved: u8) {
        assert_eq!(
            self.state.save(guest_bytes(saved), LIFETIME),
            u64::from(saved),
            "each save takes the next revision"
        );
    }

    /// How many of the guest's saves the node counts in its state memory.
    fn saves_in_memory(&self) -> u64 {
        let held = self
            .runtime
            .executor()
            .held_memory()
            .report()
            .bytes_of(HeldMemoryHolder::State)
            .assured("a node reports every kind of holder");
        let save = u64::try_from(SAVE_BYTES + SealedGuestSave::SEAL_CAPACITY)
            .assured("one stored save's allocation fits u64");
        assert_eq!(held % save, 0, "the node counts a part of a save");
        held / save
    }

    /// Start the task that offers and writes the branch's saves, as the start of a branch does.
    fn start_snapshot_task(&self) -> SnapshotTask {
        self.start_snapshot_task_of(&UnitSaves::default())
    }

    /// Start that task as one of the unit whose saves a sync asks through `saves`.
    fn start_snapshot_task_of(&self, saves: &UnitSaves) -> SnapshotTask {
        let (stop, _) = watch::channel(false);
        let (request, requests) = mpsc::channel(1);
        let task = self
            .runtime
            .spawn_published_branch_state_snapshot_task(
                &stop,
                PublishedBranchState::WasmProcessor(self.state.clone()),
                request,
                (),
                saves,
            )
            .assured("a runtime over a state store starts the task");
        SnapshotTask {
            stop,
            requests,
            task,
        }
    }

    /// What this node admits a replica's request for the branch's state as.
    fn admitted_request(&self) -> StateReplicationRequest {
        self.try_admitted_request()
            .assured("the node owns the branch in the lifetime it asks for")
    }

    /// What this node admits a replica's request for the branch's state as, or `None` while the
    /// branch's route is ending or its lifetime has been replaced (matching production
    /// `resolve_state_replication_request`).
    fn try_admitted_request(&self) -> Option<StateReplicationRequest> {
        self.runtime
            .inner
            .state_replication_routing
            .assigned_request(&self.placement, &named(OWNER))
    }

    /// Ask for the state as a replica does that already holds `after`, and check that the answer
    /// is one whole save.
    async fn describe(&self, after: Option<CheckpointRevision>) -> Option<StateSnapshotEnvelope> {
        self.describe_request(self.admitted_request(), after).await
    }

    /// Ask for the state through production request admission: a request refused while the route
    /// is ending answers nothing, just as `StateSync` returns `Rejected`.
    async fn describe_if_admitted(
        &self,
        after: Option<CheckpointRevision>,
    ) -> Option<StateSnapshotEnvelope> {
        let admitted = self.try_admitted_request()?;
        self.describe_request(admitted, after).await
    }

    async fn describe_request(
        &self,
        admitted: StateReplicationRequest,
        after: Option<CheckpointRevision>,
    ) -> Option<StateSnapshotEnvelope> {
        let described = self
            .runtime
            .answer_state_sync_request(admitted, after)
            .await
            .assured("the state store takes every write of the check")?
            .describe()
            .await;
        assert_describes_its_save(&described);
        Some(described)
    }

    /// The save this node's disk holds, checked to be a whole save of its own revision.
    fn stored_save(&self) -> Option<u8> {
        let stored = self
            .store()
            .latest_snapshot(&self.placement)
            .assured("a stored checkpoint reads back whole")?;
        let saved = u8::try_from(stored.lsm).assured("a check saves a handful of times");
        assert!(
            stored.payload == stored_bytes(saved),
            "the disk holds other bytes at revision {saved}"
        );
        Some(saved)
    }

    /// The bytes and revision a new instance of the guest would restore.
    fn restorable_save(&self) -> Option<(u64, u8)> {
        let newest = self
            .state
            .newest_save()
            .assured("the branch runs, so its newest save is in memory")?;
        let first = *newest
            .stored()
            .first()
            .assured("no save of the checks is empty");
        assert!(newest.stored() == stored_bytes(first));
        Some((newest.revision().get(), first))
    }
}

/// The running snapshot task of one branch, what it asks the branch, and the signal that stops it.
struct SnapshotTask {
    stop: watch::Sender<bool>,
    requests: mpsc::Receiver<ProcessorSnapshotRequest>,
    task: JoinHandle<()>,
}

impl SnapshotTask {
    /// Run the guest's callbacks as its branch task does. The rows of each one leave, which `left`
    /// counts, before the guest saves what the callback changed, and the branch answers its
    /// snapshot task between two callbacks. It ends as a branch does.
    async fn run_callbacks(mut self, branch: OwnedBranch, left: watch::Sender<u8>) {
        for callback in 1..=SAVES {
            left.send_replace(callback);
            yield_now().await;
            branch.save(callback);
            while let Ok(request) = self.requests.try_recv() {
                request
                    .send(Ok(()))
                    .assured("the snapshot task waits for the branch it asked");
            }
            yield_now().await;
        }
        drop(left);
        self.finish().await;
    }

    /// Stop the task as the end of its branch does, and wait for its last write.
    async fn finish(self) {
        let Self {
            stop,
            mut requests,
            task,
        } = self;
        requests.close();
        while let Some(request) = requests.recv().await {
            request
                .send(Ok(()))
                .assured("the snapshot task waits for the branch it asked");
        }
        stop.send_replace(true);
        task.await.assured(MODEL_TASK_JOINS);
    }
}

/// Explore `invariant` with `explore`, over a branch that starts anew in each schedule and one state
/// store for all of them.
///
/// A check whose branch runs the snapshot task explores random and PCT schedules only: that task
/// waits for several events at once and takes one of those that are ready at random, which a
/// depth-first search does not allow.
fn check_a_branch<F>(explore: fn(Box<dyn Fn() + Send + Sync>), invariant: fn(OwnedBranch) -> F)
where
    F: Future<Output = ()> + 'static,
{
    let directory = tempfile::tempdir().assured("the state directory opens");
    let database = Database::builder(directory.path())
        .open()
        .assured("a new state directory opens");
    explore(Box::new(move || {
        shuttle::future::block_on(async {
            let branch = OwnedBranch::start(&database);
            let runtime = branch.runtime.clone();
            invariant(branch).await;
            // A written checkpoint is offered to the replicas by a task of the runtime. A node that
            // stops ends those tasks and waits for them, and so does every schedule.
            runtime.inner.state_replication_tasks.close();
            runtime.inner.state_replication_tasks.wait().await;
            store_of(&runtime)
                .purge_entity(
                    &domain(DOMAIN),
                    RuntimeStateKind::WasmProcessor,
                    ModelKind::WasmProcessor,
                    named::<ModelName>(PROCESSOR),
                )
                .assured("the state store takes every write of the check");
        });
    }));
}

/// The guest saves after three callbacks while the production snapshot task offers and writes what
/// it finds, a replica asks twice, and the disk is read beside them. Every copy is one whole save,
/// none is older than the copy read before it, and the stop leaves the last save on the disk.
async fn saves_beside_the_snapshot_task(branch: OwnedBranch) {
    let snapshots = branch.start_snapshot_task();
    let replica = spawn({
        let branch = branch.clone();
        async move {
            let offered = branch.state.offered_revision();
            let first = branch.describe(None).await;
            let first = first.map(|copy| copy.revision());
            assert!(
                first >= offered,
                "a replica that was told of {offered:?} was answered with {first:?}"
            );
            yield_now().await;
            if let Some(next) = branch.describe(first).await {
                assert!(
                    Some(next.revision()) > first,
                    "a replica was sent {next:?} beside the copy it holds"
                );
            }
        }
    });
    let disk = spawn({
        let branch = branch.clone();
        async move {
            let mut read_before = None;
            for _ in 0..SAVES {
                let stored = branch.stored_save();
                assert!(
                    stored >= read_before,
                    "the disk went back from save {read_before:?} to {stored:?}"
                );
                read_before = stored;
                yield_now().await;
            }
        }
    });
    for saved in 1..=SAVES {
        branch.save(saved);
        assert_eq!(
            branch.restorable_save(),
            Some((u64::from(saved), saved)),
            "a new instance restores the newest save at once"
        );
        yield_now().await;
    }
    snapshots.finish().await;
    assert_eq!(
        branch.stored_save(),
        Some(SAVES),
        "the stopped branch left its last save off the disk"
    );
    replica.await.assured(MODEL_TASK_JOINS);
    disk.await.assured(MODEL_TASK_JOINS);
    assert_eq!(branch.stored_save(), Some(SAVES));
}

#[test]
fn shuttle_guest_saves_reach_the_disk_whole_and_in_order() {
    check_a_branch(check_random_and_pct, saves_beside_the_snapshot_task);
}

/// Somebody follows the rows a guest passes on and has a sync save the branch whenever more of them
/// arrived. A callback's rows leave before its save, so a sync can come between the two. Each one is
/// told that the branch is saved only once the disk holds the save of every callback whose rows it
/// was asked behind, whether the branch goes on or ends with it.
async fn syncs_behind_the_rows_of_a_guest(branch: OwnedBranch) {
    let saves = UnitSaves::default();
    let snapshots = branch.start_snapshot_task_of(&saves);
    let (left, mut arrived) = watch::channel(0);
    let guest = spawn(snapshots.run_callbacks(branch.clone(), left));
    while arrived.changed().await.is_ok() {
        let seen = *arrived.borrow_and_update();
        assert_eq!(saves.ask().answer().await, SaveAnswer::Saved);
        let stored = branch.stored_save();
        assert!(
            stored >= Some(seen),
            "a sync behind the rows of callback {seen} left save {stored:?} on the disk"
        );
    }
    guest.await.assured(MODEL_TASK_JOINS);
}

#[test]
fn shuttle_a_sync_behind_a_guests_rows_leaves_their_save_on_the_disk() {
    check_a_branch(check_random_and_pct, syncs_behind_the_rows_of_a_guest);
}

/// Two replicas are told of one save, and each asks for it and then fetches the revision it was
/// described while the guest saves twice more. Whichever answer writes first, neither replaces the
/// copy the other replica is about to fetch.
async fn replicas_beside_a_guest_that_goes_on(branch: OwnedBranch) {
    branch.save(1);
    branch.state.offer_newest();
    let mut replicas = Vec::with_capacity(REPLICAS.len());
    for _ in REPLICAS {
        let branch = branch.clone();
        replicas.push(spawn(async move {
            let described = branch
                .describe(None)
                .await
                .assured("the replica asks after it was told of a save");
            yield_now().await;
            let fetched = branch
                .runtime
                .owned_checkpoint_source(
                    branch.runtime.executor(),
                    branch.admitted_request(),
                    StateCheckpointRead::Published,
                    described.revision(),
                )
                .await
                .assured("the state store reads what it holds");
            let Some(fetched) = fetched else {
                panic!("the node no longer holds {described:?}, which it described last");
            };
            assert_eq!(fetched.describe().await, described);
        }));
    }
    for saved in 2..=SAVES {
        branch.save(saved);
        yield_now().await;
    }
    for replica in replicas {
        replica.await.assured(MODEL_TASK_JOINS);
    }
    assert_eq!(
        branch.restorable_save(),
        Some((u64::from(SAVES), SAVES)),
        "copying a save changed the guest's newest one"
    );
}

#[test]
fn shuttle_replicas_fetch_the_save_they_were_described_while_the_guest_goes_on() {
    check_a_branch(check_interleavings, replicas_beside_a_guest_that_goes_on);
}

/// An ownership move takes the branch over while the production snapshot task offers and writes what
/// the guest saved. Wherever that task stands, in the middle of an offer included, the copy the move
/// describes to the next owner is the last save the guest made.
async fn an_ownership_move_beside_the_snapshot_task(branch: OwnedBranch) {
    let snapshots = branch.start_snapshot_task();
    for saved in 1..=SAVES {
        branch.save(saved);
        yield_now().await;
    }
    let described = branch
        .runtime
        .store_guest_handoff_checkpoint(&branch.placement, false)
        .await
        .assured("the state store takes every write of the check")
        .assured("the node runs the branch it hands over");
    assert_describes_its_save(&described);
    assert_eq!(
        described.lsm,
        u64::from(SAVES),
        "the next owner starts from a save the guest had already gone past"
    );
    snapshots.finish().await;
}

#[test]
fn shuttle_an_ownership_move_takes_the_last_save_beside_the_snapshot_task() {
    check_a_branch(
        check_random_and_pct,
        an_ownership_move_beside_the_snapshot_task,
    );
}

/// The guest saves and offers three times while two replicas ask for the state and a third leaves
/// in the middle of its answer. Whatever is being written then, the node's memory holds the newest
/// save and at most one more, and only the newest once every answer ended.
async fn answers_beside_a_guest_that_offers_every_save(branch: OwnedBranch) {
    /// The newest save and the one being written.
    const MOST_IN_MEMORY: u64 = 2;
    branch.save(1);
    branch.state.offer_newest();
    let mut replicas = Vec::with_capacity(REPLICAS.len());
    for _ in REPLICAS {
        let branch = branch.clone();
        replicas.push(spawn(async move {
            branch
                .describe(None)
                .await
                .assured("the replica asks after it was told of a save");
        }));
    }
    let leaving = spawn({
        let branch = branch.clone();
        async move {
            branch.describe(None).await;
        }
    });
    for saved in 2..=SAVES {
        branch.save(saved);
        let held = branch.saves_in_memory();
        assert!(
            held <= MOST_IN_MEMORY,
            "the node holds {held} saves of one branch after save {saved}"
        );
        branch.state.offer_newest();
        yield_now().await;
        leaving.abort();
    }
    for replica in replicas {
        replica.await.assured(MODEL_TASK_JOINS);
    }
    // An answer that left early may still be writing, and its permit is free once it ended.
    drop(branch.state.saves.codec.write_permit().await);
    assert_eq!(
        branch.saves_in_memory(),
        1,
        "a copied save stays in memory after its write ended"
    );
}

#[test]
fn shuttle_a_branch_holds_its_newest_save_and_at_most_the_one_being_written() {
    check_a_branch(
        check_interleavings,
        answers_beside_a_guest_that_offers_every_save,
    );
}

/// The branch is evicted while its snapshot task writes and a replica asks for its state, and its
/// key returns afterwards. Eviction ends the save in memory before the snapshot task ends, then
/// withdraws the branch's route, in-memory entry and stored checkpoint. Once eviction completes,
/// nothing of the branch remains in memory or on disk, no replica is answered for it, and the
/// returning key starts empty.
async fn an_evicted_branch_beside_a_replica(branch: OwnedBranch) {
    const LAST: u8 = 2;
    let snapshots = branch.start_snapshot_task();
    for saved in 1..=LAST {
        branch.save(saved);
        yield_now().await;
    }
    let replica = spawn({
        let branch = branch.clone();
        async move {
            branch.describe_if_admitted(None).await;
            branch.describe_if_admitted(None).await
        }
    });
    branch.state.end_lifetime();
    snapshots.finish().await;
    branch
        .runtime
        .retire_removed_wasm_guest_state(&branch.state, nervix_branches::StateRemoval::Withdraw)
        .assured("removing the evicted branch's guest state succeeds");
    let described = replica.await.assured(MODEL_TASK_JOINS);
    if let Some(described) = described {
        assert!(described.lsm <= u64::from(LAST));
    }
    assert_eq!(
        branch.saves_in_memory(),
        0,
        "an evicted branch keeps no save in memory"
    );
    assert_eq!(
        branch.stored_save(),
        None,
        "an evicted branch leaves no stored checkpoint behind"
    );
    assert!(
        !branch
            .runtime
            .inner
            .replicated_wasm_processor_states
            .contains_key(&branch.placement),
        "an evicted branch leaves no retained guest state entry"
    );
    assert!(
        branch.describe_if_admitted(None).await.is_none(),
        "an evicted branch answers no replica"
    );

    let copy = branch
        .runtime
        .read_guest_copy(&branch.placement)
        .await
        .assured("the state store reads cleanly");
    assert!(
        copy.is_none(),
        "a key that returns after eviction finds no stored save"
    );
    let state = branch
        .runtime
        .resumed_wasm_processor_state(branch.placement.clone(), None)
        .assured("the returning branch opens fresh state");
    let returned = OwnedBranch {
        state,
        ..branch.clone()
    };
    assert_eq!(
        returned.restorable_save(),
        None,
        "the returning key starts empty"
    );
    assert_eq!(
        returned.state.save(guest_bytes(SAVES), LIFETIME),
        1,
        "the returning branch starts fresh at revision 1"
    );
    assert_eq!(returned.restorable_save(), Some((1, SAVES)));
}

#[test]
fn shuttle_an_evicted_branch_ends_its_save_and_returns_empty() {
    check_a_branch(check_random_and_pct, an_evicted_branch_beside_a_replica);
}

/// A reset gives the branch its next lifetime while a task of the lifetime it ends still saves and
/// writes. The new lifetime's memory and disk only ever hold the fresh guest's first save, and once
/// the reset is published the former task may save no more and no replica is answered from its state.
/// The purge that follows the publication removes what the former lifetime stored, and none of its
/// writes stores anything behind that purge.
async fn a_reset_beside_the_lifetime_it_ends(former: OwnedBranch) {
    former.save(1);
    let snapshots = former.start_snapshot_task();
    let straggler = spawn({
        let former = former.clone();
        async move {
            for saved in 2..=SAVES {
                if former
                    .runtime
                    .check_wasm_state_authority(&former.state)
                    .is_err()
                {
                    return;
                }
                former.save(saved);
                yield_now().await;
            }
        }
    });

    let runtime = former.runtime.clone();
    let key = former.placement.branch_key.clone();
    let mut generations = WasmStateGenerations::first();
    let generation = generations.begin_reset(&WasmStateResetScope::Unparametrized);
    assign(&runtime, generations);
    assert!(
        runtime.check_wasm_state_authority(&former.state).is_err(),
        "a task of the ended lifetime may still save"
    );
    assert!(
        runtime
            .inner
            .state_replication_routing
            .assigned_request(&former.placement, &named(OWNER))
            .is_none(),
        "a replica is still answered from the ended lifetime"
    );
    let mut fresh = PreparedWasmStateResetBranch {
        key: key.clone(),
        incarnation: LIFETIME.incarnation(),
        lifetime: LIFETIME,
        initial_state: Some(guest_bytes(FRESH)),
        previous: None,
    };
    let domain: DomainName = domain(DOMAIN);
    runtime
        .save_fresh_wasm_state(
            &domain,
            &named(PROCESSOR),
            Unit::SINGLE,
            &mut fresh,
            generation,
        )
        .assured("the node owns the branch in its new lifetime");
    let placement = OwnedBranch::current_placement(&runtime, key);
    let state = runtime
        .replicated_wasm_processor_state(placement.clone())
        .assured("the new lifetime's state is in memory");
    let next = OwnedBranch {
        runtime,
        placement,
        state,
    };
    assert_eq!(
        next.restorable_save(),
        Some((1, FRESH)),
        "the new lifetime starts from another save"
    );
    next.runtime
        .purge_stale_runtime_state(&domain)
        .assured("the state store takes every write of the check");
    let next_snapshots = next.start_snapshot_task();
    straggler.await.assured(MODEL_TASK_JOINS);
    snapshots.finish().await;
    next_snapshots.finish().await;
    assert_eq!(next.restorable_save(), Some((1, FRESH)));
    let stored = next
        .store()
        .latest_snapshot(&next.placement)
        .assured("a stored checkpoint reads back whole")
        .assured("the new lifetime's task wrote its first save as it stopped");
    assert_eq!(stored.lsm, 1);
    assert!(
        stored.payload == stored_bytes(FRESH),
        "the disk holds an ended lifetime's save as the new one's"
    );
    assert_eq!(
        former.stored_save(),
        None,
        "a write of the ended lifetime stored a save behind the purge"
    );
}

#[test]
fn shuttle_a_reset_never_shows_an_ended_lifetimes_save() {
    check_a_branch(check_random_and_pct, a_reset_beside_the_lifetime_it_ends);
}

/// Scratch guest state-table readers observe the branch's newest save via
/// `ReplicatedWasmProcessorState::observe` while live callbacks advance state and save concurrently
/// beside the snapshot task. Every observed save carries one complete, untorn payload matching its
/// revision, a reader's observed revisions never move backwards, and no reader interferes with the
/// live branch's newest save or durability.
async fn scratch_state_read_beside_live_callbacks_and_saves(branch: OwnedBranch) {
    let snapshots = branch.start_snapshot_task();
    branch.save(1);
    branch.state.offer_newest();

    let reader_a = spawn({
        let branch = branch.clone();
        async move {
            let replicas = REPLICAS.map(named::<ClusterNodeName>);
            let replica_refs: Vec<&ClusterNodeName> = replicas.iter().collect();
            let mut last_seen = 0_u64;
            for _ in 0..=SAVES {
                let observed = branch
                    .state
                    .observe(&replica_refs)
                    .assured("live branch always exposes an observable guest state");
                if let Some(save) = observed.newest
                    && let Some(restorable) = save.saved_guest_bytes()
                {
                    let revision = restorable.revision;
                    assert_eq!(
                        observed
                            .checkpoint
                            .state
                            .published_revision
                            .map(NonZeroU64::get),
                        Some(revision),
                        "observed checkpoint revision must match its held guest save"
                    );
                    assert!(
                        revision >= last_seen,
                        "scratch reader saw older revision {revision} after {last_seen}"
                    );
                    last_seen = revision;
                    let expected_byte =
                        u8::try_from(revision).assured("revision fits u8 in bounded check");
                    let bytes = restorable
                        .bytes
                        .assured("bounded test saves always hold guest bytes");
                    assert_eq!(
                        bytes.len(),
                        SAVE_BYTES,
                        "scratch reader observed truncated save at revision {revision}"
                    );
                    assert!(
                        bytes.iter().all(|&b| b == expected_byte),
                        "scratch reader observed torn bytes at revision {revision}"
                    );
                }
                yield_now().await;
            }
            assert!(
                last_seen >= 1,
                "scratch reader must observe at least the initial save"
            );
        }
    });

    let reader_b = spawn({
        let branch = branch.clone();
        async move {
            let replicas = REPLICAS.map(named::<ClusterNodeName>);
            let replica_refs: Vec<&ClusterNodeName> = replicas.iter().collect();
            for _ in 0..SAVES {
                let observed = branch.state.observe(&replica_refs);
                yield_now().await;
                if let Some(observed) = observed
                    && let Some(save) = observed.newest
                    && let Some(restorable) = save.saved_guest_bytes()
                {
                    let expected_byte = u8::try_from(restorable.revision)
                        .assured("revision fits u8 in bounded check");
                    let bytes = restorable
                        .bytes
                        .assured("bounded test saves always hold guest bytes");
                    assert_eq!(bytes.len(), SAVE_BYTES);
                    assert_eq!(bytes[0], expected_byte);
                    assert_eq!(bytes[SAVE_BYTES - 1], expected_byte);
                }
            }
        }
    });

    for saved in 2..=SAVES {
        branch.save(saved);
        branch.state.offer_newest();
        yield_now().await;
    }

    reader_a.await.assured(MODEL_TASK_JOINS);
    reader_b.await.assured(MODEL_TASK_JOINS);
    snapshots.finish().await;

    assert_eq!(
        branch.restorable_save(),
        Some((u64::from(SAVES), SAVES)),
        "concurrent scratch readers must never alter the live branch's newest save"
    );
}

#[test]
fn shuttle_scratch_state_read_sees_whole_newest_save_beside_live_callbacks_and_saves() {
    check_a_branch(
        check_random_and_pct,
        scratch_state_read_beside_live_callbacks_and_saves,
    );
}
