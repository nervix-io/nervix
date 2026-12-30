//! Tests of the reads and the writes that stand in for a handoff of one unit's state.
//!
//! Layer: test harness.
//! - **Owns.** Coverage of what a copy and a read of one share take, of how many reads go on at the
//!   same time, of how often a copy and a unit taken over wait for stable storage, of what they leave
//!   in the store, of units that have nothing to copy, and of the rows a reorderer or correlator branch
//!   saved.
//! - **Depends on.** The running reader of the suspended ingestor tests, the reorderer branch of the
//!   held-rows handoff tests, and their state stores.
//! - **Must not know.** The leader that asks for a copy, or the interconnect.

use nervix_execution::Cancellation;
use nervix_models::Unit;

use super::{
    super::{
        held_rows_handoff_tests::KeepingNode, suspended_ingestor_tests::SuspendedReaderDomain,
        tests::unchanged_schema_fingerprint,
    },
    *,
};

/// What each checkpoint holds besides the branch lifecycle: more than three chunks.
const SAVED_BYTES: usize = 200_000;

/// The state of a unit divided into `count` shares.
fn shares(count: u32) -> NonZeroU32 {
    NonZeroU32::new(count).assured("the test counts at least one share")
}

/// The instance `index` of the ingestor `name`.
fn instance_of(name: &str, index: u64) -> NodeUnitRef {
    NodeUnitRef::new(
        NodeRef::new(ModelKind::Ingestor, named::<ModelName>(name)),
        Unit::try_instance(index).assured("a small instance index is an execution unit"),
    )
}

/// How many synchronizations the store of `runtime` has run.
fn synchronizations(runtime: &Runtime) -> u64 {
    runtime
        .inner
        .state_store
        .as_ref()
        .assured("the runtime has a state store")
        .synchronizations()
}

/// One instance of a running ingestor whose checkpoints this node saved.
struct SavedUnit {
    fixture: SuspendedReaderDomain,
    unit: NodeUnitRef,
    checkpoints: Vec<RuntimeStatePlacement>,
    /// The size of the branch lifecycle, the one checkpoint its header holds whole.
    lifecycle_bytes: u64,
}

impl SavedUnit {
    async fn start() -> Self {
        let fixture = SuspendedReaderDomain::start().await;
        let unit = NodeUnitRef::new(
            fixture.source.clone(),
            Unit::try_instance(1).assured("instance 1 is an execution unit"),
        );
        let scheduled = fixture
            .runtime
            .ownership_handoff_scheduled_node(&fixture.domain, &unit.node)
            .assured("the running domain schedules its reader");
        let lifecycle = branch_lifecycle_snapshot(5, &[None]);
        let checkpoints = fixture
            .runtime
            .expected_ownership_handoff_placements(
                &fixture.domain,
                &scheduled,
                unit.unit,
                Some(&lifecycle),
            )
            .assured("the reader's checkpoints are placed")
            .into_iter()
            .collect::<Vec<_>>();
        let store = fixture
            .runtime
            .inner
            .state_store
            .as_ref()
            .assured("the runtime has a state store");
        for placement in &checkpoints {
            // Only the lifecycle is decoded, so any bytes stand in for the other checkpoints.
            let payload = if placement.state.kind() == RuntimeStateKind::BranchLru {
                lifecycle.payload.clone()
            } else {
                vec![7; SAVED_BYTES]
            };
            store
                .persist_latest_snapshot(placement, 5, &payload)
                .assured("the test store takes the checkpoint");
        }
        assert!(
            checkpoints.len() > 1,
            "the reader keeps its positions beside its branch lifecycle"
        );
        let lifecycle_bytes =
            u64::try_from(lifecycle.payload.len()).assured("a small payload fits u64");
        let saved = Self {
            fixture,
            unit,
            checkpoints,
            lifecycle_bytes,
        };
        // Saving may have released and replaced chunks of its own.
        saved.fixture.runtime.take_restore_staging_work();
        saved.sweep();
        saved
    }

    /// Removes every chunk nothing selects or holds, and returns how many bytes that freed.
    fn sweep(&self) -> u64 {
        self.fixture
            .runtime
            .reclaim_restore_checkpoint_staging(|_, _| true, &Cancellation::cooperative())
            .assured("the test store sweeps its chunks")
            .reclaimed_bytes
    }

    async fn rehearse(&self, share: RehearsedShare) {
        self.fixture
            .runtime
            .rehearse_state_copy(&self.fixture.domain, &self.unit, share)
            .await;
    }

    /// What this node's store selects for each checkpoint, in their order.
    async fn selected(&self) -> Vec<PersistedRuntimeStateEntry> {
        let mut selected = Vec::new();
        for placement in &self.checkpoints {
            let copy = self
                .fixture
                .runtime
                .read_selected_copy(placement)
                .await
                .assured("the test store reads what it saved")
                .assured("the checkpoint is saved");
            selected.push(copy.entry);
        }
        selected
    }
}

/// A handoff reads the checkpoints of a unit one after another for a new unit, whatever its share.
/// The node that then takes a new unit over reads its shares of all running units side by side. Both
/// take one read for each checkpoint of one unit.
#[cfg(feature = "testing")]
#[nervix_primitives::test(start_paused = true)]
async fn only_the_checkpoints_of_one_unit_are_read_one_after_another() {
    use nervix_primitives::time::Instant;

    let saved = SavedUnit::start().await;
    let runtime = &saved.fixture.runtime;
    let domain = &saved.fixture.domain;
    runtime
        .fault_injection()
        .delay_ownership_handoff_checkpoint_reads(domain.as_str(), Duration::from_secs(10));
    let reads_since = |began: Instant| {
        usize::try_from(began.elapsed().as_secs() / 10).assured("a few reads fit usize")
    };

    for share in [RehearsedShare::Whole, RehearsedShare::Empty] {
        let began = Instant::now();
        saved.rehearse(share).await;
        assert_eq!(reads_since(began), saved.checkpoints.len(), "{share:?}");
    }

    let both = [saved.unit.clone(), instance_of("source", 0)];
    let began = Instant::now();
    runtime
        .rehearse_state_reads(domain, &both, shares(4), both.len())
        .await;
    assert_eq!(
        reads_since(began),
        saved.checkpoints.len(),
        "the shares of both units are read side by side"
    );
}

/// The node that takes a unit over gets one share of a checkpoint and not the whole of it. This test
/// leaves enough memory free for a share of each checkpoint and too little for a chunk of one. The
/// paused clock reaches the limit as soon as nothing can go on.
#[nervix_primitives::test(start_paused = true)]
async fn a_read_takes_one_share_of_a_checkpoint_and_writes_nothing() {
    let saved = SavedUnit::start().await;
    let runtime = &saved.fixture.runtime;
    let before = synchronizations(runtime);
    let read = async {
        let executor = &runtime.inner.executor;
        let kind = nervix_execution::DataKind::Quiesce;
        let free = executor.data_memory().available_bytes(kind);
        let _most = executor
            .try_reserve(kind, free - 1_000)
            .assured("the test can hold all but one share of the remaining room");
        runtime
            .rehearse_state_reads(
                &saved.fixture.domain,
                std::slice::from_ref(&saved.unit),
                shares(1_000),
                1,
            )
            .await;
    };

    nervix_primitives::time::timeout(Duration::from_secs(60), read)
        .await
        .assured("the read waits for more memory than a share takes");

    assert_eq!(synchronizations(runtime), before);
    assert!(runtime.take_restore_staging_work().released.is_empty());
}

/// Another node fetches shares from this one through only so many streams, and a fetch keeps its
/// stream until it ended. So a read takes up room for one from its beginning to its end. This test
/// has room for three reads and keeps the memory that two of them wait for. The paused clock reaches
/// the limit as soon as nothing can go on.
#[nervix_primitives::test(start_paused = true)]
async fn a_read_keeps_its_room_until_it_ended() {
    let saved = SavedUnit::start().await;
    let runtime = &saved.fixture.runtime;
    let executor = &runtime.inner.executor;
    let room = Semaphore::new(3);
    let twice = [saved.unit.clone(), saved.unit.clone()];
    let reads = runtime.read_saved_shares(&saved.fixture.domain, &twice, shares(1), &room);
    let mut reads = std::pin::pin!(reads);

    let kind = nervix_execution::DataKind::Quiesce;
    let all = executor
        .try_reserve(kind, executor.data_memory().available_bytes(kind))
        .assured("the test can hold the room beside the resident state");
    nervix_primitives::time::timeout(Duration::from_secs(60), &mut reads)
        .await
        .expect_err("no read gets on without memory");
    assert_eq!(room.available_permits(), 1);

    drop(all);
    reads.await;
    assert_eq!(room.available_permits(), 3);
}

/// The copy of a checkpoint stored in chunks is those chunks again, and the store keeps them. The
/// copy of the one its header holds whole and the empty shares have chunks nothing selects, and the
/// store removes them. So the store ends with what the unit saved and nothing else.
#[nervix_primitives::test]
async fn a_copy_leaves_the_store_as_it_was() {
    let saved = SavedUnit::start().await;
    let before = saved.selected().await;

    futures_util::future::join(
        saved.rehearse(RehearsedShare::Whole),
        saved.rehearse(RehearsedShare::Empty),
    )
    .await;

    let released = saved.fixture.runtime.take_restore_staging_work().released;
    assert_eq!(
        released.len(),
        saved.checkpoints.len() * 2,
        "each checkpoint was copied beside an empty share, and both were let go"
    );
    let removed = saved
        .fixture
        .runtime
        .reclaim_released_copies(&released, &Cancellation::cooperative())
        .assured("the test store removes what nothing selects");
    let chunked_bytes = u64::try_from(SAVED_BYTES).assured("a test payload fits u64");
    assert!(
        removed >= saved.lifecycle_bytes && removed < chunked_bytes,
        "the copy of the {} bytes of the branch lifecycle and the empty shares are removed and no \
         other, but {removed} bytes were",
        saved.lifecycle_bytes
    );
    assert_eq!(saved.sweep(), 0, "the copy left chunks behind");
    assert_eq!(saved.selected().await, before);
}

/// A handoff waits for stable storage once for every checkpoint of a unit, whether or not the unit
/// ever saved it and whether or not the share is empty. On a slow disk these waits are what a
/// handoff takes, so a rehearsal that left out what is empty would find a handoff short that is not.
#[nervix_primitives::test]
async fn a_copy_waits_for_stable_storage_once_for_each_checkpoint() {
    let saved = SavedUnit::start().await;
    let runtime = &saved.fixture.runtime;
    let checkpoints = u64::try_from(saved.checkpoints.len()).assured("a few checkpoints fit u64");

    // Another instance of the ingestor runs beside the saved one and saved nothing.
    for unit in [&saved.unit, &instance_of("source", 0)] {
        for share in [RehearsedShare::Whole, RehearsedShare::Empty] {
            let before = synchronizations(runtime);
            runtime
                .rehearse_state_copy(&saved.fixture.domain, unit, share)
                .await;
            assert_eq!(
                synchronizations(runtime) - before,
                checkpoints,
                "{unit:?} {share:?}"
            );
        }
    }
}

/// The node that takes a unit over writes the checkpoints it merged one after another and then its
/// record, and waits for stable storage with each of them. It need not run the unit yet.
#[nervix_primitives::test]
async fn a_unit_taken_over_waits_for_stable_storage_with_every_write() {
    let saved = SavedUnit::start().await;
    let runtime = &saved.fixture.runtime;
    let domain = &saved.fixture.domain;
    let checkpoints = u64::try_from(saved.checkpoints.len()).assured("a few checkpoints fit u64");
    let selected = saved.selected().await;
    let units = [saved.unit.clone(), instance_of("source", 14)];

    for unit in &units {
        let before = synchronizations(runtime);
        runtime.rehearse_merged_state(domain, unit).await;
        assert_eq!(synchronizations(runtime) - before, checkpoints);

        let before = synchronizations(runtime);
        runtime.rehearse_unit_record(domain, unit).await;
        assert_eq!(synchronizations(runtime) - before, 1);
    }

    let released = runtime.take_restore_staging_work().released;
    assert_eq!(released.len(), units.len(), "no write is kept");
    runtime
        .reclaim_released_copies(&released, &Cancellation::cooperative())
        .assured("the test store removes what nothing selects");
    assert_eq!(saved.sweep(), 0, "the writes left chunks behind");
    assert_eq!(saved.selected().await, selected);
}

/// A graph node this node does not know and a node without a store have nothing to copy or to
/// merge, and neither holds a rehearsal up.
#[nervix_primitives::test]
async fn a_unit_this_node_does_not_keep_has_nothing_to_copy() {
    let fixture = SuspendedReaderDomain::start().await;
    fixture.runtime.take_restore_staging_work();

    let storeless = Runtime::default();
    for (runtime, unit) in [
        (&fixture.runtime, instance_of("unknown", 1)),
        (&storeless, instance_of("source", 1)),
    ] {
        let units = std::slice::from_ref(&unit);
        runtime
            .rehearse_state_copy(&fixture.domain, &unit, RehearsedShare::Whole)
            .await;
        runtime
            .rehearse_state_reads(&fixture.domain, units, shares(1), 1)
            .await;
        runtime.rehearse_merged_state(&fixture.domain, &unit).await;
    }
    storeless
        .rehearse_unit_record(&fixture.domain, &instance_of("source", 1))
        .await;

    assert!(
        fixture
            .runtime
            .take_restore_staging_work()
            .released
            .is_empty(),
        "nothing was written"
    );
}

/// Has the store of `node` hold `SAVED_BYTES` for its branch. Nothing here decodes them.
fn save_rows(node: &KeepingNode) {
    let store = node.runtime.inner.state_store.as_ref();
    store
        .assured("the node was opened with a store")
        .persist_latest_snapshot(&node.placement, 5, &vec![7; SAVED_BYTES])
        .assured("the test store takes the checkpoint");
    // Saving may have released and replaced chunks of its own.
    node.runtime.take_restore_staging_work();
}

/// A node that runs one branch of a correlator, which has published nothing yet.
fn running_correlator() -> KeepingNode {
    let mut node = KeepingNode::new();
    node.placement.kind = ModelKind::Correlator;
    node.placement.state = RuntimeState::Correlator {
        schema: unchanged_schema_fingerprint(),
    };
    let state =
        ReplicatedCorrelatorState::new(node.placement.clone(), None, node.runtime.executor(), None)
            .assured("a branch that never saved a copy starts empty");
    node.runtime.publish_state_replication_route(
        &node.placement,
        ReplicatedState::Correlator(Arc::new(state)),
    );
    node
}

/// Copies what `node` saved of its branch, as a rehearsal copies it for the node that takes over.
async fn copy_branch(node: &KeepingNode) {
    let store = node.runtime.inner.state_store.as_ref();
    let placements = HashSet::from_iter([node.placement.clone()]);
    node.runtime
        .copy_checkpoints(
            store.assured("the node was opened with a store"),
            &placements,
            RehearsedShare::Whole,
        )
        .await
        .assured("the test store takes the copy");
}

/// A reorderer or correlator branch gives its rows back to their sources before it is handed over,
/// and hands over that it holds none, whether or not it ever saved any. A rehearsal that copied the saved rows
/// would find a handoff long that is short. This test leaves enough memory free for an empty copy
/// and too little for a chunk of the rows. The paused clock reaches the limit as soon as nothing can
/// go on.
#[nervix_primitives::test(start_paused = true)]
async fn a_copy_leaves_the_rows_a_running_branch_holds_alone() {
    let never_saved = KeepingNode::running();
    let saved = KeepingNode::running();
    save_rows(&saved);
    let never_saved_records = running_correlator();
    let saved_records = running_correlator();
    save_rows(&saved_records);

    for node in [never_saved, saved, never_saved_records, saved_records] {
        let before = synchronizations(&node.runtime);
        let copy = async {
            let executor = &node.runtime.inner.executor;
            let kind = nervix_execution::DataKind::Quiesce;
            let free = executor.data_memory().available_bytes(kind);
            let _most = executor
                .try_reserve(kind, free - 10_000)
                .assured("the test can hold nearly all the room beside the resident state");
            copy_branch(&node).await;
        };

        nervix_primitives::time::timeout(Duration::from_secs(60), copy)
            .await
            .assured("the copy waits for more memory than an empty one takes");

        assert_eq!(synchronizations(&node.runtime) - before, 1);
    }
}

/// A handoff carries what was saved of a reorderer branch that this node never built. So a copy of
/// it is the chunks the store has already, and removing what the copy let go removes nothing.
#[nervix_primitives::test]
async fn a_copy_takes_the_rows_of_a_reorderer_branch_this_node_does_not_run() {
    let node = KeepingNode::new();
    save_rows(&node);

    copy_branch(&node).await;

    let released = node.runtime.take_restore_staging_work().released;
    assert_eq!(released.len(), 1);
    let removed = node
        .runtime
        .reclaim_released_copies(&released, &Cancellation::cooperative())
        .assured("the test store removes what nothing selects");
    assert_eq!(removed, 0);
}
