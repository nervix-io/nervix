//! Tests of the copy that stands in for a handoff of one unit's state.
//!
//! Layer: test harness.
//! - **Owns.** Coverage of how the readers of a rehearsed copy share its time, of what the copy
//!   leaves in the store, and of units that have nothing to copy.
//! - **Depends on.** The running reader of the suspended ingestor tests, and its state store.
//! - **Must not know.** The leader that asks for a copy, or the interconnect.

use nervix_execution::Cancellation;
use nervix_models::Unit;

use super::{super::suspended_ingestor_tests::SuspendedReaderDomain, *};

/// What each checkpoint holds besides the branch lifecycle: more than three chunks.
const SAVED_BYTES: usize = 200_000;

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

    async fn rehearse(&self, readers: u32) {
        let readers = NonZeroU32::new(readers).assured("the test counts at least one reader");
        self.fixture
            .runtime
            .rehearse_state_copy(&self.fixture.domain, &self.unit, readers)
            .await;
    }

    /// What this node's store selects for each checkpoint, in their order.
    async fn selected(&self) -> Vec<PersistedRuntimeStateEntry> {
        let mut selected = Vec::new();
        for placement in &self.checkpoints {
            let copy = self
                .fixture
                .runtime
                .read_stored_copy(placement)
                .await
                .assured("the test store reads what it saved")
                .assured("the checkpoint is saved");
            selected.push(copy.entry);
        }
        selected
    }
}

/// A handoff reads the checkpoints of a unit one after another for each new unit, and all new units
/// read at the same time. The rehearsal therefore takes one read for each checkpoint, however many
/// readers it stands in for.
#[cfg(feature = "testing")]
#[nervix_primitives::test(start_paused = true)]
async fn a_copy_takes_one_read_after_another_whatever_the_number_of_readers() {
    use nervix_primitives::time::Instant;

    let saved = SavedUnit::start().await;
    saved
        .fixture
        .runtime
        .fault_injection()
        .delay_ownership_handoff_checkpoint_reads(
            saved.fixture.domain.as_str(),
            Duration::from_secs(10),
        );

    for readers in [1, 4] {
        let began = Instant::now();
        saved.rehearse(readers).await;
        let reads = began.elapsed().as_secs() / 10;
        assert_eq!(
            usize::try_from(reads).assured("a few reads fit usize"),
            saved.checkpoints.len(),
            "{readers} readers read side by side"
        );
    }
}

/// One of the readers writes what it reads, as the node that takes the unit over does. The copy of a
/// checkpoint stored in chunks is those chunks again, and the store keeps them. The copy of the one
/// its header holds whole has chunks nothing selects, and the store removes them. So the store ends
/// with what the unit saved and nothing else.
#[nervix_primitives::test]
async fn a_copy_leaves_the_store_as_it_was() {
    let saved = SavedUnit::start().await;
    let before = saved.selected().await;

    saved.rehearse(3).await;

    let released = saved.fixture.runtime.take_restore_staging_work().released;
    assert_eq!(
        released.len(),
        saved.checkpoints.len(),
        "each checkpoint was copied and its copy let go"
    );
    let removed = saved
        .fixture
        .runtime
        .reclaim_released_copies(&released, &Cancellation::cooperative())
        .assured("the test store removes what nothing selects");
    let chunked_bytes = u64::try_from(SAVED_BYTES).assured("a test payload fits u64");
    assert!(
        removed >= saved.lifecycle_bytes && removed < chunked_bytes,
        "the copy of the {} bytes of the branch lifecycle is removed and no other, but {removed} \
         bytes were",
        saved.lifecycle_bytes
    );
    assert_eq!(saved.sweep(), 0, "the copy left chunks behind");
    assert_eq!(saved.selected().await, before);
}

/// A unit that saved nothing yet, one this node does not run and a node without a store have
/// nothing to copy, and none of them holds a rehearsal up.
#[nervix_primitives::test]
async fn a_unit_without_saved_state_has_nothing_to_copy() {
    let fixture = SuspendedReaderDomain::start().await;
    fixture.runtime.take_restore_staging_work();
    let unit = |name: &str| {
        NodeUnitRef::new(
            NodeRef::new(ModelKind::Ingestor, named::<ModelName>(name)),
            Unit::try_instance(1).assured("instance 1 is an execution unit"),
        )
    };
    let readers = NonZeroU32::MIN;

    fixture
        .runtime
        .rehearse_state_copy(&fixture.domain, &unit("source"), readers)
        .await;
    fixture
        .runtime
        .rehearse_state_copy(&fixture.domain, &unit("unknown"), readers)
        .await;
    Runtime::default()
        .rehearse_state_copy(&fixture.domain, &unit("source"), readers)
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
