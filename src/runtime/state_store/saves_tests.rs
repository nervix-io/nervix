//! Checkpoints encoded straight into the chunks they are stored in: which one their placement
//! selects in the end, and what a save that did not end leaves behind.
//!
//! Layer: test harness.
//! - **Owns.** A small checkpoint whose header is written last, the place at which one of its runs
//!   stops, and saves that are cut short, read by the node's next run, overtaken by a restore or
//!   repeated.
//! - **Depends on.** The production store, its maintenance, the staging area and a temporary
//!   database.
//! - **Must not know.** What any state of a graph looks like.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::pin::pin;

use futures_util::future::join;
use nervix_execution::ChargedBytes;
use nervix_models::{CheckpointLineage, SettingDefinition as _};
use nervix_primitives::sync::Notify;

use super::{
    super::maintenance::tests::{
        assert_kept_measurement_is_exact, placement, publish_restored, store,
    },
    *,
};
use crate::runtime::{RestoreStagingMaxBytes, snapshot_staging::SnapshotStagingLimits};

/// The run of a save without a file that measures the checkpoint.
const MEASURING: usize = 2;

/// The run that writes it into its chunks.
const WRITING: usize = 3;

/// The bytes of the header that counts a checkpoint's blocks.
const HEADER_BYTES: usize = std::mem::size_of::<u64>();

/// A checkpoint of blocks behind a header that counts them. The header is written last.
struct CountedBlocks {
    blocks: Vec<Vec<u8>>,
    stop: Option<Stop>,
    /// How often the checkpoint was written.
    runs: AtomicUsize,
}

/// The place before `block` in the `run`th write of a checkpoint. The write says that it got there
/// and goes on only once it is told to.
struct Stop {
    run: usize,
    block: usize,
    reached: Notify,
    left: Notify,
}

impl CountedBlocks {
    /// `count` blocks of `bytes` bytes. Every block differs from the others, and from every block
    /// of another `seed`.
    fn of(seed: u8, count: u8, bytes: usize) -> Self {
        let blocks = (0..count).map(|index| {
            let mut block = vec![seed; bytes];
            block[0] = index;
            block
        });
        Self {
            blocks: blocks.collect(),
            stop: None,
            runs: AtomicUsize::new(0),
        }
    }

    /// The same checkpoint, whose `run`th write stops before its last block.
    fn stopping_in(mut self, run: usize) -> Self {
        let last = self
            .blocks
            .len()
            .checked_sub(1)
            .assured("the fixture's checkpoints have a block");
        self.stop = Some(Stop {
            run,
            block: last,
            reached: Notify::new(),
            left: Notify::new(),
        });
        self
    }

    fn stop(&self) -> &Stop {
        self.stop
            .as_ref()
            .assured("the test declared where a write stops")
    }

    fn runs(&self) -> usize {
        self.runs.load(Ordering::Relaxed)
    }

    fn header(&self) -> [u8; HEADER_BYTES] {
        let count: u64 = self.blocks.len().arch_into();
        count.to_be_bytes()
    }

    /// The whole checkpoint.
    fn bytes(&self) -> Vec<u8> {
        let mut bytes = self.header().to_vec();
        for block in &self.blocks {
            bytes.extend_from_slice(block);
        }
        bytes
    }

    /// How many chunks the store keeps it in: none for one it stores whole.
    fn chunks(&self) -> usize {
        let length = self.bytes().len();
        if length <= RESTORE_STATE_CHUNK_BYTES {
            0
        } else {
            length.div_ceil(RESTORE_STATE_CHUNK_BYTES)
        }
    }

    /// The checkpoint as its placement holds it at `lsm`.
    fn at(&self, lsm: u64) -> PersistedRuntimeStateEntry {
        PersistedRuntimeStateEntry {
            lineage: CheckpointLineage::new(0),
            lsm,
            payload: self.bytes(),
        }
    }
}

async fn charged(executor: &Executor, bytes: &[u8]) -> ChargedBytes {
    executor
        .charge_owned(
            executor.working_data_kind(nervix_execution::DataKind::Quiesce),
            bytes.to_vec(),
        )
        .await
        .assured("a block fits the bulk class")
}

impl LaidOutCheckpoint for CountedBlocks {
    type Error = SnapshotStagingError;

    fn bound(&self) -> u64 {
        self.bytes().len().arch_into()
    }

    fn late_bytes(&self) -> u64 {
        HEADER_BYTES.arch_into()
    }

    fn working_bytes(&self, _executor: &Executor) -> Option<u64> {
        Some(
            self.blocks
                .iter()
                .map(|block| block.len().arch_into())
                .max()
                .unwrap_or(0)
                .max(HEADER_BYTES.arch_into()),
        )
    }

    async fn write_into<D: StagedDestination>(
        &self,
        output: &mut StagedSnapshotWriter<D>,
        executor: &Executor,
    ) -> Result<(), Report<SnapshotStagingError>> {
        let earlier = self.runs.fetch_add(1, Ordering::Relaxed);
        let header = output.leave_slot(HEADER_BYTES.arch_into())?;
        for (index, block) in self.blocks.iter().enumerate() {
            nervix_primitives::task::consume_budget().await;
            if let Some(stop) = &self.stop
                && stop.run == earlier + 1
                && stop.block == index
            {
                stop.reached.notify_one();
                stop.left.notified().await;
            }
            output.write_chunk(charged(executor, block).await).await?;
        }
        output
            .fill_slot(header, charged(executor, &self.header()).await)
            .await
    }
}

/// A node's store on a database of its own.
struct StoringNode {
    store: Arc<RuntimeStateStore>,
    placement: RuntimeStatePlacement,
    directory: tempfile::TempDir,
}

impl StoringNode {
    fn new() -> Self {
        let directory = tempfile::tempdir().assured("the test directory opens");
        Self {
            store: Self::opened(&directory),
            placement: placement("orders"),
            directory,
        }
    }

    fn opened(directory: &tempfile::TempDir) -> Arc<RuntimeStateStore> {
        let staged = RestoreStagingMaxBytes::default_value(&()).as_u64();
        Arc::new(store(directory.path(), staged))
    }

    /// The node's next run, on the same database.
    fn restarted(self) -> Self {
        let Self {
            store,
            placement,
            directory,
        } = self;
        drop(store);
        Self {
            store: Self::opened(&directory),
            placement,
            directory,
        }
    }

    /// Saves `checkpoint` at `lsm` without a file.
    async fn save(
        &self,
        checkpoint: &CountedBlocks,
        lsm: u64,
        when: CopySelection,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        RuntimeStateStore::save_in_chunks(
            &self.store,
            &self.placement,
            CheckpointRevision::new(CheckpointLineage::new(0), lsm),
            checkpoint,
            when,
            &self.store.executor,
        )
        .await
    }

    /// What the placement selects.
    fn stored(&self) -> Option<PersistedRuntimeStateEntry> {
        self.store
            .latest_snapshot(&self.placement)
            .assured("the selected checkpoint reads whole")
    }

    /// How many chunks the store holds, selected or not.
    fn chunks(&self) -> usize {
        self.store
            .checkpoint_chunks
            .len()
            .assured("the chunk count reads")
    }

    /// Reclaims the chunk sets the store announced, as the node's maintenance does.
    fn reclaim_released(&self) {
        let released = self.store.staging_signals().take().released;
        self.store
            .reclaim_released_copies(&released, || Ok(()))
            .assured("the released chunk sets are reclaimed");
        assert_kept_measurement_is_exact(&self.store);
    }
}

/// A node that stops for good while it saves leaves a part of the save behind. The placement keeps
/// what it selected, and the same checkpoint saved again is stored whole, whether the part was
/// reclaimed before or is found only then.
#[nervix_primitives::test]
async fn a_save_cut_short_changes_nothing_and_is_made_again_whole() {
    for reclaimed_before in [true, false] {
        let node = StoringNode::new();
        let previous = CountedBlocks::of(1, 2, RESTORE_STATE_CHUNK_BYTES);
        node.save(&previous, 1, CopySelection::Newer)
            .await
            .assured("the first save is stored");
        assert_eq!(node.chunks(), previous.chunks());

        let cut = CountedBlocks::of(2, 4, RESTORE_STATE_CHUNK_BYTES).stopping_in(WRITING);
        {
            let mut save = pin!(node.save(&cut, 2, CopySelection::Newer));
            nervix_primitives::select! {
                ended = &mut save => panic!("the save stops before its last block: {ended:?}"),
                () = cut.stop().reached.notified() => {}
            }
        }
        assert_eq!(node.stored(), Some(previous.at(1)));
        assert_eq!(
            node.chunks(),
            previous.chunks() + 3,
            "the three blocks before the cut are in the store"
        );
        if reclaimed_before {
            node.reclaim_released();
            assert_eq!(node.chunks(), previous.chunks());
        }

        let again = CountedBlocks::of(2, 4, RESTORE_STATE_CHUNK_BYTES);
        node.save(&again, 2, CopySelection::Newer)
            .await
            .assured("the second attempt is stored");
        node.reclaim_released();
        assert_eq!(node.stored(), Some(again.at(2)));
        assert_eq!(
            node.chunks(),
            again.chunks(),
            "only the chunks of the stored save stay"
        );
    }
}

/// A save that returned is on stable storage: the node's next run reads it whole, and its first
/// sweep, which knows of no save that is still being written, takes none of it.
#[nervix_primitives::test]
async fn the_nodes_next_run_reads_a_save_made_without_a_file() {
    let node = StoringNode::new();
    let saved = CountedBlocks::of(3, 4, RESTORE_STATE_CHUNK_BYTES);
    node.save(&saved, 7, CopySelection::Newer)
        .await
        .assured("the save is stored");

    let node = node.restarted();
    assert_eq!(node.stored(), Some(saved.at(7)));
    node.store
        .reclaim_restore_staging(|_, _| false, || Ok(()))
        .assured("the first sweep runs");
    assert_eq!(node.stored(), Some(saved.at(7)));
    assert_eq!(node.chunks(), saved.chunks());
}

/// A restore can publish a domain's state while one of its placements is saved. The save belongs
/// to the state the restore replaced, so it changes nothing, whatever its revision and size, and
/// whether it was still being measured or already written. What it wrote is reclaimed, and the next
/// save of the placement goes on from the restored state.
#[nervix_primitives::test]
async fn a_save_overtaken_by_a_restore_changes_nothing() {
    let restored = CountedBlocks::of(4, 1, RESTORE_STATE_CHUNK_BYTES);
    for block in [100, RESTORE_STATE_CHUNK_BYTES] {
        for when in [CopySelection::Newer, CopySelection::NotOlder] {
            for run in [MEASURING, WRITING] {
                let node = StoringNode::new();
                let overtaken = CountedBlocks::of(5, 3, block).stopping_in(run);
                let restore = async {
                    overtaken.stop().reached.notified().await;
                    publish_restored(&node.store, &node.placement, &restored.bytes());
                    overtaken.stop().left.notify_one();
                };

                let (saved, ()) = join(node.save(&overtaken, 9, when), restore).await;

                saved.assured("a save that has nothing left to do is no failure");
                let kept = node.stored().assured("the restored state is selected");
                assert_eq!(kept.payload, restored.bytes());
                node.reclaim_released();
                assert_eq!(
                    node.chunks(),
                    restored.chunks(),
                    "only the restored checkpoint stays"
                );
                let next = CountedBlocks::of(6, 3, block);
                node.save(&next, 10, when)
                    .await
                    .assured("the next save is stored");
                assert_eq!(node.stored(), Some(next.at(10)));
            }
        }
    }
}

/// Two copies of one revision can be different bytes: a relay's names the assignment its rows were
/// captured under. A periodic save keeps the one the placement has, and a planned move's replaces
/// it. Neither writes the very same bytes again, and neither replaces a newer revision.
#[nervix_primitives::test]
async fn a_save_of_the_stored_revision_is_written_only_for_a_move_and_only_with_other_bytes() {
    let node = StoringNode::new();
    let stored = CountedBlocks::of(7, 2, RESTORE_STATE_CHUNK_BYTES);
    node.save(&stored, 4, CopySelection::Newer)
        .await
        .assured("the first save is stored");
    assert_eq!(stored.runs(), WRITING);

    for when in [CopySelection::Newer, CopySelection::NotOlder] {
        let same = CountedBlocks::of(7, 2, RESTORE_STATE_CHUNK_BYTES);
        node.save(&same, 4, when)
            .await
            .assured("the placement holds this save");
        assert_eq!(same.runs(), MEASURING, "nothing is written again");
        assert_eq!(node.stored(), Some(stored.at(4)));
    }

    let moved = CountedBlocks::of(8, 2, RESTORE_STATE_CHUNK_BYTES);
    node.save(&moved, 4, CopySelection::Newer)
        .await
        .assured("the placement holds this revision");
    assert_eq!(node.stored(), Some(stored.at(4)));
    node.save(&moved, 4, CopySelection::NotOlder)
        .await
        .assured("a move's save is stored");
    assert_eq!(node.stored(), Some(moved.at(4)));

    let older = CountedBlocks::of(9, 2, RESTORE_STATE_CHUNK_BYTES);
    node.save(&older, 3, CopySelection::NotOlder)
        .await
        .assured("the placement holds a newer revision");
    assert_eq!(node.stored(), Some(moved.at(4)));
    node.reclaim_released();
    assert_eq!(node.chunks(), moved.chunks());
}

/// While the staging area has room, a save is encoded once, into a file. Without room it is encoded
/// again for each thing its chunks need to know, stored as the same bytes, and holds one chunk and
/// its late parts in memory, however large it is.
#[nervix_primitives::test]
async fn a_save_is_the_same_checkpoint_with_and_without_a_file() {
    let node = StoringNode::new();
    let executor = &node.store.executor;
    let files = tempfile::tempdir().assured("the staging directory opens");
    let limits = SnapshotStagingLimits {
        staging_bytes: 1024 * 1024,
    };
    let staging = SnapshotStaging::new(files.path().to_path_buf(), executor.clone(), limits);
    let save = |checkpoint, lsm| {
        RuntimeStateStore::save_laid_out(
            &node.store,
            &staging,
            &node.placement,
            CheckpointRevision::new(CheckpointLineage::new(0), lsm),
            checkpoint,
            executor,
        )
    };

    let filed = CountedBlocks::of(10, 3, RESTORE_STATE_CHUNK_BYTES);
    save(&filed, 1).await.assured("the area has room");
    assert_eq!(filed.runs(), 1);
    assert_eq!(node.stored(), Some(filed.at(1)));

    let _other = staging
        .stage(1)
        .await
        .assured("another file takes the whole area");
    let direct = CountedBlocks::of(10, 3, RESTORE_STATE_CHUNK_BYTES).stopping_in(WRITING);
    let held = async {
        direct.stop().reached.notified().await;
        let held = executor.reserved(DataKind::Quiesce);
        direct.stop().left.notify_one();
        held
    };
    let (saved, held) = join(save(&direct, 2), held).await;
    saved.assured("a save needs no room");
    assert_eq!(direct.runs(), WRITING);
    assert_eq!(node.stored(), Some(direct.at(2)));
    let encoding_and_write: u64 = (2 * RESTORE_STATE_CHUNK_BYTES + HEADER_BYTES).arch_into();
    assert_eq!(held, encoding_and_write);
    assert_eq!(executor.reserved(DataKind::Quiesce), 0);
}
