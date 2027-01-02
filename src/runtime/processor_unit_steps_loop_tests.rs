//! A processor unit keeps answering while a heavy step it started waits for a busy branch, and keeps
//! its commands behind a branch it is building.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of the unit's supervisor loop with a checkpoint or a claimant's release held
//!   by a branch whose batch waits for a place on a full data class, with a claimant's release
//!   answered while another branch's input is full and a batch waits for room there, with a release,
//!   a handoff or a drop that comes while a new branch's build waits for memory, with a planned
//!   move that ends while the unit's branches hand over to it, and with a WASM reset's preparation
//!   held for longer than the unit's lifecycle snapshot interval.
//! - **Depends on.** The window fixture of the processor restore tests, the production supervisor
//!   loop, the runtime's executor fixtures and the reset preparation's scenario barrier.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use futures_util::FutureExt as _;
use nervix_interconnect::{PartitionClaimOutcome, PartitionReleaseTime};
use nervix_models::DiscardedWorkKind;

use super::*;
use crate::runtime::{
    entity_drop::DiscardedWorkCounts,
    partition_holdings::HolderReply,
    processor_partition_moves::{HolderKeyRequest, HolderStep},
    test_fixtures::TestUnitFreeze,
};

/// Whether a branch's batch waits for a data-path permit of `executor`, which a [`FilledCpuPlace`]
/// holds. The fill keeps one job of its own waiting for that permit.
fn a_batch_waits_for_the_data_class(executor: &Executor) -> bool {
    executor.snapshot().data_path.waiting > 1
}

/// Waits until a branch's batch waits for the data-path permit a [`FilledCpuPlace`] holds.
async fn until_a_batch_waits_for_the_data_class(executor: &Executor) {
    until_batches_wait_for_the_data_class(executor, 1).await;
}

/// The same for `batches` of them, each of a branch of its own.
async fn until_batches_wait_for_the_data_class(executor: &Executor, batches: usize) {
    timeout(WAIT, async {
        // The job that fills the place has one more of its kind waiting behind it.
        while executor.snapshot().data_path.waiting <= batches {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the branches' batches wait for a held data-path permit");
}

/// Asks the processor for a checkpoint, and leaves its answer to the test. The processor's commands
/// hold one at a time, so this ends once the processor took the command before this one.
async fn ask_for_checkpoint(
    processor: &RunningProcessor,
    purpose: UnitCheckpointPurpose,
) -> oneshot::Receiver<OwnershipHandoffResult<PersistedRuntimeStateEntry>> {
    let (response, checkpoint) = oneshot::channel();
    timeout(
        WAIT,
        processor
            .commands
            .send(ProcessorNodeCommand::Checkpoint { purpose, response }),
    )
    .await
    .expect("the processor takes the command before this one")
    .expect("the processor runs");
    checkpoint
}

/// Waits until the processor took every command it was sent.
async fn until_commands_are_taken(processor: &RunningProcessor) {
    let place = timeout(WAIT, processor.commands.reserve())
        .await
        .expect("the processor takes its commands")
        .expect("the processor runs");
    drop(place);
}

/// What the processor answers to `checkpoint`.
async fn answer_to(
    checkpoint: oneshot::Receiver<OwnershipHandoffResult<PersistedRuntimeStateEntry>>,
) -> OwnershipHandoffResult<PersistedRuntimeStateEntry> {
    timeout(WAIT, checkpoint)
        .await
        .expect("the processor answers its checkpoint")
        .expect("the processor keeps the checkpoint's response")
}

/// Waits until the processor's inspection names exactly `branches`, reading it again while it
/// names others. Every read itself is answered within [`WAIT`] or fails the test.
async fn until_inspected(processor: &RunningProcessor, branches: &[Option<BranchKey>]) {
    timeout(WAIT, async {
        loop {
            let inspected = processor
                .inspected_branches()
                .await
                .expect("the processor names its branches");
            if inspected == branches {
                return;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the processor's inspection comes to name the expected branches");
}

/// Begins `key`'s branch with one batch, and waits until the processor names it.
async fn begin_branch(
    fixture: &OpenWindowFixture,
    processor: &RunningProcessor,
    input: &ProcessorFeed,
    key: &Option<BranchKey>,
    expected: &[Option<BranchKey>],
) {
    input
        .publish(fixture.input_batch(key, 10, AckSet::empty()))
        .await;
    until_inspected(processor, expected).await;
}

/// A checkpoint visits a branch whose batch waits for a held data-path permit. The
/// checkpoint waits for that branch while its unit keeps answering reads, and is answered once the
/// branch took its batch.
#[nervix_primitives::test]
async fn a_checkpoint_waiting_for_a_busy_branch_leaves_its_unit_answering_reads() {
    let fixture = OpenWindowFixture::offloaded();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let executor = single_worker_executor();
    let (runtime, domain) = fixture.runtime(executor.clone(), &directory);
    let alpha = string_branch_key("tenant", "alpha");
    let input = fixture.feed(&runtime, &domain);
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    processor.restored_lifecycle().await;
    begin_branch(
        &fixture,
        &processor,
        &input,
        &alpha,
        std::slice::from_ref(&alpha),
    )
    .await;

    let filled = FilledCpuPlace::fill(&executor, nervix_execution::CpuSemaphore::DataPath).await;
    input
        .publish(fixture.input_batch(&alpha, 20, AckSet::empty()))
        .await;
    until_a_batch_waits_for_the_data_class(&executor).await;
    let checkpoint = ask_for_checkpoint(&processor, UnitCheckpointPurpose::BackupCut).await;
    // The processor takes this command only once it took the checkpoint, which then waits for alpha.
    let second_checkpoint = ask_for_checkpoint(&processor, UnitCheckpointPurpose::BackupCut).await;
    assert_eq!(
        processor
            .inspected_branches()
            .await
            .expect("a unit whose checkpoint waits for a branch still names its branches"),
        vec![alpha.clone()],
        "the unit answers its read while its checkpoint waits"
    );
    assert!(
        a_batch_waits_for_the_data_class(&executor),
        "alpha's batch still waits for the data class while its unit answers"
    );
    let lifecycle = timeout(
        WAIT,
        ScheduledNodeTask::backup_lifecycle_via(&processor.reads),
    )
    .await
    .expect("a lifecycle-only backup read does not queue behind either checkpoint")
    .expect("the branch already installed appears in the unit's lifecycle");
    assert_eq!(branch_lifetimes(&lifecycle), vec![(alpha.clone(), 1)]);

    filled.release().await;
    let checkpointed = answer_to(checkpoint)
        .await
        .expect("the processor checkpoints its branches once alpha took its batch");
    assert_eq!(
        branch_lifetimes(&checkpointed),
        vec![(alpha.clone(), 1)],
        "the checkpoint names the branch it waited for"
    );
    answer_to(second_checkpoint)
        .await
        .expect("the processor checkpoints its branches again");
    processor.stop().await;
}

/// The command a planned move sent a unit can still wait there when the move ends. The unit then
/// refuses it and has no branch hand over, because nobody takes what a branch would leave.
#[nervix_primitives::test]
async fn a_checkpoint_that_outlasts_its_move_has_no_branch_hand_over() {
    let fixture = OpenWindowFixture::offloaded();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let executor = single_worker_executor();
    let (runtime, domain) = fixture.runtime(executor.clone(), &directory);
    let alpha = string_branch_key("tenant", "alpha");
    let input = fixture.feed(&runtime, &domain);
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    processor.restored_lifecycle().await;
    begin_branch(
        &fixture,
        &processor,
        &input,
        &alpha,
        std::slice::from_ref(&alpha),
    )
    .await;

    // A backup's checkpoint waits for alpha, and the move's checkpoint waits behind it.
    let filled = FilledCpuPlace::fill(&executor, nervix_execution::CpuSemaphore::DataPath).await;
    input
        .publish(fixture.input_batch(&alpha, 20, AckSet::empty()))
        .await;
    until_a_batch_waits_for_the_data_class(&executor).await;
    let backup = ask_for_checkpoint(&processor, UnitCheckpointPurpose::BackupCut).await;
    let freeze = TestUnitFreeze::of(&runtime, fixture.unit(&domain));
    let handed_over = ask_for_checkpoint(&processor, freeze.checkpoint()).await;
    until_commands_are_taken(&processor).await;
    freeze.lift();

    filled.release().await;
    answer_to(backup)
        .await
        .expect("a backup has no part in the move");
    let refused = answer_to(handed_over)
        .await
        .expect_err("the move is over before the unit comes to it");
    assert!(
        matches!(
            refused.current_context(),
            OwnershipHandoffError::MoveEnded { .. }
        ),
        "found {refused:?}"
    );
    processor.stop().await;
}

/// A planned move can end while the unit's branches hand over to it one after another. The branch
/// the unit waits for finishes, no further one begins, and until then the unit stays frozen:
/// whatever it did as a running unit in between, the hand-over could undo.
#[nervix_primitives::test]
async fn a_hand_over_ends_with_the_branch_it_waits_for_once_its_move_is_over() {
    let fixture = OpenWindowFixture::offloaded();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let executor = single_worker_executor();
    let (runtime, domain) = fixture.runtime(executor.clone(), &directory);
    let alpha = string_branch_key("tenant", "alpha");
    let beta = string_branch_key("tenant", "beta");
    let both = [alpha.clone(), beta.clone()];
    let input = fixture.feed(&runtime, &domain);
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    processor.restored_lifecycle().await;
    begin_branch(
        &fixture,
        &processor,
        &input,
        &alpha,
        std::slice::from_ref(&alpha),
    )
    .await;
    begin_branch(&fixture, &processor, &input, &beta, &both).await;

    // Whichever branch the unit visits first is busy.
    let filled = FilledCpuPlace::fill(&executor, nervix_execution::CpuSemaphore::DataPath).await;
    for key in &both {
        input
            .publish(fixture.input_batch(key, 20, AckSet::empty()))
            .await;
    }
    until_batches_wait_for_the_data_class(&executor, both.len()).await;
    let unit = fixture.unit(&domain);
    let watch = OwnershipHandoffFreezeWatch::for_unit(&runtime, unit.clone());
    let freeze = TestUnitFreeze::of(&runtime, unit);
    let handed_over = ask_for_checkpoint(&processor, freeze.checkpoint()).await;
    // The processor takes this command only once it began the hand-over.
    let backup = ask_for_checkpoint(&processor, UnitCheckpointPurpose::BackupCut).await;
    until_commands_are_taken(&processor).await;
    freeze.lift();
    assert!(
        watch.observe().is_frozen(),
        "a branch still hands over to the move that ended"
    );

    filled.release().await;
    let refused = answer_to(handed_over)
        .await
        .expect_err("the second branch hands nothing over to a move that ended");
    assert!(
        matches!(
            refused.current_context(),
            OwnershipHandoffError::MoveEnded { .. }
        ),
        "found {refused:?}"
    );
    timeout(WAIT, watch.thawed())
        .await
        .expect("the unit goes on once the first branch is done");
    let backed_up = answer_to(backup)
        .await
        .expect("a backup has no part in the move");
    assert_eq!(branch_lifetimes(&backed_up).len(), both.len());
    processor.stop().await;
}

/// Unit 1 of a window processor whose parametrizer grows from four partitions to eight: four placed
/// `beta` and `gamma` in it, and eight place `beta` in unit 5, whose claim asks for it here.
struct GrowingUnit {
    fixture: OpenWindowFixture,
    transition: partition_claims::UnitPartitionTransition,
    executor: Executor,
    runtime: Runtime,
    domain: DomainName,
    _directory: tempfile::TempDir,
}

impl GrowingUnit {
    fn of(mut fixture: OpenWindowFixture) -> Self {
        let unit = Unit::partition(1);
        let partitions = |count: u16| {
            nervix_models::ResolvedParametrizerPartitions::Direct(
                std::num::NonZeroU16::new(count).expect("the test counts are positive"),
            )
        };
        let transition = partition_claims::UnitPartitionTransition {
            parametrizer: named::<ParametrizerName>("by_tenant"),
            epoch: nervix_models::PartitionEpochNumber::FIRST.next(),
            current: RelayPartitioning::of_partitions(partitions(8)),
            previous: RelayPartitioning::of_partitions(partitions(4)),
            holding: Default::default(),
            unit,
        };
        fixture.template.owner = NodeUnitRef::new(fixture.template.owner.node.clone(), unit);
        fixture.template.partition_transition = Some(transition.clone());
        let directory = tempfile::tempdir().expect("the state directory opens");
        let executor = single_worker_executor();
        let (runtime, domain) = fixture.runtime(executor.clone(), &directory);
        runtime.publish_unit_state_assignment(
            DomainNodeUnitRef::new(
                DomainNodeRef::node_in(
                    domain.clone(),
                    ModelKind::WindowProcessor,
                    fixture.processor.clone(),
                ),
                unit,
            ),
            ScheduledStateAssignment {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
                identity: ScheduledStateIdentity {
                    schema_fingerprint: nervix_models::SchemaFingerprint::from_digest([7; 32]),
                    inferencer_model: None,
                    wasm_state_generations: None,
                },
                checkpoint_owners: None,
            },
        );
        Self {
            fixture,
            transition,
            executor,
            runtime,
            domain,
            _directory: directory,
        }
    }

    /// The unit's input relay with `places` places per branch. It still divides its input as before
    /// the count changed, so a batch of `beta` reaches the unit that holds the key.
    fn feed_with_places(&self, places: usize) -> ProcessorFeed {
        ProcessorFeed::divided(
            &self.runtime,
            &self.domain,
            &self.fixture.input_relay,
            places,
            self.transition.previous,
        )
    }

    /// The unit's input relay. It still divides its input as before the count changed, so a batch of
    /// `beta` reaches the unit that holds the key.
    fn feed(&self) -> ProcessorFeed {
        self.feed_with_places(4)
    }

    fn start(&self, input: &ProcessorFeed) -> RunningProcessor {
        self.fixture
            .start_in_transition(&self.runtime, &self.domain, input)
    }

    /// Asks `processor` to release `key` at `time`, as the unit that claims the key does. Returns
    /// once the request is in the processor's commands, which hold one at a time.
    async fn ask_release(
        &self,
        processor: &RunningProcessor,
        key: &Option<BranchKey>,
        time: PartitionReleaseTime,
    ) -> AskedRelease {
        let (reply, released) = HolderReply::channel();
        timeout(
            WAIT,
            processor
                .commands
                .send(ProcessorNodeCommand::PartitionKey(HolderKeyRequest {
                    epoch: self.transition.epoch,
                    claimant: Unit::partition(0),
                    key: key.clone(),
                    step: HolderStep::Release { time, reply },
                })),
        )
        .await
        .expect("the processor takes the command before this one")
        .expect("the processor runs");
        AskedRelease(released)
    }
}

/// A claimant's request to release a key, which its holder has yet to answer.
struct AskedRelease(
    oneshot::Receiver<Result<PartitionClaimOutcome, nervix_interconnect::RemoteOperationFailure>>,
);

impl AskedRelease {
    /// Asserts that the holder keeps the request.
    fn assert_waits(&mut self) {
        let answer = self.0.try_recv();
        assert!(
            matches!(answer, Err(oneshot::error::TryRecvError::Empty)),
            "the release waits for the key's branch, found {answer:?}"
        );
    }

    async fn answer(self) -> PartitionClaimOutcome {
        timeout(WAIT, self.0)
            .await
            .expect("the holder answers the release")
            .expect("the processor keeps the claimant's response")
            .expect("the holder is ready for the claimant's epoch")
    }

    /// Waits until the holder refused the request.
    async fn refused(self) {
        let answer = timeout(WAIT, self.0)
            .await
            .expect("a busy branch does not hold back the answer")
            .expect("the processor keeps the claimant's response");
        assert!(
            answer.is_err(),
            "a branch at work is not released at rest, found {answer:?}"
        );
    }
}

/// A claimant asks a unit to release a key whose branch's batch waits for a held data-path
/// permit. The release waits for that branch, while the unit keeps answering reads, which no
/// longer name the key the release changes, and the claimant is answered once the branch has
/// stopped.
#[nervix_primitives::test]
async fn a_release_waiting_for_its_busy_branch_leaves_its_unit_answering_reads() {
    let unit = GrowingUnit::of(OpenWindowFixture::offloaded());
    let GrowingUnit {
        fixture,
        executor,
        runtime,
        domain,
        ..
    } = &unit;
    let beta = string_branch_key("tenant", "beta");
    let gamma = string_branch_key("tenant", "gamma");
    fixture
        .store_checkpoints(
            runtime,
            domain,
            5,
            &[
                OpenBranch {
                    key: beta.clone(),
                    incarnation: 3,
                    latency: 10,
                },
                OpenBranch {
                    key: gamma.clone(),
                    incarnation: 4,
                    latency: 100,
                },
            ],
        )
        .await;
    let input = unit.feed();
    let processor = unit.start(&input);
    until_inspected(&processor, &[beta.clone(), gamma.clone()]).await;

    let filled = FilledCpuPlace::fill(executor, nervix_execution::CpuSemaphore::DataPath).await;
    input
        .publish(fixture.input_batch(&beta, 20, AckSet::empty()))
        .await;
    until_a_batch_waits_for_the_data_class(executor).await;
    // Nothing waits for a key released at rest, so its busy branch goes on and the claimant is
    // refused at once.
    let at_rest = unit
        .ask_release(&processor, &beta, PartitionReleaseTime::AtRest)
        .await;
    at_rest.refused().await;
    until_inspected(&processor, &[beta.clone(), gamma.clone()]).await;
    let released = unit
        .ask_release(&processor, &beta, PartitionReleaseTime::WorkFinished)
        .await;
    // Beta cannot stop while its batch waits, so a read that no longer names beta is answered while
    // the release waits for it.
    until_inspected(&processor, std::slice::from_ref(&gamma)).await;
    assert!(
        a_batch_waits_for_the_data_class(executor),
        "beta's batch still waits for the data class while its unit answers"
    );

    filled.release().await;
    let outcome = released.answer().await;
    assert!(
        matches!(outcome, PartitionClaimOutcome::Released { .. }),
        "the claimant receives beta's released state once beta has stopped, found {outcome:?}"
    );
    assert_eq!(
        processor
            .inspected_branches()
            .await
            .expect("the processor names its branches"),
        vec![gamma.clone()],
        "a released key is read where it is claimed, not here"
    );
    processor.stop().await;
}

/// One branch (`gamma`) is busy on a held data-path permit, its one-place input part holds the next
/// batch, and a third batch for `gamma` actively waits for room in that full branch. Because each
/// branch reads its own relay part on its own task, the unit's supervisor loop answers a lifecycle
/// command (releasing `beta` for a partition move) without waiting for `gamma`, and once the permit
/// is released every `gamma` batch settles cleanly.
#[nervix_primitives::test]
async fn a_full_branch_leaves_its_unit_answering_lifecycle_commands() {
    let unit = GrowingUnit::of(OpenWindowFixture::offloaded());
    let GrowingUnit {
        fixture,
        executor,
        runtime,
        domain,
        ..
    } = &unit;
    let beta = string_branch_key("tenant", "beta");
    let gamma = string_branch_key("tenant", "gamma");
    fixture
        .store_checkpoints(
            runtime,
            domain,
            5,
            &[
                OpenBranch {
                    key: beta.clone(),
                    incarnation: 3,
                    latency: 10,
                },
                OpenBranch {
                    key: gamma.clone(),
                    incarnation: 4,
                    latency: 100,
                },
            ],
        )
        .await;
    let input = unit.feed_with_places(1);
    let processor = unit.start(&input);
    until_inspected(&processor, &[beta.clone(), gamma.clone()]).await;

    let filled = FilledCpuPlace::fill(executor, nervix_execution::CpuSemaphore::DataPath).await;
    // Batch 1 enters gamma's branch task and waits on the held data-path permit.
    let (acks_first, first_done) = AckSet::root();
    input
        .publish(fixture.input_batch(&gamma, 20, acks_first))
        .await;
    until_a_batch_waits_for_the_data_class(executor).await;
    // Batch 2 fills the single place of gamma's input part while batch 1 stays held.
    let (acks_second, second_done) = AckSet::root();
    input
        .publish(fixture.input_batch(&gamma, 30, acks_second))
        .await;
    assert_eq!(
        input.unread(),
        1,
        "gamma's one-place input part holds the unread batch"
    );
    // Batch 3 for gamma now waits for room in gamma's full branch.
    let (acks_third, third_done) = AckSet::root();
    let mut waiting_publish =
        std::pin::pin!(input.publish(fixture.input_batch(&gamma, 40, acks_third,)));
    assert!(
        waiting_publish.as_mut().now_or_never().is_none(),
        "gamma's next batch waits for room while gamma's input part is full"
    );

    // While gamma's next batch waits for room, the unit answers a partition-move release for beta.
    let released = unit
        .ask_release(&processor, &beta, PartitionReleaseTime::WorkFinished)
        .await;
    let outcome = released.answer().await;
    assert!(
        matches!(outcome, PartitionClaimOutcome::Released { .. }),
        "the unit releases beta while gamma's next batch waits for room, found {outcome:?}"
    );
    assert_eq!(
        processor
            .inspected_branches()
            .await
            .expect("the processor names its remaining branch"),
        vec![gamma.clone()],
        "the unit removed beta while gamma's branch remained full"
    );
    assert!(
        waiting_publish.as_mut().now_or_never().is_none(),
        "gamma's next batch still waits for room after beta was released"
    );
    assert_eq!(
        input.unread(),
        1,
        "gamma's unread batch still occupies gamma's one-place input part"
    );
    assert!(
        a_batch_waits_for_the_data_class(executor),
        "gamma's running batch still waits for the data class while its unit answered"
    );

    filled.release().await;
    timeout(WAIT, waiting_publish)
        .await
        .expect("gamma's waiting batch enters once gamma frees room");
    for (label, completion) in [
        ("first", first_done),
        ("second", second_done),
        ("third", third_done),
    ] {
        assert_eq!(
            ack_outcome(completion).await,
            AckOutcome::Ack,
            "gamma's {label} batch settles cleanly once unblocked"
        );
    }
    processor.stop().await;
}

/// A claimant asks a unit to release a key whose first branch the unit is still building, because the
/// build waits for room in a full memory class. The unit takes the request and keeps it until the
/// branch is there: answered before, it would say that the unit does not hold the key, and the key
/// would run in two units.
#[nervix_primitives::test]
async fn a_release_that_comes_while_its_keys_branch_is_built_waits_for_that_branch() {
    let unit = GrowingUnit::of(OpenWindowFixture::new());
    let gamma = string_branch_key("tenant", "gamma");
    let stored = OpenBranch {
        key: gamma.clone(),
        incarnation: 1,
        latency: 10,
    };
    unit.fixture
        .store_window(&unit.runtime, &unit.domain, 1, &stored)
        .await;
    let input = unit.feed();
    let processor = unit.start(&input);
    processor.restored_lifecycle().await;

    let filled = HeldQuiesceMemory::hold(&unit.executor);
    let (acks, completion) = AckSet::root();
    input
        .publish(unit.fixture.input_batch(&gamma, 20, acks))
        .await;
    filled.until_it_has_a_waiter().await;
    let mut released = unit
        .ask_release(&processor, &gamma, PartitionReleaseTime::WorkFinished)
        .await;
    // A second request is taken into the processor's commands only once the unit took the first.
    let beta = string_branch_key("tenant", "beta");
    let not_held = unit
        .ask_release(&processor, &beta, PartitionReleaseTime::WorkFinished)
        .await;
    released.assert_waits();
    assert!(
        filled.has_waiter(),
        "gamma's build still waits for room while the release follows it"
    );

    filled.release();
    let outcome = released.answer().await;
    assert!(
        matches!(outcome, PartitionClaimOutcome::Released { .. }),
        "the claimant receives the state of the branch it waited for, found {outcome:?}"
    );
    assert_eq!(
        ack_outcome(completion).await,
        AckOutcome::Ack,
        "gamma's branch ran the batch it was built for before it was released"
    );
    assert_eq!(not_held.answer().await, PartitionClaimOutcome::NotHeld);
    processor.stop().await;
}

/// A window processor that builds the first branch of the key `alpha` for a batch, while the build
/// waits for room in the full bulk memory class.
struct BuildingUnit {
    processor: RunningProcessor,
    _input: ProcessorFeed,
    filled: HeldQuiesceMemory,
    alpha: Option<BranchKey>,
    /// How the batch ends.
    batch: AckCompletion,
    _directory: tempfile::TempDir,
}

impl BuildingUnit {
    async fn start() -> Self {
        let fixture = OpenWindowFixture::new();
        let directory = tempfile::tempdir().expect("the state directory opens");
        let executor = single_worker_executor();
        let (runtime, domain) = fixture.runtime(executor.clone(), &directory);
        let alpha = string_branch_key("tenant", "alpha");
        let stored = OpenBranch {
            key: alpha.clone(),
            incarnation: 1,
            latency: 10,
        };
        fixture.store_window(&runtime, &domain, 1, &stored).await;
        let input = fixture.feed(&runtime, &domain);
        let processor = fixture.start(&runtime, &domain, &input, Vec::new());
        processor.restored_lifecycle().await;

        let filled = HeldQuiesceMemory::hold(&executor);
        let (acks, batch) = AckSet::root();
        input.publish(fixture.input_batch(&alpha, 20, acks)).await;
        filled.until_it_has_a_waiter().await;
        Self {
            processor,
            _input: input,
            filled,
            alpha,
            batch,
            _directory: directory,
        }
    }
}

/// A handoff that comes while the unit builds a branch waits for the build. The branch runs the batch
/// it was built for, and the unit hands it over with the rest.
#[nervix_primitives::test]
async fn a_handoff_that_comes_while_a_branch_is_built_hands_that_branch_over() {
    let unit = BuildingUnit::start().await;
    let commands = &unit.processor.commands;
    let (response, mut handed_over) = oneshot::channel();
    commands
        .send(ProcessorNodeCommand::Handoff { response })
        .await
        .expect("the processor runs");
    // The processor's commands hold one at a time, so there is room again once the unit took the
    // handoff.
    drop(
        timeout(WAIT, commands.reserve())
            .await
            .expect("the unit takes the handoff while it builds a branch")
            .expect("the unit ends only once the branch is built"),
    );
    let early = handed_over.try_recv();
    assert!(
        matches!(early, Err(oneshot::error::TryRecvError::Empty)),
        "the handoff waits for the branch, found {early:?}"
    );

    unit.filled.release();
    let handed_over = timeout(WAIT, handed_over)
        .await
        .expect("the unit hands over once the branch is built")
        .expect("the processor keeps its response");
    let mut branches = Vec::with_capacity(handed_over.len());
    for handoff in &handed_over {
        branches.push((handoff.key.clone(), handoff.incarnation));
    }
    assert_eq!(branches, vec![(unit.alpha, 1)]);
    assert_eq!(ack_outcome(unit.batch).await, AckOutcome::Ack);
    timeout(WAIT, unit.processor.task)
        .await
        .expect("the processor task stops")
        .expect("the processor task joins");
}

/// The drop that destroys a processor waits for nothing its unit waits for. A unit that is building a
/// branch ends at once: the branch never begins, and the batch it was built for is released as done.
#[nervix_primitives::test]
async fn a_drop_ends_a_unit_that_builds_a_branch_without_waiting_for_the_build() {
    let unit = BuildingUnit::start().await;
    let (response, released) = oneshot::channel();
    unit.processor
        .commands
        .send(ProcessorNodeCommand::Discard { response })
        .await
        .expect("the processor runs");
    let released = timeout(WAIT, released)
        .await
        .expect("the drop does not wait for the room the build waits for")
        .expect("the processor keeps its response");

    let mut waiting_batch = DiscardedWorkCounts::default();
    waiting_batch.add(DiscardedWorkKind::UnprocessedMessages, 1);
    assert_eq!(released, waiting_batch);
    assert_eq!(ack_outcome(unit.batch).await, AckOutcome::Ack);
    timeout(WAIT, unit.processor.task)
        .await
        .expect("the processor task stops")
        .expect("the processor task joins");
    // Nobody freed the room before the unit had ended.
    unit.filled.release();
}

/// A runtime over a fresh state database whose processor units take their lifecycle snapshot every
/// `snapshot_interval`, with the fixture's domain installed and a WASM processor's state identity
/// published under the fixture's processor name.
#[cfg(feature = "testing")]
fn wasm_unit_runtime(
    fixture: &OpenWindowFixture,
    snapshot_interval: Duration,
    directory: &tempfile::TempDir,
) -> (Runtime, DomainName) {
    let database = fjall::Database::builder(directory.path())
        .open()
        .expect("the state database opens");
    let environment = RuntimeEnvironment {
        db: Some(database),
        ..RuntimeEnvironment::transient(single_worker_executor())
    };
    let settings = RuntimeSettings::resolve(Some(snapshot_interval), None)
        .expect("the runtime settings declare no validation");
    let runtime = Runtime::with_environment(environment, settings)
        .expect("the runtime opens its state store");
    let domain = domain("restarted");
    install_unpaced_test_domain(&runtime, &domain);
    publish_state_identity(
        &runtime,
        &domain,
        ModelKind::WasmProcessor,
        fixture.processor.clone(),
    );
    (runtime, domain)
}

/// Puts one batch of `key` into the relay the unit reads and returns how its acknowledgement ended.
#[cfg(feature = "testing")]
async fn settle_batch(
    fixture: &OpenWindowFixture,
    input: &ProcessorFeed,
    key: &Option<BranchKey>,
    latency: i64,
) -> AckOutcome {
    let (acks, completion) = AckSet::root();
    input.publish(fixture.input_batch(key, latency, acks)).await;
    ack_outcome(completion).await
}

/// A WASM reset's preparation stays held for longer than the unit's lifecycle snapshot interval,
/// and batches of other branches arrive meanwhile. The unit goes on storing its lifecycle, which
/// still names the branch the reset is changing. A due snapshot comes before the unit's look at
/// waiting input, so one that the unit could not take would keep it from every branch it had to
/// begin until the reset ended. While the preparation is still held, a sibling that runs already
/// takes its batch, and the unit begins the branch of a key it met no input of before.
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn a_reset_held_past_the_lifecycle_snapshot_interval_leaves_its_unit_taking_sibling_input() {
    let mut fixture = OpenWindowFixture::new();
    // A WASM processor unit whose branches hold no guest: its reset's preparation stops the branch
    // it selects and then waits at the scenario barrier, and each batch a branch takes is refused
    // as work for a processor the branch does not hold, which settles the batch.
    fixture.template.owner = NodeUnitRef::new(
        NodeRef::new(
            ModelKind::WasmProcessor,
            RelayName::from(&fixture.processor),
        ),
        Unit::SINGLE,
    );
    fixture.template.processors = HashMap::default();
    fixture.template.relays = HashMap::default();
    let snapshot_interval = Duration::from_millis(20);
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = wasm_unit_runtime(&fixture, snapshot_interval, &directory);
    attach_loopback_cluster(&runtime, &named::<ClusterNodeName>("node-1")).await;
    let partition = parametrize(&mut fixture, &runtime, &domain);
    let [alpha, beta, gamma] =
        ["alpha", "beta", "gamma"].map(|name| string_branch_key("tenant", name));
    let input = fixture.feed(&runtime, &domain);
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    processor.restored_lifecycle().await;
    for key in [&alpha, &beta] {
        place(&partition, key, 1).await;
        assert!(
            matches!(
                settle_batch(&fixture, &input, key, 10).await,
                AckOutcome::NoAck(_)
            ),
            "a branch without a guest refuses its first batch"
        );
    }

    let held = fixture.template.owner.node.in_domain(&domain);
    runtime
        .inner
        .fault_injection
        .pause_wasm_state_reset_preparation(held.clone());
    let (response, mut prepared) = oneshot::channel();
    processor
        .commands
        .send(ProcessorNodeCommand::PrepareWasmStateReset {
            preparation: WasmStateResetPreparation {
                request: CommandExecutionReference::parse("reset-alpha")
                    .expect("the reference is valid"),
                scope: WasmStateResetScope::Branch(
                    alpha
                        .as_ref()
                        .expect("the fixture's branches have keys")
                        .fingerprint(),
                ),
                branch_key: alpha.clone(),
                published: false,
            },
            response,
        })
        .await
        .expect("the processor takes the reset's preparation");
    timeout(
        WAIT,
        runtime
            .inner
            .fault_injection
            .wait_for_wasm_state_reset_preparation(&held),
    )
    .await
    .expect("the reset's preparation reaches its barrier once it stopped alpha");
    // The unit's lifecycle snapshot falls due several times over while the reset holds it.
    sleep(snapshot_interval * 5).await;

    place(&partition, &gamma, 2).await;
    for key in [&beta, &gamma] {
        assert!(
            matches!(
                settle_batch(&fixture, &input, key, 20).await,
                AckOutcome::NoAck(_)
            ),
            "the branches of other keys take their batches while alpha's reset is still preparing"
        );
    }
    assert!(
        prepared.try_recv().is_err(),
        "the reset's preparation is still held when the other branches took their batches"
    );

    runtime
        .inner
        .fault_injection
        .release_wasm_state_reset_preparation(&held);
    let _refusal = timeout(WAIT, prepared)
        .await
        .expect("the processor answers the reset once its preparation goes on")
        .expect("the processor keeps the reset's response")
        .expect_err("a unit whose branches hold no guest cannot build alpha's fresh guest");
    processor.stop().await;
}
