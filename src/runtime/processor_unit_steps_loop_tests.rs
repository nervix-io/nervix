//! A processor unit keeps answering while a heavy step it started waits for a busy branch.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of the unit's supervisor loop with a checkpoint, a claimant's release, an
//!   eviction to the branch limit or an expiry held by a branch whose batch waits for a place on a
//!   full data class, with a planned move that ends while the unit's branches hand over to it, and
//!   with a WASM reset's preparation held for longer than the unit's lifecycle snapshot interval.
//! - **Depends on.** The window fixture of the processor restore tests, the production supervisor
//!   loop, the runtime's executor fixtures and the reset preparation's scenario barrier.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::num::NonZeroUsize;

use nervix_interconnect::{PartitionClaimOutcome, PartitionReleaseTime};

use super::*;
use crate::runtime::{
    partition_holdings::HolderReply,
    processor_partition_moves::{HolderKeyRequest, HolderStep},
    test_fixtures::TestUnitFreeze,
};

/// Waits until a job waits for a data-path permit of the executor, as a branch whose batch found
/// every permit held does.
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
    input: &RelayBroadcast<RelayRecordBatch>,
    key: &Option<BranchKey>,
    expected: &[Option<BranchKey>],
) {
    input
        .broadcast(fixture.input_batch(key, 10, AckSet::empty()))
        .await
        .expect("the input queues");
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
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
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
        .broadcast(fixture.input_batch(&alpha, 20, AckSet::empty()))
        .await
        .expect("the input queues");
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
        executor.snapshot().data_path.waiting >= 1,
        "alpha's batch still waits for the data class while its unit answers"
    );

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
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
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
        .broadcast(fixture.input_batch(&alpha, 20, AckSet::empty()))
        .await
        .expect("the input queues");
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
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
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
            .broadcast(fixture.input_batch(key, 20, AckSet::empty()))
            .await
            .expect("the input queues");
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

/// A claimant asks a unit to release a key whose branch's batch waits for a held data-path
/// permit. The release waits for that branch, while the unit keeps answering reads, which no
/// longer name the key the release changes, and the claimant is answered once the branch has
/// stopped.
#[nervix_primitives::test]
async fn a_release_waiting_for_its_busy_branch_leaves_its_unit_answering_reads() {
    let mut fixture = OpenWindowFixture::offloaded();
    let unit = Unit::partition(5);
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
    let alpha = string_branch_key("tenant", "alpha");
    let beta = string_branch_key("tenant", "beta");
    fixture
        .store_checkpoints(
            &runtime,
            &domain,
            5,
            &[
                OpenBranch {
                    key: alpha.clone(),
                    incarnation: 3,
                    latency: 10,
                },
                OpenBranch {
                    key: beta.clone(),
                    incarnation: 4,
                    latency: 100,
                },
            ],
        )
        .await;
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start_in_transition(&runtime, &domain, &input);
    until_inspected(&processor, &[alpha.clone(), beta.clone()]).await;

    let filled = FilledCpuPlace::fill(&executor, nervix_execution::CpuSemaphore::DataPath).await;
    input
        .broadcast(fixture.input_batch(&alpha, 20, AckSet::empty()))
        .await
        .expect("the input queues");
    until_a_batch_waits_for_the_data_class(&executor).await;
    // Nothing waits for a key released at rest, so its busy branch goes on and the claimant is
    // refused at once.
    let (reply, refused) = HolderReply::channel();
    processor
        .commands
        .send(ProcessorNodeCommand::PartitionKey(HolderKeyRequest {
            epoch: transition.epoch,
            claimant: Unit::partition(0),
            key: alpha.clone(),
            step: HolderStep::Release {
                time: PartitionReleaseTime::AtRest,
                reply,
            },
        }))
        .await
        .expect("the processor takes the claimant's release at rest");
    let refused = timeout(WAIT, refused)
        .await
        .expect("a busy branch does not hold back the answer")
        .expect("the processor keeps the claimant's response");
    assert!(
        refused.is_err(),
        "a branch at work is not released at rest, found {refused:?}"
    );
    until_inspected(&processor, &[alpha.clone(), beta.clone()]).await;
    let (reply, released) = HolderReply::channel();
    processor
        .commands
        .send(ProcessorNodeCommand::PartitionKey(HolderKeyRequest {
            epoch: transition.epoch,
            claimant: Unit::partition(0),
            key: alpha.clone(),
            step: HolderStep::Release {
                time: PartitionReleaseTime::WorkFinished,
                reply,
            },
        }))
        .await
        .expect("the processor takes the claimant's release");
    // Alpha cannot stop while its batch waits, so a read that no longer names alpha is answered
    // while the release waits for it.
    until_inspected(&processor, std::slice::from_ref(&beta)).await;
    assert!(
        executor.snapshot().data_path.waiting >= 1,
        "alpha's batch still waits for the data class while its unit answers"
    );

    filled.release().await;
    let outcome = timeout(WAIT, released)
        .await
        .expect("the release is answered once alpha has stopped")
        .expect("the processor keeps the claimant's response");
    assert!(
        matches!(outcome, Ok(PartitionClaimOutcome::Released { .. })),
        "the claimant receives alpha's released state, found {outcome:?}"
    );
    assert_eq!(
        processor
            .inspected_branches()
            .await
            .expect("the processor names its branches"),
        vec![beta.clone()],
        "a released key is read where it is claimed, not here"
    );
    processor.stop().await;
}

/// A unit over its branch limit evicts its least recently active branch, whose batch waits for a
/// held data-path permit. The eviction waits for that branch while the unit keeps
/// answering reads, which no longer name it, and the branch leaves once it has stopped.
#[nervix_primitives::test]
async fn an_eviction_waiting_for_its_busy_branch_leaves_its_unit_answering_reads() {
    let mut fixture = OpenWindowFixture::offloaded();
    fixture.template.branch_max_branches = NonZeroUsize::new(1);
    let directory = tempfile::tempdir().expect("the state directory opens");
    let executor = single_worker_executor();
    let (runtime, domain) = fixture.runtime(executor.clone(), &directory);
    let alpha = string_branch_key("tenant", "alpha");
    let beta = string_branch_key("tenant", "beta");
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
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
        .broadcast(fixture.input_batch(&alpha, 20, AckSet::empty()))
        .await
        .expect("the input queues");
    until_a_batch_waits_for_the_data_class(&executor).await;
    // Beta's first batch takes the unit over its limit of one branch, so the unit evicts alpha,
    // which cannot stop while its batch waits.
    input
        .broadcast(fixture.input_batch(&beta, 30, AckSet::empty()))
        .await
        .expect("the input queues");
    until_inspected(&processor, std::slice::from_ref(&beta)).await;
    assert!(
        executor.snapshot().data_path.waiting >= 1,
        "alpha's batch still waits for the data class while its unit answers"
    );

    filled.release().await;
    timeout(WAIT, async {
        loop {
            let lifecycle = processor
                .checkpoint()
                .await
                .expect("the processor checkpoints its branches");
            let keys: Vec<Option<BranchKey>> = branch_lifetimes(&lifecycle)
                .into_iter()
                .map(|(key, _)| key)
                .collect();
            if keys == vec![beta.clone()] {
                return;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the evicted branch leaves the unit's lifecycle once it has stopped");
    processor.stop().await;
}

/// An expiry scan finds a branch idle whose batch waits for a held data-path permit. The
/// expiry waits for that branch while the unit keeps answering reads, which no longer name it,
/// and the branch leaves once it has stopped.
#[nervix_primitives::test]
async fn an_expiry_waiting_for_its_busy_branch_leaves_its_unit_answering_reads() {
    let mut fixture = OpenWindowFixture::offloaded();
    fixture.template.branch_ttl = Some(Duration::from_millis(1));
    let directory = tempfile::tempdir().expect("the state directory opens");
    let executor = single_worker_executor();
    let (runtime, domain) = fixture.runtime(executor.clone(), &directory);
    let alpha = string_branch_key("tenant", "alpha");
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let filled = FilledCpuPlace::fill(&executor, nervix_execution::CpuSemaphore::DataPath).await;
    let processor =
        fixture.start_scanning_every(&runtime, &domain, &input, Duration::from_millis(50));
    processor.restored_lifecycle().await;
    // Alpha begins with a batch that waits for the full data class, and the next scan finds it
    // idle past its lifetime of a millisecond.
    input
        .broadcast(fixture.input_batch(&alpha, 20, AckSet::empty()))
        .await
        .expect("the input queues");
    until_a_batch_waits_for_the_data_class(&executor).await;
    until_inspected(&processor, &[]).await;
    assert!(
        executor.snapshot().data_path.waiting >= 1,
        "alpha's batch still waits for the data class while its unit answers"
    );

    filled.release().await;
    timeout(WAIT, async {
        loop {
            let lifecycle = processor
                .checkpoint()
                .await
                .expect("the processor checkpoints its branches");
            if branch_lifetimes(&lifecycle).is_empty() {
                return;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the expired branch leaves the unit's lifecycle once it has stopped");
    processor.stop().await;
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

/// Hands the unit one batch of `key` and returns how its acknowledgement ended.
#[cfg(feature = "testing")]
async fn settle_batch(
    fixture: &OpenWindowFixture,
    input: &RelayBroadcast<RelayRecordBatch>,
    key: &Option<BranchKey>,
    latency: i64,
) -> AckOutcome {
    let (acks, completion) = AckSet::root();
    input
        .broadcast(fixture.input_batch(key, latency, acks))
        .await
        .expect("the input queues");
    ack_outcome(completion).await
}

/// A WASM reset's preparation stays held for longer than the unit's lifecycle snapshot interval,
/// and a sibling branch's batch arrives meanwhile. The unit goes on storing its lifecycle, which
/// still names the branch the reset is changing. A due snapshot comes before the unit's input, so
/// one that the unit could not take would keep it from taking any input until the reset ended. The
/// unit takes the sibling's batch while the preparation is still held.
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
    // This isolated fixture feeds batches directly to the processor, without the scheduled
    // parametrizer owner. Select its unparametrized instance for the reset and use a keyed
    // sibling only to prove that a held reset does not block another branch's input.
    let alpha = None;
    let beta = string_branch_key("tenant", "beta");
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    processor.restored_lifecycle().await;
    for key in [&alpha, &beta] {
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
                scope: WasmStateResetScope::Unparametrized,
                branch_key: alpha.clone(),
                published: false,
                reason: WasmStateResetReason::Operator,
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

    assert!(
        matches!(
            settle_batch(&fixture, &input, &beta, 20).await,
            AckOutcome::NoAck(_)
        ),
        "the unit takes beta's batch while alpha's reset is still preparing"
    );
    assert!(
        prepared.try_recv().is_err(),
        "the reset's preparation is still held when the unit takes beta's batch"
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
