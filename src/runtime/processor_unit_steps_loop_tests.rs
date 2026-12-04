//! A processor unit keeps answering while a heavy step it started waits for a busy branch.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of the unit's supervisor loop with a checkpoint, a claimant's release, an
//!   eviction to the branch limit or an expiry held by a branch whose batch waits for a place on a
//!   full data class.
//! - **Depends on.** The window fixture of the processor restore tests, the production supervisor
//!   loop and the runtime's executor fixtures.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::num::NonZeroUsize;

use nervix_interconnect::{PartitionClaimOutcome, PartitionClaimStep};
use nervix_models::StateInspectionBranchSelection as Selection;

use super::*;
use crate::runtime::processor_partition_moves::HolderKeyRequest;

/// Waits until a job waits for a place on the executor's data class, as a branch whose batch found
/// the class full does.
async fn until_a_batch_waits_for_the_data_class(executor: &Executor) {
    timeout(WAIT, async {
        while executor.snapshot().data_cpu.waiting == 0 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the branch's batch waits for a place on the full data class");
}

/// Waits until the processor's inspection names exactly `branches`, reading it again while it
/// names others. Every read itself is answered within [`WAIT`] or fails the test.
async fn until_inspected(processor: &RunningProcessor, branches: &[Option<BranchKey>]) {
    timeout(WAIT, async {
        loop {
            let inspected = processor
                .inspected_branches(Selection::All)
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

/// A checkpoint visits a branch whose batch waits for a place on the full data class. The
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

    let filled = FilledCpuPlace::fill(&executor, nervix_execution::CpuClass::Data).await;
    input
        .broadcast(fixture.input_batch(&alpha, 20, AckSet::empty()))
        .await
        .expect("the input queues");
    until_a_batch_waits_for_the_data_class(&executor).await;
    let (response, checkpoint) = oneshot::channel();
    processor
        .commands
        .send(ProcessorNodeCommand::Checkpoint {
            purpose: ProcessorCheckpointPurpose::OwnershipHandoff,
            response,
        })
        .await
        .expect("the processor takes its checkpoint");
    // The processor's commands hold one at a time, so a second command is taken only once the
    // processor took the checkpoint, which then waits for alpha.
    let (response, second_checkpoint) = oneshot::channel();
    timeout(
        WAIT,
        processor.commands.send(ProcessorNodeCommand::Checkpoint {
            purpose: ProcessorCheckpointPurpose::OwnershipHandoff,
            response,
        }),
    )
    .await
    .expect("the processor takes the checkpoint while alpha is busy")
    .expect("the processor takes its command");
    assert_eq!(
        processor
            .inspected_branches(Selection::All)
            .await
            .expect("a unit whose checkpoint waits for a branch still names its branches"),
        vec![alpha.clone()],
        "the unit answers its read while its checkpoint waits"
    );
    assert!(
        executor.snapshot().data_cpu.waiting >= 1,
        "alpha's batch still waits for the data class while its unit answers"
    );

    filled.release().await;
    let checkpointed = timeout(WAIT, checkpoint)
        .await
        .expect("the checkpoint is answered once alpha took its batch")
        .expect("the processor keeps the checkpoint's response")
        .expect("the processor checkpoints its branches");
    assert_eq!(
        branch_lifetimes(&checkpointed),
        vec![(alpha.clone(), 1)],
        "the checkpoint names the branch it waited for"
    );
    timeout(WAIT, second_checkpoint)
        .await
        .expect("the command taken behind the checkpoint is answered after it")
        .expect("the processor keeps the second checkpoint's response")
        .expect("the processor checkpoints its branches again");
    processor.stop().await;
}

/// A claimant asks a unit to release a key whose branch's batch waits for a place on the full
/// data class. The release waits for that branch, while the unit keeps answering reads, which no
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

    let filled = FilledCpuPlace::fill(&executor, nervix_execution::CpuClass::Data).await;
    input
        .broadcast(fixture.input_batch(&alpha, 20, AckSet::empty()))
        .await
        .expect("the input queues");
    until_a_batch_waits_for_the_data_class(&executor).await;
    let (response, released) = oneshot::channel();
    processor
        .commands
        .send(ProcessorNodeCommand::PartitionKey(HolderKeyRequest {
            epoch: transition.epoch,
            key: alpha.clone(),
            step: PartitionClaimStep::Release,
            response,
        }))
        .await
        .expect("the processor takes the claimant's release");
    // Alpha cannot stop while its batch waits, so a read that no longer names alpha is answered
    // while the release waits for it.
    until_inspected(&processor, std::slice::from_ref(&beta)).await;
    assert!(
        executor.snapshot().data_cpu.waiting >= 1,
        "alpha's batch still waits for the data class while its unit answers"
    );

    filled.release().await;
    let outcome = timeout(WAIT, released)
        .await
        .expect("the release is answered once alpha has stopped")
        .expect("the processor keeps the claimant's response");
    assert!(
        matches!(outcome, Ok(PartitionClaimOutcome::Released(_))),
        "the claimant receives alpha's released state, found {outcome:?}"
    );
    assert_eq!(
        processor
            .inspected_branches(Selection::All)
            .await
            .expect("the processor names its branches"),
        vec![beta.clone()],
        "a released key is read where it is claimed, not here"
    );
    processor.stop().await;
}

/// A unit over its branch limit evicts its least recently active branch, whose batch waits for a
/// place on the full data class. The eviction waits for that branch while the unit keeps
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

    let filled = FilledCpuPlace::fill(&executor, nervix_execution::CpuClass::Data).await;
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
        executor.snapshot().data_cpu.waiting >= 1,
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

/// An expiry scan finds a branch idle whose batch waits for a place on the full data class. The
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
    let filled = FilledCpuPlace::fill(&executor, nervix_execution::CpuClass::Data).await;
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
        executor.snapshot().data_cpu.waiting >= 1,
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
