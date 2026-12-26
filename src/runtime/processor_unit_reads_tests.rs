//! What a processor unit tells an inspection while it builds or restores its branches.
//!
//! Layer: test harness.
//!
//! - **Owns.** The questions an inspection asks a running unit, and tests that a unit whose new
//!   branch waits for capacity still names its branches, and that one whose restore is pending
//!   names none of them.
//! - **Depends on.** The window fixture of the processor restore tests and the production loop of
//!   a processor unit.
//! - **Must not know.** What a read does with the branches it is told of.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

impl RunningProcessor {
    /// The keys of the branches the processor says it runs, sorted by their text, or its refusal
    /// to tell.
    pub(super) async fn inspected_branches(
        &self,
    ) -> error_stack::Result<Vec<Option<BranchKey>>, BranchStateReadError> {
        let (response, answer) = oneshot::channel();
        self.reads
            .send(ProcessorUnitRead::ListStateBranches { response })
            .await
            .expect("the processor takes its read");
        let running = timeout(WAIT, answer)
            .await
            .expect("the processor answers its read")
            .expect("the processor keeps its response")?;
        let mut keys = Vec::with_capacity(running.len());
        for branch in running {
            keys.push(branch.key);
        }
        keys.sort_by(|one, other| {
            let text = |key: &Option<BranchKey>| key.as_ref().map(|key| key.as_str().to_owned());
            text(one).cmp(&text(other))
        });
        Ok(keys)
    }

    /// Whether the processor runs a branch for `key`, or its refusal to tell.
    async fn runs_branch(
        &self,
        key: &Option<BranchKey>,
    ) -> error_stack::Result<bool, BranchStateReadError> {
        let (response, answer) = oneshot::channel();
        self.reads
            .send(ProcessorUnitRead::FindStateBranch {
                key: key.clone(),
                response,
            })
            .await
            .expect("the processor takes its read");
        let found = timeout(WAIT, answer)
            .await
            .expect("the processor answers its read")
            .expect("the processor keeps its response")?;
        if let Some(found) = &found {
            assert_eq!(
                &found.key, key,
                "the processor names the branch it was asked for"
            );
        }
        Ok(found.is_some())
    }
}

/// A processor whose input brings a key it has no branch for builds that branch as an attempt. A
/// build that waits for capacity, as an inferencer's does while it reads its carried state, goes on
/// on a task of its own. Here a window's build waits instead, because the test stores window state
/// under the very lifetime the new branch is built for, so the build decodes it on the full bulk
/// class. While the build waits the processor takes no new input and still names its branches for
/// an inspection. A checkpoint follows the build, and once a place frees the branch installs,
/// continues the window its lifetime saved, runs the input that waited for it and is named by the
/// checkpoint and by every later inspection.
#[nervix_primitives::test]
async fn a_new_keys_branch_that_waits_for_capacity_lets_its_processor_answer_inspections() {
    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let executor = single_worker_executor();
    let (runtime, domain) = fixture.runtime(executor.clone(), &directory);
    let alpha = string_branch_key("tenant", "alpha");
    // A processor that never formed a lifecycle builds its first branch as lifetime 1.
    let stored = fixture
        .open_window(
            runtime.executor(),
            &OpenBranch {
                key: alpha.clone(),
                incarnation: 1,
                latency: 10,
            },
        )
        .await;
    runtime
        .inner
        .state_store
        .clone()
        .expect("the runtime has a state store")
        .persist_latest_snapshot(
            &fixture.window_placement(&runtime, &domain, &alpha),
            1,
            &stored,
        )
        .expect("the window state is stored");
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    let restored = processor.restored_lifecycle().await;
    assert_eq!(
        branch_lifetimes(&restored),
        Vec::new(),
        "a processor that never formed a lifecycle restores no branch"
    );

    let filled = HeldBulkMemory::hold(&executor);
    input
        .broadcast(fixture.input_batch(&alpha, 20, AckSet::empty()))
        .await
        .expect("the input queues");
    timeout(WAIT, async {
        while !filled.has_waiter() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the new branch's build waits for room in the full bulk memory class");
    assert_eq!(
        processor
            .inspected_branches()
            .await
            .expect("a processor whose new branch waits for capacity still names its branches"),
        Vec::new(),
        "the new branch is not installed while its build waits"
    );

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
    // processor took the checkpoint, which waits for the build.
    let (response, second_checkpoint) = oneshot::channel();
    timeout(
        WAIT,
        processor.commands.send(ProcessorNodeCommand::Checkpoint {
            purpose: ProcessorCheckpointPurpose::OwnershipHandoff,
            response,
        }),
    )
    .await
    .expect("the processor takes the checkpoint while its new branch waits")
    .expect("the processor takes its command");
    // Reads go on beside the build the checkpoint waits for.
    assert_eq!(
        processor
            .inspected_branches()
            .await
            .expect("a processor whose checkpoint waits for a build still names its branches"),
        Vec::new(),
        "the new branch is not installed while its build waits"
    );
    assert!(
        filled.has_waiter(),
        "the new branch still waits for a place while the checkpoint follows it"
    );

    filled.release();
    let checkpointed = timeout(WAIT, checkpoint)
        .await
        .expect("the checkpoint is answered once the new branch is built")
        .expect("the processor keeps the checkpoint's response")
        .expect("the processor checkpoints its branches");
    assert_eq!(
        branch_lifetimes(&checkpointed),
        vec![(alpha.clone(), 1)],
        "a checkpoint that followed the build names the branch it built"
    );
    timeout(WAIT, second_checkpoint)
        .await
        .expect("the command taken behind the checkpoint is answered after it")
        .expect("the processor keeps the second checkpoint's response")
        .expect("the processor checkpoints its branches again");
    assert_eq!(
        processor
            .inspected_branches()
            .await
            .expect("the processor names its branches"),
        vec![alpha.clone()],
        "an inspection after the build names the branch it built"
    );
    // A branch takes a checkpoint before input already queued for it, so the batch delivered as the
    // branch started shows in a later checkpoint.
    timeout(WAIT, async {
        loop {
            processor
                .checkpoint()
                .await
                .expect("the processor checkpoints its branches");
            if fixture
                .published_latencies(&runtime, &domain, &alpha, 1)
                .await
                == Some(vec![10, 20])
            {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the new branch continues its lifetime's window and runs the input that waited for it");
    processor.stop().await;
}

/// The branches a pending restore has not installed hold rows no branch task can copy yet, so the
/// processor refuses to name the branches an inspection reads rather than answering with fewer
/// branches than its lifecycle names. Once a later attempt installs every branch, it names all of
/// them, and tells for one key whether it runs a branch.
#[nervix_primitives::test]
async fn a_processor_restoring_its_branches_refuses_to_name_the_branches_an_inspection_reads() {
    let fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let executor = single_worker_executor();
    let (runtime, domain) = fixture.runtime(executor.clone(), &directory);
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
    let filled = HeldBulkMemory::hold(&executor);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());

    let refusal = processor
        .inspected_branches()
        .await
        .expect_err("a processor that has not restored its branches names none of them");
    assert!(
        matches!(refusal.current_context(), BranchStateReadError::Unrestored),
        "the question for every branch is refused as unrestored, found {refusal:?}"
    );
    let refusal = processor
        .runs_branch(&beta)
        .await
        .expect_err("a processor that has not restored its branches cannot tell which it runs");
    assert!(
        matches!(refusal.current_context(), BranchStateReadError::Unrestored),
        "the question for one branch is refused as unrestored, found {refusal:?}"
    );
    assert_eq!(
        *processor.restore.borrow(),
        UnitRestore::Pending,
        "a reader of published states learns that some can still be missing"
    );

    filled.release();
    let restored = processor.restored_lifecycle().await;
    assert_eq!(
        *processor.restore.borrow(),
        UnitRestore::Finished,
        "a reader of published states learns that every restored branch shows its state"
    );
    assert_eq!(
        branch_lifetimes(&restored),
        vec![(alpha.clone(), 3), (beta.clone(), 4)],
        "the later attempt installs every branch its lifecycle names"
    );
    assert_eq!(
        processor
            .inspected_branches()
            .await
            .expect("a restored processor names its branches"),
        vec![alpha.clone(), beta.clone()],
        "a read of all branches names every restored branch"
    );
    for (key, runs) in [
        (&alpha, true),
        (&beta, true),
        (&string_branch_key("tenant", "gamma"), false),
        (&None, false),
    ] {
        let found = processor
            .runs_branch(key)
            .await
            .expect("a restored processor tells which branches it runs");
        assert_eq!(
            found, runs,
            "the processor runs exactly the branches it restored"
        );
    }
    let restore = processor.restore.clone();
    processor.stop().await;
    assert!(
        restore.has_changed().is_err(),
        "a reader of published states learns that the processor has ended"
    );
}
