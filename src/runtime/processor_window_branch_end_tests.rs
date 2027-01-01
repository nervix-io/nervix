//! What becomes of a window's open rows when its branch drains and when it ends.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of the rows a removed branch takes along and the counter that names them, and
//!   of a window that closes by time only while its branch lives, or for a result it owed before.
//! - **Depends on.** The window fixture of the processor restore tests, the production branch task
//!   and the runtime's test partition.
//! - **Must not know.** How a partition decides that a branch drains or ends.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::BranchDecisionKind;

use super::*;

impl OpenWindowFixture {
    /// Have the window close once its oldest row is `width` old, instead of by count.
    fn close_by_time(&mut self, width: Duration) {
        let window = self
            .template
            .processors
            .get_mut(&self.processor)
            .expect("the template declares the fixture's processor");
        let RelayProcessorOperationTemplate::WindowProcessor {
            width_messages,
            step_messages,
            width_duration,
            step_duration,
            ..
        } = &mut window.operation
        else {
            panic!("the fixture's processor is a window");
        };
        *width_messages = None;
        *step_messages = None;
        *width_duration = Some(width);
        *step_duration = Some(width);
    }
}

/// The rows that rest in a window go with its branch. The node counts them when the partition
/// removed the branch, and not when only the branch's key left this unit for another partition,
/// which took the rows along.
#[nervix_primitives::test]
async fn the_rows_that_go_with_a_removed_branch_are_counted() {
    let mut fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    attach_loopback_cluster(&runtime, &named::<ClusterNodeName>("node-1")).await;
    let partition = parametrize(&mut fixture, &runtime, &domain);
    let mut branches = Vec::new();
    for (tenant, latency) in [("moved", 10), ("removed", 20)] {
        let key = string_branch_key("tenant", tenant);
        let placed = key.as_ref().expect("the fixture's branches have keys");
        let incarnation = partition
            .place(placed, Timestamp::from_unix_nanos(latency))
            .await;
        branches.push(OpenBranch {
            key,
            incarnation,
            latency,
        });
    }
    fixture
        .store_checkpoints(&runtime, &domain, 5, &branches)
        .await;

    let ends = [
        (3, BranchDecisionKind::Release, None),
        (4, BranchDecisionKind::Remove, Some(1)),
    ];
    for (branch, (version, decision, counted)) in branches.iter().zip(ends) {
        let task = fixture
            .build_branch(
                &runtime,
                &domain,
                &branch.key,
                ProcessorBranchLifetime::Restored { claimed_copy: None },
                branch.incarnation,
            )
            .await;
        let key = branch
            .key
            .clone()
            .expect("the fixture's branches have keys");
        partition.publish(version, [(key, branch.incarnation, decision)]);
        fixture
            .end_branch(
                &runtime,
                &domain,
                &branch.key,
                &task,
                ProcessorBranchStopMode::Evict,
            )
            .await;
        assert_eq!(
            window_counter(&runtime, "nervix_window_dropped_rows_total"),
            counted,
            "after the end of {:?}",
            branch.key
        );
    }
}

/// A draining branch starts no result of its own, so a window it has open stays open at its time.
/// The branch lives again when its partition gets another owner, and the window closes then without
/// waiting for input.
#[nervix_primitives::test]
async fn a_window_closes_by_time_once_its_draining_branch_lives_again() {
    let mut fixture = OpenWindowFixture::new();
    fixture.close_by_time(Duration::from_millis(1));
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    attach_loopback_cluster(&runtime, &named::<ClusterNodeName>("node-1")).await;
    let partition = parametrize(&mut fixture, &runtime, &domain);
    let _output = fixture.build_output(&runtime, &domain);
    let key = string_branch_key("tenant", "acme");
    let acme = key.clone().expect("the fixture's branch has a key");
    let incarnation = partition.place(&acme, Timestamp::from_unix_nanos(10)).await;
    let branch = OpenBranch {
        key,
        incarnation,
        latency: 10,
    };
    fixture
        .store_checkpoints(&runtime, &domain, 5, std::slice::from_ref(&branch))
        .await;
    partition.publish(2, [(acme.clone(), incarnation, BranchDecisionKind::Drain)]);
    let work = runtime
        .branch_work(&domain, &named("by_tenant"), &acme, incarnation)
        .expect("the node counts the branch its partition holds");
    let task = fixture
        .build_branch(
            &runtime,
            &domain,
            &branch.key,
            ProcessorBranchLifetime::Restored { claimed_copy: None },
            incarnation,
        )
        .await;
    sleep(Duration::from_millis(200)).await;
    assert_eq!(
        work.read().taken,
        0,
        "the window's time passed long ago, and the draining branch made nothing of its row"
    );

    partition.replace(3, [(acme, incarnation)]);
    timeout(WAIT, async {
        while work.read().taken == 0 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the window closes once its branch lives again");
    fixture
        .end_branch(
            &runtime,
            &domain,
            &branch.key,
            &task,
            ProcessorBranchStopMode::Evict,
        )
        .await;
}

/// A window whose unit rests leaves the result that falls due to whoever goes on. That result is still
/// in motion, so the partition doesn't find the branch drained. An owner that decided just before can
/// drain the branch all the same, and the result leaves once the unit runs on.
#[nervix_primitives::test]
async fn a_window_at_rest_keeps_its_branch_until_its_result_has_left() {
    let mut fixture = OpenWindowFixture::new();
    fixture.close_by_time(Duration::from_millis(1));
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    attach_loopback_cluster(&runtime, &named::<ClusterNodeName>("node-1")).await;
    let partition = parametrize(&mut fixture, &runtime, &domain);
    let _output = fixture.build_output(&runtime, &domain);
    let key = string_branch_key("tenant", "acme");
    let acme = key.clone().expect("the fixture's branch has a key");
    let incarnation = partition.place(&acme, Timestamp::from_unix_nanos(10)).await;
    let branch = OpenBranch {
        key,
        incarnation,
        latency: 10,
    };
    fixture
        .store_checkpoints(&runtime, &domain, 5, std::slice::from_ref(&branch))
        .await;
    let work = runtime
        .branch_work(&domain, &named("by_tenant"), &acme, incarnation)
        .expect("the node counts the branch its partition holds");
    let (unit, course) = watch::channel(UnitCourse::Rests);
    let mut context = ProcessorRuntimeContext::new(runtime.clone(), domain.clone());
    context.course = course;
    let task = PreparedProcessorBranch::prepare(
        context,
        &fixture.template,
        branch.key.clone(),
        ProcessorBranchLifetime::Restored { claimed_copy: None },
        incarnation,
        BranchWasmGeneration::Recorded,
        &RetainedStateOpening::OnNodeExecutor,
    )
    .await
    .expect("the window branch builds")
    .start(VecDeque::new(), None);
    assert!(
        work.read().accepted,
        "the due result counts as soon as the branch is back"
    );

    partition.publish(2, [(acme, incarnation, BranchDecisionKind::Drain)]);
    assert_eq!(work.read().taken, 1, "the window at rest sent nothing");
    UnitCourse::RunsOn.publish(&unit);
    timeout(WAIT, async {
        while work.read().taken == 1 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the draining branch sends the result it owed");
    fixture
        .end_branch(
            &runtime,
            &domain,
            &branch.key,
            &task,
            ProcessorBranchStopMode::Evict,
        )
        .await;
}
