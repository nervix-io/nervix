//! A processor branch whose task a test holds: the test sees what the branch takes, and lets it end.
//!
//! Layer: test harness.
//!
//! - **Owns.** The stand-in for a branch's task, what the test sees of it, and its entry into a unit
//!   under test.
//! - **Depends on.** The production intake of a branch and the unit's parts.
//! - **Must not know.** What a real branch does with its input, or why a unit stops a branch.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;
use crate::runtime::{
    processor_branch_task::{
        BranchIntake, ProcessorBranchCommand, ProcessorBranchInput, ProcessorBranchStopMode,
        ProcessorBranchTask, ProcessorRuntimeContext, stepped_unit::SteppedUnit,
    },
    processor_partition_moves::ProcessorBranchSlot,
};

/// A branch task that takes input until it is told to stop, then ends once the test lets it or no
/// longer holds it. A unit that drops the branch without stopping it ends it too.
pub(in crate::runtime) struct HeldBranch {
    pub(in crate::runtime) task: ProcessorBranchTask,
    /// Each batch the branch took, in order.
    pub(in crate::runtime) took: mpsc::Receiver<RelayRecordBatch>,
    /// Fires when the branch is told to stop, and says how.
    pub(in crate::runtime) told_to_stop: oneshot::Receiver<ProcessorBranchStopMode>,
    /// Lets the branch end once it was told to stop.
    pub(in crate::runtime) may_end: oneshot::Sender<()>,
}

/// A held branch of the unit `owner` in its lifetime `incarnation`.
pub(in crate::runtime) fn held_branch(
    context: &ProcessorRuntimeContext,
    owner: &NodeUnitRef,
    incarnation: u64,
) -> HeldBranch {
    let clock = context
        .runtime_handle
        .bind_domain_clock(&context.domain)
        .assured("the fixture installs a running unpaced clock");
    let counters = context
        .runtime_handle
        .unit_quiesce_counters(&context.domain, owner.clone());
    let (took_tx, took) = mpsc::channel(4);
    let (stopping, told_to_stop) = oneshot::channel();
    let (may_end, end) = oneshot::channel();
    let run = |mut intake: BranchIntake, mut commands: mpsc::Receiver<ProcessorBranchCommand>| async move {
        loop {
            nervix_primitives::task::consume_budget().await;
            // Commands come before input, as a branch task serves them.
            nervix_primitives::select! {
                biased;
                command = commands.recv() => {
                    let Some(command) = command else {
                        return;
                    };
                    let ProcessorBranchCommand::Stop(mode) = command else {
                        panic!("a test branch is only ever told to stop");
                    };
                    stopping
                        .send(mode)
                        .means_peer_left("test observer of a branch's stop");
                    end.await.discarded(
                        "a stopped test branch ends once the test lets it or no longer holds it",
                    );
                    return;
                }
                input = intake.next() => {
                    let ProcessorBranchInput { batch, work, .. } = input;
                    drop(work);
                    took_tx
                        .send(batch)
                        .await
                        .means_peer_left("test observer of a branch's input");
                }
            }
        }
    };
    HeldBranch {
        task: ProcessorBranchTask::stand_in(clock, incarnation, counters, run),
        took,
        told_to_stop,
        may_end,
    }
}

/// A tenant's branch in a unit, as the test sees it.
pub(in crate::runtime) struct TestTenant {
    pub(in crate::runtime) key: Option<BranchKey>,
    pub(in crate::runtime) took: mpsc::Receiver<RelayRecordBatch>,
    /// Fires when the branch is told to stop, and says how.
    pub(in crate::runtime) told_to_stop: oneshot::Receiver<ProcessorBranchStopMode>,
    /// Lets the branch end once it was told to stop, for whoever takes it.
    may_end: Option<oneshot::Sender<()>>,
}

impl TestTenant {
    /// Gives `unit` the branch of `tenant` in its lifetime `incarnation`, which last took input at
    /// `last_input`.
    pub(in crate::runtime) fn enter(
        unit: &mut SteppedUnit,
        tenant: &str,
        incarnation: u64,
        last_input: Timestamp,
    ) -> Self {
        let key = string_branch_key("tenant", tenant);
        let HeldBranch {
            task,
            took,
            told_to_stop,
            may_end,
        } = held_branch(&unit.context, &unit.template.owner, incarnation);
        unit.parts.restored(
            key.clone(),
            last_input,
            incarnation,
            ProcessorBranchSlot::Live(Box::new(task)),
        );
        Self {
            key,
            took,
            told_to_stop,
            may_end: Some(may_end),
        }
    }

    /// Takes what lets the branch end once it was told to stop.
    pub(in crate::runtime) fn take_its_end(&mut self) -> oneshot::Sender<()> {
        self.may_end
            .take()
            .assured("a test lets each branch end once")
    }

    /// Waits until the branch takes a batch, which is its own.
    pub(in crate::runtime) async fn takes_its_batch(&mut self) {
        let took = self
            .took
            .recv()
            .await
            .assured("the branch runs and takes its batch");
        assert_eq!(took.key, self.key, "a branch takes its own batches");
    }
}
