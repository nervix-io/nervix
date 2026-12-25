//! Ordered `REQUIRED WAIT` queue shared by emitters and reingestors.
//!
//! Layer: data plane.
//! - **Owns.** The FIFO queue of batches an emitter or reingestor parks on missing materialized
//!   state, their acknowledgement parking and node-quiesce accounting, and the `MaterializedStateWait`
//!   registration that wakes the task when the front batch's missing state changes.
//! - **Depends on.** `Runtime::resolve_materialized_dependencies`, `MaterializedStateWait`,
//!   `AckRequiredWait`, `NodeQuiesceWorkGuard`, and `NodeDrop`.
//! - **Must not know.** Emitter connectors, reingestor routes, domain stop policies, or scheduling.
//!
//! An emitter or reingestor handles all branches from its relays in one arrival order: when the
//! front batch lacks required materialized state, every batch behind it stays behind it in FIFO
//! order until the front batch resolves. Keeping waiting batches in this queue instead of sleeping
//! inside dependency resolution lets the owning task answer force-flushes, run keepalives and
//! retries, and drain queued batches behind the waiting one while its domain stops everywhere.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "emitters and reingestors resolve and park batches on every input and state wake"
    )
)]

use std::collections::VecDeque;

use ahash::HashMap;
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_models::{MaterializedStateDependency, RelayName, Timestamp};

use super::{
    MaterializedDependencyResolution, MaterializedDomainHandles, NodeDrop, NodeQuiesceWorkGuard,
    RelayRecordBatch, Runtime, materialized_read::MaterializedReadError,
    materialized_wait::MaterializedStateWait,
};
use crate::{
    runtime_ack::{AckRequiredWait, AckSet},
    runtime_schema::RuntimeValue,
};

/// One batch parked behind a missing `REQUIRED WAIT` dependency.
struct ParkedRequiredWaitBatch {
    input_relay: RelayName,
    batch: Option<RelayRecordBatch>,
    required_wait: Option<AckRequiredWait>,
    quiesce_work: Option<NodeQuiesceWorkGuard>,
}

impl ParkedRequiredWaitBatch {
    /// Parks `batch` on required materialized state, keeping its acknowledgements parked and moving
    /// its quiesce work guard from admitted work to parked work without a gap.
    fn park(
        input_relay: RelayName,
        batch: RelayRecordBatch,
        mut quiesce_work: Option<NodeQuiesceWorkGuard>,
    ) -> Self {
        let required_wait = AckRequiredWait::new(batch.acks.iter());
        if let Some(work) = quiesce_work.as_mut() {
            work.park_for_required_materialized_state();
        }
        Self {
            input_relay,
            batch: Some(batch),
            required_wait: Some(required_wait),
            quiesce_work,
        }
    }

    fn branch_key(&self) -> &Option<super::BranchKey> {
        let batch = self
            .batch
            .as_ref()
            .assured("a parked entry holds its batch until it leaves the queue");
        &batch.key
    }

    /// Resumes `quiesce_work` to admitted work before dropping the acknowledgement park guard, so a
    /// stop or handoff drain never observes a gap between parked and admitted work.
    fn unpark(mut self) -> (RelayName, RelayRecordBatch, Option<NodeQuiesceWorkGuard>) {
        if let Some(work) = self.quiesce_work.as_mut() {
            work.resume_from_required_materialized_state();
        }
        drop(self.required_wait.take());
        let batch = self
            .batch
            .take()
            .assured("a parked entry holds its batch until it leaves the queue");
        (self.input_relay.clone(), batch, self.quiesce_work.take())
    }

    /// Releases every share of the parked batch as done when its owning entity is dropped.
    fn release_for_drop(mut self, node_drop: &mut NodeDrop) {
        drop(self.required_wait.take());
        let batch = self
            .batch
            .take()
            .assured("a parked entry holds its batch until it leaves the queue");
        node_drop.release_shares(&batch.acks);
    }
}

impl Drop for ParkedRequiredWaitBatch {
    fn drop(&mut self) {
        if let Some(batch) = &self.batch {
            let reason = format!(
                "node stopped while waiting for required materialized state at relay '{}'",
                self.input_relay
            );
            for ack in &batch.acks {
                ack.no_ack(reason.clone());
            }
        }
        drop(self.required_wait.take());
    }
}

/// Outcome of resolving one arrived batch or the front batch of a [`RequiredWaitQueue`].
pub(in crate::runtime) enum RequiredWaitResolution {
    /// Every materialized dependency resolved; the caller owns the unparked batch, values,
    /// execution timestamp, and resumed quiesce guard.
    Ready {
        input_relay: RelayName,
        batch: RelayRecordBatch,
        values: HashMap<String, RuntimeValue>,
        execution_now: Timestamp,
        work: Option<NodeQuiesceWorkGuard>,
    },
    /// The batch was skipped by `REQUIRED SKIP` or refused during a terminal drain; its
    /// acknowledgements are already resolved.
    Finished,
    /// The batch is parked in the queue and `wait` covers the inputs its front batch's last read
    /// consulted.
    Waiting,
    /// The queue holds no parked batches.
    Empty,
    /// Dependency resolution failed; the caller reports the error for `error_acks`.
    Failed {
        error: Report<MaterializedReadError>,
        error_acks: Vec<AckSet>,
    },
}

/// Ordered queue of batches waiting on `REQUIRED WAIT` materialized state.
#[derive(Default)]
pub(in crate::runtime) struct RequiredWaitQueue {
    batches: VecDeque<ParkedRequiredWaitBatch>,
    wait: Option<MaterializedStateWait>,
}

impl RequiredWaitQueue {
    pub(in crate::runtime) fn is_empty(&self) -> bool {
        self.batches.is_empty()
    }

    pub(in crate::runtime) fn len(&self) -> usize {
        self.batches.len()
    }

    /// Releases every parked batch as done for a drop of the owning emitter or reingestor.
    pub(in crate::runtime) fn release_for_drop(&mut self, node_drop: &mut NodeDrop) {
        self.wait = None;
        while let Some(parked) = self.batches.pop_front() {
            parked.release_for_drop(node_drop);
        }
    }

    /// Resolves when one of the inputs the front batch's last read consulted changes, or pends
    /// forever when no batch is waiting.
    pub(in crate::runtime) async fn until_ready(&mut self) {
        match self.wait.as_mut() {
            Some(registered) => {
                registered.changed().await;
                registered.arm();
            }
            None => std::future::pending().await,
        }
    }

    /// Resolves a newly arrived `batch`, or parks it in arrival order behind any already-waiting
    /// batch (or on a missing `REQUIRED WAIT` dependency).
    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime) async fn resolve_arrived(
        &mut self,
        runtime: &Runtime,
        handles: MaterializedDomainHandles<'_>,
        input_relay: RelayName,
        dependencies: &[MaterializedStateDependency],
        batch: RelayRecordBatch,
        wait_for_required_state: bool,
        quiesce_work: Option<NodeQuiesceWorkGuard>,
    ) -> RequiredWaitResolution {
        if !self.batches.is_empty() {
            if !wait_for_required_state {
                refuse_stopped_wait(&input_relay, &batch);
                return RequiredWaitResolution::Finished;
            }
            self.batches.push_back(ParkedRequiredWaitBatch::park(
                input_relay,
                batch,
                quiesce_work,
            ));
            return RequiredWaitResolution::Waiting;
        }

        let MaterializedDomainHandles {
            routing,
            domain_clock,
            domain,
        } = handles;
        loop {
            nervix_primitives::task::consume_budget().await;
            let execution_now = match read_execution_now(domain_clock, domain, &batch.key) {
                Ok(now) => now,
                Err(error) => {
                    self.wait = None;
                    return RequiredWaitResolution::Failed {
                        error,
                        error_acks: batch.acks,
                    };
                }
            };
            let snapshot = nervix_primitives::sync::StdArc::clone(routing.load());
            let resolution = runtime
                .resolve_materialized_dependencies(
                    &snapshot,
                    domain,
                    &batch.key,
                    dependencies,
                    execution_now,
                )
                .await;
            match resolution {
                Ok(MaterializedDependencyResolution::Ready(values)) => {
                    self.wait = None;
                    return RequiredWaitResolution::Ready {
                        input_relay,
                        batch,
                        values,
                        execution_now,
                        work: quiesce_work,
                    };
                }
                Ok(MaterializedDependencyResolution::Skip) => {
                    self.wait = None;
                    ack_skipped(&batch);
                    return RequiredWaitResolution::Finished;
                }
                Err(error) => {
                    self.wait = None;
                    return RequiredWaitResolution::Failed {
                        error,
                        error_acks: batch.acks,
                    };
                }
                Ok(MaterializedDependencyResolution::Wait) => {
                    if !wait_for_required_state {
                        self.wait = None;
                        refuse_stopped_wait(&input_relay, &batch);
                        return RequiredWaitResolution::Finished;
                    }
                    let scope = runtime.materialized_wait_scope(
                        &snapshot,
                        domain,
                        &batch.key,
                        dependencies,
                    );
                    if MaterializedStateWait::covering(&mut self.wait, runtime, domain, scope)
                        .is_none()
                    {
                        continue;
                    }
                    self.batches.push_back(ParkedRequiredWaitBatch::park(
                        input_relay,
                        batch,
                        quiesce_work,
                    ));
                    return RequiredWaitResolution::Waiting;
                }
            }
        }
    }

    /// Checks whether the front parked batch can now proceed, without unparking it while its
    /// required state is still absent.
    pub(in crate::runtime) async fn resolve_front(
        &mut self,
        runtime: &Runtime,
        handles: MaterializedDomainHandles<'_>,
        dependencies: &[MaterializedStateDependency],
    ) -> RequiredWaitResolution {
        let MaterializedDomainHandles {
            routing,
            domain_clock,
            domain,
        } = handles;
        loop {
            nervix_primitives::task::consume_budget().await;
            let Some(front) = self.batches.front() else {
                self.wait = None;
                return RequiredWaitResolution::Empty;
            };
            let branch_key = front.branch_key().clone();
            let execution_now = match read_execution_now(domain_clock, domain, &branch_key) {
                Ok(now) => now,
                Err(error) => {
                    let (_, batch, _work) = self.pop_front_unparked();
                    return RequiredWaitResolution::Failed {
                        error,
                        error_acks: batch.acks,
                    };
                }
            };
            let snapshot = nervix_primitives::sync::StdArc::clone(routing.load());
            let resolution = runtime
                .resolve_materialized_dependencies(
                    &snapshot,
                    domain,
                    &branch_key,
                    dependencies,
                    execution_now,
                )
                .await;
            match resolution {
                Ok(MaterializedDependencyResolution::Ready(values)) => {
                    let (input_relay, batch, work) = self.pop_front_unparked();
                    return RequiredWaitResolution::Ready {
                        input_relay,
                        batch,
                        values,
                        execution_now,
                        work,
                    };
                }
                Ok(MaterializedDependencyResolution::Skip) => {
                    let (_, batch, _work) = self.pop_front_unparked();
                    ack_skipped(&batch);
                    return RequiredWaitResolution::Finished;
                }
                Err(error) => {
                    let (_, batch, _work) = self.pop_front_unparked();
                    return RequiredWaitResolution::Failed {
                        error,
                        error_acks: batch.acks,
                    };
                }
                Ok(MaterializedDependencyResolution::Wait) => {
                    let scope = runtime.materialized_wait_scope(
                        &snapshot,
                        domain,
                        &branch_key,
                        dependencies,
                    );
                    if MaterializedStateWait::covering(&mut self.wait, runtime, domain, scope)
                        .is_none()
                    {
                        continue;
                    }
                    return RequiredWaitResolution::Waiting;
                }
            }
        }
    }

    fn pop_front_unparked(
        &mut self,
    ) -> (RelayName, RelayRecordBatch, Option<NodeQuiesceWorkGuard>) {
        let front = self
            .batches
            .pop_front()
            .verified("resolve_front checks that the queue is non-empty before popping");
        if self.batches.is_empty() {
            self.wait = None;
        }
        front.unpark()
    }
}

fn read_execution_now(
    domain_clock: &super::DomainClock,
    domain: &nervix_models::DomainName,
    branch: &Option<super::BranchKey>,
) -> error_stack::Result<Timestamp, MaterializedReadError> {
    let snapshot = domain_clock
        .snapshot()
        .change_context(MaterializedReadError::DomainClock {
            domain: domain.clone(),
            branch: branch.clone(),
        })?;
    Ok(snapshot.now())
}

fn ack_skipped(batch: &RelayRecordBatch) {
    for ack in batch.acks.iter() {
        ack.ack_success();
    }
}

fn refuse_stopped_wait(input_relay: &RelayName, batch: &RelayRecordBatch) {
    let reason = format!(
        "node stopped while waiting for required materialized state at relay '{input_relay}'"
    );
    for ack in batch.acks.iter() {
        ack.no_ack(reason.clone());
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;
    use crate::runtime::test_fixtures::named;

    #[test]
    fn default_queue_is_empty() {
        let queue = RequiredWaitQueue::default();
        assert!(queue.is_empty());
        assert_eq!(queue.len(), 0);
        let _ = named::<RelayName>("orders");
    }
}
