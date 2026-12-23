//! Branch-local input collection and route flush timing for the data plane.
//!
//! Layer: data plane.
//!
//! - **Owns.** Branch-local collected batches, the typed deadline of a buffered branch, the wake
//!   a relay consumer asks for while it holds deadlines in more than one clock coordinate, and
//!   the failures of holding a route's output under its flush policy and releasing it.
//! - **Depends on.** Bound domain clocks, physical deadline capabilities and relay batches.
//! - **Must not know.** Graph planning, connector retries, source-group idle collection or emitters.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{future::pending, time::Duration};

use error_stack::{Report, ResultExt as _};
use futures_util::{StreamExt as _, stream::FuturesUnordered};
use meticulous::OptionExt as _;
#[cfg(test)]
use meticulous::ResultExt as _;
use nervix_connector::physical_time::{PhysicalDeadline, PhysicalDeadlineCapability};
use nervix_models::{RelayName, Timestamp};
use nervix_primitives::sync::CancellationToken;
use thiserror::Error;

use super::{
    DomainClock, DomainExecutionSnapshot, LogicalDeadline, RelayRecordBatch,
    checked_add_duration_to_timestamp,
};
use crate::runtime_ack::AckSet;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RuntimeInputCollectPolicy {
    pub(super) interval: Duration,
    pub(super) max_batch_size: Option<u64>,
}

impl RuntimeInputCollectPolicy {
    pub(super) fn size_boundary_reached(self, pending_bytes: u64) -> bool {
        self.max_batch_size
            .is_some_and(|max_batch_size| pending_bytes >= max_batch_size)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RuntimeFlushPolicy {
    Each {
        interval: Duration,
        max_batch_size: u64,
    },
    Immediate {
        minimum: Duration,
    },
}

impl RuntimeFlushPolicy {
    /// How long after its first batch a buffer flushes at the latest.
    fn delay(self) -> Duration {
        match self {
            Self::Each { interval, .. } => interval,
            Self::Immediate { minimum } => minimum,
        }
    }

    pub(super) fn size_boundary_reached(self, pending_bytes: u64) -> bool {
        match self {
            Self::Each { max_batch_size, .. } => pending_bytes >= max_batch_size,
            Self::Immediate { .. } => false,
        }
    }
}

#[derive(Debug, Error)]
pub(super) enum BranchBufferTimingError {
    #[error("a monotonic deadline is outside the monotonic clock range")]
    PhysicalRange,
    #[error("the domain clock could not reach a branch-buffer deadline")]
    LogicalDeadline,
}

pub(super) type BranchBufferTimingResult<T> = Result<T, Report<BranchBufferTimingError>>;

/// Why a node could not hold one route's output under the route's flush policy, or could not
/// release it to the route's relay. Every node that buffers route output reports these the same
/// way: the node names itself when it reports the failure, and the acknowledgements of the output
/// it held fail with it.
#[derive(Debug, Error)]
pub(super) enum RouteOutputError {
    #[error("could not read the domain clock while buffering output")]
    BufferClock,
    #[error("could not read the domain clock while releasing output")]
    ReleaseClock,
    #[error("could not start the output flush deadline for relay '{relay}'")]
    StartFlushDeadline { relay: RelayName },
    #[error("could not inspect the output flush deadline for relay '{relay}'")]
    InspectFlushDeadline { relay: RelayName },
    #[error("could not wait for an output flush deadline")]
    WaitFlushDeadline,
    #[error("the output route to relay '{relay}' has no flush policy")]
    MissingFlushPolicy { relay: RelayName },
    #[error("failed to concatenate buffered output for relay '{relay}'")]
    Concatenate { relay: RelayName },
    #[error("relay '{relay}' has no parametrized entrypoint on this node")]
    MissingEntrypoint { relay: RelayName },
    #[error("failed to forward output to relay '{relay}'")]
    Forward { relay: RelayName },
}

/// The deadline for one non-empty branch buffer.
///
/// The variants deliberately retain their clock coordinate. Code that waits for buffering may
/// branch on the variant, but cannot obtain an untyped timestamp from it.
#[derive(Debug, Clone)]
pub(super) enum BranchBufferDeadline {
    Logical(LogicalDeadline),
    Physical(PhysicalDeadline),
}

/// A logical deadline together with the bound clock generation that resolves it.
#[derive(Debug, Clone)]
pub(super) struct BoundLogicalDeadline {
    clock: DomainClock,
    due: LogicalDeadline,
}

/// The deadlines one relay consumer waits for outside its relay inputs.
///
/// A consumer can hold deadlines in more than one clock coordinate at the same time: an emitter
/// paces its flush on domain logical time while its retry and acknowledgement keepalive stay on
/// the monotonic clock. The coordinates never compose into a single instant, so the consumer wakes
/// for whichever deadline arrives first. Deadlines within one coordinate do compose, by taking the
/// earliest; a wake belongs to one consumer and therefore to one domain, so comparing two logical
/// deadlines compares two instants of the same domain clock.
#[derive(Debug, Default, Clone)]
pub(super) struct RuntimeWake {
    logical: Option<BoundLogicalDeadline>,
    physical: Option<PhysicalDeadline>,
}

impl RuntimeWake {
    /// The wake of a consumer that has no deadline of its own and waits only for input.
    pub(super) const fn never() -> Self {
        Self {
            logical: None,
            physical: None,
        }
    }

    /// The wake of a consumer whose only deadline is a monotonic maintenance timeout.
    pub(super) fn after(timeout: Duration) -> BranchBufferTimingResult<Self> {
        let deadline = PhysicalDeadlineCapability::operational()
            .after(timeout)
            .change_context(BranchBufferTimingError::PhysicalRange)?;
        Ok(Self::never().with_physical(deadline))
    }

    pub(super) fn with_physical(mut self, deadline: PhysicalDeadline) -> Self {
        self.physical = Some(match self.physical {
            Some(held) => held.min(deadline),
            None => deadline,
        });
        self
    }

    /// Adds the deadline of a buffer the consumer holds, resolved by the consumer's bound clock.
    pub(super) fn with_buffer(self, clock: &DomainClock, deadline: BranchBufferDeadline) -> Self {
        match deadline {
            BranchBufferDeadline::Logical(due) => self.with_logical(clock, due),
            BranchBufferDeadline::Physical(deadline) => self.with_physical(deadline),
        }
    }

    fn with_logical(mut self, clock: &DomainClock, due: LogicalDeadline) -> Self {
        let replaces = match &self.logical {
            Some(held) => due.due_at() < held.due.due_at(),
            None => true,
        };
        if replaces {
            self.logical = Some(BoundLogicalDeadline {
                clock: clock.clone(),
                due,
            });
        }
        self
    }

    /// Reports whether any deadline in the set has already arrived.
    pub(super) fn is_reached(&self) -> BranchBufferTimingResult<bool> {
        if let Some(logical) = &self.logical
            && logical.is_reached()?
        {
            return Ok(true);
        }
        Ok(self
            .physical
            .is_some_and(|deadline| PhysicalDeadlineCapability::operational().is_reached(deadline)))
    }

    /// Waits for the first deadline in the set, or forever when the set is empty.
    pub(super) async fn wait(&self) -> BranchBufferTimingResult<()> {
        match (&self.logical, self.physical) {
            (None, None) => {
                pending::<()>().await;
                Ok(())
            }
            (Some(logical), None) => logical.wait().await,
            (None, Some(physical)) => {
                nervix_primitives::declare_timer!(
                    deadline,
                    "The buffered output is due at this physical deadline",
                    PhysicalDeadlineCapability::operational().wait_until(physical)
                )
                .await;
                Ok(())
            }
            (Some(logical), Some(physical)) => {
                nervix_primitives::select! {
                    result = logical.wait() => result,
                    () = nervix_primitives::declare_timer!(deadline, "The buffered output is due at this physical deadline", PhysicalDeadlineCapability::operational().wait_until(physical)) => Ok(()),
                }
            }
        }
    }
}

impl BoundLogicalDeadline {
    fn is_reached(&self) -> BranchBufferTimingResult<bool> {
        let snapshot = self
            .clock
            .snapshot()
            .change_context(BranchBufferTimingError::LogicalDeadline)?;
        self.clock
            .deadline_reached(&self.due, &snapshot)
            .change_context(BranchBufferTimingError::LogicalDeadline)
    }

    async fn wait(&self) -> BranchBufferTimingResult<()> {
        let cancellation = CancellationToken::new();
        self.clock
            .wait_until(self.due.clone(), &cancellation)
            .await
            .change_context(BranchBufferTimingError::LogicalDeadline)?;
        Ok(())
    }
}

#[derive(Debug, Default, Clone)]
pub(super) struct BranchBufferTimer {
    deadline: Option<BranchBufferDeadline>,
}

impl BranchBufferTimer {
    pub(super) fn arm_logical(
        &mut self,
        clock: &DomainClock,
        snapshot: &DomainExecutionSnapshot,
        interval: Duration,
    ) {
        if self.deadline.is_none() {
            let due_at = checked_add_duration_to_timestamp(snapshot.now(), interval);
            self.deadline = Some(BranchBufferDeadline::Logical(clock.deadline_at(due_at)));
        }
    }

    pub(super) fn arm_flush(
        &mut self,
        policy: RuntimeFlushPolicy,
        clock: &DomainClock,
        snapshot: &DomainExecutionSnapshot,
    ) -> BranchBufferTimingResult<()> {
        if self.deadline.is_some() {
            return Ok(());
        }
        self.deadline = Some(match policy {
            RuntimeFlushPolicy::Each { interval, .. } => {
                let due_at = checked_add_duration_to_timestamp(snapshot.now(), interval);
                BranchBufferDeadline::Logical(clock.deadline_at(due_at))
            }
            RuntimeFlushPolicy::Immediate { minimum } => {
                let physical = PhysicalDeadlineCapability::operational()
                    .after(minimum)
                    .change_context(BranchBufferTimingError::PhysicalRange)?;
                BranchBufferDeadline::Physical(physical)
            }
        });
        Ok(())
    }

    /// Arm the flush a restored branch's buffer had armed before, due at `due_at` in the domain
    /// clock's time, also when that has passed. The domain can have started again at an earlier
    /// time since, so the flush is due no later than one `policy` arms at `snapshot`.
    pub(super) fn resume(
        &mut self,
        policy: RuntimeFlushPolicy,
        clock: &DomainClock,
        snapshot: &DomainExecutionSnapshot,
        due_at: Timestamp,
    ) {
        let latest = checked_add_duration_to_timestamp(snapshot.now(), policy.delay());
        self.deadline = Some(BranchBufferDeadline::Logical(
            clock.deadline_at(due_at.min(latest)),
        ));
    }

    pub(super) fn is_due(
        &self,
        clock: &DomainClock,
        snapshot: &DomainExecutionSnapshot,
    ) -> BranchBufferTimingResult<bool> {
        let Some(deadline) = &self.deadline else {
            return Ok(false);
        };
        match deadline {
            BranchBufferDeadline::Logical(deadline) => clock
                .deadline_reached(deadline, snapshot)
                .change_context(BranchBufferTimingError::LogicalDeadline),
            BranchBufferDeadline::Physical(deadline) => {
                Ok(PhysicalDeadlineCapability::operational().is_reached(*deadline))
            }
        }
    }

    pub(super) const fn is_armed(&self) -> bool {
        self.deadline.is_some()
    }

    pub(super) fn deadline(&self) -> Option<BranchBufferDeadline> {
        self.deadline.clone()
    }

    pub(super) fn clear(&mut self) {
        self.deadline = None;
    }
}

#[derive(Debug)]
pub(super) struct RuntimeInputCollector {
    policy: RuntimeInputCollectPolicy,
    pending: Vec<RelayRecordBatch>,
    pending_bytes: u64,
    timer: BranchBufferTimer,
    /// What the pending batches carry, in the node's line for route and collect buffers, until
    /// the collector flushes them or is dropped with them.
    held: nervix_execution::HeldBytes,
}

impl RuntimeInputCollector {
    /// A collector whose pending batches count in `held`, the node's line for route and collect
    /// buffers.
    pub(super) fn new(
        policy: RuntimeInputCollectPolicy,
        held: &nervix_execution::HeldLine,
    ) -> Self {
        Self {
            policy,
            pending: Vec::new(),
            pending_bytes: 0,
            timer: BranchBufferTimer::default(),
            held: held.hold_shared(0),
        }
    }

    pub(super) fn reconfigure(&mut self, policy: RuntimeInputCollectPolicy) {
        self.policy = policy;
    }

    #[cfg(test)]
    pub(super) const fn policy(&self) -> RuntimeInputCollectPolicy {
        self.policy
    }

    pub(super) fn push(
        &mut self,
        batch: RelayRecordBatch,
        clock: &DomainClock,
        snapshot: &DomainExecutionSnapshot,
    ) -> bool {
        self.timer
            .arm_logical(clock, snapshot, self.policy.interval);
        self.pending_bytes = self
            .pending_bytes
            .checked_add(batch.estimated_bytes())
            .assured("both counts estimate bytes of batches this node already holds in memory");
        // The relay that delivered the batch claimed its buffers; the collector's line counts
        // what it carries for as long as the collector holds it.
        self.held.resize(
            self.held
                .bytes()
                .checked_add(batch.held_bytes())
                .assured("the batches one collector holds in memory fit in u64"),
        );
        self.pending.push(batch);
        self.policy.size_boundary_reached(self.pending_bytes)
    }

    pub(super) fn is_due(
        &self,
        clock: &DomainClock,
        snapshot: &DomainExecutionSnapshot,
    ) -> BranchBufferTimingResult<bool> {
        if self.pending.is_empty() {
            return Ok(false);
        }
        self.timer.is_due(clock, snapshot)
    }

    pub(super) fn deadline(&self) -> Option<BranchBufferDeadline> {
        self.timer.deadline()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    pub(super) fn pending_len(&self) -> usize {
        self.pending.len()
    }

    pub(super) fn merged_acks(&self) -> AckSet {
        AckSet::merged(self.pending.iter().map(RelayRecordBatch::merged_acks))
    }

    pub(super) fn no_ack_pending(&self, reason: &str) {
        for batch in &self.pending {
            batch.merged_acks().no_ack(reason.to_string());
        }
    }

    pub(super) fn take_pending(&mut self) -> Vec<RelayRecordBatch> {
        self.pending_bytes = 0;
        self.held.resize(0);
        self.timer.clear();
        std::mem::take(&mut self.pending)
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(reason = "the caller supplies deadline iteration while this retained \
                               branch task waits on the domain clock")
)]
pub(super) async fn wait_for_branch_buffer_deadlines(
    clock: &DomainClock,
    deadlines: Vec<BranchBufferDeadline>,
) -> BranchBufferTimingResult<()> {
    if deadlines.is_empty() {
        pending::<()>().await;
        return Ok(());
    }
    let mut waits = FuturesUnordered::new();
    for deadline in deadlines {
        waits.push(wait_for_branch_buffer_deadline(clock, deadline));
    }
    waits
        .next()
        .await
        .assured("a non-empty deadline set always contains one wait future")
}

pub(super) async fn wait_for_branch_buffer_deadline(
    clock: &DomainClock,
    deadline: BranchBufferDeadline,
) -> BranchBufferTimingResult<()> {
    match deadline {
        BranchBufferDeadline::Logical(deadline) => {
            let cancellation = CancellationToken::new();
            clock
                .wait_until(deadline, &cancellation)
                .await
                .change_context(BranchBufferTimingError::LogicalDeadline)?;
        }
        BranchBufferDeadline::Physical(deadline) => {
            nervix_primitives::declare_timer!(
                deadline,
                "The buffered output is due at this physical deadline",
                PhysicalDeadlineCapability::operational().wait_until(deadline)
            )
            .await;
        }
    }
    Ok(())
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;
    use crate::runtime::{
        DomainClockLifecycle, domain, test_domain_clock, test_domain_clock_authority,
        unpaced_domain_state,
    };

    #[test]
    fn each_and_immediate_keep_distinct_deadline_coordinates() {
        let clock = test_domain_clock(&domain("buffer_timing"));
        let snapshot = clock
            .snapshot()
            .assured("the fixture installs a running unpaced clock");

        let mut each = BranchBufferTimer::default();
        each.arm_flush(
            RuntimeFlushPolicy::Each {
                interval: Duration::from_secs(1),
                max_batch_size: 10,
            },
            &clock,
            &snapshot,
        )
        .assured("logical deadline construction is infallible");
        assert!(matches!(
            each.deadline(),
            Some(BranchBufferDeadline::Logical(_))
        ));

        let mut immediate = BranchBufferTimer::default();
        immediate
            .arm_flush(
                RuntimeFlushPolicy::Immediate {
                    minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
                },
                &clock,
                &snapshot,
            )
            .assured("the fixture timeout fits the monotonic clock range");
        assert!(matches!(
            immediate.deadline(),
            Some(BranchBufferDeadline::Physical(_))
        ));
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn immediate_starts_once_and_reaches_the_physical_minimum() {
        let clock = test_domain_clock(&domain("immediate_timing"));
        let snapshot = clock
            .snapshot()
            .assured("the fixture installs a running unpaced clock");
        let mut timer = BranchBufferTimer::default();
        timer
            .arm_flush(
                RuntimeFlushPolicy::Immediate {
                    minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
                },
                &clock,
                &snapshot,
            )
            .assured("the fixture timeout fits the monotonic clock range");

        nervix_primitives::time::advance(Duration::from_micros(50)).await;
        timer
            .arm_flush(
                RuntimeFlushPolicy::Immediate {
                    minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
                },
                &clock,
                &snapshot,
            )
            .assured("an armed timer does not schedule a second deadline");
        assert!(
            !timer
                .is_due(&clock, &snapshot)
                .assured("the bound clock remains installed")
        );

        nervix_primitives::time::advance(Duration::from_micros(50)).await;
        assert!(
            timer
                .is_due(&clock, &snapshot)
                .assured("the bound clock remains installed")
        );
        timer.clear();
        assert!(
            !timer
                .is_due(&clock, &snapshot)
                .assured("a cleared timer has no deadline")
        );
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_wake_takes_whichever_coordinate_arrives_first() {
        let clock = test_domain_clock(&domain("wake_timing"));
        let snapshot = clock
            .snapshot()
            .assured("the fixture installs a running unpaced clock");
        let mut logical = BranchBufferTimer::default();
        logical.arm_logical(&clock, &snapshot, Duration::from_secs(3600));
        let deadline = logical
            .deadline()
            .assured("arming a logical timer leaves a deadline");
        let physical = PhysicalDeadlineCapability::operational()
            .after(Duration::from_secs(1))
            .assured("the fixture timeout fits the monotonic clock range");
        let wake = RuntimeWake::never()
            .with_buffer(&clock, deadline)
            .with_physical(physical);

        assert!(
            !wake
                .is_reached()
                .assured("the bound clock remains installed")
        );
        nervix_primitives::time::timeout(Duration::from_secs(2), wake.wait())
            .await
            .assured("the monotonic deadline arrives long before the logical one")
            .assured("the bound clock remains installed");
        assert!(
            wake.is_reached()
                .assured("the bound clock remains installed")
        );
    }

    #[test]
    fn a_wake_reports_a_clock_generation_it_can_no_longer_read() {
        let clock_domain = domain("wake_lifecycle");
        let lifecycle = DomainClockLifecycle::new(clock_domain.clone());
        lifecycle.synchronize(
            &unpaced_domain_state(clock_domain.as_str()),
            &test_domain_clock_authority(),
        );
        let clock = lifecycle
            .bind()
            .assured("the fixture installs an unpaced domain clock");
        let snapshot = clock
            .snapshot()
            .assured("the fixture installs a running unpaced clock");
        let mut timer = BranchBufferTimer::default();
        timer.arm_logical(&clock, &snapshot, Duration::from_secs(1));
        let wake = RuntimeWake::never().with_buffer(
            &clock,
            timer
                .deadline()
                .assured("arming a logical timer leaves a deadline"),
        );

        lifecycle.stop(0);

        assert!(
            wake.is_reached().is_err(),
            "a cadence whose clock is gone is neither due nor silently postponed"
        );
    }

    #[test]
    fn only_each_has_a_size_boundary() {
        assert!(
            RuntimeFlushPolicy::Each {
                interval: Duration::from_secs(1),
                max_batch_size: 8,
            }
            .size_boundary_reached(8)
        );
        assert!(
            !(RuntimeFlushPolicy::Immediate {
                minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum()
            })
            .size_boundary_reached(u64::MAX)
        );
    }
}
