//! Supervision of committed runtime installation after node startup.
//!
//! Layer: control plane.
//!
//! - **Owns.** One background installation attempt, its committed-update wakeups, which failures it
//!   tries again before the next commit, and cancellation of the wait between attempts.
//! - **Depends on.** Governed watch channels, time and cancellation, and typed runtime reports.
//! - **Must not know.** Graph construction, connectors, scheduling policy, or persisted Models.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{future::Future, time::Duration};

use nervix_consensus::{Observer, RaftTopologyWatcher};
use nervix_primitives::sync::{CancellationToken, watch};
use tracing::warn;

use crate::{
    cluster::{ClusterHandle, ClusterStateWatcher},
    runtime::RuntimeError,
};

struct RetryInputs<'a> {
    topology: RaftTopologyWatcher,
    availability: ClusterStateWatcher<'a>,
    resources: watch::Receiver<u64>,
}

impl<'a> RetryInputs<'a> {
    async fn subscribe(consensus: &Observer, cluster: &'a ClusterHandle) -> Self {
        Self {
            topology: consensus.subscribe_topology(),
            availability: cluster.subscribe_state_changes().await,
            resources: consensus.subscribe_resources(),
        }
    }

    async fn changed(&mut self, cause: &RuntimeError) -> bool {
        if matches!(
            cause,
            RuntimeError::RuntimeRevisionPreparation { .. }
                | RuntimeError::RuntimeRevisionReadiness { .. }
                | RuntimeError::RuntimeRevisionFailed { .. }
        ) {
            return nervix_primitives::select! {
                changed = self.topology.changed() => changed,
                () = self.availability.wait_for_change_or_next_unavailability() => true,
            };
        }
        if matches!(
            cause,
            RuntimeError::ApplyRevision { .. } | RuntimeError::StartIngestors { .. }
        ) {
            // A revision's local execution can need files that another node is still
            // replicating. The resource watch publishes replica readiness as well as catalog
            // changes.
            return self.resources.changed().await.is_ok();
        }
        std::future::pending().await
    }
}

/// Whether trying the same committed revision again can end differently than `cause` did.
///
/// A revision whose graphs do not build is refused again however often this node tries it, because
/// the build reads only what the revision committed. Only a newer revision changes that, and it
/// wakes the supervisor itself.
fn can_clear_without_a_commit(cause: &RuntimeError) -> bool {
    !matches!(cause, RuntimeError::InstallRegistryView { .. })
}

/// The single node-local supervisor of committed runtime installation.
pub(in crate::application) struct RuntimeReconciliation {
    retry_interval: Duration,
    schedules: watch::Receiver<u64>,
    domains: watch::Receiver<u64>,
    placements: watch::Receiver<u64>,
    shutdown: CancellationToken,
}

impl RuntimeReconciliation {
    pub(in crate::application) fn new(
        schedules: watch::Receiver<u64>,
        domains: watch::Receiver<u64>,
        placements: watch::Receiver<u64>,
        shutdown: CancellationToken,
        retry_interval: Duration,
    ) -> Self {
        Self {
            retry_interval,
            schedules,
            domains,
            placements,
            shutdown,
        }
    }

    /// Applies current admitted state initially and after a schedule, domain or placement change.
    /// The caller reads committed inputs afresh and owns cancellation during an installation. Each
    /// attempt takes and returns its local observation state, including after a refusal. A failure
    /// is tried again after the retry interval and logged when it differs from the one before it.
    /// A revision whose graphs do not build waits for the next one instead, and the runtime
    /// admission logs why it does not.
    pub(in crate::application) async fn run<State, Apply, Applying>(
        mut self,
        inputs: Option<(&Observer, &ClusterHandle)>,
        mut state: State,
        mut apply: Apply,
    ) where
        Apply: FnMut(State) -> Applying,
        Applying: Future<Output = (State, error_stack::Result<(), RuntimeError>)>,
    {
        // The failure logged last, until an attempt succeeds.
        let mut logged: Option<String> = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.shutdown.is_cancelled() {
                return;
            }
            let mut retry_inputs = match inputs {
                Some((consensus, cluster)) => {
                    Some(RetryInputs::subscribe(consensus, cluster).await)
                }
                None => None,
            };
            // Consume only updates already visible before this attempt. An update arriving while
            // application is pending must still wake the next attempt, even if this one succeeds.
            drop(self.schedules.borrow_and_update());
            drop(self.domains.borrow_and_update());
            drop(self.placements.borrow_and_update());
            let (updated_state, outcome) = apply(state).await;
            state = updated_state;
            let refusal = outcome.err();
            let mut retries = false;
            match &refusal {
                Some(error) if can_clear_without_a_commit(error.current_context()) => {
                    retries = true;
                    let failure = format!("{error:#}");
                    if logged.as_ref() != Some(&failure) {
                        warn!(
                            error = %failure,
                            "failed to install committed runtime state; retrying"
                        );
                        logged = Some(failure);
                    }
                }
                Some(_) => {}
                None => logged = None,
            }
            nervix_primitives::select! {
                biased;
                _ = self.shutdown.cancelled() => return,
                changed = self.schedules.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
                changed = self.domains.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
                changed = self.placements.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
                changed = async {
                    match (retry_inputs.as_mut(), refusal.as_ref()) {
                        (Some(inputs), Some(error)) => inputs.changed(error.current_context()).await,
                        _ => std::future::pending().await,
                    }
                } => {
                    if !changed {
                        return;
                    }
                }
                _ = nervix_primitives::declare_timer!(retry, "Retry a failed local installation; peer preparation still uses the existing retry until it publishes progress", setting = "control-plane-runtime-state-retry-interval" => nervix_primitives::time::sleep(self.retry_interval)), if retries => {}
            }
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::time::Duration;

    use error_stack::Report;
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_primitives::{
        sync::{mpsc, oneshot},
        time::{Instant, advance},
    };

    use super::*;

    fn refused() -> error_stack::Result<(), RuntimeError> {
        Err(Report::new(RuntimeError::ApplyRevision {
            node: nervix_models::ClusterNodeName::parse("node-1")
                .assured("the test node name is valid"),
            revision: 1,
        }))
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn failure_retries_on_the_admission_cadence_and_success_waits_for_an_update() {
        let (_schedules, schedule_rx) = watch::channel(0);
        let (_domains, domain_rx) = watch::channel(0);
        let (_placements, placement_rx) = watch::channel(0);
        let shutdown = CancellationToken::new();
        let task_shutdown = shutdown.clone();
        let (attempts, mut observed) = mpsc::channel(4);
        let task = nervix_primitives::task::spawn(async move {
            RuntimeReconciliation::new(
                schedule_rx,
                domain_rx,
                placement_rx,
                task_shutdown,
                nervix_models::NodeOperationalCapabilities::default()
                    .control_plane
                    .runtime_state_retry_interval(),
            )
            .run(None, 0_u8, move |count| {
                let attempts = attempts.clone();
                async move {
                    let count = count.checked_add(1).assured(
                        "the four-slot observer and bounded test reads keep the counter below \
                         u8::MAX",
                    );
                    attempts.send(count).await.assured(
                        "the test retains the observation receiver until the supervisor joins",
                    );
                    (count, if count == 1 { refused() } else { Ok(()) })
                }
            })
            .await;
        });

        assert_eq!(observed.recv().await, Some(1));
        let before_retry = nervix_models::NodeOperationalCapabilities::default()
            .control_plane
            .runtime_state_retry_interval()
            .checked_sub(Duration::from_millis(1))
            .assured("the 500 ms retry cadence exceeds the 1 ms test boundary");
        advance(before_retry).await;
        nervix_primitives::task::yield_now().await;
        assert!(observed.try_recv().is_err());
        advance(Duration::from_millis(1)).await;
        assert_eq!(observed.recv().await, Some(2));
        advance(Duration::from_secs(10)).await;
        nervix_primitives::task::yield_now().await;
        assert!(observed.try_recv().is_err());
        shutdown.cancel();
        task.await
            .assured("the controlled callbacks only use channel endpoints retained by this test");
    }

    /// The build of a revision's graphs reads only what the revision committed, so a revision that
    /// does not build is tried once and then waits, however long, for the next commit.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_revision_that_does_not_build_is_tried_again_only_after_the_next_commit() {
        let (schedules, schedule_rx) = watch::channel(0);
        let (_domains, domain_rx) = watch::channel(0);
        let (_placements, placement_rx) = watch::channel(0);
        let shutdown = CancellationToken::new();
        let task_shutdown = shutdown.clone();
        let (attempts, mut observed) = mpsc::channel(4);
        let task = nervix_primitives::task::spawn(async move {
            RuntimeReconciliation::new(
                schedule_rx,
                domain_rx,
                placement_rx,
                task_shutdown,
                nervix_models::NodeOperationalCapabilities::default()
                    .control_plane
                    .runtime_state_retry_interval(),
            )
            .run(None, (), move |()| {
                let attempts = attempts.clone();
                async move {
                    attempts.send(()).await.assured(
                        "the test retains the observation receiver until the supervisor joins",
                    );
                    (
                        (),
                        Err(Report::new(RuntimeError::InstallRegistryView {
                            revision: 1,
                        })),
                    )
                }
            })
            .await;
        });

        assert_eq!(observed.recv().await, Some(()));
        advance(Duration::from_secs(60)).await;
        nervix_primitives::task::yield_now().await;
        assert!(
            observed.try_recv().is_err(),
            "the supervisor tried a revision that does not build again without a commit"
        );
        schedules
            .send(1)
            .assured("the supervisor retains its schedule receiver until shutdown");
        assert_eq!(observed.recv().await, Some(()));
        shutdown.cancel();
        task.await
            .assured("the controlled callbacks only use channel endpoints retained by this test");
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn schedule_domain_and_placement_updates_preempt_the_retry_with_current_inputs() {
        let (schedules, schedule_rx) = watch::channel(0);
        let (domains, domain_rx) = watch::channel(0);
        let (placements, placement_rx) = watch::channel(0);
        let current_schedule = schedule_rx.clone();
        let current_domain = domain_rx.clone();
        let current_placement = placement_rx.clone();
        let shutdown = CancellationToken::new();
        let task_shutdown = shutdown.clone();
        let (attempts, mut observed) = mpsc::channel(4);
        let started = Instant::now();
        let task = nervix_primitives::task::spawn(async move {
            RuntimeReconciliation::new(
                schedule_rx,
                domain_rx,
                placement_rx,
                task_shutdown,
                nervix_models::NodeOperationalCapabilities::default()
                    .control_plane
                    .runtime_state_retry_interval(),
            )
            .run(None, (), move |()| {
                let inputs = (
                    *current_schedule.borrow(),
                    *current_domain.borrow(),
                    *current_placement.borrow(),
                );
                let attempts = attempts.clone();
                async move {
                    attempts.send(inputs).await.assured(
                        "the test retains the observation receiver until the supervisor joins",
                    );
                    ((), refused())
                }
            })
            .await;
        });

        assert_eq!(observed.recv().await, Some((0, 0, 0)));
        schedules
            .send(1)
            .assured("the supervisor and callback retain schedule receivers until shutdown");
        assert_eq!(observed.recv().await, Some((1, 0, 0)));
        domains
            .send(2)
            .assured("the supervisor and callback retain domain receivers until shutdown");
        assert_eq!(observed.recv().await, Some((1, 2, 0)));
        placements
            .send(3)
            .assured("the supervisor and callback retain placement receivers until shutdown");
        assert_eq!(observed.recv().await, Some((1, 2, 3)));
        assert_eq!(started.elapsed(), Duration::ZERO);
        shutdown.cancel();
        task.await
            .assured("the controlled callbacks only use channel endpoints retained by this test");
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn updates_during_an_installation_are_not_lost_when_it_succeeds() {
        let (schedules, schedule_rx) = watch::channel(0);
        let (domains, domain_rx) = watch::channel(0);
        let (placements, placement_rx) = watch::channel(0);
        let current_schedule = schedule_rx.clone();
        let current_domain = domain_rx.clone();
        let current_placement = placement_rx.clone();
        let shutdown = CancellationToken::new();
        let task_shutdown = shutdown.clone();
        let (attempts, mut observed) = mpsc::channel(4);
        let (release, released) = oneshot::channel();
        let started = Instant::now();
        let task = nervix_primitives::task::spawn(async move {
            let mut released = Some(released);
            RuntimeReconciliation::new(
                schedule_rx,
                domain_rx,
                placement_rx,
                task_shutdown,
                nervix_models::NodeOperationalCapabilities::default()
                    .control_plane
                    .runtime_state_retry_interval(),
            )
            .run(None, (), move |()| {
                let inputs = (
                    *current_schedule.borrow(),
                    *current_domain.borrow(),
                    *current_placement.borrow(),
                );
                let attempts = attempts.clone();
                let released = released.take();
                async move {
                    attempts.send(inputs).await.assured(
                        "the test retains the observation receiver until the supervisor joins",
                    );
                    if let Some(released) = released {
                        released
                            .await
                            .assured("the test sends the release before dropping its sender");
                    }
                    ((), Ok(()))
                }
            })
            .await;
        });

        assert_eq!(observed.recv().await, Some((0, 0, 0)));
        schedules
            .send(1)
            .assured("the supervisor and callback retain schedule receivers until shutdown");
        domains
            .send(2)
            .assured("the supervisor and callback retain domain receivers until shutdown");
        placements
            .send(3)
            .assured("the supervisor and callback retain placement receivers until shutdown");
        release
            .send(())
            .assured("the first installation retains its release receiver until this send");
        assert_eq!(observed.recv().await, Some((1, 2, 3)));
        assert_eq!(started.elapsed(), Duration::ZERO);
        nervix_primitives::task::yield_now().await;
        assert!(observed.try_recv().is_err());
        shutdown.cancel();
        task.await
            .assured("the controlled callbacks only use channel endpoints retained by this test");
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn shutdown_ends_a_failed_attempts_wait_without_another_attempt() {
        let (_schedules, schedule_rx) = watch::channel(0);
        let (_domains, domain_rx) = watch::channel(0);
        let (_placements, placement_rx) = watch::channel(0);
        let shutdown = CancellationToken::new();
        let task_shutdown = shutdown.clone();
        let (attempts, mut observed) = mpsc::channel(4);
        let started = Instant::now();
        let task = nervix_primitives::task::spawn(async move {
            RuntimeReconciliation::new(
                schedule_rx,
                domain_rx,
                placement_rx,
                task_shutdown,
                nervix_models::NodeOperationalCapabilities::default()
                    .control_plane
                    .runtime_state_retry_interval(),
            )
            .run(None, (), move |()| {
                let attempts = attempts.clone();
                async move {
                    attempts.send(()).await.assured(
                        "the test retains the observation receiver until the supervisor joins",
                    );
                    ((), refused())
                }
            })
            .await;
        });

        assert_eq!(observed.recv().await, Some(()));
        shutdown.cancel();
        task.await
            .assured("the controlled callbacks only use channel endpoints retained by this test");
        assert_eq!(observed.recv().await, None);
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn closed_committed_inputs_end_the_supervisor() {
        for close_input in 0..3 {
            nervix_primitives::task::consume_budget().await;
            let (schedules, schedule_rx) = watch::channel(0);
            let (domains, domain_rx) = watch::channel(0);
            let (placements, placement_rx) = watch::channel(0);
            let shutdown = CancellationToken::new();
            let task = nervix_primitives::task::spawn(async move {
                RuntimeReconciliation::new(
                    schedule_rx,
                    domain_rx,
                    placement_rx,
                    shutdown,
                    nervix_models::NodeOperationalCapabilities::default()
                        .control_plane
                        .runtime_state_retry_interval(),
                )
                .run(None, (), |()| async { ((), Ok(())) })
                .await;
            });
            match close_input {
                0 => drop(schedules),
                1 => drop(domains),
                _ => drop(placements),
            }
            task.await.assured(
                "the controlled callbacks only use channel endpoints retained by this test",
            );
        }
    }
}
