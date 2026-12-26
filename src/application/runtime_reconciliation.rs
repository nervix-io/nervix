//! Supervision of committed runtime installation after node startup.
//!
//! Layer: control plane.
//!
//! - **Owns.** One background installation attempt, its committed-update wakeups, what a failed
//!   attempt waits for before the next one, and cancellation of the wait between attempts.
//! - **Depends on.** Governed watch channels, time and cancellation, typed runtime reports, and the
//!   completion barrier that follows the other nodes' progress.
//! - **Must not know.** Graph construction, connectors, scheduling policy, or persisted Models.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{future::Future, time::Duration};

use nervix_consensus::Observer;
use nervix_primitives::sync::{CancellationToken, watch};
use tracing::warn;

use super::completion::{
    BarrierNode,
    observation::{ObservedAvailability, ObservedLeadership},
};
use crate::runtime::RuntimeError;

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;

/// Whether trying the same committed revision again can end differently than `cause` did.
///
/// A revision whose graphs do not build is refused again however often this node tries it, because
/// the build reads only what the revision committed. Only a newer commit changes that, and it wakes
/// the supervisor itself.
fn can_clear_without_a_commit(cause: &RuntimeError) -> bool {
    !matches!(cause, RuntimeError::InstallRegistryView { .. })
}

/// What a failed attempt waits for before the next one, beside a newer commit.
struct Retry {
    /// Which files each node holds, which this node's part of a revision can need.
    resources: watch::Receiver<u64>,
    interval: Duration,
}

impl Retry {
    /// Resolves once another attempt can end differently than `cause` did, or with `false` once
    /// consensus no longer publishes the resources.
    async fn due<L, A>(&mut self, cause: &RuntimeError, barrier_node: BarrierNode<'_, L, A>) -> bool
    where
        L: ObservedLeadership,
        A: ObservedAvailability,
    {
        if !can_clear_without_a_commit(cause) {
            return std::future::pending().await;
        }
        let needs_files = match cause {
            // This node did its part of the revision, so another attempt changes nothing before
            // the others did theirs. Their progress announces that, and no timer is needed.
            RuntimeError::RuntimeRevisionPreparation { revision, .. }
            | RuntimeError::RuntimeRevisionReadiness { revision, .. }
            | RuntimeError::RuntimeRevisionFailed { revision, .. } => {
                barrier_node
                    .wait_until_runtime_revision_can_advance(*revision)
                    .await;
                return true;
            }
            // A revision's local execution can need files that another node is still
            // replicating. The resource watch publishes replica readiness as well as catalog
            // changes.
            RuntimeError::ApplyRevision { .. } | RuntimeError::StartIngestors { .. } => true,
            _ => false,
        };
        nervix_primitives::select! {
            biased;
            changed = self.resources.changed(), if needs_files => changed.is_ok(),
            _ = nervix_primitives::declare_timer!(retry, "Retry a failed local installation, whose recovery nothing else announces", setting = "control-plane-runtime-state-retry-interval" => nervix_primitives::time::sleep(self.interval)) => true,
        }
    }
}

/// The single node-local supervisor of committed runtime installation.
pub(in crate::application) struct RuntimeReconciliation {
    schedules: watch::Receiver<u64>,
    domains: watch::Receiver<u64>,
    placements: watch::Receiver<u64>,
    retry: Retry,
    shutdown: CancellationToken,
}

impl RuntimeReconciliation {
    /// The supervisor of the node `consensus` observes the committed state on. An installation
    /// that fails on this node is tried again after `retry_interval`.
    pub(in crate::application) fn new(
        consensus: &Observer,
        shutdown: CancellationToken,
        retry_interval: Duration,
    ) -> Self {
        Self {
            schedules: consensus.subscribe_schedule(),
            domains: consensus.subscribe_domains(),
            placements: consensus.subscribe_placement_inputs(),
            retry: Retry {
                resources: consensus.subscribe_resources(),
                interval: retry_interval,
            },
            shutdown,
        }
    }

    /// Applies current admitted state initially and after a schedule, domain or placement change.
    /// The caller reads committed inputs afresh and owns cancellation during an installation. Each
    /// attempt takes and returns its local observation state, including after a refusal. After an
    /// attempt that failed on this node, the next one starts at the retry interval. After one that
    /// failed on another node, it starts once `barrier_node` shows that the revision can go on.
    /// After one whose graphs do not build, only the next commit starts another. A failure is
    /// logged when it differs from the one before it, and the runtime admission logs why graphs do
    /// not build.
    pub(in crate::application) async fn run<L, A, State, Apply, Applying>(
        mut self,
        barrier_node: BarrierNode<'_, L, A>,
        mut state: State,
        mut apply: Apply,
    ) where
        L: ObservedLeadership,
        A: ObservedAvailability,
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
            // Consume only updates already visible before this attempt. An update arriving while
            // application is pending must still wake the next attempt, even if this one succeeds.
            drop(self.schedules.borrow_and_update());
            drop(self.domains.borrow_and_update());
            drop(self.placements.borrow_and_update());
            drop(self.retry.resources.borrow_and_update());
            let (updated_state, outcome) = apply(state).await;
            state = updated_state;
            let refusal = outcome.err();
            match &refusal {
                Some(error) if can_clear_without_a_commit(error.current_context()) => {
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
                published = async {
                    match &refusal {
                        Some(error) => self.retry.due(error.current_context(), barrier_node).await,
                        None => std::future::pending().await,
                    }
                } => {
                    if !published {
                        return;
                    }
                }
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
    use std::{collections::BTreeSet, time::Duration};

    use error_stack::Report;
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_interconnect::{ApplicationProgress, ApplicationProgressPhase};
    use nervix_models::ClusterNodeIdentity;
    use nervix_primitives::{
        sync::{Arc, mpsc, oneshot},
        time::{Instant, advance},
    };

    use super::*;
    use crate::application::completion::{
        ApplicationRevisionParticipants, ApplicationRevisionPhase,
        model::{
            ChangingAvailability, ModelAvailability, ModelNode, REVISION, failed, identity,
            prepared, tenure,
        },
        wait_for_application_revision,
    };

    /// How long an attempt waits for the other nodes at its barriers.
    const ATTEMPT_BUDGET: Duration = Duration::from_secs(15);

    /// Far beyond every retry interval and every attempt's budget.
    const LONG_AFTER: Duration = Duration::from_secs(3_600);

    /// How many times a test yields so that a supervisor with an attempt to begin gets to run.
    const SETTLING_YIELDS: usize = 200;

    async fn settle() {
        for _ in 0..SETTLING_YIELDS {
            nervix_primitives::task::yield_now().await;
        }
    }

    fn retry_interval() -> Duration {
        nervix_models::NodeOperationalCapabilities::default()
            .control_plane
            .runtime_state_retry_interval()
    }

    /// The committed inputs one supervisor follows, as its test publishes them.
    pub(super) struct Inputs {
        pub(super) schedules: watch::Sender<u64>,
        pub(super) domains: watch::Sender<u64>,
        pub(super) placements: watch::Sender<u64>,
        pub(super) resources: watch::Sender<u64>,
        pub(super) shutdown: CancellationToken,
    }

    impl Inputs {
        pub(super) fn new() -> Self {
            let (schedules, _) = watch::channel(0);
            let (domains, _) = watch::channel(0);
            let (placements, _) = watch::channel(0);
            let (resources, _) = watch::channel(0);
            Self {
                schedules,
                domains,
                placements,
                resources,
                shutdown: CancellationToken::new(),
            }
        }

        /// A supervisor that follows these inputs at the default retry interval.
        pub(super) fn supervisor(&self) -> RuntimeReconciliation {
            RuntimeReconciliation {
                schedules: self.schedules.subscribe(),
                domains: self.domains.subscribe(),
                placements: self.placements.subscribe(),
                retry: Retry {
                    resources: self.resources.subscribe(),
                    interval: retry_interval(),
                },
                shutdown: self.shutdown.clone(),
            }
        }
    }

    /// A node with no other node beside it, whose attempts fail or succeed on their own.
    fn lone_node() -> ModelNode {
        ModelNode::leading(
            identity("node-1", 1),
            ModelAvailability::new(BTreeSet::new()),
        )
    }

    fn refused() -> error_stack::Result<(), RuntimeError> {
        Err(Report::new(RuntimeError::ApplyRevision {
            node: nervix_models::ClusterNodeName::parse("node-1")
                .assured("the test node name is valid"),
            revision: 1,
        }))
    }

    /// One attempt of `node` to apply `REVISION`, over the production barriers in the order an
    /// application runs them: the node prepares the revision, waits until every live node did,
    /// makes it ready and waits again.
    pub(super) async fn attempt<A: ObservedAvailability>(
        node: &ModelNode<A>,
    ) -> error_stack::Result<(), RuntimeError> {
        let deadline = Instant::now()
            .checked_add(ATTEMPT_BUDGET)
            .assured("the attempt's budget from now is a representable instant");
        node.progress.record_runtime_prepared(REVISION, None);
        wait_for_application_revision(
            node.barrier(),
            REVISION,
            ApplicationRevisionPhase::RuntimePrepared,
            ApplicationRevisionParticipants::EveryLiveNode,
            deadline,
        )
        .await
        .map_err(|incomplete| incomplete.preparation_error(REVISION))?;
        node.progress
            .advance(ApplicationProgressPhase::RuntimeReady, REVISION);
        wait_for_application_revision(
            node.barrier(),
            REVISION,
            ApplicationRevisionPhase::RuntimeReady,
            ApplicationRevisionParticipants::EveryLiveNode,
            deadline,
        )
        .await
        .map_err(|incomplete| incomplete.readiness_error(REVISION))
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn failure_retries_on_the_admission_cadence_and_success_waits_for_an_update() {
        let inputs = Inputs::new();
        let supervisor = inputs.supervisor();
        let (attempts, mut observed) = mpsc::channel(4);
        let task = nervix_primitives::task::spawn(async move {
            supervisor
                .run(lone_node().barrier(), 0_u8, move |count| {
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
        let before_retry = retry_interval()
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
        inputs.shutdown.cancel();
        task.await
            .assured("the controlled callbacks only use channel endpoints retained by this test");
    }

    /// The build of a revision's graphs reads only what the revision committed, so a revision that
    /// does not build is tried once. Neither time nor a file that arrives tries it again, only the
    /// next commit does.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_revision_that_does_not_build_is_tried_again_only_after_the_next_commit() {
        let inputs = Inputs::new();
        let supervisor = inputs.supervisor();
        let (attempts, mut observed) = mpsc::channel(4);
        let task = nervix_primitives::task::spawn(async move {
            supervisor
                .run(lone_node().barrier(), (), move |()| {
                    let attempts = attempts.clone();
                    async move {
                        attempts.send(()).await.assured(
                            "the test retains the observation receiver until the supervisor joins",
                        );
                        let does_not_build = RuntimeError::InstallRegistryView { revision: 1 };
                        ((), Err(Report::new(does_not_build)))
                    }
                })
                .await;
        });

        assert_eq!(observed.recv().await, Some(()));
        inputs
            .resources
            .send(1)
            .assured("the supervisor retains its resource receiver until shutdown");
        settle().await;
        advance(LONG_AFTER).await;
        settle().await;
        assert!(
            observed.try_recv().is_err(),
            "the supervisor tried a revision that does not build again without a commit"
        );
        inputs
            .schedules
            .send(1)
            .assured("the supervisor retains its schedule receiver until shutdown");
        assert_eq!(observed.recv().await, Some(()));
        inputs.shutdown.cancel();
        task.await
            .assured("the controlled callbacks only use channel endpoints retained by this test");
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn schedule_domain_and_placement_updates_preempt_the_retry_with_current_inputs() {
        let inputs = Inputs::new();
        let supervisor = inputs.supervisor();
        let current_schedule = inputs.schedules.subscribe();
        let current_domain = inputs.domains.subscribe();
        let current_placement = inputs.placements.subscribe();
        let (attempts, mut observed) = mpsc::channel(4);
        let started = Instant::now();
        let task = nervix_primitives::task::spawn(async move {
            supervisor
                .run(lone_node().barrier(), (), move |()| {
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
        inputs
            .schedules
            .send(1)
            .assured("the supervisor and callback retain schedule receivers until shutdown");
        assert_eq!(observed.recv().await, Some((1, 0, 0)));
        inputs
            .domains
            .send(2)
            .assured("the supervisor and callback retain domain receivers until shutdown");
        assert_eq!(observed.recv().await, Some((1, 2, 0)));
        inputs
            .placements
            .send(3)
            .assured("the supervisor and callback retain placement receivers until shutdown");
        assert_eq!(observed.recv().await, Some((1, 2, 3)));
        assert_eq!(started.elapsed(), Duration::ZERO);
        inputs.shutdown.cancel();
        task.await
            .assured("the controlled callbacks only use channel endpoints retained by this test");
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn updates_during_an_installation_are_not_lost_when_it_succeeds() {
        let inputs = Inputs::new();
        let supervisor = inputs.supervisor();
        let current_schedule = inputs.schedules.subscribe();
        let current_domain = inputs.domains.subscribe();
        let current_placement = inputs.placements.subscribe();
        let (attempts, mut observed) = mpsc::channel(4);
        let (release, released) = oneshot::channel();
        let started = Instant::now();
        let task = nervix_primitives::task::spawn(async move {
            let mut released = Some(released);
            supervisor
                .run(lone_node().barrier(), (), move |()| {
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
        inputs
            .schedules
            .send(1)
            .assured("the supervisor and callback retain schedule receivers until shutdown");
        inputs
            .domains
            .send(2)
            .assured("the supervisor and callback retain domain receivers until shutdown");
        inputs
            .placements
            .send(3)
            .assured("the supervisor and callback retain placement receivers until shutdown");
        release
            .send(())
            .assured("the first installation retains its release receiver until this send");
        assert_eq!(observed.recv().await, Some((1, 2, 3)));
        assert_eq!(started.elapsed(), Duration::ZERO);
        nervix_primitives::task::yield_now().await;
        assert!(observed.try_recv().is_err());
        inputs.shutdown.cancel();
        task.await
            .assured("the controlled callbacks only use channel endpoints retained by this test");
    }

    /// A file that reaches a node while its installation fails can be the one it lacked, so the
    /// next attempt starts at once instead of after the retry interval.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_file_that_arrives_during_a_failed_installation_starts_the_next_one_at_once() {
        let inputs = Inputs::new();
        let supervisor = inputs.supervisor();
        let (attempts, mut observed) = mpsc::channel(4);
        let (release, released) = oneshot::channel();
        let started = Instant::now();
        let task = nervix_primitives::task::spawn(async move {
            let mut released = Some(released);
            supervisor
                .run(lone_node().barrier(), (), move |()| {
                    let attempts = attempts.clone();
                    let released = released.take();
                    async move {
                        attempts.send(()).await.assured(
                            "the test retains the observation receiver until the supervisor joins",
                        );
                        let Some(released) = released else {
                            return ((), Ok(()));
                        };
                        released
                            .await
                            .assured("the test sends the release before dropping its sender");
                        ((), refused())
                    }
                })
                .await;
        });

        assert_eq!(observed.recv().await, Some(()));
        inputs
            .resources
            .send(1)
            .assured("the supervisor retains its resource receiver until shutdown");
        release
            .send(())
            .assured("the first installation retains its release receiver until this send");
        assert_eq!(observed.recv().await, Some(()));
        assert_eq!(started.elapsed(), Duration::ZERO);
        inputs.shutdown.cancel();
        task.await
            .assured("the controlled callbacks only use channel endpoints retained by this test");
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn shutdown_ends_a_failed_attempts_wait_without_another_attempt() {
        let inputs = Inputs::new();
        let supervisor = inputs.supervisor();
        let (attempts, mut observed) = mpsc::channel(4);
        let started = Instant::now();
        let task = nervix_primitives::task::spawn(async move {
            supervisor
                .run(lone_node().barrier(), (), move |()| {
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
        inputs.shutdown.cancel();
        task.await
            .assured("the controlled callbacks only use channel endpoints retained by this test");
        assert_eq!(observed.recv().await, None);
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn closed_committed_inputs_end_the_supervisor() {
        for close_input in 0..4 {
            nervix_primitives::task::consume_budget().await;
            let inputs = Inputs::new();
            let supervisor = inputs.supervisor();
            let started = Instant::now();
            let task = nervix_primitives::task::spawn(async move {
                // Only a wait after a local failure follows the committed files.
                supervisor
                    .run(lone_node().barrier(), (), |()| async { ((), refused()) })
                    .await;
            });
            let Inputs {
                schedules,
                domains,
                placements,
                resources,
                shutdown: _shutdown,
            } = inputs;
            match close_input {
                0 => drop(schedules),
                1 => drop(domains),
                2 => drop(placements),
                _ => drop(resources),
            }
            task.await.assured(
                "the controlled callbacks only use channel endpoints retained by this test",
            );
            assert_eq!(started.elapsed(), Duration::ZERO);
        }
    }

    /// What a supervised node's attempts did, in order.
    #[derive(Debug, PartialEq, Eq)]
    enum AttemptEvent {
        Began,
        /// The attempt ended, having applied the revision on every live node or not.
        Ended {
            applied: bool,
        },
    }

    /// A node under its production supervisor, whose attempts run its production barriers beside
    /// one other live node.
    struct Supervised<A = ModelAvailability> {
        node: Arc<ModelNode<A>>,
        other: ClusterNodeIdentity,
        inputs: Inputs,
        events: mpsc::Receiver<AttemptEvent>,
        task: nervix_primitives::task::JoinHandle<()>,
    }

    impl<A: ObservedAvailability + 'static> Supervised<A> {
        /// Starts the supervisor of a node that leads its first term and holds `report` of the
        /// other node, and waits until its first attempt failed.
        async fn after_a_failed_attempt(availability: A, report: ApplicationProgress) -> Self {
            let other = report.identity.clone();
            let node = Arc::new(ModelNode::leading(identity("healthy", 2), availability));
            let inputs = Inputs::new();
            let supervisor = inputs.supervisor();
            let (began_and_ended, events) = mpsc::channel(4);
            let running = Arc::clone(&node);
            let task = nervix_primitives::task::spawn(async move {
                let events = &began_and_ended;
                let node = &*running;
                supervisor
                    .run(node.barrier(), (), |()| async move {
                        events.send(AttemptEvent::Began).await.assured(
                            "the test retains the event receiver until the supervisor joins",
                        );
                        let outcome = attempt(node).await;
                        let applied = outcome.is_ok();
                        events.send(AttemptEvent::Ended { applied }).await.assured(
                            "the test retains the event receiver until the supervisor joins",
                        );
                        ((), outcome)
                    })
                    .await;
            });
            let mut supervised = Self {
                node,
                other,
                inputs,
                events,
                task,
            };
            supervised.reports(report);
            supervised.attempts(false).await;
            supervised
        }

        /// The other node reports `progress` to this node.
        fn reports(&self, progress: ApplicationProgress) {
            let live = BTreeSet::from([self.other.clone()]);
            self.node.progress.record_report(progress, &live);
        }

        /// Waits for one whole attempt, which applies the revision or not.
        async fn attempts(&mut self, applied: bool) {
            for expected in [AttemptEvent::Began, AttemptEvent::Ended { applied }] {
                nervix_primitives::task::consume_budget().await;
                let event = nervix_primitives::time::timeout(LONG_AFTER, self.events.recv())
                    .await
                    .assured("the supervisor begins and ends the attempt this test waits for");
                assert_eq!(event, Some(expected));
            }
        }

        /// The supervisor begins no attempt, however long the test waits.
        async fn rests(&mut self, why: &str) {
            settle().await;
            advance(LONG_AFTER).await;
            settle().await;
            assert!(
                self.events.try_recv().is_err(),
                "the supervisor began another attempt {why}"
            );
        }

        /// The supervisor begins an attempt that applies the revision without waiting for a
        /// timer, and rests after it.
        async fn applies_at_once(mut self) {
            let shown = Instant::now();
            self.attempts(true).await;
            assert_eq!(
                shown.elapsed(),
                Duration::ZERO,
                "the attempt that applied the revision waited for a timer"
            );
            self.rests("after it applied the revision").await;
            self.inputs.shutdown.cancel();
            self.task
                .await
                .assured("the attempts only use what this test retains until the join");
        }
    }

    /// The other node, which this file's tests let fail, recover or leave.
    fn other() -> ClusterNodeIdentity {
        identity("failing", 1)
    }

    /// The other node's record once it made `REVISION` ready, which it prepared before.
    pub(super) fn recovered() -> ApplicationProgress {
        let mut progress = prepared(other(), REVISION);
        progress.advance(ApplicationProgressPhase::RuntimeReady, REVISION);
        progress
    }

    fn beside_the_other() -> ModelAvailability {
        ModelAvailability::new(BTreeSet::from([other()]))
    }

    /// Another attempt of a node that did its part changes nothing while the other node keeps
    /// failing. The node arms no timer for it: neither time, nor the other node's next failures,
    /// nor an election begins an attempt, and the other node's success begins exactly one.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_node_waits_without_a_timer_until_the_failing_node_prepared_the_revision() {
        let mut healthy = Supervised::after_a_failed_attempt(
            beside_the_other(),
            failed(other(), REVISION, "the swap failed"),
        )
        .await;
        healthy.rests("while nothing changed").await;
        healthy.reports(failed(other(), REVISION, "the next swap failed"));
        healthy.rests("when the other node failed again").await;
        let local = healthy.node.progress.identity();
        healthy.node.leadership.observe(None);
        healthy.rests("when it lost its leader").await;
        healthy.node.leadership.observe(Some(tenure(&local, 2)));
        healthy.rests("when an election changed nothing else").await;

        healthy.reports(recovered());
        healthy.applies_at_once().await;
    }

    /// The other node's recovery can reach this node while it knows no leader, and so no
    /// participants. The election that names them again ends the wait.
    #[nervix_primitives::test(start_paused = true)]
    async fn an_election_that_shows_the_recovery_ends_the_wait() {
        let mut healthy = Supervised::after_a_failed_attempt(
            beside_the_other(),
            failed(other(), REVISION, "the swap failed"),
        )
        .await;
        let local = healthy.node.progress.identity();
        healthy.node.leadership.observe(None);
        healthy.reports(recovered());
        healthy
            .rests("before an election named the live nodes")
            .await;

        healthy.node.leadership.observe(Some(tenure(&local, 2)));
        healthy.applies_at_once().await;
    }

    /// The other node prepared the revision and is slow to make it ready, so this node's attempt
    /// ends at its deadline with this node ready. Another attempt would wait for the same thing,
    /// so the node waits until the other one is ready too.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_node_that_made_the_revision_ready_waits_until_the_other_node_did() {
        let mut healthy =
            Supervised::after_a_failed_attempt(beside_the_other(), prepared(other(), REVISION))
                .await;
        healthy.rests("while the other node was not ready").await;

        healthy.reports(recovered());
        healthy.applies_at_once().await;
    }

    /// A failing node that stops or crashes never reports a success. Once it leaves the live
    /// nodes, nothing is left to wait for.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_failing_node_that_leaves_the_cluster_ends_the_wait() {
        let mut healthy = Supervised::after_a_failed_attempt(
            ChangingAvailability::new(BTreeSet::from([other()])),
            failed(other(), REVISION, "the swap failed"),
        )
        .await;
        healthy.rests("while the failing node was live").await;

        healthy.node.availability.leave(&other());
        healthy.applies_at_once().await;
    }

    /// A failing node that starts again and cannot build the revision's graphs runs none, so it
    /// never does its part. It has no part either, and the others go on without it.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_failing_node_that_starts_again_without_graphs_ends_the_wait() {
        let mut healthy = Supervised::after_a_failed_attempt(
            ChangingAvailability::new(BTreeSet::from([other()])),
            failed(other(), REVISION, "the swap failed"),
        )
        .await;
        healthy.rests("while the failing node was live").await;

        let started_again = identity("failing", 2);
        healthy
            .node
            .availability
            .replace(&other(), started_again.clone());
        healthy
            .rests("before the new run of the failing node reported")
            .await;
        healthy.other = started_again.clone();
        let mut without_graphs = ApplicationProgress::new(started_again);
        assert!(without_graphs.refuse_graphs(REVISION));
        healthy.reports(without_graphs);
        healthy.applies_at_once().await;
    }

    /// A newer commit ends the wait for another node's part of the older one.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_newer_commit_ends_the_wait_for_another_node() {
        let mut healthy = Supervised::after_a_failed_attempt(
            beside_the_other(),
            failed(other(), REVISION, "the swap failed"),
        )
        .await;
        for publish in [
            |inputs: &Inputs| inputs.schedules.send(1),
            |inputs: &Inputs| inputs.domains.send(1),
            |inputs: &Inputs| inputs.placements.send(1),
        ] {
            nervix_primitives::task::consume_budget().await;
            publish(&healthy.inputs).assured("the supervisor retains its receivers until shutdown");
            healthy.attempts(false).await;
        }

        healthy.reports(recovered());
        healthy.applies_at_once().await;
    }
}
