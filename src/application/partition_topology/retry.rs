//! When a partition topology publication that failed is tried again.
//!
//! Layer: control plane.
//! - **Owns.** What a failed try stood on, which event allows the next one, and the loop of a
//!   watcher, which waits for that event beside everything on this node that announces a change of
//!   a try's inputs.
//! - **Depends on.** The committed planning inputs, the leadership, the member runs placement counts
//!   on, and what announces a change of each.
//! - **Must not know.** The topics and their brokers, how a publication closes its gates, or what a
//!   rehearsal asks the cluster.
//!
//! Every try pauses the ingestors of the change, so a try is made only when it could end otherwise
//! than the one before it:
//!
//! - An input of the failed try changed, under the try or after it. The next try is made at once.
//! - A try that failed behind its gates ran into something no input shows, such as a slow disk or a
//!   planned move that still held a unit. The cluster rehearses it with the ingestors running, and
//!   one more try follows once the rehearsal fits the deadline. When that try fails too, only a
//!   changed input allows another.
//! - A try that its own inputs refuse closed no gate. Only a changed input allows another.
//!
//! At most two tries therefore pause the ingestors for the same inputs, however long the failure
//! lasts, and no timer starts any.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "decides when a failed topology publication is tried again"
    )
)]

use std::future::{Future, pending};

use nervix_consensus::{DomainPlanningInputs, LeaderTenure, RaftTopologyWatcher};
use nervix_interconnect::RunProbes;
use nervix_models::{DomainName, PartitionTopology};
use nervix_primitives::{
    sync::watch,
    task::{AbortOnDropHandle, JoinHandle},
    time::Instant,
};

use crate::{
    application::{
        maintenance::PassInputs, member_runs::MemberRuns, node_loss::until_silence_transition,
        session_service::SessionServiceImpl,
    },
    cluster::{ClusterHandle, LiveNodeWatcher},
    task_shutdown::JoinShutdown as _,
};

/// How a report names the task of a rehearsal that ended by a panic.
const REHEARSAL_TASK: &str = "partition topology rehearsal";

/// What a try reads on this node beside the topics: the leadership it commits under, the committed
/// inputs its plan is made from, and the member runs that plan counts on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ClusterInputs {
    pub(super) tenure: LeaderTenure,
    pub(super) committed: DomainPlanningInputs,
    pub(super) runs: MemberRuns,
}

impl ClusterInputs {
    /// The inputs a try in `domain` would read now, or `None` while this node knows no leader.
    pub(super) async fn read(service: &SessionServiceImpl, domain: &DomainName) -> Option<Self> {
        let tenure = service.inner.consensus.current_leader_tenure()?;
        let committed = service.inner.consensus.domain_planning_inputs(domain).await;
        let runs = service.member_runs().await;
        Some(Self {
            tenure,
            committed,
            runs,
        })
    }
}

/// Everything one try stands on. A try that stands on the same meets the same decisions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct TryInputs<Cluster> {
    pub(super) cluster: Cluster,
    /// The topology the try publishes, as the observed topics decided it.
    pub(super) topology: PartitionTopology,
}

/// Whether a pass observed every topic of its watcher. A topic that could not be observed counts
/// as it was committed, so the topology such a pass decided shows no change of that topic.
///
/// A watcher observes the topics of one subject. While one of them cannot be observed and another
/// has grown, the two seem to disagree, and publishing that would only stop their ingestors. So
/// nothing is lost when a pass that is not complete tries no changed topology after a failed one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Observation {
    Complete,
    Partial,
}

/// Which try a watcher may make.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AllowedTry {
    /// The first one on its inputs.
    First,
    /// The one that follows a rehearsal which fitted.
    Rehearsed,
}

/// Why a try failed, as far as it decides about the next one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Failure<Rehearsal> {
    /// An input changed under the try.
    InputsChanged,
    /// The inputs of the try refuse it, which it found before it closed a gate.
    RefusedByInputs,
    /// The try closed its gates and then failed for something its inputs do not show. The rehearsal
    /// goes through what it waited for.
    BehindGates(Rehearsal),
}

/// What allows a try on the inputs of the failed one.
enum NextTry {
    /// The next change that is announced: an input changed under the failed try, and may read by
    /// now as it did before.
    OnceAnnounced,
    /// The end of this rehearsal, which ends once it fitted the deadline.
    OnceRehearsed(AbortOnDropHandle<()>),
    /// The rehearsal fitted.
    Rehearsed,
    /// Nothing. Only a changed input allows a try.
    Refused,
}

struct FailedPublication<Cluster> {
    inputs: TryInputs<Cluster>,
    next: NextTry,
}

/// What one watcher owes after a publication failed: nothing, or the next try once it is allowed.
pub(super) struct PublicationRetry<Cluster> {
    failed: Option<FailedPublication<Cluster>>,
}

/// How a pass of a watcher ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PassEnd {
    /// The watcher goes on: with its next poll, or with the event a failed publication waits for.
    Watching,
    /// An admitted step of a transaction commits before the topology is published.
    TransactionFirst,
    /// What the watcher was started for no longer holds.
    Outdated,
}

/// A watcher as its loop drives it: what it does in a pass, and what it waits for between two.
pub(super) trait Watch {
    /// What a try reads beside the topics.
    type Cluster: PartialEq;

    /// Observes the topics and publishes the topology they decide, if `retry` allows the try.
    fn pass(
        &mut self,
        retry: &mut PublicationRetry<Self::Cluster>,
    ) -> impl Future<Output = PassEnd> + Send;

    /// Resolves once no admitted step of a transaction goes first any more, or with `false` once
    /// nothing will tell.
    fn transaction_turn(&self) -> impl Future<Output = bool> + Send;

    /// Resolves when the topics are due for another look.
    fn poll_due(&self) -> impl Future<Output = ()> + Send;

    /// What a try would read beside the topics now, or `None` when no try could be made.
    fn cluster_inputs(&self) -> impl Future<Output = Option<Self::Cluster>> + Send;
}

/// Makes the passes of `watch` until one finds it outdated: one at every poll, and one as soon as
/// `retry` may allow a try it did not allow before. A change announced while a pass runs counts for
/// the wait after it.
pub(super) async fn follow<W: Watch>(
    watch: &mut W,
    retry: &mut PublicationRetry<W::Cluster>,
    changes: &mut impl InputChanges,
) {
    loop {
        nervix_primitives::task::consume_budget().await;
        changes.mark_seen();
        match watch.pass(retry).await {
            PassEnd::Watching => {}
            PassEnd::TransactionFirst => {
                if !watch.transaction_turn().await {
                    return;
                }
                // The transaction may have changed what the pass read, so the topics are read
                // again against what holds now.
                continue;
            }
            PassEnd::Outdated => return,
        }
        nervix_primitives::select! {
            () = watch.poll_due() => {},
            () = retry.next_try_allowed(changes, || watch.cluster_inputs()) => {},
        }
    }
}

/// What announces that an input of a try may have changed.
pub(super) trait InputChanges {
    /// Takes every change announced so far as seen. Its caller reads the inputs afterwards.
    fn mark_seen(&mut self);

    /// Resolves at the first change announced since they were last marked seen.
    fn changed(&mut self) -> impl Future<Output = ()> + Send + '_;
}

impl<Cluster: PartialEq> PublicationRetry<Cluster> {
    /// A watcher that owes nothing.
    pub(super) const fn new() -> Self {
        Self { failed: None }
    }

    /// Nothing is owed any more: the topology is published, or there is none to publish.
    pub(super) fn settle(&mut self) {
        self.failed = None;
    }

    /// The try `made` on `inputs` failed by `failure`. `rehearse` starts its rehearsal, a task that
    /// ends once the rehearsal fitted the deadline.
    pub(super) fn record_failure<Rehearsal>(
        &mut self,
        made: AllowedTry,
        inputs: TryInputs<Cluster>,
        failure: Failure<Rehearsal>,
        rehearse: impl FnOnce(Rehearsal) -> JoinHandle<()>,
    ) {
        let next = match (failure, made) {
            (Failure::InputsChanged, _) => NextTry::OnceAnnounced,
            (Failure::RefusedByInputs, _) => NextTry::Refused,
            (Failure::BehindGates(rehearsal), AllowedTry::First) => {
                NextTry::OnceRehearsed(AbortOnDropHandle::new(rehearse(rehearsal)))
            }
            // The rehearsal fitted and the try failed all the same, so another would tell nothing.
            (Failure::BehindGates(_), AllowedTry::Rehearsed) => NextTry::Refused,
        };
        self.failed = Some(FailedPublication { inputs, next });
    }

    /// The event the next try waits for, as a log names it.
    pub(super) fn awaited_event(&self) -> &'static str {
        let Some(failed) = &self.failed else {
            return "none";
        };
        match failed.next {
            NextTry::OnceAnnounced => "the changed inputs",
            NextTry::OnceRehearsed(_) => "a rehearsal that fits the deadline, or a changed input",
            NextTry::Rehearsed => "the next look at the topics",
            NextTry::Refused => "a changed input",
        }
    }

    /// Which try a pass that read `inputs` may make, or `None` while the failed one allows none.
    /// A first try on new inputs ends what is owed for the failed one, its rehearsal included.
    pub(super) fn allow_try(
        &mut self,
        inputs: &TryInputs<Cluster>,
        observation: Observation,
    ) -> Option<AllowedTry> {
        let Some(failed) = &self.failed else {
            return Some(AllowedTry::First);
        };
        let allowed = if failed.inputs.cluster != inputs.cluster {
            AllowedTry::First
        } else if failed.inputs.topology != inputs.topology {
            match observation {
                Observation::Complete => AllowedTry::First,
                // The topic that could not be observed may be the whole difference.
                Observation::Partial => return None,
            }
        } else {
            match failed.next {
                NextTry::OnceAnnounced => AllowedTry::First,
                NextTry::Rehearsed => AllowedTry::Rehearsed,
                NextTry::OnceRehearsed(_) | NextTry::Refused => return None,
            }
        };
        if allowed == AllowedTry::First {
            self.failed = None;
        }
        Some(allowed)
    }

    /// Resolves once a try may be allowed that was not allowed when `changes` were last marked
    /// seen: the rehearsal ended, or an input beside the topics is another than the failed try
    /// stood on. Never resolves while nothing is owed.
    ///
    /// A change that `read` does not find in the inputs, such as another domain's, ends no wait.
    async fn next_try_allowed<Reading>(
        &mut self,
        changes: &mut impl InputChanges,
        read: impl Fn() -> Reading,
    ) where
        Reading: Future<Output = Option<Cluster>>,
    {
        let Some(failed) = &mut self.failed else {
            return pending().await;
        };
        loop {
            nervix_primitives::task::consume_budget().await;
            let rehearsed = nervix_primitives::select! {
                () = failed.next.rehearsal_ends() => true,
                () = changes.changed() => false,
            };
            if rehearsed {
                failed.next = NextTry::Rehearsed;
                return;
            }
            if matches!(failed.next, NextTry::OnceAnnounced) {
                return;
            }
            changes.mark_seen();
            if read().await.as_ref() != Some(&failed.inputs.cluster) {
                return;
            }
        }
    }

    /// Ends the rehearsal that still runs, if one does, and waits until it stopped.
    pub(super) async fn end(self) {
        let Some(failed) = self.failed else {
            return;
        };
        if let NextTry::OnceRehearsed(mut rehearsal) = failed.next {
            rehearsal.abort();
            (&mut rehearsal).join_after_shutdown(REHEARSAL_TASK).await;
        }
    }
}

impl NextTry {
    /// Resolves once the rehearsal ended, and never when none runs.
    async fn rehearsal_ends(&mut self) {
        match self {
            Self::OnceRehearsed(rehearsal) => {
                rehearsal.join_after_shutdown(REHEARSAL_TASK).await;
            }
            Self::OnceAnnounced | Self::Rehearsed | Self::Refused => pending().await,
        }
    }
}

/// The announcements of every input in [`ClusterInputs`].
pub(super) struct ClusterInputChanges<'a> {
    cluster: &'a ClusterHandle,
    committed: PassInputs,
    leadership: RaftTopologyWatcher,
    probes: watch::Receiver<RunProbes>,
    advertised: LiveNodeWatcher,
    /// When the standing of a run next changes by silence alone, as the changes were last marked
    /// seen.
    silence: Option<Instant>,
}

impl<'a> ClusterInputChanges<'a> {
    pub(super) async fn subscribe(service: &'a SessionServiceImpl) -> Self {
        let consensus = &service.inner.consensus;
        let cluster = &*service.inner.cluster;
        Self {
            cluster,
            committed: PassInputs::new(vec![
                consensus.subscribe_schedule(),
                consensus.subscribe_domains(),
                consensus.subscribe_resources(),
                consensus.subscribe_cluster_parameters(),
                consensus.subscribe_membership_inputs(),
                consensus.subscribe_placement_inputs(),
            ]),
            leadership: consensus.subscribe_topology(),
            probes: cluster.subscribe_run_probes(),
            advertised: cluster.watch_live_nodes().await,
            silence: cluster.next_run_transition(),
        }
    }
}

impl InputChanges for ClusterInputChanges<'_> {
    fn mark_seen(&mut self) {
        self.committed.mark_seen();
        self.leadership.mark_seen();
        self.probes.mark_unchanged();
        self.advertised.mark_seen();
        self.silence = self.cluster.next_run_transition();
    }

    async fn changed(&mut self) {
        let open = nervix_primitives::select! {
            () = self.committed.changed() => true,
            open = self.leadership.changed() => open,
            probed = self.probes.changed() => probed.is_ok(),
            open = self.advertised.changed() => open,
            () = until_silence_transition(self.silence) => true,
        };
        if !open {
            // The owner of this input stops with the node, which ends the watcher too.
            pending::<()>().await;
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "explores the wait beside what announces its events")
)]
mod shuttle_tests;
