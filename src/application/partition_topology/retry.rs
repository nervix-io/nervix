//! When a partition topology publication that failed is tried again.
//!
//! Layer: control plane.
//! - **Owns.** What a failed try stood on, which event allows the next one, and the loop of a
//!   watcher, which waits for that event beside the announcements of a change.
//! - **Depends on.** The topology a try publishes, and its other inputs as values that say whether
//!   two of them decide the same.
//! - **Must not know.** The topics and their brokers, what the other inputs hold, how a publication
//!   closes its gates, or what a rehearsal asks the cluster.
//!
//! Every try pauses the ingestors of the change, so a try is made only when it could end otherwise
//! than the one before it:
//!
//! - An input changed so that it decides otherwise, under the failed try or after it. The next try
//!   is made at once.
//! - A commit landed under the try and changed something the try had read, but nothing that decides,
//!   such as a label or the state of a WASM guest. That is over when the try fails. The next one is
//!   made with the next look at the topics.
//! - A try that failed behind its gates ran into something no input shows, such as a slow disk or a
//!   planned move that still held a unit. The cluster rehearses it with the ingestors running, and
//!   one more try follows once the rehearsal fits the deadline. When that try fails too, only a
//!   changed input allows another.
//! - A try that its own inputs refuse closed no gate. Only a changed input allows another.
//!
//! However long a failure lasts, the same inputs therefore get two tries at most. Only a commit that
//! gets ahead of a try adds one, and each needs such a commit of its own.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "decides when a failed topology publication is tried again"
    )
)]

use std::future::{Future, pending};

use nervix_models::PartitionTopology;
use nervix_primitives::task::{AbortOnDropHandle, JoinHandle};

use crate::task_shutdown::JoinShutdown as _;

/// How a report names the task of a rehearsal that ended by a panic.
const REHEARSAL_TASK: &str = "partition topology rehearsal";

/// What a try reads beside the topics.
pub(super) trait DecidingInputs {
    /// Whether a try on these inputs meets the same decisions as one on `other`.
    fn decide_as(&self, other: &Self) -> bool;
}

/// Everything one try stands on.
#[derive(Debug, Clone)]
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

/// What allows a try on inputs that decide as those of the failed one.
enum NextTry {
    /// Nothing is left to wait for. The next pass may make this try.
    AtNextPass(AllowedTry),
    /// The end of this rehearsal, which ends once it fitted the deadline.
    OnceRehearsed(AbortOnDropHandle<()>),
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
    /// The publication had to let something else go first, and the pass waited until that was over.
    /// What it read may have changed since, so the watcher looks again at once.
    Again,
    /// What the watcher was started for no longer holds.
    Outdated,
}

/// A watcher as its loop drives it: what it does in a pass, and what it waits for between two.
pub(super) trait Watch {
    /// What a try reads beside the topics.
    type Cluster: DecidingInputs;

    /// Observes the topics and publishes the topology they decide, if `retry` allows the try.
    fn pass(
        &mut self,
        retry: &mut PublicationRetry<Self::Cluster>,
    ) -> impl Future<Output = PassEnd> + Send;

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
            PassEnd::Again => continue,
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

impl<Cluster: DecidingInputs> PublicationRetry<Cluster> {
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
            (Failure::InputsChanged, _) => NextTry::AtNextPass(AllowedTry::First),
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
            NextTry::AtNextPass(_) => "the next look at the topics, or a changed input",
            NextTry::OnceRehearsed(_) => "a rehearsal that fits the deadline, or a changed input",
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
        let allowed = if !inputs.cluster.decide_as(&failed.inputs.cluster) {
            AllowedTry::First
        } else if failed.inputs.topology != inputs.topology {
            match observation {
                Observation::Complete => AllowedTry::First,
                // The topic that could not be observed may be the whole difference.
                Observation::Partial => return None,
            }
        } else {
            match failed.next {
                NextTry::AtNextPass(allowed) => allowed,
                NextTry::OnceRehearsed(_) | NextTry::Refused => return None,
            }
        };
        if allowed == AllowedTry::First {
            self.failed = None;
        }
        Some(allowed)
    }

    /// Resolves once a try need not wait for the next look at the topics: the rehearsal ended, or
    /// the inputs beside the topics decide otherwise than those the failed try stood on. Never
    /// resolves while nothing is owed.
    ///
    /// A change that decides nothing, such as one of another domain, ends no wait.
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
                failed.next = NextTry::AtNextPass(AllowedTry::Rehearsed);
                return;
            }
            changes.mark_seen();
            let Some(inputs) = read().await else {
                return;
            };
            if !inputs.decide_as(&failed.inputs.cluster) {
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
            Self::AtNextPass(_) | Self::Refused => pending().await,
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
