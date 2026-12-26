//! One run of a `SYNC`, from its admission to its end.
//!
//! Layer: control plane.
//! - **Owns.** Having the server of every covered partition asked, following the committed domain
//!   while it changes, and deciding how the statement ends.
//! - **Depends on.** The coverage, which judges each committed revision, the questions between
//!   servers, the list of running syncs, the takeovers this leader prepares, and consensus for
//!   committed state and leadership.
//! - **Must not know.** How the statement was sent, or how its answer reads.
//!
//! The statement succeeds only for what was true while this server led the cluster. A leader that
//! was deposed without hearing of it could otherwise report a partition whose server the cluster had
//! already replaced. So once every partition has reached the level, a majority confirms the
//! leadership, and the newest committed revision is judged once more. A failure needs none of that:
//! ending without a success promises nothing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{collections::BTreeMap, convert::Infallible};

use futures_util::{StreamExt as _, future::BoxFuture, stream::FuturesUnordered};
use meticulous::ResultExt as _;
use nervix_consensus::{LeaderTenure, Observer};
use nervix_interconnect::domain_sync::{UnitSyncRequest, UnitSyncStatus};
use nervix_models::{
    DomainName, PartitionSyncLevel, SyncCancellation, SyncEnding, SyncFailure, SyncReport, SyncWait,
};
use nervix_primitives::sync::watch;

use super::{
    coverage::{CoveredPartition, DomainReading, PartitionNeed, PartitionQuestion, SyncCoverage},
    interconnect::AskedUnit,
    registry::{PartitionProgress, PartitionStanding, RunningSync, SyncStanding},
};
use crate::application::{
    prepared_takeovers::TakeoverWatch, session::admission::RequestAdmission,
    session_service::SessionServiceImpl,
};

/// A domain's committed state and the takeovers this leader prepares in it, with a wake for every
/// change of either.
pub(super) struct WatchedDomain {
    observer: Observer,
    domain: DomainName,
    domains: watch::Receiver<u64>,
    schedule: watch::Receiver<u64>,
    placement: watch::Receiver<u64>,
    takeovers: TakeoverWatch,
}

impl WatchedDomain {
    pub(super) fn new(observer: Observer, takeovers: TakeoverWatch, domain: DomainName) -> Self {
        Self {
            takeovers,
            domains: observer.subscribe_domains(),
            schedule: observer.subscribe_schedule(),
            placement: observer.subscribe_placement_inputs(),
            observer,
            domain,
        }
    }

    /// The domain at the newest revision this server applied, or nothing when it was dropped.
    pub(super) fn read(&mut self) -> Option<DomainReading> {
        // A commit after these marks wakes the next wait, whether or not the read below sees it.
        self.domains.borrow_and_update();
        self.schedule.borrow_and_update();
        self.placement.borrow_and_update();
        // The takeovers come first. One that ends between the two reads then shows in the committed
        // state. Read last, it would show in neither.
        let takeovers = self.takeovers.units_of(&self.domain);
        let committed = self.observer.committed_domain(&self.domain)?;
        Some(DomainReading {
            committed,
            takeovers,
        })
    }

    /// Resolves once a commit followed the last read, or the beginning or the end of a takeover.
    async fn changed(&mut self) {
        async fn next(commits: &mut watch::Receiver<u64>) {
            if commits.changed().await.is_err() {
                // This server's consensus stopped, which ends the leadership the run waits for too.
                std::future::pending::<()>().await;
            }
        }
        nervix_primitives::select! {
            () = next(&mut self.domains) => {}
            () = next(&mut self.schedule) => {}
            () = next(&mut self.placement) => {}
            () = self.takeovers.changed() => {}
        }
    }
}

/// What a `SYNC` that passed its checks runs on.
pub(super) struct SyncBasis {
    pub(super) level: PartitionSyncLevel,
    /// The domain as the request found it.
    pub(super) requested: DomainReading,
    pub(super) commits: WatchedDomain,
    /// The leadership the statement runs in, whose state holds what every leader before it committed.
    pub(super) tenure: LeaderTenure,
}

/// What became of the partitions a run asked about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Settled {
    /// Every partition reached the level while this server led the cluster, as a majority confirmed.
    Confirmed,
    /// A partition can no longer reach the level.
    Failed,
    /// This server no longer leads the cluster.
    LeadershipLost,
}

/// The partitions of one running sync, and who is asked about each.
struct SyncRun<'a> {
    service: &'a SessionServiceImpl,
    sync: &'a RunningSync,
    coverage: SyncCoverage,
    /// What the server of each covered partition is asked, or nothing while no server is. A
    /// partition that is no longer covered loses its sender, which ends its follower.
    questions: BTreeMap<CoveredPartition, watch::Sender<Option<PartitionQuestion>>>,
    /// One for each covered partition, which asks what `questions` holds for it.
    followers: FuturesUnordered<BoxFuture<'a, ()>>,
}

impl SessionServiceImpl {
    /// Runs the admitted `SYNC` that `sync` lists until it ends, and reports how.
    pub(super) async fn run_sync(
        &self,
        sync: &RunningSync,
        basis: SyncBasis,
        admission: &RequestAdmission,
    ) -> SyncReport {
        let SyncBasis {
            level,
            requested,
            mut commits,
            tenure,
        } = basis;
        let mut run = SyncRun {
            service: self,
            sync,
            coverage: SyncCoverage::of_request(level, &requested),
            questions: BTreeMap::new(),
            followers: FuturesUnordered::new(),
        };
        run.follow_coverage();
        let reached = run.wait(&mut commits, &tenure, admission).await;
        let ending = if sync.end() {
            reached
        } else {
            SyncEnding::Cancelled(SyncCancellation::Requested)
        };
        sync.report(ending, run.coverage.unsaved().clone())
    }
}

impl SyncRun<'_> {
    async fn wait(
        &mut self,
        commits: &mut WatchedDomain,
        tenure: &LeaderTenure,
        admission: &RequestAdmission,
    ) -> SyncEnding {
        let service = self.service;
        let sync = self.sync;
        let interrupted = admission.called_off();
        let called_off = sync.called_off();
        let limit = async {
            let Some(after) = sync.cancel_after else {
                return std::future::pending().await;
            };
            nervix_primitives::declare_timer!(
                deadline,
                "The CANCEL AFTER an operator wrote calls the statement off, counted from its \
                 admission",
                nervix_primitives::time::sleep(after)
            )
            .await;
            after
        };
        let leadership_ended = service.leadership_ended(tenure);
        // It outlives each pass, so a commit in between does not ask the majority all over again.
        let settling = settle(service, sync, tenure);
        tokio::pin!(interrupted, called_off, limit, leadership_ended, settling);
        loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                biased;
                () = &mut interrupted => {
                    return SyncEnding::Cancelled(SyncCancellation::Requested);
                }
                () = &mut called_off => {
                    return SyncEnding::Cancelled(SyncCancellation::Requested);
                }
                after = &mut limit => {
                    return SyncEnding::Cancelled(SyncCancellation::Limit { after });
                }
                () = &mut leadership_ended => {
                    return SyncEnding::Cancelled(SyncCancellation::LeadershipLost);
                }
                () = commits.changed() => {
                    if !self.look(commits) {
                        return SyncEnding::Cancelled(SyncCancellation::DomainStopped);
                    }
                }
                settled = &mut settling => {
                    match settled {
                        Settled::Failed => return SyncEnding::Failed,
                        Settled::LeadershipLost => {
                            return SyncEnding::Cancelled(SyncCancellation::LeadershipLost);
                        }
                        Settled::Confirmed => {}
                    }
                    // Everything committed before the majority confirmed this leader is applied here
                    // now, so a partition that had lost its server by then shows.
                    if !self.look(commits) {
                        return SyncEnding::Cancelled(SyncCancellation::DomainStopped);
                    }
                    let standing = sync.subscribe().borrow().standing();
                    if let SyncStanding::Reached { .. } = standing {
                        if !self.coverage.begin_missing_rounds() {
                            return SyncEnding::Reached;
                        }
                        self.follow_coverage();
                    }
                    settling.set(settle(service, sync, tenure));
                }
                never = drive(&mut self.followers) => match never {},
            }
        }
    }

    /// Follows the domain to the newest revision this server applied. Answers whether the domain
    /// still runs as it did at the request.
    fn look(&mut self, commits: &mut WatchedDomain) -> bool {
        let Some(found) = commits.read() else {
            return false;
        };
        if !self.coverage.runs_on(&found.committed) {
            return false;
        }
        self.coverage.look(&found);
        self.follow_coverage();
        true
    }

    /// Asks about every partition what the coverage needs now, and leaves a question that has not
    /// changed as it is.
    fn follow_coverage(&mut self) {
        let coverage = &self.coverage;
        self.questions
            .retain(|partition, _| coverage.covers(partition));
        self.sync
            .keep_covered(|partition| coverage.covers(partition));
        for (partition, need) in coverage.partitions() {
            let asked = coverage.replicas_asked(partition);
            let waiting = |owner, waiting_for| PartitionProgress {
                owner,
                confirmed: 0,
                asked,
                standing: PartitionStanding::Waiting(waiting_for),
            };
            let (question, progress) = match need {
                PartitionNeed::Ask(question) => {
                    let owner = Some(question.server.clone());
                    (Some(question), waiting(owner, SyncWait::Owner))
                }
                PartitionNeed::Nobody { last } => (None, waiting(last, SyncWait::NoOwner)),
                PartitionNeed::NotBegun { server } | PartitionNeed::TakeoverPrepared { server } => {
                    (None, waiting(Some(server), SyncWait::Owner))
                }
                PartitionNeed::Nothing { server } => {
                    let progress = PartitionProgress {
                        owner: Some(server),
                        confirmed: 0,
                        asked,
                        standing: PartitionStanding::Reached,
                    };
                    (None, progress)
                }
                PartitionNeed::Lost { last } => {
                    let progress = PartitionProgress {
                        owner: Some(last),
                        confirmed: 0,
                        asked,
                        standing: PartitionStanding::Failed(SyncFailure::OwnerLost),
                    };
                    (None, progress)
                }
            };
            let is_asked = question.is_some();
            let changed = match self.questions.get(partition) {
                Some(current) => current.send_if_modified(|current| {
                    let changed = *current != question;
                    *current = question;
                    changed
                }),
                None => {
                    let (sender, questions) = watch::channel(question);
                    self.questions.insert(partition.clone(), sender);
                    self.followers.push(Box::pin(follow_partition(
                        self.service,
                        self.sync,
                        partition.clone(),
                        questions,
                    )));
                    true
                }
            };
            // The answers to an unchanged question stand. Nobody else says where a partition is that
            // no server is asked about.
            if changed || !is_asked {
                self.sync.record(partition, progress);
            }
        }
    }
}

/// Runs the followers. One that ends, because its partition is no longer covered, wakes nothing.
async fn drive(followers: &mut FuturesUnordered<BoxFuture<'_, ()>>) -> Infallible {
    while let Some(()) = followers.next().await {
        nervix_primitives::task::consume_budget().await;
    }
    std::future::pending().await
}

/// Waits until every partition reached the level and a majority confirmed this leader since, with
/// every partition still there, or until that cannot happen any more.
async fn settle(
    service: &SessionServiceImpl,
    sync: &RunningSync,
    tenure: &LeaderTenure,
) -> Settled {
    let mut progress = sync.subscribe();
    loop {
        nervix_primitives::task::consume_budget().await;
        let standing = progress.borrow_and_update().standing();
        let lapses = match standing {
            SyncStanding::Failed => return Settled::Failed,
            SyncStanding::Waiting => {
                progress
                    .changed()
                    .await
                    .assured("the sync that is waited for owns the sender of its progress");
                continue;
            }
            SyncStanding::Reached { lapses } => lapses,
        };
        let still_reached = SyncStanding::Reached { lapses };
        nervix_primitives::select! {
            biased;
            changed = progress.wait_for(|progress| progress.standing() != still_reached) => {
                changed.assured("the sync that is waited for owns the sender of its progress");
            }
            confirmed = service.inner.consensus.confirm_tenure(tenure) => {
                return match confirmed {
                    Ok(()) => Settled::Confirmed,
                    Err(error) => {
                        tracing::debug!(
                            domain = sync.domain.as_str(),
                            error = %format_args!("{error:#}"),
                            "a sync could not confirm the leadership it ran in"
                        );
                        Settled::LeadershipLost
                    }
                };
            }
        }
    }
}

/// Keeps the server that `questions` names asked about `partition`, another one or the same anew
/// whenever the question changes, and records what it announces. It ends once the partition is no
/// longer covered.
async fn follow_partition(
    service: &SessionServiceImpl,
    sync: &RunningSync,
    partition: CoveredPartition,
    mut questions: watch::Receiver<Option<PartitionQuestion>>,
) {
    loop {
        nervix_primitives::task::consume_budget().await;
        let question = questions.borrow_and_update().clone();
        // The new question comes first, so nothing the former server still announces is recorded
        // once the run asks another one.
        let changed = nervix_primitives::select! {
            biased;
            changed = questions.changed() => changed,
            never = ask_server(service, sync, &partition, question) => match never {},
        };
        if changed.is_err() {
            return;
        }
    }
}

/// Asks the server `question` names about `partition` for as long as the question stands.
async fn ask_server(
    service: &SessionServiceImpl,
    sync: &RunningSync,
    partition: &CoveredPartition,
    question: Option<PartitionQuestion>,
) -> Infallible {
    if let Some(question) = question {
        ask_until_save_fails(service, sync, partition, question).await;
        sync.record_reading(partition, UnitSyncStatus::SaveFailed);
    }
    std::future::pending().await
}

/// Asks the server `question` names about `partition`, and records each of its readings, until it
/// answers that it cannot save the partition.
async fn ask_until_save_fails(
    service: &SessionServiceImpl,
    sync: &RunningSync,
    partition: &CoveredPartition,
    question: PartitionQuestion,
) {
    let asked = AskedUnit {
        domain: &sync.domain,
        unit: partition.unit(),
        ownership: question.ownership,
        level: question.level,
    };
    if question.server == *service.inner.consensus.local_node_id() {
        service
            .sync_unit(asked, |reading| sync.record_reading(partition, reading))
            .await;
    } else {
        let request = |coordination| UnitSyncRequest {
            coordination,
            domain: asked.domain.clone(),
            unit: asked.unit.clone(),
            ownership: asked.ownership,
            level: asked.level,
        };
        let observe = |reading| {
            let reading = match reading {
                Some(reading) => reading,
                // The server left or restarted, or broke the question off. Its next answer tells
                // where the partition is, unless the cluster gives it to another server first.
                None => UnitSyncStatus::Waiting {
                    confirmed: 0,
                    waiting_for: SyncWait::Owner,
                },
            };
            sync.record_reading(partition, reading);
        };
        let settle = |answer: &UnitSyncStatus| match answer {
            UnitSyncStatus::SaveFailed => Some(()),
            UnitSyncStatus::Waiting { .. } | UnitSyncStatus::Reached { .. } => None,
        };
        service
            .keep_asking(&question.server, request, observe, settle)
            .await;
    }
}
