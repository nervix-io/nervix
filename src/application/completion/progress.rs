//! The application progress command completion reads: this process incarnation's own record, the
//! progress other incarnations report to it while it leads, and the report of its own record to
//! the leader it observes.
//!
//! Layer: control plane.
//!
//! - **Owns.** The incarnation-bound progress record and the advances of its writers, the answer to
//!   an asker once the record differs from the one it holds, the reports this node holds while it
//!   leads, which incarnations run no graph as those records say, and the delivery of its own record
//!   to the leader it observes until that leader holds it.
//! - **Depends on.** Consensus for the applied revision and the leader tenure, cluster availability
//!   for which reports stay held, and typed interconnect progress requests.
//! - **Must not know.** What a revision changed, the graph or the runtime that applied it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
};

use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_consensus::{LeaderTenure, Observer};
use nervix_interconnect::{
    ApplicationProgress, ApplicationProgressPhase, ApplicationProgressReceipt,
    ApplicationProgressReport, HandlerRegistrationError, HttpsListenerInstallation, Transport,
};
use nervix_models::{ClusterNodeIdentity, ClusterNodeName};
use nervix_primitives::{
    sync::{Arc, CancellationToken, watch},
    task::JoinHandle,
};
use tracing::{debug, warn};

use super::{
    exchanges::{ExchangeEnd, request_completion_peer},
    observation::{AddressedTerm, LeadershipWatch as _, ObservedLeadership},
};
use crate::cluster::ClusterHandle;

/// This process incarnation's application progress, and the progress other incarnations reported
/// to it while it led. The writers, the revision-query handler, the progress reporter and every
/// revision barrier on the node share one value.
#[derive(Clone)]
pub(in crate::application) struct ApplicationProgressState {
    inner: Arc<ApplicationProgressStateInner>,
}

struct ApplicationProgressStateInner {
    /// The one record of this incarnation's progress. Its writers only move it forward: they
    /// advance a phase, or record a runtime failure, a newer HTTPS listener installation or a
    /// refusal of the committed graphs.
    local: watch::Sender<ApplicationProgress>,
    /// The latest progress each other incarnation reported to this node while it led.
    reported: watch::Sender<ReportedProgress>,
    /// Which of those incarnations run no graph. Each update reads the record it follows while it
    /// holds this channel, so updates that race leave what the newest record says.
    without_graphs: watch::Sender<RunsWithoutGraphs>,
}

/// The incarnations a node knows to run no graph, because they could not build the committed ones
/// and prepared no revision since they started.
#[derive(Debug, Default, PartialEq, Eq)]
pub(in crate::application) struct RunsWithoutGraphs {
    /// Whether this incarnation is one.
    local: bool,
    /// The newest term in which another incarnation reported to this node as the leader. Reports of
    /// an earlier term say nothing any more, because an incarnation that prepared a revision since
    /// told only the leader it observed then.
    term: u64,
    /// The incarnations that reported so in `term`.
    reported: BTreeSet<ClusterNodeIdentity>,
}

impl RunsWithoutGraphs {
    /// Takes whether `reporter`, which reported in `term`, runs no graph, and keeps the other
    /// incarnations of that term `live` holds. A report of an earlier term that arrives late changes
    /// nothing: its reporter told the newer term's leader, and does not tell it again. Answers
    /// whether anything changed.
    fn record(
        &mut self,
        reporter: &ClusterNodeIdentity,
        runs_no_graph: bool,
        term: u64,
        live: &BTreeSet<ClusterNodeIdentity>,
    ) -> bool {
        if term < self.term {
            return false;
        }
        let held = self.reported.len();
        if self.term != term {
            self.term = term;
            self.reported.clear();
        }
        self.reported
            .retain(|identity| identity == reporter || live.contains(identity));
        let mut changed = self.reported.len() != held;
        if runs_no_graph {
            changed |= self.reported.insert(reporter.clone());
        } else {
            changed |= self.reported.remove(reporter);
        }
        changed
    }
}

/// The latest progress other incarnations reported, keyed by incarnation.
#[derive(Debug, Default, PartialEq, Eq)]
pub(in crate::application) struct ReportedProgress {
    by_incarnation: BTreeMap<ClusterNodeIdentity, ApplicationProgress>,
}

impl ReportedProgress {
    /// Takes `report` into what its incarnation reported before, and keeps only the incarnations
    /// `live` holds besides the reporter. Answers whether anything changed.
    fn record(
        &mut self,
        report: ApplicationProgress,
        live: &BTreeSet<ClusterNodeIdentity>,
    ) -> bool {
        let reporter = report.identity.clone();
        let entries_before = self.by_incarnation.len();
        self.by_incarnation
            .retain(|identity, _| identity == &reporter || live.contains(identity));
        let mut changed = self.by_incarnation.len() != entries_before;
        match self.by_incarnation.get_mut(&reporter) {
            Some(held) => {
                if held.absorb(&report) {
                    changed = true;
                }
            }
            None => {
                self.by_incarnation.insert(reporter, report);
                changed = true;
            }
        }
        changed
    }

    /// The latest progress `identity` reported, absent when it reported nothing.
    pub(in crate::application) fn of(
        &self,
        identity: &ClusterNodeIdentity,
    ) -> Option<&ApplicationProgress> {
        self.by_incarnation.get(identity)
    }
}

/// One barrier's view of its node's progress state. The barrier registers for a change before it
/// reads, so a record or report that arrives after an observation always wakes it.
pub(in crate::application) struct ApplicationProgressObserver {
    /// Keeps both senders alive for as long as the observer waits on them.
    _state: ApplicationProgressState,
    local: watch::Receiver<ApplicationProgress>,
    reported: watch::Receiver<ReportedProgress>,
}

impl ApplicationProgressObserver {
    /// Marks this node's record and the reports it holds as seen, and returns its record. An
    /// advance or a report after this observation wakes [`Self::changed`], so a barrier observes
    /// before it reads the reports it holds.
    pub(in crate::application) fn observe(&mut self) -> ApplicationProgress {
        drop(self.reported.borrow_and_update());
        self.local.borrow_and_update().clone()
    }

    /// Resolves once this node's record advanced, or another incarnation's report changed what
    /// it holds, after the last observation.
    pub(in crate::application) async fn changed(&mut self) {
        let changed = nervix_primitives::select! {
            changed = self.local.changed() => changed,
            changed = self.reported.changed() => changed,
        };
        changed.assured("the observer retains the progress state, which owns both senders");
    }
}

impl ApplicationProgressState {
    /// The state of an incarnation that has reached no phase yet.
    pub(in crate::application) fn new(identity: ClusterNodeIdentity) -> Self {
        let (local, _) = watch::channel(ApplicationProgress::new(identity));
        let (reported, _) = watch::channel(ReportedProgress::default());
        let (without_graphs, _) = watch::channel(RunsWithoutGraphs::default());
        Self {
            inner: Arc::new(ApplicationProgressStateInner {
                local,
                reported,
                without_graphs,
            }),
        }
    }

    /// The incarnation this state records the progress of.
    pub(in crate::application) fn identity(&self) -> ClusterNodeIdentity {
        self.inner.local.borrow().identity.clone()
    }

    /// Records that this incarnation entered a strictly newer `admission_generation` within the
    /// same process run, resetting runtime phases while keeping monotonic authoritative progress.
    pub(in crate::application) fn begin_admission_generation(
        &self,
        admission_generation: nervix_models::AdmissionGeneration,
    ) {
        self.inner
            .local
            .send_if_modified(|progress| progress.reset_for_admission(admission_generation));
        self.follow_local_graphs();
    }

    /// Records that this incarnation reached `revision` in `phase`. A revision at or before the one
    /// already recorded changes nothing and wakes no one.
    pub(in crate::application) fn advance(&self, phase: ApplicationProgressPhase, revision: u64) {
        self.inner
            .local
            .send_if_modified(|progress| progress.advance(phase, revision));
    }

    /// Records that this incarnation prepared runtime revision `revision`, together with
    /// `https_listener`, the latest installation of its HTTPS listener, which the incarnation's
    /// installation section attempted just before. Both land in one change of the record, so one
    /// report to the leader and one answer to each asker carry them. A revision at or before the
    /// one already prepared, with an installation already recorded, changes nothing and wakes no
    /// one.
    pub(in crate::application) fn record_runtime_prepared(
        &self,
        revision: u64,
        https_listener: Option<HttpsListenerInstallation>,
    ) {
        self.inner
            .local
            .send_if_modified(|progress| progress.prepare_runtime(revision, https_listener));
        self.follow_local_graphs();
    }

    /// Records that this incarnation could not build the graphs of runtime revision `revision`. It
    /// changes something only while the incarnation has prepared no revision, so it runs no graph:
    /// the runtime barriers of that revision then have nothing to wait for here, and placement gives
    /// its work to nodes that run graphs.
    pub(in crate::application) fn refuse_graphs(&self, revision: u64) {
        self.inner
            .local
            .send_if_modified(|progress| progress.refuse_graphs(revision));
        self.follow_local_graphs();
    }

    /// Publishes whether this incarnation's record says that it runs no graph.
    fn follow_local_graphs(&self) {
        self.inner.without_graphs.send_if_modified(|known| {
            let runs_no_graph = self.runs_no_graph();
            let changed = known.local != runs_no_graph;
            known.local = runs_no_graph;
            changed
        });
    }

    /// Whether this incarnation runs no graph, because it could not build the committed ones and
    /// prepared no revision since it started.
    pub(in crate::application) fn runs_no_graph(&self) -> bool {
        self.inner.local.borrow().runs_no_graph()
    }

    /// Whether this incarnation has prepared its first runtime revision and runs graphs.
    pub(in crate::application) fn runs_graphs(&self) -> bool {
        self.inner.local.borrow().runs_graphs()
    }

    /// The incarnations that run no graph because they could not build the committed ones, as this
    /// node knows while it leads `term`: itself, and those that reported so in that term.
    pub(in crate::application) fn incarnations_without_graphs(
        &self,
        term: u64,
    ) -> BTreeSet<ClusterNodeIdentity> {
        let known = self.inner.without_graphs.borrow();
        let mut incarnations = BTreeSet::new();
        if known.local {
            incarnations.insert(self.identity());
        }
        if known.term == term {
            incarnations.extend(known.reported.iter().cloned());
        }
        incarnations
    }

    /// Changes of [`Self::incarnations_without_graphs`]. Subscribe before reading them.
    pub(in crate::application) fn subscribe_incarnations_without_graphs(
        &self,
    ) -> watch::Receiver<RunsWithoutGraphs> {
        self.inner.without_graphs.subscribe()
    }

    /// Records that this incarnation failed to prepare runtime revision `revision`, for `reason`,
    /// so the barriers waiting for that revision end with the failure instead of their deadline,
    /// together with `https_listener`, the latest installation of its HTTPS listener, in one change
    /// of the record. A failure of a revision this incarnation prepared since, or the failure it
    /// already reports, with an installation already recorded, changes nothing and wakes no one.
    pub(in crate::application) fn fail_runtime(
        &self,
        revision: u64,
        reason: String,
        https_listener: Option<HttpsListenerInstallation>,
    ) {
        self.inner.local.send_if_modified(|progress| {
            progress.fail_runtime_preparation(revision, reason, https_listener)
        });
    }

    /// This incarnation's current progress.
    pub(in crate::application) fn local(&self) -> ApplicationProgress {
        self.inner.local.borrow().clone()
    }

    /// Changes of this incarnation's progress, for a waiter whose step this node's installation
    /// can clear. Subscribe before reading the progress.
    pub(in crate::application) fn subscribe_local(&self) -> watch::Receiver<ApplicationProgress> {
        self.inner.local.subscribe()
    }

    /// Takes a report from another incarnation, keeping only reports from the incarnations `live`
    /// holds besides the reporter, so the reports stay bounded by the live cluster.
    pub(in crate::application) fn record_report(
        &self,
        report: ApplicationProgress,
        live: &BTreeSet<ClusterNodeIdentity>,
    ) {
        self.inner
            .reported
            .send_if_modified(|reported| reported.record(report, live));
    }

    /// Takes a report addressed to this node as the leader of `term`, as [`Self::record_report`]
    /// does, and publishes whether the reporter runs no graph.
    fn accept_report(
        &self,
        report: ApplicationProgress,
        term: u64,
        live: &BTreeSet<ClusterNodeIdentity>,
    ) {
        let reporter = report.identity.clone();
        self.record_report(report, live);
        self.inner.without_graphs.send_if_modified(|known| {
            let runs_no_graph = match self.inner.reported.borrow().of(&reporter) {
                Some(record) => record.runs_no_graph(),
                None => false,
            };
            known.record(&reporter, runs_no_graph, term, live)
        });
    }

    /// The receipt this node answers for `report`, which arrived over a connection authenticated
    /// as `sender`, while this node observes `tenure`. Only an accepted report is held: its sender
    /// is the node it names, and this node leads the term the sender addressed. Absent while this
    /// node has not observed that term, which it may lead already.
    fn receipt_for(
        &self,
        sender: &ClusterNodeName,
        report: &ApplicationProgressReport,
        tenure: Option<&LeaderTenure>,
    ) -> Option<ApplicationProgressReceipt> {
        if sender != report.progress.identity.node_id() {
            return Some(ApplicationProgressReceipt::ForeignReporter);
        }
        let local = self.identity();
        if &report.leader != local.node_id() {
            return Some(ApplicationProgressReceipt::NotLeader);
        }
        match AddressedTerm::of(local.node_id(), report.term, tenure) {
            AddressedTerm::Led => Some(ApplicationProgressReceipt::Accepted),
            AddressedTerm::NotLed => Some(ApplicationProgressReceipt::NotLeader),
            AddressedTerm::Unobserved => None,
        }
    }

    /// The progress this node holds for `peers`: its own record, and the latest report of each
    /// other peer that reported.
    pub(in crate::application) fn progress_of(
        &self,
        peers: &BTreeSet<ClusterNodeIdentity>,
    ) -> Vec<ApplicationProgress> {
        let local = self.local();
        let reported = self.inner.reported.borrow();
        let mut progress = Vec::new();
        for peer in peers {
            if peer == &local.identity {
                progress.push(local.clone());
                continue;
            }
            if let Some(report) = reported.of(peer) {
                progress.push(report.clone());
            }
        }
        progress
    }

    /// Answers an asker that holds `held` for this incarnation once this incarnation's record
    /// differs from it: at once when it differs already, and otherwise at the next advance, or
    /// recorded failure or listener installation. It registers for a change before it reads the
    /// record, so a change after that read answers the asker.
    pub(in crate::application) async fn record_differing_from(
        &self,
        held: Option<&ApplicationProgress>,
    ) -> ApplicationProgress {
        let mut records = self.inner.local.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            let current = records.borrow_and_update().clone();
            if held != Some(&current) {
                return current;
            }
            records
                .changed()
                .await
                .assured("the state retains the sender of its own record while it waits");
        }
    }

    /// How many subscriptions wait on this state's record or the reports it holds: those of the
    /// barriers, answers and reporter that subscribed and have not dropped them.
    #[cfg(test)]
    pub(in crate::application) fn waiters(&self) -> usize {
        use meticulous::OptionExt as _;

        self.inner
            .local
            .receiver_count()
            .checked_add(self.inner.reported.receiver_count())
            .assured("a test holds far fewer subscriptions than usize::MAX")
    }

    /// A view of this state for one barrier.
    pub(in crate::application) fn observer(&self) -> ApplicationProgressObserver {
        ApplicationProgressObserver {
            _state: self.clone(),
            local: self.inner.local.subscribe(),
            reported: self.inner.reported.subscribe(),
        }
    }
}

/// Registers the handler that holds the progress reports other incarnations send this node while
/// it leads. A report is held only when the connection's authenticated node is the node the report
/// names and this node leads the term the sender addressed. A node that has not observed that term
/// yet answers once it does, so a refusal is final for the tenure the sender addressed. The
/// transport authenticates nodes, not incarnations, and a barrier reads a report only for an
/// incarnation its leader view names.
pub(in crate::application) fn register_application_progress_report_handler(
    progress: ApplicationProgressState,
    cluster: Arc<ClusterHandle>,
    consensus: Observer,
    interconnect: &Transport,
) -> Result<(), Report<HandlerRegistrationError>> {
    interconnect.register_handler::<ApplicationProgressReport, _, _>(move |context, report| {
        let progress = progress.clone();
        let cluster = cluster.clone();
        let consensus = consensus.clone();
        async move {
            let mut leadership = consensus.watch();
            loop {
                nervix_primitives::task::consume_budget().await;
                let tenure = leadership.tenure();
                let Some(receipt) =
                    progress.receipt_for(context.peer_node_id(), &report, tenure.as_ref())
                else {
                    // The reporter learned of this node's term from this node, which leads it
                    // already and does not observe that yet.
                    if !leadership.changed().await {
                        return ApplicationProgressReceipt::NotLeader;
                    }
                    continue;
                };
                if receipt == ApplicationProgressReceipt::Accepted {
                    let live = cluster.availability_state().await.live_identities();
                    progress.accept_report(report.progress, report.term, &live);
                }
                return receipt;
            }
        }
    })
}

/// How this incarnation's reports reach the leader it observes.
pub(in crate::application) trait ReportRoute: Send + Sync + 'static {
    /// The leadership this node observes.
    type Leadership: ObservedLeadership + 'static;

    /// The leadership this node observes.
    fn leadership(&self) -> &Self::Leadership;

    /// Reports the record `records` holds when each send leaves to the leader of `tenure` until
    /// that leader answers, sending it again when the link to the leader returns. Answers the
    /// leader's receipt with the record the answered send carried.
    fn deliver(
        &self,
        tenure: &LeaderTenure,
        records: &watch::Receiver<ApplicationProgress>,
    ) -> impl Future<Output = Result<AnsweredReport, ExchangeEnd>> + Send;
}

/// A report the leader answered: the record the answered send carried and the leader's receipt.
pub(in crate::application) struct AnsweredReport {
    pub(in crate::application) sent: ApplicationProgress,
    pub(in crate::application) receipt: ApplicationProgressReceipt,
}

/// This incarnation's reports over its transport, to the leader its consensus observes.
struct TransportReportRoute {
    consensus: Observer,
    interconnect: Transport,
    fault_injection: crate::ConfiguredFaultInjection,
    node: ClusterNodeName,
}

impl ReportRoute for TransportReportRoute {
    type Leadership = Observer;

    fn leadership(&self) -> &Observer {
        &self.consensus
    }

    async fn deliver(
        &self,
        tenure: &LeaderTenure,
        records: &watch::Receiver<ApplicationProgress>,
    ) -> Result<AnsweredReport, ExchangeEnd> {
        let leader = tenure.leader_id();
        request_completion_peer::<ApplicationProgressReport, _, _, _>(
            &self.interconnect,
            leader,
            || async {
                self.fault_injection
                    .pause_application_progress_report_if_armed(&self.node)
                    .await;
                // A held report, and one sent again, carries what this incarnation reached by the
                // time it leaves.
                let sent = records.borrow().clone();
                let report = ApplicationProgressReport {
                    progress: sent.clone(),
                    leader: leader.clone(),
                    term: tenure.term(),
                };
                #[cfg(feature = "testing")]
                if let Some(broken) = self.fault_injection.take_link_break(
                    leader,
                    crate::fault_injection::LinkBreakRequest::ApplicationProgressReport,
                ) {
                    self.interconnect
                        .break_link_on_next_request_for_test::<ApplicationProgressReport>(
                            leader.clone(),
                            broken,
                        );
                }
                let receipt = self.interconnect.request(leader, report).await?;
                Ok(AnsweredReport { sent, receipt })
            },
        )
        .await
        .map_err(|error| ExchangeEnd::after(&error, "progress report"))
    }
}

/// What the reporter settled with the leader it observes, so it does not report the same thing to
/// it again.
#[derive(Debug, PartialEq, Eq)]
enum Settled {
    /// The leader of `tenure` holds `record`.
    Accepted {
        tenure: LeaderTenure,
        record: ApplicationProgress,
    },
    /// The node addressed does not lead `tenure`: nothing is owed to it, and the newest record is
    /// owed to the next leader this node observes.
    Refused { tenure: LeaderTenure },
    /// Reporting `record` to the leader of `tenure` met a defect or found that leader gone. It is
    /// not repeated: a newer record, or another leader, is owed again.
    Abandoned {
        tenure: LeaderTenure,
        record: ApplicationProgress,
    },
}

impl Settled {
    /// Whether reporting `record` to the leader of `tenure` is already settled.
    fn covers(&self, tenure: &LeaderTenure, record: &ApplicationProgress) -> bool {
        match self {
            Self::Accepted {
                tenure: settled,
                record: held,
            }
            | Self::Abandoned {
                tenure: settled,
                record: held,
            } => settled == tenure && held == record,
            Self::Refused { tenure: settled } => settled == tenure,
        }
    }
}

/// Reports this incarnation's record to the leader it observes until that leader holds it.
struct ProgressReporter<R> {
    progress: ApplicationProgressState,
    route: R,
    identity: ClusterNodeIdentity,
    settled: Option<Settled>,
}

impl<R: ReportRoute> ProgressReporter<R> {
    fn new(progress: ApplicationProgressState, route: R) -> Self {
        let identity = progress.identity();
        Self {
            progress,
            route,
            identity,
            settled: None,
        }
    }

    /// Reports whenever a phase advances or the observed leadership changes, until `shutdown` or
    /// until consensus stops. A report that did not reach the leader stays owed: the route sends it
    /// again when the link to the leader returns, and a change of leadership owes the newest record
    /// to the new leader.
    async fn run(mut self, shutdown: CancellationToken) {
        let mut records = self.progress.inner.local.subscribe();
        let mut leadership = self.route.leadership().watch();
        loop {
            nervix_primitives::task::consume_budget().await;
            let current = records.borrow_and_update().clone();
            if let Some(tenure) = self.owed(leadership.tenure(), &current) {
                let answered = nervix_primitives::select! {
                    _ = shutdown.cancelled() => break,
                    differs = leadership.tenure_differs_from(Some(&tenure)) => {
                        if !differs {
                            break;
                        }
                        // The report in flight addressed a tenure that ended: the newest record
                        // is owed to the leader observed now.
                        continue;
                    }
                    answered = self.route.deliver(&tenure, &records) => answered,
                };
                match answered {
                    Ok(answered) => self.settle(tenure, answered),
                    Err(ExchangeEnd::Stopped) => break,
                    Err(ExchangeEnd::MemberGone | ExchangeEnd::Defect) => {
                        self.settled = Some(Settled::Abandoned {
                            tenure,
                            record: current,
                        });
                    }
                }
                // The record may have advanced while the report was on its way.
                continue;
            }
            nervix_primitives::select! {
                _ = shutdown.cancelled() => break,
                changed = records.changed() => {
                    if changed.is_err() {
                        break;
                    }
                }
                changed = leadership.changed() => {
                    if !changed {
                        break;
                    }
                }
            }
        }
    }

    /// The tenure whose leader `current` is owed to: absent while no leader is known, while this
    /// node leads, and once reporting it there is settled.
    fn owed(
        &self,
        tenure: Option<LeaderTenure>,
        current: &ApplicationProgress,
    ) -> Option<LeaderTenure> {
        let tenure = tenure?;
        if tenure.leader_id() == self.identity.node_id() {
            return None;
        }
        if let Some(settled) = &self.settled
            && settled.covers(&tenure, current)
        {
            return None;
        }
        Some(tenure)
    }

    /// Records what the leader of `tenure` answered.
    fn settle(&mut self, tenure: LeaderTenure, answered: AnsweredReport) {
        let AnsweredReport { sent, receipt } = answered;
        let settled = match receipt {
            ApplicationProgressReceipt::Accepted => Settled::Accepted {
                tenure,
                record: sent,
            },
            ApplicationProgressReceipt::NotLeader => {
                debug!(
                    leader = %tenure.leader_id(),
                    term = tenure.term(),
                    "the node addressed does not lead the term this node observes, so the report \
                     is owed to the next leader it observes"
                );
                Settled::Refused { tenure }
            }
            ApplicationProgressReceipt::ForeignReporter => {
                warn!(
                    leader = %tenure.leader_id(),
                    term = tenure.term(),
                    "the leader refused this node's progress report as another node's: a defect, \
                     so the report is not repeated"
                );
                Settled::Abandoned {
                    tenure,
                    record: sent,
                }
            }
        };
        self.settled = Some(settled);
    }
}

#[cfg(not(feature = "testing"))]
impl crate::ConfiguredFaultInjection {
    /// A build without the test harness holds no progress report.
    async fn pause_application_progress_report_if_armed(&self, _node: &ClusterNodeName) {}
}

/// Reports this incarnation's record to the leader it observes whenever a phase advances or the
/// leadership it observes changes. One report is in flight at a time, carrying the newest record,
/// so a burst of advances costs one report per round trip. A report that failed on the way is sent
/// again when the link to the leader returns, and one the node addressed refused because it does
/// not lead goes to the next leader this node observes.
pub(in crate::application) fn spawn_application_progress_reporting(
    progress: ApplicationProgressState,
    consensus: Observer,
    interconnect: Transport,
    fault_injection: crate::ConfiguredFaultInjection,
    shutdown: CancellationToken,
) -> JoinHandle<()> {
    let route = TransportReportRoute {
        consensus,
        interconnect,
        fault_injection,
        node: progress.identity().node_id().clone(),
    };
    let reporter = ProgressReporter::new(progress, route);
    nervix_primitives::task::spawn(reporter.run(shutdown))
}

/// Records each authoritative revision this incarnation applies.
pub(in crate::application) fn spawn_authoritative_progress_recording(
    progress: ApplicationProgressState,
    consensus: Observer,
    shutdown: CancellationToken,
) -> JoinHandle<()> {
    nervix_primitives::task::spawn(record_authoritative_progress(progress, consensus, shutdown))
}

/// Advances this incarnation's authoritative phase to every revision it applies, until `shutdown`
/// or until consensus stops.
pub(in crate::application) async fn record_authoritative_progress(
    progress: ApplicationProgressState,
    consensus: Observer,
    shutdown: CancellationToken,
) {
    let mut applied = consensus.subscribe_applied();
    loop {
        nervix_primitives::task::consume_budget().await;
        // Marks the applied revision seen before reading it, so an apply after the read wakes
        // the wait below.
        drop(applied.borrow_and_update());
        if let Some(revision) = consensus.applied_revision() {
            progress.advance(ApplicationProgressPhase::Authoritative, revision);
        }
        nervix_primitives::select! {
            _ = shutdown.cancelled() => break,
            changed = applied.changed() => {
                if changed.is_err() {
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, time::Duration};

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_consensus::LeaderTenure;
    use nervix_interconnect::{
        ApplicationProgress, ApplicationProgressPhase, ApplicationProgressReceipt,
        ApplicationProgressReport, HttpsListenerInstallation, RuntimeApplicationFailure,
    };
    use nervix_models::{ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName};
    use nervix_primitives::sync::{CancellationToken, watch};

    use super::{
        super::{exchanges::ExchangeEnd, model::ModelLeadership},
        AnsweredReport, ApplicationProgressState, ProgressReporter, ReportRoute, ReportedProgress,
    };
    use crate::application::test_fixtures::{TestService, build_test_service};

    fn identity(name: &str, incarnation: u64) -> ClusterNodeIdentity {
        ClusterNodeIdentity::new(
            ClusterNodeName::parse(name).assured("the test node name is valid"),
            ClusterNodeIncarnation::new(incarnation),
        )
    }

    fn reached(
        identity: ClusterNodeIdentity,
        phase: ApplicationProgressPhase,
        revision: u64,
    ) -> ApplicationProgress {
        let mut progress = ApplicationProgress::new(identity);
        progress.advance(phase, revision);
        progress
    }

    #[test]
    fn an_advance_moves_one_phase_forward_and_publishes_only_a_change() {
        let local = identity("node-1", 7);
        let state = ApplicationProgressState::new(local.clone());
        let mut observer = state.observer();
        assert_eq!(observer.observe(), ApplicationProgress::new(local.clone()));

        state.advance(ApplicationProgressPhase::RuntimePrepared, 4);
        state.advance(ApplicationProgressPhase::RuntimePrepared, 3);
        assert_eq!(
            state.local(),
            reached(local.clone(), ApplicationProgressPhase::RuntimePrepared, 4),
            "an earlier revision moves no phase back"
        );
        assert_eq!(state.identity(), local);

        let published = observer.observe();
        assert_eq!(published.runtime_prepared, Some(4));
        state.advance(ApplicationProgressPhase::RuntimePrepared, 4);
        assert!(
            !observer
                .local
                .has_changed()
                .assured("the state owns the record's sender"),
            "an advance that moves nothing publishes nothing"
        );
    }

    #[test]
    fn a_prepared_revision_and_its_listener_installation_are_published_in_one_change() {
        let local = identity("node-1", 7);
        let state = ApplicationProgressState::new(local.clone());
        let mut records = state.subscribe_local();
        drop(records.borrow_and_update());

        let installed = HttpsListenerInstallation::Installed { revision: 4 };
        state.record_runtime_prepared(4, Some(installed.clone()));
        let published = records.borrow_and_update().clone();
        assert_eq!(
            (published.runtime_prepared, published.https_listener()),
            (Some(4), Some(&installed)),
            "one change of the record carries the prepared revision and the installation"
        );
        state.record_runtime_prepared(4, Some(installed.clone()));
        assert!(
            !records
                .has_changed()
                .assured("the state owns the record's sender"),
            "recording the same revision and installation again publishes nothing"
        );

        let failed = HttpsListenerInstallation::Failed {
            revision: 5,
            reason: "bundle 'tls@2' names no certificate".to_owned(),
        };
        state.fail_runtime(
            5,
            "the domain could not be rebuilt".to_owned(),
            Some(failed.clone()),
        );
        let published = records.borrow_and_update().clone();
        assert_eq!(
            (published.runtime_failure(), published.https_listener()),
            (
                Some(&RuntimeApplicationFailure {
                    revision: 5,
                    reason: "the domain could not be rebuilt".to_owned(),
                }),
                Some(&failed),
            ),
            "one change of the record carries the failure to prepare and the installation"
        );
        assert_eq!(published.runtime_prepared, Some(4));

        state.record_runtime_prepared(6, None);
        let published = records.borrow_and_update().clone();
        assert_eq!(
            (published.runtime_prepared, published.https_listener()),
            (Some(6), Some(&failed)),
            "a section whose listener attempted nothing new keeps the latest installation"
        );
        assert_eq!(state.identity(), local);
    }

    #[test]
    fn a_held_report_merges_per_incarnation_and_stays_bounded_by_the_live_view() {
        let first = identity("node-2", 2);
        let restarted = identity("node-2", 5);
        let other = identity("node-3", 3);
        let mut reported = ReportedProgress::default();
        let live = BTreeSet::from([first.clone(), other.clone()]);

        assert!(reported.record(
            reached(first.clone(), ApplicationProgressPhase::RuntimeReady, 9),
            &live
        ));
        assert!(reported.record(
            reached(other.clone(), ApplicationProgressPhase::Authoritative, 4),
            &live
        ));
        assert!(
            !reported.record(
                reached(first.clone(), ApplicationProgressPhase::RuntimeReady, 8),
                &live
            ),
            "a late report of the same incarnation moves no phase back"
        );
        assert_eq!(
            reported.of(&first),
            Some(&reached(
                first.clone(),
                ApplicationProgressPhase::RuntimeReady,
                9
            ))
        );

        let after_restart = BTreeSet::from([restarted.clone(), other.clone()]);
        assert!(reported.record(
            reached(restarted.clone(), ApplicationProgressPhase::RuntimeReady, 2),
            &after_restart
        ));
        assert_eq!(
            reported.of(&first),
            None,
            "an incarnation the live view no longer holds is dropped"
        );
        assert_eq!(
            reported.of(&restarted),
            Some(&reached(
                restarted.clone(),
                ApplicationProgressPhase::RuntimeReady,
                2
            )),
            "a restarted incarnation starts from its own report, never its predecessor's"
        );
        assert!(reported.of(&other).is_some());

        let joining = identity("node-4", 1);
        assert!(reported.record(ApplicationProgress::new(joining.clone()), &after_restart));
        assert!(
            reported.of(&joining).is_some(),
            "the reporter is held even before the live view lists it"
        );
    }

    #[test]
    fn a_node_that_runs_no_graph_is_known_in_the_term_it_reports_so_until_it_prepares_a_revision() {
        let local = identity("node-1", 1);
        let refusing = identity("node-3", 3);
        let state = ApplicationProgressState::new(local.clone());
        let mut changes = state.subscribe_incarnations_without_graphs();
        let live = BTreeSet::from([refusing.clone()]);
        let mut refused = ApplicationProgress::new(refusing.clone());
        assert!(refused.refuse_graphs(4));

        state.accept_report(refused.clone(), 5, &live);
        assert_eq!(
            state.incarnations_without_graphs(5),
            BTreeSet::from([refusing.clone()])
        );
        assert_eq!(
            state.incarnations_without_graphs(6),
            BTreeSet::new(),
            "a report of an earlier term says nothing about the current one"
        );
        let other = ApplicationProgress::new(identity("node-2", 2));
        state.accept_report(other, 4, &live);
        assert_eq!(
            state.incarnations_without_graphs(5),
            BTreeSet::from([refusing.clone()]),
            "a report of an earlier term that arrives late takes nothing back"
        );
        drop(changes.borrow_and_update());

        assert!(refused.refuse_graphs(5));
        state.accept_report(refused.clone(), 5, &live);
        assert!(
            !changes
                .has_changed()
                .assured("the state owns the sender of its own channel"),
            "refusing a later revision too changes nothing about which nodes run no graph"
        );

        let prepared = reached(
            refusing.clone(),
            ApplicationProgressPhase::RuntimePrepared,
            6,
        );
        state.accept_report(prepared, 5, &live);
        state.accept_report(refused, 5, &live);
        assert_eq!(
            state.incarnations_without_graphs(5),
            BTreeSet::new(),
            "a late report of the refusal does not take back the prepared revision"
        );

        state.refuse_graphs(7);
        assert_eq!(
            state.incarnations_without_graphs(6),
            BTreeSet::from([local]),
            "a node knows of itself in every term"
        );
        state.record_runtime_prepared(8, None);
        assert_eq!(state.incarnations_without_graphs(6), BTreeSet::new());
        state.refuse_graphs(9);
        assert_eq!(
            state.incarnations_without_graphs(6),
            BTreeSet::new(),
            "a node that prepared a revision keeps running its graphs when it refuses a later one"
        );
    }

    #[test]
    fn progress_of_answers_the_local_record_and_each_peer_that_reported() {
        let local = identity("node-1", 1);
        let reporting = identity("node-2", 2);
        let silent = identity("node-3", 3);
        let state = ApplicationProgressState::new(local.clone());
        state.advance(ApplicationProgressPhase::Authoritative, 6);
        let live = BTreeSet::from([reporting.clone(), silent.clone()]);
        state.record_report(
            reached(
                reporting.clone(),
                ApplicationProgressPhase::RuntimePrepared,
                5,
            ),
            &live,
        );

        let peers = BTreeSet::from([local.clone(), reporting.clone(), silent]);
        assert_eq!(
            state.progress_of(&peers),
            vec![
                reached(local, ApplicationProgressPhase::Authoritative, 6),
                reached(reporting, ApplicationProgressPhase::RuntimePrepared, 5),
            ],
            "a peer that reported nothing has no entry"
        );
    }

    #[nervix_primitives::test]
    async fn an_observer_wakes_for_a_report_that_arrives_after_its_observation() {
        let local = identity("node-1", 1);
        let reporting = identity("node-2", 2);
        let state = ApplicationProgressState::new(local);
        let mut observer = state.observer();
        drop(observer.observe());
        let live = BTreeSet::from([reporting.clone()]);
        state.record_report(
            reached(reporting, ApplicationProgressPhase::RuntimeReady, 3),
            &live,
        );
        nervix_primitives::time::timeout(Duration::from_secs(10), observer.changed())
            .await
            .assured("a report recorded after the observation wakes the observer at once");
    }

    #[nervix_primitives::test]
    async fn a_report_is_held_only_from_the_node_it_names_while_this_node_leads_the_addressed_term()
    {
        let bound = Duration::from_secs(30);
        let TestService { service, path, .. } =
            nervix_primitives::time::timeout(bound, build_test_service(false))
                .await
                .assured("the progress fixture starts within its test deadline");
        let Some(tenure) = service.inner.consensus.current_leader_tenure() else {
            panic!("the fixture returns once its node leads its single-node consensus");
        };
        let leader = &service.inner.application_progress;
        let reporter = identity("node-2", 2);
        let report = ApplicationProgressReport {
            progress: reached(reporter.clone(), ApplicationProgressPhase::RuntimeReady, 3),
            leader: tenure.leader_id().clone(),
            term: tenure.term(),
        };
        let later_term = tenure
            .term()
            .checked_add(1)
            .assured("a fresh single-node consensus is far below the last Raft term");

        assert_eq!(
            leader.receipt_for(reporter.node_id(), &report, Some(&tenure)),
            Some(ApplicationProgressReceipt::Accepted),
            "the reporter's own connection reaches the leader of the term it addressed"
        );
        assert_eq!(
            leader.receipt_for(identity("node-3", 3).node_id(), &report, Some(&tenure)),
            Some(ApplicationProgressReceipt::ForeignReporter),
            "a connection authenticated as another node cannot report for the reporter"
        );
        assert_eq!(
            leader.receipt_for(reporter.node_id(), &report, None),
            None,
            "a node that observes no leader may lead the addressed term already, so it answers \
             once it observes a leader"
        );
        let other_term = ApplicationProgressReport {
            term: later_term,
            ..report.clone()
        };
        assert_eq!(
            leader.receipt_for(reporter.node_id(), &other_term, Some(&tenure)),
            None,
            "a node that has not observed the addressed term may lead it already, so it answers \
             once it observes that term"
        );
        let later_tenure = LeaderTenure::new(reporter.node_id().clone(), later_term);
        assert_eq!(
            leader.receipt_for(reporter.node_id(), &report, Some(&later_tenure)),
            Some(ApplicationProgressReceipt::NotLeader),
            "a node that observes a later term never leads the addressed one"
        );
        let other_leader = ApplicationProgressReport {
            leader: reporter.node_id().clone(),
            ..report.clone()
        };
        assert_eq!(
            leader.receipt_for(reporter.node_id(), &other_leader, Some(&tenure)),
            Some(ApplicationProgressReceipt::NotLeader),
            "a report addressed to another leader is not held"
        );
        let follower_identity = identity("node-4", 4);
        let to_follower = ApplicationProgressReport {
            leader: follower_identity.node_id().clone(),
            ..report.clone()
        };
        let follower = ApplicationProgressState::new(follower_identity);
        assert_eq!(
            follower.receipt_for(reporter.node_id(), &to_follower, Some(&tenure)),
            Some(ApplicationProgressReceipt::NotLeader),
            "a node that observes another node leading the addressed term never leads it"
        );

        drop(service);
        std::fs::remove_dir_all(&path).expect("the test database directory is removed");
    }

    /// One report a scripted leader was sent: the term it addressed and the record it carried.
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct Sent {
        term: u64,
        record: ApplicationProgress,
    }

    /// A route whose leader of each term answers as the test scripts it: term 1 does not lead it,
    /// term 2 holds the report, term 3 refuses the reporter as another node, term 4 left the
    /// cluster, and a later term finds this node's transport stopped.
    struct ScriptedRoute {
        leadership: ModelLeadership,
        sent: watch::Sender<Vec<Sent>>,
    }

    impl ReportRoute for ScriptedRoute {
        type Leadership = ModelLeadership;

        fn leadership(&self) -> &ModelLeadership {
            &self.leadership
        }

        async fn deliver(
            &self,
            tenure: &LeaderTenure,
            records: &watch::Receiver<ApplicationProgress>,
        ) -> Result<AnsweredReport, ExchangeEnd> {
            let sent = records.borrow().clone();
            self.sent.send_modify(|all| {
                all.push(Sent {
                    term: tenure.term(),
                    record: sent.clone(),
                });
            });
            let receipt = match tenure.term() {
                1 => ApplicationProgressReceipt::NotLeader,
                2 => ApplicationProgressReceipt::Accepted,
                3 => ApplicationProgressReceipt::ForeignReporter,
                4 => return Err(ExchangeEnd::MemberGone),
                _ => return Err(ExchangeEnd::Stopped),
            };
            Ok(AnsweredReport { sent, receipt })
        }
    }

    /// Lets the reporter run until it waits again, so a send it should not make would be made.
    async fn settle() {
        for _ in 0..200 {
            nervix_primitives::task::yield_now().await;
        }
    }

    /// Waits until the scripted leaders were sent `count` reports in all, and returns them.
    async fn sent_reports(sent: &mut watch::Receiver<Vec<Sent>>, count: usize) -> Vec<Sent> {
        let bound = Duration::from_secs(30);
        nervix_primitives::time::timeout(bound, async {
            loop {
                let all = sent.borrow_and_update().clone();
                if all.len() >= count {
                    return all;
                }
                sent.changed()
                    .await
                    .assured("the test holds the scripted route's sender");
            }
        })
        .await
        .assured("the reporter sends within its test bound")
    }

    #[nervix_primitives::test]
    async fn the_reporter_owes_each_record_until_a_leader_settles_it_and_never_repeats_a_settled_one()
     {
        let leader = identity("leader", 1);
        let reporter = identity("reporter", 2);
        let state = ApplicationProgressState::new(reporter.clone());
        let tenure_of = |term: u64| LeaderTenure::new(leader.node_id().clone(), term);
        let leadership = ModelLeadership::new(Some(tenure_of(1)));
        let (sent, _) = watch::channel(Vec::new());
        let mut sends = sent.subscribe();
        let route = ScriptedRoute {
            leadership: leadership.clone(),
            sent,
        };
        let shutdown = CancellationToken::new();
        let running = nervix_primitives::task::spawn(
            ProgressReporter::new(state.clone(), route).run(shutdown.clone()),
        );
        let authoritative = reached(reporter.clone(), ApplicationProgressPhase::Authoritative, 5);
        let mut prepared = authoritative.clone();
        prepared.advance(ApplicationProgressPhase::RuntimePrepared, 5);
        let mut ready = prepared.clone();
        ready.advance(ApplicationProgressPhase::RuntimeReady, 5);

        state.advance(ApplicationProgressPhase::Authoritative, 5);
        let all = sent_reports(&mut sends, 1).await;
        assert_eq!(
            all,
            vec![Sent {
                term: 1,
                record: authoritative.clone()
            }]
        );
        state.advance(ApplicationProgressPhase::RuntimePrepared, 5);
        settle().await;
        assert_eq!(
            sends.borrow().len(),
            1,
            "a node that does not lead the term is sent nothing more in it"
        );

        leadership.observe(Some(tenure_of(2)));
        let all = sent_reports(&mut sends, 2).await;
        assert_eq!(
            all[1],
            Sent {
                term: 2,
                record: prepared.clone()
            },
            "the next leader is owed the newest record"
        );
        settle().await;
        assert_eq!(sends.borrow().len(), 2, "a held record is not sent again");
        state.advance(ApplicationProgressPhase::RuntimeReady, 5);
        let all = sent_reports(&mut sends, 3).await;
        assert_eq!(
            all[2],
            Sent {
                term: 2,
                record: ready.clone()
            }
        );

        leadership.observe(Some(tenure_of(3)));
        let all = sent_reports(&mut sends, 4).await;
        assert_eq!(
            all[3],
            Sent {
                term: 3,
                record: ready.clone()
            }
        );
        settle().await;
        assert_eq!(
            sends.borrow().len(),
            4,
            "a record refused as another node's is not repeated"
        );

        leadership.observe(Some(tenure_of(4)));
        let all = sent_reports(&mut sends, 5).await;
        assert_eq!(
            all[4],
            Sent {
                term: 4,
                record: ready.clone()
            }
        );
        settle().await;
        assert_eq!(
            sends.borrow().len(),
            5,
            "a record whose leader left is not repeated to it"
        );
        state.advance(ApplicationProgressPhase::DomainClockInstalled, 5);
        let all = sent_reports(&mut sends, 6).await;
        assert_eq!(all[5].term, 4, "a newer record is owed again");

        leadership.observe(Some(tenure_of(5)));
        nervix_primitives::time::timeout(Duration::from_secs(30), running)
            .await
            .assured("a stopped transport ends the reporter within its test bound")
            .assured("the reporter ends without panicking");
        assert!(!shutdown.is_cancelled());
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests {
    use std::collections::{BTreeMap, BTreeSet};

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_consensus::LeaderTenure;
    use nervix_interconnect::{
        ApplicationProgress, ApplicationProgressPhase, ApplicationProgressReceipt,
        HttpsListenerInstallation,
    };
    use nervix_model_harness::shuttle::{check_pct, check_random};
    use nervix_models::{ClusterNodeIdentity, ClusterNodeName};
    use nervix_primitives::{
        sync::{CancellationToken, watch},
        thread,
    };
    use shuttle::future::block_on;

    use super::{
        super::{
            exchanges::ExchangeEnd,
            model::{MODEL_THREAD_JOINS, ModelLeadership, REVISION, identity, ready, tenure},
        },
        AnsweredReport, ApplicationProgressState, ProgressReporter, ReportRoute,
    };

    const PCT_DEPTH: usize = 3;
    const PCT_ITERATIONS: usize = 1_000;
    const RANDOM_ITERATIONS: usize = 1_000;

    /// Whether the state holds every peer at `REVISION` or later in runtime readiness: the local
    /// record for the local incarnation, a held report for every other.
    fn every_peer_ready(
        state: &ApplicationProgressState,
        peers: &BTreeSet<ClusterNodeIdentity>,
    ) -> bool {
        let mut held = BTreeMap::new();
        for progress in state.progress_of(peers) {
            held.insert(progress.identity.clone(), progress);
        }
        for peer in peers {
            let Some(progress) = held.get(peer) else {
                return false;
            };
            let Some(revision) = progress.reached(ApplicationProgressPhase::RuntimeReady) else {
                return false;
            };
            if revision < REVISION {
                return false;
            }
        }
        true
    }

    /// Two followers' reports and the leader's own advance race a barrier on the leader that
    /// observes, reads, and waits for a change while a peer is pending. A wake lost between its
    /// read and its wait would leave the barrier waiting with no change to come, which the model
    /// reports as a deadlock.
    fn reports_racing_a_waiting_barrier() {
        let local = identity("leader", 1);
        let first = identity("follower-a", 2);
        let second = identity("follower-b", 3);
        let state = ApplicationProgressState::new(local.clone());
        let peers = BTreeSet::from([local, first.clone(), second.clone()]);
        let live = peers.clone();

        let waiting = state.clone();
        let waiting_peers = peers.clone();
        let barrier = thread::spawn(move || {
            block_on(async move {
                let mut observer = waiting.observer();
                loop {
                    drop(observer.observe());
                    if every_peer_ready(&waiting, &waiting_peers) {
                        return;
                    }
                    observer.changed().await;
                }
            });
        });
        let first_reporting = state.clone();
        let first_live = live.clone();
        let first_reporter = thread::spawn(move || {
            first_reporting.record_report(ready(first, REVISION), &first_live)
        });
        let second_reporting = state.clone();
        let second_reporter = thread::spawn(move || {
            second_reporting.record_report(ready(second, REVISION), &live);
        });
        let advancing = state.clone();
        let local_writer = thread::spawn(move || {
            advancing.advance(ApplicationProgressPhase::RuntimeReady, REVISION);
        });

        first_reporter.join().assured(MODEL_THREAD_JOINS);
        second_reporter.join().assured(MODEL_THREAD_JOINS);
        local_writer.join().assured(MODEL_THREAD_JOINS);
        barrier.join().assured(MODEL_THREAD_JOINS);
        assert!(every_peer_ready(&state, &peers));
    }

    /// A newer and a late report of one incarnation race each other and an observer; whatever the
    /// order, the held progress is the newer one and never moves back.
    fn racing_reports_of_one_incarnation() {
        let local = identity("leader", 1);
        let reporter = identity("follower-a", 2);
        let state = ApplicationProgressState::new(local);
        let live = BTreeSet::from([reporter.clone()]);

        let newer_state = state.clone();
        let newer_live = live.clone();
        let newer_reporter = reporter.clone();
        let newer = thread::spawn(move || {
            newer_state.record_report(ready(newer_reporter, REVISION), &newer_live);
        });
        let late_state = state.clone();
        let late_reporter = reporter.clone();
        let late = thread::spawn(move || {
            late_state.record_report(ready(late_reporter, REVISION - 1), &live);
        });
        let observing = state.clone();
        let observed_peers = BTreeSet::from([reporter.clone()]);
        let observer = thread::spawn(move || {
            let mut previous = None;
            for _ in 0..3 {
                thread::yield_now();
                let held = observing.progress_of(&observed_peers);
                let current = match held.first() {
                    Some(progress) => progress.reached(ApplicationProgressPhase::RuntimeReady),
                    None => None,
                };
                assert!(
                    current >= previous,
                    "the held readiness moved back from {previous:?} to {current:?}"
                );
                previous = current;
            }
        });

        newer.join().assured(MODEL_THREAD_JOINS);
        late.join().assured(MODEL_THREAD_JOINS);
        observer.join().assured(MODEL_THREAD_JOINS);
        assert_eq!(
            state.progress_of(&BTreeSet::from([reporter.clone()])),
            vec![ready(reporter, REVISION)]
        );
    }

    /// The leader knows that an incarnation runs no graph. That report, sent again late, races the
    /// report of the revision the incarnation prepared since, and a waiter that subscribes before it
    /// reads who runs no graph. Whatever the order, the waiter learns that the incarnation runs
    /// graphs, and the late report does not take that back.
    fn a_late_refusal_racing_the_report_of_a_prepared_revision() {
        const TERM: u64 = 3;
        let local = identity("leader", 1);
        let reporter = identity("follower-a", 2);
        let state = ApplicationProgressState::new(local);
        let live = BTreeSet::from([reporter.clone()]);
        let mut refused = ApplicationProgress::new(reporter.clone());
        assert!(refused.refuse_graphs(REVISION - 1));
        state.accept_report(refused.clone(), TERM, &live);

        let late_state = state.clone();
        let late_live = live.clone();
        let late = thread::spawn(move || late_state.accept_report(refused, TERM, &late_live));
        let newer_state = state.clone();
        let newer = thread::spawn(move || {
            let mut prepared = ApplicationProgress::new(reporter);
            prepared.advance(ApplicationProgressPhase::RuntimePrepared, REVISION);
            newer_state.accept_report(prepared, TERM, &live);
        });
        let waiting = state.clone();
        let waiter = thread::spawn(move || {
            block_on(async move {
                let mut changes = waiting.subscribe_incarnations_without_graphs();
                loop {
                    drop(changes.borrow_and_update());
                    if waiting.incarnations_without_graphs(TERM).is_empty() {
                        return;
                    }
                    changes
                        .changed()
                        .await
                        .assured("the waiter keeps the state, which owns the sender");
                }
            });
        });

        late.join().assured(MODEL_THREAD_JOINS);
        newer.join().assured(MODEL_THREAD_JOINS);
        waiter.join().assured(MODEL_THREAD_JOINS);
        assert_eq!(state.incarnations_without_graphs(TERM), BTreeSet::new());
    }

    /// An asker holds the asked incarnation's current record while that incarnation advances. The
    /// held answer registers before it reads the record, so an advance between its read and its
    /// wait answers the asker; a lost wake would leave the answer waiting with no advance to come,
    /// which the model reports as a deadlock.
    fn an_advance_racing_a_held_record_answer() {
        let asked = identity("asked", 4);
        let state = ApplicationProgressState::new(asked.clone());
        let held = state.local();
        let answering = state.clone();
        let answer = thread::spawn(move || {
            block_on(async move { answering.record_differing_from(Some(&held)).await })
        });
        let advancing = state.clone();
        let advance = thread::spawn(move || {
            advancing.advance(ApplicationProgressPhase::RuntimeReady, REVISION);
        });

        advance.join().assured(MODEL_THREAD_JOINS);
        let answered = answer.join().assured(MODEL_THREAD_JOINS);
        assert_eq!(answered, ready(asked, REVISION));
        assert_eq!(
            state.waiters(),
            0,
            "the answered request left a waiter behind"
        );
    }

    /// One send a model leader answered: the tenure it addressed and the readiness its record
    /// carried.
    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
    struct AnsweredSend {
        leader: ClusterNodeName,
        term: u64,
        ready: Option<u64>,
    }

    /// A reporter's route to the leader: a send waits until the link to the leader carries it, as
    /// the transport's retry waits after a failure on the way, and the leader then holds the record
    /// the send carries. Every answered send is counted per tenure and record.
    struct ModelRoute {
        leadership: ModelLeadership,
        leader: ApplicationProgressState,
        live: BTreeSet<ClusterNodeIdentity>,
        link: watch::Sender<bool>,
        answered: watch::Sender<BTreeMap<AnsweredSend, usize>>,
    }

    impl ReportRoute for ModelRoute {
        type Leadership = ModelLeadership;

        fn leadership(&self) -> &ModelLeadership {
            &self.leadership
        }

        async fn deliver(
            &self,
            tenure: &LeaderTenure,
            records: &watch::Receiver<ApplicationProgress>,
        ) -> Result<AnsweredReport, ExchangeEnd> {
            let mut link = self.link.subscribe();
            while !*link.borrow_and_update() {
                link.changed()
                    .await
                    .assured("the model route holds the sender of its link");
            }
            let sent = records.borrow().clone();
            self.leader.record_report(sent.clone(), &self.live);
            let key = AnsweredSend {
                leader: tenure.leader_id().clone(),
                term: tenure.term(),
                ready: sent.reached(ApplicationProgressPhase::RuntimeReady),
            };
            self.answered.send_modify(|answered| {
                let sends = answered.entry(key).or_default();
                *sends = sends
                    .checked_add(1)
                    .assured("the model answers at most a few sends");
            });
            Ok(AnsweredReport {
                sent,
                receipt: ApplicationProgressReceipt::Accepted,
            })
        }
    }

    /// A follower's record advances while the link to its leader is down, and the link returns.
    /// The report stays owed until the link carries it, the leader then holds the newest record, and
    /// no tenure is answered the same record twice.
    fn an_owed_report_racing_the_link_returning() {
        let leader = identity("leader", 1);
        let follower = identity("follower", 2);
        let leader_state = ApplicationProgressState::new(leader.clone());
        let follower_state = ApplicationProgressState::new(follower.clone());
        let (link, _) = watch::channel(false);
        let (answered, _) = watch::channel(BTreeMap::new());
        let route = ModelRoute {
            leadership: ModelLeadership::new(Some(tenure(&leader, 3))),
            leader: leader_state.clone(),
            live: BTreeSet::from([follower.clone()]),
            link,
            answered,
        };
        let link = route.link.clone();
        let answers = route.answered.subscribe();
        let shutdown = CancellationToken::new();
        let reporting_shutdown = shutdown.clone();
        let reporter = nervix_primitives::task::spawn(
            ProgressReporter::new(follower_state.clone(), route).run(reporting_shutdown),
        );

        let advancing = follower_state.clone();
        let advance = thread::spawn(move || {
            advancing.advance(ApplicationProgressPhase::RuntimeReady, REVISION);
        });
        let returning = thread::spawn(move || {
            link.send_replace(true);
        });
        advance.join().assured(MODEL_THREAD_JOINS);
        returning.join().assured(MODEL_THREAD_JOINS);

        let watched = BTreeSet::from([follower.clone()]);
        block_on(async {
            let mut observer = leader_state.observer();
            loop {
                drop(observer.observe());
                let held = leader_state.progress_of(&watched);
                if held == vec![ready(follower.clone(), REVISION)] {
                    return;
                }
                observer.changed().await;
            }
        });
        shutdown.cancel();
        block_on(reporter).assured("the reporter ends without panicking");
        for (sent, sends) in answers.borrow().iter() {
            assert_eq!(*sends, 1, "the leader was answered {sent:?} {sends} times");
        }
    }

    /// `identity`'s record once its installation section failed to prepare `REVISION - 1` with its
    /// listener's installation of that revision failed.
    fn failed_installation(identity: ClusterNodeIdentity) -> ApplicationProgress {
        let mut progress = ApplicationProgress::new(identity);
        progress.fail_runtime_preparation(
            REVISION - 1,
            "the domain could not be rebuilt".to_owned(),
            Some(HttpsListenerInstallation::Failed {
                revision: REVISION - 1,
                reason: "bundle 'tls@2' names no certificate".to_owned(),
            }),
        );
        progress
    }

    /// `identity`'s record once its installation section prepared `REVISION` with its listener's
    /// installation of that revision.
    fn installed(identity: ClusterNodeIdentity) -> ApplicationProgress {
        let mut progress = ApplicationProgress::new(identity);
        progress.prepare_runtime(
            REVISION,
            Some(HttpsListenerInstallation::Installed { revision: REVISION }),
        );
        progress
    }

    /// The revision of the latest HTTPS listener installation the state holds for `reporter`.
    fn held_installation(
        state: &ApplicationProgressState,
        reporter: &ClusterNodeIdentity,
    ) -> Option<u64> {
        let held = state.progress_of(&BTreeSet::from([reporter.clone()]));
        let progress = held.first()?;
        let installation = progress.https_listener()?;
        Some(installation.revision())
    }

    /// A report of one incarnation's failed installation and a later report of its successful one
    /// race each other and an observer at the leader. Whatever the order, the leader holds the
    /// newest outcome, the success, and the installation it holds never moves back.
    fn racing_installation_outcomes_of_one_incarnation() {
        let local = identity("leader", 1);
        let reporter = identity("follower-a", 2);
        let state = ApplicationProgressState::new(local);
        let live = BTreeSet::from([reporter.clone()]);

        let failing_state = state.clone();
        let failing_live = live.clone();
        let failing = failed_installation(reporter.clone());
        let failure = thread::spawn(move || failing_state.record_report(failing, &failing_live));
        let succeeding_state = state.clone();
        let succeeding = installed(reporter.clone());
        let success = thread::spawn(move || succeeding_state.record_report(succeeding, &live));
        let observing = state.clone();
        let observed = reporter.clone();
        let observer = thread::spawn(move || {
            let mut previous = None;
            for _ in 0..3 {
                thread::yield_now();
                let current = held_installation(&observing, &observed);
                assert!(
                    current >= previous,
                    "the held installation moved back from {previous:?} to {current:?}"
                );
                previous = current;
            }
        });

        failure.join().assured(MODEL_THREAD_JOINS);
        success.join().assured(MODEL_THREAD_JOINS);
        observer.join().assured(MODEL_THREAD_JOINS);
        assert_eq!(
            state.progress_of(&BTreeSet::from([reporter.clone()])),
            vec![installed(reporter)],
            "the leader holds the newest outcome, whatever order the reports arrived in"
        );
    }

    /// A reporter's route that hands each send to the leader at once and checks that the record it
    /// carries has the prepared revision exactly when it has the installation of that revision.
    struct PairedRoute {
        leadership: ModelLeadership,
        leader: ApplicationProgressState,
        live: BTreeSet<ClusterNodeIdentity>,
    }

    impl ReportRoute for PairedRoute {
        type Leadership = ModelLeadership;

        fn leadership(&self) -> &ModelLeadership {
            &self.leadership
        }

        async fn deliver(
            &self,
            _tenure: &LeaderTenure,
            records: &watch::Receiver<ApplicationProgress>,
        ) -> Result<AnsweredReport, ExchangeEnd> {
            let sent = records.borrow().clone();
            let prepared =
                sent.reached(ApplicationProgressPhase::RuntimePrepared) == Some(REVISION);
            let installed = sent.https_listener()
                == Some(&HttpsListenerInstallation::Installed { revision: REVISION });
            assert_eq!(
                prepared, installed,
                "a report carried the prepared revision and the listener's installation apart:                  {sent:?}"
            );
            self.leader.record_report(sent.clone(), &self.live);
            Ok(AnsweredReport {
                sent,
                receipt: ApplicationProgressReceipt::Accepted,
            })
        }
    }

    /// A follower's installation section records a revision prepared with its listener's
    /// installation while its reporter sends its record to the leader. The two land in one change of
    /// the record, so no report carries one without the other, and the leader ends holding both.
    fn a_prepared_revision_and_its_installation_racing_the_reporter() {
        let leader = identity("leader", 1);
        let follower = identity("follower", 2);
        let leader_state = ApplicationProgressState::new(leader.clone());
        let follower_state = ApplicationProgressState::new(follower.clone());
        let route = PairedRoute {
            leadership: ModelLeadership::new(Some(tenure(&leader, 3))),
            leader: leader_state.clone(),
            live: BTreeSet::from([follower.clone()]),
        };
        let shutdown = CancellationToken::new();
        let reporting_shutdown = shutdown.clone();
        let reporter = nervix_primitives::task::spawn(
            ProgressReporter::new(follower_state.clone(), route).run(reporting_shutdown),
        );
        let preparing = follower_state.clone();
        let section = thread::spawn(move || {
            preparing.record_runtime_prepared(
                REVISION,
                Some(HttpsListenerInstallation::Installed { revision: REVISION }),
            );
        });
        section.join().assured(MODEL_THREAD_JOINS);

        let watched = BTreeSet::from([follower.clone()]);
        block_on(async {
            let mut observer = leader_state.observer();
            loop {
                drop(observer.observe());
                if leader_state.progress_of(&watched) == vec![installed(follower.clone())] {
                    return;
                }
                observer.changed().await;
            }
        });
        shutdown.cancel();
        block_on(reporter).assured("the reporter ends without panicking");
    }

    #[test]
    fn shuttle_racing_installation_outcomes_of_one_incarnation_keep_the_newest() {
        check_random(
            racing_installation_outcomes_of_one_incarnation,
            RANDOM_ITERATIONS,
        );
        check_pct(
            racing_installation_outcomes_of_one_incarnation,
            PCT_ITERATIONS,
            PCT_DEPTH,
        );
    }

    #[test]
    fn shuttle_a_report_never_splits_a_prepared_revision_from_its_listener_installation() {
        check_random(
            a_prepared_revision_and_its_installation_racing_the_reporter,
            RANDOM_ITERATIONS,
        );
        check_pct(
            a_prepared_revision_and_its_installation_racing_the_reporter,
            PCT_ITERATIONS,
            PCT_DEPTH,
        );
    }

    #[test]
    fn shuttle_a_held_record_answer_sees_an_advance_that_races_it() {
        check_random(an_advance_racing_a_held_record_answer, RANDOM_ITERATIONS);
        check_pct(
            an_advance_racing_a_held_record_answer,
            PCT_ITERATIONS,
            PCT_DEPTH,
        );
    }

    #[test]
    fn shuttle_an_owed_report_reaches_the_leader_once_after_its_link_returns() {
        check_random(an_owed_report_racing_the_link_returning, RANDOM_ITERATIONS);
        check_pct(
            an_owed_report_racing_the_link_returning,
            PCT_ITERATIONS,
            PCT_DEPTH,
        );
    }

    #[test]
    fn shuttle_a_barrier_that_observes_before_it_reads_sees_every_racing_report_and_advance() {
        check_random(reports_racing_a_waiting_barrier, RANDOM_ITERATIONS);
        check_pct(reports_racing_a_waiting_barrier, PCT_ITERATIONS, PCT_DEPTH);
    }

    #[test]
    fn shuttle_a_late_refusal_never_hides_the_graphs_an_incarnation_prepared_since() {
        check_random(
            a_late_refusal_racing_the_report_of_a_prepared_revision,
            RANDOM_ITERATIONS,
        );
        check_pct(
            a_late_refusal_racing_the_report_of_a_prepared_revision,
            PCT_ITERATIONS,
            PCT_DEPTH,
        );
    }

    #[test]
    fn shuttle_racing_reports_of_one_incarnation_keep_its_newest_progress() {
        check_random(racing_reports_of_one_incarnation, RANDOM_ITERATIONS);
        check_pct(racing_reports_of_one_incarnation, PCT_ITERATIONS, PCT_DEPTH);
    }
}
