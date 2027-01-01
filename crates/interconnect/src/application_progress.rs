//! The application progress one process incarnation records, and the messages that carry it.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The record of what one incarnation applied, prepared, installed, failed and refused,
//!   the rules by which that record only advances, and the queries, reports and leader views that
//!   carry it between nodes.
//! - **Depends on.** The typed request contract and the vocabulary's node identity.
//! - **Must not know.** What a completion barrier waits for, or which node leads.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use nervix_models::{AdmissionGeneration, ClusterNodeIdentity, ClusterNodeName};
use rkyv::{Archive, Deserialize, Serialize};

use crate::{InterconnectRequest, PoolClass, RequestAnswer, RequestSubquota};

/// The application progress one process incarnation has reached for control-plane completion.
///
/// Each phase holds the newest revision the incarnation reached in it, and is absent until the
/// incarnation reaches one. A phase only advances, and a new incarnation starts with every phase
/// absent and no HTTPS listener installation, so no incarnation reports progress its predecessor
/// made.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct ApplicationProgress {
    pub identity: ClusterNodeIdentity,
    /// The admission lifecycle within this process incarnation that this progress belongs to.
    /// A newer admission generation within the same process starts fresh runtime phases and
    /// ignores late reports from earlier generations.
    pub admission_generation: AdmissionGeneration,
    /// The authoritative revision the incarnation applied.
    pub authoritative: Option<u64>,
    /// The runtime revision the incarnation prepared.
    pub runtime_prepared: Option<u64>,
    /// The runtime revision the incarnation made ready.
    pub runtime_ready: Option<u64>,
    /// The runtime revision every domain clock of the incarnation matches.
    pub domain_clock_installed: Option<u64>,
    /// The newest runtime revision the incarnation failed to prepare, until it prepares that
    /// revision or a later one.
    pub runtime_failure: Option<RuntimeApplicationFailure>,
    /// The latest installation of the incarnation's HTTPS listener, absent until the incarnation
    /// attempted one.
    pub https_listener: Option<HttpsListenerInstallation>,
    /// The newest runtime revision whose graphs the incarnation could not build, while it has
    /// prepared no revision since it started. Such an incarnation runs no graph, and building the
    /// same revision again fails again. Absent once it prepared a revision, for good.
    pub refused_graphs: Option<u64>,
}

/// A runtime revision one process incarnation failed to prepare, and why.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct RuntimeApplicationFailure {
    pub revision: u64,
    /// The failing incarnation's own description of the failure, because the application ran
    /// inside that incarnation. It names the domain and the entities, never the records they
    /// carry.
    pub reason: String,
}

/// One phase of [`ApplicationProgress`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplicationProgressPhase {
    Authoritative,
    RuntimePrepared,
    RuntimeReady,
    DomainClockInstalled,
}

impl ApplicationProgress {
    /// The progress of an incarnation that has reached no phase.
    pub const fn new(identity: ClusterNodeIdentity) -> Self {
        Self::for_admission(identity, AdmissionGeneration::FIRST)
    }

    /// The progress of an incarnation starting a specific `admission_generation`.
    pub const fn for_admission(
        identity: ClusterNodeIdentity,
        admission_generation: AdmissionGeneration,
    ) -> Self {
        Self {
            identity,
            admission_generation,
            authoritative: None,
            runtime_prepared: None,
            runtime_ready: None,
            domain_clock_installed: None,
            runtime_failure: None,
            https_listener: None,
            refused_graphs: None,
        }
    }

    /// Resets runtime progress for a strictly newer `admission_generation` within the same
    /// process incarnation, keeping the monotonic `authoritative` Raft log revision.
    pub fn reset_for_admission(&mut self, admission_generation: AdmissionGeneration) -> bool {
        if admission_generation <= self.admission_generation {
            return false;
        }
        self.admission_generation = admission_generation;
        self.runtime_prepared = None;
        self.runtime_ready = None;
        self.domain_clock_installed = None;
        self.runtime_failure = None;
        self.https_listener = None;
        self.refused_graphs = None;
        true
    }

    /// The newest revision the incarnation reached in `phase`, absent until it reached one.
    pub const fn reached(&self, phase: ApplicationProgressPhase) -> Option<u64> {
        match phase {
            ApplicationProgressPhase::Authoritative => self.authoritative,
            ApplicationProgressPhase::RuntimePrepared => self.runtime_prepared,
            ApplicationProgressPhase::RuntimeReady => self.runtime_ready,
            ApplicationProgressPhase::DomainClockInstalled => self.domain_clock_installed,
        }
    }

    /// Records that the incarnation reached `revision` in `phase`, and answers whether that
    /// advanced the phase. A revision at or before the one already reached changes nothing.
    pub fn advance(&mut self, phase: ApplicationProgressPhase, revision: u64) -> bool {
        let reached = match phase {
            ApplicationProgressPhase::Authoritative => &mut self.authoritative,
            ApplicationProgressPhase::RuntimePrepared => &mut self.runtime_prepared,
            ApplicationProgressPhase::RuntimeReady => &mut self.runtime_ready,
            ApplicationProgressPhase::DomainClockInstalled => &mut self.domain_clock_installed,
        };
        if let Some(current) = *reached
            && current >= revision
        {
            return false;
        }
        *reached = Some(revision);
        if let ApplicationProgressPhase::RuntimePrepared = phase {
            if let Some(failure) = &self.runtime_failure
                && failure.revision <= revision
            {
                // Preparing the failed revision, or a later one, ends that failure.
                self.runtime_failure = None;
            }
            // From its first prepared revision on, the incarnation runs the graphs it built last,
            // whatever later revision it refuses.
            self.refused_graphs = None;
        }
        true
    }

    /// Records that the incarnation could not build the graphs of runtime revision `revision`, and
    /// answers whether that changed the progress. An incarnation that prepared a revision keeps the
    /// graphs it built, so its refusal changes nothing, as one of an earlier revision than the one
    /// already recorded does.
    pub fn refuse_graphs(&mut self, revision: u64) -> bool {
        if self.runtime_prepared.is_some() {
            return false;
        }
        if let Some(refused) = self.refused_graphs
            && refused >= revision
        {
            return false;
        }
        self.refused_graphs = Some(revision);
        true
    }

    /// Whether the incarnation runs no graph because it could not build the committed ones.
    pub const fn runs_no_graph(&self) -> bool {
        self.refused_graphs.is_some()
    }

    /// Whether the incarnation runs graphs. From its first prepared revision on it always does. One
    /// that has neither prepared nor refused a revision yet is still building its first.
    pub const fn runs_graphs(&self) -> bool {
        self.runtime_prepared.is_some()
    }

    /// Whether runtime revision `revision` gives the incarnation nothing to prepare: it could not
    /// build the graphs of that revision, or of a later one, and runs none. It never runs that
    /// revision: the first one it can run is later.
    pub fn runs_nothing_of(&self, revision: u64) -> bool {
        match self.refused_graphs {
            Some(refused) => refused >= revision,
            None => false,
        }
    }

    /// Records that the incarnation failed to prepare runtime revision `revision` for `reason`,
    /// and answers whether that changed the progress. A failure of a revision the incarnation
    /// prepared since, or of one before the failure it already reports, changes nothing.
    pub fn fail_runtime(&mut self, revision: u64, reason: String) -> bool {
        if let Some(prepared) = self.runtime_prepared
            && prepared >= revision
        {
            return false;
        }
        if let Some(failure) = &self.runtime_failure
            && (failure.revision > revision
                || (failure.revision == revision && failure.reason == reason))
        {
            return false;
        }
        self.runtime_failure = Some(RuntimeApplicationFailure { revision, reason });
        true
    }

    /// The runtime revision the incarnation failed to prepare and has not prepared since.
    pub const fn runtime_failure(&self) -> Option<&RuntimeApplicationFailure> {
        self.runtime_failure.as_ref()
    }

    /// Records `installation` as the latest installation of the incarnation's HTTPS listener, and
    /// answers whether that changed the progress. A listener attempts each runtime revision once,
    /// in order, so an installation for the revision of the one already recorded, or an earlier
    /// one, changes nothing.
    pub fn install_https_listener(&mut self, installation: HttpsListenerInstallation) -> bool {
        if let Some(latest) = &self.https_listener
            && latest.revision() >= installation.revision()
        {
            return false;
        }
        self.https_listener = Some(installation);
        true
    }

    /// The latest installation of the incarnation's HTTPS listener, absent until it attempted one.
    pub const fn https_listener(&self) -> Option<&HttpsListenerInstallation> {
        self.https_listener.as_ref()
    }

    /// Records that the incarnation prepared runtime revision `revision`, together with
    /// `https_listener`, the latest installation of its HTTPS listener, and answers whether that
    /// changed the progress. The incarnation installs its listener just before it prepares a
    /// revision, so the two land in one change.
    pub fn prepare_runtime(
        &mut self,
        revision: u64,
        https_listener: Option<HttpsListenerInstallation>,
    ) -> bool {
        let installed = self.install_latest_https_listener(https_listener);
        let prepared = self.advance(ApplicationProgressPhase::RuntimePrepared, revision);
        installed || prepared
    }

    /// Records that the incarnation failed to prepare runtime revision `revision` for `reason`,
    /// together with `https_listener`, the latest installation of its HTTPS listener, and answers
    /// whether that changed the progress. The incarnation installs its listener just before it
    /// prepares a revision, so the two land in one change.
    pub fn fail_runtime_preparation(
        &mut self,
        revision: u64,
        reason: String,
        https_listener: Option<HttpsListenerInstallation>,
    ) -> bool {
        let installed = self.install_latest_https_listener(https_listener);
        let failed = self.fail_runtime(revision, reason);
        installed || failed
    }

    /// Records `https_listener` when the incarnation attempted an installation, and answers whether
    /// that changed the progress.
    fn install_latest_https_listener(
        &mut self,
        https_listener: Option<HttpsListenerInstallation>,
    ) -> bool {
        match https_listener {
            Some(installation) => self.install_https_listener(installation),
            None => false,
        }
    }

    /// Takes every phase `report`, a later report of the same incarnation, reached beyond this
    /// progress, its newer runtime failure, its newer HTTPS listener installation and its newer
    /// refusal of the committed graphs, and answers whether anything advanced. Reports are scoped
    /// to `admission_generation`: a report from an earlier admission generation is ignored, and a
    /// report from a newer admission generation resets runtime phases to that admission while
    /// preserving the greatest applied `authoritative` revision.
    pub fn absorb(&mut self, report: &Self) -> bool {
        if report.admission_generation < self.admission_generation {
            return false;
        }
        let mut advanced = self.reset_for_admission(report.admission_generation);
        for phase in [
            ApplicationProgressPhase::Authoritative,
            ApplicationProgressPhase::RuntimePrepared,
            ApplicationProgressPhase::RuntimeReady,
            ApplicationProgressPhase::DomainClockInstalled,
        ] {
            let Some(revision) = report.reached(phase) else {
                continue;
            };
            if self.advance(phase, revision) {
                advanced = true;
            }
        }
        if let Some(failure) = &report.runtime_failure
            && self.fail_runtime(failure.revision, failure.reason.clone())
        {
            advanced = true;
        }
        if let Some(installation) = &report.https_listener
            && self.install_https_listener(installation.clone())
        {
            advanced = true;
        }
        if let Some(refused) = report.refused_graphs
            && self.refuse_graphs(refused)
        {
            advanced = true;
        }
        advanced
    }
}

/// Requests the application progress record of the incarnation one authenticated node runs, once
/// that record differs from the one the asker holds.
///
/// The node answers at once when its record already differs from `held`, and otherwise holds the
/// request until its record changes: a phase advances, or a runtime failure, an HTTPS listener
/// installation or a refusal of the committed graphs is recorded. An asker follows an incarnation
/// by asking again after every answer, naming the record it was answered.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct ApplicationRevisionRequest {
    /// The record the asker holds for the incarnation the node runs, absent when it holds none.
    pub held: Option<ApplicationProgress>,
}

impl InterconnectRequest for ApplicationRevisionRequest {
    type Response = ApplicationProgress;

    const NAME: &'static str = "application_revision";
    const CLASS: PoolClass = PoolClass::Management;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Progress;
    const ANSWER: RequestAnswer = RequestAnswer::Held;
}

/// One process incarnation's application progress, reported to the Raft leader it observes.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct ApplicationProgressReport {
    pub progress: ApplicationProgress,
    /// The leader the reporting incarnation addressed.
    pub leader: ClusterNodeName,
    /// The Raft term in which the reporting incarnation observed that leader.
    pub term: u64,
}

/// What a node did with an application progress report.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum ApplicationProgressReceipt {
    /// The node leads the addressed term and holds the report.
    Accepted,
    /// The node does not lead the addressed term, so it holds nothing.
    NotLeader,
    /// The report names another node than the one that sent it, so the node holds nothing.
    ForeignReporter,
}

impl InterconnectRequest for ApplicationProgressReport {
    type Response = ApplicationProgressReceipt;

    const NAME: &'static str = "application_progress";
    const CLASS: PoolClass = PoolClass::Management;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Progress;
}

/// The live process incarnations a leader currently requires for command completion, and the
/// application progress it holds for them.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct ApplicationCompletionPeersResponse {
    pub leader: ClusterNodeIdentity,
    pub term: u64,
    pub peers: Vec<ClusterNodeIdentity>,
    /// The leader's own progress and the latest progress each other peer reported to it. A peer
    /// that has reported nothing to this leader has no entry.
    pub progress: Vec<ApplicationProgress>,
}

/// Requests the effective application-health view of the leader of `term`, once that view differs
/// from the one the asking follower holds. A follower must fence the response against its Raft
/// leader and term before using it for a completion barrier.
///
/// A node that leads `term` answers its view when that view differs from `held`, and otherwise
/// holds the request until its participants or the progress it holds for them change. It answers
/// nothing once it observes `term`, or a later term, without leading it. A node that has not
/// observed `term` yet holds the request until it does, since a follower learns of a leader only
/// from that leader, which may lead before it observes that it does.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct ApplicationCompletionPeersRequest {
    /// The Raft term in which the asking follower observes this node leading.
    pub term: u64,
    /// The view the asking follower holds from this leader, absent when it holds none.
    pub held: Option<ApplicationCompletionPeersResponse>,
}

impl InterconnectRequest for ApplicationCompletionPeersRequest {
    type Response = Option<ApplicationCompletionPeersResponse>;

    const NAME: &'static str = "application_completion_peers";
    const CLASS: PoolClass = PoolClass::Management;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Progress;
    const ANSWER: RequestAnswer = RequestAnswer::Held;
}

/// How one process incarnation's HTTPS listener ended its installation of the TLS VHOSTs of a
/// runtime revision.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum HttpsListenerInstallation {
    /// The listener serves the TLS VHOSTs of `revision`.
    Installed { revision: u64 },
    /// The TLS VHOSTs of `revision` could not be installed, so the listener still presents the
    /// certificates it presented before. The reason is the failing incarnation's own description,
    /// because the installation ran inside it: it names the VHOST and the resource version, never
    /// the contents of their files.
    Failed { revision: u64, reason: String },
}

impl HttpsListenerInstallation {
    /// The runtime revision the installation was made for.
    pub const fn revision(&self) -> u64 {
        match self {
            Self::Installed { revision } | Self::Failed { revision, .. } => *revision,
        }
    }
}

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;

    use super::*;

    #[test]
    fn application_progress_requests_use_reserved_management_progress_capacity() {
        fn assert_progress_response<M>()
        where
            M: InterconnectRequest<Response = ApplicationProgress>,
        {
        }
        fn assert_receipt_response<M>()
        where
            M: InterconnectRequest<Response = ApplicationProgressReceipt>,
        {
        }

        assert_progress_response::<ApplicationRevisionRequest>();
        assert_eq!(ApplicationRevisionRequest::NAME, "application_revision");
        assert_eq!(ApplicationRevisionRequest::CLASS, PoolClass::Management);
        assert_eq!(
            ApplicationRevisionRequest::SUBQUOTA,
            RequestSubquota::Progress
        );

        assert_receipt_response::<ApplicationProgressReport>();
        assert_eq!(ApplicationProgressReport::NAME, "application_progress");
        assert_eq!(ApplicationProgressReport::CLASS, PoolClass::Management);
        assert_eq!(
            ApplicationProgressReport::SUBQUOTA,
            RequestSubquota::Progress
        );
    }

    #[test]
    fn application_progress_phases_only_advance() {
        let identity = ClusterNodeIdentity::new(
            ClusterNodeName::parse("node-a")
                .assured("the test node name follows the public node-name grammar"),
            nervix_models::ClusterNodeIncarnation::new(7),
        );
        let mut progress = ApplicationProgress::new(identity.clone());
        assert_eq!(
            progress.reached(ApplicationProgressPhase::RuntimePrepared),
            None
        );
        assert!(progress.advance(ApplicationProgressPhase::RuntimePrepared, 0));
        assert_eq!(
            progress.reached(ApplicationProgressPhase::RuntimePrepared),
            Some(0),
            "runtime revision 0 is a revision the incarnation reached, not an absent phase"
        );
        assert!(progress.advance(ApplicationProgressPhase::RuntimePrepared, 5));
        assert!(
            !progress.advance(ApplicationProgressPhase::RuntimePrepared, 5),
            "reaching the same revision again advances nothing"
        );
        assert!(
            !progress.advance(ApplicationProgressPhase::RuntimePrepared, 3),
            "an earlier revision moves no phase back"
        );
        assert_eq!(
            progress.reached(ApplicationProgressPhase::RuntimePrepared),
            Some(5)
        );
        assert_eq!(
            progress.reached(ApplicationProgressPhase::RuntimeReady),
            None,
            "advancing one phase reaches no other"
        );

        let late = ApplicationProgress {
            identity: identity.clone(),
            admission_generation: AdmissionGeneration::FIRST,
            authoritative: Some(9),
            runtime_prepared: Some(4),
            runtime_ready: None,
            domain_clock_installed: Some(2),
            runtime_failure: None,
            https_listener: None,
            refused_graphs: None,
        };
        assert!(progress.absorb(&late));
        assert_eq!(
            progress,
            ApplicationProgress {
                identity,
                admission_generation: AdmissionGeneration::FIRST,
                authoritative: Some(9),
                runtime_prepared: Some(5),
                runtime_ready: None,
                domain_clock_installed: Some(2),
                runtime_failure: None,
                https_listener: None,
                refused_graphs: None,
            },
            "a report takes every phase it reached further and keeps every phase it reached less"
        );
        assert!(
            !progress.absorb(&late),
            "absorbing the same report again advances nothing"
        );
    }

    #[test]
    fn admission_generation_scopes_runtime_progress_within_one_process_run() {
        let identity = ClusterNodeIdentity::new(
            ClusterNodeName::parse("node-a")
                .assured("the test node name follows the public node-name grammar"),
            nervix_models::ClusterNodeIncarnation::new(7),
        );
        let gen1 = AdmissionGeneration::FIRST;
        let gen2 = gen1.next().assured("generation 2 exists");
        let mut held = ApplicationProgress::for_admission(identity.clone(), gen1);
        assert!(held.advance(ApplicationProgressPhase::Authoritative, 20));
        assert!(held.advance(ApplicationProgressPhase::RuntimePrepared, 20));
        assert!(held.advance(ApplicationProgressPhase::RuntimeReady, 20));

        let mut fresh = ApplicationProgress::for_admission(identity.clone(), gen2);
        assert!(fresh.advance(ApplicationProgressPhase::Authoritative, 22));
        assert!(held.absorb(&fresh));
        assert_eq!(held.admission_generation, gen2);
        assert_eq!(held.authoritative, Some(22));
        assert_eq!(held.runtime_prepared, None);
        assert_eq!(held.runtime_ready, None);

        // A late report from gen1 with a high revision cannot advance gen2.
        let mut late_gen1 = ApplicationProgress::for_admission(identity, gen1);
        assert!(late_gen1.advance(ApplicationProgressPhase::RuntimePrepared, 99));
        assert!(late_gen1.advance(ApplicationProgressPhase::RuntimeReady, 99));
        assert!(!held.absorb(&late_gen1));
        assert_eq!(held.runtime_prepared, None);
        assert_eq!(held.runtime_ready, None);
    }

    #[test]
    fn an_https_listener_installation_keeps_the_newest_revision_whatever_its_outcome() {
        let identity = ClusterNodeIdentity::new(
            ClusterNodeName::parse("node-a")
                .assured("the test node name follows the public node-name grammar"),
            nervix_models::ClusterNodeIncarnation::new(7),
        );
        let mut progress = ApplicationProgress::new(identity.clone());
        assert_eq!(
            progress.https_listener(),
            None,
            "an incarnation that attempted no installation records none"
        );
        let failed = HttpsListenerInstallation::Failed {
            revision: 4,
            reason: "bundle 'tls@2' names no certificate".to_owned(),
        };
        assert!(progress.install_https_listener(failed.clone()));
        assert!(
            !progress.install_https_listener(HttpsListenerInstallation::Installed { revision: 4 }),
            "a listener attempts each revision once, so the first outcome of a revision stays"
        );
        assert!(
            !progress.install_https_listener(HttpsListenerInstallation::Installed { revision: 3 }),
            "an earlier installation never replaces a later one"
        );
        assert_eq!(progress.https_listener(), Some(&failed));
        let installed = HttpsListenerInstallation::Installed { revision: 5 };
        assert!(
            progress.install_https_listener(installed.clone()),
            "a later success replaces the failure"
        );
        assert_eq!(progress.https_listener(), Some(&installed));

        let mut held = ApplicationProgress::new(identity.clone());
        assert!(held.install_https_listener(installed.clone()));
        let late = ApplicationProgress {
            https_listener: Some(failed),
            ..ApplicationProgress::new(identity.clone())
        };
        assert!(
            !held.absorb(&late),
            "a late report of an earlier failure leaves the newer installation"
        );
        assert_eq!(held.https_listener(), Some(&installed));
        let newer = ApplicationProgress {
            https_listener: Some(HttpsListenerInstallation::Failed {
                revision: 6,
                reason: "bundle 'tls@3' names no certificate".to_owned(),
            }),
            ..ApplicationProgress::new(identity)
        };
        assert!(
            held.absorb(&newer),
            "a report of a newer installation replaces the one held, even when it failed"
        );
        assert_eq!(held.https_listener(), newer.https_listener());
    }

    #[test]
    fn a_runtime_failure_holds_until_its_revision_or_a_later_one_is_prepared() {
        let identity = ClusterNodeIdentity::new(
            ClusterNodeName::parse("node-b")
                .assured("the test node name follows the public node-name grammar"),
            nervix_models::ClusterNodeIncarnation::new(3),
        );
        let mut progress = ApplicationProgress::new(identity.clone());
        assert!(progress.advance(ApplicationProgressPhase::RuntimePrepared, 4));
        assert!(
            !progress.fail_runtime(4, "late".to_owned()),
            "a revision the incarnation prepared cannot fail afterwards"
        );
        assert!(progress.fail_runtime(5, "first".to_owned()));
        assert!(
            !progress.fail_runtime(5, "first".to_owned()),
            "the same failure again changes nothing"
        );
        assert!(
            progress.fail_runtime(5, "retried".to_owned()),
            "a later attempt at the same revision reports its own reason"
        );
        assert!(
            !progress.fail_runtime(4, "earlier".to_owned()),
            "an earlier revision's failure never replaces a later one"
        );
        assert_eq!(
            progress.runtime_failure(),
            Some(&RuntimeApplicationFailure {
                revision: 5,
                reason: "retried".to_owned(),
            })
        );

        let mut held = ApplicationProgress::new(identity);
        assert!(held.absorb(&progress), "a held report takes the failure");
        assert_eq!(held.runtime_failure(), progress.runtime_failure());

        assert!(progress.advance(ApplicationProgressPhase::RuntimePrepared, 5));
        assert_eq!(
            progress.runtime_failure(),
            None,
            "preparing the failed revision ends its failure"
        );
        assert!(held.absorb(&progress));
        assert_eq!(
            held.runtime_failure(),
            None,
            "a later report that prepared the revision ends the failure it held"
        );
    }

    #[test]
    fn an_incarnation_that_refused_the_committed_graphs_runs_none_until_it_prepares_a_revision() {
        let identity = ClusterNodeIdentity::new(
            ClusterNodeName::parse("node-c")
                .assured("the test node name follows the public node-name grammar"),
            nervix_models::ClusterNodeIncarnation::new(2),
        );
        let mut progress = ApplicationProgress::new(identity.clone());
        assert!(
            !progress.runs_no_graph() && !progress.runs_nothing_of(0),
            "an incarnation that has built no revision yet may still build the current one"
        );
        assert!(progress.refuse_graphs(5));
        assert!(
            !progress.refuse_graphs(5),
            "refusing the same revision again changes nothing"
        );
        assert!(
            !progress.refuse_graphs(4),
            "an earlier revision's refusal never replaces a later one"
        );
        assert!(progress.runs_no_graph());
        assert!(progress.runs_nothing_of(4) && progress.runs_nothing_of(5));
        assert!(
            !progress.runs_nothing_of(6),
            "a revision the incarnation has not refused may give it graphs to run"
        );
        let refusal = progress.clone();

        let mut held = ApplicationProgress::new(identity);
        assert!(held.absorb(&refusal), "a held report takes the refusal");
        assert!(held.runs_nothing_of(5));

        assert!(progress.advance(ApplicationProgressPhase::RuntimePrepared, 6));
        assert!(!progress.runs_no_graph());
        assert!(
            !progress.refuse_graphs(7) && !progress.runs_no_graph(),
            "an incarnation that built graphs keeps running them when it refuses a later revision"
        );
        assert!(held.absorb(&progress));
        assert!(!held.runs_no_graph());
        assert!(
            !held.absorb(&refusal) && !held.runs_no_graph(),
            "a late report of the refusal does not take back the graphs the incarnation built \
             since"
        );
    }
}
