//! The node's reload of the files it was started with, on request.
//!
//! Layer: edges.
//!
//! - **Owns.** Admitting reload requests (SIGHUP, or the request the owner of an in-process node
//!   makes): one attempt at a time, the requests made during an attempt served together by one more
//!   attempt, a request made before the node can serve it held until it can, and no request
//!   admitted once the node's stop is requested. An attempt reads every participant's files once,
//!   checks every participant in the same round, applies the checked candidates only when every
//!   check passed, and logs one terminal outcome.
//! - **Depends on.** The participants' owners: the interconnect credentials and the node's
//!   prerequisite publication, the certificates of the client-session and web-console listeners,
//!   the node's name resolver and its storage keys; the shutdown coordinator's stop request.
//! - **Must not know.** How a participant reads or validates its files, or what its material
//!   protects.
//!
//! The interconnect checks its candidate again when it publishes it, against the clock, so its
//! apply is the only one that can refuse. It is applied first: a refusal then leaves every
//! participant on its previous configuration. Every other apply is a publication that cannot fail.
//! An attempt that has started to apply finishes, so a stop never leaves a set half applied, and
//! an attempt still reading is abandoned when the node's stop is requested, so a file read that
//! never returns holds up neither the stop nor the process's exit.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::fmt;

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_dns::{DnsConfigurationError, DnsResolver, PreparedResolution};
use nervix_models::ClusterNodeName;
use nervix_primitives::sync::watch;
use tracing::{info, warn};

use super::{
    shutdown::ShutdownCoordinator,
    storage_keys::{StorageKeyCandidate, StorageKeyReload, StorageKeyReloadError},
    tls::{
        InterconnectCandidate, InterconnectCredentials, InterconnectCredentialsError,
        ListenerCertificate, ListenerCertificateCandidate, TlsMaterialError,
    },
};

/// Where reload requests for one node are made, where its reload owner finds them, and where the
/// attempts it finished are told. Clones share the requests.
#[derive(Clone)]
pub struct FileReloadRequests {
    /// The number of requests made so far.
    requests: watch::Sender<u64>,
    /// Subscribed when the requests were created, so every request made since then, also one made
    /// before the node serves requests, is unseen by the receiver its reload owner clones from it.
    unserved: watch::Receiver<u64>,
    /// The attempt the owner finished last, once it finished one.
    finished: watch::Sender<Option<FinishedReload>>,
}

/// One request to reload a node's files, by its place among the requests made.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ReloadRequest(u64);

/// How an attempt that read and checked the node's files ended.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReloadVerdict {
    /// Every file passed, and the participants that changed were applied; none changed when
    /// `changed` is empty.
    Applied { changed: Vec<ReloadParticipant> },
    /// A file did not pass, so the node keeps every file it had.
    Refused,
}

/// The attempt a node finished last: every request made before it began reading, and its verdict.
#[derive(Clone, Debug, Eq, PartialEq)]
struct FinishedReload {
    served: ReloadRequest,
    verdict: ReloadVerdict,
}

impl Default for FileReloadRequests {
    fn default() -> Self {
        let (requests, unserved) = watch::channel(0);
        Self {
            requests,
            unserved,
            finished: watch::Sender::new(None),
        }
    }
}

impl fmt::Debug for FileReloadRequests {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("FileReloadRequests")
    }
}

impl FileReloadRequests {
    /// Asks the node to reload its files. Never waits: the requests made while an attempt runs are
    /// served together by one more attempt.
    pub fn request(&self) -> ReloadRequest {
        let mut made = 0;
        self.requests.send_modify(|requests| {
            *requests = requests
                .checked_add(1)
                .assured("a node is asked to reload far fewer times than a u64 counts");
            made = *requests;
        });
        ReloadRequest(made)
    }

    /// Waits until an attempt that began reading after `request` was made finished, and returns its
    /// verdict. Waits for ever on a node that stopped serving requests.
    pub async fn finished(&self, request: ReloadRequest) -> ReloadVerdict {
        let mut finished = self.finished.subscribe();
        let served = finished
            .wait_for(|finished| {
                finished
                    .as_ref()
                    .is_some_and(|finished| finished.served >= request)
            })
            .await
            .assured("the requests keep the sender of the attempts they tell");
        served
            .as_ref()
            .map(|finished| finished.verdict.clone())
            .verified("the wait above returned a finished attempt")
    }

    /// A receiver to which every request made since the requests were created is unseen.
    pub(in crate::application) fn unserved(&self) -> watch::Receiver<u64> {
        self.unserved.clone()
    }

    fn tell_finished(&self, served: ReloadRequest, verdict: ReloadVerdict) {
        self.finished
            .send_replace(Some(FinishedReload { served, verdict }));
    }
}

/// A subsystem whose files a reload reads.
#[derive(Clone, Copy, Debug, Eq, PartialEq, strum::Display)]
pub enum ReloadParticipant {
    #[strum(serialize = "interconnect credentials")]
    InterconnectCredentials,
    #[strum(serialize = "client session certificate")]
    ClientSessionCertificate,
    #[strum(serialize = "web console certificate")]
    WebConsoleCertificate,
    #[strum(serialize = "name resolution")]
    NameResolution,
    #[strum(serialize = "storage keys")]
    StorageKeys,
}

/// Every subsystem a reload reads files for. An optional one is present when the node was started
/// with its files.
pub(in crate::application) struct ReloadParticipants {
    pub(in crate::application) interconnect: InterconnectCredentials,
    pub(in crate::application) client_session: Option<ListenerCertificate>,
    pub(in crate::application) web_console: Option<ListenerCertificate>,
    pub(in crate::application) resolver: DnsResolver,
    pub(in crate::application) storage_keys: Option<StorageKeyReload>,
}

/// Why one participant's files cannot be applied.
#[derive(Debug)]
enum ParticipantRefusal {
    Interconnect(Report<InterconnectCredentialsError>),
    ClientSession(Report<TlsMaterialError>),
    WebConsole(Report<TlsMaterialError>),
    NameResolution(Report<DnsConfigurationError>),
    StorageKeys(Report<StorageKeyReloadError>),
}

impl ParticipantRefusal {
    fn cause(&self) -> &dyn fmt::Display {
        match self {
            Self::Interconnect(error) => error,
            Self::ClientSession(error) | Self::WebConsole(error) => error,
            Self::NameResolution(error) => error,
            Self::StorageKeys(error) => error,
        }
    }

    fn participant(&self) -> ReloadParticipant {
        match self {
            Self::Interconnect(_) => ReloadParticipant::InterconnectCredentials,
            Self::ClientSession(_) => ReloadParticipant::ClientSessionCertificate,
            Self::WebConsole(_) => ReloadParticipant::WebConsoleCertificate,
            Self::NameResolution(_) => ReloadParticipant::NameResolution,
            Self::StorageKeys(_) => ReloadParticipant::StorageKeys,
        }
    }
}

impl fmt::Display for ParticipantRefusal {
    /// The participant and its whole typed cause, which names an input by its role and never
    /// shows the material read.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {:#}", self.participant(), self.cause())
    }
}

/// Every refusal of one round of checks, in participant order.
#[derive(Debug)]
pub(in crate::application) struct Refusals(Vec<ParticipantRefusal>);

impl Refusals {
    /// The candidate of a check that passed, or nothing once the check's refusal is recorded.
    fn passed<Candidate, Cause>(
        &mut self,
        checked: Result<Candidate, Report<Cause>>,
        refusal: fn(Report<Cause>) -> ParticipantRefusal,
    ) -> Option<Candidate> {
        match checked {
            Ok(candidate) => Some(candidate),
            Err(error) => {
                self.0.push(refusal(error));
                None
            }
        }
    }
}

impl fmt::Display for Refusals {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut separator = "";
        for refusal in &self.0 {
            write!(formatter, "{separator}{refusal}")?;
            separator = "; ";
        }
        Ok(())
    }
}

/// The candidates of a round of checks that every participant passed.
struct Candidates {
    interconnect: InterconnectCandidate,
    client_session: Option<ListenerCertificateCandidate>,
    web_console: Option<ListenerCertificateCandidate>,
    resolver: PreparedResolution,
    storage_keys: Option<StorageKeyCandidate>,
}

/// What one round of checks found, before anything is applied.
pub(in crate::application) struct CheckedFiles {
    interconnect: Result<InterconnectCandidate, Report<InterconnectCredentialsError>>,
    client_session: Option<Result<ListenerCertificateCandidate, Report<TlsMaterialError>>>,
    web_console: Option<Result<ListenerCertificateCandidate, Report<TlsMaterialError>>>,
    resolver: Result<PreparedResolution, Report<DnsConfigurationError>>,
    storage_keys: Option<Result<StorageKeyCandidate, Report<StorageKeyReloadError>>>,
}

impl CheckedFiles {
    /// The candidates, when every participant passed its check; otherwise every refusal.
    fn into_candidates(self) -> Result<Candidates, Refusals> {
        let mut refusals = Refusals(Vec::new());
        let interconnect = refusals.passed(self.interconnect, ParticipantRefusal::Interconnect);
        let client_session = match self.client_session {
            Some(checked) => refusals.passed(checked, ParticipantRefusal::ClientSession),
            None => None,
        };
        let web_console = match self.web_console {
            Some(checked) => refusals.passed(checked, ParticipantRefusal::WebConsole),
            None => None,
        };
        let resolver = refusals.passed(self.resolver, ParticipantRefusal::NameResolution);
        let storage_keys = match self.storage_keys {
            Some(checked) => refusals.passed(checked, ParticipantRefusal::StorageKeys),
            None => None,
        };
        if !refusals.0.is_empty() {
            return Err(refusals);
        }
        Ok(Candidates {
            interconnect: interconnect
                .verified("no refusal was recorded, so the interconnect passed its check"),
            client_session,
            web_console,
            resolver: resolver
                .verified("no refusal was recorded, so name resolution passed its check"),
            storage_keys,
        })
    }
}

/// How one attempt ended.
#[derive(Debug)]
pub(in crate::application) enum ReloadOutcome {
    /// Every participant passed and the changed ones were applied; none changed when `changed` is
    /// empty.
    Applied { changed: Vec<ReloadParticipant> },
    /// At least one participant failed its check, so none was applied.
    Refused(Refusals),
    /// The interconnect refused its checked candidate when it published it, so none was applied.
    RefusedOnPublication(Report<InterconnectCredentialsError>),
}

impl ReloadOutcome {
    fn verdict(&self) -> ReloadVerdict {
        match self {
            Self::Applied { changed } => ReloadVerdict::Applied {
                changed: changed.clone(),
            },
            Self::Refused(_) | Self::RefusedOnPublication(_) => ReloadVerdict::Refused,
        }
    }

    /// Logs the attempt's one terminal outcome.
    fn report(&self, node_id: &ClusterNodeName) {
        match self {
            Self::Applied { changed } if changed.is_empty() => {
                info!(%node_id, "node file reload found no change");
            }
            Self::Applied { changed } => {
                info!(
                    %node_id,
                    changed = %ChangedParticipants(changed),
                    "node file reload applied"
                );
            }
            Self::Refused(refusals) => {
                warn!(
                    %node_id,
                    refused = %refusals,
                    "node file reload refused; the node keeps every file it had"
                );
            }
            Self::RefusedOnPublication(error) => {
                warn!(
                    %node_id,
                    refused = %format_args!(
                        "{}: {error:#}",
                        ReloadParticipant::InterconnectCredentials
                    ),
                    "node file reload refused; the node keeps every file it had"
                );
            }
        }
    }
}

/// The participants an attempt changed, in the order it applied them.
struct ChangedParticipants<'changed>(&'changed [ReloadParticipant]);

impl fmt::Display for ChangedParticipants<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut separator = "";
        for participant in self.0 {
            write!(formatter, "{separator}{participant}")?;
            separator = ", ";
        }
        Ok(())
    }
}

/// One attempt's round of checks and its apply, which a node file reload runs for each request it
/// serves.
pub(in crate::application) trait FileReloadPass: Send {
    type Checked: Send;

    /// Reads and checks every input. Changes nothing.
    fn check(&self) -> impl Future<Output = Self::Checked> + Send;

    /// Applies what a round of checks found, or records why it cannot be applied.
    fn apply(&mut self, checked: Self::Checked) -> impl Future<Output = ReloadOutcome> + Send;
}

impl FileReloadPass for ReloadParticipants {
    type Checked = CheckedFiles;

    /// Reads and checks every participant's files. Every participant is checked, also after
    /// another failed, so one attempt reports every input that keeps the set from being applied.
    async fn check(&self) -> CheckedFiles {
        let interconnect = self.interconnect.check().await;
        let client_session = match &self.client_session {
            Some(certificate) => Some(certificate.check().await),
            None => None,
        };
        let web_console = match &self.web_console {
            Some(certificate) => Some(certificate.check().await),
            None => None,
        };
        let resolver = self.resolver.prepare_reload().await;
        let storage_keys = match &self.storage_keys {
            Some(keys) => Some(keys.check().await),
            None => None,
        };
        CheckedFiles {
            interconnect,
            client_session,
            web_console,
            resolver,
            storage_keys,
        }
    }

    /// Applies what a round of checks found, or records why it cannot be applied.
    async fn apply(&mut self, checked: CheckedFiles) -> ReloadOutcome {
        let candidates = match checked.into_candidates() {
            Ok(candidates) => candidates,
            Err(refusals) => {
                self.record_refusals(&refusals);
                return ReloadOutcome::Refused(refusals);
            }
        };
        let mut changed = Vec::new();
        // The only apply that can refuse goes first, so its refusal leaves everything as it was.
        match self.interconnect.apply(candidates.interconnect).await {
            Ok(true) => changed.push(ReloadParticipant::InterconnectCredentials),
            Ok(false) => {}
            Err(error) => return ReloadOutcome::RefusedOnPublication(error),
        }
        if let (Some(certificate), Some(candidate)) =
            (&self.client_session, candidates.client_session)
            && certificate.apply(candidate)
        {
            changed.push(ReloadParticipant::ClientSessionCertificate);
        }
        if let (Some(certificate), Some(candidate)) = (&self.web_console, candidates.web_console)
            && certificate.apply(candidate)
        {
            changed.push(ReloadParticipant::WebConsoleCertificate);
        }
        if self.resolver.apply_reload(candidates.resolver) {
            changed.push(ReloadParticipant::NameResolution);
        }
        if let (Some(keys), Some(candidate)) = (&mut self.storage_keys, candidates.storage_keys)
            && keys.apply(candidate)
        {
            changed.push(ReloadParticipant::StorageKeys);
        }
        ReloadOutcome::Applied { changed }
    }

}

impl ReloadParticipants {
    /// A storage key refusal of its own is what the key observations count; a refusal elsewhere
    /// changes nothing the keys report.
    fn record_refusals(&mut self, refusals: &Refusals) {
        let Some(keys) = &mut self.storage_keys else {
            return;
        };
        for refusal in &refusals.0 {
            if let ParticipantRefusal::StorageKeys(error) = refusal {
                keys.record_refusal(error);
            }
        }
    }
}

/// The task that serves one node's reload requests until the node's stop is requested.
pub(in crate::application) struct NodeFileReload<Pass = ReloadParticipants> {
    node_id: ClusterNodeName,
    pass: Pass,
    requests: FileReloadRequests,
    unserved: watch::Receiver<u64>,
    shutdown: ShutdownCoordinator,
}

impl<Pass: FileReloadPass> NodeFileReload<Pass> {
    pub(in crate::application) fn new(
        node_id: ClusterNodeName,
        pass: Pass,
        requests: &FileReloadRequests,
        shutdown: ShutdownCoordinator,
    ) -> Self {
        Self {
            node_id,
            pass,
            requests: requests.clone(),
            unserved: requests.unserved(),
            shutdown,
        }
    }

    /// Serves reload requests, one attempt at a time, until the node's stop is requested.
    pub(in crate::application) async fn serve(mut self) {
        loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                biased;
                _ = self.shutdown.requested() => return,
                changed = self.unserved.changed() => {
                    // Every requester is gone, so no request can come.
                    if changed.is_err() {
                        return;
                    }
                }
            }
            // This attempt reads every file after this point, so it serves every request made so
            // far, and marks them seen so they wake no other attempt. A request made from here on
            // is served by the next attempt, since this one may already have read what it asks for.
            let served = ReloadRequest(*self.unserved.borrow_and_update());
            let checked = nervix_primitives::select! {
                biased;
                _ = self.shutdown.requested() => {
                    info!(
                        node_id = %self.node_id,
                        "node file reload abandoned because the node is stopping"
                    );
                    return;
                }
                checked = self.pass.check() => checked,
            };
            let outcome = self.pass.apply(checked).await;
            outcome.report(&self.node_id);
            self.requests.tell_finished(served, outcome.verdict());
        }
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
#[path = "node_file_reload_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "node_file_reload_shuttle_tests.rs"]
mod shuttle_tests;
