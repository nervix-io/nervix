//! The one exchange a coordinator uses for every drain it asks a peer about.
//!
//! Layer: control plane.
//! - **Owns.** Multiplexing questions, their progress, answers and cancellation on a management
//!   stream, and the dispatch of each question to the local owner that answers it.
//! - **Depends on.** Typed interconnect streams, the local gate owner, the runtime's domain drain,
//!   drop report and domain stop owners, and leadership.
//! - **Must not know.** The work types the node counts while it drains.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "coordinates drains across peers"),
    nervix::context(
        lifecycle,
        reason = "one registration per outstanding question for each peer, with no queued status \
                  history"
    )
)]

use std::{collections::BTreeMap, convert::Infallible};

use futures_util::{
    future::BoxFuture,
    stream::{self, FuturesUnordered},
};
use nervix_interconnect::{
    AskedHold, ChargedItem, DomainDrainStatusEnvelope, DrainExchange, DrainProgress, DrainQuestion,
    DrainStatus, DrainUpdate, DrainWatch, DuplexItems, DuplexReceiver, DuplexResponses,
    DuplexSender, HandlerRegistrationError, InterconnectDuplexRequest as _,
    PartitionTransitionDrainRequest, PartitionTransitionDrainStatus, PausedDomainDrainRequest,
    PublicationRehearsalRequest, RecordDeliveryRequest, RequestContext, StreamHandlerError,
    Transport, TransportError,
    backup::{BackupCutDrainRequest, BackupDrainStatus},
    domain_stop::{StopDrainRequest, StopDrainStatus, StopReportAnswer, StopReportRequest},
    domain_sync::{UnitCopyRequest, UnitCopyStatus, UnitSyncRequest, UnitSyncStatus},
    entity_drop::{DropReportAnswer, DropReportRequest},
    state_change::{StateChangeRunAnswer, StateChangeRunRequest},
};
use nervix_primitives::{
    sync::{Arc, CancellationToken, Notify, blocking::Mutex, watch},
    task::TaskTracker,
};

use super::*;

type DrainAnswer = Result<DrainStatus, RemoteOperationFailure>;

/// A question the drain exchange carries, and the status its node reads while it holds the
/// question and answers it with.
pub(in crate::application) trait AskedDrain: Clone {
    type Status;

    /// What the question asks about, as the coordinator's log names it.
    const KIND: &'static str;

    fn domain(&self) -> &DomainName;

    fn into_watch(self) -> DrainWatch;

    /// The status of this question that `status` carries, or nothing when it belongs to another
    /// kind of question.
    fn status_of(status: DrainStatus) -> Option<Self::Status>;
}

impl AskedDrain for EntityDrainRequest {
    type Status = EntityDrainStatusEnvelope;

    const KIND: &'static str = "entity gate drain";

    fn domain(&self) -> &DomainName {
        &self.domain
    }

    fn into_watch(self) -> DrainWatch {
        DrainWatch::Entity(self)
    }

    fn status_of(status: DrainStatus) -> Option<Self::Status> {
        match status {
            DrainStatus::Entity(status) => Some(status),
            _ => None,
        }
    }
}

impl AskedDrain for PausedDomainDrainRequest {
    type Status = DomainDrainStatusEnvelope;

    const KIND: &'static str = "paused domain drain";

    fn domain(&self) -> &DomainName {
        &self.domain
    }

    fn into_watch(self) -> DrainWatch {
        DrainWatch::PausedDomain(self)
    }

    fn status_of(status: DrainStatus) -> Option<Self::Status> {
        match status {
            DrainStatus::PausedDomain(status) => Some(status),
            _ => None,
        }
    }
}

impl AskedDrain for BackupCutDrainRequest {
    type Status = BackupDrainStatus;

    const KIND: &'static str = "backup cut drain";

    fn domain(&self) -> &DomainName {
        &self.domain
    }

    fn into_watch(self) -> DrainWatch {
        DrainWatch::BackupCut(self)
    }

    fn status_of(status: DrainStatus) -> Option<Self::Status> {
        match status {
            DrainStatus::BackupCut(status) => Some(status),
            _ => None,
        }
    }
}

impl AskedDrain for PartitionTransitionDrainRequest {
    type Status = PartitionTransitionDrainStatus;

    const KIND: &'static str = "partition transition drain";

    fn domain(&self) -> &DomainName {
        &self.domain
    }

    fn into_watch(self) -> DrainWatch {
        DrainWatch::PartitionTransition(self)
    }

    fn status_of(status: DrainStatus) -> Option<Self::Status> {
        match status {
            DrainStatus::PartitionTransition(status) => Some(status),
            _ => None,
        }
    }
}

impl AskedDrain for DropReportRequest {
    type Status = DropReportAnswer;

    const KIND: &'static str = "drop report";

    fn domain(&self) -> &DomainName {
        &self.domain
    }

    fn into_watch(self) -> DrainWatch {
        DrainWatch::DropReport(self)
    }

    fn status_of(status: DrainStatus) -> Option<Self::Status> {
        match status {
            DrainStatus::DropReport(answer) => Some(answer),
            _ => None,
        }
    }
}

impl AskedDrain for StopDrainRequest {
    type Status = StopDrainStatus;

    const KIND: &'static str = "stop drain";

    fn domain(&self) -> &DomainName {
        &self.domain
    }

    fn into_watch(self) -> DrainWatch {
        DrainWatch::StopDrain(self)
    }

    fn status_of(status: DrainStatus) -> Option<Self::Status> {
        match status {
            DrainStatus::StopDrain(status) => Some(status),
            _ => None,
        }
    }
}

impl AskedDrain for StopReportRequest {
    type Status = StopReportAnswer;

    const KIND: &'static str = "stop report";

    fn domain(&self) -> &DomainName {
        &self.domain
    }

    fn into_watch(self) -> DrainWatch {
        DrainWatch::StopReport(self)
    }

    fn status_of(status: DrainStatus) -> Option<Self::Status> {
        match status {
            DrainStatus::StopReport(answer) => Some(answer),
            _ => None,
        }
    }
}

impl AskedDrain for StateChangeRunRequest {
    type Status = StateChangeRunAnswer;

    const KIND: &'static str = "state change run";

    fn domain(&self) -> &DomainName {
        &self.domain
    }

    fn into_watch(self) -> DrainWatch {
        DrainWatch::StateChange(self)
    }

    fn status_of(status: DrainStatus) -> Option<Self::Status> {
        match status {
            DrainStatus::StateChange(answer) => Some(answer),
            _ => None,
        }
    }
}

impl AskedDrain for UnitSyncRequest {
    type Status = UnitSyncStatus;

    const KIND: &'static str = "unit sync";

    fn domain(&self) -> &DomainName {
        &self.domain
    }

    fn into_watch(self) -> DrainWatch {
        DrainWatch::UnitSync(self)
    }

    fn status_of(status: DrainStatus) -> Option<Self::Status> {
        match status {
            DrainStatus::UnitSync(status) => Some(status),
            _ => None,
        }
    }
}

impl AskedDrain for UnitCopyRequest {
    type Status = UnitCopyStatus;

    const KIND: &'static str = "unit copy";

    fn domain(&self) -> &DomainName {
        &self.domain
    }

    fn into_watch(self) -> DrainWatch {
        DrainWatch::UnitCopy(self)
    }

    fn status_of(status: DrainStatus) -> Option<Self::Status> {
        match status {
            DrainStatus::UnitCopy(status) => Some(status),
            _ => None,
        }
    }
}

/// A node asked to deliver records announces nothing and never answers, so no status is this
/// question's.
impl AskedDrain for RecordDeliveryRequest {
    type Status = Infallible;

    const KIND: &'static str = "record delivery";

    fn domain(&self) -> &DomainName {
        &self.domain
    }

    fn into_watch(self) -> DrainWatch {
        DrainWatch::RecordDelivery(self)
    }

    fn status_of(_: DrainStatus) -> Option<Self::Status> {
        None
    }
}

/// The answer carries nothing: the leader reads from its own clock how long the step took.
impl AskedDrain for PublicationRehearsalRequest {
    type Status = ();

    const KIND: &'static str = "publication rehearsal";

    fn domain(&self) -> &DomainName {
        &self.domain
    }

    fn into_watch(self) -> DrainWatch {
        DrainWatch::PublicationRehearsal(self)
    }

    fn status_of(status: DrainStatus) -> Option<Self::Status> {
        match status {
            DrainStatus::PublicationRehearsal => Some(()),
            _ => None,
        }
    }
}

/// What a coordinator retains about one question: the latest progress until the answer, or how
/// the connection that carried it ended.
#[derive(Clone)]
enum QuestionUpdate {
    Pending(DrainStatus),
    Answered(DrainAnswer),
    ConnectionEnded(String),
}

impl QuestionUpdate {
    fn is_terminal(&self) -> bool {
        match self {
            Self::Pending(_) => false,
            Self::Answered(_) | Self::ConnectionEnded(_) => true,
        }
    }
}

struct PendingQuestion {
    watch: DrainWatch,
    answer: watch::Sender<Option<QuestionUpdate>>,
}

impl PendingQuestion {
    fn answered(&self) -> bool {
        matches!(self.answer.borrow().as_ref(), Some(update) if update.is_terminal())
    }

    fn publish(&self, update: QuestionUpdate) {
        self.answer.send_if_modified(|current| {
            if matches!(current, Some(update) if update.is_terminal()) {
                return false;
            }
            *current = Some(update);
            true
        });
    }
}

#[derive(Default)]
struct PeerQuestions {
    pending: Mutex<BTreeMap<CoordinationIdentity, Arc<PendingQuestion>>>,
    changed: Notify,
}

/// One progress slot per peer, regardless of how many drains are outstanding. A map entry owns one
/// question and one replaceable update per outstanding drain. No update has a separate queue.
#[derive(Default)]
pub(in crate::application) struct DrainPeers {
    peers: Arc<Mutex<BTreeMap<ClusterNodeName, Arc<PeerQuestions>>>>,
    exchanges: TaskTracker,
}

struct RegisteredQuestion {
    peer: Arc<PeerQuestions>,
    question: Arc<PendingQuestion>,
}

impl Drop for RegisteredQuestion {
    fn drop(&mut self) {
        self.peer
            .pending
            .lock()
            .remove(self.question.watch.coordination());
        self.peer.changed.notify_waiters();
    }
}

/// When a coordinator asks a node again after the node's question ended without an answer.
/// Nothing is asked again on a timer. An operation with a ceiling ends a wait for an event that
/// never comes by it, and a statement that changes state ends one when it is cancelled. The
/// rehearsal of a failed topology publication has none, and ends once an input of that publication
/// changes. A `SYNC` has none either, and waits until it is cancelled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::application) enum AskAgain {
    /// At once.
    Now,
    /// Once membership lists the node live again: its question ended because it left.
    OnceLive,
    /// Once the node's run that the question reached ended, by a restart or by leaving, and the
    /// node is live again: the question failed in a way that repeats while that run lasts. With
    /// no run known, once the node left and returned.
    AfterRunEnds(Option<u64>),
}

impl AskAgain {
    pub(in crate::application) async fn wait(
        self,
        interconnect: &Transport,
        node: &ClusterNodeName,
    ) {
        match self {
            Self::Now => {}
            Self::OnceLive => interconnect.target_returned(node).await,
            Self::AfterRunEnds(Some(run)) => {
                interconnect.peer_run_ended(node, run).await;
                interconnect.target_returned(node).await;
            }
            Self::AfterRunEnds(None) => {
                interconnect.target_left(node).await;
                interconnect.target_returned(node).await;
            }
        }
    }
}

/// Why a node's question ended without its answer.
#[derive(Debug, thiserror::Error)]
pub(in crate::application) enum DrainAskError {
    /// The exchange's report is beneath.
    #[error("the drain question to node '{node}' ended without an answer")]
    Unanswered { node: ClusterNodeName },
    #[error("node '{node}' refused the drain question: {failure}")]
    Refused {
        node: ClusterNodeName,
        failure: RemoteOperationFailure,
    },
    #[error("node '{node}' answered a drain question that stands until it is withdrawn")]
    AnsweredStanding { node: ClusterNodeName },
    /// The interconnect's report is beneath.
    #[error("this node could not identify a drain question to node '{node}'")]
    Identity { node: ClusterNodeName },
}

/// A question that ended without its answer, and when to ask its node again.
pub(in crate::application) struct UnansweredDrain {
    pub(in crate::application) report: Report<DrainAskError>,
    pub(in crate::application) ask_again: AskAgain,
}

impl UnansweredDrain {
    /// A question this node, `node`, asked itself and refused, as it does only while it stops.
    pub(in crate::application) fn refused_here(
        node: &ClusterNodeName,
        failure: RemoteOperationFailure,
    ) -> Self {
        Self {
            report: Report::new(DrainAskError::Refused {
                node: node.clone(),
                failure,
            }),
            ask_again: AskAgain::AfterRunEnds(None),
        }
    }

    /// A standing question that `node`'s run `run` answered, which a node never does.
    pub(in crate::application) fn answered_standing(
        node: &ClusterNodeName,
        run: Option<u64>,
    ) -> Self {
        Self {
            report: Report::new(DrainAskError::AnsweredStanding { node: node.clone() }),
            ask_again: AskAgain::AfterRunEnds(run),
        }
    }
}

/// A question asked of a peer, with the run of the peer it reached.
pub(in crate::application) struct AskedPeer<Status> {
    pub(in crate::application) run: Option<u64>,
    pub(in crate::application) answer: Result<Status, UnansweredDrain>,
}

impl SessionServiceImpl {
    /// Asks peer `node` the question `question` builds from a fresh coordination identity, and
    /// waits for its answer, reporting each reading the node announces meanwhile to `observe`.
    pub(in crate::application) async fn ask_peer_drain<Asked: AskedDrain>(
        &self,
        node: &ClusterNodeName,
        question: impl FnOnce(CoordinationIdentity) -> Asked,
        observe: impl FnMut(Asked::Status),
    ) -> AskedPeer<Asked::Status> {
        // The run is read before the question goes out: a restart after it ends the run the
        // question reached, so a failure asks again at once rather than waiting for the next run.
        let run = self.inner.interconnect.peer_run(node);
        let coordination = match self.inner.interconnect.next_coordination_identity() {
            Ok(coordination) => coordination,
            Err(error) => {
                return AskedPeer {
                    run,
                    answer: Err(UnansweredDrain {
                        report: error
                            .change_context(DrainAskError::Identity { node: node.clone() }),
                        ask_again: AskAgain::AfterRunEnds(run),
                    }),
                };
            }
        };
        let question = question(coordination);
        tracing::debug!(
            %node,
            domain = question.domain().as_str(),
            kind = Asked::KIND,
            "drain question asked"
        );
        let answer = match self
            .inner
            .drain_peers
            .ask(self, node, question, observe)
            .await
        {
            Ok(Ok(status)) => Ok(status),
            Ok(Err(failure)) => Err(UnansweredDrain {
                report: Report::new(DrainAskError::Refused {
                    node: node.clone(),
                    failure,
                }),
                ask_again: AskAgain::AfterRunEnds(run),
            }),
            Err(error) => {
                let ask_again = match error.current_context() {
                    RequestError::TargetLeft { .. } => AskAgain::OnceLive,
                    _ => AskAgain::AfterRunEnds(run),
                };
                Err(UnansweredDrain {
                    report: error.change_context(DrainAskError::Unanswered { node: node.clone() }),
                    ask_again,
                })
            }
        };
        AskedPeer { run, answer }
    }
}

impl DrainPeers {
    /// The node can still ask its peers while moving its own work. Reap the exchange tasks after
    /// the move phase ends and the drain-support signal is cancelled.
    pub(in crate::application) async fn finish(&self) {
        {
            let _peers = self.peers.lock();
            self.exchanges.close();
        }
        self.exchanges.wait().await;
    }

    fn register(
        &self,
        service: &SessionServiceImpl,
        node: &ClusterNodeName,
        watch: DrainWatch,
    ) -> Result<RegisteredQuestion, Report<RequestError>> {
        use std::collections::btree_map::Entry;

        let mut peers = self.peers.lock();
        if self.exchanges.is_closed() || service.inner.drain_support_shutdown.is_cancelled() {
            return Err(shutting_down_error(node));
        }
        let (peer, new) = match peers.entry(node.clone()) {
            Entry::Occupied(entry) => (entry.get().clone(), false),
            Entry::Vacant(entry) => (
                entry.insert(Arc::new(PeerQuestions::default())).clone(),
                true,
            ),
        };
        let (answer, _) = watch::channel(None);
        let question = Arc::new(PendingQuestion { watch, answer });
        {
            let mut pending = peer.pending.lock();
            match pending.entry(question.watch.coordination().clone()) {
                Entry::Vacant(entry) => {
                    entry.insert(question.clone());
                }
                Entry::Occupied(_) => {
                    return Err(Report::new(RequestError::Stream {
                        node: node.clone(),
                        request: DrainExchange::NAME,
                        reason: "a drain question with this identity is already outstanding"
                            .to_owned(),
                    }));
                }
            }
        }
        if new {
            self.exchanges.spawn(run_peer_exchange(
                service.inner.interconnect.clone(),
                node.clone(),
                self.peers.clone(),
                peer.clone(),
                service.inner.drain_support_shutdown.clone(),
            ));
        }
        drop(peers);
        peer.changed.notify_waiters();
        Ok(RegisteredQuestion { peer, question })
    }

    /// Asks `node` the `question` and waits for its answer, reporting each reading the node
    /// announces meanwhile to `observe`. The question is cancelled on the peer when the caller
    /// drops the future.
    pub(in crate::application) async fn ask<Asked: AskedDrain>(
        &self,
        service: &SessionServiceImpl,
        node: &ClusterNodeName,
        question: Asked,
        mut observe: impl FnMut(Asked::Status),
    ) -> Result<Result<Asked::Status, RemoteOperationFailure>, Report<RequestError>> {
        let target_left = service.inner.interconnect.target_left(node);
        tokio::pin!(target_left);
        if !service.inner.interconnect.target_is_live(node) {
            return Err(target_left_error(node));
        }
        let registered = self.register(service, node, question.into_watch())?;
        let mut answers = registered.question.answer.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            let answer = answers.borrow_and_update().clone();
            match answer {
                Some(QuestionUpdate::Pending(status)) => match Asked::status_of(status) {
                    Some(status) => observe(status),
                    None => return Err(foreign_status_error(node)),
                },
                Some(QuestionUpdate::Answered(Ok(status))) => {
                    return match Asked::status_of(status) {
                        Some(status) => Ok(Ok(status)),
                        None => Err(foreign_status_error(node)),
                    };
                }
                Some(QuestionUpdate::Answered(Err(failure))) => return Ok(Err(failure)),
                Some(QuestionUpdate::ConnectionEnded(reason)) => {
                    if !service.inner.interconnect.target_is_live(node) {
                        return Err(target_left_error(node));
                    }
                    return Err(Report::new(RequestError::Stream {
                        node: node.clone(),
                        request: DrainExchange::NAME,
                        reason,
                    }));
                }
                None => {}
            }
            nervix_primitives::select! {
                biased;
                () = service.inner.drain_support_shutdown.cancelled() => {
                    return Err(shutting_down_error(node));
                }
                () = &mut target_left => {
                    return Err(target_left_error(node));
                }
                _ = answers.changed() => {}
            }
        }
    }
}

fn target_left_error(node: &ClusterNodeName) -> Report<RequestError> {
    Report::new(RequestError::TargetLeft {
        node: node.clone(),
        request: DrainExchange::NAME,
    })
}

/// A peer that answered a question with the status of another kind of question broke the
/// exchange's contract.
fn foreign_status_error(node: &ClusterNodeName) -> Report<RequestError> {
    Report::new(RequestError::Stream {
        node: node.clone(),
        request: DrainExchange::NAME,
        reason: "the peer answered a drain question with another question's status".to_owned(),
    })
}

fn shutting_down_error(node: &ClusterNodeName) -> Report<RequestError> {
    Report::new(RequestError::ShuttingDown {
        node: node.clone(),
        request: DrainExchange::NAME,
    })
}

async fn run_peer_exchange(
    transport: Transport,
    node: ClusterNodeName,
    peers: Arc<Mutex<BTreeMap<ClusterNodeName, Arc<PeerQuestions>>>>,
    peer: Arc<PeerQuestions>,
    shutdown: CancellationToken,
) {
    loop {
        let idle = async {
            loop {
                nervix_primitives::task::consume_budget().await;
                let changed = peer.changed.notified();
                if peer.pending.lock().is_empty() {
                    return;
                }
                changed.await;
            }
        };
        let error = nervix_primitives::select! {
            biased;
            () = shutdown.cancelled() => Some(shutting_down_error(&node)),
            () = idle => None,
            () = transport.target_left(&node) => {
                Some(target_left_error(&node))
            }
            result = exchange_with_peer(&transport, &node, &peer) => result.err(),
        };
        // Opening and writing in the previous exchange were dropped before a replacement can
        // reserve the peer's slot. Holding the registry across the empty check prevents a joining
        // question from missing its new owner.
        if retire_peer_exchange(&node, &peers, &peer, error) {
            return;
        }
        nervix_primitives::task::consume_budget().await;
    }
}

fn retire_peer_exchange(
    node: &ClusterNodeName,
    peers: &Mutex<BTreeMap<ClusterNodeName, Arc<PeerQuestions>>>,
    peer: &PeerQuestions,
    error: Option<Report<RequestError>>,
) -> bool {
    let mut registry = peers.lock();
    let pending = peer.pending.lock();
    if pending.is_empty() {
        registry.remove(node);
        return true;
    }
    let Some(error) = error else {
        return false;
    };
    // An actual connection loss moves the same questions onto a new connection. An application
    // refusal or malformed response is terminal for this exchange.
    match error.downcast_ref::<TransportError>() {
        Some(TransportError::Closed(_) | TransportError::Io(_)) => return false,
        Some(TransportError::Http2(error)) if error.is_io() || error.is_go_away() => return false,
        _ => {}
    }
    registry.remove(node);
    let reason = format!("{error:#}");
    for question in pending.values() {
        question.publish(QuestionUpdate::ConnectionEnded(reason.clone()));
    }
    true
}

async fn exchange_with_peer(
    transport: &Transport,
    node: &ClusterNodeName,
    peer: &PeerQuestions,
) -> Result<(), Report<RequestError>> {
    // A peer that is starting can take the stream before it registered the exchange's handler. It
    // refuses the opening until it has, and the opening is made again as a refused request is sent
    // again: at once on a new connection, or after the pause every retry towards a node waits.
    let (requests, mut answers) = transport
        .retry_duplex::<DrainExchange>(node)
        .until_answered(|| transport.open_duplex_stream(node, DrainExchange))
        .await?;
    nervix_primitives::select! {
        result = send_questions(requests, peer) => result,
        result = receive_answers(&mut answers, peer, node) => result,
    }
}

async fn send_questions(
    mut requests: DuplexSender<DrainExchange>,
    peer: &PeerQuestions,
) -> Result<(), Report<RequestError>> {
    let mut sent = BTreeMap::<CoordinationIdentity, Arc<PendingQuestion>>::new();
    loop {
        nervix_primitives::task::consume_budget().await;
        let changed = peer.changed.notified();
        let pending = peer.pending.lock().clone();
        for (identity, question) in &sent {
            if !pending.contains_key(identity) && !question.answered() {
                requests
                    .send(DrainQuestion::Cancel(identity.clone()))
                    .await?;
            }
        }
        for (identity, question) in &pending {
            if !sent.contains_key(identity) && !question.answered() {
                requests
                    .send(DrainQuestion::Watch(question.watch.clone()))
                    .await?;
            }
        }
        sent = pending;
        changed.await;
    }
}

async fn receive_answers(
    answers: &mut DuplexReceiver<DrainExchange>,
    peer: &PeerQuestions,
    node: &ClusterNodeName,
) -> Result<(), Report<RequestError>> {
    while let Some(DrainProgress {
        coordination,
        update,
    }) = answers.next().await?
    {
        nervix_primitives::task::consume_budget().await;
        let question = peer.pending.lock().get(&coordination).cloned();
        if let Some(question) = question {
            question.publish(match update {
                DrainUpdate::Pending(status) => QuestionUpdate::Pending(status),
                DrainUpdate::Answered(result) => QuestionUpdate::Answered(result),
            });
        }
    }
    Err(Report::new(RequestError::Stream {
        node: node.clone(),
        request: DrainExchange::NAME,
        reason: "the peer closed its drain answers".to_owned(),
    }))
}

#[derive(Default)]
struct PendingProgress {
    latest: Mutex<BTreeMap<CoordinationIdentity, DrainStatus>>,
    changed: Notify,
}

impl PendingProgress {
    fn report(&self, identity: &CoordinationIdentity, status: DrainStatus) {
        self.latest.lock().insert(identity.clone(), status);
        self.changed.notify_waiters();
    }
}

type LocalDrain = BoxFuture<'static, (CoordinationIdentity, Option<DrainAnswer>)>;

struct IncomingExchange {
    service: SessionServiceImpl,
    context: RequestContext,
    items: DuplexItems<DrainQuestion>,
    cancellation: BTreeMap<CoordinationIdentity, CancellationToken>,
    drains: FuturesUnordered<LocalDrain>,
    progress: Arc<PendingProgress>,
}

impl IncomingExchange {
    /// Whether the peer may ask `watch`: its identity, and that of the hold it asks about, belong to
    /// the peer's coordinator process, and a question about a recorded move's hold comes from that
    /// move's leader, as every other request about the hold does.
    fn may_ask(&self, watch: &DrainWatch) -> bool {
        if !self.context.authenticates(watch.coordination()) {
            return false;
        }
        match watch.asked_hold() {
            Some(
                AskedHold::Operation(GateOperation::Coordination(gate)) | AskedHold::Run(gate),
            ) => self.context.authenticates(gate),
            Some(AskedHold::Operation(GateOperation::Move(step))) => {
                &step.leader == self.context.peer_node_id()
            }
            None => true,
        }
    }

    /// Answers `watch` on this node, reporting its progress to the exchange until the answer.
    fn start_question(&mut self, watch: DrainWatch) {
        let identity = watch.coordination().clone();
        let service = self.service.clone();
        let progress = self.progress.clone();
        let cancelled = CancellationToken::new();
        self.cancellation
            .insert(identity.clone(), cancelled.clone());
        self.drains.push(Box::pin(async move {
            let report = |status| progress.report(&identity, status);
            let result = cancelled
                .run_until_cancelled_owned(service.answer_drain_question(watch, report))
                .await;
            (identity, result)
        }));
    }

    async fn next(&mut self) -> Option<Result<DrainProgress, Report<StreamHandlerError>>> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let changed = self.progress.changed.notified();
            if let Some((coordination, status)) = self.progress.latest.lock().pop_first() {
                return Some(Ok(DrainProgress {
                    coordination,
                    update: DrainUpdate::Pending(status),
                }));
            }
            nervix_primitives::select! {
                biased;
                Some((coordination, result)) = self.drains.next(), if !self.drains.is_empty() => {
                    self.progress.latest.lock().remove(&coordination);
                    self.cancellation.remove(&coordination);
                    if let Some(result) = result {
                        return Some(Ok(DrainProgress {
                            coordination,
                            update: DrainUpdate::Answered(result),
                        }));
                    }
                }
                item = self.items.next() => match item {
                    Ok(Some(ChargedItem { item: DrainQuestion::Watch(watch), charge }))
                        if self.may_ask(&watch) =>
                    {
                        drop(charge);
                        if self.cancellation.contains_key(watch.coordination()) {
                            continue;
                        }
                        self.start_question(watch);
                    }
                    Ok(Some(ChargedItem { item: DrainQuestion::Cancel(coordination), charge: _ }))
                        if self.context.authenticates(&coordination) =>
                    {
                        if let Some(cancel) = self.cancellation.get(&coordination) {
                            cancel.cancel();
                        }
                    }
                    Ok(Some(_)) => return Some(Err(Report::new(StreamHandlerError::new(
                        "the question does not belong to the authenticated coordinator process",
                    )))),
                    Ok(None) => return None,
                    Err(error) => return Some(Err(error)),
                },
                () = changed => {}
            }
        }
    }
}

impl SessionServiceImpl {
    pub(in crate::application) fn register_drain_handler(
        &self,
    ) -> Result<(), Report<HandlerRegistrationError>> {
        let service = self.clone();
        self.inner
            .interconnect
            .register_duplex_handler::<DrainExchange, _, _>(move |context, _, items| {
                let exchange = IncomingExchange {
                    service: service.clone(),
                    context,
                    items,
                    cancellation: BTreeMap::new(),
                    drains: FuturesUnordered::new(),
                    progress: Arc::new(PendingProgress::default()),
                };
                async move {
                    Ok(DuplexResponses::new(stream::unfold(
                        exchange,
                        |mut exchange| async move {
                            let update = exchange.next().await?;
                            Some((update, exchange))
                        },
                    )))
                }
            })
    }

    /// Answers one drain question a peer coordinator asked this node, announcing each new reading
    /// to `progress` until the answer. The exchange authenticated the question's coordination
    /// identity as the peer's, so its coordinator is the asking node.
    async fn answer_drain_question(
        &self,
        watch: DrainWatch,
        mut progress: impl FnMut(DrainStatus),
    ) -> DrainAnswer {
        #[cfg(feature = "testing")]
        if let Some(question) = crate::fault_injection::HeldDomainQuestion::of(&watch) {
            self.inner
                .runtime
                .fault_injection()
                .pause_domain_question_if_armed(
                    self.inner.consensus.local_node_id(),
                    watch.domain(),
                    question,
                )
                .await;
        }
        match watch {
            DrainWatch::Entity(request) => {
                // The question binds to the real gate before a test may hold it.
                let hold = self.inner.runtime.entity_drain(&request)?;
                #[cfg(feature = "testing")]
                self.inner
                    .runtime
                    .fault_injection()
                    .pause_entity_drain_if_armed(
                        self.inner.consensus.local_node_id(),
                        &request.domain,
                    )
                    .await;
                self.answer_local_entity_drain(hold, |status| {
                    progress(DrainStatus::Entity(status));
                })
                .await
                .map(DrainStatus::Entity)
            }
            DrainWatch::PausedDomain(request) => {
                // A standing question: the node announces its readings until the coordinator
                // withdraws it, and never answers.
                match self
                    .answer_paused_domain_drain(
                        request.coordination.coordinator(),
                        &request.domain,
                        request.revision,
                        request.step,
                        &request.ending_processors,
                        |status| {
                            progress(DrainStatus::PausedDomain(status));
                        },
                    )
                    .await? {}
            }
            DrainWatch::BackupCut(request) => self
                .answer_backup_cut_drain(
                    request.coordination.coordinator(),
                    &request.domain,
                    request.step,
                    |status| progress(DrainStatus::BackupCut(status)),
                )
                .await
                .map(DrainStatus::BackupCut),
            DrainWatch::DropReport(request) => self
                .answer_drop_report(
                    request.coordination.coordinator(),
                    &request.domain,
                    request.revision,
                    request.through_revision,
                )
                .await
                .map(DrainStatus::DropReport),
            DrainWatch::StopDrain(request) => self
                .answer_stop_drain(
                    request.coordination.coordinator(),
                    &request.domain,
                    request.began_at_revision,
                    request.step,
                    |status| progress(DrainStatus::StopDrain(status)),
                )
                .await
                .map(DrainStatus::StopDrain),
            DrainWatch::StopReport(request) => self
                .answer_stop_report(
                    request.coordination.coordinator(),
                    &request.domain,
                    request.start_version,
                )
                .await
                .map(DrainStatus::StopReport),
            DrainWatch::RecordDelivery(request) => {
                match self.answer_record_delivery(request).await? {}
            }
            DrainWatch::StateChange(request) => Ok(DrainStatus::StateChange(
                self.answer_state_change_run(request).await,
            )),
            DrainWatch::PublicationRehearsal(request) => {
                self.answer_publication_rehearsal(request).await?;
                Ok(DrainStatus::PublicationRehearsal)
            }
            DrainWatch::PartitionTransition(request) => {
                // Only the leader retires a transition, so only its question is held.
                self.wait_for_leading_coordinator(
                    request.coordination.coordinator(),
                    &request.domain,
                )
                .await?;
                let settled = self
                    .inner
                    .runtime
                    .settled_partition_holdings(
                        &request.domain,
                        &request.parametrizer,
                        request.epoch,
                        &request.units,
                    )
                    .await;
                Ok(DrainStatus::PartitionTransition(settled))
            }
            DrainWatch::UnitSync(request) => {
                let settled = self
                    .answer_unit_sync(request, |status| progress(DrainStatus::UnitSync(status)))
                    .await;
                Ok(DrainStatus::UnitSync(settled))
            }
            DrainWatch::UnitCopy(request) => {
                match self
                    .answer_unit_copy(request, |status| progress(DrainStatus::UnitCopy(status)))
                    .await? {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_interconnect::{
        DomainDrainStatusEnvelope, DrainStatus, EntityDrainRequest, EntityDrainStatusEnvelope,
        PartitionTransitionDrainRequest, PartitionTransitionDrainStatus, PausedDomainDrainRequest,
        PublicationRehearsalRequest, UnitPartitionHoldings,
        backup::{BackupCutDrainRequest, BackupDrainStatus},
        domain_stop::{StopDrainRequest, StopDrainStatus, StopReportAnswer, StopReportRequest},
        domain_sync::{UnitCopyRequest, UnitCopyStatus, UnitSyncRequest, UnitSyncStatus},
        entity_drop::{DropReportAnswer, DropReportRequest},
        state_change::{StateChangeRunAnswer, StateChangeRunRequest},
    };
    use nervix_models::{ModelKind, ModelName, NodeRef, Unit, UnitPartitionCounts};

    use super::*;

    /// Which questions take `status` as theirs, in the order entity gate, paused domain, backup
    /// cut, drop report, stop drain, stop report, partition transition, state change run,
    /// publication rehearsal, unit sync and unit copy.
    fn takers(status: &DrainStatus) -> [bool; 11] {
        [
            EntityDrainRequest::status_of(status.clone()).is_some(),
            PausedDomainDrainRequest::status_of(status.clone()).is_some(),
            BackupCutDrainRequest::status_of(status.clone()).is_some(),
            DropReportRequest::status_of(status.clone()).is_some(),
            StopDrainRequest::status_of(status.clone()).is_some(),
            StopReportRequest::status_of(status.clone()).is_some(),
            PartitionTransitionDrainRequest::status_of(status.clone()).is_some(),
            StateChangeRunRequest::status_of(status.clone()).is_some(),
            PublicationRehearsalRequest::status_of(status.clone()).is_some(),
            UnitSyncRequest::status_of(status.clone()).is_some(),
            UnitCopyRequest::status_of(status.clone()).is_some(),
        ]
    }

    /// A question takes only the status of its own kind, unchanged. A status of another kind is
    /// no answer to it, which ends the exchange as a broken contract.
    #[test]
    fn a_question_takes_only_the_status_of_its_own_kind() {
        let entity = EntityDrainStatusEnvelope {
            buffered_relay_batches: 1,
            node_work_items: 2,
            outstanding_acks: 3,
            emitter_publishing: Vec::new(),
        };
        let paused = DomainDrainStatusEnvelope {
            active_ingestors: 1,
            active_generators: 2,
            outstanding_acks: 3,
            buffered_emitter_messages: 4,
            emitter_publishing: Vec::new(),
            rest: None,
        };
        let cut = BackupDrainStatus {
            admitting_ingestors: 1,
            active_generators: 2,
            admitted_acks: 3,
            admitting_relays: 4,
            buffered_relay_batches: 5,
            node_work_items: 6,
            buffered_emitter_messages: 7,
            publishing_emitters: 8,
            parked_required_waits: 9,
            force_flush_obligations: 10,
        };
        let dropped = DropReportAnswer::Unknown;
        let stopping = StopDrainStatus {
            entries: Vec::new(),
            flush_obligations: 1,
            motion: 2,
        };
        let stopped = StopReportAnswer::Unknown;
        let settled = PartitionTransitionDrainStatus {
            units: vec![UnitPartitionHoldings {
                entity: NodeRef::new(
                    ModelKind::Deduplicator,
                    ModelName::parse("seen").assured("the fixture name is valid"),
                ),
                unit: Unit::partition(5),
                counts: UnitPartitionCounts {
                    held: 0,
                    claiming: 0,
                    waiting: 0,
                    claimed: 3,
                },
            }],
        };
        let changed = StateChangeRunAnswer::Unknown;

        let synced = UnitSyncStatus::Reached { confirmed: 2 };
        let copied = UnitCopyStatus::Held;

        for (position, status) in [
            DrainStatus::Entity(entity.clone()),
            DrainStatus::PausedDomain(paused.clone()),
            DrainStatus::BackupCut(cut.clone()),
            DrainStatus::DropReport(dropped.clone()),
            DrainStatus::StopDrain(stopping.clone()),
            DrainStatus::StopReport(stopped.clone()),
            DrainStatus::PartitionTransition(settled.clone()),
            DrainStatus::StateChange(changed.clone()),
            DrainStatus::PublicationRehearsal,
            DrainStatus::UnitSync(synced.clone()),
            DrainStatus::UnitCopy(copied),
        ]
        .iter()
        .enumerate()
        {
            let mut only_its_own = [false; 11];
            only_its_own[position] = true;
            assert_eq!(takers(status), only_its_own, "{status:?}");
        }

        assert_eq!(
            EntityDrainRequest::status_of(DrainStatus::Entity(entity.clone())),
            Some(entity)
        );
        assert_eq!(
            PausedDomainDrainRequest::status_of(DrainStatus::PausedDomain(paused.clone())),
            Some(paused)
        );
        assert_eq!(
            BackupCutDrainRequest::status_of(DrainStatus::BackupCut(cut.clone())),
            Some(cut)
        );
        assert_eq!(
            DropReportRequest::status_of(DrainStatus::DropReport(dropped.clone())),
            Some(dropped)
        );
        assert_eq!(
            StopDrainRequest::status_of(DrainStatus::StopDrain(stopping.clone())),
            Some(stopping)
        );
        assert_eq!(
            StopReportRequest::status_of(DrainStatus::StopReport(stopped.clone())),
            Some(stopped)
        );
        assert_eq!(
            PartitionTransitionDrainRequest::status_of(DrainStatus::PartitionTransition(
                settled.clone()
            )),
            Some(settled)
        );
        assert_eq!(
            StateChangeRunRequest::status_of(DrainStatus::StateChange(changed.clone())),
            Some(changed)
        );
        assert_eq!(
            UnitSyncRequest::status_of(DrainStatus::UnitSync(synced.clone())),
            Some(synced)
        );
        assert_eq!(
            UnitCopyRequest::status_of(DrainStatus::UnitCopy(copied)),
            Some(copied)
        );
    }
}
