//! The one exchange a coordinator uses for all entity drains on a peer.
//!
//! Layer: control plane.
//! - **Owns.** Multiplexing gate identities, answers, and cancellation on a management stream.
//! - **Depends on.** Typed interconnect streams and the local gate owner.
//! - **Must not know.** The work types the node counts while it drains.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "coordinates entity gates across peers"),
    nervix::context(
        lifecycle,
        reason = "one registration per held gate for each peer, with no queued status history"
    )
)]

use std::collections::BTreeMap;

use futures_util::{
    future::BoxFuture,
    stream::{self, FuturesUnordered},
};
use nervix_interconnect::{
    ChargedItem, DuplexItems, DuplexReceiver, DuplexResponses, DuplexSender, EntityDrainExchange,
    EntityDrainProgress, EntityDrainQuestion, EntityDrainRequest, HandlerRegistrationError,
    InterconnectDuplexRequest as _, RequestContext, StreamHandlerError, Transport, TransportError,
};
use nervix_primitives::{
    sync::{Arc, CancellationToken, Notify, blocking::Mutex, watch},
    task::TaskTracker,
};

use super::*;

type DrainAnswer = Result<EntityDrainStatusEnvelope, RemoteOperationFailure>;

#[derive(Clone)]
enum DrainUpdate {
    Answer(DrainAnswer),
    ConnectionEnded(String),
}

impl DrainUpdate {
    fn is_terminal(&self) -> bool {
        match self {
            Self::Answer(Ok(status)) => status.is_drained(),
            Self::Answer(Err(_)) | Self::ConnectionEnded(_) => true,
        }
    }
}

struct PendingQuestion {
    request: EntityDrainRequest,
    answer: watch::Sender<Option<DrainUpdate>>,
}

impl PendingQuestion {
    fn answered(&self) -> bool {
        matches!(self.answer.borrow().as_ref(), Some(update) if update.is_terminal())
    }

    fn publish(&self, update: DrainUpdate) {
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

/// One progress slot per peer, regardless of how many gates are engaged. A map entry owns one
/// request and one replaceable answer per outstanding gate. No update has a separate queue.
#[derive(Default)]
pub(in crate::application) struct EntityDrainPeers {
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
            .remove(&self.question.request.coordination);
        self.peer.changed.notify_waiters();
    }
}

impl EntityDrainPeers {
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
        request: EntityDrainRequest,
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
        let question = Arc::new(PendingQuestion { request, answer });
        {
            let mut pending = peer.pending.lock();
            match pending.entry(question.request.coordination.clone()) {
                Entry::Vacant(entry) => {
                    entry.insert(question.clone());
                }
                Entry::Occupied(_) => {
                    return Err(Report::new(RequestError::Stream {
                        node: node.clone(),
                        request: EntityDrainExchange::NAME,
                        reason: "a drain question for this gate is already outstanding".to_owned(),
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

    pub(super) async fn ask(
        &self,
        service: &SessionServiceImpl,
        node: &ClusterNodeName,
        request: EntityDrainRequest,
        mut observe: impl FnMut(EntityDrainStatusEnvelope),
    ) -> Result<DrainAnswer, Report<RequestError>> {
        let target_left = service.inner.interconnect.target_left(node);
        tokio::pin!(target_left);
        if !service.inner.interconnect.target_is_live(node) {
            return Err(target_left_error(node));
        }
        let registered = self.register(service, node, request)?;
        let mut answers = registered.question.answer.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            let answer = answers.borrow_and_update().clone();
            match answer {
                Some(DrainUpdate::Answer(Ok(status))) if !status.is_drained() => observe(status),
                Some(DrainUpdate::Answer(result)) => return Ok(result),
                Some(DrainUpdate::ConnectionEnded(reason)) => {
                    if !service.inner.interconnect.target_is_live(node) {
                        return Err(target_left_error(node));
                    }
                    return Err(Report::new(RequestError::Stream {
                        node: node.clone(),
                        request: EntityDrainExchange::NAME,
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
        request: EntityDrainExchange::NAME,
    })
}

fn shutting_down_error(node: &ClusterNodeName) -> Report<RequestError> {
    Report::new(RequestError::ShuttingDown {
        node: node.clone(),
        request: EntityDrainExchange::NAME,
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
        question.publish(DrainUpdate::ConnectionEnded(reason.clone()));
    }
    true
}

async fn exchange_with_peer(
    transport: &Transport,
    node: &ClusterNodeName,
    peer: &PeerQuestions,
) -> Result<(), Report<RequestError>> {
    let (requests, mut answers) = transport
        .open_duplex_stream(node, EntityDrainExchange)
        .await?;
    nervix_primitives::select! {
        result = send_questions(requests, peer) => result,
        result = receive_answers(&mut answers, peer, node) => result,
    }
}

async fn send_questions(
    mut requests: DuplexSender<EntityDrainExchange>,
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
                    .send(EntityDrainQuestion::Cancel(identity.clone()))
                    .await?;
            }
        }
        for (identity, question) in &pending {
            if !sent.contains_key(identity) && !question.answered() {
                requests
                    .send(EntityDrainQuestion::Watch(question.request.clone()))
                    .await?;
            }
        }
        sent = pending;
        changed.await;
    }
}

async fn receive_answers(
    answers: &mut DuplexReceiver<EntityDrainExchange>,
    peer: &PeerQuestions,
    node: &ClusterNodeName,
) -> Result<(), Report<RequestError>> {
    while let Some(EntityDrainProgress {
        coordination,
        result,
    }) = answers.next().await?
    {
        nervix_primitives::task::consume_budget().await;
        let question = peer.pending.lock().get(&coordination).cloned();
        if let Some(question) = question {
            question.publish(DrainUpdate::Answer(result));
        }
    }
    Err(Report::new(RequestError::Stream {
        node: node.clone(),
        request: EntityDrainExchange::NAME,
        reason: "the peer closed its drain answers".to_owned(),
    }))
}

#[derive(Default)]
struct PendingProgress {
    latest: Mutex<BTreeMap<CoordinationIdentity, EntityDrainStatusEnvelope>>,
    changed: Notify,
}

type LocalDrain = BoxFuture<'static, (CoordinationIdentity, Option<DrainAnswer>)>;

struct IncomingExchange {
    service: SessionServiceImpl,
    context: RequestContext,
    items: DuplexItems<EntityDrainQuestion>,
    cancellation: BTreeMap<CoordinationIdentity, CancellationToken>,
    drains: FuturesUnordered<LocalDrain>,
    progress: Arc<PendingProgress>,
}

impl IncomingExchange {
    fn start_question(
        &mut self,
        identity: CoordinationIdentity,
        hold: HeldEntityDrain,
        #[cfg(feature = "testing")] domain: DomainName,
    ) {
        let service = self.service.clone();
        let progress = self.progress.clone();
        let cancelled = CancellationToken::new();
        self.cancellation
            .insert(identity.clone(), cancelled.clone());
        self.drains.push(Box::pin(async move {
            let result = cancelled
                .run_until_cancelled_owned(async {
                    #[cfg(feature = "testing")]
                    service
                        .inner
                        .runtime
                        .fault_injection()
                        .pause_entity_drain_if_armed(
                            service.inner.consensus.local_node_id(),
                            &domain,
                        )
                        .await;
                    service
                        .answer_local_entity_drain(hold, |status| {
                            progress.latest.lock().insert(identity.clone(), status);
                            progress.changed.notify_waiters();
                        })
                        .await
                })
                .await;
            (identity, result)
        }));
    }

    async fn next(&mut self) -> Option<Result<EntityDrainProgress, Report<StreamHandlerError>>> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let changed = self.progress.changed.notified();
            if let Some((coordination, status)) = self.progress.latest.lock().pop_first() {
                return Some(Ok(EntityDrainProgress {
                    coordination,
                    result: Ok(status),
                }));
            }
            nervix_primitives::select! {
                biased;
                Some((coordination, result)) = self.drains.next(), if !self.drains.is_empty() => {
                    self.progress.latest.lock().remove(&coordination);
                    self.cancellation.remove(&coordination);
                    if let Some(result) = result {
                        return Some(Ok(EntityDrainProgress { coordination, result }));
                    }
                }
                item = self.items.next() => match item {
                    Ok(Some(ChargedItem { item: EntityDrainQuestion::Watch(request), charge }))
                        if self.context.authenticates(&request.coordination) =>
                    {
                        if self.cancellation.contains_key(&request.coordination) {
                            continue;
                        }
                        let hold = self.service.inner.runtime.entity_drain(&request);
                        let identity = request.coordination;
                        drop(charge);
                        match hold {
                            Ok(hold) => self.start_question(
                                identity,
                                hold,
                                #[cfg(feature = "testing")]
                                request.domain,
                            ),
                            Err(failure) => return Some(Ok(EntityDrainProgress {
                                coordination: identity,
                                result: Err(failure),
                            })),
                        }
                    }
                    Ok(Some(ChargedItem { item: EntityDrainQuestion::Cancel(coordination), charge: _ }))
                        if self.context.authenticates(&coordination) =>
                    {
                        if let Some(cancel) = self.cancellation.get(&coordination) {
                            cancel.cancel();
                        }
                    }
                    Ok(Some(_)) => return Some(Err(Report::new(StreamHandlerError::new(
                        "the gate does not belong to the authenticated coordinator process",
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
    pub(in crate::application) fn register_entity_drain_handler(
        &self,
    ) -> Result<(), Report<HandlerRegistrationError>> {
        let service = self.clone();
        self.inner
            .interconnect
            .register_duplex_handler::<EntityDrainExchange, _, _>(move |context, _, items| {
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
}
