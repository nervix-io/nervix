//! The producers one session holds open.
//!
//! Layer: edges.
//!
//! - **Owns.** Opening a producer for the session and answering the open, the session's producer
//!   count and byte budget, each producer's window and the credits it holds, reserving each
//!   credit's memory without the receive loop or the pump waiting on it, handing its batches to its
//!   endpoint without the receive loop waiting on them, answering every credit request and every
//!   batch with its terminal reply, reporting the producer's admission changes and end, and closing
//!   it.
//! - **Depends on.** The client producer router, the committed schedule and domain states, the
//!   session's control lane and in-flight registry, and the client wire contract.
//! - **Must not know.** How a batch is decoded or admitted, an endpoint's window, the interconnect,
//!   or how a transport carries frames.
//!
//! Each open producer has one pump task. It owns the producer's route, the credit requests it has
//! not answered and the batches the producer has outstanding, and it is the only writer of their
//! replies, so a credit, a batch's outcome, the producer's admission changes and its end reach the
//! client in the order they were decided. The receive loop only checks a request against the
//! producer's window and credits and hands it to the pump.
//!
//! A credit request holds one of the window's batches and its bytes from the moment the receive
//! loop takes it until the pump returns them: when its credit is not granted, or when the batch
//! that used it has its reply. The credit's memory is reserved by a task of its own, in this node's
//! total as new work from a source and, for a producer forwarded to another node, in that node's
//! total too, taking the two in the order of the nodes' names so that producers forwarded both ways
//! between two nodes never wait for each other's memory. The pump grants the credit once the memory
//! is held, and the batch that uses it keeps that memory until its reply is queued. This node's
//! share shows in the node's held memory, in its `ingest` line and its total, for as long as it is
//! held, through the line the producer resolved when it opened. A batch without granted credit, or
//! larger than its credit, and a credit request beyond the window are refused, and the producer is
//! closed and ended as a protocol violation; the batches it already submitted still receive their
//! outcomes. A credit request within the window but above the largest batch is not granted and
//! holds nothing, and the producer stays open.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{collections::BTreeMap, num::NonZeroU64};

use ahash::HashMap;
use arch_into::ArchInto as _;
use bytes::Bytes;
use meticulous::OptionExt as _;
use nervix_client_wire::{
    CloseIngestorDisposition, CloseIngestorOutcome, CloseIngestorRequest, OpenIngestorDisposition,
    OpenIngestorOutcome, OpenIngestorRequest, ProducerAdmissionChanged, ProducerCreditDisposition,
    ProducerCreditId, ProducerCreditOutcome, ProducerCreditRefusal, ProducerCreditRequest,
    ProducerEnded, ProducerId, ProducerOpened, ProgressInterval, RefusedOpenAvailable,
    RefusedOpenKind, Reply, ReplyBody, ReplyDelivery, RequestId, SubmissionOutcome,
    SubmissionRowsParts, SubmitBatchRequest,
};
use nervix_execution::{DataKind, Executor, HeldLine, Reservation};
use nervix_interconnect::{ClientEndpoint, ClientEndpointEntity};
use nervix_models::{
    ClientOutcomeUncertainty, ClientProducerEndReason, ClientProducerGrant, ClientProducerRefusal,
    ClientSubmissionOutcome, ClientSubmissionRefusal, ClientSubmissionRows, ClusterNodeName,
    DomainNodeRef, DomainNodeUnitRef, DomainStatus, HeldMemoryHolder, IngestorInput,
    MAX_CLIENT_PRODUCERS_PER_SESSION, ModelKind, UserName,
};
use nervix_primitives::sync::{Arc, CancellationToken, blocking::Mutex, mpsc, watch};
use nervix_recovery::{Discarded as _, NoReceiver as _};
use tracing::{debug, warn};

use super::{
    InFlightKind, QueuedReply, SessionShared,
    refused_opens::{EndpointRefusalCause, RefusalWatch, RegisteredOpen},
};
use crate::{
    application::client_producers::{
        CreditRoute, OpenedRoute, OwnerShare, ProducerOpen, ProducerOpenFailure, ProducerRoute,
        RouteEnded,
    },
    runtime::{ClientProducerEvent, ClientProducerEvents, ClientSubmissionId},
};

/// The producers of one session, shared by its receive loop, its ordered lane and each producer's
/// pump.
#[derive(Default)]
pub(super) struct SessionProducers {
    state: Mutex<ProducersState>,
    /// Changes whenever a producer returns the room it held of the session's limits.
    released: watch::Sender<()>,
}

#[derive(Default)]
struct ProducersState {
    /// Producers that accept batches and closes, by the request that opened them.
    open: HashMap<ProducerId, OpenProducer>,
    /// Producers attached for the session, open or still answering what they hold after a close
    /// or an end, and the bytes they reserved. Both count against the session's limits until the
    /// producer's pump has answered everything.
    held_producers: usize,
    held_bytes: u64,
}

/// What the receive loop needs of an open producer.
struct OpenProducer {
    credit: Arc<ProducerCredit>,
    commands: mpsc::UnboundedSender<PumpCommand>,
    /// Where the producer's credits need memory besides this node's own share.
    route: CreditRoute,
    /// Reserves this node's share of each credit, which counts for the ingestor the producer feeds.
    executor: Executor,
    /// The ingestor's `ingest` line, which shows this node's share of each credit while it is held.
    ingest: HeldLine,
}

/// What the receive loop and the producer's credit reservations hand its pump.
enum PumpCommand {
    /// A credit request the receive loop counted against the window, whose memory is being
    /// reserved.
    CreditRequested {
        request: RequestId,
        share: u64,
    },
    /// The credit's memory is held on every node the batch will reach.
    CreditHeld {
        request: RequestId,
        charge: Reservation,
    },
    /// The credit's memory could not be held: the owning node holds nothing for it, or a node is
    /// stopping.
    CreditNotHeld {
        request: RequestId,
    },
    /// A credit request beyond the producer's window, which ends the producer.
    CreditViolation {
        request: RequestId,
    },
    Submit {
        submission: RequestId,
        /// The credit the batch uses, which the node that executes the ingestor holds its own share
        /// of when the producer is forwarded.
        credit: NonZeroU64,
        batch: Bytes,
        granted: GrantedCredit,
    },
    /// A batch without granted credit or larger than its credit, which ends the producer.
    BatchViolation {
        submission: RequestId,
    },
    Close {
        request: RequestId,
    },
}

/// The window one producer was granted, what its credit requests and batches hold of it, and the
/// credits it holds memory for that no batch has used yet.
pub(super) struct ProducerCredit {
    grant: ClientProducerGrant,
    ledger: Mutex<CreditLedger>,
    /// Cancelled once the producer's pump stops, which ends every reservation still waiting for one
    /// of its credits.
    released: CancellationToken,
}

#[derive(Default)]
struct CreditLedger {
    held: HeldCredit,
    /// The credits the pump granted that no batch used yet, by the request that asked for each.
    granted: HashMap<ProducerCreditId, GrantedCredit>,
}

/// The batches and bytes a producer's credit requests and batches hold of its window.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct HeldCredit {
    pub(super) batches: u32,
    pub(super) bytes: u64,
}

/// A granted credit: the window share it took, and this node's memory for its batch. A forwarded
/// producer's owning node holds its own share until the batch is answered there.
pub(super) struct GrantedCredit {
    share: u64,
    _charge: Reservation,
}

impl ProducerCredit {
    pub(super) fn new(grant: ClientProducerGrant) -> Self {
        Self {
            grant,
            ledger: Mutex::new(CreditLedger::default()),
            released: CancellationToken::new(),
        }
    }

    /// Takes one batch of `bytes` from the window, or `false` when that would exceed it.
    pub(super) fn take(&self, bytes: u64) -> bool {
        let mut ledger = self.ledger.lock();
        let held = ledger.held;
        let Some(batches) = held.batches.checked_add(1) else {
            return false;
        };
        let Some(bytes) = held.bytes.checked_add(bytes) else {
            return false;
        };
        if batches > self.grant.batches.get() || bytes > self.grant.bytes.get() {
            return false;
        }
        ledger.held = HeldCredit { batches, bytes };
        true
    }

    /// Returns one batch of `bytes` that `take` gave out.
    pub(super) fn release(&self, bytes: u64) {
        let mut ledger = self.ledger.lock();
        ledger.held.batches = ledger
            .held
            .batches
            .checked_sub(1)
            .verified("a batch is released once, after `take` counted it");
        ledger.held.bytes = ledger
            .held
            .bytes
            .checked_sub(bytes)
            .verified("a batch releases exactly the bytes `take` counted for it");
    }

    /// Keeps a credit the pump grants until a batch uses it.
    fn grant(&self, credit: ProducerCreditId, granted: GrantedCredit) {
        self.ledger
            .lock()
            .granted
            .insert(credit, granted)
            .discarded("a credit is granted once, to the request that asked for it");
    }

    /// Takes the credit a batch names, or `None` when no such credit is granted.
    fn take_granted(&self, credit: ProducerCreditId) -> Option<GrantedCredit> {
        self.ledger.lock().granted.remove(&credit)
    }

    /// Returns the window share and the memory of every credit no batch used.
    fn release_unused(&self) {
        let unused = std::mem::take(&mut self.ledger.lock().granted);
        for granted in unused.into_values() {
            self.release(granted.share);
        }
    }
}

/// Stops every reservation still waiting for one of a producer's credits once its pump stops,
/// however the pump stops.
struct CreditRelease(Arc<ProducerCredit>);

impl Drop for CreditRelease {
    fn drop(&mut self) {
        self.0.released.cancel();
    }
}

/// How the receive loop routed a batch.
enum SubmissionRouting {
    /// The producer's pump holds the batch and answers it.
    Routed,
    /// No producer took it; the receive loop answers it with this refusal.
    Refused(ClientSubmissionRefusal),
}

/// How the receive loop routed a credit request.
enum CreditRouting {
    /// The request took its window share, and its memory is to be reserved. The pump answers it.
    Reserving(ReservingCredit),
    /// The request broke the producer's window, which ends the producer. The pump answers it.
    Violated,
    /// The request fits the window but asks for more than the producer's largest batch, so no
    /// batch could use it. Nothing is held, the producer stays open, and the receive loop answers
    /// it as not granted.
    TooLarge { largest: NonZeroU64 },
    /// No producer took it; the receive loop answers it as not granted.
    NotOpen,
}

/// What reserving one credit's memory needs, away from the receive loop and the pump.
struct ReservingCredit {
    route: CreditRoute,
    /// Reserves this node's share for the ingestor the producer feeds.
    executor: Executor,
    /// Shows this node's share in the ingestor's held memory while it is held.
    ingest: HeldLine,
    commands: mpsc::UnboundedSender<PumpCommand>,
    released: CancellationToken,
}

impl ReservingCredit {
    /// Reserves the credit's memory on every node its batch will reach, waiting while memory is
    /// short, and hands the outcome to the producer's pump. The wait ends when the pump stops.
    async fn hold(self, local_node: ClusterNodeName, request: RequestId, bytes: NonZeroU64) {
        let ReservingCredit {
            route,
            executor,
            ingest,
            commands,
            released,
        } = self;
        let credit = request.get();
        let charge = nervix_primitives::select! {
            charge = hold_credit(&executor, &ingest, &local_node, &route, credit, bytes) => charge,
            () = released.cancelled() => None,
        };
        let command = match charge {
            Some(charge) => PumpCommand::CreditHeld { request, charge },
            None => PumpCommand::CreditNotHeld { request },
        };
        // A pump that stopped answered the request already, and the charge goes with the command.
        commands
            .send(command)
            .means_peer_left("client producer pump");
    }
}

/// Holds one credit's memory on every node its batch will reach: this node's total, and for a
/// forwarded producer the owning node's too. The two nodes' shares are taken in the order of
/// their names, so that producers forwarded both ways between two nodes never each hold one node's
/// memory while waiting for the other's. `None` when a share could not be held.
async fn hold_credit(
    executor: &Executor,
    ingest: &HeldLine,
    local_node: &ClusterNodeName,
    route: &CreditRoute,
    credit: NonZeroU64,
    bytes: NonZeroU64,
) -> Option<Reservation> {
    let shares = match route {
        CreditRoute::Local => return reserve_share(executor, ingest, bytes).await,
        CreditRoute::Forwarded(shares) => shares,
    };
    if local_node < shares.owner() {
        let charge = reserve_share(executor, ingest, bytes).await?;
        match shares.hold(credit, bytes).await {
            OwnerShare::Held => Some(charge),
            OwnerShare::NotHeld => None,
        }
    } else {
        match shares.hold(credit, bytes).await {
            OwnerShare::Held => reserve_share(executor, ingest, bytes).await,
            OwnerShare::NotHeld => None,
        }
    }
}

/// This node's share of a credit, waiting for room in Data, as new work from a source, while
/// holding nothing, and shown in `ingest` from the moment it is held until it is given back.
async fn reserve_share(
    executor: &Executor,
    ingest: &HeldLine,
    bytes: NonZeroU64,
) -> Option<Reservation> {
    match executor.reserve(DataKind::Source, bytes.get()).await {
        Ok(charge) => Some(charge.held_as(ingest)),
        Err(error) => {
            debug!(
                error = %format_args!("{error:#}"),
                "a producer's credit could not be held on this node"
            );
            None
        }
    }
}

impl SessionProducers {
    /// Reserves room for one more producer of `bytes`, or the refusal the session's limits give.
    fn reserve(&self, bytes: u64, maximum_bytes: u64) -> Result<(), ClientProducerRefusal> {
        let mut state = self.state.lock();
        if state.held_producers >= MAX_CLIENT_PRODUCERS_PER_SESSION {
            return Err(ClientProducerRefusal::TooManyProducers);
        }
        let Some(held_bytes) = state.held_bytes.checked_add(bytes) else {
            return Err(ClientProducerRefusal::SessionCapacityExhausted);
        };
        if held_bytes > maximum_bytes {
            return Err(ClientProducerRefusal::SessionCapacityExhausted);
        }
        state.held_producers = state
            .held_producers
            .checked_add(1)
            .verified("the count is below the session limit, checked above");
        state.held_bytes = held_bytes;
        Ok(())
    }

    /// Returns the room a producer reserved.
    fn release(&self, bytes: u64) {
        let mut state = self.state.lock();
        state.held_producers = state
            .held_producers
            .checked_sub(1)
            .verified("a producer releases the room it reserved once");
        state.held_bytes = state
            .held_bytes
            .checked_sub(bytes)
            .verified("a producer releases exactly the bytes it reserved");
        drop(state);
        self.released.send_replace(());
    }

    /// Subscribes to the producers of the session returning their room. Subscribe before an open
    /// reserves room, so a release while it is judged wakes the wait.
    pub(super) fn subscribe_released(&self) -> watch::Receiver<()> {
        self.released.subscribe()
    }

    fn insert(&self, producer: ProducerId, open: OpenProducer) {
        self.state.lock().open.insert(producer, open).discarded(
            "a producer is keyed by the request that opened it, which the session never reuses",
        );
    }

    fn remove(&self, producer: ProducerId) {
        self.state.lock().open.remove(&producer);
    }

    /// Takes the granted credit the batch names and hands both to its producer's pump. A batch
    /// without granted credit, or larger than its credit, ends the producer, whose pump answers the
    /// batch.
    fn route_submission(
        &self,
        producer: ProducerId,
        submission: RequestId,
        credit: ProducerCreditId,
        batch: Bytes,
    ) -> SubmissionRouting {
        let bytes: u64 = batch.len().arch_into();
        let mut state = self.state.lock();
        let Some(open) = state.open.get(&producer) else {
            return SubmissionRouting::Refused(ClientSubmissionRefusal::ProducerEnded);
        };
        if let Some(granted) = open.credit.take_granted(credit) {
            if bytes <= granted.share {
                let share = granted.share;
                let command = PumpCommand::Submit {
                    submission,
                    credit: credit.request().get(),
                    batch,
                    granted,
                };
                if open.commands.send(command).is_ok() {
                    return SubmissionRouting::Routed;
                }
                // The pump stopped, which only happens once the session ended.
                open.credit.release(share);
                return SubmissionRouting::Refused(ClientSubmissionRefusal::ProducerEnded);
            }
            // The batch is larger than its credit, which goes back with the producer's end.
            open.credit.release(granted.share);
        }
        let open = state
            .open
            .remove(&producer)
            .verified("the producer was found above under the same lock");
        if open
            .commands
            .send(PumpCommand::BatchViolation { submission })
            .is_ok()
        {
            return SubmissionRouting::Routed;
        }
        SubmissionRouting::Refused(ClientSubmissionRefusal::CreditExceeded)
    }

    /// Counts a credit request against its producer's window and hands it to the pump, which
    /// answers it once the credit's memory is held or cannot be. A request beyond the window ends
    /// the producer, whose pump answers the request, as a batch beyond its credit always did. A
    /// request within the window but above the largest batch is refused without ending the
    /// producer, as such a batch always was.
    fn route_credit(
        &self,
        producer: ProducerId,
        request: RequestId,
        bytes: NonZeroU64,
    ) -> CreditRouting {
        let mut state = self.state.lock();
        let Some(open) = state.open.get(&producer) else {
            return CreditRouting::NotOpen;
        };
        if open.credit.take(bytes.get()) {
            let largest = open.credit.grant.max_batch_bytes;
            if bytes > largest {
                open.credit.release(bytes.get());
                return CreditRouting::TooLarge { largest };
            }
            let command = PumpCommand::CreditRequested {
                request,
                share: bytes.get(),
            };
            if open.commands.send(command).is_ok() {
                return CreditRouting::Reserving(ReservingCredit {
                    route: open.route.clone(),
                    executor: open.executor.clone(),
                    ingest: open.ingest.clone(),
                    commands: open.commands.clone(),
                    released: open.credit.released.clone(),
                });
            }
            // The pump stopped, which only happens once the session ended.
            open.credit.release(bytes.get());
            return CreditRouting::NotOpen;
        }
        let open = state
            .open
            .remove(&producer)
            .verified("the producer was found above under the same lock");
        if open
            .commands
            .send(PumpCommand::CreditViolation { request })
            .is_ok()
        {
            return CreditRouting::Violated;
        }
        CreditRouting::NotOpen
    }

    /// Hands a close to the producer's pump, which answers it once the producer is released.
    /// `false` means the session holds no open producer by that identity.
    fn route_close(&self, producer: ProducerId, request: RequestId) -> bool {
        let Some(open) = self.state.lock().open.remove(&producer) else {
            return false;
        };
        open.commands.send(PumpCommand::Close { request }).is_ok()
    }
}

/// Why an open was refused, with the message the client reads and, for a refusal that can pass,
/// what the session announces it after.
struct OpenRefusal {
    refusal: ClientProducerRefusal,
    message: String,
    /// Boxed, since a cause that names a link carries that link's subscription.
    cause: Option<Box<EndpointRefusalCause>>,
}

impl OpenRefusal {
    /// A refusal nothing announces: opening again cannot cure it, or nothing can say when it can.
    fn new(refusal: ClientProducerRefusal, message: String) -> Self {
        Self {
            refusal,
            message,
            cause: None,
        }
    }

    /// A refusal the session announces once `cause` has passed.
    fn passing(
        refusal: ClientProducerRefusal,
        message: String,
        cause: EndpointRefusalCause,
    ) -> Self {
        Self {
            refusal,
            message,
            cause: Some(Box::new(cause)),
        }
    }
}

/// The room one producer holds of its session's limits, returned when the producer's pump has
/// answered everything.
struct ProducerHold {
    shared: Arc<SessionShared>,
    bytes: u64,
}

impl Drop for ProducerHold {
    fn drop(&mut self) {
        self.shared.producers.release(self.bytes);
    }
}

impl SessionProducers {
    /// Opens a producer for `shared`'s session and answers the request. Serves on the ordered
    /// lane.
    pub(super) async fn open(
        &self,
        shared: &Arc<SessionShared>,
        request_id: RequestId,
        open: OpenIngestorRequest,
        user: UserName,
        in_transaction: bool,
    ) {
        let producer = ProducerId::opened_by(request_id);
        let domain = open.domain.clone();
        let ingestor = open.ingestor.clone();
        // Every input a refusal's cause can read is subscribed to before the open is judged.
        let inputs = shared.endpoint_refusal_inputs(self.subscribe_released());
        let opened = self.attach(shared, open, user, in_transaction).await;
        let (route, hold) = match opened {
            Ok(attached) => attached,
            Err(OpenRefusal {
                refusal,
                message,
                cause,
            }) => {
                let watch = match cause {
                    Some(cause) => {
                        let passed = Box::pin(inputs.passed(*cause, shared.service.clone()));
                        let available = RefusedOpenAvailable {
                            kind: RefusedOpenKind::Producer,
                            request_id,
                        };
                        shared
                            .refused_opens
                            .register(RegisteredOpen::Producer, available, passed)
                    }
                    None => None,
                };
                let recovery = RefusalWatch::recovery(watch.as_ref());
                debug!(
                    domain = domain.as_str(),
                    ingestor = ingestor.as_str(),
                    refusal = refusal.as_ref(),
                    ?recovery,
                    "a producer open was refused"
                );
                let outcome = OpenIngestorOutcome {
                    disposition: OpenIngestorDisposition::Refused { refusal, recovery },
                    message,
                };
                SessionShared::finish_refused(
                    shared,
                    request_id,
                    ReplyBody::OpenIngestor(outcome),
                    watch,
                )
                .await;
                return;
            }
        };
        let OpenedRoute {
            description,
            route,
            events,
        } = route;
        let credit = Arc::new(ProducerCredit::new(description.grant));
        let (commands, received) = mpsc::unbounded_channel();
        // The producer accepts credit requests and batches before its reply is queued: a client
        // sends the first one only after reading that reply, which the transport takes after it is
        // queued.
        let fed = DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, &ingestor);
        let executor = shared
            .service
            .inner
            .runtime
            .executor_for_unit(&DomainNodeUnitRef::single(fed));
        let ingest = executor.held_memory().line(HeldMemoryHolder::Ingest);
        self.insert(
            producer,
            OpenProducer {
                credit: credit.clone(),
                commands,
                route: route.credit_route(),
                executor,
                ingest,
            },
        );
        let message = format!(
            "producer {producer} attached to ingestor '{}' of domain '{}'",
            ingestor.as_str(),
            domain.as_str()
        );
        let outcome = OpenIngestorOutcome {
            disposition: OpenIngestorDisposition::Opened(Box::new(ProducerOpened {
                domain,
                ingestor,
                description,
            })),
            message,
        };
        let queued = shared
            .finish_with(request_id, ReplyBody::OpenIngestor(outcome))
            .await;
        let QueuedReply::Reply = queued else {
            // A producer whose reply was not queued was never announced, so it is let go before it
            // takes anything; dropping its route detaches it.
            self.remove(producer);
            debug!(%producer, "a producer open was not announced and was released");
            return;
        };
        let pump = ProducerPump {
            shared: shared.clone(),
            producer,
            route: Some(route),
            events,
            commands: received,
            commands_open: true,
            admission_open: true,
            _release: CreditRelease(credit.clone()),
            credit,
            credits: BTreeMap::new(),
            outstanding: BTreeMap::new(),
            closers: Vec::new(),
            violated: false,
            _hold: hold,
        };
        shared.service.inner.service_tasks.spawn(pump.run());
    }

    /// Validates an open against the session, the committed graph and the budgets, and attaches
    /// the producer through the node that executes its ingestor.
    async fn attach(
        &self,
        shared: &Arc<SessionShared>,
        open: OpenIngestorRequest,
        user: UserName,
        in_transaction: bool,
    ) -> Result<(OpenedRoute, ProducerHold), OpenRefusal> {
        let OpenIngestorRequest {
            domain,
            ingestor,
            expected_fields,
            limits,
        } = open;
        if in_transaction {
            return Err(OpenRefusal::new(
                ClientProducerRefusal::InTransaction,
                "producers belong to the session and cannot be opened inside a transaction"
                    .to_string(),
            ));
        }
        let service = &shared.service;
        let parameters = service.available_cluster_parameters().map_err(|error| {
            OpenRefusal::passing(
                ClientProducerRefusal::EndpointUnavailable,
                format!("{error:#}"),
                EndpointRefusalCause::NodeNotReady,
            )
        })?;
        let maximum_bytes = parameters.client_producer_session_bytes();
        if !limits.is_within_bounds() || limits.bytes.get() > maximum_bytes {
            return Err(OpenRefusal::new(
                ClientProducerRefusal::InvalidLimits,
                format!(
                    "a producer may ask for at most {} batches and {} bytes, not {} and {}",
                    nervix_models::MAX_CLIENT_PRODUCER_BATCHES,
                    maximum_bytes,
                    limits.batches,
                    limits.bytes
                ),
            ));
        }
        if !service.inner.runtime_admission.is_admitted() {
            return Err(OpenRefusal::passing(
                ClientProducerRefusal::EndpointUnavailable,
                "the serving node is catching up with committed domain state".to_string(),
                EndpointRefusalCause::NodeNotReady,
            ));
        }
        let Some(state) = service.inner.consensus.current_domain(&domain).await else {
            return Err(OpenRefusal::new(
                ClientProducerRefusal::DomainNotFound,
                format!("domain '{}' does not exist", domain.as_str()),
            ));
        };
        if let DomainStatus::Stopped = state.status {
            return Err(OpenRefusal::new(
                ClientProducerRefusal::DomainStopped,
                format!("domain '{}' is not running", domain.as_str()),
            ));
        }
        let target = service
            .ingestor_target_from_schedule(&domain, &ingestor)
            .await
            .map_err(|error| {
                OpenRefusal::passing(
                    ClientProducerRefusal::EndpointUnavailable,
                    format!("ingestor target could not be inspected: {error:#}"),
                    EndpointRefusalCause::Schedule,
                )
            })?;
        let Some((model, scheduled)) = target else {
            return Err(OpenRefusal::new(
                ClientProducerRefusal::IngestorNotFound,
                format!(
                    "ingestor '{}' does not exist in domain '{}'",
                    ingestor.as_str(),
                    domain.as_str()
                ),
            ));
        };
        if let IngestorInput::Transport(_) = &model.input {
            return Err(OpenRefusal::new(
                ClientProducerRefusal::NotClientIngestor,
                format!(
                    "ingestor '{}' reads {}, not client batches",
                    ingestor.as_str(),
                    model.input.source_phrase()
                ),
            ));
        }
        let Some(owner) = scheduled.placed().execution_node().cloned() else {
            return Err(OpenRefusal::passing(
                ClientProducerRefusal::EndpointUnavailable,
                format!(
                    "ingestor '{}' is not scheduled on any node",
                    ingestor.as_str()
                ),
                EndpointRefusalCause::Schedule,
            ));
        };
        let bytes = limits.bytes.get();
        if let Err(refusal) = self.reserve(bytes, maximum_bytes) {
            let message = match refusal {
                ClientProducerRefusal::TooManyProducers => format!(
                    "this session already holds {MAX_CLIENT_PRODUCERS_PER_SESSION} producers"
                ),
                _ => format!(
                    "the session's {maximum_bytes} byte producer budget cannot hold {bytes} more \
                     bytes"
                ),
            };
            return Err(OpenRefusal::passing(
                refusal,
                message,
                EndpointRefusalCause::SessionCapacity,
            ));
        }
        let hold = ProducerHold {
            shared: shared.clone(),
            bytes,
        };
        let max_batch_bytes = shared.limits().max_submitted_batch_bytes();
        let max_batch_bytes: u64 = max_batch_bytes.arch_into();
        // One credit carries one batch, and a credit larger than Data, all that new work from a
        // source may take, could never be held.
        let data = service
            .inner
            .runtime
            .executor()
            .data_limits()
            .ceiling(DataKind::Source)
            .assured("a source may take Data alone, which is a byte count");
        let max_batch_bytes = NonZeroU64::new(max_batch_bytes.min(data)).assured(
            "a frame limit leaves room for a batch beside the submission envelope, and Data is \
             never empty",
        );
        let request = ProducerOpen {
            user,
            domain: domain.clone(),
            ingestor: ingestor.clone(),
            expected_fields,
            limits,
            max_batch_bytes,
        };
        let opened = service.inner.client_producers.open(&owner, request).await;
        let endpoint = ClientEndpoint {
            domain,
            entity: ClientEndpointEntity::Ingestor(ingestor.clone()),
        };
        match opened {
            Ok(route) => Ok((route, hold)),
            Err(ProducerOpenFailure::Refused(ClientProducerRefusal::EndpointUnavailable)) => {
                Err(OpenRefusal::passing(
                    ClientProducerRefusal::EndpointUnavailable,
                    format!(
                        "ingestor '{}' is not running on node '{owner}' right now",
                        ingestor.as_str()
                    ),
                    EndpointRefusalCause::EndpointNotExecuting { owner, endpoint },
                ))
            }
            Err(ProducerOpenFailure::Refused(refusal)) => {
                let message = match refusal {
                    ClientProducerRefusal::SchemaMismatch => format!(
                        "the expected fields are not exactly the input schema of ingestor '{}'",
                        ingestor.as_str()
                    ),
                    other => format!("ingestor '{}': {}", ingestor.as_str(), other.as_ref()),
                };
                Err(OpenRefusal::new(refusal, message))
            }
            Err(ProducerOpenFailure::LinkEnded(link)) => Err(OpenRefusal::passing(
                ClientProducerRefusal::EndpointUnavailable,
                format!(
                    "the link to node '{owner}', which runs ingestor '{}', ended before it \
                     answered",
                    ingestor.as_str()
                ),
                EndpointRefusalCause::LinkFailed {
                    owner,
                    endpoint,
                    link,
                },
            )),
            Err(ProducerOpenFailure::Unanswered) => Err(OpenRefusal::passing(
                ClientProducerRefusal::EndpointUnavailable,
                format!(
                    "node '{owner}', which runs ingestor '{}', did not answer the open in time",
                    ingestor.as_str()
                ),
                EndpointRefusalCause::EndpointNotExecuting { owner, endpoint },
            )),
        }
    }
}

impl SessionShared {
    async fn finish_submission_rows(&self, request_id: RequestId, rows: ClientSubmissionRows) {
        if !self.finish(request_id) {
            return;
        }
        let parts = match SubmissionRowsParts::new(rows, *self.limits()) {
            Ok(parts) => parts,
            Err(error) => {
                warn!(
                    %request_id,
                    error = %format_args!("{error:#}"),
                    "invalid producer row outcomes"
                );
                self.delivery.outbound.end(None);
                return;
            }
        };
        for part in parts {
            nervix_primitives::task::consume_budget().await;
            let reply = Reply {
                request_id,
                body: ReplyBody::SubmissionRowsPart(Box::new(part)),
            };
            let Ok(ReplyDelivery::Frame(frame)) = reply.encode(self.limits()) else {
                warn!(%request_id, "a producer row outcome part did not fit one session frame");
                self.delivery.outbound.end(None);
                return;
            };
            if self.send_frame(frame).await.is_err() {
                return;
            }
        }
        self.traffic()
            .reply(self.transport, super::ReplyEnding::Served);
    }

    /// Takes one batch from the client. It never waits for the batch's outcome, which the
    /// producer's pump sends.
    pub(super) async fn submit_batch(
        &self,
        request_id: RequestId,
        submit: SubmitBatchRequest,
        progress: Option<ProgressInterval>,
    ) {
        if let Err(rejection) = self.register(request_id, InFlightKind::Submission, progress, None)
        {
            self.reject(request_id, rejection).await;
            return;
        }
        let SubmitBatchRequest {
            producer,
            credit,
            batch,
        } = submit;
        let routing = self
            .producers
            .route_submission(producer, request_id, credit, batch);
        let SubmissionRouting::Refused(refusal) = routing else {
            return;
        };
        let message = match refusal {
            ClientSubmissionRefusal::CreditExceeded => format!(
                "the batch names no granted credit of producer {producer} or exceeds its credit"
            ),
            _ => format!("this session holds no open producer {producer}"),
        };
        let outcome = SubmissionOutcome {
            outcome: ClientSubmissionOutcome::NotAdmitted(refusal),
            message,
        };
        self.finish_with(request_id, ReplyBody::Submission(outcome))
            .await;
    }

    /// Takes one credit request from the client. It never waits for the credit's memory, which a
    /// task of its own reserves while the producer's pump answers the request.
    pub(super) async fn request_producer_credit(
        &self,
        request_id: RequestId,
        request: ProducerCreditRequest,
        progress: Option<ProgressInterval>,
    ) {
        if let Err(rejection) = self.register(request_id, InFlightKind::Credit, progress, None) {
            self.reject(request_id, rejection).await;
            return;
        }
        let ProducerCreditRequest { producer, bytes } = request;
        match self.producers.route_credit(producer, request_id, bytes) {
            CreditRouting::Reserving(reserving) => {
                let local_node = self.service.inner.consensus.local_node_id().clone();
                self.service
                    .inner
                    .service_tasks
                    .spawn(reserving.hold(local_node, request_id, bytes));
            }
            CreditRouting::Violated => {}
            CreditRouting::TooLarge { largest } => {
                let outcome = ProducerCreditOutcome {
                    disposition: ProducerCreditDisposition::NotGranted(
                        ProducerCreditRefusal::BatchTooLarge,
                    ),
                    message: format!(
                        "a batch of producer {producer} carries at most {largest} bytes"
                    ),
                };
                self.finish_with(request_id, ReplyBody::ProducerCredit(outcome))
                    .await;
            }
            CreditRouting::NotOpen => {
                let outcome = ProducerCreditOutcome {
                    disposition: ProducerCreditDisposition::NotGranted(
                        ProducerCreditRefusal::ProducerEnded,
                    ),
                    message: format!("this session holds no open producer {producer}"),
                };
                self.finish_with(request_id, ReplyBody::ProducerCredit(outcome))
                    .await;
            }
        }
    }

    /// Closes a producer. Its pump answers once every batch it submitted has its outcome.
    pub(super) async fn close_producer(&self, request_id: RequestId, close: CloseIngestorRequest) {
        if let Err(rejection) = self.register(request_id, InFlightKind::Request, None, None) {
            self.reject(request_id, rejection).await;
            return;
        }
        if self.producers.route_close(close.producer, request_id) {
            return;
        }
        let outcome = CloseIngestorOutcome {
            disposition: CloseIngestorDisposition::NotOpen,
            message: format!("this session holds no open producer {}", close.producer),
        };
        self.finish_with(request_id, ReplyBody::CloseIngestor(outcome))
            .await;
    }
}

/// The task that answers one producer: every batch it submitted, its admission changes, its close
/// and its end.
struct ProducerPump {
    shared: Arc<SessionShared>,
    producer: ProducerId,
    /// `None` once the producer asked to close or broke its credit; the endpoint then answers
    /// what it holds and closes the events.
    route: Option<ProducerRoute>,
    events: ClientProducerEvents,
    commands: mpsc::UnboundedReceiver<PumpCommand>,
    commands_open: bool,
    admission_open: bool,
    credit: Arc<ProducerCredit>,
    /// Ends the reservations of the producer's credits however the pump stops.
    _release: CreditRelease,
    /// The credit requests whose memory is being reserved, with their window shares.
    credits: BTreeMap<RequestId, u64>,
    /// The batches handed to the endpoint and not answered yet, with their credits.
    outstanding: BTreeMap<RequestId, GrantedCredit>,
    /// Closes to answer once the producer is released.
    closers: Vec<RequestId>,
    /// Whether the producer broke its window or a credit, which its end reports.
    violated: bool,
    _hold: ProducerHold,
}

/// How a producer's pump stops.
enum PumpEnd {
    /// The endpoint ended the producer.
    Ended(ClientProducerEndReason),
    /// The endpoint released the producer after a close, or after a protocol violation closed it.
    Released,
}

impl ProducerPump {
    async fn run(mut self) {
        let end = loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                biased;
                () = self.shared.ended() => {
                    // The session is gone: dropping the route detaches the producer, and admitted
                    // work continues in the graph with nobody left to answer.
                    return;
                }
                changed = self.events.admission.changed(), if self.admission_open => {
                    if changed.is_err() {
                        self.admission_open = false;
                        continue;
                    }
                    let admission = *self.events.admission.borrow_and_update();
                    let frame = ProducerAdmissionChanged {
                        producer: self.producer,
                        admission,
                    }
                    .encode(self.shared.limits());
                    match frame {
                        Ok(frame) => {
                            if self.shared.send_frame(frame).await.is_err() {
                                return;
                            }
                        }
                        Err(error) => debug!(error = %format_args!("{error:#}"), "an admission change does not fit a frame"),
                    }
                }
                event = self.events.outcomes.recv() => match event {
                    Some(ClientProducerEvent::Outcome {
                        submission,
                        outcome,
                        detail,
                    }) => {
                        let submission = RequestId::new(submission.get());
                        self.answer(submission, outcome, detail).await;
                    }
                    Some(ClientProducerEvent::Ended(reason)) => break PumpEnd::Ended(reason),
                    None => break PumpEnd::Released,
                },
                command = self.commands.recv(), if self.commands_open => match command {
                    Some(command) => self.command(command).await,
                    None => self.commands_open = false,
                },
            }
        };
        self.finish(end).await;
    }

    async fn command(&mut self, command: PumpCommand) {
        match command {
            PumpCommand::CreditRequested { request, share } => {
                self.credits
                    .insert(request, share)
                    .discarded("a request identity is asked for credit once");
            }
            PumpCommand::CreditHeld { request, charge } => {
                let Some(share) = self.credits.remove(&request) else {
                    return;
                };
                if self.route.is_none() {
                    // The producer closed or broke its window: it takes no more batches.
                    self.credit.release(share);
                    self.not_granted(request).await;
                    return;
                }
                let granted = GrantedCredit {
                    share,
                    _charge: charge,
                };
                // Kept before the reply is queued: the client sends the batch only after reading
                // it.
                self.credit
                    .grant(ProducerCreditId::requested_by(request), granted);
                let outcome = ProducerCreditOutcome {
                    disposition: ProducerCreditDisposition::Granted,
                    message: String::new(),
                };
                self.shared
                    .finish_with(request, ReplyBody::ProducerCredit(outcome))
                    .await;
            }
            PumpCommand::CreditNotHeld { request } => {
                let Some(share) = self.credits.remove(&request) else {
                    return;
                };
                self.credit.release(share);
                self.not_granted(request).await;
            }
            PumpCommand::CreditViolation { request } => {
                self.violated = true;
                self.not_granted(request).await;
                if let Some(route) = self.route.take() {
                    route.close();
                }
            }
            PumpCommand::Submit {
                submission,
                credit,
                batch,
                granted,
            } => {
                let Some(route) = &self.route else {
                    // A batch the receive loop routed before the close that follows it in the
                    // queue: the close already stopped admission, so it is not admitted.
                    self.credit.release(granted.share);
                    self.refuse(submission, ClientSubmissionRefusal::ProducerEnded)
                        .await;
                    return;
                };
                let routed = route.submit(ClientSubmissionId::new(submission.get()), credit, batch);
                if let Err(RouteEnded) = routed {
                    // The link to the executing node ended before it took the batch, so the batch
                    // never left this node; the link's end follows among the producer's events.
                    self.credit.release(granted.share);
                    self.refuse(submission, ClientSubmissionRefusal::ProducerEnded)
                        .await;
                    return;
                }
                self.outstanding.insert(submission, granted);
            }
            PumpCommand::BatchViolation { submission } => {
                self.violated = true;
                self.refuse(submission, ClientSubmissionRefusal::CreditExceeded)
                    .await;
                if let Some(route) = self.route.take() {
                    route.close();
                }
            }
            PumpCommand::Close { request } => {
                self.closers.push(request);
                if let Some(route) = self.route.take() {
                    route.close();
                }
            }
        }
    }

    /// Answers a credit request whose producer takes no more batches. Nothing is held for it.
    async fn not_granted(&self, request: RequestId) {
        let outcome = ProducerCreditOutcome {
            disposition: ProducerCreditDisposition::NotGranted(
                ProducerCreditRefusal::ProducerEnded,
            ),
            message: format!("producer {} takes no more batches", self.producer),
        };
        self.shared
            .finish_with(request, ReplyBody::ProducerCredit(outcome))
            .await;
    }

    /// Answers a batch the endpoint answered, returning its credit first.
    async fn answer(
        &mut self,
        submission: RequestId,
        outcome: ClientSubmissionOutcome,
        detail: Option<String>,
    ) {
        let Some(granted) = self.outstanding.remove(&submission) else {
            return;
        };
        self.credit.release(granted.share);
        drop(granted);
        if let ClientSubmissionOutcome::Rows(rows) = outcome {
            self.shared.finish_submission_rows(submission, *rows).await;
            return;
        }
        let outcome = SubmissionOutcome {
            outcome,
            message: detail.unwrap_or_default(),
        };
        self.shared
            .finish_with(submission, ReplyBody::Submission(outcome))
            .await;
    }

    /// Answers a batch that never reached the endpoint.
    async fn refuse(&self, submission: RequestId, refusal: ClientSubmissionRefusal) {
        let message = match refusal {
            ClientSubmissionRefusal::CreditExceeded => format!(
                "the batch names no granted credit of producer {} or exceeds its credit, which \
                 ends the producer",
                self.producer
            ),
            _ => format!("producer {} takes no more batches", self.producer),
        };
        let outcome = SubmissionOutcome {
            outcome: ClientSubmissionOutcome::NotAdmitted(refusal),
            message,
        };
        self.shared
            .finish_with(submission, ReplyBody::Submission(outcome))
            .await;
    }

    /// Answers everything the producer still holds and reports how it ended.
    async fn finish(mut self, end: PumpEnd) {
        self.shared.producers.remove(self.producer);
        self.route = None;
        self.commands.close();
        // Requests the receive loop routed before the producer left the session's table never
        // reached the endpoint, and credits still being reserved stop waiting.
        self.credit.released.cancel();
        while let Ok(command) = self.commands.try_recv() {
            match command {
                PumpCommand::CreditRequested { request, share } => {
                    self.credits
                        .insert(request, share)
                        .discarded("a request identity is asked for credit once");
                }
                // Answered with the other credits still waiting, below; the charge goes now.
                PumpCommand::CreditHeld { .. } | PumpCommand::CreditNotHeld { .. } => {}
                PumpCommand::CreditViolation { request } => {
                    self.violated = true;
                    self.not_granted(request).await;
                }
                PumpCommand::Submit {
                    submission,
                    granted,
                    ..
                } => {
                    self.credit.release(granted.share);
                    self.refuse(submission, ClientSubmissionRefusal::ProducerEnded)
                        .await;
                }
                PumpCommand::BatchViolation { submission } => {
                    self.violated = true;
                    self.refuse(submission, ClientSubmissionRefusal::CreditExceeded)
                        .await;
                }
                PumpCommand::Close { request } => self.closers.push(request),
            }
        }
        let waiting = std::mem::take(&mut self.credits);
        for (request, share) in waiting {
            nervix_primitives::task::consume_budget().await;
            self.credit.release(share);
            self.not_granted(request).await;
        }
        self.credit.release_unused();
        let reason = match end {
            PumpEnd::Ended(reason) => Some(reason),
            PumpEnd::Released if self.violated => Some(ClientProducerEndReason::ProtocolViolated),
            PumpEnd::Released if self.closers.is_empty() => {
                // The endpoint let the producer go without a close or an end, which only a lost
                // owner does.
                Some(ClientProducerEndReason::OwnerLost)
            }
            PumpEnd::Released => None,
        };
        let outstanding = std::mem::take(&mut self.outstanding);
        for (submission, granted) in outstanding {
            nervix_primitives::task::consume_budget().await;
            self.credit.release(granted.share);
            drop(granted);
            let outcome = SubmissionOutcome {
                outcome: ClientSubmissionOutcome::OutcomeUnknown(
                    ClientOutcomeUncertainty::OwnerLost,
                ),
                message: format!(
                    "producer {} ended before the batch's outcome was established",
                    self.producer
                ),
            };
            self.shared
                .finish_with(submission, ReplyBody::Submission(outcome))
                .await;
        }
        let closers = std::mem::take(&mut self.closers);
        for request in closers {
            let outcome = CloseIngestorOutcome {
                disposition: CloseIngestorDisposition::Closed,
                message: format!("producer {} closed", self.producer),
            };
            self.shared
                .finish_with(request, ReplyBody::CloseIngestor(outcome))
                .await;
        }
        let Some(reason) = reason else {
            debug!(producer = %self.producer, "a producer closed");
            return;
        };
        debug!(
            producer = %self.producer,
            reason = reason.as_ref(),
            "a producer ended"
        );
        let ended = ProducerEnded {
            producer: self.producer,
            reason,
            message: format!("producer {} ended: {}", self.producer, reason.as_ref()),
        };
        match ended.encode(self.shared.limits()) {
            Ok(frame) => {
                if self.shared.send_frame(frame).await.is_err() {
                    debug!(producer = %self.producer, "the session ended before a producer's end");
                }
            }
            Err(error) => {
                debug!(error = %format_args!("{error:#}"), "a producer end does not fit a frame")
            }
        }
    }
}

#[cfg(test)]
#[path = "producers_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "checks the production credit reservation against its release"
    )
)]
#[path = "producers_shuttle_tests.rs"]
mod shuttle_tests;
