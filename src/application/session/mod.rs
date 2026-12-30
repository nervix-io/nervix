//! One client session, whatever transport carries its frames.
//!
//! Layer: edges.
//!
//! - **Owns.** Correlating every reply with the request it answers, running the requests that
//!   change a session in the order they were written while completion, domain, inspection and
//!   cancellation requests proceed beside them, deciding each cancellation against its request's
//!   admission, refusing what a session cannot serve with typed rejections, encoding replies and
//!   transferring the ones larger than a frame, the unsolicited events a session receives, the
//!   domain clocks it follows, the producers it holds open, and the emitter consumers it serves.
//! - **Depends on.** The client wire contract, the command pipeline and the control-plane use
//!   cases behind it, and the execution classes large replies are encoded under.
//! - **Must not know.** How a transport frames, authenticates or closes a session.
//!
//! A request is served on one of two lanes. Commands, transaction and domain clock attachments,
//! subscription changes, producer opens and consumer opens all change the session, so they run one at a time in
//! the order the client wrote them. Everything else only reads it, from the view the ordered lane
//! last published, and runs beside them, so a long command never delays a completion, an
//! inspection, a domain request or a cancellation. Consumer reads, settlement and close also
//! run beside the ordered lane, so a command waiting on graph drain cannot delay an application
//! ACK. A submitted batch and a producer close are
//! handed to their producer without waiting on either lane: the receive loop never waits for a
//! batch's outcome. A command that is one `CANCEL '<id>'` or `ENFORCE '<id>'` alone also runs beside
//! the ordered lane, so a session can end the wait of its own command.
//!
//! Every request has exactly one terminal reply. Whoever takes the request's in-flight entry owes
//! it: the lane that served it, or a cancellation. A cancellation decides against admission
//! atomically: before admission the request never begins any effect, and after admission its
//! effects continue and only the wait for them ends. When the session ends, no reply follows for a
//! request still in flight, and a request not yet admitted never begins.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

pub(in crate::application) mod admission;
mod clock_attachments;
mod console_calls;
mod consumers;
#[cfg(test)]
pub(crate) use clock_attachments::{ClockDeliveryOrder, NextClockFrame};
mod download;
mod events;
pub(in crate::application) mod grpc;
pub(in crate::application) mod leadership;
pub(in crate::application) mod outbound;
mod outcome;
mod producers;
mod progress;
pub(in crate::application) mod refused_opens;
mod restore;
mod upload;
pub(in crate::application) mod websocket;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;

use std::{collections::BTreeMap, time::Duration};

use error_stack::Report;
use futures_util::{Stream, StreamExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    AttachDomainClockRequest, AttachTransactionRequest, CancelOutcome, CancelRequest, CancelState,
    CancellationStage, ChoiceLookupRequest, ClientFrame, ClientMessage, ClientRequest,
    CloseEmitterRequest, CommandDisposition, CommandRequest, DetachDomainClockRequest,
    DomainClockAttachDisposition, DomainClockAttachOutcome, DomainClockAttachRefusal,
    DomainClockDetachDisposition, DomainClockDetachOutcome, DomainList, DomainSelection,
    EncodedFrame, InspectTransactionRequest, InspectionOutcome, MAX_IN_FLIGHT_REQUESTS,
    OpenEmitterRequest, OpenIngestorRequest, ProgressInterval, ReadEmitterBatchRequest,
    RefusalRecovery, RefusedOpenAvailable, RefusedOpenKind, Reply, ReplyBody, ReplyDelivery,
    RequestCancelled, RequestId, RequestRejected, RequestRejection, SelectDomainRequest,
    ServerFrame, SessionEndReason, SessionEnding, SessionLimits, SettleEmitterBatchRequest,
    SubscribeDisposition, SubscribeOutcome, SubscribeRequest, SubscriptionRefusal,
    SubscriptionType, SuggestRequest, UnsubscribeDisposition, UnsubscribeOutcome,
    UnsubscribeRequest, VerifiedFrame, WireDecodeError, WireEncodeError,
};
use nervix_consensus::CredentialRevocation;
use nervix_execution::{CpuForm, CpuSemaphore, ExecutionError, MemoryClass};
use nervix_models::{
    CommandExecutionReference, CreateSubscription, DeleteSubscription, DomainName,
    TransactionInspectionRequest, UserName,
};
use nervix_plexus::{
    client_statement::{ClientStatement, ParsedClientStatement},
    operation::single_operation_command,
};
use nervix_primitives::{
    sync::{
        Arc, Notify,
        blocking::{Mutex, RwLock},
        mpsc, watch,
    },
    task::AbortHandle,
    time::Instant,
};
use nervix_recovery::Discarded as _;
use tracing::{debug, warn};

use self::{
    admission::{CancelledBeforeAdmission, CancelledStage, RequestAdmission},
    clock_attachments::ClockAttachments,
    consumers::SessionConsumers,
    outbound::{LaneClosed, SessionOutbound},
    outcome::{attach_outcome, command_outcome, leader_redirect, wire_diagnostics},
    producers::SessionProducers,
    refused_opens::{
        RefusalWatch, RefusedOpens, RegisteredOpen, SubscriptionRefusalCause,
        SubscriptionRefusalPassing,
    },
};
use super::{
    client_traffic::{ClientTraffic, ReplyEnding},
    command_result::{CommandRecord, CommandResult},
    model_mutation::command_error,
    session_service::{SessionServiceImpl, rejected_source_response},
    statement_grammar::with_statement_grammar,
    subscription::{
        OpenedSubscription, RefusedSubscription, SessionDelivery, SessionSubscriptions, SessionView,
    },
    transaction::TransactionInspectionOutcome,
};

/// The client listener a session, or any other call a client makes, arrived on. Its `snake_case`
/// name labels the node's client traffic series.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::IntoStaticStr, strum::EnumIter)]
#[strum(serialize_all = "snake_case")]
pub(in crate::application) enum SessionTransport {
    /// A native client over gRPC, served by any node.
    Grpc,
    /// The web console over its WebSocket, served only by the leader.
    Console,
}

/// What a transport hands its session.
pub(in crate::application) enum InboundFrame {
    Frame(VerifiedFrame<ClientFrame>),
    /// The client ended its side of the session cleanly.
    Closed,
    /// The transport failed. The session ends without a clean close.
    Failed,
}

/// A request that changes the session, served in the order the client wrote it.
#[derive(strum::IntoStaticStr)]
enum OrderedRequest {
    Command(CommandRequest),
    Attach(AttachTransactionRequest),
    Subscribe(SubscribeRequest),
    Unsubscribe(UnsubscribeRequest),
    AttachDomainClock(AttachDomainClockRequest),
    DetachDomainClock(DetachDomainClockRequest),
    OpenIngestor(OpenIngestorRequest),
    OpenEmitter(OpenEmitterRequest),
}

/// Why a session refuses a session-local request while it holds an active transaction. Such a
/// request belongs to the session rather than to the transaction, so it is sent on its own once
/// the transaction has finished.
const SESSION_LOCAL_IN_TRANSACTION: &str =
    "session-scoped and client-local statements cannot be queued in a transaction";

/// A request that only reads the session, served beside the ordered lane.
enum ConcurrentRequest {
    Suggest(SuggestRequest),
    Choice(ChoiceLookupRequest),
    ListDomains,
    SelectDomain(SelectDomainRequest),
    Inspect(InspectTransactionRequest),
    ReadEmitterBatch(ReadEmitterBatchRequest),
    SettleEmitterBatch(SettleEmitterBatchRequest),
    CloseEmitter(CloseEmitterRequest),
    /// A command that is one `CANCEL '<id>'` or `ENFORCE '<id>'` alone. It ends the wait of another
    /// command and changes nothing of the session, so the command it ends never holds it up.
    ResolveOperation(CommandRequest),
}

/// The lane a request is served on.
enum RoutedRequest {
    Ordered(OrderedRequest),
    Concurrent(ConcurrentRequest),
}

impl RoutedRequest {
    /// A command that is one `CANCEL '<id>'` or `ENFORCE '<id>'` alone runs beside the ordered lane,
    /// and every other command on it.
    fn for_command(command: CommandRequest) -> Self {
        let resolves_operation = command.expected_transaction_position.is_none()
            && single_operation_command(&command.query).is_some();
        if resolves_operation {
            return Self::Concurrent(ConcurrentRequest::ResolveOperation(command));
        }
        Self::Ordered(OrderedRequest::Command(command))
    }

    /// The execution reference of the command whose wait this request's progress reports name.
    fn waiting_command(&self) -> Option<CommandExecutionReference> {
        match self {
            Self::Ordered(OrderedRequest::Command(command)) => {
                Some(command.execution_reference.clone())
            }
            Self::Ordered(_) | Self::Concurrent(_) => None,
        }
    }
}

/// An ordered request and the admission decision it is served under.
struct OrderedWork {
    request_id: RequestId,
    admission: Arc<RequestAdmission>,
    request: OrderedRequest,
}

/// One request of the session still owed its terminal reply.
struct InFlight {
    admission: Arc<RequestAdmission>,
    /// The task serving a request that runs beside the ordered lane. An ordered request has none.
    task: Option<AbortHandle>,
    kind: InFlightKind,
    /// When the request is next reported in progress, for a request that asked for reports.
    progress: Option<ProgressSchedule>,
    /// The execution reference of the request's command, whose wait its reports name.
    command: Option<CommandExecutionReference>,
    /// Whether a report has already said that the command waits.
    wait_reported: bool,
}

/// How often one in-flight request is reported in progress, and when it is reported next.
#[derive(Debug, Clone, Copy)]
struct ProgressSchedule {
    every: Duration,
    due: Instant,
}

/// The requests whose progress report is due now, and when the next one falls due.
struct DueProgress {
    requests: Vec<ReportedRequest>,
    next: Option<Instant>,
}

/// A request a progress report is for, and the command whose wait the report names.
struct ReportedRequest {
    request_id: RequestId,
    command: Option<CommandExecutionReference>,
}

/// What an in-flight entry answers for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InFlightKind {
    /// A request the session's in-flight limit bounds, which a cancellation can end.
    Request,
    /// A submitted batch. Its producer's window bounds these rather than the in-flight limit, and
    /// its outcome always follows: nothing a client sends withdraws it.
    Submission,
    /// A producer's credit request. Like a submitted batch, its producer's window bounds these
    /// rather than the in-flight limit, and its reply always follows.
    Credit,
}

/// The requests of a session still owed their terminal reply, and how many of them the in-flight
/// limit counts.
#[derive(Default)]
struct InFlightRequests {
    entries: BTreeMap<RequestId, InFlight>,
    /// Entries of kind [`InFlightKind::Request`].
    requests: usize,
}

impl InFlightRequests {
    fn remove(&mut self, request_id: &RequestId) -> Option<InFlight> {
        let removed = self.entries.remove(request_id)?;
        if let InFlightKind::Request = removed.kind {
            self.requests = self
                .requests
                .checked_sub(1)
                .verified("every request entry was counted when it was registered");
        }
        Some(removed)
    }
}

/// The entry a cancellation reads of the request it targets.
struct CancelTarget {
    admission: Arc<RequestAdmission>,
    task: Option<AbortHandle>,
    kind: InFlightKind,
}

/// What a session queued for a reply it owed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QueuedReply {
    /// The reply, whole.
    Reply,
    /// A rejection in place of a reply that could not be encoded.
    Rejection,
    /// Nothing: another path already answered the request, or the session ended first.
    Nothing,
}

/// Why a reply could not be encoded.
enum ReplyEncodingFailure {
    /// The reply does not fit the session limits.
    Encoding(Report<WireEncodeError>),
    /// The executor did not run the job: the node is stopping, or the job failed.
    Workers(Report<ExecutionError>),
}

impl ReplyEncodingFailure {
    /// The rejection that answers the request instead.
    fn rejection(self) -> RequestRejected {
        match self {
            Self::Encoding(error) => RequestRejected {
                rejection: RequestRejection::ReplyTooLarge,
                field: None,
                message: error.current_context().to_string(),
            },
            Self::Workers(error) => RequestRejected {
                rejection: RequestRejection::ServerBusy,
                field: None,
                message: format!(
                    "the server's workers did not prepare the reply: {}",
                    error.current_context()
                ),
            },
        }
    }
}

/// Everything the tasks of one session share.
pub(super) struct SessionShared {
    service: SessionServiceImpl,
    transport: SessionTransport,
    delivery: SessionDelivery,
    in_flight: Mutex<InFlightRequests>,
    /// Wakes the progress task when a request that asked for progress reports is registered.
    progress_changed: Notify,
    /// The session as the ordered lane last left it, for the requests that run beside it.
    view: RwLock<SessionView>,
    /// The domain whose observations the session receives.
    selection: watch::Sender<Option<DomainName>>,
    producers: SessionProducers,
    consumers: SessionConsumers,
    /// The refused opens the session announces once their cause has passed.
    refused_opens: RefusedOpens,
}

impl SessionShared {
    fn limits(&self) -> &SessionLimits {
        &self.delivery.limits
    }

    fn traffic(&self) -> &ClientTraffic {
        &self.service.inner.traffic
    }

    /// Queues one control frame for the client. An error means the session ended or its
    /// transport stopped taking frames.
    async fn send_frame(&self, frame: EncodedFrame<ServerFrame>) -> Result<(), LaneClosed> {
        self.delivery.outbound.send(frame).await
    }

    async fn send_command_record(
        &self,
        request_id: RequestId,
        record: CommandRecord,
        deadline: Option<nervix_primitives::time::Instant>,
    ) -> Result<(), nervix_models::StateInspectionRejection> {
        use nervix_models::StateInspectionRejection;

        let body = match record {
            CommandRecord::WasmState(record) => ReplyBody::WasmStateRecord(Box::new(record)),
            CommandRecord::Describe(record) => ReplyBody::DescribeRecord(Box::new(record)),
        };
        let reply = Reply { request_id, body };
        let delivery = match self.encode_reply(reply, None).await {
            Ok(delivery) => delivery,
            Err(ReplyEncodingFailure::Encoding(error)) => {
                debug!(%request_id, error = %format_args!("{error:#}"), "could not encode a command record");
                return Err(StateInspectionRejection::ReplyTooLarge);
            }
            Err(ReplyEncodingFailure::Workers(error)) => {
                debug!(%request_id, error = %format_args!("{error:#}"), "could not prepare a command record");
                return Err(StateInspectionRejection::NotReady);
            }
        };
        match delivery {
            ReplyDelivery::Frame(frame) => {
                self.send_record_frame(request_id, frame, deadline).await
            }
            ReplyDelivery::Transfer(parts) => {
                for part in parts {
                    self.send_record_frame(request_id, part, deadline).await?;
                    self.traffic().transfer_part(self.transport);
                }
                Ok(())
            }
        }
    }

    /// Queues one frame of a command record, as long as the command is still owed its reply. A
    /// cancelled command may have been answered while the frame waited for room, and nothing of a
    /// command follows the reply that ends it. A record written under a deadline is refused once
    /// the deadline passes; one without a deadline waits for room for as long as the session lives.
    async fn send_record_frame(
        &self,
        request_id: RequestId,
        frame: EncodedFrame<ServerFrame>,
        deadline: Option<nervix_primitives::time::Instant>,
    ) -> Result<(), nervix_models::StateInspectionRejection> {
        use nervix_models::StateInspectionRejection;

        let place = self.record_place(deadline).await?;
        // Whoever ends the command takes its entry under this lock before queueing the reply, so a
        // frame queued under it is ahead of that reply.
        let in_flight = self.in_flight.lock();
        if !in_flight.entries.contains_key(&request_id) {
            return Err(StateInspectionRejection::OwnerUnavailable);
        }
        place.queue(frame);
        Ok(())
    }

    /// Room for one frame of a command record.
    async fn record_place(
        &self,
        deadline: Option<nervix_primitives::time::Instant>,
    ) -> Result<outbound::ControlPlace<'_>, nervix_models::StateInspectionRejection> {
        use nervix_models::StateInspectionRejection;
        use nervix_primitives::time::{Instant, sleep_until};

        let outbound = &self.delivery.outbound;
        let Some(deadline) = deadline else {
            return outbound
                .place()
                .await
                .map_err(|_| StateInspectionRejection::OwnerUnavailable);
        };
        if Instant::now() >= deadline {
            return Err(StateInspectionRejection::Deadline);
        }
        nervix_primitives::select! {
            biased;
            _ = nervix_primitives::declare_timer!(deadline, "Bounds the wait by the operation's deadline", sleep_until(deadline)) => Err(StateInspectionRejection::Deadline),
            place = outbound.place() => place.map_err(|_| StateInspectionRejection::OwnerUnavailable),
        }
    }

    /// Resolves once the session has ended, whatever ended it.
    async fn ended(&self) {
        self.delivery.outbound.ended().await;
    }

    async fn credential_revoked(&self) -> CredentialRevocation {
        match self.delivery.outbound.authentication() {
            Some(authentication) => authentication.revoked().await,
            None => std::future::pending().await,
        }
    }

    /// Takes the request's in-flight entry. `true` means the caller owes it its terminal reply.
    fn finish(&self, request_id: RequestId) -> bool {
        self.in_flight.lock().remove(&request_id).is_some()
    }

    /// Sends the terminal reply of a request whose entry the caller still has to take, and says
    /// what was queued. [`QueuedReply::Nothing`] means another path already answered the request,
    /// or the session ended.
    async fn finish_with(&self, request_id: RequestId, body: ReplyBody) -> QueuedReply {
        if !self.finish(request_id) {
            return QueuedReply::Nothing;
        }
        self.reply(request_id, body).await
    }

    /// Encodes and queues one reply, splitting it into transfer parts when it is larger than a
    /// frame. A reply that cannot be encoded is replaced by a typed rejection, never truncated.
    async fn reply(&self, request_id: RequestId, body: ReplyBody) -> QueuedReply {
        self.reply_presented(request_id, body, None).await
    }

    async fn reply_presented(
        &self,
        request_id: RequestId,
        body: ReplyBody,
        state_format: Option<nervix_models::InspectionFormat>,
    ) -> QueuedReply {
        let ending = ReplyEnding::of(&body);
        let reply = Reply { request_id, body };
        let (delivery, queued) = match self.encode_reply(reply, state_format).await {
            Ok(delivery) => {
                self.traffic().reply(self.transport, ending);
                (delivery, QueuedReply::Reply)
            }
            Err(failure) => {
                let rejection = failure.rejection();
                debug!(
                    %request_id,
                    message = rejection.message,
                    "a session reply was replaced by a rejection"
                );
                self.traffic()
                    .reply(self.transport, ReplyEnding::Rejected(rejection.rejection));
                let rejected = Reply {
                    request_id,
                    body: ReplyBody::Rejected(rejection),
                };
                match rejected.encode(self.limits()) {
                    Ok(delivery) => (delivery, QueuedReply::Rejection),
                    Err(error) => {
                        warn!(%request_id, error = %format_args!("{error:#}"), "a session rejection does not fit a frame");
                        return QueuedReply::Nothing;
                    }
                }
            }
        };
        match delivery {
            ReplyDelivery::Frame(frame) => {
                if self.send_frame(frame).await.is_err() {
                    debug!(%request_id, "the session ended before its reply was queued");
                    return QueuedReply::Nothing;
                }
            }
            ReplyDelivery::Transfer(parts) => {
                for part in parts {
                    nervix_primitives::task::consume_budget().await;
                    if self.send_frame(part).await.is_err() {
                        debug!(%request_id, "the session ended during a reply transfer");
                        return QueuedReply::Nothing;
                    }
                    self.traffic().transfer_part(self.transport);
                }
            }
        }
        queued
    }

    /// Encodes a reply. A reply carrying an impact report, the partitions of a sync or the memory of
    /// a domain can be large, so it is encoded behind the control semaphore within the session
    /// transfer limit. Other replies are small and encoded in place.
    async fn encode_reply(
        &self,
        reply: Reply,
        state_format: Option<nervix_models::InspectionFormat>,
    ) -> Result<ReplyDelivery, ReplyEncodingFailure> {
        let carries_report = match &reply.body {
            ReplyBody::WasmStateRecord(record) => {
                matches!(
                    record.as_ref(),
                    nervix_client_wire::WasmStateRecord::Branch { .. }
                )
            }
            ReplyBody::DescribeRecord(record) => matches!(
                record.as_ref(),
                nervix_client_wire::DescribeRecord::ParametrizerOwner { .. }
            ),
            ReplyBody::Inspection(InspectionOutcome::Inspected(_)) => true,
            ReplyBody::Command(outcome) => {
                outcome.inspection.is_some()
                    || outcome.state.is_some()
                    || outcome.node_inspection.is_some()
                    || outcome.domain_memory.is_some()
                    || outcome.sync_report.is_some()
                    || outcome.user_inspection.is_some()
            }
            _ => false,
        };
        if !carries_report {
            return reply
                .encode(self.limits())
                .map_err(ReplyEncodingFailure::Encoding);
        }
        let executor = self.service.inner.runtime.executor();
        // The job takes no charge of its own: the report it encodes holds its own, and the reply it
        // produces is bounded by the session transfer limit, which the encoder enforces as the
        // reply grows. A charge taken here would wait for room while the report holds part of the
        // same class.
        let reservation = executor.charge_nothing(MemoryClass::Commands);
        let limits = *self.limits();
        let encoded = executor
            .run(
                CpuForm::Behind(CpuSemaphore::Control),
                reservation,
                move |_charge, _cancellation| {
                    encode_presented_state_reply(reply, &limits, state_format)
                },
            )
            .await
            .map_err(ReplyEncodingFailure::Workers)?;
        encoded.map_err(ReplyEncodingFailure::Encoding)
    }

    /// Answers a request that was not served.
    async fn reject(&self, request_id: RequestId, rejection: RequestRejected) {
        let queued = self.reply(request_id, ReplyBody::Rejected(rejection)).await;
        if let QueuedReply::Nothing = queued {
            debug!(%request_id, "a request rejection was not queued");
        }
    }

    /// Tells the client why the session ends, and ends it. Ending never waits on the client: the
    /// transport writes the ending after the control frames already queued, if the client reads
    /// that far.
    fn end(&self, reason: SessionEndReason) {
        let ending = match (SessionEnding { reason }).encode(self.limits()) {
            Ok(frame) => Some(frame),
            Err(error) => {
                warn!(error = %format_args!("{error:#}"), "a session ending does not fit a frame");
                None
            }
        };
        self.delivery.outbound.end(ending);
    }

    fn publish_view(&self, subscriptions: &SessionSubscriptions) {
        *self.view.write() = subscriptions.view();
    }

    /// Registers a request that is to be served, unless its identity is already in flight or,
    /// for a request the in-flight limit counts, the session is at that limit.
    fn register(
        &self,
        request_id: RequestId,
        kind: InFlightKind,
        progress: Option<ProgressInterval>,
        command: Option<CommandExecutionReference>,
    ) -> Result<Arc<RequestAdmission>, RequestRejected> {
        let mut in_flight = self.in_flight.lock();
        if in_flight.entries.contains_key(&request_id) {
            return Err(RequestRejected {
                rejection: RequestRejection::DuplicateRequestId,
                field: Some("ClientMessage.request_id".to_string()),
                message: format!("request {request_id} is already in flight in this session"),
            });
        }
        if let InFlightKind::Request = kind {
            if in_flight.requests >= MAX_IN_FLIGHT_REQUESTS {
                return Err(RequestRejected {
                    rejection: RequestRejection::TooManyRequestsInFlight,
                    field: None,
                    message: format!(
                        "the session already has {MAX_IN_FLIGHT_REQUESTS} requests in flight; \
                         send this one again once an earlier one is answered"
                    ),
                });
            }
            in_flight.requests = in_flight
                .requests
                .checked_add(1)
                .verified("the count is below the in-flight limit, checked above");
        }
        let admission = Arc::new(RequestAdmission::for_authentication(
            self.delivery.outbound.authentication().cloned(),
        ));
        // A client chooses the interval, so one too long for any instant to fall due at asks for
        // no report the session could ever send.
        let progress = match progress {
            Some(interval) => {
                Instant::now()
                    .checked_add(interval.get())
                    .map(|due| ProgressSchedule {
                        every: interval.get(),
                        due,
                    })
            }
            None => None,
        };
        in_flight.entries.insert(
            request_id,
            InFlight {
                admission: admission.clone(),
                task: None,
                kind,
                progress,
                command,
                wait_reported: false,
            },
        );
        drop(in_flight);
        if progress.is_some() {
            self.progress_changed.notify_one();
        }
        Ok(admission)
    }

    /// Whether a testing fault silences this node's progress reports: a client waiting on the node
    /// then hears silence, as it would from a node that stopped answering.
    #[cfg(feature = "testing")]
    fn progress_is_withheld(&self) -> bool {
        let node = self.service.inner.consensus.local_node_id();
        self.service
            .inner
            .runtime
            .fault_injection()
            .request_progress_withheld_on(node)
    }

    /// The reports due now, unless a testing fault silences this node's progress reports.
    #[cfg(feature = "testing")]
    fn withhold_faulted_progress(&self, due: DueProgress) -> DueProgress {
        if self.progress_is_withheld() {
            return DueProgress {
                requests: Vec::new(),
                next: due.next,
            };
        }
        due
    }

    /// Takes the requests whose progress report is due at `now`, schedules each one's next report
    /// an interval later, and says when the earliest report still to come falls due.
    fn take_due_progress(&self, now: Instant) -> DueProgress {
        let mut in_flight = self.in_flight.lock();
        let mut requests = Vec::new();
        let mut next: Option<Instant> = None;
        for (request_id, entry) in &mut in_flight.entries {
            let Some(schedule) = entry.progress else {
                continue;
            };
            let due = if schedule.due <= now {
                requests.push(ReportedRequest {
                    request_id: *request_id,
                    command: entry.command.clone(),
                });
                // A report whose successor no instant can hold is the request's last.
                let Some(due) = now.checked_add(schedule.every) else {
                    entry.progress = None;
                    continue;
                };
                entry.progress = Some(ProgressSchedule {
                    every: schedule.every,
                    due,
                });
                due
            } else {
                schedule.due
            };
            next = Some(match next {
                Some(earliest) if earliest <= due => earliest,
                _ => due,
            });
        }
        DueProgress { requests, next }
    }

    /// The commands that asked for progress and whose wait no report has named yet.
    fn unreported_commands(&self) -> Vec<ReportedRequest> {
        let in_flight = self.in_flight.lock();
        let mut requests = Vec::new();
        for (request_id, entry) in &in_flight.entries {
            if entry.progress.is_none() || entry.wait_reported || entry.command.is_none() {
                continue;
            }
            requests.push(ReportedRequest {
                request_id: *request_id,
                command: entry.command.clone(),
            });
        }
        requests
    }

    /// Records that a report named the wait of the command `request_id` sent.
    fn mark_wait_reported(&self, request_id: RequestId) {
        if let Some(entry) = self.in_flight.lock().entries.get_mut(&request_id) {
            entry.wait_reported = true;
        }
    }

    /// Records the task serving a request that runs beside the ordered lane, so a cancellation
    /// can stop it. A request answered before this runs has no entry left to record it in.
    fn attach_task(&self, request_id: RequestId, task: AbortHandle) {
        if let Some(entry) = self.in_flight.lock().entries.get_mut(&request_id) {
            entry.task = Some(task);
        }
    }

    fn cancel_target(&self, target: RequestId) -> Option<CancelTarget> {
        let in_flight = self.in_flight.lock();
        let entry = in_flight.entries.get(&target)?;
        Some(CancelTarget {
            admission: entry.admission.clone(),
            task: entry.task.clone(),
            kind: entry.kind,
        })
    }

    /// Serves a cancel request. The cancel itself is answered first; the target's own terminal
    /// reply follows it, unless the target was answered in the meantime. That reply says the target
    /// was cancelled, or is the target's own when the target answers its cancellation itself.
    async fn cancel(&self, request_id: RequestId, cancel: CancelRequest) {
        if self.in_flight.lock().entries.contains_key(&request_id) {
            let rejection = RequestRejected {
                rejection: RequestRejection::DuplicateRequestId,
                field: Some("ClientMessage.request_id".to_string()),
                message: format!("request {request_id} is already in flight in this session"),
            };
            self.reject(request_id, rejection).await;
            return;
        }
        let target = cancel.target;
        let Some(entry) = self.cancel_target(target) else {
            let outcome = CancelOutcome {
                target,
                state: CancelState::NotInFlight,
            };
            self.reply(request_id, ReplyBody::Cancel(outcome)).await;
            return;
        };
        let withdrawn = match entry.kind {
            InFlightKind::Request => None,
            InFlightKind::Submission => Some("submitted a batch"),
            InFlightKind::Credit => Some("asked for producer credit"),
        };
        if let Some(what) = withdrawn {
            let rejection = RequestRejected {
                rejection: RequestRejection::InvalidRequest,
                field: Some("CancelRequest.target_request_id".to_string()),
                message: format!(
                    "request {target} {what}, which cannot be withdrawn; its reply always follows"
                ),
            };
            self.reject(request_id, rejection).await;
            return;
        }
        let stage = entry.admission.cancel();
        let outcome = CancelOutcome {
            target,
            state: CancelState::Requested,
        };
        self.reply(request_id, ReplyBody::Cancel(outcome)).await;
        let stage = match stage {
            CancelledStage::BeforeAdmission => {
                if let Some(task) = entry.task {
                    task.abort();
                }
                CancellationStage::BeforeAdmission
            }
            CancelledStage::AfterAdmission => CancellationStage::AfterAdmission,
            // The target ends itself and replies with what it did.
            CancelledStage::CalledOff => return,
        };
        let cancelled = ReplyBody::Cancelled(RequestCancelled { stage });
        self.finish_with(target, cancelled).await;
    }

    /// Ends every request still in flight when the session ends. A request not yet admitted is
    /// decided cancelled, so it never begins an effect after its client is gone; an admitted one
    /// runs to its end without a reply, which comes soon for one that answers its own cancellation.
    fn abandon_in_flight(&self, keep_reply: Option<&CommandExecutionReference>) -> bool {
        let mut in_flight = self.in_flight.lock();
        let mut abandoned = std::mem::take(&mut *in_flight);
        if let Some(reference) = keep_reply {
            // In-flight commands are capped by the session limit. Only an admitted command can
            // have made the credential change whose execution reference the publication carries.
            let kept = abandoned.entries.iter().find_map(|(id, entry)| {
                if entry.command.as_ref() == Some(reference) && entry.admission.admitted() {
                    Some(*id)
                } else {
                    None
                }
            });
            if let Some(id) = kept
                && let Some(entry) = abandoned.remove(&id)
            {
                in_flight.entries.insert(id, entry);
                in_flight.requests = 1;
            }
        }
        let retained = !in_flight.entries.is_empty();
        drop(in_flight);
        for entry in abandoned.entries.into_values() {
            let stage = entry.admission.cancel();
            if let CancelledStage::BeforeAdmission = stage
                && let Some(task) = entry.task
            {
                task.abort();
            }
        }
        retained
    }
}

/// How a request that cannot be decoded is refused.
fn decode_rejection(error: &Report<WireDecodeError>) -> RequestRejected {
    let context = error.current_context();
    let (rejection, field) = match context {
        WireDecodeError::UnknownUnionVariant {
            field: "ClientMessage.request",
            ..
        } => (
            RequestRejection::UnsupportedRequest,
            "ClientMessage.request",
        ),
        WireDecodeError::UnknownEnumValue { field, .. } => {
            (RequestRejection::UnsupportedValue, *field)
        }
        WireDecodeError::UnknownUnionVariant { field, .. }
        | WireDecodeError::MissingField { field }
        | WireDecodeError::ZeroValue { field }
        | WireDecodeError::EmptyCollection { field }
        | WireDecodeError::TooManyEntries { field, .. }
        | WireDecodeError::StringTooLong { field, .. }
        | WireDecodeError::OutOfRange { field, .. }
        | WireDecodeError::InvalidValue { field, .. }
        | WireDecodeError::NonCanonicalSet { field } => (RequestRejection::InvalidRequest, *field),
        WireDecodeError::UnexpectedMessage { .. } => {
            (RequestRejection::InvalidRequest, "ClientMessage")
        }
    };
    RequestRejected {
        rejection,
        field: Some(field.to_string()),
        message: context.to_string(),
    }
}

impl SessionServiceImpl {
    /// Serves one session until its client leaves, its transport fails, or the node ends it.
    ///
    /// The transport hands its frames in through `inbound` and receives every frame the session
    /// sends through `outbound`. When this returns, the session's subscriptions are stopped, its
    /// transaction binding is released or cleanly closed, and nothing sends on `outbound` any
    /// more that matters to the client. A session the stopping node ends lets go of `inbound` at
    /// once, so its transport ends the call right after the ending rather than when this returns.
    pub(in crate::application) async fn run_session<S>(
        &self,
        user: UserName,
        transport: SessionTransport,
        limits: SessionLimits,
        mut inbound: S,
        outbound: SessionOutbound,
        write_ready: watch::Receiver<()>,
    ) where
        S: Stream<Item = InboundFrame> + Unpin + Send,
    {
        #[cfg(feature = "testing")]
        let acceptance_observer = self
            .inner
            .runtime
            .fault_injection()
            .session_acceptance_observer_on(self.inner.consensus.local_node_id());
        let _served = self.inner.traffic.serve_session(transport);
        let subscriptions = SessionSubscriptions::for_user(user);
        let (selection, _) = watch::channel(None);
        let shared = Arc::new(SessionShared {
            service: self.clone(),
            transport,
            delivery: SessionDelivery {
                outbound,
                limits,
                rows_per_frame: self
                    .inner
                    .operational
                    .session
                    .subscription_rows_per_frame()
                    .try_into()
                    .assured("the class validates the native subscription row count"),
            },
            in_flight: Mutex::new(InFlightRequests::default()),
            progress_changed: Notify::new(),
            view: RwLock::new(subscriptions.view()),
            selection,
            producers: SessionProducers::default(),
            consumers: SessionConsumers::default(),
            refused_opens: RefusedOpens::default(),
        });
        // Every queued request is registered in flight first, so the queue holds at most
        // `MAX_IN_FLIGHT_REQUESTS` requests even though the channel itself is unbounded.
        let (ordered_tx, ordered_rx) = mpsc::unbounded_channel();
        let lane = self.inner.service_tasks.spawn(run_ordered_lane(
            shared.clone(),
            ordered_rx,
            subscriptions,
        ));
        let events = self
            .inner
            .service_tasks
            .spawn(events::run_session_events(shared.clone(), write_ready));
        let progress = self
            .inner
            .service_tasks
            .spawn(progress::run_request_progress(shared.clone()));

        let mut closed_cleanly = false;
        let mut node_stopping = false;
        let mut revoked = None;
        let mut credential_revoked = std::pin::pin!(shared.credential_revoked());
        loop {
            nervix_primitives::task::consume_budget().await;
            let item = nervix_primitives::select! {
                biased;
                change = credential_revoked.as_mut() => {
                    revoked = Some(change);
                    break;
                }
                _ = shared.ended() => break,
                _ = self.inner.admission_shutdown.cancelled() => {
                    shared.end(SessionEndReason::ServerShuttingDown);
                    node_stopping = true;
                    break;
                }
                item = inbound.next() => item,
            };
            match item {
                Some(InboundFrame::Frame(frame)) => {
                    // Taking a frame can wait for room to answer it, which a client that reads
                    // nothing never makes. Neither the node stopping nor the session ending waits
                    // on that client.
                    #[cfg(feature = "testing")]
                    let request_id = frame.request_id();
                    let accepting = accept_frame(&shared, &ordered_tx, frame);
                    #[cfg(feature = "testing")]
                    let accepting = async {
                        match &acceptance_observer {
                            Some(observer) => {
                                observer
                                    .observe(
                                        request_id,
                                        || shared.delivery.outbound.control_has_no_room(),
                                        accepting,
                                    )
                                    .await
                            }
                            None => accepting.await,
                        }
                    };
                    let accepted = nervix_primitives::select! {
                        biased;
                        change = credential_revoked.as_mut() => {
                            revoked = Some(change);
                            break;
                        }
                        _ = shared.ended() => break,
                        _ = self.inner.admission_shutdown.cancelled() => {
                            shared.end(SessionEndReason::ServerShuttingDown);
                            node_stopping = true;
                            break;
                        }
                        accepted = accepting => accepted,
                    };
                    if !accepted {
                        break;
                    }
                }
                Some(InboundFrame::Closed) | None => {
                    closed_cleanly = shared.in_flight.lock().entries.is_empty();
                    break;
                }
                Some(InboundFrame::Failed) => break,
            }
        }

        if node_stopping || revoked.is_some() {
            // A stopping node reads nothing more from its clients. Letting go of the client's half
            // now ends the transport's call or connection right after the ending, instead of once
            // the work this session stopped waiting for has finished.
            drop(inbound);
        }
        shared.delivery.outbound.end(None);
        let keep_reply = revoked.as_ref().and_then(|change| change.command.as_ref());
        let awaiting_reply = shared.abandon_in_flight(keep_reply);
        if !awaiting_reply && let Some(reply) = shared.delivery.outbound.take_revocation_reply() {
            reply
                .send(None)
                .discarded("the transport may already have left");
        }
        drop(ordered_tx);
        events.abort();
        progress.abort();
        let finished = lane.await;
        let mut subscriptions = match finished {
            Ok(Some(subscriptions)) => subscriptions,
            // The lane ends without its state only when shutdown cancelled it at the deadline or
            // it panicked; either way the session has nothing left to clean up.
            Ok(None) => return,
            Err(error) => {
                warn!(error = %error, "a session's ordered lane failed");
                return;
            }
        };
        subscriptions.stop_all().await;
        if closed_cleanly {
            self.clean_close_transaction(&mut subscriptions).await;
        } else {
            self.release_session_transaction_binding(&mut subscriptions);
        }
    }
}

/// Takes one frame from the client. `false` ends the session.
async fn accept_frame(
    shared: &Arc<SessionShared>,
    ordered: &mpsc::UnboundedSender<OrderedWork>,
    frame: VerifiedFrame<ClientFrame>,
) -> bool {
    let message = match ClientMessage::decode(&frame) {
        Ok(message) => message,
        Err(error) => {
            let Some(request_id) = frame.request_id() else {
                // Without a request identity there is no request to refuse, so the frame breaks
                // the protocol itself.
                let reason = SessionEndReason::ProtocolViolated {
                    message: format!("a request without a valid identity: {error}"),
                };
                shared.end(reason);
                return false;
            };
            shared.reject(request_id, decode_rejection(&error)).await;
            return true;
        }
    };
    let ClientMessage {
        request_id,
        request,
        progress,
    } = message;
    shared.traffic().request(
        shared.transport,
        nervix_client_wire::ClientRequestKind::from(&request),
    );
    let routed = match request {
        ClientRequest::Cancel(cancel) => {
            shared.cancel(request_id, cancel).await;
            return true;
        }
        ClientRequest::ProducerCredit(credit) => {
            shared
                .request_producer_credit(request_id, credit, progress)
                .await;
            return true;
        }
        ClientRequest::SubmitBatch(submit) => {
            shared.submit_batch(request_id, submit, progress).await;
            return true;
        }
        ClientRequest::CloseIngestor(close) => {
            shared.close_producer(request_id, close).await;
            return true;
        }
        ClientRequest::OpenIngestor(open) => {
            RoutedRequest::Ordered(OrderedRequest::OpenIngestor(open))
        }
        ClientRequest::OpenEmitter(open) => {
            RoutedRequest::Ordered(OrderedRequest::OpenEmitter(open))
        }
        ClientRequest::ReadEmitterBatch(read) => {
            RoutedRequest::Concurrent(ConcurrentRequest::ReadEmitterBatch(read))
        }
        ClientRequest::SettleEmitterBatch(settle) => {
            RoutedRequest::Concurrent(ConcurrentRequest::SettleEmitterBatch(settle))
        }
        ClientRequest::CloseEmitter(close) => {
            RoutedRequest::Concurrent(ConcurrentRequest::CloseEmitter(close))
        }
        ClientRequest::Command(command) => RoutedRequest::for_command(command),
        ClientRequest::AttachTransaction(attach) => {
            RoutedRequest::Ordered(OrderedRequest::Attach(attach))
        }
        ClientRequest::Subscribe(subscribe) => {
            RoutedRequest::Ordered(OrderedRequest::Subscribe(subscribe))
        }
        ClientRequest::Unsubscribe(unsubscribe) => {
            RoutedRequest::Ordered(OrderedRequest::Unsubscribe(unsubscribe))
        }
        ClientRequest::AttachDomainClock(attach) => {
            RoutedRequest::Ordered(OrderedRequest::AttachDomainClock(attach))
        }
        ClientRequest::DetachDomainClock(detach) => {
            RoutedRequest::Ordered(OrderedRequest::DetachDomainClock(detach))
        }
        ClientRequest::Suggest(suggest) => {
            RoutedRequest::Concurrent(ConcurrentRequest::Suggest(suggest))
        }
        ClientRequest::Choice(choice) => {
            RoutedRequest::Concurrent(ConcurrentRequest::Choice(choice))
        }
        ClientRequest::ListDomains => RoutedRequest::Concurrent(ConcurrentRequest::ListDomains),
        ClientRequest::SelectDomain(select) => {
            RoutedRequest::Concurrent(ConcurrentRequest::SelectDomain(select))
        }
        ClientRequest::InspectTransaction(inspect) => {
            RoutedRequest::Concurrent(ConcurrentRequest::Inspect(inspect))
        }
    };
    let command = routed.waiting_command();
    let admission = match shared.register(request_id, InFlightKind::Request, progress, command) {
        Ok(admission) => admission,
        Err(rejection) => {
            shared.reject(request_id, rejection).await;
            return true;
        }
    };
    match routed {
        RoutedRequest::Ordered(request) => {
            let work = OrderedWork {
                request_id,
                admission,
                request,
            };
            if ordered.send(work).is_err() {
                // The lane stops before the session only when shutdown cancelled it at the
                // deadline, which leaves nothing to serve the session's changes.
                debug!("a session's ordered lane stopped before the session");
                return false;
            }
        }
        RoutedRequest::Concurrent(request) => {
            let task = shared.service.inner.service_tasks.spawn(serve_concurrent(
                shared.clone(),
                request_id,
                admission,
                request,
            ));
            shared.attach_task(request_id, task.abort_handle());
        }
    }
    true
}

/// Serves a request that only reads the session, beside the ordered lane.
async fn serve_concurrent(
    shared: Arc<SessionShared>,
    request_id: RequestId,
    admission: Arc<RequestAdmission>,
    request: ConcurrentRequest,
) {
    let service = &shared.service;
    let body = match request {
        ConcurrentRequest::Suggest(suggest) => {
            let view = shared.view.read().clone();
            let outcome = service.process_suggest(suggest, &view).await;
            ReplyBody::Suggest(outcome)
        }
        ConcurrentRequest::Choice(choice) => {
            let view = shared.view.read().clone();
            ReplyBody::Choice(service.process_choice(choice, &view).await)
        }
        ConcurrentRequest::ListDomains => {
            let domains = service.domain_infos().await;
            ReplyBody::DomainList(DomainList { domains })
        }
        ConcurrentRequest::SelectDomain(select) => {
            let selection = select_domain(&shared, select).await;
            ReplyBody::DomainSelection(selection)
        }
        ConcurrentRequest::Inspect(inspect) => {
            let outcome = inspect_transaction(&shared, inspect).await;
            ReplyBody::Inspection(outcome)
        }
        ConcurrentRequest::ReadEmitterBatch(read) => {
            ReplyBody::ReadEmitterBatch(shared.consumers.read(read).await)
        }
        ConcurrentRequest::SettleEmitterBatch(settle) => {
            if admission.admit().is_err() {
                return;
            }
            ReplyBody::SettleEmitterBatch(shared.consumers.settle(settle).await)
        }
        ConcurrentRequest::CloseEmitter(close) => {
            if admission.admit().is_err() {
                return;
            }
            ReplyBody::CloseEmitter(shared.consumers.close(close))
        }
        ConcurrentRequest::ResolveOperation(command) => {
            // The command reads nothing of the session but whose it is, so it runs against
            // subscriptions of its own, which hold no transaction.
            let user = shared.view.read().user.clone();
            let mut subscriptions = SessionSubscriptions::for_user(user);
            serve_command(&shared, request_id, &admission, command, &mut subscriptions).await;
            return;
        }
    };
    shared.finish_with(request_id, body).await;
}

/// Selects the domain whose observations the session receives.
async fn select_domain(shared: &SessionShared, select: SelectDomainRequest) -> DomainSelection {
    let domain = select.domain;
    let existing = shared.service.inner.consensus.current_domain(&domain).await;
    if existing.is_none() {
        return DomainSelection::NotFound(domain);
    }
    shared.selection.send_replace(Some(domain.clone()));
    DomainSelection::Selected(domain)
}

async fn inspect_transaction(
    shared: &SessionShared,
    inspect: InspectTransactionRequest,
) -> InspectionOutcome {
    let view = shared.view.read().clone();
    let request = TransactionInspectionRequest {
        target: inspect.target,
        operation: inspect.operation,
    };
    let outcome = shared
        .service
        .inspect_transaction(&request, view.inspecting())
        .await;
    match outcome {
        TransactionInspectionOutcome::Inspected(inspection) => {
            InspectionOutcome::Inspected(inspection)
        }
        TransactionInspectionOutcome::Rejected { rejection, message } => {
            InspectionOutcome::Rejected { rejection, message }
        }
        TransactionInspectionOutcome::NotLeader { leader } => {
            let redirect = shared.service.redirect_to_leader(leader.into()).await;
            InspectionOutcome::NotLeader(leader_redirect(redirect))
        }
    }
}

/// Serves the session's ordered requests one at a time, in the order they were written, and hands
/// back the session's state once the session stops sending and the last request is served. The
/// domain clocks the session follows belong to the lane, and stop with it.
async fn run_ordered_lane(
    shared: Arc<SessionShared>,
    mut work: mpsc::UnboundedReceiver<OrderedWork>,
    mut subscriptions: SessionSubscriptions,
) -> SessionSubscriptions {
    let mut clock_attachments = ClockAttachments::default();
    while let Some(item) = work.recv().await {
        nervix_primitives::task::consume_budget().await;
        // A request cancelled while it waited was already answered by its cancellation.
        if item.admission.is_cancelled() {
            continue;
        }
        let request_id = item.request_id;
        let request: &'static str = (&item.request).into();
        let execution_reference = if tracing::enabled!(tracing::Level::DEBUG) {
            match &item.request {
                OrderedRequest::Command(command) => Some(command.execution_reference.clone()),
                _ => None,
            }
        } else {
            None
        };
        let mut answered_disposition = None;
        let started = nervix_primitives::time::Instant::now();
        serve_ordered(
            &shared,
            item,
            &mut subscriptions,
            &mut clock_attachments,
            &mut answered_disposition,
        )
        .await;
        debug!(
            %request_id,
            request,
            execution_reference = ?execution_reference,
            disposition = ?answered_disposition,
            elapsed = ?started.elapsed(),
            "served an ordered session request"
        );
        shared.publish_view(&subscriptions);
    }
    clock_attachments.stop_all().await;
    subscriptions
}

async fn serve_ordered(
    shared: &Arc<SessionShared>,
    item: OrderedWork,
    subscriptions: &mut SessionSubscriptions,
    clock_attachments: &mut ClockAttachments,
    answered_disposition: &mut Option<CommandDisposition>,
) {
    let OrderedWork {
        request_id,
        admission,
        request,
    } = item;
    match request {
        OrderedRequest::Command(command) => {
            *answered_disposition =
                serve_command(shared, request_id, &admission, command, subscriptions).await;
        }
        OrderedRequest::Attach(attach) => {
            if admission.admit().is_err() {
                return;
            }
            let attachment = shared
                .service
                .attach_transaction(attach.transaction_id, subscriptions)
                .await;
            let body = ReplyBody::Attach(attach_outcome(attachment));
            shared.finish_with(request_id, body).await;
        }
        OrderedRequest::Subscribe(subscribe) => {
            if admission.admit().is_err() {
                return;
            }
            serve_subscribe(shared, request_id, subscribe, subscriptions).await;
        }
        OrderedRequest::Unsubscribe(unsubscribe) => {
            if admission.admit().is_err() {
                return;
            }
            let deleted = if subscriptions.transaction_active() {
                Err(Box::new(subscription_in_transaction()))
            } else {
                let delete = DeleteSubscription {
                    name: unsubscribe.subscription,
                };
                shared
                    .service
                    .delete_subscription(delete, subscriptions)
                    .await
            };
            let outcome = match deleted {
                Ok(deleted) => UnsubscribeOutcome {
                    disposition: UnsubscribeDisposition::Deleted(deleted.handle),
                    message: deleted.message,
                    diagnostics: Vec::new(),
                },
                Err(result) => UnsubscribeOutcome {
                    disposition: UnsubscribeDisposition::Failed,
                    message: result.message,
                    diagnostics: wire_diagnostics(result.diagnostics),
                },
            };
            shared
                .finish_with(request_id, ReplyBody::Unsubscribe(outcome))
                .await;
        }
        OrderedRequest::AttachDomainClock(attach) => {
            if admission.admit().is_err() {
                return;
            }
            let in_transaction = subscriptions.transaction_active();
            #[cfg(feature = "testing")]
            let in_transaction = shared
                .service
                .inner
                .runtime
                .fault_injection()
                .take_clock_attachment_refusal(shared.service.inner.consensus.local_node_id())
                || in_transaction;
            if in_transaction {
                let outcome = DomainClockAttachOutcome {
                    disposition: DomainClockAttachDisposition::Refused(
                        DomainClockAttachRefusal::InTransaction,
                    ),
                    message: SESSION_LOCAL_IN_TRANSACTION.to_string(),
                };
                shared
                    .finish_with(request_id, ReplyBody::DomainClockAttach(outcome))
                    .await;
                return;
            }
            clock_attachments
                .attach(shared, request_id, attach.domain)
                .await;
        }
        OrderedRequest::OpenIngestor(open) => {
            if admission.admit().is_err() {
                return;
            }
            let in_transaction = subscriptions.transaction_active();
            shared
                .producers
                .open(
                    shared,
                    request_id,
                    open,
                    subscriptions.user.clone(),
                    in_transaction,
                )
                .await;
        }
        OrderedRequest::OpenEmitter(open) => {
            if admission.admit().is_err() {
                return;
            }
            shared
                .consumers
                .open(shared, request_id, open, subscriptions.transaction_active())
                .await;
        }
        OrderedRequest::DetachDomainClock(detach) => {
            if admission.admit().is_err() {
                return;
            }
            if subscriptions.transaction_active() {
                let outcome = DomainClockDetachOutcome {
                    disposition: DomainClockDetachDisposition::Failed,
                    message: SESSION_LOCAL_IN_TRANSACTION.to_string(),
                };
                shared
                    .finish_with(request_id, ReplyBody::DomainClockDetach(outcome))
                    .await;
                return;
            }
            clock_attachments
                .detach(shared, request_id, detach.domain)
                .await;
        }
    }
}

/// Serves one command. A cancellation that wins before the command's admission stops the wait
/// for it at once, and the command never begins an effect.
async fn serve_command(
    shared: &SessionShared,
    request_id: RequestId,
    admission: &RequestAdmission,
    command: CommandRequest,
    subscriptions: &mut SessionSubscriptions,
) -> Option<CommandDisposition> {
    let execution_reference = command.execution_reference.clone();
    #[cfg(feature = "testing")]
    let reply_script_request = command.clone();
    let mut output = |record, deadline| -> futures_util::future::BoxFuture<'_, _> {
        Box::pin(shared.send_command_record(request_id, record, deadline))
    };
    let authentication = shared.delivery.outbound.authentication();
    let authenticated_at = authentication.map(nervix_consensus::UserAuthentication::revision);
    let processing = shared.service.process_command(
        command,
        subscriptions,
        admission,
        authenticated_at,
        &mut output,
    );
    let processed = nervix_primitives::select! {
        biased;
        processed = processing => processed,
        _ = admission.cancelled_before_admission() => Err(CancelledBeforeAdmission),
    };
    let Ok(response) = processed else {
        return None;
    };
    let revocation_reply = if admission.admitted()
        && let Some(revocation) =
            authentication.and_then(nervix_consensus::UserAuthentication::revocation)
        && revocation.command.as_ref() == Some(&execution_reference)
    {
        shared.delivery.outbound.take_revocation_reply()
    } else {
        None
    };
    let state_format = match (
        response.result.state.as_ref(),
        response.result.user_inspection.as_ref(),
    ) {
        (Some(state), _) => Some(state.format),
        (None, Some(inspection)) => Some(inspection.format),
        (None, None) => None,
    };
    let outcome = command_outcome(execution_reference, response);
    #[cfg(not(feature = "testing"))]
    let body = ReplyBody::Command(Box::new(outcome));
    #[cfg(feature = "testing")]
    let body = shared
        .service
        .inner
        .runtime
        .fault_injection()
        .script_command_reply(&reply_script_request, outcome);
    // Only a testing script answers a command with a reply of another kind, which has no
    // command disposition.
    let disposition = if tracing::enabled!(tracing::Level::DEBUG)
        && let ReplyBody::Command(outcome) = &body
    {
        Some(outcome.disposition.clone())
    } else {
        None
    };
    if let Some(terminal) = revocation_reply {
        let mut frame = None;
        if shared.finish(request_id) {
            let reply = Reply { request_id, body };
            if let Ok(ReplyDelivery::Frame(encoded)) =
                shared.encode_reply(reply, state_format).await
            {
                frame = Some(encoded);
            }
        }
        terminal
            .send(frame)
            .discarded("the revoked session's transport may already have left");
        return disposition;
    }
    let queued = if shared.finish(request_id) {
        shared.reply_presented(request_id, body, state_format).await
    } else {
        QueuedReply::Nothing
    };
    if queued == QueuedReply::Reply {
        disposition
    } else {
        None
    }
}

async fn serve_subscribe(
    shared: &Arc<SessionShared>,
    request_id: RequestId,
    subscribe: SubscribeRequest,
    subscriptions: &mut SessionSubscriptions,
) {
    // Waits for a change since this attempt subscribe before the open is judged. The revision
    // barrier reads the current progress records afresh when an availability wait starts.
    let inputs = shared.subscription_refusal_inputs();
    #[cfg(feature = "testing")]
    if shared
        .service
        .inner
        .runtime
        .fault_injection()
        .take_subscription_opening_refusal(shared.service.inner.consensus.local_node_id())
    {
        let refused = RefusedSubscription::new(
            SubscriptionRefusal::Unavailable,
            "the serving node could not open the subscription now".to_string(),
        );
        shared
            .finish_with(
                request_id,
                ReplyBody::Subscribe(refused_outcome(*refused, RefusalRecovery::Retry)),
            )
            .await;
        return;
    }
    let opened = open_subscription(shared, subscribe, subscriptions).await;
    let OpenedSubscription {
        opened,
        message,
        pending,
    } = match opened {
        Ok(opened) => opened,
        Err(mut refused) => {
            let watch = match refused.passing.take() {
                Some(SubscriptionRefusalPassing { name, cause }) => {
                    let passed = Box::pin(inputs.passed(cause, shared.service.clone()));
                    let available = RefusedOpenAvailable {
                        kind: RefusedOpenKind::Subscription,
                        request_id,
                    };
                    shared.refused_opens.register(
                        RegisteredOpen::Subscription(name),
                        available,
                        passed,
                    )
                }
                None => None,
            };
            let recovery = RefusalWatch::recovery(watch.as_ref());
            SessionShared::finish_refused(
                shared,
                request_id,
                ReplyBody::Subscribe(refused_outcome(*refused, recovery)),
                watch,
            )
            .await;
            return;
        }
    };
    // An opened subscription ends the registration a refused open of its name holds.
    shared
        .refused_opens
        .end_subscription(&opened.subscription.name);
    let outcome = SubscribeOutcome {
        disposition: SubscribeDisposition::Opened(Box::new(opened)),
        message,
        diagnostics: Vec::new(),
    };
    #[cfg(feature = "testing")]
    shared
        .service
        .inner
        .runtime
        .fault_injection()
        .pause_subscription_response_delivery_if_armed(
            shared.service.inner.consensus.local_node_id(),
        )
        .await;
    // The rows follow the reply that announces their schema. A subscription whose reply was not
    // queued, because the request was cancelled, the session ended or the reply could not be
    // encoded, was never announced, so it is abandoned before it delivers anything.
    let queued = shared
        .finish_with(request_id, ReplyBody::Subscribe(outcome))
        .await;
    match queued {
        QueuedReply::Reply => subscriptions.activate(pending).await,
        QueuedReply::Rejection | QueuedReply::Nothing => pending.abandon().await,
    }
}

/// The reply to a subscribe request the session refused, telling the client what it waits for
/// before it opens it again.
fn refused_outcome(refused: RefusedSubscription, recovery: RefusalRecovery) -> SubscribeOutcome {
    SubscribeOutcome {
        disposition: SubscribeDisposition::Refused {
            refusal: refused.refusal,
            recovery,
        },
        message: refused.message,
        diagnostics: wire_diagnostics(refused.diagnostics),
    }
}

/// Opens the subscription a subscribe request describes: exactly one `CREATE SUBSCRIPTION`
/// statement in an existing domain, delivering typed rows.
async fn open_subscription(
    shared: &SessionShared,
    subscribe: SubscribeRequest,
    subscriptions: &mut SessionSubscriptions,
) -> Result<OpenedSubscription, Box<RefusedSubscription>> {
    let SubscribeRequest {
        domain,
        statement,
        subscription_type,
        expected_schema,
    } = subscribe;
    // Rows are the only subscription type a session delivers.
    let SubscriptionType::Row = subscription_type;
    if subscriptions.transaction_active() {
        return Err(RefusedSubscription::from_result(
            SubscriptionRefusal::InTransaction,
            subscription_in_transaction(),
        ));
    }
    let parsed = with_statement_grammar(|grammar| grammar.parse_sources(&statement));
    let statements = match parsed {
        Ok(statements) => statements,
        Err(report) => {
            return Err(RefusedSubscription::from_result(
                SubscriptionRefusal::InvalidStatement,
                rejected_source_response(report.current_context()),
            ));
        }
    };
    let Some(subscription) = single_create_subscription(statements) else {
        return Err(RefusedSubscription::new(
            SubscriptionRefusal::InvalidStatement,
            "a subscribe request carries exactly one CREATE SUBSCRIPTION statement".to_string(),
        ));
    };
    if let Err(error) = shared.service.available_cluster_parameters() {
        return Err(RefusedSubscription::passing(
            SubscriptionRefusal::Unavailable,
            format!("{error:#}"),
            &subscription.name,
            SubscriptionRefusalCause::NodeNotReady,
        ));
    }
    let existing = shared.service.inner.consensus.current_domain(&domain).await;
    if existing.is_none() {
        return Err(shared.service.committed_state_refusal(
            &subscription.name,
            SubscriptionRefusal::DomainNotFound,
            format!("domain '{}' does not exist", domain.as_str()),
        ));
    }
    shared
        .service
        .create_subscription(
            &domain,
            subscription,
            expected_schema.as_ref(),
            &shared.delivery,
            subscriptions,
        )
        .await
}

/// The refusal of a subscription change while the session holds an active transaction. A
/// subscription belongs to the session, not to the transaction, so it is sent separately.
fn subscription_in_transaction() -> CommandResult {
    command_error(SESSION_LOCAL_IN_TRANSACTION.to_string())
}

/// The subscription of a statement list that holds exactly one `CREATE SUBSCRIPTION`.
fn single_create_subscription(
    statements: Vec<ParsedClientStatement>,
) -> Option<CreateSubscription> {
    let mut statements = statements.into_iter();
    let first = statements.next()?;
    if statements.next().is_some() {
        return None;
    }
    match first.statement {
        ClientStatement::CreateSubscription(subscription) => Some(subscription),
        _ => None,
    }
}

/// Build the complete reply under the actual session limits, replacing only an oversized state
/// page with its typed refusal before a byte is queued. Other outcomes keep their existing path.
fn encode_presented_state_reply(
    mut reply: Reply,
    limits: &SessionLimits,
    format: Option<nervix_models::InspectionFormat>,
) -> Result<ReplyDelivery, Report<WireEncodeError>> {
    match reply.encode(limits) {
        Ok(encoded) => return Ok(encoded),
        Err(error) => {
            let bounded = matches!(
                error.current_context(),
                WireEncodeError::FrameTooLarge { .. }
                    | WireEncodeError::StringTooLong { .. }
                    | WireEncodeError::TooManyEntries { .. }
                    | WireEncodeError::NestingTooDeep { .. }
            );
            if format.is_none() || !bounded {
                return Err(error);
            }
        }
    }
    let ReplyBody::Command(outcome) = &mut reply.body else {
        return reply.encode(limits);
    };
    if let Some(state) = &mut outcome.state {
        state.result = nervix_client_wire::StateInspectionResult::Rejected(
            nervix_models::StateInspectionRejection::ReplyTooLarge.into(),
        );
        outcome.message = match format {
            Some(nervix_models::InspectionFormat::Json) => state.to_json(),
            _ => state
                .display_text()
                .assured("a refusal contains no Row frames and only infallible String writes"),
        };
        outcome.disposition = nervix_client_wire::CommandDisposition::Failed;
        return reply.encode(limits);
    }
    if let Some(user_inspection) = &mut outcome.user_inspection {
        let refused =
            nervix_models::UserInspection::Refused(nervix_models::UserInspectionRefused {
                reason: nervix_models::UserInspectionRefusal::ReplyTooLarge,
                detail: Some("user inspection reply exceeds the session limit".to_string()),
            });
        let format = format.unwrap_or(nervix_models::InspectionFormat::Text);
        outcome.message = refused.render(format);
        **user_inspection = refused;
        outcome.disposition = nervix_client_wire::CommandDisposition::Failed;
        return reply.encode(limits);
    }
    reply.encode(limits)
}
