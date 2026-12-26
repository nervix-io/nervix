//! Reliable relay admission and transfer over authenticated peer connections.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Relay grants, body transfer, runtime-admission progress, cancellation fences,
//!   process-epoch reconciliation, channel sequence watermarks, and terminal outcome retirement.
//! - **Depends on.** The parent interconnect connection state, execution admission, and relay wire
//!   models.
//! - **Must not know.** Runtime graphs, schedules, branch processing state, or external connectors.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "relay grants, reconciliation, watermarks and payload attempts recur on \
                  data-plane frames"
    )
)]

use error_stack::ResultExt as _;
use futures_util::StreamExt as _;
use nervix_execution::{AdmissionError, ChargeReturn, CpuForm, CpuSemaphore, INLINE_JOB_BYTES};
use nervix_primitives::time::timeout_at;

use super::{
    relay_delivery_charge::{RelayDeliveryCharge, RelayDeliveryReservations},
    *,
};

/// Whether the sends of one relay delivery started an exchange with its receiver, with which run of
/// it, and whether a run may have taken the delivery's body without its sender learning what became
/// of it.
///
/// A send records the start after it registers the delivery's outbound attempt and immediately
/// before it asks the receiver for a grant, the first step a receiver can act on. The sender reads
/// it once a send has ended or been abandoned. A delivery whose sends never
/// started an exchange left no attempt on its receiver, so the receiver cannot have admitted it
/// and the sender may hand the delivery to another receiver.
///
/// A send records the run it hands the body to immediately before the body leaves, and that run's
/// answer that it refused the batch takes the record back. A delivery that no run holds undecided
/// was therefore admitted by none: no send of it handed the body over, or the run that took the body
/// refused it. A run that holds it undecided is the only one that can decide it.
#[derive(Debug, Default)]
pub struct RelaySendProgress {
    /// The receiver run the delivery's latest exchange addressed.
    addressed: RecordedRun,
    /// The receiver run the delivery's body was handed to, until that run's refusal decides it.
    undecided: RecordedRun,
}

impl RelaySendProgress {
    /// The process epoch of the receiver run the delivery's latest exchange addressed, or `None`
    /// when no send of the delivery started an exchange, so that its receiver holds no attempt of
    /// it. The addressed run holds the delivery's attempt and admits it if anything does: a grant
    /// or status that another run answers is indeterminate, so an admitted delivery was always
    /// admitted by this run.
    pub fn receiver_run(&self) -> Option<u64> {
        self.addressed.get()
    }

    /// The process epoch of the receiver run that may have admitted the delivery without its sender
    /// knowing it, or `None` when no run can have admitted it.
    pub fn undecided_run(&self) -> Option<u64> {
        self.undecided.get()
    }

    /// Which run may have admitted the delivery without its sender knowing it, against the run its
    /// latest exchange addressed.
    pub fn undecided(&self) -> RelayUndecidedRun {
        let Some(undecided) = self.undecided_run() else {
            return RelayUndecidedRun::NoRun;
        };
        if self.receiver_run() == Some(undecided) {
            RelayUndecidedRun::Addressed
        } else {
            RelayUndecidedRun::Earlier
        }
    }

    fn record_exchange_start(&self, receiver_epoch: u64) {
        self.addressed.set(receiver_epoch);
    }

    /// Record that the delivery's body is about to leave for the run with process epoch
    /// `receiver_epoch`. A run that already holds the delivery undecided stays the one to decide it.
    fn record_body_start(&self, receiver_epoch: u64) {
        if self.undecided.get().is_none() {
            self.undecided.set(receiver_epoch);
        }
    }

    /// Record that the run with process epoch `receiver_epoch` answered that it refused the batch,
    /// which decides the delivery when that run is the one that holds it undecided.
    fn record_refusal(&self, receiver_epoch: u64) {
        if self.undecided.get() == Some(receiver_epoch) {
            self.undecided.clear();
        }
    }
}

/// Which run of its receiver may have admitted a delivery without its sender knowing it, against
/// the run the delivery's latest exchange addressed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelayUndecidedRun {
    /// None can have. No run was handed the body, or the run that was refused the batch. The
    /// sender may send the batch again, or to another receiver, whatever its receiver still knows
    /// of the delivery.
    NoRun,
    /// The run the latest exchange addressed. Its answer decides the delivery.
    Addressed,
    /// An earlier run than the latest exchange addressed. The later run's refusal must not cause a
    /// replay, because only the earlier one can tell what became of the body it took.
    Earlier,
}

/// The process epoch of one receiver run, or none, as the sends of one delivery record it.
///
/// Only the sender's task touches the record: a send borrows it, so no other task can hold it, and
/// the sender reads it after awaiting or dropping the send. Program order on that one task orders
/// every store before every later load, so two relaxed atomics hold it without a lock. Together
/// they describe one optional process epoch: `epoch` means something only while `recorded` is set,
/// and [`Self::get`] is the only reader.
#[derive(Debug, Default)]
struct RecordedRun {
    recorded: AtomicBool,
    epoch: AtomicU64,
}

impl RecordedRun {
    fn get(&self) -> Option<u64> {
        // Relaxed: the sends that record a run are on the sender's task, which awaits them or drops
        // them before reading, and that orders their stores before these loads.
        if !self.recorded.load(Ordering::Relaxed) {
            return None;
        }
        Some(self.epoch.load(Ordering::Relaxed))
    }

    fn set(&self, epoch: u64) {
        self.epoch.store(epoch, Ordering::Relaxed);
        self.recorded.store(true, Ordering::Relaxed);
    }

    fn clear(&self) {
        self.recorded.store(false, Ordering::Relaxed);
    }
}

/// The question one relay delivery asks its receiver before it sends its body: the grant request
/// that names the delivery's position, its admission, its body's length and its rows.
///
/// The delivery writes it once, into relay memory it took together with its body and its records,
/// and asks every time with these same bytes. A delivery its receiver held back therefore asks again
/// without waiting for memory. A delivery that moves to another position or admission writes its
/// next question into the room this one holds, [`Self::into_room`]: positions and registrations are
/// integers of a fixed width, so a delivery's questions about the same rows all take as many bytes,
/// and a question about some of them no more.
#[derive(Debug)]
pub struct RelayQuestion {
    bytes: ChargedBytes,
    /// The question's room, which comes back to the delivery once no send holds the question.
    room: ChargeReturn,
    delivery: RelayDelivery,
    admission: Option<RemoteAckRegistration>,
}

impl RelayQuestion {
    /// Whether this is the question `payload` asks: the same position and the same admission.
    pub fn asks_for(&self, payload: &RelayPayload) -> bool {
        self.delivery == payload.delivery && self.admission == payload.admission
    }

    /// The bytes the question takes.
    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    /// Whether the question takes no bytes, which no encoded grant request does.
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// The relay memory the question holds, for the delivery's next question, once no send holds
    /// the question any more: at once, unless the transport still holds bytes of it that it sent,
    /// which it lets go of as it finishes writing them out or as their exchange or connection ends.
    /// No other work takes the room meanwhile.
    pub async fn into_room(self) -> Reservation {
        let Self { bytes, room, .. } = self;
        drop(bytes);
        room.returned().await
    }
}

/// What writing the question a delivery asks into the room its charge took for it gave.
#[derive(Debug)]
pub enum RelayQuestionWrite {
    /// The question, which holds the room until the delivery writes its next one.
    Asked(RelayQuestion),
    /// The question describes more of the batch's rows than this node writes in one message,
    /// `limit` bytes. Nothing of it was kept, and the room comes back as it was, for the question
    /// of a smaller part.
    TooLong { room: Reservation, limit: u64 },
    /// The question needed `needed` bytes, more than the room and what the relay class could add
    /// at once. Nothing of it was kept, and the room comes back.
    Short { room: Reservation, needed: u64 },
}

/// Whether a relay exchange's answer left this node.
enum RelayAnswer {
    /// The answer was handed to the sender's stream.
    Sent,
    /// The sender reset the exchange while the answer waited for a place, so it never left.
    Ended,
}

impl TransportState {
    pub(crate) async fn cancel_relay(
        &self,
        node_id: &ClusterNodeName,
        delivery: RelayDelivery,
        timing: nervix_models::RemoteAckTiming,
    ) -> Result<RelayAdmissionStatus, Report<TransportError>> {
        self.relay_admission_operation(node_id, delivery, timing, RELAY_CANCEL_PATH)
            .await
    }

    pub(crate) async fn relay_admission_status(
        &self,
        node_id: &ClusterNodeName,
        delivery: RelayDelivery,
        timing: nervix_models::RemoteAckTiming,
    ) -> Result<RelayAdmissionStatus, Report<TransportError>> {
        self.relay_admission_operation(node_id, delivery, timing, RELAY_STATUS_PATH)
            .await
    }

    /// Ask `node_id` to cancel `delivery`, whose sender captured `timing`, until it answers a
    /// terminal status, the transport stops admitting, or the delivery's retention passes: its
    /// receiver keeps nothing of the delivery to cancel after that.
    pub(super) async fn cancel_relay_until_resolved(
        &self,
        node_id: ClusterNodeName,
        delivery: RelayDelivery,
        timing: nervix_models::RemoteAckTiming,
    ) {
        let deadline = Instant::now()
            .checked_add(RelayChannelRetention::captured_by(timing).duration())
            .assured("a delivery's relay channel retention fits the monotonic clock");
        let mut backoff = crate::retry::RetryBackoff::new(&self.options);
        loop {
            nervix_primitives::task::consume_budget().await;
            match self.cancel_relay(&node_id, delivery, timing).await {
                Ok(
                    RelayAdmissionStatus::Admitted
                    | RelayAdmissionStatus::Rejected(_)
                    | RelayAdmissionStatus::BodyInterrupted
                    | RelayAdmissionStatus::Cancelled
                    | RelayAdmissionStatus::Retired
                    | RelayAdmissionStatus::Indeterminate,
                ) => return,
                Ok(
                    RelayAdmissionStatus::Reserved
                    | RelayAdmissionStatus::BodyReceived
                    | RelayAdmissionStatus::Unknown,
                ) => {}
                Err(error) => {
                    debug!(
                        target_node = %node_id,
                        ?error,
                        "relay cancellation remains unresolved"
                    );
                }
            }
            let now = Instant::now();
            if now >= deadline {
                debug!(
                    target_node = %node_id,
                    ?delivery,
                    "relay cancellation retry window expired"
                );
                return;
            }
            let retry_at = now
                .checked_add(backoff.next_pause(&self.options))
                .assured("a configured relay retry delay fits the monotonic clock")
                .min(deadline);
            nervix_primitives::select! {
                _ = self.admission_closed.cancelled() => return,
                _ = nervix_primitives::expect_lint!(nervix::undeclared_timer, "A dropped delivery asks its receiver to cancel until the answer is terminal. https://app.clickup.com/t/86bd8220c", sleep_until(retry_at)) => {}
            }
        }
    }

    async fn relay_admission_operation(
        &self,
        node_id: &ClusterNodeName,
        delivery: RelayDelivery,
        timing: nervix_models::RemoteAckTiming,
        path: &str,
    ) -> Result<RelayAdmissionStatus, Report<TransportError>> {
        // The query waits for its stream and its answer for as long as the receiver and its
        // connection live: a receiver that is slow to answer costs the query latency.
        let lease = self
            .lease(
                node_id,
                PoolClass::Management,
                if path == RELAY_CANCEL_PATH {
                    RequestSubquota::Cancellation
                } else {
                    RequestSubquota::Liveness
                },
                None,
            )
            .await?;
        let outbound_key = OutboundRelayKey {
            peer_node_id: node_id.clone(),
            delivery,
        };
        let relay_owner = lease
            .connection
            .relay_owner
            .as_ref()
            .assured("a leased connection completed its authenticated binding");
        let receiver_epoch = relay_owner
            .outbound_epoch(&outbound_key)
            .unwrap_or(lease.connection.peer_epoch);
        if receiver_epoch != lease.connection.peer_epoch {
            relay_owner.retire_outbound(&outbound_key);
            return Ok(RelayAdmissionStatus::Indeterminate);
        }
        let request = wire::encode_rkyv(
            &self.executor,
            MemoryClass::Management,
            self.executor.limits().management_event_bytes.as_u64(),
            RelayAdmissionRequest {
                sender_epoch: self.process_epoch,
                receiver_epoch,
                delivery,
                ack_timing: timing,
            },
        )
        .await?;
        let response = lease
            .request_raw(
                self,
                RawRequest {
                    path,
                    body: Some(request),
                    response_class: PoolClass::Management,
                    response_limit: self.executor.limits().management_event_bytes.as_u64(),
                    deadline: None,
                    headers: &[],
                },
            )
            .await?;
        // The status is the receiver's verdict on the attempt, and a cancellation it answers is
        // already applied, so a full class holds the answer back rather than losing it. It was
        // read with the room its decoding takes.
        let response = wire::decode_rkyv_within::<RelayAdmissionResponse>(
            &self.executor,
            response.bytes,
            response.decoding,
        )
        .await?
        .into_value();
        if response.receiver_epoch != receiver_epoch {
            relay_owner.retire_outbound(&outbound_key);
            return Ok(RelayAdmissionStatus::Indeterminate);
        }
        if response.status.is_terminal()
            || matches!(
                &response.status,
                RelayAdmissionStatus::Unknown | RelayAdmissionStatus::Indeterminate
            )
        {
            relay_owner.retire_outbound(&outbound_key);
        }
        Ok(response.status)
    }

    /// The grant request `payload` makes of its receiver.
    fn relay_grant_request(&self, payload: &RelayPayload) -> RelayGrantRequest {
        RelayGrantRequest {
            sender_epoch: self.process_epoch,
            delivery: payload.delivery,
            body_bytes: payload
                .batch_ipc
                .len()
                .try_into()
                .assured("an in-memory allocation length fits in u64"),
            metadata: wire::RelayMetadata::from_payload(payload),
        }
    }

    /// The question `payload` asks its receiver, written into `room`: relay memory its delivery
    /// holds for it, taken together with its body and its records while it held none of the class.
    /// The writing grows past `room` only while the class can back the growth at once. Otherwise
    /// it fails, with the class's [`AdmissionError::BudgetExhausted`] beneath, rather than waiting
    /// for room while the delivery holds memory, and the delivery gives back what it holds first.
    pub(crate) async fn relay_question(
        &self,
        payload: &RelayPayload,
        room: Reservation,
    ) -> Result<RelayQuestionWrite, Report<TransportError>> {
        // The question keeps all of its room: a delivery asked for in parts writes each part's
        // question into the room of the whole one, and a part's question can be longer than the
        // one before it.
        //
        // It describes every row of the batch: when it was ingested, and where its acknowledgement
        // goes. A batch of very many small rows therefore outgrows what this node encodes for one
        // relay operation long before its body does. Such a batch is refused here, before anything
        // of it is sent, and its sender delivers it in parts.
        let limit = self.executor.limits().relay_encoded_bytes.as_u64();
        let written = wire::encode_rkyv_returning(
            &self.executor,
            CpuSemaphore::DataPath,
            limit,
            self.relay_grant_request(payload),
            room,
        )
        .await?;
        Ok(match written {
            wire::RoomWrite::Written { bytes, room } => RelayQuestionWrite::Asked(RelayQuestion {
                bytes,
                room,
                delivery: payload.delivery,
                admission: payload.admission.clone(),
            }),
            wire::RoomWrite::OverLimit { room, limit } => {
                RelayQuestionWrite::TooLong { room, limit }
            }
            wire::RoomWrite::Short { room, needed } => RelayQuestionWrite::Short { room, needed },
        })
    }

    /// The bytes the question `payload` asks takes, counted without keeping them, so that its
    /// delivery takes room for it before it writes it. The length depends only on the payload's
    /// shape (its rows, which of them have acknowledgements to report, its key and its names): its
    /// position, its registrations and its body's length are integers of a fixed width.
    pub(crate) async fn relay_question_len(
        &self,
        payload: &RelayPayload,
    ) -> Result<u64, Report<TransportError>> {
        let grant = self.relay_grant_request(payload);
        // Counting a question takes about as long as writing it, so a question whose rows take more
        // than an inline job is counted behind the data-path semaphore, as it is written.
        let rows = std::mem::size_of_val(payload.metadata.as_slice())
            .checked_add(std::mem::size_of_val(payload.acks.as_slice()))
            .assured("a payload's row metadata fits in memory together");
        let form = if u64::try_from(rows).assured("a memory size fits u64") > INLINE_JOB_BYTES {
            CpuForm::Behind(CpuSemaphore::DataPath)
        } else {
            CpuForm::Inline
        };
        // Counting writes into nothing, so it holds no charge of its own.
        let nothing = self.executor.charge_nothing(MemoryClass::Relay);
        self.executor
            .run(form, nothing, move |_, _| wire::encoded_len(&grant))
            .await
            .map_err(|error| TransportError::with_cause(error, TransportError::Encode))?
    }

    /// The question `payload` asks its receiver, written into relay memory of its own, which the
    /// writing waits for as every message does. Only a sender that holds no delivery's charge may
    /// wait so, as one that sends a relay payload as an envelope; the node's deliveries ask with a
    /// question [`Self::relay_question`] wrote into the room their one charge took for it.
    pub(crate) async fn relay_question_charged(
        &self,
        payload: &RelayPayload,
    ) -> Result<RelayQuestion, Report<TransportError>> {
        let limit = self.executor.limits().relay_encoded_bytes.as_u64();
        let len = self.relay_question_len(payload).await?;
        if len > limit {
            return Err(Report::new(TransportError::RelayRowDescriptions { limit }));
        }
        let room = self
            .executor
            .reserve(MemoryClass::Relay, len)
            .await
            .map_err(|error| TransportError::with_cause(error, TransportError::Encode))?;
        match self.relay_question(payload, room).await? {
            RelayQuestionWrite::Asked(question) => Ok(question),
            RelayQuestionWrite::TooLong { limit, .. } => {
                Err(Report::new(TransportError::RelayRowDescriptions { limit }))
            }
            RelayQuestionWrite::Short { needed, .. } => {
                let exhausted = AdmissionError::BudgetExhausted {
                    class: MemoryClass::Relay.as_str(),
                    requested: needed,
                };
                Err(TransportError::with_cause(
                    Report::new(exhausted),
                    TransportError::Encode,
                ))
            }
        }
    }

    #[tracing::instrument(
        name = "relay_sender",
        target = "nervix_relay_admission",
        level = "debug",
        skip_all,
        fields(
            source_node = %self.node_id(),
            target_node = %node_id,
            domain = %payload.domain,
            relay = %payload.relay,
            delivery = ?payload.delivery,
        )
    )]
    /// Asks `node_id` for a grant with `question`, the question `payload` asks, and sends the body
    /// once it is granted. The question's bytes go as they are, so a delivery its receiver held back
    /// asks again without writing anything.
    pub(crate) async fn send_relay(
        &self,
        node_id: &ClusterNodeName,
        payload: RelayPayload,
        question: &RelayQuestion,
        progress: &RelaySendProgress,
    ) -> Result<(), Report<TransportError>> {
        // A delivery waits for its streams, its grant and its body for as long as its receiver and
        // the connections to it live: a receiver that is slow or applying backpressure costs the
        // delivery latency. The delivery's owner bounds the whole of it by its operation ceiling.
        // The relay connection and local stream slot are leased before receiver memory is asked
        // for, so a saturated pool never holds a remote application grant.
        debug!(target: "nervix_relay_admission", "relay send attempt started");
        let relay = self
            .lease(node_id, PoolClass::Relay, RequestSubquota::Shared, None)
            .await?;
        if let Some(bounds) = relay.released.pool.capabilities.receive_bounds()
            && (u64::try_from(payload.batch_ipc.len()).assured("body length fits u64")
                > bounds.relay_batch_bytes.get()
                || payload.decoded_bytes > bounds.relay_decoded_bytes.get())
        {
            return Err(Report::new(TransportError::RelayBoundsRefused(bounds)));
        }
        let grant = question.bytes.clone();
        let management = self
            .lease(
                node_id,
                PoolClass::Management,
                RequestSubquota::Admission,
                None,
            )
            .await?;
        // The attempt is registered under the position and admission the question names, since
        // the question is what the receiver reads.
        let outbound_key = OutboundRelayKey {
            peer_node_id: node_id.clone(),
            delivery: question.delivery,
        };
        let admission = question.admission.as_ref().ok_or_else(|| {
            TransportError::RelayGrant(
                "relay payload is missing its admission registration".to_string(),
            )
        })?;
        let admission_key = RelayAdmissionKey {
            peer_node_id: node_id.clone(),
            registration: admission.clone(),
        };
        let relay_owner = management
            .connection
            .relay_owner
            .as_ref()
            .assured("a leased connection completed its authenticated binding");
        let shortens_sweep = relay_owner
            .register_outbound(
                &outbound_key,
                management.connection.peer_epoch,
                &admission_key,
                payload.ack_timing,
            )
            .inspect_err(|error| {
                debug!(
                    target: "nervix_relay_admission",
                    error = %error.current_context(),
                    "relay attempt registration failed"
                );
            })?;
        if shortens_sweep {
            self.relay_retention_changed.notify_one();
        }
        // The receiver may hold the grant back for its own room for as long as the delivery waits
        // between asks at most, its retry ceiling. It then answers the capacity refusal the delivery
        // is held back on and asks again with, so a grant never waits on the receiver longer than
        // the delivery would have waited on this node.
        let grant_wait = payload.ack_timing.retry_ceiling();
        let grant_wait = u64::try_from(grant_wait.as_nanos())
            .assured("the retry ceiling is twenty-five alive intervals, far below u64 nanoseconds");
        let grant_wait = grant_wait.to_string();
        // The local registration succeeded. From here the grant request may reach the receiver.
        progress.record_exchange_start(management.connection.peer_epoch);
        debug!(target: "nervix_relay_admission", "relay grant request started");
        let grant_response = management
            .request_raw(
                self,
                RawRequest {
                    path: RELAY_GRANT_PATH,
                    body: Some(grant),
                    response_class: PoolClass::Management,
                    response_limit: self.executor.limits().management_event_bytes.as_u64(),
                    deadline: None,
                    headers: &[(GRANT_WAIT_HEADER, grant_wait.as_str())],
                },
            )
            .await;
        debug!(
            target: "nervix_relay_admission",
            succeeded = grant_response.is_ok(),
            "relay grant request finished"
        );
        let grant_response = match grant_response {
            Ok(response) => response,
            Err(error) => {
                // An explicit HTTP refusal created no grant. An interrupted exchange remains
                // correlated until status/cancellation determines whether it reached the peer.
                if matches!(
                    error.current_context(),
                    TransportError::RemoteRejected { .. }
                ) {
                    relay_owner.retire_outbound(&outbound_key);
                }
                return Err(error);
            }
        };
        // The receiver has already decided the grant, and a grant it issued holds its relay memory
        // until this delivery uses or cancels it, so a full class holds the answer back rather than
        // leaving the grant to be reconciled. It was read with the room its decoding takes.
        let grant = wire::decode_rkyv_within::<RelayGrantResponse>(
            &self.executor,
            grant_response.bytes,
            grant_response.decoding,
        )
        .await?
        .into_value();
        if grant.receiver_epoch != management.connection.peer_epoch {
            relay_owner.retire_outbound(&outbound_key);
            return Err(Report::new(TransportError::RelayIndeterminate));
        }
        let grant_id = match grant.disposition {
            RelayGrantDisposition::Resize(bounds) => {
                relay_owner.retire_outbound(&outbound_key);
                self.observations.relay_grant_refused(
                    ConnectionDirection::Outbound,
                    RelayGrantRefusal::ReceiveBounds,
                );
                return Err(Report::new(TransportError::RelayBoundsRefused(bounds)));
            }
            RelayGrantDisposition::SendBody { grant_id } => grant_id,
            RelayGrantDisposition::BodyReceived => return Ok(()),
            RelayGrantDisposition::Admitted => {
                self.deliver_incoming(
                    management.connection.peer_addr,
                    node_id.clone(),
                    Envelope::Ack(admission.resolution(RemoteAckOutcome::Ack)),
                    None,
                )
                .await?;
                relay_owner.retire_outbound(&outbound_key);
                return Ok(());
            }
            RelayGrantDisposition::Rejected(reason) => {
                relay_owner.retire_outbound(&outbound_key);
                progress.record_refusal(grant.receiver_epoch);
                return Err(Report::new(TransportError::RelayRejected(reason)));
            }
            RelayGrantDisposition::BodyInterrupted => {
                relay_owner.retire_outbound(&outbound_key);
                progress.record_refusal(grant.receiver_epoch);
                return Err(Report::new(TransportError::RelayBodyInterrupted));
            }
            RelayGrantDisposition::Cancelled => {
                relay_owner.retire_outbound(&outbound_key);
                progress.record_refusal(grant.receiver_epoch);
                return Err(Report::new(TransportError::RelayCancelled));
            }
            RelayGrantDisposition::Retired => {
                // The receiver forgot the delivery, or does not list this node as a member. That is
                // no verdict, so a run that was handed the body stays the one to decide it.
                relay_owner.retire_outbound(&outbound_key);
                return Err(Report::new(TransportError::RelayIndeterminate));
            }
            RelayGrantDisposition::Refused(refusal) => {
                // A refused grant created nothing on the receiver to reconcile.
                debug!(target: "nervix_relay_admission", %refusal, "relay grant refused");
                relay_owner.retire_outbound(&outbound_key);
                self.observations
                    .relay_grant_refused(ConnectionDirection::Outbound, refusal);
                return Err(Report::new(TransportError::RelayGrantRefused(refusal)));
            }
        };
        let path = format!("{RELAY_PATH_PREFIX}{grant_id}");
        let sender_epoch = self.process_epoch.to_string();
        let receiver_epoch = grant.receiver_epoch.to_string();
        // From here the receiver can take the body and admit the batch whatever becomes of this
        // send, so only the receiver's answer tells whether it did.
        progress.record_body_start(grant.receiver_epoch);
        debug!(target: "nervix_relay_admission", grant_id, "relay body request started");
        #[cfg(feature = "testing")]
        self.inject_relay_body_failure_for_test(
            &relay,
            node_id,
            &payload,
            &path,
            &sender_epoch,
            &receiver_epoch,
        )
        .await?;
        let body_response = relay
            .request_raw(
                self,
                RawRequest {
                    path: &path,
                    body: Some(payload.batch_ipc),
                    response_class: PoolClass::Relay,
                    response_limit: RESPONSE_LIMIT,
                    deadline: None,
                    headers: &[
                        ("x-nervix-sender-epoch", sender_epoch.as_str()),
                        ("x-nervix-receiver-epoch", receiver_epoch.as_str()),
                    ],
                },
            )
            .await;
        debug!(
            target: "nervix_relay_admission",
            succeeded = body_response.is_ok(),
            "relay body request finished"
        );
        body_response?;
        Ok(())
    }

    #[cfg(feature = "testing")]
    async fn inject_relay_body_failure_for_test(
        &self,
        relay: &StreamLease,
        node_id: &ClusterNodeName,
        payload: &RelayPayload,
        path: &str,
        sender_epoch: &str,
        receiver_epoch: &str,
    ) -> Result<(), Report<TransportError>> {
        if nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one test run arms at most one relay body cancellation for this transport",
            self._relay_body_faults.cancel_domain.lock(),
        )
        .take_if(|armed| armed == &payload.domain)
        .is_some()
        {
            let status = self
                .cancel_relay(node_id, payload.delivery, payload.ack_timing)
                .await?;
            if status != RelayAdmissionStatus::Cancelled {
                return Err(Report::new(TransportError::RelayIndeterminate));
            }
            self._relay_body_faults
                .cancellations
                .fetch_add(1, Ordering::Release);
            return Err(Report::new(TransportError::RelayCancelled));
        }
        if !payload.batch_ipc.is_empty()
            && nervix_primitives::expect_lint!(
                nervix::sync_acquisition,
                "one test run arms at most one relay body reset for this transport",
                self._relay_body_faults.interrupt_domain.lock(),
            )
            .take_if(|armed| armed == &payload.domain)
            .is_some()
        {
            let mut sender = relay
                .connection
                .sender
                .clone()
                .ready()
                .await
                .map_err(TransportError::from)?;
            let request = Request::builder()
                .method(Method::POST)
                .version(Version::HTTP_2)
                .uri(format!("https://{}{}", relay.connection.request_host, path))
                .header(http::header::CONTENT_LENGTH, payload.batch_ipc.len())
                .header("x-nervix-sender-epoch", sender_epoch)
                .header("x-nervix-receiver-epoch", receiver_epoch)
                .body(())
                .map_err(|error| {
                    TransportError::with_cause(Report::new(error), TransportError::Http)
                })?;
            let (_response, mut body) = sender
                .send_request(request, false)
                .map_err(TransportError::from)?;
            body.send_data(
                Bytes::copy_from_slice(&payload.batch_ipc.as_ref()[..1]),
                false,
            )
            .map_err(TransportError::from)?;
            body.send_reset(Reason::CANCEL);
            self._relay_body_faults
                .interruptions
                .fetch_add(1, Ordering::Release);
            return Err(Report::new(TransportError::Io(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "test reset the relay body stream",
            ))));
        }
        Ok(())
    }

    pub(super) async fn report_relay_progress(self) {
        struct ProgressReport {
            target: ClusterNodeName,
            admission_id: u64,
            failure: Option<String>,
            next: Option<Instant>,
        }
        let mut reports = FuturesUnordered::new();
        let mut next: Option<Instant> = None;
        let mut scan = true;
        loop {
            nervix_primitives::task::consume_budget().await;
            let changed = self.relay_progress_changed.notified();
            let mut changed = std::pin::pin!(changed);
            changed.as_mut().enable();
            if scan {
                let now = Instant::now();
                let owners = self.relay_owners.load_full();
                let mut due = BTreeMap::new();
                next = None;
                for owner in owners.owners.values() {
                    let (registrations, deadline) = owner.due_progress(now);
                    due.extend(registrations);
                    if let Some(deadline) = deadline {
                        next = Some(match next {
                            Some(next) => next.min(deadline),
                            None => deadline,
                        });
                    }
                }
                // Registration order is deterministic; every pending RPC is polled independently, so
                // a report that waits for its registrar's connection never holds back another.
                for (registration, record) in due {
                    nervix_primitives::task::consume_budget().await;
                    let state = self.clone();
                    reports.push(async move {
                        let target = registration.registrar.node_id().clone();
                        let ack_id = registration.ack_id;
                        let result = state
                            .send(
                                &target,
                                Envelope::Ack(registration.resolution(RemoteAckOutcome::Alive)),
                            )
                            .await;
                        let failure = match result {
                            Ok(()) => None,
                            Err(error) => Some(error.to_string()),
                        };
                        let next = record
                            .upgrade()
                            .and_then(|record| record.finish_progress_report(Instant::now()));
                        ProgressReport {
                            target,
                            admission_id: ack_id,
                            failure,
                            next,
                        }
                    });
                }
            }
            scan = false;
            enum ProgressEvent<T> {
                Changed,
                Timer,
                Completed(T),
            }
            let deadline = next;
            let timer = async move {
                if let Some(deadline) = deadline {
                    nervix_primitives::declare_timer!(
                        silence,
                        "Receiver reports unadmitted deliveries alive to their registrars",
                        nervix_primitives::time::sleep_until(deadline)
                    )
                    .await;
                } else {
                    std::future::pending::<()>().await;
                }
            };
            let event = nervix_primitives::select! {
                biased;
                _ = self.admission_closed.cancelled() => return,
                event = async {
                    nervix_primitives::select! {
                        _ = changed => ProgressEvent::Changed,
                        _ = timer => ProgressEvent::Timer,
                        completed = reports.next(), if !reports.is_empty() => ProgressEvent::Completed(completed),
                    }
                } => event,
            };
            match event {
                ProgressEvent::Changed | ProgressEvent::Timer => scan = true,
                ProgressEvent::Completed(Some(report)) => {
                    if let Some(deadline) = report.next {
                        next = Some(match next {
                            Some(next) => next.min(deadline),
                            None => deadline,
                        });
                    }
                    if let Some(error) = report.failure {
                        debug!(target_node = %report.target, admission_id = report.admission_id,
                            error, "failed to report queued relay progress");
                    }
                }
                ProgressEvent::Completed(None) => {
                    unreachable!("a nonempty progress set returns a report")
                }
            }
            nervix_primitives::task::yield_now().await;
        }
    }

    /// Install the relay channel retention the committed parameters give, and wake the sweep when
    /// it changed so its cadence and the end of owners awaiting membership follow it.
    pub(crate) fn install_relay_retention(&self, retention: RelayChannelRetention) {
        let changed = self.relay_retention.send_if_modified(|current| {
            if *current == retention {
                return false;
            }
            *current = retention;
            true
        });
        if changed {
            self.relay_retention_changed.notify_one();
        }
    }

    /// The relay channel retention the installed committed parameters give.
    pub(crate) fn committed_relay_retention(&self) -> RelayChannelRetention {
        *self.relay_retention.borrow()
    }

    /// Forget what every peer's owner retains past its own retention. Each pass waits a tenth of
    /// the shortest retention it must honour: the installed committed one, which an owner still
    /// awaiting membership keeps, and that of everything an owner retains. An installed retention
    /// or a registration that needs an earlier pass wakes it.
    pub(super) async fn retire_idle_relay_channels(self) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let changed = self.relay_retention_changed.notified();
            let mut changed = std::pin::pin!(changed);
            changed.as_mut().enable();
            let committed = self.committed_relay_retention();
            let mut shortest = committed;
            let owners = self.relay_owners.load_full();
            for owner in owners.owners.values() {
                if let Some(retained) = owner.sweep(Instant::now(), committed)
                    && retained < shortest
                {
                    shortest = retained;
                }
            }
            self.prune_ended_relay_owners();
            nervix_primitives::select! {
                _ = self.admission_closed.cancelled() => return,
                _ = changed => {},
                _ = nervix_primitives::declare_timer!(deadline, "Sweep that forgets relay items past their retention", nervix_primitives::time::sleep(shortest.sweep_interval())) => {},
            }
        }
    }

    pub(super) async fn handle_relay_admission_control(
        &self,
        peer_node_id: ClusterNodeName,
        peer_epoch: u64,
        relay_owner: StdArc<RelayPeerOwner>,
        cancel: bool,
        request: Request<RecvStream>,
        mut respond: server::SendResponse<Bytes>,
    ) -> Result<(), Report<TransportError>> {
        let declared = declared_length(
            request.headers(),
            self.executor.limits().management_event_bytes.as_u64(),
        )?;
        let reading = read_body_to_decode(
            &self.executor,
            MemoryClass::Management,
            declared,
            request.into_body(),
        );
        let Some(received) = until_reset(&mut respond, reading).await? else {
            return Ok(());
        };
        let Some(request) = until_reset(
            &mut respond,
            wire::decode_rkyv_within::<RelayAdmissionRequest>(
                &self.executor,
                received.bytes,
                received.decoding,
            ),
        )
        .await?
        else {
            return Ok(());
        };
        let request = request.into_value();
        if request.sender_epoch != peer_epoch || request.receiver_epoch != self.process_epoch {
            self.send_relay_admission_response(respond, RelayAdmissionStatus::Indeterminate)
                .await?;
            return Ok(());
        }
        request
            .ack_timing
            .validate()
            .change_context(TransportError::RelayAckTiming)?;
        let retention = RelayChannelRetention::captured_by(request.ack_timing);
        let attempt = self.relay_attempt_key(peer_node_id, request.sender_epoch, request.delivery);
        let control = if cancel {
            // A cancellation that fences a position this node never granted records a watermark
            // there, so it takes that watermark's charge first. The request holds nothing of the
            // relay class, so it waits for room for as long as its sender keeps it open. Only a
            // closed executor leaves the fence unrecorded, and the sender, answered `Unknown`,
            // asks again.
            let reserving = self.executor.reserve(
                MemoryClass::Relay,
                RelayChannelWatermarks::watermark_charge(),
            );
            let reserving = async { Ok::<_, Report<TransportError>>(reserving.await) };
            let Some(note) = until_reset(&mut respond, reserving).await? else {
                return Ok(());
            };
            let fence = match note {
                Ok(note) => Some(note),
                Err(refusal) => {
                    debug!(
                        error = %format_args!("{refusal:#}"),
                        "relay memory cannot take a cancelled position's fence"
                    );
                    None
                }
            };
            RelayControl::Cancel { fence }
        } else {
            RelayControl::Status
        };
        let answer = relay_owner.control(&attempt, retention, control);
        if answer.shortens_sweep {
            self.relay_retention_changed.notify_one();
        }
        let answered = self
            .send_relay_admission_response(respond, answer.status.clone())
            .await?;
        // A terminal status the sender never received stays answerable, so the query it repeats
        // finds the same status rather than an attempt this node already forgot.
        if let RelayAnswer::Sent = answered
            && let Some(record) = answer.record
            && answer.status.is_terminal()
        {
            self.retire_relay_record(&record, answer.status);
        }
        Ok(())
    }

    async fn send_relay_admission_response(
        &self,
        mut respond: server::SendResponse<Bytes>,
        status: RelayAdmissionStatus,
    ) -> Result<RelayAnswer, Report<TransportError>> {
        // The status is this node's verdict on the attempt, and a cancellation is already applied,
        // so a full control queue holds the answer back; the sender's reset ends the wait.
        let response = wire::encode_answer(
            &self.executor,
            MemoryClass::Management,
            self.executor.limits().management_event_bytes.as_u64(),
            RelayAdmissionResponse {
                receiver_epoch: self.process_epoch,
                status,
            },
            exchange_reset(&mut respond),
        )
        .await?;
        let AnswerEncoding::Encoded(response) = response else {
            return Ok(RelayAnswer::Ended);
        };
        send_response(respond, StatusCode::OK, Some(response)).await?;
        Ok(RelayAnswer::Sent)
    }

    /// Answer a grant request this node does not issue with its typed refusal, and count it.
    async fn refuse_relay_grant(
        &self,
        respond: server::SendResponse<Bytes>,
        refusal: RelayGrantRefusal,
    ) -> Result<(), Report<TransportError>> {
        self.observations
            .relay_grant_refused(ConnectionDirection::Inbound, refusal);
        self.send_relay_grant_response(respond, RelayGrantDisposition::Refused(refusal))
            .await
    }

    /// Ask a grant's sender for its batch in parts within `bounds`, and count the grant as refused
    /// for this node's bounds. The delivery leaves no attempt here, so its first part takes its
    /// position.
    async fn resize_relay_grant(
        &self,
        respond: server::SendResponse<Bytes>,
        bounds: nervix_models::PeerReceiveBounds,
    ) -> Result<(), Report<TransportError>> {
        self.observations.relay_grant_refused(
            ConnectionDirection::Inbound,
            RelayGrantRefusal::ReceiveBounds,
        );
        self.send_relay_grant_response(respond, RelayGrantDisposition::Resize(bounds))
            .await
    }

    async fn send_relay_grant_response(
        &self,
        mut respond: server::SendResponse<Bytes>,
        disposition: RelayGrantDisposition,
    ) -> Result<(), Report<TransportError>> {
        // The disposition is already decided, and a grant it carries already holds its relay
        // memory, so a full control queue holds the answer back rather than leaving the grant to
        // be reconciled. The sender's reset ends the wait; a grant whose answer it never received
        // is then reconciled exactly as one whose answer was lost.
        let response = wire::encode_answer(
            &self.executor,
            MemoryClass::Management,
            self.executor.limits().management_event_bytes.as_u64(),
            RelayGrantResponse {
                receiver_epoch: self.process_epoch,
                disposition,
            },
            exchange_reset(&mut respond),
        )
        .await?;
        let AnswerEncoding::Encoded(response) = response else {
            return Ok(());
        };
        send_response(respond, StatusCode::OK, Some(response)).await?;
        Ok(())
    }

    /// How the peer run with process epoch `peer_epoch`, which asks for a grant, stands with
    /// `relay_owner` once live membership has decided about it. It still awaits membership where
    /// that has not happened by `held_until`, and there is no answer once the sender reset its
    /// request.
    ///
    /// A connection binds the run of a node that starts, or of one that was frozen or cut off and
    /// returns, before this node's failure detector lists that node. The grant such a run asks for
    /// waits for the membership that lists it.
    async fn settled_standing(
        &self,
        relay_owner: &RelayPeerOwner,
        peer_epoch: u64,
        held_until: Instant,
        respond: &mut server::SendResponse<Bytes>,
    ) -> Result<Option<PeerRunStanding>, Report<TransportError>> {
        let settling = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout_at(held_until, self.peer_runs.settled(relay_owner, peer_epoch))
        );
        let settling = async { Ok::<_, Report<TransportError>>(settling.await) };
        match until_reset(respond, settling).await? {
            None => Ok(None),
            Some(Ok(settled)) => Ok(Some(settled)),
            Some(Err(_)) => Ok(Some(PeerRunStanding::AwaitingMembership)),
        }
    }

    pub(super) async fn handle_relay_grant(
        &self,
        peer_node_id: ClusterNodeName,
        peer_epoch: u64,
        relay_owner: StdArc<RelayPeerOwner>,
        request: Request<RecvStream>,
        mut respond: server::SendResponse<Bytes>,
    ) -> Result<(), Report<TransportError>> {
        // A full relay class holds a grant back, as it holds back every charge: the request is read
        // and decoded under one charge, and once it is known the operation's whole charge is waited
        // for. Between the two, live membership holds back the grant of a sender it does not list
        // yet. The grant holds nothing of the class while it waits for any of the three. The sender
        // declares how long the grant may be held, the longest it waits between asks. A grant that
        // still waits by then is answered so that its sender holds the delivery back and asks
        // again: with a capacity refusal where the class has no room, and without a verdict where
        // membership has not listed the sender. The hold therefore never outlasts the wait its
        // sender declared. The sender's reset also ends every wait.
        let held_for = Duration::from_nanos(header_u64(&request, GRANT_WAIT_HEADER)?);
        let held_until = Instant::now().checked_add(held_for).ok_or_else(|| {
            Report::new(TransportError::RelayGrant(
                "the grant's declared wait overflows the clock".to_string(),
            ))
        })?;
        let declared = declared_bytes(request.headers())?;
        let limit = self.executor.limits().relay_encoded_bytes.as_u64();
        if declared > limit {
            // The answer goes out before the rest of the request comes in, and the request is
            // dropped unread. The delivery leaves no attempt here, so the batch's first part takes
            // its position.
            debug!(
                declared,
                limit, "relay grant refused: its request is too long to read"
            );
            return self
                .refuse_relay_grant(respond, RelayGrantRefusal::RowDescriptions)
                .await;
        }
        let reading = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout_at(
                held_until,
                read_body_to_decode(
                    &self.executor,
                    MemoryClass::Relay,
                    declared,
                    request.into_body(),
                ),
            )
        );
        let reading = async { Ok::<_, Report<TransportError>>(reading.await) };
        let received = match until_reset(&mut respond, reading).await? {
            None => return Ok(()),
            Some(Ok(received)) => received?,
            Some(Err(_)) => {
                debug!("relay grant held back: no room to read its request within its wait");
                return self
                    .refuse_relay_grant(respond, RelayGrantRefusal::Memory)
                    .await;
            }
        };
        #[cfg_attr(
            nervix_lint,
            nervix::timer(
                deadline,
                reason = "Decoding a held relay grant request shares its admission deadline"
            )
        )]
        let decoding = timeout_at(
            held_until,
            wire::decode_rkyv_within::<RelayGrantRequest>(
                &self.executor,
                received.bytes,
                received.decoding,
            ),
        );
        let decoding = async { Ok::<_, Report<TransportError>>(decoding.await) };
        let decoded = match until_reset(&mut respond, decoding).await? {
            None => return Ok(()),
            Some(Ok(decoded)) => decoded?,
            Some(Err(_)) => {
                debug!("relay grant held back: no worker decoded its request within its wait");
                return self
                    .refuse_relay_grant(respond, RelayGrantRefusal::Memory)
                    .await;
            }
        };
        let (grant, metadata_memory) = decoded.into_parts();
        if grant.sender_epoch != peer_epoch {
            return self
                .refuse_relay_grant(respond, RelayGrantRefusal::SenderEpoch)
                .await;
        }
        let Some(admission) = grant.metadata.admission.as_ref() else {
            return self
                .refuse_relay_grant(respond, RelayGrantRefusal::MissingAdmission)
                .await;
        };
        if admission.registrar.node_id() != &peer_node_id {
            return self
                .refuse_relay_grant(respond, RelayGrantRefusal::ForeignRegistrar)
                .await;
        }
        let admission_key = RelayAdmissionKey {
            peer_node_id: peer_node_id.clone(),
            registration: admission.clone(),
        };
        let attempt = self.relay_attempt_key(peer_node_id, peer_epoch, grant.delivery);
        let metadata_bytes = metadata_memory.bytes();
        let (standing, metadata_memory) = match relay_owner.standing(peer_epoch) {
            PeerRunStanding::AwaitingMembership => {
                // What makes membership list the sender crosses the same connection. The request
                // was read, so it takes nothing of the connection's receive window from that. The
                // metadata's charge is given back and is taken again as a part of the operation's;
                // the connection's stream places bound the metadata meanwhile.
                drop(metadata_memory);
                let started = Instant::now();
                let settled = self
                    .settled_standing(&relay_owner, peer_epoch, held_until, &mut respond)
                    .await?;
                debug!(
                    target: "nervix_relay_admission",
                    source_node = %attempt.channel.peer_node_id,
                    domain = %grant.metadata.domain,
                    relay = %grant.metadata.relay,
                    delivery = ?grant.delivery,
                    ?settled,
                    elapsed = ?started.elapsed(),
                    "relay grant waited for live membership to list its sender"
                );
                let Some(settled) = settled else {
                    return Ok(());
                };
                (settled, None)
            }
            standing => (standing, Some(metadata_memory)),
        };
        if standing != PeerRunStanding::Live {
            // This node keeps nothing of the run's earlier exchanges, so it cannot say that it
            // refused the batch. It says that it can tell nothing of the delivery.
            debug!(
                target: "nervix_relay_admission",
                source_node = %attempt.channel.peer_node_id,
                ?standing,
                "relay grant answered without a verdict: live membership does not list its sender"
            );
            return self
                .send_relay_grant_response(respond, RelayGrantDisposition::Retired)
                .await;
        }
        // The retention the delivery captured decides which retired-channel floors refuse it, so a
        // timing that gives none is refused before the channel is consulted.
        grant
            .metadata
            .ack_timing
            .validate()
            .change_context(TransportError::RelayAckTiming)?;
        let retention = RelayChannelRetention::captured_by(grant.metadata.ack_timing);
        if let Some(status) = relay_owner.retired_status(&attempt, retention) {
            let disposition = match status {
                RelayAdmissionStatus::Admitted => RelayGrantDisposition::Admitted,
                RelayAdmissionStatus::Rejected(reason) => RelayGrantDisposition::Rejected(reason),
                RelayAdmissionStatus::BodyInterrupted => RelayGrantDisposition::BodyInterrupted,
                RelayAdmissionStatus::Cancelled => RelayGrantDisposition::Cancelled,
                RelayAdmissionStatus::Retired => RelayGrantDisposition::Retired,
                RelayAdmissionStatus::Reserved
                | RelayAdmissionStatus::BodyReceived
                | RelayAdmissionStatus::Unknown
                | RelayAdmissionStatus::Indeterminate => RelayGrantDisposition::Retired,
            };
            return self.send_relay_grant_response(respond, disposition).await;
        }
        let existing = relay_owner.attempt(&attempt);
        if let Some(existing) = existing {
            if existing.body_bytes != grant.body_bytes || existing.metadata != grant.metadata {
                return self
                    .refuse_relay_grant(respond, RelayGrantRefusal::ContentConflict)
                    .await;
            }
            let status = existing.status();
            let disposition = existing.grant_disposition();
            self.send_relay_grant_response(respond, disposition).await?;
            if status.is_terminal() {
                self.retire_relay_record(&existing, status);
            }
            return Ok(());
        }
        match relay_owner.grant_position(&attempt, retention) {
            RelayGrantPosition::Next => {}
            RelayGrantPosition::Busy => {
                return self
                    .refuse_relay_grant(respond, RelayGrantRefusal::ChannelBusy)
                    .await;
            }
            RelayGrantPosition::Unopened => {
                return self
                    .refuse_relay_grant(respond, RelayGrantRefusal::ChannelUnopened)
                    .await;
            }
            RelayGrantPosition::OutOfOrder => {
                return self
                    .refuse_relay_grant(respond, RelayGrantRefusal::OutOfOrder)
                    .await;
            }
        }
        // A stopping node's application ends before its transport. A grant issued after that could
        // only have its body refused, so the grant itself is refused, for capacity: the body stays
        // with its sender, which holds the delivery back for the run that replaces this one.
        if self.incoming.is_closed() {
            return self
                .refuse_relay_grant(respond, RelayGrantRefusal::QueueItem)
                .await;
        }
        let bounds = self.peer_receive.bounds();
        if grant.body_bytes > bounds.relay_batch_bytes.get()
            || grant.metadata.decoded_bytes > bounds.relay_decoded_bytes.get()
        {
            return self.resize_relay_grant(respond, bounds).await;
        }
        // One charge covers everything the delivery needs of the class until its rows are
        // acknowledged, so no later step of the delivery asks the class for more while it holds
        // part of it. The metadata's charge is given back while the grant waits for that room and
        // is taken again as a part of it, so the wait holds nothing of the class; the connection's
        // stream places bound the metadata meanwhile. A grant whose wait ends without room is
        // refused as a capacity refusal the sender holds its delivery back on.
        let delivery_charge =
            RelayDeliveryCharge::of(&grant, metadata_bytes, self.executor.limits())?;
        drop(metadata_memory);
        let capacity = self.executor.memory(MemoryClass::Relay).capacity_bytes;
        let in_parts = self.relay_parts_memory.held_bytes();
        if delivery_charge.has_too_many_rows(capacity, in_parts) {
            // Waiting brings no room for all of these rows, so the grant does not wait. The delivery
            // leaves no attempt here, so the batch's first part takes its position.
            debug!(
                target: "nervix_relay_admission",
                source_node = %attempt.channel.peer_node_id,
                domain = %grant.metadata.domain,
                relay = %grant.metadata.relay,
                delivery = ?grant.delivery,
                rows = grant.metadata.acks.len(),
                bytes = delivery_charge.bytes(),
                capacity,
                in_parts,
                "relay grant refused: the delivery has too many rows for this node's relay memory"
            );
            return self
                .refuse_relay_grant(respond, RelayGrantRefusal::RowDescriptions)
                .await;
        }
        let grant_trace = tracing::debug_span!(
            target: "nervix_relay_admission",
            "relay_grant",
            source_node = %attempt.channel.peer_node_id,
            target_node = %self.node_id(),
            domain = %grant.metadata.domain,
            relay = %grant.metadata.relay,
            delivery = ?grant.delivery,
            bytes = delivery_charge.bytes(),
        );
        let started = (!grant_trace.is_disabled()).then(Instant::now);
        debug!(
            target: "nervix_relay_admission",
            parent: &grant_trace,
            "relay grant memory wait started"
        );
        let charging = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout_at(held_until, delivery_charge.reserve(&self.executor))
        );
        let charging = async { Ok::<_, Report<TransportError>>(charging.await) };
        let charged = until_reset(&mut respond, charging).await;
        if let Some(started) = started {
            debug!(
                target: "nervix_relay_admission",
                parent: &grant_trace,
                elapsed = ?started.elapsed(),
                reserved = matches!(&charged, Ok(Some(Ok(Ok(_))))),
                "relay grant memory wait finished"
            );
        }
        let RelayDeliveryReservations {
            operation,
            ack_watches,
            metadata: metadata_memory,
            watermark,
        } = match charged? {
            None => return Ok(()),
            Some(Ok(Ok(reservations))) => reservations,
            Some(Ok(Err(error))) => {
                debug!(error = %format_args!("{error:#}"), "relay grant refused by memory admission");
                return self
                    .refuse_relay_grant(respond, RelayGrantRefusal::Memory)
                    .await;
            }
            Some(Err(_)) => {
                debug!("relay grant held back: no relay room for its operation within its wait");
                return self
                    .refuse_relay_grant(respond, RelayGrantRefusal::Memory)
                    .await;
            }
        };
        let Ok(item) = StdArc::clone(&self.relay_items).try_acquire_owned() else {
            return self
                .refuse_relay_grant(respond, RelayGrantRefusal::QueueItem)
                .await;
        };
        let Ok(terminal) = StdArc::clone(&self.terminal_outcomes).try_acquire_owned() else {
            return self
                .refuse_relay_grant(respond, RelayGrantRefusal::TerminalOutcome)
                .await;
        };
        if relay_owner.has_admission(&admission_key) {
            return self
                .refuse_relay_grant(respond, RelayGrantRefusal::AdmissionActive)
                .await;
        }
        let grant_id = self.next_grant_id(&relay_owner);
        let first_report = Instant::now() + grant.metadata.ack_timing.remote_ack_alive_interval;
        let record = StdArc::new(RelayAdmissionRecord {
            attempt: attempt.clone(),
            admission_key: admission_key.clone(),
            body_bytes: grant.body_bytes,
            metadata: grant.metadata,
            _metadata_memory: metadata_memory,
            choice: AdmissionChoice::new(),
            state: nervix_primitives::sync::blocking::Mutex::new(RelayAdmissionProtocol {
                next_progress_at: first_report,
                progress_reporting: false,
                phase: RelayBodyPhase::Reserved { grant_id },
                rejection: None,
                capacity: Some(RelayAdmissionCapacity {
                    _item: item,
                    _terminal: terminal,
                }),
                note: Some(watermark),
                last_progress: Instant::now(),
            }),
            cancellation: CancellationToken::new(),
            reserved_at: Instant::now(),
            observations: self.observations.clone(),
            owner: StdArc::downgrade(&relay_owner),
        });
        // A grant lives until its body arrives, its sender cancels it, its sender's process ends,
        // or the delivery's own ceiling passes: the operator's bound on the whole delivery. A
        // sender that is slow to send the body keeps its grant.
        let grant_lifetime = record.metadata.ack_timing.remote_relay_total_timeout;
        let expiry = CancellationToken::new();
        let grant = RelayGrant {
            expires_at: Instant::now()
                .checked_add(grant_lifetime)
                .assured("a validated relay delivery ceiling fits the monotonic clock"),
            // The room for the body, its decoded batch and the scratch to decode it is what the
            // delivery holds on this node until the hand-off, so the node's line for deliveries
            // shows this charge as it narrows to the body and the decoded batch.
            reservation: operation.held_as(&self.held_deliveries),
            ack_watches,
            admission: StdArc::clone(&record),
            _expiry: CancelOnDrop::new(expiry.clone()),
        };
        match relay_owner.register(grant_id, grant) {
            RelayGrantRegistration::Registered { shortens_sweep } => {
                self.relay_progress_changed.notify_one();
                if shortens_sweep {
                    self.relay_retention_changed.notify_one();
                }
            }
            RelayGrantRegistration::Existing(existing) => {
                if existing.body_bytes != record.body_bytes || existing.metadata != record.metadata
                {
                    return self
                        .refuse_relay_grant(respond, RelayGrantRefusal::ContentConflict)
                        .await;
                }
                let status = existing.status();
                let disposition = existing.grant_disposition();
                self.send_relay_grant_response(respond, disposition).await?;
                if status.is_terminal() {
                    self.retire_relay_record(&existing, status);
                }
                return Ok(());
            }
            RelayGrantRegistration::Retired(disposition) => {
                self.send_relay_grant_response(respond, disposition).await?;
                return Ok(());
            }
            RelayGrantRegistration::InvalidSequence => {
                return self
                    .refuse_relay_grant(respond, RelayGrantRefusal::OutOfOrder)
                    .await;
            }
            RelayGrantRegistration::ChannelBusy => {
                return self
                    .refuse_relay_grant(respond, RelayGrantRefusal::ChannelBusy)
                    .await;
            }
            RelayGrantRegistration::AdmissionBusy => {
                return self
                    .refuse_relay_grant(respond, RelayGrantRefusal::AdmissionActive)
                    .await;
            }
        }
        let expiring_owner = relay_owner.clone();
        self.tasks.spawn(async move {
            nervix_primitives::select! {
                _ = expiry.cancelled() => {}
                _ = nervix_primitives::declare_timer!(deadline, "One timer task per relay grant ends the grant at the delivery's ceiling", sleep(grant_lifetime)) => {
                    expiring_owner.expire_grant(grant_id, Instant::now());
                }
            }
        });
        debug!(
            target: "nervix_relay_admission",
            parent: &grant_trace,
            grant_id,
            "relay grant ready to receive the body"
        );
        self.send_relay_grant_response(respond, RelayGrantDisposition::SendBody { grant_id })
            .await
    }

    fn next_grant_id(&self, owner: &RelayPeerOwner) -> u64 {
        loop {
            let id = self.options.entropy.next_u64();
            if id != 0 && !owner.has_grant(id) {
                return id;
            }
        }
    }

    fn relay_attempt_key(
        &self,
        peer_node_id: ClusterNodeName,
        sender_epoch: u64,
        delivery: RelayDelivery,
    ) -> RelayAttemptKey {
        RelayAttemptKey {
            channel: RelayChannelKey {
                peer_node_id,
                sender_epoch,
                receiver_epoch: self.process_epoch,
                channel_incarnation: delivery.channel_incarnation,
            },
            sequence: delivery.sequence,
        }
    }

    pub(super) async fn handle_relay_body(
        &self,
        peer: InboundPeer,
        grant_id: u64,
        request: Request<RecvStream>,
        mut respond: server::SendResponse<Bytes>,
    ) -> Result<(), Report<TransportError>> {
        let sender_epoch = header_u64(&request, "x-nervix-sender-epoch")?;
        let receiver_epoch = header_u64(&request, "x-nervix-receiver-epoch")?;
        let claimed = if sender_epoch == peer.process_epoch {
            peer.relay_owner
                .claim_grant(grant_id, sender_epoch, receiver_epoch, Instant::now())
        } else {
            None
        };
        let Some(grant) = claimed else {
            respond.send_reset(Reason::REFUSED_STREAM);
            return Ok(());
        };
        drop(grant._expiry);
        let mut body_completion = RelayBodyCompletionGuard::new(StdArc::clone(&grant.admission));

        let encoded_limit = self.executor.limits().relay_encoded_bytes.as_u64();
        let encoded_bytes = grant.admission.body_bytes;
        let (encoded_reservation, overlap) = grant
            .reservation
            .split(encoded_bytes)
            .map_err(|error| TransportError::with_cause(error, TransportError::RelayGrant))?;
        let mut buffer = BudgetedBuffer::with_limit(encoded_reservation, encoded_limit);
        let body_trace = tracing::debug_span!(
            target: "nervix_relay_admission",
            "relay_body",
            source_node = %peer.node_id,
            target_node = %self.node_id(),
            domain = %grant.admission.metadata.domain,
            relay = %grant.admission.metadata.relay,
            delivery = ?grant.admission.attempt.delivery(),
            bytes = encoded_bytes,
        );
        let started = (!body_trace.is_disabled()).then(Instant::now);
        debug!(
            target: "nervix_relay_admission",
            parent: &body_trace,
            "relay body read started"
        );
        body_completion.start_read();
        let read = {
            let reading = read_body_into(&mut buffer, request.into_body());
            tokio::pin!(reading);
            nervix_primitives::select! {
                _ = grant.admission.cancellation.cancelled() => {
                    debug!(
                        target: "nervix_relay_admission",
                        parent: &body_trace,
                        "relay body read cancelled"
                    );
                    respond.send_reset(Reason::CANCEL);
                    return Ok(());
                }
                result = &mut reading => result,
            }
        };
        body_completion.finish_read(&read);
        if let Some(started) = started {
            debug!(
                target: "nervix_relay_admission",
                parent: &body_trace,
                elapsed = ?started.elapsed(),
                received = read.is_ok(),
                "relay body read finished"
            );
        }
        read?;
        let actual: u64 = buffer
            .len()
            .try_into()
            .assured("an in-memory allocation length fits in u64");
        if actual != grant.admission.body_bytes {
            if actual < grant.admission.body_bytes {
                body_completion.mark_interrupted();
            }
            respond.send_reset(Reason::ENHANCE_YOUR_CALM);
            return Err(Report::new(TransportError::RelayGrant(format!(
                "relay body length {actual} differs from granted length {}",
                grant.admission.body_bytes
            ))));
        }
        let (body, body_reservation) = buffer.into_parts();
        let operation_reservation = body_reservation
            .merge(overlap)
            .map_err(|error| TransportError::with_cause(error, TransportError::RelayGrant))?;
        let body = ChargedBytes::from_owned(body, operation_reservation);
        let payload = grant
            .admission
            .metadata
            .clone()
            .into_payload(grant.admission.attempt.delivery(), body);
        if !grant.admission.mark_body_received() {
            respond.send_reset(Reason::CANCEL);
            return Ok(());
        }
        let received = ReceivedEnvelope::new_relay(
            peer.addr,
            peer.node_id,
            payload,
            RelayAdmission {
                record: StdArc::clone(&grant.admission),
                ack_watches: grant.ack_watches,
            },
        );
        debug!(
            target: "nervix_relay_admission",
            parent: &body_trace,
            "relay body entering the application queue"
        );
        // A full queue holds the body back on its stream, as it holds a control frame or a
        // progress report back: the application drains the queue without waiting on the
        // transport, so a place frees. The sender's cancellation or reset ends the wait without
        // delivering the body. Only a queue the application closed, or a node that stops
        // admitting, refuses it.
        let entering = async {
            let entry = nervix_primitives::select! {
                biased;
                _ = grant.admission.cancellation.cancelled() => RelayBodyQueueEntry::Cancelled,
                _ = self.admission_closed.cancelled() => RelayBodyQueueEntry::Closed,
                sent = self.incoming.send(received) => RelayBodyQueueEntry::sent(sent.is_ok()),
            };
            Ok::<_, Report<TransportError>>(entry)
        };
        let Some(entry) = until_reset(&mut respond, entering).await? else {
            // The sender reset the stream while the body waited: the body was not delivered, and
            // its completion guard records a retryable pre-admission interruption.
            body_completion.mark_interrupted();
            debug!(
                target: "nervix_relay_admission",
                parent: &body_trace,
                "relay body's sender reset its stream while it waited for the application queue"
            );
            return Ok(());
        };
        match entry {
            RelayBodyQueueEntry::Entered => {}
            RelayBodyQueueEntry::Cancelled => {
                debug!(
                    target: "nervix_relay_admission",
                    parent: &body_trace,
                    "relay body cancelled while it waited for the application queue"
                );
                respond.send_reset(Reason::CANCEL);
                return Ok(());
            }
            RelayBodyQueueEntry::Closed => {
                debug!(
                    target: "nervix_relay_admission",
                    parent: &body_trace,
                    "relay body refused: the application queue is closed"
                );
                grant
                    .admission
                    .reject("the application ingress queue is closed".to_string());
                respond.send_reset(Reason::REFUSED_STREAM);
                return Err(Report::new(TransportError::ShuttingDown));
            }
        }
        body_completion.complete();
        send_response(respond, StatusCode::NO_CONTENT, None).await
    }
}

/// How a received relay body's wait for a place in the application's incoming queue ended.
enum RelayBodyQueueEntry {
    /// The body took a place in the queue.
    Entered,
    /// Its sender cancelled the delivery while it waited.
    Cancelled,
    /// The application closed its queue, or the node stopped admitting.
    Closed,
}

impl RelayBodyQueueEntry {
    /// The entry a send into the queue reached: it took a place, or found the queue closed.
    fn sent(entered: bool) -> Self {
        if entered { Self::Entered } else { Self::Closed }
    }
}

fn header_u64<B>(request: &Request<B>, name: &'static str) -> Result<u64, Report<TransportError>> {
    let value = request
        .headers()
        .get(name)
        .ok_or_else(|| TransportError::RelayGrant(format!("missing {name} header")))?;
    let value = value.to_str().map_err(|error| {
        TransportError::with_cause(Report::new(error), TransportError::RelayGrant)
    })?;
    let parsed = value.parse().map_err(|error| {
        TransportError::with_cause(Report::new(error), |reason| {
            TransportError::RelayGrant(format!("invalid {name} header: {reason}"))
        })
    })?;
    Ok(parsed)
}

#[cfg(test)]
mod send_progress_tests {
    use super::*;

    /// The run that took the body first stays the one to decide the delivery: neither a later run
    /// that is handed the body nor that run's refusal decides for it.
    #[test]
    fn only_the_run_that_took_the_body_decides_the_delivery() {
        let progress = RelaySendProgress::default();
        assert_eq!(progress.undecided_run(), None);
        assert_eq!(progress.undecided(), RelayUndecidedRun::NoRun);
        progress.record_refusal(7);
        assert_eq!(progress.undecided_run(), None, "no run was handed the body");

        progress.record_body_start(7);
        progress.record_body_start(9);
        assert_eq!(progress.undecided_run(), Some(7));
        progress.record_exchange_start(9);
        assert_eq!(progress.undecided(), RelayUndecidedRun::Earlier);
        progress.record_refusal(9);
        assert_eq!(progress.undecided_run(), Some(7));
        assert_eq!(progress.undecided(), RelayUndecidedRun::Earlier);

        progress.record_refusal(7);
        assert_eq!(progress.undecided_run(), None);
        assert_eq!(progress.undecided(), RelayUndecidedRun::NoRun);
        progress.record_body_start(9);
        assert_eq!(progress.undecided_run(), Some(9));
        assert_eq!(progress.undecided(), RelayUndecidedRun::Addressed);
    }
}

#[cfg(test)]
mod header_tests {
    use super::*;

    #[test]
    fn relay_grant_headers_report_missing_invalid_and_non_text_values() {
        let missing = Request::new(());
        let error = header_u64(&missing, "x-relay-count").expect_err("the header is required");
        assert!(matches!(
            error.current_context(),
            TransportError::RelayGrant(_)
        ));

        let invalid = Request::builder()
            .header("x-relay-count", "not-a-number")
            .body(())
            .expect("test request should be valid");
        let error = header_u64(&invalid, "x-relay-count").expect_err("a number is required");
        assert!(matches!(
            error.current_context(),
            TransportError::RelayGrant(_)
        ));
        assert!(error.contains::<std::num::ParseIntError>());

        let non_text = Request::builder()
            .header(
                "x-relay-count",
                http::HeaderValue::from_bytes(&[0xff]).expect("obs-text is a valid header value"),
            )
            .body(())
            .expect("test request should be valid");
        let error = header_u64(&non_text, "x-relay-count").expect_err("text is required");
        assert!(matches!(
            error.current_context(),
            TransportError::RelayGrant(_)
        ));
        assert!(error.contains::<http::header::ToStrError>());

        let valid = Request::builder()
            .header("x-relay-count", "42")
            .body(())
            .expect("test request should be valid");
        let Ok(parsed) = header_u64(&valid, "x-relay-count") else {
            panic!("a valid numeric grant header must parse");
        };
        assert_eq!(parsed, 42);
    }
}

#[cfg(test)]
mod interrupted_body_tests {
    use nervix_models::{ClusterNodeIdentity, ClusterNodeIncarnation, DomainName, RelayName};
    use nervix_primitives::time::{sleep, timeout};

    use super::*;
    use crate::{RelayMessagePosition, RelayPayloadRoute};

    fn payload(sender: &ClusterNodeName, sequence: u64) -> RelayPayload {
        RelayPayload {
            ack_timing: nervix_models::RemoteAckTiming::default(),
            decoded_bytes: 0,
            delivery: RelayDelivery {
                channel_incarnation: [73; 16],
                sequence,
            },
            route: RelayPayloadRoute::Routed(RelayMessagePosition::new([1; 16], 0)),
            domain: DomainName::parse("interrupted").expect("valid domain"),
            relay: RelayName::parse("records").expect("valid relay"),
            unit: nervix_models::Unit::SINGLE,
            key: nervix_models::RemoteBranchKey::Unparametrized,
            batch_ipc: Executor::default()
                .try_charge_owned(MemoryClass::Relay, vec![7; 8])
                .expect("body fits the fixture budget"),
            metadata: Vec::new(),
            acks: Vec::new(),
            admission: Some(RemoteAckRegistration {
                ack_id: sequence + 1,
                registrar: ClusterNodeIdentity::new(sender.clone(), ClusterNodeIncarnation::new(1)),
            }),
        }
    }

    /// A short body after a grant leaves a known unadmitted position. A new position can carry the
    /// same batch once; repeating the broken position cannot make the receiver take it twice.
    async fn interrupted_body_can_be_replaced_at_the_next_position(reset: bool) {
        let mut pair = crate::tests::connected_transports().await;
        let sender = pair.transport_a.node_id().clone();
        let first = payload(&sender, 0);
        let state = &pair.transport_a.inner;
        let relay = state
            .lease(
                &pair.node_b,
                PoolClass::Relay,
                RequestSubquota::Shared,
                None,
            )
            .await
            .expect("relay connection");
        let management = state
            .lease(
                &pair.node_b,
                PoolClass::Management,
                RequestSubquota::Admission,
                None,
            )
            .await
            .expect("management connection");
        let request = RelayGrantRequest {
            sender_epoch: state.process_epoch,
            delivery: first.delivery,
            body_bytes: 8,
            metadata: wire::RelayMetadata::from_payload(&first),
        };
        let encoded = wire::encode_rkyv(
            &state.executor,
            MemoryClass::Relay,
            state.executor.limits().relay_encoded_bytes.as_u64(),
            request,
        )
        .await
        .expect("grant request encodes");
        let answer = management
            .request_raw(
                state,
                RawRequest {
                    path: RELAY_GRANT_PATH,
                    body: Some(encoded),
                    response_class: PoolClass::Management,
                    response_limit: state.executor.limits().management_event_bytes.as_u64(),
                    deadline: None,
                    headers: &[(GRANT_WAIT_HEADER, "1000000000")],
                },
            )
            .await
            .expect("receiver grants the first position");
        let grant = wire::decode_rkyv_within::<RelayGrantResponse>(
            &state.executor,
            answer.bytes,
            answer.decoding,
        )
        .await
        .expect("grant response decodes")
        .into_value();
        let RelayGrantDisposition::SendBody { grant_id } = grant.disposition else {
            panic!("the first position gets a body grant");
        };

        let path = format!("{RELAY_PATH_PREFIX}{grant_id}");
        let request = Request::builder()
            .method(Method::POST)
            .version(Version::HTTP_2)
            .uri(format!("https://localhost{path}"))
            .header(http::header::CONTENT_LENGTH, 8)
            .header("x-nervix-sender-epoch", state.process_epoch)
            .header("x-nervix-receiver-epoch", grant.receiver_epoch)
            .body(())
            .expect("body request is valid");
        let mut send = relay
            .connection
            .sender
            .clone()
            .ready()
            .await
            .expect("relay stream is ready");
        let (_response, mut body) = send
            .send_request(request, false)
            .expect("body stream starts");
        body.send_data(Bytes::from_static(&[7]), !reset)
            .expect("one byte leaves before the short body ends");
        if reset {
            body.send_reset(Reason::CANCEL);
        }

        let status = timeout(Duration::from_secs(10), async {
            loop {
                let status = pair
                    .transport_a
                    .relay_admission_status(&pair.node_b, first.delivery, first.ack_timing)
                    .await
                    .expect("the live receiver answers the status");
                if status.is_terminal() {
                    break status;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the short body resolves the attempt");
        assert_eq!(status, RelayAdmissionStatus::BodyInterrupted);

        let progress = RelaySendProgress::default();
        let next = payload(&sender, 1);
        let question = pair
            .transport_a
            .relay_question_charged(&next)
            .await
            .expect("an idle relay budget writes the question");
        pair.transport_a
            .send_relay(&pair.node_b, next.clone(), &question, &progress)
            .await
            .expect("the following position can take the batch");
        let received = timeout(Duration::from_secs(10), pair.incoming_b.recv())
            .await
            .expect("replacement body reaches the receiver")
            .expect("receiver remains connected");
        let Envelope::RelayPayload(replacement) = received.envelope else {
            panic!("a relay batch reaches the receiver");
        };
        assert_eq!(replacement.delivery, next.delivery);
        assert_eq!(
            received
                .relay_admission
                .expect("replacement retains its admission")
                .admit(),
            RelayAdmissionDecision::Admitted
        );
        assert!(
            pair.incoming_b.try_recv().is_err(),
            "replacement arrives once"
        );

        pair.transport_a
            .shutdown(crate::test_teardown_ceiling())
            .await;
        pair.transport_b
            .shutdown(crate::test_teardown_ceiling())
            .await;
    }

    #[nervix_primitives::test]
    async fn reset_body_can_be_replaced_at_the_next_position() {
        interrupted_body_can_be_replaced_at_the_next_position(true).await;
    }

    #[nervix_primitives::test]
    async fn short_body_can_be_replaced_at_the_next_position() {
        interrupted_body_can_be_replaced_at_the_next_position(false).await;
    }
}
