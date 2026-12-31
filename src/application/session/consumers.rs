//! The native emitter consumers attached to one client session.
//!
//! Layer: edges.
//! - **Owns.** Consumer opens, the session's consumer windows, one read stream per attachment,
//!   application settlement, and detachment when the session or an attachment ends.
//! - **Depends on.** The committed emitter schedule, node-local delivery owner and session wire.
//! - **Must not know.** Arrow batch encoding, graph execution, or transport framing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use ahash::HashMap;
use nervix_client_wire::{
    CloseEmitterOutcome, CloseEmitterRequest, ConsumerId, EmitterBatchDecision,
    EmitterBatchReceived, EmitterCloseDisposition, EmitterOpenRefusal, EmitterOpened,
    EmitterSettlement, OpenEmitterDisposition, OpenEmitterOutcome, OpenEmitterRequest,
    ReadEmitterBatchOutcome, ReadEmitterBatchRequest, ReadEmitterDisposition, RefusedOpenAvailable,
    RefusedOpenKind, ReplyBody, RequestId, SettleEmitterBatchOutcome, SettleEmitterBatchRequest,
};
use nervix_interconnect::{ClientEndpoint, ClientEndpointEntity};
use nervix_models::{
    ClientEndpointContract, CreateEmitter, DomainStatus, EmitterEntity, FlushPolicy,
    MAX_CLIENT_CONSUMERS_PER_SESSION, SchemaField,
};
use nervix_primitives::sync::{
    Arc, StdArc, StdWeak,
    atomic::{AtomicBool, Ordering},
    blocking::Mutex,
    watch,
};
use tracing::debug;

use super::{
    QueuedReply, SessionShared,
    refused_opens::{EndpointRefusalCause, RefusalWatch, RegisteredOpen},
};
use crate::{
    application::client_consumers::{ConsumerDeliveries, ConsumerOpenFailure, ConsumerResponder},
    runtime::{ClientEmitterAnswer, ClientEmitterRefusal},
};

/// Why an open attached no consumer.
enum AttachFailure {
    /// The open was refused, with the reason and message its client receives and, for a refusal
    /// that can pass, what the session announces it after.
    Refused {
        refusal: EmitterOpenRefusal,
        message: String,
        /// Boxed, since a cause that names a link carries that link's subscription.
        cause: Option<Box<EndpointRefusalCause>>,
    },
    /// The session ended while the open waited for the node that executes the emitter to attach
    /// the consumer, which withdrew it. No consumer was attached, and no one is left to answer.
    SessionEnded,
}

impl AttachFailure {
    /// A refusal nothing announces: opening again cannot cure it, or nothing can say when it can.
    fn refused(refusal: EmitterOpenRefusal, message: &str) -> Self {
        Self::Refused {
            refusal,
            message: message.to_string(),
            cause: None,
        }
    }

    /// A refusal the session announces once `cause` has passed.
    fn passing(refusal: EmitterOpenRefusal, message: String, cause: EndpointRefusalCause) -> Self {
        Self::Refused {
            refusal,
            message,
            cause: Some(Box::new(cause)),
        }
    }
}

#[derive(Default)]
pub(super) struct SessionConsumers {
    state: StdArc<Mutex<ConsumerState>>,
}

#[derive(Default)]
struct ConsumerState {
    open: HashMap<ConsumerId, Arc<AttachedConsumer>>,
    held_count: usize,
    held_bytes: u64,
    /// Changes whenever a consumer returns the room it held of the session's limits.
    released: watch::Sender<()>,
}

struct AttachedConsumer {
    responder: ConsumerResponder,
    deliveries: ConsumerDeliveries,
    closed: AtomicBool,
    _capacity: ConsumerCapacityReservation,
}

impl Drop for AttachedConsumer {
    fn drop(&mut self) {
        self.responder.close();
    }
}

struct ConsumerCapacityReservation {
    state: StdWeak<Mutex<ConsumerState>>,
    bytes: u64,
}

impl Drop for ConsumerCapacityReservation {
    fn drop(&mut self) {
        if let Some(state) = self.state.upgrade() {
            let mut state = state.lock();
            state.held_count -= 1;
            state.held_bytes -= self.bytes;
            state.released.send_replace(());
        }
    }
}

impl SessionConsumers {
    /// Non-security BLAKE3: detects endpoint contract changes; authentication/admission are separate.
    fn endpoint_contract(
        &self,
        mut model: CreateEmitter,
        expected_fields: &[SchemaField],
    ) -> Result<ClientEndpointContract, (EmitterOpenRefusal, String)> {
        // A flush-only retuning keeps the endpoint; normalize that cadence before hashing the
        // construction, publishing and acknowledgement contract.
        model.flush_policy = FlushPolicy::Immediate;
        let canonical = model.to_canonical_plexus().map_err(|error| {
            (
                EmitterOpenRefusal::EndpointUnavailable,
                format!("emitter contract could not be rendered: {error:#}"),
            )
        })?;
        let fields = serde_json::to_vec(expected_fields).map_err(|error| {
            (
                EmitterOpenRefusal::EndpointUnavailable,
                format!("emitter output fields could not be fingerprinted: {error}"),
            )
        })?;
        let mut hasher = blake3::Hasher::new();
        hasher.update(canonical.as_bytes());
        hasher.update(&[0xff]);
        hasher.update(&fields);
        Ok(ClientEndpointContract::from_digest(
            *hasher.finalize().as_bytes(),
        ))
    }

    /// Subscribes to the consumers of the session returning their room. Subscribe before an open
    /// reserves room, so a release while it is judged wakes the wait.
    pub(super) fn subscribe_released(&self) -> watch::Receiver<()> {
        self.state.lock().released.subscribe()
    }

    fn reserve(
        &self,
        bytes: u64,
        maximum_bytes: u64,
    ) -> Result<ConsumerCapacityReservation, EmitterOpenRefusal> {
        let mut state = self.state.lock();
        if state.held_count >= MAX_CLIENT_CONSUMERS_PER_SESSION {
            return Err(EmitterOpenRefusal::TooManyConsumers);
        }
        if state
            .held_bytes
            .checked_add(bytes)
            .is_none_or(|total| total > maximum_bytes)
        {
            return Err(EmitterOpenRefusal::SessionCapacityExhausted);
        }
        state.held_count += 1;
        state.held_bytes += bytes;
        Ok(ConsumerCapacityReservation {
            state: StdArc::downgrade(&self.state),
            bytes,
        })
    }

    pub(super) async fn open(
        &self,
        shared: &Arc<SessionShared>,
        request_id: RequestId,
        open: OpenEmitterRequest,
        in_transaction: bool,
    ) {
        let consumer = ConsumerId::opened_by(request_id);
        let domain = open.domain.clone();
        let emitter = open.emitter.clone();
        // Every input a refusal's cause can read is subscribed to before the open is judged.
        let inputs = shared.endpoint_refusal_inputs(self.subscribe_released());
        let mut watch = None;
        let outcome = match self.attach(shared, consumer, open, in_transaction).await {
            Ok(opened) => {
                debug!(
                    domain = domain.as_str(),
                    emitter = emitter.as_str(),
                    %consumer,
                    "a consumer attached"
                );
                OpenEmitterOutcome {
                    disposition: OpenEmitterDisposition::Opened(Box::new(opened)),
                    message: "consumer attached".to_string(),
                }
            }
            Err(AttachFailure::Refused {
                refusal,
                message,
                cause,
            }) => {
                watch = match cause {
                    Some(cause) => {
                        let passed = Box::pin(inputs.passed(*cause, shared.service.clone()));
                        let available = RefusedOpenAvailable {
                            kind: RefusedOpenKind::Consumer,
                            request_id,
                        };
                        shared
                            .refused_opens
                            .register(RegisteredOpen::Consumer, available, passed)
                    }
                    None => None,
                };
                let recovery = RefusalWatch::recovery(watch.as_ref());
                debug!(
                    domain = domain.as_str(),
                    emitter = emitter.as_str(),
                    refusal = ?refusal,
                    ?recovery,
                    message = message.as_str(),
                    "a consumer open was refused"
                );
                OpenEmitterOutcome {
                    disposition: OpenEmitterDisposition::Refused { refusal, recovery },
                    message,
                }
            }
            Err(AttachFailure::SessionEnded) => {
                debug!(
                    domain = domain.as_str(),
                    emitter = emitter.as_str(),
                    %consumer,
                    "a consumer open was withdrawn: its session ended while it waited for the \
                     node that executes its emitter"
                );
                return;
            }
        };
        let announced = SessionShared::finish_refused(
            shared,
            request_id,
            ReplyBody::OpenEmitter(outcome),
            watch,
        )
        .await;
        if !matches!(announced, QueuedReply::Reply) {
            self.close_handle(consumer);
        }
    }

    async fn attach(
        &self,
        shared: &Arc<SessionShared>,
        consumer: ConsumerId,
        open: OpenEmitterRequest,
        in_transaction: bool,
    ) -> Result<EmitterOpened, AttachFailure> {
        let refuse = AttachFailure::refused;
        if in_transaction {
            return Err(refuse(
                EmitterOpenRefusal::InTransaction,
                "consumers are session scoped and cannot open in a transaction",
            ));
        }
        let service = &shared.service;
        let parameters = service.available_cluster_parameters().map_err(|error| {
            AttachFailure::passing(
                EmitterOpenRefusal::EndpointUnavailable,
                format!("{error:#}"),
                EndpointRefusalCause::NodeNotReady,
            )
        })?;
        let maximum_bytes = parameters.client_consumer_session_bytes();
        if !open.limits.is_within_bounds() || open.limits.bytes.get() > maximum_bytes {
            return Err(refuse(
                EmitterOpenRefusal::InvalidLimits,
                "consumer limits exceed the session maximum",
            ));
        }
        if !service.inner.runtime_admission.is_admitted() {
            return Err(AttachFailure::passing(
                EmitterOpenRefusal::EndpointUnavailable,
                "the serving node is catching up with committed domain state".to_string(),
                EndpointRefusalCause::NodeNotReady,
            ));
        }
        let Some(domain_state) = service.inner.consensus.current_domain(&open.domain).await else {
            return Err(refuse(
                EmitterOpenRefusal::DomainNotFound,
                "domain does not exist",
            ));
        };
        if matches!(domain_state.status, DomainStatus::Stopped) {
            return Err(refuse(
                EmitterOpenRefusal::DomainStopped,
                "domain is stopped",
            ));
        }
        let target = service
            .emitter_target_from_schedule(&open.domain, &open.emitter)
            .await
            .map_err(|error| {
                AttachFailure::passing(
                    EmitterOpenRefusal::EndpointUnavailable,
                    format!("emitter target could not be inspected: {error:#}"),
                    EndpointRefusalCause::Schedule,
                )
            })?;
        let Some((model, scheduled)) = target else {
            return Err(refuse(
                EmitterOpenRefusal::EmitterNotFound,
                "emitter is not scheduled",
            ));
        };
        if !matches!(model.connector.as_ref(), EmitterEntity::Client(_)) {
            return Err(refuse(
                EmitterOpenRefusal::NotClientEmitter,
                "emitter has an external emitter",
            ));
        }
        let Some(owner) = scheduled.placed().execution_node().cloned() else {
            return Err(AttachFailure::passing(
                EmitterOpenRefusal::EndpointUnavailable,
                "emitter has no execution owner".to_string(),
                EndpointRefusalCause::Schedule,
            ));
        };
        let contract = self
            .endpoint_contract(model, &open.expected_fields)
            .map_err(|(refusal, message)| {
                AttachFailure::passing(refusal, message, EndpointRefusalCause::Schedule)
            })?;
        let capacity = self
            .reserve(open.limits.bytes.get(), maximum_bytes)
            .map_err(|why| {
                AttachFailure::passing(
                    why,
                    "session consumer budget is full".to_string(),
                    EndpointRefusalCause::SessionCapacity,
                )
            })?;
        let attached = service
            .inner
            .client_consumers
            .open(
                &owner,
                open.domain.clone(),
                open.emitter.clone(),
                open.expected_fields.clone(),
                open.limits,
                shared.ended(),
            )
            .await;
        let endpoint = ClientEndpoint {
            domain: open.domain.clone(),
            entity: ClientEndpointEntity::Emitter(open.emitter.clone()),
        };
        let attached = match attached {
            Ok(value) => value,
            Err(ConsumerOpenFailure::Refused(EmitterOpenRefusal::EndpointUnavailable)) => {
                return Err(AttachFailure::passing(
                    EmitterOpenRefusal::EndpointUnavailable,
                    format!("emitter is not running on node '{owner}' right now"),
                    EndpointRefusalCause::EndpointNotExecuting { owner, endpoint },
                ));
            }
            Err(ConsumerOpenFailure::Refused(why)) => {
                return Err(refuse(why, "consumer could not attach to this emitter"));
            }
            Err(ConsumerOpenFailure::LinkEnded(link)) => {
                return Err(AttachFailure::passing(
                    EmitterOpenRefusal::EndpointUnavailable,
                    format!(
                        "the stream to node '{owner}', which runs the emitter, ended before it \
                         answered"
                    ),
                    EndpointRefusalCause::LinkFailed {
                        owner,
                        endpoint,
                        link,
                    },
                ));
            }
            Err(ConsumerOpenFailure::Unanswered) => {
                return Err(AttachFailure::passing(
                    EmitterOpenRefusal::EndpointUnavailable,
                    format!(
                        "node '{owner}', which runs the emitter, did not answer the open in time"
                    ),
                    EndpointRefusalCause::EndpointNotExecuting { owner, endpoint },
                ));
            }
            Err(ConsumerOpenFailure::SessionEnded) => return Err(AttachFailure::SessionEnded),
        };
        let crate::application::client_consumers::OpenedConsumerRoute {
            description,
            responder,
            deliveries,
        } = attached;
        let handle = Arc::new(AttachedConsumer {
            responder,
            deliveries,
            closed: AtomicBool::new(false),
            _capacity: capacity,
        });
        let replaced = self.state.lock().open.insert(consumer, handle);
        if let Some(previous) = replaced {
            previous.closed.store(true, Ordering::Release);
            previous.responder.close();
        }
        Ok(EmitterOpened {
            domain: open.domain,
            emitter: open.emitter,
            fields: description.fields,
            generation: domain_state.start_version,
            contract,
            window: description.window,
            ack_timeout: description.ack_timeout,
            retry_backoff: description.retry_backoff,
            retry_max_backoff: description.retry_max_backoff,
            granted: open.limits,
            max_batch_bytes: description.maximum_payload_bytes,
            max_batch_rows: description.maximum_payload_rows,
        })
    }

    fn handle(&self, id: ConsumerId) -> Option<Arc<AttachedConsumer>> {
        self.state.lock().open.get(&id).cloned()
    }

    fn close_handle(&self, id: ConsumerId) -> bool {
        let Some(handle) = self.state.lock().open.remove(&id) else {
            return false;
        };
        handle.closed.store(true, Ordering::Release);
        handle.responder.close();
        true
    }

    pub(super) fn close_all(&self) {
        let handles = std::mem::take(&mut self.state.lock().open);
        for handle in handles.into_values() {
            handle.closed.store(true, Ordering::Release);
            handle.responder.close();
        }
    }

    pub(super) async fn read(&self, request: ReadEmitterBatchRequest) -> ReadEmitterBatchOutcome {
        let Some(handle) = self.handle(request.consumer) else {
            return ReadEmitterBatchOutcome {
                disposition: ReadEmitterDisposition::Ended,
                message: "consumer is not open".to_string(),
            };
        };
        let received = handle.deliveries.next().await;
        if handle.closed.load(Ordering::Acquire) {
            return ReadEmitterBatchOutcome {
                disposition: ReadEmitterDisposition::Ended,
                message: "consumer was closed".to_string(),
            };
        }
        match received {
            Some(delivery) => ReadEmitterBatchOutcome {
                disposition: ReadEmitterDisposition::Batch(EmitterBatchReceived {
                    identity: delivery.identity,
                    reference: delivery.reference,
                    source_relay: delivery.source,
                    branch_fingerprint: delivery.branch_fingerprint,
                    batch: delivery.body,
                    members: delivery.members,
                    execution_now: delivery.execution_now,
                }),
                message: String::new(),
            },
            None => {
                debug!(
                    consumer = %request.consumer,
                    "a consumer read found its consumer ended"
                );
                self.close_handle(request.consumer);
                ReadEmitterBatchOutcome {
                    disposition: ReadEmitterDisposition::Ended,
                    message: "the consumer ended: its emitter endpoint ended, or it left a batch \
                              unanswered past the emitter's ACK TIMEOUT"
                        .to_string(),
                }
            }
        }
    }

    pub(super) async fn settle(
        &self,
        request: SettleEmitterBatchRequest,
    ) -> SettleEmitterBatchOutcome {
        let disposition = match self.handle(request.consumer) {
            None => EmitterSettlement::ConsumerEnded,
            Some(handle)
                if handle.closed.load(Ordering::Acquire) || handle.deliveries.has_ended() =>
            {
                EmitterSettlement::ConsumerEnded
            }
            Some(handle) => {
                let answer = match request.decision {
                    EmitterBatchDecision::Ack => ClientEmitterAnswer::Ack,
                    EmitterBatchDecision::Retry => ClientEmitterAnswer::Retry,
                    EmitterBatchDecision::Reject(reason) => ClientEmitterAnswer::Reject(reason),
                };
                match handle.responder.answer(request.reference, answer).await {
                    Ok(()) => EmitterSettlement::Confirmed,
                    Err(ClientEmitterRefusal::StaleReference) => EmitterSettlement::StaleReference,
                    Err(ClientEmitterRefusal::WrongConsumer) => EmitterSettlement::WrongConsumer,
                    Err(ClientEmitterRefusal::InvalidReason) => EmitterSettlement::InvalidReason,
                    Err(_) => EmitterSettlement::ConsumerEnded,
                }
            }
        };
        SettleEmitterBatchOutcome {
            disposition,
            message: String::new(),
        }
    }

    pub(super) fn close(&self, request: CloseEmitterRequest) -> CloseEmitterOutcome {
        let disposition = if self.close_handle(request.consumer) {
            EmitterCloseDisposition::Closed
        } else {
            EmitterCloseDisposition::NotOpen
        };
        CloseEmitterOutcome {
            disposition,
            message: String::new(),
        }
    }
}

#[cfg(test)]
mod tests;
