//! The `NATS STREAM` emitter: JetStream publication through one named stream.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The plan it opens from, the JetStream context whose requests and acknowledgements
//!   each wait at most `ACK TIMEOUT` and which keeps at most the ACK window's publishes in flight,
//!   looking the stream up when the host verifies the entity, without ever creating it, and again
//!   after an answer that its setup prevents every message, publication with the expected-stream
//!   header and a record's `MESSAGE ID`, what each JetStream answer and each refusal notice of the
//!   server means by the outcomes the entity declares, the JetStream error code an answer carries,
//!   and `PubAck` outcomes.
//! - **Depends on.** The connector contract's record emitter, host handle, entity verification,
//!   retry pacing and confirmation window; the `subject` module's emitter connection, which
//!   prepares the client's options through the node's bounded executor and reconnects after the
//!   delay the emitter's `RETRY POLICY` sets; the crate's reading of its server's refusals;
//!   vocabulary names, external codes and declared outcomes; `error-stack`; the primitives
//!   boundary's instants, selection and cooperative budget; and `async-nats`' JetStream API.
//! - **Must not know.** Runtime batches, relays, branches, schedules, registry state, or another
//!   connector implementation.
//!
//! # A stream the emitter cannot publish to is its setup's
//!
//! The emitter's stream and subject are the same for every message. An answer that says the
//! stream does not exist, that no stream captures the subject, or that another stream captures it
//! therefore holds for every message, and the emitter's own setup prevents them all: it is a
//! misconfiguration, which leaves every unanswered message pending and makes the emitter look its
//! stream up again before it publishes more. A message larger than its stream's maximum message
//! size, or than the server's `max_payload`, is rejected alone.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the engines boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "the host supplies a validated connector plan")
)]
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        executor,
        cancellation,
        reason = "the NATS stream emitter runs its client's credential work and the look at its \
                  refused TLS files on its node's bounded executor, and stops its instance on a \
                  receive-limit failure"
    )
)]

use std::{
    error::Error as _,
    future::{Future, IntoFuture as _},
    pin::Pin,
};

use async_nats::{
    Client as NatsClient, Subject,
    jetstream::{
        Context as NatsJetStream, Error as NatsJetStreamError, ErrorCode,
        context::{
            GetStreamError, GetStreamErrorKind, PublishAckFuture,
            PublishError as JetStreamPublishError, PublishErrorKind,
        },
        message::PublishMessage,
        publish::PublishAck,
    },
};
use async_trait::async_trait;
use error_stack::Report;
use nervix_connector::{
    AckConfirmation, BrokerAnswer, BrokerVerdict, ConfirmationWindow, EmitterFinish,
    EmitterFinishResult, EmitterHost, EmitterLifecycle, EmitterRecord, EmitterRecordId,
    EmitterStartResult, EmitterWriteError, EntityVerification, EntityVerificationError,
    MissingExternalEntity, ParsedRetryPolicy, PerRecordOutcome, RecordEmitter,
    RejectedEmitterMember,
};
use nervix_models::{
    ClientConfigEntry, ConnectorKind, ConnectorOutcome, EmitterEntityCapabilities,
    ExternalErrorCode, ExternalResponseCode, NATS_MAX_PAYLOAD_EXCEEDED, NATS_NO_RESPONDERS,
    NATS_STREAM_EMITTER_CODES, NatsPublishSubjectName, NatsStreamName,
};
use nervix_primitives::time::Instant;
use thiserror::Error;

use super::STREAM_ENTITY;
use crate::{
    answer::{NatsAnswer, NatsRefusalWatch, NatsRefusals},
    client::NatsClientOptions,
    subject::NatsSubjectEmitter,
};

/// A stream emitter's client configuration, destination and bounded confirmation policy.
pub struct NatsStreamEmitterConfig {
    pub config: Vec<ClientConfigEntry>,
    pub stream: NatsStreamName,
    pub subject: NatsPublishSubjectName,
    pub confirmation: AckConfirmation,
    pub retry_policy: ParsedRetryPolicy,
}

/// The step in which a JetStream publish failed, with the answer or driver error beneath it.
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "a JetStream write failure leaves records pending and distinguishes refused \
                  setup from a retryable handover or confirmation failure"
    )
)]
#[derive(Debug, Clone, PartialEq, Eq, Error)]
enum NatsStreamPublishError {
    /// The server answered that no stream captures the subject, that another stream than the
    /// emitter's does, or that the emitter's stream does not exist. Its answer is beneath.
    #[error(
        "{connector} stream '{stream}' does not take what is published to subject '{subject}'",
        connector = ConnectorKind::Nats
    )]
    NotTaken { stream: String, subject: String },
    /// The server refused the publish, or the subscription its answers arrive on. Its notice is
    /// beneath.
    #[error("the {connector} server refused the JetStream publish", connector = ConnectorKind::Nats)]
    Refused,
    #[error("{connector} JetStream client did not take the record", connector = ConnectorKind::Nats)]
    HandOver,
    #[error("{connector} JetStream publish failed", connector = ConnectorKind::Nats)]
    Confirmation,
}

/// One open JetStream publisher.
pub struct NatsStreamEmitter {
    /// The options a resume connects with while the emitter has no connection.
    options: NatsClientOptions,
    /// The open connection, once a resume made one.
    connection: Option<StreamConnection>,
    stream: NatsStreamName,
    subject: Subject,
    confirmation: AckConfirmation,
    /// The server's refusal of a publish, a lookup or the subscription answers arrive on, which it
    /// states only in a notice of its own.
    refusals: NatsRefusalWatch,
}

/// The emitter's open connection, and whether its stream was found since it was last needed.
struct StreamConnection {
    /// The client, kept alive for its connection.
    _client: NatsClient,
    context: NatsJetStream,
    lookup: StreamLookup,
}

/// Whether the emitter's stream was found since the emitter last needed to look it up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StreamLookup {
    /// Nothing is published until the host's verification finds the stream.
    Unverified,
    Verified,
}

/// What JetStream's answer means for the record it answers, by the outcomes the emitter declares.
enum JetStreamOutcome {
    /// The record is refused for good, and alone.
    Rejected,
    /// The emitter's setup prevents every message, so the emitter looks its stream up again.
    Misconfigured,
    /// The record may be taken by a later attempt.
    Transient,
}

/// JetStream's answer for one record, resolved by its PubAck, a publish failure or the server's
/// refusal.
type NatsAnswerFuture = Pin<Box<dyn Future<Output = BrokerAnswer> + Send>>;

impl NatsStreamEmitter {
    pub const KIND: nervix_models::EmitterEntityKind =
        nervix_models::EmitterEntityKind::Nats(nervix_models::NatsEmitterEntity::Stream);

    async fn prepare(
        config: NatsStreamEmitterConfig,
        host: EmitterHost,
    ) -> EmitterStartResult<Self> {
        let (refusals, refused) =
            NatsRefusals::channel(EmitterEntityCapabilities::external_outcomes_of(Self::KIND));
        let prepared = NatsSubjectEmitter::prepare_client(
            &host.executor(),
            &config.config,
            config.retry_policy,
            refusals,
            host.client_receive_stop(),
        )
        .await?;
        Ok(Self {
            options: prepared,
            connection: None,
            stream: config.stream,
            subject: Subject::from(config.subject.as_str().to_owned()),
            confirmation: config.confirmation,
            refusals: refused,
        })
    }

    fn context(client: &NatsClient, confirmation: AckConfirmation) -> NatsJetStream {
        async_nats::jetstream::ContextBuilder::new()
            .timeout(confirmation.timeout)
            .ack_timeout(confirmation.timeout)
            .max_ack_inflight(confirmation.max_in_flight.get())
            .backpressure_on_inflight(true)
            .build(client.clone())
    }

    /// Waits for JetStream's answer to the record `pending` stands for, or for the server's
    /// refusal of the publish, which it states only in a notice of its own.
    async fn await_answer(
        pending: PublishAckFuture,
        mut refused: NatsRefusalWatch,
        destination: PublishedTo,
    ) -> BrokerAnswer {
        nervix_primitives::select! {
            biased;
            answered = pending.into_future() => Self::broker_answer(answered, &destination),
            refusal = refused.next() => Err(Self::refused(refusal)),
        }
    }

    fn broker_answer(
        acknowledgement: Result<PublishAck, JetStreamPublishError>,
        destination: &PublishedTo,
    ) -> BrokerAnswer {
        let error = match acknowledgement {
            Ok(_ack) => return Ok(BrokerVerdict::Confirmed),
            Err(error) => error,
        };
        match Self::outcome_of(&error) {
            JetStreamOutcome::Rejected => Ok(Self::rejection_verdict(&error)),
            JetStreamOutcome::Misconfigured => Err(destination.not_taken(error)),
            JetStreamOutcome::Transient => {
                let code = Self::jetstream_code(&error);
                let failed =
                    Report::new(error).change_context(NatsStreamPublishError::Confirmation);
                let description = format!("{failed:#}");
                let mut failure = failed.change_context(EmitterWriteError::Publish {
                    connector: ConnectorKind::Nats.keyword(),
                });
                if let Some(code) = code {
                    failure = failure.attach(code);
                }
                Err(failure.attach_printable(description))
            }
        }
    }

    fn refused_hand_over(error: JetStreamPublishError) -> Report<EmitterWriteError> {
        let failed = Report::new(error).change_context(NatsStreamPublishError::HandOver);
        let description = format!("{failed:#}");
        failed
            .change_context(EmitterWriteError::Publish {
                connector: ConnectorKind::Nats.keyword(),
            })
            .attach_printable(description)
    }

    /// The failure of a publish the server refused in `refusal`: a misconfiguration, which leaves
    /// every unanswered record pending.
    fn refused(refusal: NatsAnswer) -> Report<EmitterWriteError> {
        let description = refusal.to_string();
        Report::new(refusal)
            .change_context(NatsStreamPublishError::Refused)
            .change_context(EmitterWriteError::Misconfigured {
                connector: ConnectorKind::Nats.keyword(),
            })
            .attach_printable(description)
    }

    /// The JetStream error code the server answered `error` with, as `error.external_code` holds
    /// it, such as `10060`, where the server's answer carried one. A publish no stream answered,
    /// or one the client refused itself, has none.
    fn jetstream_code(error: &JetStreamPublishError) -> Option<ExternalErrorCode> {
        let ErrorCode(code) = Self::jetstream_error(error)?.error_code();
        ExternalErrorCode::new(code.to_string())
    }

    /// The JetStream error the server answered `error` with, where it answered with one.
    fn jetstream_error(error: &JetStreamPublishError) -> Option<&NatsJetStreamError> {
        let source = error.source()?;
        source.downcast_ref::<NatsJetStreamError>()
    }

    /// `error` as the emitter's outcomes name it: the client's refusal of a payload above the
    /// server's `max_payload`, a publish no stream answered, or the JetStream error code the server
    /// answered with. A failure no server answered, such as an elapsed `ACK TIMEOUT`, names
    /// nothing.
    fn answer_of(error: &JetStreamPublishError) -> Option<ExternalResponseCode<'static>> {
        match error.kind() {
            PublishErrorKind::MaxPayloadExceeded => {
                return Some(ExternalResponseCode::Code(NATS_MAX_PAYLOAD_EXCEEDED));
            }
            PublishErrorKind::StreamNotFound => {
                return Some(ExternalResponseCode::Code(NATS_NO_RESPONDERS));
            }
            PublishErrorKind::WrongLastMessageId
            | PublishErrorKind::WrongLastSequence
            | PublishErrorKind::TimedOut
            | PublishErrorKind::BrokenPipe
            | PublishErrorKind::MaxAckPending
            | PublishErrorKind::Other => {}
        }
        let ErrorCode(code) = Self::jetstream_error(error)?.error_code();
        // JetStream's codes are five decimal digits; one beyond `u32` names no declared answer.
        let code = u32::try_from(code).ok()?;
        Some(ExternalResponseCode::Number(code))
    }

    /// What `error` means for the record it answers, by the outcomes the emitter declares. An
    /// answer they do not name is transient.
    fn outcome_of(error: &JetStreamPublishError) -> JetStreamOutcome {
        let Some(answer) = Self::answer_of(error) else {
            return JetStreamOutcome::Transient;
        };
        match NATS_STREAM_EMITTER_CODES.outcome_of(answer) {
            Some(ConnectorOutcome::RecordRejection) => JetStreamOutcome::Rejected,
            Some(ConnectorOutcome::Misconfiguration) => JetStreamOutcome::Misconfigured,
            Some(ConnectorOutcome::Transient) | None => JetStreamOutcome::Transient,
        }
    }

    /// The verdict on a record the server or the client refused for good with `error`: a payload
    /// above the server's `max_payload` or its stream's maximum message size is over the
    /// destination's limit, and every other refusal is refused.
    fn rejection_verdict(error: &JetStreamPublishError) -> BrokerVerdict {
        let message = format!("{error:#}");
        let external_code = Self::jetstream_code(error);
        if Self::is_size_rejection(error) {
            BrokerVerdict::OverDestinationLimit {
                message,
                external_code,
            }
        } else {
            BrokerVerdict::Rejected {
                message,
                external_code,
            }
        }
    }

    /// Whether `error` refuses a payload larger than the destination takes: above the
    /// `max_payload` the server announced, which the client checks before it writes the message, or
    /// above the stream's maximum message size, which the server answers with its error code.
    fn is_size_rejection(error: &JetStreamPublishError) -> bool {
        if let PublishErrorKind::MaxPayloadExceeded = error.kind() {
            return true;
        }
        let Some(cause) = Self::jetstream_error(error) else {
            return false;
        };
        cause.error_code() == ErrorCode::STREAM_MESSAGE_EXCEEDS_MAXIMUM
    }

    /// The stream as a lookup names what it did not find.
    fn stream_entity(stream: &NatsStreamName) -> MissingExternalEntity {
        MissingExternalEntity {
            kind: STREAM_ENTITY,
            name: stream.as_str().to_owned(),
        }
    }

    /// What a failed lookup of `stream` means: the server's answer that it does not exist, or a
    /// lookup that learned nothing.
    fn lookup_failure(
        stream: &NatsStreamName,
        error: GetStreamError,
    ) -> Report<EntityVerificationError> {
        let missing = match error.kind() {
            GetStreamErrorKind::JetStream(cause) => {
                cause.error_code() == ErrorCode::STREAM_NOT_FOUND
            }
            GetStreamErrorKind::EmptyName
            | GetStreamErrorKind::Request
            | GetStreamErrorKind::InvalidStreamName => false,
        };
        let entity = Self::stream_entity(stream);
        if missing {
            return Report::new(error).change_context(EntityVerificationError::Missing(entity));
        }
        let MissingExternalEntity { kind, name } = entity;
        Report::new(error).change_context(EntityVerificationError::Unavailable { kind, name })
    }

    /// Whether the emitter's connection is open and its stream found, so it can publish.
    fn verified_context(&self) -> Option<&NatsJetStream> {
        let connection = self.connection.as_ref()?;
        match connection.lookup {
            StreamLookup::Verified => Some(&connection.context),
            StreamLookup::Unverified => None,
        }
    }

    /// Makes the emitter look its stream up again before it publishes more, after an answer that
    /// says its setup prevents every message.
    fn forget_lookup(&mut self) {
        if let Some(connection) = &mut self.connection {
            connection.lookup = StreamLookup::Unverified;
        }
    }
}

/// The stream and subject one publish goes to, as a refusal names them.
#[derive(Clone)]
struct PublishedTo {
    stream: String,
    subject: String,
}

impl PublishedTo {
    /// The failure of a publish JetStream answered with `error`, which the emitter's setup causes:
    /// a misconfiguration that keeps the answer, and its code where it has one.
    fn not_taken(&self, error: JetStreamPublishError) -> Report<EmitterWriteError> {
        let code = NatsStreamEmitter::jetstream_code(&error);
        let not_taken = Report::new(error).change_context(NatsStreamPublishError::NotTaken {
            stream: self.stream.clone(),
            subject: self.subject.clone(),
        });
        // An emitter shows the message it attached, which names the stream, the subject and the
        // server's answer.
        let description = format!("{not_taken:#}");
        let mut failure = not_taken.change_context(EmitterWriteError::Misconfigured {
            connector: ConnectorKind::Nats.keyword(),
        });
        if let Some(code) = code {
            failure = failure.attach(code);
        }
        failure.attach_printable(description)
    }
}

#[async_trait]
impl EmitterLifecycle for NatsStreamEmitter {
    fn kind(&self) -> nervix_models::EmitterEntityKind {
        Self::KIND
    }

    /// The host connects and looks the stream up before the emitter publishes: whenever it has no
    /// connection, and again after an answer that its setup prevents every message.
    fn needs_resume(&mut self) -> bool {
        self.verified_context().is_none()
    }

    fn resume(
        &mut self,
    ) -> nervix_connector::EmitterLifecycleStep<'_, nervix_connector::EmitterResume> {
        if self.connection.is_some() {
            return nervix_connector::EmitterLifecycleStep::ready(Ok(
                nervix_connector::EmitterResume::Ready,
            ));
        }
        nervix_connector::EmitterLifecycleStep::run(async move {
            let connected = NatsSubjectEmitter::connect_client(&self.options).await;
            let client = match connected {
                Ok(client) => client,
                Err(error) => return Err(NatsSubjectEmitter::resume_failure(error)),
            };
            let context = Self::context(&client, self.confirmation);
            self.connection = Some(StreamConnection {
                _client: client,
                context,
                lookup: StreamLookup::Unverified,
            });
            Ok(nervix_connector::EmitterResume::Ready)
        })
    }

    /// Looks the stream up through the connection, once after each connection and after each
    /// answer that the emitter's setup prevents every message. The server answers a lookup the
    /// client's user may not make with nothing but its notice, which ends the lookup as refused.
    fn verify_entity(&mut self) -> Option<EntityVerification<'_>> {
        let StreamConnection {
            context,
            lookup: lookup @ StreamLookup::Unverified,
            ..
        } = self.connection.as_mut()?
        else {
            return None;
        };
        let stream = &self.stream;
        let refused = &mut self.refusals;
        Some(Box::pin(async move {
            let answered = nervix_primitives::select! {
                biased;
                answered = context.get_stream(stream.as_str()) => answered,
                refusal = refused.next() => {
                    let refused = NatsAnswer::refused_lookup(Self::stream_entity(stream));
                    return Err(Report::new(refusal).change_context(refused));
                }
            };
            match answered {
                Ok(_stream) => {
                    *lookup = StreamLookup::Verified;
                    Ok(())
                }
                Err(error) => Err(Self::lookup_failure(stream, error)),
            }
        }))
    }

    async fn finish(&mut self, _deadline: Instant) -> EmitterFinishResult {
        Ok(EmitterFinish::NothingHeld)
    }
}

#[async_trait]
impl RecordEmitter for NatsStreamEmitter {
    async fn publish(&mut self, records: Vec<EmitterRecord>) -> PerRecordOutcome<EmitterRecordId> {
        // A refusal the server sent since the last publish holds for this one too: the emitter
        // publishes nothing, and looks its stream up again first.
        if let Some(refusal) = self.refusals.take() {
            self.forget_lookup();
            let mut outcome = PerRecordOutcome::with_capacity(records.len());
            outcome.fail(Self::refused(refusal));
            return outcome;
        }
        let outcome = self.publish_verified(records).await;
        if let Some(failure) = outcome.infrastructure_error()
            && failure.current_context().outcome() == ConnectorOutcome::Misconfiguration
        {
            // Each record's view of the refusals read the one that ended this publish, where one
            // did, and the failure reports it. The emitter's own view reads it too, so the lookup
            // that comes next asks the server again rather than ending on it.
            self.refusals.mark_read();
            self.forget_lookup();
        }
        outcome
    }
}

impl NatsStreamEmitter {
    /// Publishes `records` to the stream the host's verification found, through the confirmation
    /// window, and answers for each of them.
    async fn publish_verified(
        &self,
        records: Vec<EmitterRecord>,
    ) -> PerRecordOutcome<EmitterRecordId> {
        let Some(context) = self.verified_context() else {
            let mut outcome = PerRecordOutcome::with_capacity(records.len());
            outcome.fail(Report::new(EmitterWriteError::NotInitialized {
                connector: ConnectorKind::Nats.keyword(),
            }));
            return outcome;
        };
        let destination = PublishedTo {
            stream: self.stream.as_str().to_owned(),
            subject: self.subject.as_str().to_owned(),
        };
        let mut window: ConfirmationWindow<NatsAnswerFuture> = ConfirmationWindow::new(
            ConnectorKind::Nats.keyword(),
            self.confirmation,
            records.len(),
        );
        for record in records {
            nervix_primitives::task::consume_budget().await;
            let record_id = record.id;
            let occurred_at = record.occurred_at;
            let headers = async_nats::HeaderMap::from_ordered_with_stream(
                record.headers,
                record.envelope.message_id,
                self.stream.as_str().to_owned(),
            );
            let message = PublishMessage::build()
                .payload(record.payload.into())
                .headers(headers);
            let handed_over = context.send_publish(self.subject.clone(), message).await;
            let pending = match handed_over {
                Ok(pending) => pending,
                Err(error) => match Self::outcome_of(&error) {
                    JetStreamOutcome::Rejected => {
                        let message = format!("{error:#}");
                        let code = Self::jetstream_code(&error);
                        window.reject(if Self::is_size_rejection(&error) {
                            RejectedEmitterMember::over_destination_limit(
                                record_id,
                                occurred_at,
                                message,
                                code,
                            )
                        } else {
                            RejectedEmitterMember::external(record_id, occurred_at, message, code)
                        });
                        continue;
                    }
                    JetStreamOutcome::Misconfigured => {
                        return window.fail(destination.not_taken(error));
                    }
                    JetStreamOutcome::Transient => {
                        return window.fail(Self::refused_hand_over(error));
                    }
                },
            };
            let answer: NatsAnswerFuture = Box::pin(Self::await_answer(
                pending,
                self.refusals.fork(),
                destination.clone(),
            ));
            if let Err(failure) = window.admit(record_id, occurred_at, answer).await {
                return window.fail(failure);
            }
        }
        window.finish().await
    }
}

impl nervix_connector::ConnectorDeclarations for NatsStreamEmitter {
    const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames =
        nervix_connector_nats_declarations::NatsDeclarations::DEFINED_NAMES;
}

impl nervix_connector::EmitterConnector for NatsStreamEmitter {
    const KIND: nervix_models::EmitterEntityKind = Self::KIND;
    type Plan = NatsStreamEmitterConfig;
    async fn open(plan: Self::Plan, host: EmitterHost) -> EmitterStartResult<Self> {
        Self::prepare(plan, host).await
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{num::NonZeroUsize, time::Duration};

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_connector::EmitterLifecycleError;
    use nervix_models::Timestamp;
    use nervix_primitives::time::timeout;
    use serde_json::json;

    use super::*;
    use crate::subject::scripted_server::{ScriptedConnection, ScriptedServer, close_client};

    const CONFIRMED: &str = r#"{"stream":"orders","seq":1}"#;
    /// How long a check waits for the emitter or the stand-in server to observe what the other
    /// did. It bounds a wait for an event that follows at once on a loopback connection, so only
    /// an emitter that never observes it reaches the bound.
    const OBSERVATION_BOUND: Duration = Duration::from_secs(30);
    /// The JetStream API subject the lookup of stream `orders` asks on.
    const LOOKUP_SUBJECT: &str = "$JS.API.STREAM.INFO.orders";

    fn retry_policy() -> ParsedRetryPolicy {
        ParsedRetryPolicy {
            backoff: Duration::from_millis(50),
            max_backoff: Duration::from_millis(200),
        }
    }

    fn confirmation(max_in_flight: usize) -> AckConfirmation {
        AckConfirmation {
            max_in_flight: NonZeroUsize::new(max_in_flight).expect("the window holds a record"),
            timeout: Duration::from_secs(5),
        }
    }

    /// An emitter of stream `orders` and subject `orders.created` that has not connected yet.
    async fn unconnected(addr: &str, max_in_flight: usize) -> NatsStreamEmitter {
        let config = [
            ClientConfigEntry {
                key: "addr".to_owned(),
                value: addr.to_owned(),
            },
            ClientConfigEntry {
                key: "max_message_size".into(),
                value: "1048576".into(),
            },
        ];
        let (refusals, refused) = NatsRefusals::channel(
            EmitterEntityCapabilities::external_outcomes_of(NatsStreamEmitter::KIND),
        );
        let prepared = NatsSubjectEmitter::prepare_client(
            &nervix_execution::Executor::default(),
            &config,
            retry_policy(),
            refusals,
            nervix_connector::ClientReceiveStop::default(),
        )
        .await
        .expect("the emitter prepares its client for the scripted server");
        NatsStreamEmitter {
            options: prepared,
            connection: None,
            stream: NatsStreamName::try_from("orders").expect("valid stream"),
            subject: Subject::from("orders.created"),
            confirmation: confirmation(max_in_flight),
            refusals: refused,
        }
    }

    /// An emitter connected to the server at `addr` whose stream was found, as the host leaves it
    /// once its verification succeeded.
    async fn emitter(addr: &str, max_in_flight: usize) -> NatsStreamEmitter {
        let mut emitter = unconnected(addr, max_in_flight).await;
        let client = NatsSubjectEmitter::connect_client(&emitter.options)
            .await
            .assured("the fixture connects");
        emitter.connection = Some(StreamConnection {
            context: NatsStreamEmitter::context(&client, emitter.confirmation),
            _client: client,
            lookup: StreamLookup::Verified,
        });
        emitter
    }

    /// What a nats-server 2.11 answers the lookup of stream `orders` that captures
    /// `orders.created`.
    fn stream_info() -> String {
        json!({
            "type": "io.nats.jetstream.api.v1.stream_info_response",
            "config": {
                "name": "orders",
                "subjects": ["orders.created"],
                "retention": "limits",
                "max_consumers": -1,
                "max_msgs": -1,
                "max_bytes": -1,
                "max_age": 0,
                "max_msgs_per_subject": -1,
                "max_msg_size": -1,
                "discard": "old",
                "storage": "file",
                "num_replicas": 1,
                "duplicate_window": 120_000_000_000_u64,
                "sealed": false,
                "deny_delete": false,
                "deny_purge": false,
                "allow_rollup_hdrs": false,
                "allow_direct": false,
                "mirror_direct": false,
            },
            "created": "2026-10-29T06:57:46.883687662Z",
            "state": {
                "messages": 0,
                "bytes": 0,
                "first_seq": 0,
                "first_ts": "0001-01-01T00:00:00Z",
                "last_seq": 0,
                "last_ts": "0001-01-01T00:00:00Z",
                "consumer_count": 0,
            },
            "ts": "2026-10-29T06:57:46.884728592Z",
        })
        .to_string()
    }

    /// A JetStream API error answer with `code` and `err_code`.
    fn jetstream_error(code: u64, err_code: u64, description: &str) -> String {
        json!({
            "type": "io.nats.jetstream.api.v1.stream_info_response",
            "error": {"code": code, "err_code": err_code, "description": description},
        })
        .to_string()
    }

    /// Connects `emitter` through the host's resume and answers the lookup its verification sends
    /// with `answer`, returning the verification's result and the connection.
    async fn verify(
        emitter: &mut NatsStreamEmitter,
        server: &ScriptedServer,
        answer: Option<&str>,
        notice: Option<&str>,
    ) -> (
        nervix_connector::EntityVerificationResult,
        ScriptedConnection,
    ) {
        let resumed = async {
            emitter.resume().await.assured("the emitter connects");
            emitter
                .verify_entity()
                .assured("a connected emitter looks its stream up")
                .await
        };
        let script = async {
            let mut connection = server.greet(1024 * 1024).await;
            let lookup = connection.expect_publish().await;
            assert_eq!(lookup.subject, LOOKUP_SUBJECT);
            if let Some(answer) = answer {
                connection.reply(&lookup, answer).await;
            }
            if let Some(notice) = notice {
                connection.refuse(notice).await;
            }
            connection
        };
        timeout(
            OBSERVATION_BOUND,
            futures_util::future::join(resumed, script),
        )
        .await
        .assured("the lookup ends within the bound")
    }

    fn record(index: usize, payload: &[u8], headers: &[(&str, &str)]) -> EmitterRecord {
        let headers = headers
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect();
        EmitterRecord::new(
            EmitterRecordId::new(index),
            None,
            payload.to_vec(),
            headers,
            Timestamp::from_unix_nanos(0),
        )
    }

    #[nervix_primitives::test]
    async fn publishes_expected_stream_and_message_id_before_accepting_pub_ack() {
        let server = ScriptedServer::start().await;
        let addr = server.addr();
        let script = nervix_primitives::task::spawn(async move {
            let mut connection = server.accept(1024 * 1024).await;
            let publish = connection.expect_publish().await;
            connection
                .reply(&publish, r#"{"stream":"orders","seq":1}"#)
                .await;
            (publish, connection)
        });
        let mut emitter = emitter(&addr, 1).await;
        let mut record = EmitterRecord::new(
            EmitterRecordId::new(0),
            None,
            b"event".to_vec(),
            vec![("trace".to_owned(), "a".to_owned())],
            Timestamp::from_unix_nanos(0),
        );
        record.envelope.message_id = Some("record-42".to_owned());
        let outcome = emitter.publish(vec![record]).await.into_parts();
        assert_eq!(outcome.delivered, vec![EmitterRecordId::new(0)]);
        assert!(outcome.rejected.is_empty());
        assert!(outcome.infrastructure_error.is_none());
        let (publish, _connection) = script.await.expect("the scripted server ran");
        assert_eq!(publish.subject, "orders.created");
        let message =
            String::from_utf8(publish.message).expect("NATS headers and payload are text");
        assert!(
            message.contains("Nats-Expected-Stream: orders"),
            "{message}"
        );
        assert!(message.contains("Nats-Msg-Id: record-42"), "{message}");
        assert!(message.contains("trace: a"), "{message}");
        assert!(message.ends_with("\r\n\r\nevent"), "{message}");
    }

    #[nervix_primitives::test]
    async fn settles_confirmed_records_and_rejects_an_oversized_payload() {
        let server = ScriptedServer::start().await;
        let addr = server.addr();
        let script = nervix_primitives::task::spawn(async move {
            let mut connection = server.accept(128).await;
            let plain = connection.expect_publish().await;
            let tagged = connection.expect_publish().await;
            connection.reply(&plain, CONFIRMED).await;
            connection.reply(&tagged, CONFIRMED).await;
            connection
        });
        let mut emitter = emitter(&addr, 8).await;
        let outcome = emitter
            .publish(vec![
                record(0, b"plain", &[]),
                record(1, &[b'x'; 256], &[]),
                record(2, b"tagged", &[("trace", "a")]),
            ])
            .await
            .into_parts();
        assert_eq!(
            outcome.delivered,
            vec![EmitterRecordId::new(0), EmitterRecordId::new(2)]
        );
        assert_eq!(
            outcome
                .rejected
                .iter()
                .map(|member| member.id)
                .collect::<Vec<_>>(),
            vec![EmitterRecordId::new(1)]
        );
        assert!(outcome.infrastructure_error.is_none());
        let _connection = script.await.expect("the scripted server ran");
    }

    #[nervix_primitives::test]
    async fn a_failed_pub_ack_preserves_every_other_answer_in_the_window() {
        let server = ScriptedServer::start().await;
        let addr = server.addr();
        let script = nervix_primitives::task::spawn(async move {
            let mut connection = server.accept(1024 * 1024).await;
            let mut publishes = Vec::new();
            for _ in 0..4 {
                publishes.push(connection.expect_publish().await);
            }
            for (index, reply) in [
                (0, CONFIRMED),
                (1, CONFIRMED),
                (3, CONFIRMED),
                (
                    2,
                    r#"{"error":{"code":500,"err_code":10049,"description":"stream store failed"}}"#,
                ),
            ] {
                connection.reply(&publishes[index], reply).await;
            }
            connection
        });
        let mut emitter = emitter(&addr, 8).await;
        let outcome = emitter
            .publish((0..4).map(|index| record(index, b"event", &[])).collect())
            .await
            .into_parts();
        assert_eq!(
            outcome.delivered,
            vec![
                EmitterRecordId::new(0),
                EmitterRecordId::new(1),
                EmitterRecordId::new(3)
            ]
        );
        assert!(outcome.rejected.is_empty());
        let failure = outcome
            .infrastructure_error
            .assured("the failed PubAck is reported");
        assert_eq!(
            failure.downcast_ref::<NatsStreamPublishError>(),
            Some(&NatsStreamPublishError::Confirmation)
        );
        let driver = failure
            .downcast_ref::<JetStreamPublishError>()
            .assured("the window keeps the driver's PubAck error");
        let answer = NatsStreamEmitter::jetstream_error(driver)
            .assured("the driver retained the server's answer");
        assert_eq!(answer.error_code(), ErrorCode(10049));
        let _connection = script.await.expect("the scripted server ran");
    }

    #[nervix_primitives::test]
    async fn a_jetstream_write_to_a_closed_client_reports_the_failed_handover() {
        let server = ScriptedServer::start().await;
        let addr = server.addr();
        let script = nervix_primitives::task::spawn(server.accept(1024 * 1024));
        let mut emitter = timeout(OBSERVATION_BOUND, emitter(&addr, 1))
            .await
            .assured("the emitter connects within the test bound");
        let _connection = script.await.assured("the server greeted the client");
        let client = emitter
            .verified_context()
            .assured("the fixture found its stream")
            .client();
        close_client(&client, OBSERVATION_BOUND).await;

        let outcome = timeout(
            OBSERVATION_BOUND,
            emitter.publish(vec![record(0, b"event", &[])]),
        )
        .await
        .assured("the closed client refuses the publish within the test bound")
        .into_parts();
        assert!(outcome.delivered.is_empty());
        assert!(outcome.rejected.is_empty());
        let failure = outcome
            .infrastructure_error
            .assured("the client refused the publish");
        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Publish {
                connector: ConnectorKind::Nats.keyword(),
            }
        );
        assert_eq!(
            failure.downcast_ref::<NatsStreamPublishError>(),
            Some(&NatsStreamPublishError::HandOver)
        );
        let driver = failure
            .downcast_ref::<JetStreamPublishError>()
            .assured("the failed handover retains the driver's publish error");
        assert_eq!(driver.kind(), PublishErrorKind::Other);
    }

    #[nervix_primitives::test]
    async fn a_sequential_window_stops_on_a_failed_pub_ack() {
        let server = ScriptedServer::start().await;
        let addr = server.addr();
        let script = nervix_primitives::task::spawn(async move {
            let mut connection = server.accept(1024 * 1024).await;
            let publish = connection.expect_publish().await;
            connection.reply(&publish, r#"{"error":{"code":500,"err_code":10049,"description":"stream store failed"}}"#).await;
            connection
        });
        let mut emitter = emitter(&addr, 1).await;
        let outcome = emitter
            .publish(vec![record(0, b"first", &[]), record(1, b"second", &[])])
            .await
            .into_parts();
        assert!(outcome.delivered.is_empty());
        assert!(outcome.rejected.is_empty());
        assert!(outcome.infrastructure_error.is_some());
        let _connection = script.await.expect("the scripted server ran");
    }

    /// The error code a misconfigured publish attaches for `GIVE UP AFTER`, where it attaches one.
    fn attached_code(failure: &Report<EmitterWriteError>) -> Option<ExternalErrorCode> {
        failure.downcast_ref::<ExternalErrorCode>().cloned()
    }

    fn destination() -> PublishedTo {
        PublishedTo {
            stream: "orders".to_owned(),
            subject: "orders.created".to_owned(),
        }
    }

    fn answered(err_code: u64, description: &str) -> JetStreamPublishError {
        let cause: NatsJetStreamError = serde_json::from_value(
            json!({"code": 400, "err_code": err_code, "description": description}),
        )
        .expect("the server's typed JetStream error");
        JetStreamPublishError::with_source(PublishErrorKind::Other, cause)
    }

    #[test]
    fn a_publish_no_stream_answered_is_the_setup_s_and_carries_no_code() {
        let error = JetStreamPublishError::new(PublishErrorKind::StreamNotFound);
        let Err(failure) = NatsStreamEmitter::broker_answer(Err(error), &destination()) else {
            panic!("no stream captures the subject, so no message of the emitter is taken");
        };
        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Misconfigured {
                connector: ConnectorKind::Nats.keyword()
            }
        );
        assert!(failure.contains::<NatsStreamPublishError>());
        assert_eq!(
            attached_code(&failure),
            None,
            "no stream answered the publish, so no JetStream error code names its refusal"
        );
        let shown = format!("{failure:#}");
        assert!(
            shown.contains(
                "NATS stream 'orders' does not take what is published to subject 'orders.created'"
            ),
            "{shown}"
        );
        assert!(
            shown.contains("no stream found for given subject"),
            "{shown}"
        );
    }

    #[test]
    fn another_stream_capturing_the_subject_is_the_setup_s_and_keeps_its_code() {
        let error = answered(10060, "expected stream does not match");
        let Err(failure) = NatsStreamEmitter::broker_answer(Err(error), &destination()) else {
            panic!("another stream captures the subject, so no message of the emitter is taken");
        };
        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Misconfigured {
                connector: ConnectorKind::Nats.keyword()
            }
        );
        assert_eq!(attached_code(&failure), ExternalErrorCode::new("10060"));
    }

    #[test]
    fn a_message_above_the_stream_s_maximum_is_over_the_destination_limit() {
        let error = answered(10054, "message size exceeds maximum allowed");
        let Ok(BrokerVerdict::OverDestinationLimit { external_code, .. }) =
            NatsStreamEmitter::broker_answer(Err(error), &destination())
        else {
            panic!("a message above the stream's maximum message size is rejected alone");
        };
        assert_eq!(external_code, ExternalErrorCode::new("10054"));
    }

    #[test]
    fn a_payload_above_max_payload_is_over_the_destination_limit() {
        let error = JetStreamPublishError::new(PublishErrorKind::MaxPayloadExceeded);
        let Ok(BrokerVerdict::OverDestinationLimit {
            message,
            external_code,
        }) = NatsStreamEmitter::broker_answer(Err(error), &destination())
        else {
            panic!("a payload above max_payload is over the destination's limit");
        };
        assert!(!message.contains("rejected record"), "{message}");
        assert_eq!(
            external_code, None,
            "the client refused the payload before any server answered it"
        );
    }

    #[test]
    fn an_answer_the_emitter_declares_nothing_for_is_transient() {
        for error in [
            answered(10077, "stream store failed"),
            JetStreamPublishError::new(PublishErrorKind::TimedOut),
            JetStreamPublishError::new(PublishErrorKind::BrokenPipe),
        ] {
            let Err(failure) = NatsStreamEmitter::broker_answer(Err(error), &destination()) else {
                panic!("an answer the emitter declares nothing for leaves its record pending");
            };
            assert_eq!(
                failure.current_context(),
                &EmitterWriteError::Publish {
                    connector: ConnectorKind::Nats.keyword()
                }
            );
        }
    }

    #[test]
    fn the_declared_codes_are_the_driver_s_jetstream_codes() {
        let codes = NATS_STREAM_EMITTER_CODES.outcomes;
        for (ErrorCode(code), outcome) in [
            (
                ErrorCode::STREAM_NOT_FOUND,
                ConnectorOutcome::Misconfiguration,
            ),
            (
                ErrorCode::STREAM_NOT_MATCH,
                ConnectorOutcome::Misconfiguration,
            ),
            (
                ErrorCode::STREAM_MESSAGE_EXCEEDS_MAXIMUM,
                ConnectorOutcome::RecordRejection,
            ),
        ] {
            let code = u32::try_from(code).assured("JetStream's codes are five decimal digits");
            assert_eq!(
                nervix_models::ExternalOutcomeDeclaration::outcome_of(
                    codes,
                    ExternalResponseCode::Number(code)
                ),
                Some(outcome)
            );
        }
    }

    /// The JetStream error codes a property draws most of its answers from: the codes the emitter
    /// declares, and codes it declares nothing for.
    const DRAWN_CODES: [u32; 8] = [10059, 10060, 10054, 10014, 10077, 10071, 10049, 10039];

    /// Printable text of at most `bytes.len()` characters, as a server describes an error.
    fn description(bytes: &[u8]) -> String {
        bytes
            .iter()
            .map(|byte| char::from(b' ' + byte % 95))
            .collect()
    }

    #[test]
    fn bolero_jetstream_answers_keep_their_code_and_the_outcome_the_emitter_declares() {
        bolero::check!()
            .with_type::<[u8; 24]>()
            .with_iterations(256)
            .for_each(|data| {
                let drawn = u32::from_le_bytes([data[1], data[2], data[3], data[4]]);
                let err_code = if data[0] & 1 == 0 {
                    DRAWN_CODES[usize::from(data[5]) % DRAWN_CODES.len()]
                } else {
                    drawn
                };
                let status = [400_u16, 404, 500, 503][usize::from(data[6]) % 4];
                let text = description(&data[7..]);
                // The server's JetStream error, read by the driver's own parser.
                let cause: NatsJetStreamError = serde_json::from_value(
                    json!({"code": status, "err_code": err_code, "description": text}),
                )
                .assured("every status and code reads as a JetStream error");
                let error = JetStreamPublishError::with_source(PublishErrorKind::Other, cause);
                let code = ExternalErrorCode::new(err_code.to_string());

                let answer = NatsStreamEmitter::broker_answer(Err(error), &destination());
                let declared =
                    NATS_STREAM_EMITTER_CODES.outcome_of(ExternalResponseCode::Number(err_code));
                match (declared, answer) {
                    (
                        Some(ConnectorOutcome::RecordRejection),
                        Ok(BrokerVerdict::OverDestinationLimit { external_code, .. }),
                    ) => {
                        assert_eq!(err_code, 10054, "only a size refusal is over the limit");
                        assert_eq!(external_code, code);
                    }
                    (Some(ConnectorOutcome::Misconfiguration), Err(failure)) => {
                        assert_eq!(
                            failure.current_context(),
                            &EmitterWriteError::Misconfigured {
                                connector: ConnectorKind::Nats.keyword()
                            }
                        );
                        assert_eq!(attached_code(&failure), code);
                    }
                    (None | Some(ConnectorOutcome::Transient), Err(failure)) => {
                        assert_eq!(
                            failure.current_context(),
                            &EmitterWriteError::Publish {
                                connector: ConnectorKind::Nats.keyword()
                            }
                        );
                        assert_eq!(attached_code(&failure), code);
                    }
                    (declared, answer) => {
                        panic!("{err_code} is declared {declared:?} but answered {answer:?}")
                    }
                }
            });
    }

    #[nervix_primitives::test]
    async fn the_stream_is_looked_up_before_anything_is_published() {
        let server = ScriptedServer::start().await;
        let mut emitter = unconnected(&server.addr(), 1).await;
        assert!(
            emitter.needs_resume(),
            "an unconnected emitter publishes nothing"
        );
        let (verified, _connection) =
            verify(&mut emitter, &server, Some(&stream_info()), None).await;
        verified.assured("the stream exists");
        assert!(!emitter.needs_resume(), "a found stream is published to");
        assert!(
            emitter.verify_entity().is_none(),
            "a found stream is not looked up again"
        );
    }

    #[nervix_primitives::test]
    async fn a_missing_stream_fails_the_lookup_by_name() {
        let server = ScriptedServer::start().await;
        let mut emitter = unconnected(&server.addr(), 1).await;
        let missing = jetstream_error(404, 10059, "stream not found");
        let (verified, _connection) = verify(&mut emitter, &server, Some(&missing), None).await;
        let error = verified.expect_err("a stream that does not exist fails the lookup");
        assert_eq!(
            error.current_context(),
            &EntityVerificationError::Missing(MissingExternalEntity {
                kind: "NATS stream",
                name: "orders".to_owned(),
            })
        );
        let driver = error
            .downcast_ref::<GetStreamError>()
            .assured("the lookup retained the driver's stream error");
        assert!(matches!(
            driver.kind(),
            GetStreamErrorKind::JetStream(answer) if answer.error_code() == ErrorCode::STREAM_NOT_FOUND
        ));
        assert!(
            emitter.needs_resume(),
            "nothing is published to a missing stream"
        );
    }

    #[nervix_primitives::test]
    async fn a_lookup_nothing_answers_leaves_the_stream_unverified_and_is_retried_as_transient() {
        let server = ScriptedServer::start().await;
        let mut emitter = unconnected(&server.addr(), 1).await;
        let verified = async {
            emitter.resume().await.assured("the emitter connects");
            emitter
                .verify_entity()
                .assured("a connected emitter looks its stream up")
                .await
        };
        let script = async {
            let mut connection = server.greet(1024 * 1024).await;
            let lookup = connection.expect_publish().await;
            assert_eq!(lookup.subject, LOOKUP_SUBJECT);
            // No JetStream takes the request, so the server answers that nothing responds to it.
            connection.reply_status(&lookup, 503).await;
            connection
        };
        let (verified, _connection) = timeout(
            OBSERVATION_BOUND,
            futures_util::future::join(verified, script),
        )
        .await
        .assured("the server's answer ends the lookup within the bound");
        let error = verified.expect_err("a lookup nothing answers learns nothing about the stream");
        assert_eq!(
            error.current_context(),
            &EntityVerificationError::Unavailable {
                kind: STREAM_ENTITY,
                name: "orders".to_owned(),
            }
        );
        assert_eq!(
            error.current_context().outcome(),
            ConnectorOutcome::Transient,
            "a lookup that learns nothing is no setup problem"
        );
        assert!(
            emitter.needs_resume(),
            "nothing is published to a stream the lookup did not find"
        );
    }

    #[nervix_primitives::test]
    async fn a_lookup_the_server_refuses_is_refused_access_to_the_stream() {
        let server = ScriptedServer::start().await;
        let mut emitter = unconnected(&server.addr(), 1).await;
        let notice = format!("Permissions Violation for Publish to \"{LOOKUP_SUBJECT}\"");
        let (verified, _connection) = verify(&mut emitter, &server, None, Some(&notice)).await;
        let error = verified.expect_err("a refused lookup learns nothing about the stream");
        assert_eq!(
            error.current_context(),
            &EntityVerificationError::Refused {
                kind: STREAM_ENTITY,
                name: "orders".to_owned(),
            }
        );
        assert_eq!(
            error.downcast_ref::<NatsAnswer>(),
            Some(&NatsAnswer::Refused { notice })
        );
        assert!(emitter.needs_resume());
    }

    #[nervix_primitives::test]
    async fn a_refused_login_fails_the_resume_as_the_setup_s() {
        let server = ScriptedServer::start().await;
        let mut emitter = unconnected(&server.addr(), 1).await;
        let (resumed, ()) = timeout(
            OBSERVATION_BOUND,
            futures_util::future::join(emitter.resume(), server.refuse_login()),
        )
        .await
        .assured("the refusal ends the resume within the bound");
        let error = resumed.expect_err("a refused login opens no connection");
        assert_eq!(
            error.current_context(),
            &EmitterLifecycleError::ResumeMisconfigured {
                connector: ConnectorKind::Nats.keyword()
            }
        );
        assert_eq!(
            error.downcast_ref::<NatsAnswer>(),
            Some(&NatsAnswer::LoginRefused)
        );
    }

    #[nervix_primitives::test]
    async fn an_answer_that_no_message_is_taken_makes_the_emitter_look_its_stream_up_again() {
        let server = ScriptedServer::start().await;
        let addr = server.addr();
        let script = nervix_primitives::task::spawn(async move {
            let mut connection = server.accept(1024 * 1024).await;
            let publish = connection.expect_publish().await;
            connection
                .reply(
                    &publish,
                    r#"{"error":{"code":400,"err_code":10060,"description":"expected stream does not match"}}"#,
                )
                .await;
            connection
        });
        let mut emitter = emitter(&addr, 1).await;
        let outcome = emitter.publish(vec![record(0, b"event", &[])]).await;
        let failure = outcome
            .infrastructure_error()
            .assured("another stream took the subject, so the record stays pending");
        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Misconfigured {
                connector: ConnectorKind::Nats.keyword()
            }
        );
        let outcome = outcome.into_parts();
        assert!(outcome.delivered.is_empty());
        assert!(outcome.rejected.is_empty());
        assert!(
            emitter.needs_resume(),
            "the emitter looks its stream up again before it publishes more"
        );
        let _connection = script.await.expect("the scripted server ran");
    }

    #[nervix_primitives::test]
    async fn a_refused_publish_holds_its_records_until_a_new_lookup_finds_the_stream() {
        let server = ScriptedServer::start().await;
        let addr = server.addr();
        let (published, observed) = nervix_primitives::sync::oneshot::channel();
        let script = nervix_primitives::task::spawn(async move {
            let mut connection = server.accept(1024 * 1024).await;
            let publish = connection.expect_publish().await;
            assert_eq!(publish.subject, "orders.created");
            connection
                .refuse("Permissions Violation for Publish to \"orders.created\"")
                .await;
            published
                .send(())
                .assured("the check waits for the publish");
            connection
        });
        let mut emitter = emitter(&addr, 1).await;
        let outcome = timeout(
            OBSERVATION_BOUND,
            emitter.publish(vec![record(0, b"event", &[])]),
        )
        .await
        .assured("the refusal ends the wait for the answer within the bound");
        observed.await.assured("the server read the publish");
        let failure = outcome
            .infrastructure_error()
            .assured("the server refused the publish, so the record stays pending");
        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Misconfigured {
                connector: ConnectorKind::Nats.keyword()
            }
        );
        assert!(failure.contains::<NatsAnswer>());
        let outcome = outcome.into_parts();
        assert!(outcome.delivered.is_empty());
        assert!(outcome.rejected.is_empty());
        assert!(
            emitter.needs_resume(),
            "the emitter looks its stream up again before it publishes more"
        );

        // The refusal that held the publish was the publish's: the lookup that follows asks the
        // server again and ends on its answer.
        let mut connection = script.await.expect("the scripted server ran");
        let verified = async {
            emitter
                .verify_entity()
                .assured("an emitter that forgot its lookup looks its stream up")
                .await
        };
        let answered = async {
            let lookup = connection.expect_publish().await;
            assert_eq!(lookup.subject, LOOKUP_SUBJECT);
            connection.reply(&lookup, &stream_info()).await;
        };
        let (verified, ()) = timeout(
            OBSERVATION_BOUND,
            futures_util::future::join(verified, answered),
        )
        .await
        .assured("the lookup ends within the bound");
        verified.assured("the lookup reads the server's answer, not the publish's refusal");
        assert!(
            !emitter.needs_resume(),
            "a stream found again is published to"
        );
    }
}
