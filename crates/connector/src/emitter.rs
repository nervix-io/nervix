//! Emitter operations and host services shared by every connector that emits records.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The record, mapped-row, row request and HTTP request emitter traits, their lifecycle
//!   hooks, typed start and publish failures, the carriers one mapped-row write covers, the
//!   identities an emitter answers for — a record or request the host assigned, or a mapped row's ingestor
//!   position — the requests a row request emitter prepares from mapped rows and the parts it divides
//!   a refused one into, the outcome it answers with, and the opaque handles through which an emitter
//!   reports to its host or keeps host-owned acknowledgements alive.
//! - **Depends on.** Arrow batches, vocabulary values, `error-stack`, the node's resolver,
//!   bounded executor, outward TLS policy and pooled clients a host hands over, the primitive
//!   boundary's monotonic instant and cancellation token, and trait-object support.
//! - **Must not know.** Runtime batches, relays, branches, schedules, registry state, error-policy
//!   implementations, or any connector driver.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{
    any::Any,
    future::{Future, Ready, ready},
    num::NonZeroUsize,
    path::PathBuf,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use arch_into::ArchInto as _;
use arrow_array::RecordBatch;
use async_trait::async_trait;
use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_dns::DnsResolver;
use nervix_execution::{Executor, HeldLine};
use nervix_models::{
    BufferName, ConnectorOutcome, ExternalErrorCode, FailedErrorClass, FieldPath,
    MessageErrorClass, MessageErrorOperation, PropertyType, RaisedMessageError, RejectedErrorClass,
    SignInStep, Timestamp,
};
use nervix_primitives::{
    sync::{Arc, CancellationToken, StdArc},
    time::{Instant, uuid_v7},
};
use nervix_tls::OutwardTlsPolicy;
use thiserror::Error;

use crate::{
    EmitterPayloadMeasurement, EmitterPayloadObserver, EmitterSignInObserver, EntityVerification,
    HostServiceError, MissingExternalEntity, PooledClient, PooledClientLease, SignInAttempt,
    pooled_client::ErasedPooledClientLease,
};

/// How many publishes may await confirmation at once, and how long each one may take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AckConfirmation {
    pub max_in_flight: NonZeroUsize,
    pub timeout: Duration,
}

/// How a broker emitter learns that a record was accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BrokerPublishingMode {
    NoAck,
    Ack(AckConfirmation),
}

/// Where one source row sits in the host's buffered batches: its batch and its row within it.
///
/// A row emitter answers for each mapped row under its position. Positions order by batch and then by
/// row, which is the order the host hands rows over in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct EmitterRecordPosition {
    pub batch_index: usize,
    pub row_index: usize,
}

/// The identity of one record, prepared request or row write the host hands over in one call, which
/// the connector answers for.
///
/// One record is one external payload: one source record, or with the emitter's `BATCH` clause
/// every member of one batch. The host assigns the identity and keeps which source rows the record
/// carries, so a connector answers for the record and never learns its members or their
/// acknowledgements. A prepared HTTP or row request and a planned row write are handed over under an
/// identity the same way. Identities order the way the host hands records over.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EmitterRecordId(usize);

impl EmitterRecordId {
    /// The identity of the record at `index` in the write the host hands over.
    pub const fn new(index: usize) -> Self {
        Self(index)
    }

    /// Where the record sits in the write it belongs to.
    pub const fn index(self) -> usize {
        self.0
    }
}

/// What one record carries beside its payload, as its emitter's envelope clauses and properties
/// set it.
///
/// A flag clause the statement writes is set for every record, and a value clause holds what the
/// host evaluated for this record when it admitted it. The host retains the envelope with the
/// payload, so every attempt to publish the record carries the envelope the first attempt carried.
/// The registry refuses a clause or property the emitter's entity does not declare, so a connector
/// receives only what its entity declares, and everything else is unset.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RecordEnvelope {
    /// `PERSISTENT`.
    pub persistent: bool,
    /// `MANDATORY`.
    pub mandatory: bool,
    /// `RETAIN`.
    pub retain: bool,
    /// `TIMESTAMP <expression>`.
    pub timestamp: Option<Timestamp>,
    /// `DELIVER AFTER <duration>`.
    pub deliver_after: Option<Duration>,
    /// `DELAY <duration>`.
    pub delay: Option<Duration>,
    /// `REPLY TO <expression>`.
    pub reply_to: Option<String>,
    /// `MESSAGE ID <expression>`.
    pub message_id: Option<String>,
    /// `DEDUPLICATION ID <expression>`.
    pub deduplication_id: Option<String>,
    /// `ROUTING KEY <expression>` of a `RABBITMQ EXCHANGE` emitter's destination: the key the
    /// exchange routes the record by, which the host evaluates with the envelope because it reads
    /// the same record at the same point.
    pub routing_key: Option<String>,
    /// The properties the statement sets, in the order it writes them.
    pub properties: Vec<RecordProperty>,
}

impl RecordEnvelope {
    /// The bytes the envelope's values hold beyond its fixed fields, which a host counts with the
    /// record that carries them.
    pub fn held_bytes(&self) -> u64 {
        let mut bytes = 0_u64;
        let texts = [
            &self.reply_to,
            &self.message_id,
            &self.deduplication_id,
            &self.routing_key,
        ];
        for text in texts.into_iter().flatten() {
            let length: u64 = text.len().arch_into();
            bytes = bytes.checked_add(length).assured(HELD_IN_MEMORY);
        }
        for property in &self.properties {
            bytes = bytes
                .checked_add(property.value.held_bytes())
                .assured(HELD_IN_MEMORY);
        }
        bytes
    }
}

/// The bound every byte count of an envelope relies on: each term counts bytes of a value this
/// node already holds in memory.
const HELD_IN_MEMORY: &str = "every term counts bytes of a value this node already holds in memory";

/// One property a record carries, under the name its entity declares for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordProperty {
    pub name: &'static str,
    pub value: PropertyValue,
}

/// The value of one property, or of one typed header, of exactly the type its entity declares for
/// it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PropertyValue {
    U8(u8),
    I8(i8),
    U16(u16),
    I16(i16),
    U32(u32),
    I32(i32),
    U64(u64),
    I64(i64),
    Bool(bool),
    String(String),
    Datetime(Timestamp),
    Bytes(Vec<u8>),
}

impl PropertyValue {
    /// The exact type of the value.
    pub fn ty(&self) -> PropertyType {
        match self {
            Self::U8(_) => PropertyType::U8,
            Self::I8(_) => PropertyType::I8,
            Self::U16(_) => PropertyType::U16,
            Self::I16(_) => PropertyType::I16,
            Self::U32(_) => PropertyType::U32,
            Self::I32(_) => PropertyType::I32,
            Self::U64(_) => PropertyType::U64,
            Self::I64(_) => PropertyType::I64,
            Self::Bool(_) => PropertyType::Bool,
            Self::String(_) => PropertyType::String,
            Self::Datetime(_) => PropertyType::Datetime,
            Self::Bytes(_) => PropertyType::Bytes,
        }
    }

    /// The bytes the value holds beyond its fixed size.
    pub fn held_bytes(&self) -> u64 {
        match self {
            Self::String(text) => text.len().arch_into(),
            Self::Bytes(bytes) => bytes.len().arch_into(),
            Self::U8(_)
            | Self::I8(_)
            | Self::U16(_)
            | Self::I16(_)
            | Self::U32(_)
            | Self::I32(_)
            | Self::U64(_)
            | Self::I64(_)
            | Self::Bool(_)
            | Self::Datetime(_) => 0,
        }
    }
}

/// One `write_header` write of a record whose entity declares typed header values: the name, and
/// a value of exactly one of the types the entity declares.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedRecordHeader {
    pub name: String,
    pub value: PropertyValue,
}

impl TypedRecordHeader {
    /// The bytes the header holds beyond its fixed size, which a host counts with the record that
    /// carries it.
    pub fn held_bytes(&self) -> u64 {
        let name: u64 = self.name.len().arch_into();
        name.checked_add(self.value.held_bytes())
            .assured(HELD_IN_MEMORY)
    }
}

/// The exact value of an explicit record key. An empty value is distinct from an absent key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordKey {
    String(String),
    Bytes(Vec<u8>),
}

impl RecordKey {
    pub fn as_bytes(&self) -> &[u8] {
        match self {
            Self::String(value) => value.as_bytes(),
            Self::Bytes(value) => value,
        }
    }
}

/// The destination contract the host evaluates before source branch identity collapses.
/// Connectors receive an ordinal, never a branch key or a graph configuration.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RecordDestination {
    pub key: Option<RecordKey>,
    pub source_partition: Option<u64>,
}

impl RecordDestination {
    /// The retained destination object's fixed storage and its owned key bytes. The host counts
    /// the object once where it owns the evaluated value, rather than again for payload sharers.
    pub fn held_bytes(&self) -> u64 {
        let fixed: u64 = std::mem::size_of::<Self>().arch_into();
        let key: u64 = match &self.key {
            Some(key) => key.as_bytes().len().arch_into(),
            None => 0,
        };
        fixed.checked_add(key).assured(HELD_IN_MEMORY)
    }
}

/// One codec-encoded record ready for a connector to write.
///
/// A record carries no runtime acknowledgement. The host retains the acknowledgements of the
/// source rows a record carries and applies the connector's answer for the record to each of them
/// after the connector's one batch-level virtual call completes.
///
/// A record's `write_header` writes arrive in the one form its entity's header model declares:
/// `headers` holds them where the entity declares text values, and `typed_headers` where it
/// declares typed ones, so a connector reads the field its declaration names and finds the other
/// empty.
#[derive(Debug)]
pub struct EmitterRecord {
    pub id: EmitterRecordId,
    /// The explicit destination values evaluated once and retained through every attempt.
    pub destination: Option<Arc<RecordDestination>>,
    pub payload: Vec<u8>,
    /// The writes in written order, each value a `STRING`, where the entity declares text values.
    pub headers: Vec<(String, String)>,
    /// The writes in written order, each value of exactly one of the types the entity declares,
    /// where the entity declares typed values.
    pub typed_headers: Vec<TypedRecordHeader>,
    /// The group a service that delivers records in order per group writes this one under, as the
    /// host evaluated it for this record. Absent where the emitter declares no group.
    pub message_group: Option<String>,
    /// What the record carries beside its payload, as the emitter's envelope clauses and
    /// properties set it. Empty where the emitter writes none.
    pub envelope: RecordEnvelope,
    /// The execution time of the batch this record's first source row came from. The host retains
    /// it with the record, so every attempt to publish the record carries the same instant.
    pub occurred_at: Timestamp,
}

impl EmitterRecord {
    pub fn new(
        id: EmitterRecordId,
        destination: Option<Arc<RecordDestination>>,
        payload: Vec<u8>,
        headers: Vec<(String, String)>,
        occurred_at: Timestamp,
    ) -> Self {
        Self {
            id,
            destination,
            payload,
            headers,
            typed_headers: Vec::new(),
            message_group: None,
            envelope: RecordEnvelope::default(),
            occurred_at,
        }
    }

    pub fn key(&self) -> Option<&RecordKey> {
        match &self.destination {
            Some(destination) => destination.key.as_ref(),
            None => None,
        }
    }

    pub fn source_partition(&self) -> Option<u64> {
        match &self.destination {
            Some(destination) => destination.source_partition,
            None => None,
        }
    }

    /// This record carrying the typed header writes the host evaluated for it, in place of text
    /// ones.
    pub fn with_typed_headers(mut self, typed_headers: Vec<TypedRecordHeader>) -> Self {
        self.typed_headers = typed_headers;
        self
    }

    /// This record written under the ordering group the host evaluated for it.
    pub fn with_message_group(mut self, message_group: String) -> Self {
        self.message_group = Some(message_group);
        self
    }

    /// This record carrying the envelope the host evaluated for it.
    pub fn with_envelope(mut self, envelope: RecordEnvelope) -> Self {
        self.envelope = envelope;
        self
    }

    /// The rejection of this record its outside system refused, with the code that system gave
    /// the refusal, or `None` where its answer carries no code.
    pub fn rejected(
        &self,
        message: String,
        external_code: Option<ExternalErrorCode>,
    ) -> RejectedEmitterMember<EmitterRecordId> {
        RejectedEmitterMember::external(self.id, self.occurred_at, message, external_code)
    }

    /// The rejection of this record as larger than its destination can take, with the code the
    /// destination answered with, or `None` where the connector found the limit before sending
    /// or the answer carries no code.
    pub fn over_destination_limit(
        &self,
        message: String,
        external_code: Option<ExternalErrorCode>,
    ) -> RejectedEmitterMember<EmitterRecordId> {
        RejectedEmitterMember::over_destination_limit(
            self.id,
            self.occurred_at,
            message,
            external_code,
        )
    }

    /// The rejection of this record as carrying a value its destination cannot hold, which the
    /// connector found while it built the record's message, before sending it.
    pub fn unrepresentable(&self, message: String) -> RejectedEmitterMember<EmitterRecordId> {
        RejectedEmitterMember::unrepresentable(self.id, self.occurred_at, message)
    }
}

/// The body of one HTTP request ready for a connector to send.
///
/// Every request of an emitter has the same head, its method, target and headers, which the
/// connector's plan fixes when it opens; a request carries only what the emitter publishes. The
/// host encodes the body once and keeps it until the connector answers for the request, so every
/// attempt sends the bytes the first attempt sent. A request carries no runtime acknowledgement:
/// the host retains the acknowledgements of the source records the request carries.
#[derive(Debug)]
pub struct EmitterHttpRequest {
    pub id: EmitterRecordId,
    /// The values the codec encoded for the request's records, in order, or nothing for an emitter
    /// declared `WITHOUT BODY`.
    pub body: Option<Vec<u8>>,
    /// When the host admitted the records, which a rejection of the request is reported with.
    pub occurred_at: Timestamp,
}

impl EmitterHttpRequest {
    /// The rejection of this request its outside system refused, with the code that system gave
    /// the refusal, or `None` where its answer carries no code.
    pub fn rejected(
        &self,
        message: String,
        external_code: Option<ExternalErrorCode>,
    ) -> RejectedEmitterMember<EmitterRecordId> {
        RejectedEmitterMember::external(self.id, self.occurred_at, message, external_code)
    }

    /// The rejection of this request as larger than its outside system can take, with the code
    /// that system answered with, or `None` where its answer carries no code.
    pub fn over_destination_limit(
        &self,
        message: String,
        external_code: Option<ExternalErrorCode>,
    ) -> RejectedEmitterMember<EmitterRecordId> {
        RejectedEmitterMember::over_destination_limit(
            self.id,
            self.occurred_at,
            message,
            external_code,
        )
    }

    /// The rejection of this request because its outside system's answer is larger than the
    /// statement lets the emitter read, so nothing says whether the request succeeded, with the
    /// code that system answered with.
    pub fn answered_over_limit(
        &self,
        message: String,
        external_code: Option<ExternalErrorCode>,
    ) -> RejectedEmitterMember<EmitterRecordId> {
        RejectedEmitterMember::unjudged_answer(
            self.id,
            RejectedErrorClass::Limit,
            self.occurred_at,
            message,
            external_code,
        )
    }

    /// The rejection of this request because its outside system's answer cannot be read in the
    /// format the statement declares, so nothing says whether the request succeeded, with the code
    /// that system answered with.
    pub fn answered_unreadably(
        &self,
        message: String,
        external_code: Option<ExternalErrorCode>,
    ) -> RejectedEmitterMember<EmitterRecordId> {
        RejectedEmitterMember::unjudged_answer(
            self.id,
            RejectedErrorClass::Codec,
            self.occurred_at,
            message,
            external_code,
        )
    }
}

/// One request a row request emitter prepared from mapped rows, handed back to it on every attempt
/// until it answers for the request.
///
/// The host retains the bytes and the source rows the request carries from the moment the emitter
/// prepared it, so every attempt, through whichever connector the emitter holds by then, sends the
/// bytes the first attempt sent. A request carries no runtime acknowledgement: the host retains the
/// acknowledgements of the source rows the request carries.
#[derive(Debug)]
pub struct EmitterRowRequest {
    pub id: EmitterRecordId,
    /// How many source rows the request carries: the members of the request as the emitter
    /// prepared it, or of the part of a request it divided.
    pub members: NonZeroUsize,
    /// Exactly the bytes the emitter prepared. The host counts only what it retains itself, so the
    /// emitter counts this copy, in the request buffer its entity declares, for as long as it keeps
    /// it.
    pub body: Vec<u8>,
    /// When the host evaluated the mapping the request was prepared from, which a rejection of the
    /// request is reported with.
    pub occurred_at: Timestamp,
}

impl EmitterRowRequest {
    /// The rejection of this request its outside system refused, with the code that system gave
    /// the refusal, or `None` where its answer carries no code.
    pub fn rejected(
        &self,
        message: String,
        external_code: Option<ExternalErrorCode>,
    ) -> RejectedEmitterMember<EmitterRecordId> {
        RejectedEmitterMember::external(self.id, self.occurred_at, message, external_code)
    }
}

/// One part of a request a row request emitter divided: a run of the request's members, in the
/// order the request carried them, and the bytes every attempt to send the part writes.
#[derive(Debug)]
pub struct RowRequestPart {
    /// How many of the request's members the part carries, following the members of the parts
    /// before it.
    pub members: NonZeroUsize,
    /// Exactly the bytes every attempt sends.
    pub body: Vec<u8>,
}

/// A request its outside system refused as a whole, in an answer that names none of the source rows
/// the request carries, which the emitter divides so that the answer to each part settles only the
/// rows that part carries.
#[derive(Debug)]
pub struct RowRequestDivision {
    /// The request the outside system refused.
    pub id: EmitterRecordId,
    /// The parts, which carry every member of the request once and in the request's order: the
    /// first part its first members, and each later part the members after those of the part
    /// before it. There are at least two, so each part carries fewer members than the request did.
    pub parts: Vec<RowRequestPart>,
}

/// A request whose response Nervix could not read after the receiver may have accepted it. The
/// host reports the error for each source row without sending this request again.
#[derive(Debug)]
pub struct UnavailableRowRequest {
    pub id: EmitterRecordId,
    error: RaisedMessageError<FailedErrorClass>,
}

impl UnavailableRowRequest {
    pub fn new(id: EmitterRecordId, occurred_at: Timestamp, message: String) -> Self {
        Self {
            id,
            error: RaisedMessageError {
                reference: uuid_v7(),
                class: FailedErrorClass::Unavailable,
                message,
                operation: MessageErrorOperation::Publish,
                operation_index: None,
                fields: std::iter::empty().collect(),
                occurred_at,
                external_code: None,
                retry_after: None,
            },
        }
    }

    pub fn into_error(self) -> RaisedMessageError<FailedErrorClass> {
        self.error
    }
}

/// How a row request emitter ended a write after settling the preceding requests.
#[derive(Debug)]
pub enum RowRequestWriteEnd {
    /// The receiver refused a request of several records, which the emitter divided.
    Divide(RowRequestDivision),
    /// The receiver may have accepted the request, but its response was unreadable. Only this
    /// exceptional path allocates the full error, keeping ordinary write outcomes small.
    Unavailable(Box<UnavailableRowRequest>),
}

/// What one write of a row request emitter answered: its answer for each request it settled, and
/// the request at which it ended, if it ended before the rest.
///
/// A division ends the write. The requests handed over after the divided one stay unanswered, which
/// says nothing about them: the host retains the parts in the divided request's place and sends
/// them, then those requests, at once, in its next write. A write that failed ends without a
/// division.
pub struct RowRequestOutcome {
    answers: PerRecordOutcome<EmitterRecordId>,
    end: Option<RowRequestWriteEnd>,
}

/// The named parts of a [`RowRequestOutcome`] consumed by the host.
pub struct RowRequestOutcomeParts {
    pub answers: PerRecordOutcome<EmitterRecordId>,
    pub end: Option<RowRequestWriteEnd>,
}

impl RowRequestOutcome {
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            answers: PerRecordOutcome::with_capacity(capacity),
            end: None,
        }
    }

    pub fn deliver(&mut self, id: EmitterRecordId) {
        self.answers.deliver(id);
    }

    pub fn reject(&mut self, rejected: RejectedEmitterMember<EmitterRecordId>) {
        self.answers.reject(rejected);
    }

    pub fn fail(&mut self, error: Report<EmitterWriteError>) {
        self.answers.fail(error);
    }

    /// Divides the request `division` names and ends the write there.
    pub fn divide(&mut self, division: RowRequestDivision) {
        self.end = Some(RowRequestWriteEnd::Divide(division));
    }

    /// Ends the write at an accepted export whose response could not be read.
    pub fn unavailable(&mut self, request: UnavailableRowRequest) {
        self.end = Some(RowRequestWriteEnd::Unavailable(Box::new(request)));
    }

    pub fn into_parts(self) -> RowRequestOutcomeParts {
        RowRequestOutcomeParts {
            answers: self.answers,
            end: self.end,
        }
    }
}

/// The outcome of a write that divided no request.
impl From<PerRecordOutcome<EmitterRecordId>> for RowRequestOutcome {
    fn from(answers: PerRecordOutcome<EmitterRecordId>) -> Self {
        Self { answers, end: None }
    }
}

/// One request a row request emitter prepared, and the source rows it carries.
#[derive(Debug)]
pub struct PreparedRowRequest {
    /// The source rows the request carries, in the order it carries them.
    pub members: Vec<EmitterRecordPosition>,
    /// Exactly the bytes every attempt sends.
    pub body: Vec<u8>,
}

/// What a row request emitter prepared from one batch of mapped rows.
///
/// Every selected row is a member of exactly one request or refused, and every member of a request
/// follows the members of the requests before it in source order. The host checks both before it
/// retains a request.
#[derive(Debug, Default)]
pub struct RowRequestPreparation {
    /// The requests that carry the rows the emitter accepted, in the order it sends them.
    pub requests: Vec<PreparedRowRequest>,
    /// The rows the emitter refused, each with the message error the host delivers for it.
    pub rejected: Vec<RejectedEmitterMember<EmitterRecordPosition>>,
}

/// One record the connector definitively rejected, with the message error the host must deliver.
///
/// `Id` is what the connector answers for: a [`EmitterRecordId`] from a record emitter, or a
/// [`EmitterRecordPosition`] from a row emitter.
#[derive(Debug)]
pub struct RejectedEmitterMember<Id> {
    pub id: Id,
    /// The rejection, which the host attributes to its emitter. A rejection is always of the
    /// `REJECTED` group: the record itself is the problem, so sending it again fails the same way.
    pub error: RaisedMessageError<RejectedErrorClass>,
}

impl<Id> RejectedEmitterMember<Id> {
    /// A record the external system itself refused, with the code that system gave the refusal in
    /// its own spelling, which the error route reads as `error.external_code`, or `None` where the
    /// system's answer carries no code. The connector takes the code from the typed value its
    /// driver gave the answer, never from the answer's text.
    pub fn external(
        id: Id,
        occurred_at: Timestamp,
        message: String,
        external_code: Option<ExternalErrorCode>,
    ) -> Self {
        Self::rejected(
            id,
            RejectedErrorClass::Refused,
            occurred_at,
            message,
            MessageErrorOperation::Publish,
            std::iter::empty(),
            external_code,
        )
    }

    /// A record larger than its destination can take: a message, packet, request or document over
    /// the destination's own limit, or more parts than the destination carries in one message.
    /// The destination's answer gives the code in its own spelling, such as Kafka's
    /// `MSG_SIZE_TOO_LARGE` or the HTTP status `413`, or `None` where the connector found the limit
    /// before sending, or the answer carries no code. A limit Nervix declares itself, such as
    /// `MAX SIZE`, is [`Self::oversize`].
    pub fn over_destination_limit(
        id: Id,
        occurred_at: Timestamp,
        message: String,
        external_code: Option<ExternalErrorCode>,
    ) -> Self {
        Self::rejected(
            id,
            RejectedErrorClass::DestinationLimit,
            occurred_at,
            message,
            MessageErrorOperation::Publish,
            std::iter::empty(),
            external_code,
        )
    }

    /// A record whose request its outside system answered, in an answer that says nothing Nervix
    /// can read: `class` is `Limit` for an answer larger than the statement lets the emitter read,
    /// and `Codec` for one the statement's format cannot read. Sending the record again could
    /// deliver it twice, so it fails with what the answer does state, its code.
    fn unjudged_answer(
        id: Id,
        class: RejectedErrorClass,
        occurred_at: Timestamp,
        message: String,
        external_code: Option<ExternalErrorCode>,
    ) -> Self {
        Self::rejected(
            id,
            class,
            occurred_at,
            message,
            MessageErrorOperation::Publish,
            std::iter::empty(),
            external_code,
        )
    }

    /// A record carrying a value its destination cannot hold in the form or type the destination
    /// gives it, such as a timestamp before the earliest one a Kafka record carries or a property
    /// longer than an AMQP short string, which the connector found while it built the record's
    /// message. It never reaches the destination, so no outside system gives it a code.
    pub fn unrepresentable(id: Id, occurred_at: Timestamp, message: String) -> Self {
        Self::rejected(
            id,
            RejectedErrorClass::Validation,
            occurred_at,
            message,
            MessageErrorOperation::Publish,
            std::iter::empty(),
            None,
        )
    }

    /// A record whose own request measures more than the emitter's `MAX SIZE`, which the connector
    /// found by measuring the record alone. It never reaches the destination, so no outside
    /// system gives it a code.
    pub fn oversize(id: Id, occurred_at: Timestamp, message: String) -> Self {
        Self::rejected(
            id,
            RejectedErrorClass::Limit,
            occurred_at,
            message,
            MessageErrorOperation::Encode,
            std::iter::empty(),
            None,
        )
    }

    /// A record refused because it would exceed a declared connector limit while publishing, such
    /// as an exposition emitter's `MAX SERIES` bound. It never reaches an outside system, so it
    /// carries no external code.
    pub fn limit(id: Id, occurred_at: Timestamp, message: String) -> Self {
        Self::rejected(
            id,
            RejectedErrorClass::Limit,
            occurred_at,
            message,
            MessageErrorOperation::Publish,
            std::iter::empty(),
            None,
        )
    }

    /// A record whose mapped values the connector's own validation refused, naming the fields that
    /// carry them. The connector refused it itself, so no outside system gives it a code.
    pub fn invalid(
        id: Id,
        occurred_at: Timestamp,
        message: String,
        fields: impl IntoIterator<Item = FieldPath>,
    ) -> Self {
        Self::rejected(
            id,
            RejectedErrorClass::Validation,
            occurred_at,
            message,
            MessageErrorOperation::Values,
            fields,
            None,
        )
    }

    fn rejected(
        id: Id,
        class: RejectedErrorClass,
        occurred_at: Timestamp,
        message: String,
        operation: MessageErrorOperation,
        fields: impl IntoIterator<Item = FieldPath>,
        external_code: Option<ExternalErrorCode>,
    ) -> Self {
        Self {
            id,
            error: RaisedMessageError {
                reference: uuid_v7(),
                class,
                message,
                operation,
                operation_index: None,
                fields: fields.into_iter().collect(),
                occurred_at,
                external_code,
                retry_after: None,
            },
        }
    }
}

/// The result of one connector write, classified per record where a definitive outcome exists.
///
/// `Id` is what the connector answers for: a [`EmitterRecordId`] from a record or request emitter, whose
/// host applies the answer to every source row the record or request carries, or a
/// [`EmitterRecordPosition`] from a row emitter, which answers for each mapped row. A record the connector
/// neither delivered nor rejected stays unresolved, and only an infrastructure failure explains why
/// the write left it so. A transfer that broke after part of it was written also names the records
/// it had at least partly written, whose outcome nobody knows; the host settles them by the action
/// the emitter's `ON LOST IN FLIGHT` declares.
pub struct PerRecordOutcome<Id> {
    delivered: Vec<Id>,
    rejected: Vec<RejectedEmitterMember<Id>>,
    infrastructure_error: Option<Report<EmitterWriteError>>,
    lost_in_flight: Vec<Id>,
}

/// The named parts of a [`PerRecordOutcome`] consumed by the host.
pub struct PerRecordOutcomeParts<Id> {
    pub delivered: Vec<Id>,
    pub rejected: Vec<RejectedEmitterMember<Id>>,
    pub infrastructure_error: Option<Report<EmitterWriteError>>,
    /// The records a transfer that broke had at least partly written, in the order it wrote them.
    /// Only a failed write names any: [`PerRecordOutcome::fail_in_flight`] records them together
    /// with the failure that broke the transfer.
    pub lost_in_flight: Vec<Id>,
}

impl<Id> PerRecordOutcome<Id> {
    /// An outcome that holds nothing and allocates nothing until a write records into it.
    pub fn empty() -> Self {
        Self {
            delivered: Vec::new(),
            rejected: Vec::new(),
            infrastructure_error: None,
            lost_in_flight: Vec::new(),
        }
    }

    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            delivered: Vec::with_capacity(capacity),
            rejected: Vec::new(),
            infrastructure_error: None,
            lost_in_flight: Vec::new(),
        }
    }

    pub fn deliver(&mut self, id: Id) {
        self.delivered.push(id);
    }

    pub fn reject(&mut self, rejected: RejectedEmitterMember<Id>) {
        self.rejected.push(rejected);
    }

    pub fn fail(&mut self, error: Report<EmitterWriteError>) {
        self.infrastructure_error = Some(error);
    }

    /// Fails the write because `error` broke its transfer after `written` were at least partly
    /// written, in the order the transfer wrote them. Whether the destination kept them is unknown,
    /// so the connector decides nothing about them: the host settles them by the emitter's
    /// declared `ON LOST IN FLIGHT`, and the records the transfer never reached stay unresolved.
    /// Only an entity whose declaration says its transfers can break partway reports any.
    pub fn fail_in_flight(
        &mut self,
        error: Report<EmitterWriteError>,
        written: impl IntoIterator<Item = Id>,
    ) {
        self.infrastructure_error = Some(error);
        self.lost_in_flight.extend(written);
    }

    /// The failure that left this outcome's unanswered records for the host's retry, where one
    /// did.
    pub fn infrastructure_error(&self) -> Option<&Report<EmitterWriteError>> {
        self.infrastructure_error.as_ref()
    }

    /// Whether this write already failed for a reason the host must retry, which an emitter writing
    /// several chunks reads before it starts the next one.
    pub fn has_infrastructure_error(&self) -> bool {
        self.infrastructure_error.is_some()
    }

    pub fn into_parts(self) -> PerRecordOutcomeParts<Id> {
        PerRecordOutcomeParts {
            delivered: self.delivered,
            rejected: self.rejected,
            infrastructure_error: self.infrastructure_error,
            lost_in_flight: self.lost_in_flight,
        }
    }
}

/// One host-projected Arrow carrier of a mapped-row write and the rows a row emitter writes, or a row
/// request emitter prepares requests, from it.
///
/// `batch.column(i)` holds the values mapped to the write's `target_columns[i]`, so an emitter reads
/// its columns by position and never resolves a name a mapping may have used twice.
pub struct MappedEmitterCarrier<'a> {
    pub batch_index: usize,
    pub batch: &'a RecordBatch,
    pub selected_rows: &'a [usize],
    /// When the host evaluated the mapping, which a rejected row is reported with and a commit
    /// report names as the domain time of the rows it published.
    pub occurred_at: Timestamp,
    /// The acknowledgements of `selected_rows`, handed over to an emitter that declares
    /// [`EmitterLifecycle::retains_acknowledgements`]. The host builds them for no other emitter, so a
    /// emitter that acknowledges on the publish boundary receives none.
    pub acknowledgements: Option<EmitterRecordAcknowledgements>,
}

/// One mapped-row write: successive host-projected Arrow carriers of one source relay and concrete
/// branch, in the order the host released them.
///
/// A write never spans source relays or branches, so every row it carries may travel in one
/// request. Each carrier keeps its own mapped columns, execution time and acknowledgements. A row
/// emitter is handed every run of carriers, and a row write emitter plans its writes from one; a row
/// request emitter is handed one carrier per preparation, because the host checks and retains what
/// it prepared batch by batch.
pub struct MappedEmitterRows<'a> {
    pub target_columns: &'a [String],
    pub carriers: Vec<MappedEmitterCarrier<'a>>,
}

/// One row a write carries: the carrier that holds it and its row there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MappedEmitterMember {
    pub carrier: usize,
    pub row: usize,
}

/// The guarantee every lookup of a member's carrier relies on.
const MEMBER_CARRIER: &str = "a member names a carrier of the write whose members it came from";

impl MappedEmitterRows<'_> {
    /// Every row this write carries, in the order the host packs them: carrier by carrier, and
    /// each carrier's selected rows in their order.
    pub fn members(&self) -> Vec<MappedEmitterMember> {
        let mut members = Vec::with_capacity(self.member_count());
        for (carrier, mapped) in self.carriers.iter().enumerate() {
            for row in mapped.selected_rows {
                members.push(MappedEmitterMember { carrier, row: *row });
            }
        }
        members
    }

    /// How many rows this write carries.
    pub fn member_count(&self) -> usize {
        let mut count = 0_usize;
        for carrier in &self.carriers {
            count = count
                .checked_add(carrier.selected_rows.len())
                .assured("the rows of one write are held in memory");
        }
        count
    }

    /// Where `member` sits in the host's buffered batches, which the emitter answers for it under.
    pub fn position(&self, member: MappedEmitterMember) -> EmitterRecordPosition {
        let carrier = self.carriers.get(member.carrier).assured(MEMBER_CARRIER);
        EmitterRecordPosition {
            batch_index: carrier.batch_index,
            row_index: member.row,
        }
    }

    /// When the host evaluated the mapping of the carrier that holds `member`.
    pub fn occurred_at(&self, member: MappedEmitterMember) -> Timestamp {
        self.carriers
            .get(member.carrier)
            .assured(MEMBER_CARRIER)
            .occurred_at
    }
}

/// What one commit published, for the host's output metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EmitterCommitReport {
    pub messages: u64,
    pub bytes: u64,
    /// The latest domain time among the rows this commit published.
    pub domain_timestamp: Timestamp,
}

/// What an emitter that stages its writes holds for its next commit.
///
/// The emitter reports what it staged and the host owns the cadence: it measures
/// [`EmitterStagedCommit::Cadence`] on the emitter's domain clock from the first cadence check that
/// finds the rows staged, which follows the write that staged them. Rows the emitter's buffer held
/// before releasing them therefore wait the whole cadence after they are staged, not after the
/// domain time their batch was accepted at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EmitterStagedCommit {
    /// Staged rows whose commit is due once this domain duration has passed since they were staged.
    Cadence(Duration),
    /// Staged rows that reached the emitter's maximum commit size, so their commit is due now.
    SizeReached,
}

/// Why a connector could not initialize its emitter client.
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "a typed setup or initialization failure leaves no usable transport"
    )
)]
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum EmitterOpenError {
    #[error("invalid {connector} emitter configuration")]
    InvalidConfiguration { connector: &'static str },
    #[error("failed to initialize {connector} emitter")]
    Initialize { connector: &'static str },
    /// The destination refused the connection as configured. A later open can succeed after repair.
    #[error("the external setup for the {connector} emitter prevents it from opening")]
    DestinationMisconfigured { connector: &'static str },
    /// Nervix creates nothing in an external system, so an entity an emitter writes to has to exist
    /// before it starts. A connector reports the entity it looked for rather than creating one.
    #[error("{entity}")]
    MissingExternalEntity {
        connector: &'static str,
        entity: MissingExternalEntity,
    },
}

impl EmitterOpenError {
    pub fn missing_external_entity(
        connector: &'static str,
        kind: &'static str,
        name: String,
    ) -> Self {
        Self::MissingExternalEntity {
            connector,
            entity: MissingExternalEntity { kind, name },
        }
    }

    pub fn outcome(&self) -> ConnectorOutcome {
        match self {
            Self::InvalidConfiguration { .. }
            | Self::DestinationMisconfigured { .. }
            | Self::MissingExternalEntity { .. } => ConnectorOutcome::Misconfiguration,
            Self::Initialize { .. } => ConnectorOutcome::Transient,
        }
    }
}

pub type EmitterStartResult<T> = Result<T, Report<EmitterOpenError>>;

/// Why a connector could not complete an emitter operation.
///
/// These failures leave records unresolved. The host reports a setup refusal as `misconfigured:`
/// and retries on the same growing cadence as other failures. The first retry waits `BACKOFF`,
/// further failures grow the delay up to `MAX`, and success resets it. The emitter's
/// `GIVE UP AFTER` applies to all of these failures.
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "a failed write retains unanswered records for retry and keeps the typed cause"
    )
)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum EmitterWriteError {
    #[error("{connector} emitter is not initialized")]
    NotInitialized { connector: &'static str },
    #[error("failed to publish through {connector} emitter")]
    Publish { connector: &'static str },
    #[error("failed to commit {connector} emitter")]
    Commit { connector: &'static str },
    #[error("{connector} emitter cannot accept this write as it is configured")]
    Misconfigured { connector: &'static str },
}

impl EmitterWriteError {
    pub fn outcome(&self) -> ConnectorOutcome {
        match self {
            Self::Misconfigured { .. } => ConnectorOutcome::Misconfiguration,
            Self::NotInitialized { .. } | Self::Publish { .. } | Self::Commit { .. } => {
                ConnectorOutcome::Transient
            }
        }
    }
}

pub type EmitterWriteResult<T> = Result<T, Report<EmitterWriteError>>;

/// What finishing an emitter did with the records its transport client still held.
///
/// A publish reports a record delivered at the completion point its mode declares. Where that point
/// is the client taking the record, the client can still hold delivered records when the emitter
/// stops, so the host finishes every emitter once the emitter will publish nothing more through it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EmitterFinish {
    /// The client holds no record once a publish returns, so there was nothing to send.
    NothingHeld,
    /// The client held records and sent every one of them before the deadline.
    Flushed,
}

/// Why finishing an emitter did not send every record its transport client still held.
///
/// The host retries neither: a stop that asked for the finish fails, and terminal teardown records
/// what the client still held as lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum EmitterFinishError {
    /// The deadline passed while the client still held `records` records it had not sent.
    #[error(
        "{connector} emitter's transport client still held {records} records when its finish \
         deadline passed"
    )]
    Unsent {
        connector: &'static str,
        records: u64,
    },
    /// The client failed while it sent the records it held.
    #[error("{connector} emitter's transport client failed while it sent the records it held")]
    Flush { connector: &'static str },
}

pub type EmitterFinishResult = Result<EmitterFinish, Report<EmitterFinishError>>;

/// The result of acquiring an emitter's transport without replacing its owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EmitterResume {
    Ready,
    Waiting { retry_after: Duration },
}

/// A failure of a retained emitter's transport lifecycle.
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "a typed lifecycle failure records why the transport cannot complete the \
                  operation"
    )
)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum EmitterLifecycleError {
    #[error("failed to suspend {connector} emitter")]
    Suspend { connector: &'static str },
    #[error("failed to resume {connector} emitter")]
    Resume { connector: &'static str },
    #[error("the external setup for the {connector} emitter's transport prevents resuming it")]
    ResumeMisconfigured { connector: &'static str },
    #[error("failed to close {connector} emitter")]
    Close { connector: &'static str },
}

impl EmitterLifecycleError {
    pub fn outcome(&self) -> ConnectorOutcome {
        match self {
            Self::ResumeMisconfigured { .. } => ConnectorOutcome::Misconfiguration,
            Self::Suspend { .. } | Self::Resume { .. } | Self::Close { .. } => {
                ConnectorOutcome::Transient
            }
        }
    }
}

pub type EmitterLifecycleResult<T> = Result<T, Report<EmitterLifecycleError>>;

/// One awaitable lifecycle operation. Immediate outcomes stay inline, so retaining a usable
/// native client adds no allocation to recovery. Only asynchronous transport work owns a future.
pub struct EmitterLifecycleStep<'a, T> {
    operation: EmitterLifecycleOperation<'a, T>,
}

enum EmitterLifecycleOperation<'a, T> {
    Ready(Ready<EmitterLifecycleResult<T>>),
    Running(Pin<Box<dyn Future<Output = EmitterLifecycleResult<T>> + Send + 'a>>),
}

impl<'a, T> EmitterLifecycleStep<'a, T> {
    pub fn ready(result: EmitterLifecycleResult<T>) -> Self {
        Self {
            operation: EmitterLifecycleOperation::Ready(ready(result)),
        }
    }

    pub fn run(future: impl Future<Output = EmitterLifecycleResult<T>> + Send + 'a) -> Self {
        Self {
            operation: EmitterLifecycleOperation::Running(Box::pin(future)),
        }
    }
}

impl<T: Unpin> Future for EmitterLifecycleStep<'_, T> {
    type Output = EmitterLifecycleResult<T>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        match &mut self.get_mut().operation {
            EmitterLifecycleOperation::Ready(result) => Pin::new(result).poll(context),
            EmitterLifecycleOperation::Running(future) => future.as_mut().poll(context),
        }
    }
}

/// Creates one entity owner from its decided, owned configuration and host handles.
///
/// Opening performs local configuration and TLS preparation only. Transport acquisition belongs to
/// `resume`, so a transient failure can never require another construction or lease.
pub trait EmitterConnector:
    nervix_connector_declarations::ConnectorDeclarations + EmitterLifecycle + Sized
{
    const KIND: nervix_models::EmitterEntityKind;
    type Plan: Send;

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "opens one emitter owner before records are admitted"
        )
    )]
    fn open(
        plan: Self::Plan,
        host: EmitterHost,
    ) -> impl std::future::Future<Output = EmitterStartResult<Self>> + Send;
}

/// Lifecycle policy shared by record and row emitters.
#[async_trait]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "connector host drives this contract for admitted records, polls, commits or \
                  acknowledgements"
    )
)]
pub trait EmitterLifecycle: Send {
    /// The vocabulary entity implemented by this concrete connector.
    fn kind(&self) -> nervix_models::EmitterEntityKind;

    /// Whether the retained transport needs acquisition before another publish.
    fn needs_resume(&mut self) -> bool {
        false
    }

    /// Suspends transport use, retaining confirmations, preparations and staged work.
    fn suspend(&mut self) -> EmitterLifecycleStep<'_, ()> {
        EmitterLifecycleStep::ready(Ok(()))
    }

    /// Acquires or repairs the transport. Drivers with native reconnect retain their client.
    fn resume(&mut self) -> EmitterLifecycleStep<'_, EmitterResume> {
        EmitterLifecycleStep::ready(Ok(EmitterResume::Ready))
    }

    /// Checks an operator-provisioned entity through the retained transport after resume.
    /// Use a bounded, read-only request and keep the cause if it could not answer. Return
    /// `None` when the emitter performs no separate verification.
    fn verify_entity(&mut self) -> Option<EntityVerification<'_>> {
        None
    }

    /// Ends this exact instance, after the host has received its finish outcome.
    fn close(&mut self) -> EmitterLifecycleStep<'_, ()> {
        EmitterLifecycleStep::ready(Ok(()))
    }

    /// Whether this emitter currently retains connector-local state for an unsettled ambiguous
    /// delivery (such as a statement handle or uncertain write) that must settle or be given up
    /// under its current identity before the connector can be replaced in place.
    fn has_unsettled_delivery(&self) -> bool {
        false
    }

    /// Sends what the transport client still holds of the records a publish reported delivered, by
    /// `deadline`, and answers with what that did.
    ///
    /// The host calls this once the emitter will publish nothing more through this emitter: after a
    /// stop drained the emitter's buffer, and after terminal teardown ended the emitter task,
    /// possibly in the middle of a publish. Every emitter answers for what its own client holds, so
    /// this hook has no default.
    async fn finish(&mut self, deadline: Instant) -> EmitterFinishResult;

    /// What this emitter holds for its next commit, absent while it has nothing staged.
    ///
    /// The host reads it after every write its cadence releases. It arms the cadence this names at
    /// the first such check that finds rows staged, includes that deadline in the emitter task's
    /// next wake, and asks for the commit once the deadline is reached or the emitter reports its size
    /// boundary. A emitter that writes each batch as it arrives stages nothing.
    fn staged_commit(&self) -> Option<EmitterStagedCommit> {
        None
    }

    fn pending_acks(&self) -> Option<EmitterRecordAcknowledgements> {
        None
    }

    /// Whether this emitter takes the acknowledgements of the rows it accepts and resolves them
    /// itself once its commit succeeds.
    ///
    /// The host merges a batch's acknowledgements only for an emitter that answers `true`, so an emitter
    /// that acknowledges on the publish boundary never pays for a handover it would not read.
    fn retains_acknowledgements(&self) -> bool {
        false
    }

    /// How many messages this emitter holds that the host's own buffer no longer counts.
    ///
    /// A drain reads this total together with the emitter buffer, so staged work keeps the node
    /// busy until its commit publishes it.
    fn staged_messages(&self) -> u64 {
        0
    }

    /// Releases as done the acknowledgements this emitter retained for the messages it staged and
    /// has not committed, forgets those messages without publishing them, and answers how many
    /// they were.
    ///
    /// The host calls this only as a drop destroys the emitter: the drop counts the emitter's
    /// share of every message it held as done, so nothing the emitter does afterwards, its own
    /// end included, may resolve those acknowledgements again.
    fn release_staged_as_done(&mut self) -> u64 {
        0
    }

    /// Publishes everything this emitter staged and resolves the acknowledgements it retained.
    ///
    /// The host calls this when the commit [`EmitterLifecycle::staged_commit`] describes is due, and
    /// for a retry or a drain, which commit whatever is staged without waiting for the cadence or
    /// reading the domain clock. A emitter that writes each batch as it arrives stages nothing and has
    /// nothing to commit.
    ///
    /// The host can end the call at any wait, as a drop or a stop deadline does. Once the
    /// destination has applied rows, the emitter resolves their acknowledgements, stops counting
    /// them as staged and keeps their report before it waits for anything else, such as the
    /// removal of a local file: a drop then neither leaves them unanswered nor releases them
    /// through [`EmitterLifecycle::release_staged_as_done`], and the next call that succeeds
    /// reports them.
    async fn commit(&mut self) -> EmitterWriteResult<Option<EmitterCommitReport>> {
        Ok(None)
    }

    /// Drops everything this emitter staged and has not committed, because the host gave up on
    /// committing it, and hands back the acknowledgements it retained for those rows.
    ///
    /// The host calls this only once the emitter's `GIVE UP AFTER` passed since the first failed
    /// attempt to commit what is staged. It fails the acknowledgements it receives; the emitter
    /// keeps nothing of the dropped rows and never commits them later. A commit that already
    /// published part of what was staged keeps that part published. An emitter that writes each
    /// batch as it arrives stages nothing and hands nothing back.
    ///
    /// Until it returns the acknowledgements, the emitter keeps them and their row count available
    /// to [`EmitterLifecycle::release_staged_as_done`]. If a stop deadline interrupts abandonment
    /// and the emitter keeps running, the host resumes abandonment before the emitter stages or
    /// commits more rows. The emitter's cleanup can be retried even if it already removed files.
    async fn abandon_staged(&mut self) -> Option<EmitterRecordAcknowledgements> {
        None
    }
}

/// A connector that writes codec-encoded records.
#[async_trait]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "connector host drives this contract for admitted records, polls, commits or \
                  acknowledgements"
    )
)]
pub trait RecordEmitter: EmitterLifecycle {
    /// Prepares the external bytes of one newly encoded payload. The host retains the result
    /// until delivery or rejection, and never prepares a retained payload again on a retry or
    /// through a reopened connector. Most connectors send the codec's bytes unchanged.
    ///
    /// A refusal is the payload's definitive message error, shared by all its source members; like
    /// every record rejection it belongs to the `REJECTED` group.
    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            outcome,
            reason = "a connector's definitive payload refusal is a fixed public message outcome"
        )
    )]
    fn prepare_payload(
        &mut self,
        payload: Vec<u8>,
        _occurred_at: Timestamp,
    ) -> Result<Vec<u8>, RaisedMessageError<RejectedErrorClass>> {
        Ok(payload)
    }

    /// Writes `records` and answers for each of them by its identity.
    /// Payloads are the retained bytes returned by `prepare_payload`.
    async fn publish(&mut self, records: Vec<EmitterRecord>) -> PerRecordOutcome<EmitterRecordId>;
}

/// A connector that sends one HTTP request for each request body the host prepares, with the head
/// its plan fixes.
#[async_trait]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "connector host drives this contract for admitted records, polls, commits or \
                  acknowledgements"
    )
)]
pub trait HttpRequestEmitter: EmitterLifecycle {
    /// Sends `requests` in the order they are handed over and answers for each of them by its
    /// identity. A request the connector leaves unanswered stays with the host, which sends it
    /// again unchanged. The host hands over one request per publish, so it resolves a request's
    /// record from the response before it sends the next one.
    async fn publish(
        &mut self,
        requests: Vec<EmitterHttpRequest>,
    ) -> PerRecordOutcome<EmitterRecordId>;
}

/// A connector that encodes values directly from host-projected Arrow columns.
#[async_trait]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "connector host drives this contract for admitted records, polls, commits or \
                  acknowledgements"
    )
)]
pub trait RowEmitter: EmitterLifecycle {
    /// Writes the selected rows and answers for each of them by its ingestor position.
    async fn publish(
        &mut self,
        rows: MappedEmitterRows<'_>,
    ) -> PerRecordOutcome<EmitterRecordPosition>;
}

/// A connector that prepares requests from host-projected Arrow columns once, and sends each of them
/// unchanged until it answers for it.
///
/// The host retains every prepared request with the source rows it carries, beside the batches they
/// came from, so an attempt that follows an unknown outcome, such as a lost response or a timeout,
/// sends exactly what the first attempt sent, even through a connector the host reopened in between.
/// A request the outside system refused as a whole can be divided: the connector prepares each part
/// once from the request's own bytes, and the host retains and sends each part unchanged in the same
/// way.
#[async_trait]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "connector host drives this contract for admitted records, polls, commits or \
                  acknowledgements"
    )
)]
pub trait RowRequestEmitter: EmitterLifecycle {
    /// Prepares the requests that carry the selected rows, and refuses the rows it cannot carry. A
    /// failure prepares nothing, and the host prepares the same rows again on its next attempt.
    async fn prepare(
        &mut self,
        rows: MappedEmitterRows<'_>,
    ) -> EmitterWriteResult<RowRequestPreparation>;

    /// Sends `requests` in the order they are handed over and answers for each of them by its
    /// identity. A request the connector leaves unanswered stays with the host, which hands it over
    /// again unchanged. A request of several rows that its outside system refuses as a whole, in an
    /// answer naming none of them, can be divided instead of rejected, which ends the write:
    /// [`RowRequestOutcome::divide`].
    async fn publish(&mut self, requests: Vec<EmitterRowRequest>) -> RowRequestOutcome;
}

/// Operations the host owns for acknowledgements retained by an emitter.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "connector host drives this contract for admitted records, polls, commits or \
                  acknowledgements"
    )
)]
pub trait EmitterRecordAcknowledgementServices: Send + Sync + 'static {
    fn acknowledge(&self);
    fn keep_alive(&self);
    fn reject(&self, reason: String);
    fn is_empty(&self) -> bool;
}

struct EmitterRecordAcknowledgementsInner {
    services: Box<dyn EmitterRecordAcknowledgementServices>,
}

/// An opaque handle to acknowledgements whose concrete representation remains in the host.
#[derive(Clone)]
pub struct EmitterRecordAcknowledgements {
    inner: Arc<EmitterRecordAcknowledgementsInner>,
}

impl EmitterRecordAcknowledgements {
    pub fn new(services: impl EmitterRecordAcknowledgementServices) -> Self {
        Self {
            inner: Arc::new(EmitterRecordAcknowledgementsInner {
                services: Box::new(services),
            }),
        }
    }

    pub fn acknowledge(&self) {
        self.inner.services.acknowledge();
    }

    pub fn keep_alive(&self) {
        self.inner.services.keep_alive();
    }

    pub fn reject(&self, reason: String) {
        self.inner.services.reject(reason);
    }

    pub fn is_empty(&self) -> bool {
        self.inner.services.is_empty()
    }
}

/// Error status a connector may update while it retains a live client.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "connector host drives this contract for admitted records, polls, commits or \
                  acknowledgements"
    )
)]
pub trait EmitterTransientErrorStatus: Send + Sync + 'static {
    fn record_transient_error(&self, reason: String, retry_after: Duration);
    /// Publishes a refused connection that requires a change to its configuration.
    fn record_misconfiguration(
        &self,
        _reason: String,
        _retry_after: Duration,
    ) -> error_stack::Result<(), HostServiceError> {
        Err(Report::new(
            HostServiceError::EmitterMisconfigurationStatusNotProvided,
        ))
    }
    fn clear_transient_error(&self);
}

/// Runtime event reporting available to a connector background task.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "connector host drives this contract for admitted records, polls, commits or \
                  acknowledgements"
    )
)]
pub trait EmitterEventReporter: Send + Sync + 'static {
    fn report_error(&self, message: String);
}

/// The directory in which a connector may stage local files before external publication.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "connector host drives this contract for admitted records, polls, commits or \
                  acknowledgements"
    )
)]
pub trait EmitterStagingDirectory: Send + Sync + 'static {
    fn staging_directory(&self) -> PathBuf;
}

/// Node-wide general-error handling for acknowledgements a connector retained.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "connector host drives this contract for admitted records, polls, commits or \
                  acknowledgements"
    )
)]
pub trait EmitterBatchFailureHandler: Send + Sync + 'static {
    /// Reports a failure of `class` that the connector describes in `reason`, which no row of the
    /// batch is at fault for, and refuses `acks` with it; the connector names the class because
    /// only it knows what failed.
    fn handle_batch_failure(
        &self,
        acks: &EmitterRecordAcknowledgements,
        class: MessageErrorClass,
        reason: String,
    );
}

/// The node's bounded executor, through which a connector admits the synchronous work it does
/// itself, such as writing and reading the files it stages or destroying a native client whose
/// destruction waits.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "connector host drives this contract for admitted records, polls, commits or \
                  acknowledgements"
    )
)]
pub trait EmitterBoundedExecution: Send + Sync + 'static {
    fn executor(&self) -> Executor;
    /// The line that counts what the connector holds in `buffer`, or `None` on a host that counts
    /// nothing.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a connector takes the line of each buffer it measures once, when it opens"
        )
    )]
    fn held_buffer_line(&self, _buffer: BufferName) -> Option<HeldLine> {
        None
    }
}

/// Readiness of the exact emitter instance, independent of pending-work failures.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "connector host publishes its retained instance readiness"
    )
)]
pub trait EmitterReadiness: Send + Sync + 'static {
    fn mark_ready(&self);
    fn mark_unready(&self);
}

/// The node's resolver, through which an emitter dials every host it names.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a connector takes the node's resolver while it opens or resumes"
    )
)]
pub trait EmitterNameResolution: Send + Sync + 'static {
    /// The resolver, or `None` on a node that runs without one.
    fn dns(&self) -> Option<DnsResolver>;
}

/// The node's committed outward TLS policy, which every TLS client an emitter builds captures for
/// its handshakes.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a connector takes the node's outward TLS policy while it opens or resumes"
    )
)]
pub trait EmitterOutwardTls: Send + Sync + 'static {
    fn tls_policy(&self) -> OutwardTlsPolicy;
}

/// The end of the host task that drives this exact emitter instance.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a connector takes the end of its instance's task while it opens or resumes"
    )
)]
pub trait EmitterTaskEnd: Send + Sync + 'static {
    /// A token cancelled once the task has ended.
    fn cancellation(&self) -> CancellationToken;

    /// Gives the driver a handle for the instance's terminal receive-limit failure.
    fn client_receive_stop(&self) -> crate::ClientReceiveStop;
}

/// Every service exposed through one emitter host handle.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "connector callbacks use their retained host services"
    )
)]
pub trait EmitterHostServices:
    EmitterTransientErrorStatus
    + EmitterReadiness
    + EmitterEventReporter
    + EmitterStagingDirectory
    + EmitterBatchFailureHandler
    + EmitterBoundedExecution
    + EmitterNameResolution
    + EmitterOutwardTls
    + EmitterTaskEnd
    + EmitterPayloadObserver
    + EmitterSignInObserver
    + crate::ConnectorEventProvider
    + Send
    + Sync
    + 'static
{
}

impl<T> EmitterHostServices for T where
    T: EmitterTransientErrorStatus
        + EmitterReadiness
        + EmitterEventReporter
        + EmitterStagingDirectory
        + EmitterBatchFailureHandler
        + EmitterBoundedExecution
        + EmitterNameResolution
        + EmitterOutwardTls
        + EmitterTaskEnd
        + EmitterPayloadObserver
        + EmitterSignInObserver
        + crate::ConnectorEventProvider
        + Send
        + Sync
        + 'static
{
}

struct EmitterHostInner {
    services: Box<dyn EmitterHostServices>,
}

/// The task-scoped host services a connector may retain without learning a runtime type.
///
/// The handle is the only way an emitter reaches its node: its plan carries configuration and no
/// service. Every method hands over one named service, and the code that calls it declares that
/// service in a `nervix::host_services` contract.
#[derive(Clone)]
#[cfg_attr(
    nervix_lint,
    nervix::value(
        host_handle,
        reason = "the handle an emitter host gives the connector it drives"
    )
)]
pub struct EmitterHost {
    inner: Arc<EmitterHostInner>,
    /// The client the host leased for this emitter before it opened, for an entity whose emitters
    /// share a pool or a sign-in.
    pooled_client: Option<ErasedPooledClientLease>,
    client_places: Option<PooledClientLease<crate::ClientPlaces>>,
    /// The exposition registry served by the endpoint this emitter exposes its metrics through.
    exposition_registry: Option<StdArc<dyn Any + Send + Sync>>,
}

impl EmitterHost {
    pub fn new(services: impl EmitterHostServices) -> Self {
        Self {
            inner: Arc::new(EmitterHostInner {
                services: Box::new(services),
            }),
            pooled_client: None,
            client_places: None,
            exposition_registry: None,
        }
    }

    /// This handle, which also carries the client the host leased for its emitter, which the
    /// emitter takes with [`EmitterHost::pool`]. An entity that waits for request places and shares
    /// a client takes both through one handle.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the host installs one retained lease when it composes an emitter that \
                      shares its client"
        )
    )]
    pub fn with_pool<K: PooledClient>(self, lease: PooledClientLease<K>) -> Self {
        Self {
            pooled_client: Some(lease.erased()),
            ..self
        }
    }

    /// Retains the node's admission limit for the named client used by this emitter.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "retains the request places while the emitter runs"
        )
    )]
    pub fn leasing_client_places(
        services: impl EmitterHostServices,
        lease: PooledClientLease<crate::ClientPlaces>,
    ) -> Self {
        Self {
            client_places: Some(lease),
            ..Self::new(services)
        }
    }

    /// Installs the exposition registry served by the emitter's endpoint before the emitter opens.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the host installs the endpoint's exposition registry when composing the \
                      emitter"
        )
    )]
    pub fn with_exposition_registry<R: Any + Send + Sync + 'static>(
        services: impl EmitterHostServices,
        registry: StdArc<R>,
    ) -> Self {
        Self {
            exposition_registry: Some(StdArc::new(registry)),
            ..Self::new(services)
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::host_service(pool, reason = "hands over the named client's shared request places")
    )]
    pub fn client_places(&self) -> Option<PooledClientLease<crate::ClientPlaces>> {
        self.client_places.clone()
    }

    /// Resolves one declared observation at connector construction.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "resolves a declared event once before publication"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(
            metrics,
            reason = "hands over the recorder of one event the emitter's entity declares"
        )
    )]
    pub fn event_counter(
        &self,
        event: nervix_models::ConnectorEvent,
    ) -> error_stack::Result<crate::ConnectorEventCounter, crate::UndeclaredConnectorEvent> {
        self.inner.services.event_counter(event)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::host_service(
            status,
            reason = "publishes the transient status of the instance's retained client"
        )
    )]
    pub fn record_transient_error(&self, reason: String, retry_after: Duration) {
        self.inner
            .services
            .record_transient_error(reason, retry_after);
    }

    #[cfg_attr(
        nervix_lint,
        nervix::host_service(
            status,
            reason = "publishes a classified configuration failure of the retained client"
        )
    )]
    pub fn record_misconfiguration(
        &self,
        reason: String,
        retry_after: Duration,
    ) -> error_stack::Result<(), HostServiceError> {
        self.inner
            .services
            .record_misconfiguration(reason, retry_after)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::host_service(
            status,
            reason = "withdraws the transient status of the instance's retained client"
        )
    )]
    pub fn clear_transient_error(&self) {
        self.inner.services.clear_transient_error();
    }

    #[cfg_attr(
        nervix_lint,
        nervix::host_service(
            status,
            reason = "withdraws the retained client's error after its connection recovers"
        )
    )]
    pub fn clear_connector_error(&self) {
        self.inner.services.clear_transient_error();
    }

    #[cfg_attr(
        nervix_lint,
        nervix::host_service(readiness, reason = "publishes that the exact instance is ready")
    )]
    pub fn mark_ready(&self) {
        self.inner.services.mark_ready();
    }

    #[cfg_attr(
        nervix_lint,
        nervix::host_service(readiness, reason = "publishes that the exact instance is not ready")
    )]
    pub fn mark_unready(&self) {
        self.inner.services.mark_unready();
    }

    /// Records a native payload once its encoder or file writer has prepared it.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(metrics, reason = "records one prepared native payload")
    )]
    pub fn record_prepared_payload(&self, measurement: EmitterPayloadMeasurement) {
        self.inner.services.record_prepared_payload(measurement);
    }

    /// Reports the existing size divider's candidate halvings, excluding count boundaries.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(metrics, reason = "records the size divider's subdivisions")
    )]
    pub fn record_payload_subdivisions(&self, subdivisions: u64) {
        self.inner
            .services
            .record_payload_subdivisions(subdivisions);
    }

    /// Starts the record of one request the emitter's client signs in with. The record is made
    /// once, when the returned attempt is finished or dropped.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(metrics, reason = "records one request of the client's sign-in")
    )]
    pub fn begin_sign_in(&self, step: SignInStep) -> SignInAttempt<'_> {
        SignInAttempt::begin(&*self.inner.services, step)
    }

    /// Reports the live series count against `MAX SERIES` for a Prometheus exposition emitter.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(
            metrics,
            reason = "records the emitter's live exposition series count against MAX SERIES"
        )
    )]
    pub fn record_exposition_series(&self, active: u64, max_series: std::num::NonZeroU64) {
        self.inner
            .services
            .record_exposition_series(active, max_series);
    }

    #[cfg_attr(
        nervix_lint,
        nervix::host_service(status, reason = "reports an error event of the emitter")
    )]
    pub fn report_error(&self, message: String) {
        self.inner.services.report_error(message);
    }

    #[cfg_attr(
        nervix_lint,
        nervix::host_service(
            staging,
            reason = "hands over the directory a connector stages local files in"
        )
    )]
    pub fn staging_directory(&self) -> PathBuf {
        self.inner.services.staging_directory()
    }

    /// The node's bounded executor. A connector keeps the handle it is given for as long as it
    /// stages work through it.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(executor, reason = "hands over the node's bounded executor")
    )]
    pub fn executor(&self) -> Executor {
        self.inner.services.executor()
    }

    /// The line in which the connector counts what `buffer` holds, for the lifetime of this
    /// instance. The connector takes one for each buffer its entity declares as
    /// [`Measured`](nervix_models::BufferCounting::Measured), when it opens, so a report shows each
    /// of them by itself.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(executor, reason = "reports owned buffers through the node executor")
    )]
    pub fn held_buffer_line(&self, buffer: BufferName) -> Option<HeldLine> {
        self.inner.services.held_buffer_line(buffer)
    }

    /// The node's resolver, through which a connector dials every host it names.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(dns, reason = "hands over the node's resolver")
    )]
    pub fn dns(&self) -> Result<DnsResolver, Report<HostServiceError>> {
        match self.inner.services.dns() {
            Some(dns) => Ok(dns),
            None => Err(Report::new(HostServiceError::DnsNotInstalled)),
        }
    }

    /// The node's committed outward TLS policy, which every TLS client a connector builds captures
    /// for its handshakes.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(
            tls_policy,
            reason = "hands over the node's committed outward TLS policy"
        )
    )]
    pub fn tls_policy(&self) -> OutwardTlsPolicy {
        self.inner.services.tls_policy()
    }

    /// A token cancelled once the host task that drives this exact instance has ended, so work a
    /// connector started beside its publishes can end with it.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(
            cancellation,
            reason = "hands over the end of the host task that drives the instance"
        )
    )]
    pub fn cancellation(&self) -> CancellationToken {
        self.inner.services.cancellation()
    }

    /// Ends this instance on a terminal client failure and reports why its transport stopped.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(
            cancellation,
            reason = "a terminal client failure ends the instance at its host"
        )
    )]
    pub fn client_receive_stop(&self) -> crate::ClientReceiveStop {
        self.inner.services.client_receive_stop()
    }

    /// The pooled client the host leased for this emitter, as the pool type `K` of its connector.
    ///
    /// The host leases the node's shared instance before it opens the emitter, so taking the lease
    /// performs no I/O. The lease gives the interest back when its last clone is dropped.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(
            pool,
            reason = "hands over the pooled client the host leased for the emitter"
        )
    )]
    pub fn pool<K: PooledClient>(&self) -> Result<PooledClientLease<K>, Report<HostServiceError>> {
        match &self.pooled_client {
            Some(lease) => lease.typed(),
            None => Err(Report::new(HostServiceError::PooledClientNotLeased)),
        }
    }

    /// The exposition registry served by the endpoint this emitter exposes metrics through.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a connector takes its endpoint exposition registry once when it opens"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(
            listener,
            reason = "hands over the exposition registry served by the emitter's endpoint"
        )
    )]
    pub fn exposition_registry<R: Any + Send + Sync + 'static>(
        &self,
    ) -> Result<StdArc<R>, Report<HostServiceError>> {
        let Some(registry) = &self.exposition_registry else {
            return Err(Report::new(
                HostServiceError::ExpositionRegistryNotInstalled,
            ));
        };
        registry
            .downcast_ref::<StdArc<R>>()
            .cloned()
            .ok_or_else(|| Report::new(HostServiceError::ExpositionRegistryOfOtherConnector))
    }

    /// Reports a failure of `class` that this connector describes in `reason`, which no row is at
    /// fault for, and refuses the acknowledgements it retained with it.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(
            batch_failures,
            reason = "reports a batch failure and refuses the retained acknowledgements with it"
        )
    )]
    pub fn handle_batch_failure(
        &self,
        acks: &EmitterRecordAcknowledgements,
        class: MessageErrorClass,
        reason: String,
    ) {
        self.inner
            .services
            .handle_batch_failure(acks, class, reason);
    }
}

#[cfg(test)]
#[path = "emitter_tests.rs"]
mod tests;
