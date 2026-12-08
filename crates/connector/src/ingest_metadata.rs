//! The transport headers, typed metadata and transport position an ingestor message carries into
//! the host.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The header trait an ingestor message implements over its own borrowed headers, the
//!   retained copy of headers that must outlive their message, the visit through which a message
//!   hands the host the value of every metadata field its entity declares, the retained copy of
//!   those values and the original payload byte count, and the transport position a decode rejection names.
//! - **Depends on.** The vocabulary's metadata types and timestamps, and the standard library.
//! - **Must not know.** The Arrow columns the host projects these values into, which fields a
//!   program reads, or the VM namespaces programs read them through.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{error::Error, fmt, net::SocketAddr};

use nervix_models::{IngestorMetadataType, Timestamp};
use nervix_primitives::sync::{Arc, StdArc};

/// Transport headers of one ingestor message, visited in the order its entity's declared header model
/// keeps them: as the message carries them for `ordered_repeats`, each name's values together for
/// `repeats_by_name`, one value per name for `last_wins`, and names in ascending byte order for
/// `sorted_by_name`.
///
/// Connectors implement this over their own borrowed message so a group's header builders
/// are appended from the ingestor directly, without an owned header vector per message.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the ingestor host visits transport headers for each admitted record"
    )
)]
pub trait IngestMessageHeaders: Send + Sync {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies a synchronous header visitor; local \
                                   visitor bodies remain analyzed")
    )]
    fn visit(&self, visit: &mut dyn FnMut(&str, &str));
}

/// An ingestor message that carries no transport headers.
pub struct NoIngestHeaders;

impl IngestMessageHeaders for NoIngestHeaders {
    fn visit(&self, _visit: &mut dyn FnMut(&str, &str)) {}
}

/// Transport headers copied out of an ingestor message so they outlive it.
///
/// Only the paths that append after their ingestor message is gone retain headers: the
/// quiesce buffer replays payloads long after the message was dropped, and a WebSocket
/// session carries its handshake headers into every later frame. Every other connector
/// appends from the borrowed message instead.
#[derive(Clone, Debug)]
pub struct RetainedIngestHeaders(Vec<(String, String)>);

impl RetainedIngestHeaders {
    /// Takes already validated transport header pairs in their declared order.
    pub fn from_pairs(pairs: Vec<(String, String)>) -> Self {
        Self(pairs)
    }

    /// Copies the headers an ingestor message carries right now.
    pub fn capture(headers: &dyn IngestMessageHeaders) -> Self {
        let mut retained = Vec::new();
        headers.visit(&mut |name, value| retained.push((name.to_string(), value.to_string())));
        Self(retained)
    }

    /// The headers of an ingestor that carries none.
    pub fn none() -> Self {
        Self(Vec::new())
    }
}

impl IngestMessageHeaders for RetainedIngestHeaders {
    fn visit(&self, visit: &mut dyn FnMut(&str, &str)) {
        for (name, value) in &self.0 {
            visit(name, value);
        }
    }
}

/// How an ingestor message lends the host its transport headers.
#[derive(Clone, Copy)]
pub enum IngestRowHeaders<'a> {
    /// Headers the message lends for as long as it lives, which the host copies when it must keep
    /// them after the message is gone.
    Borrowed(&'a dyn IngestMessageHeaders),
    /// A snapshot the message shares with the other messages of its connection, which the host
    /// keeps by reference rather than copying it per message.
    Shared(&'a Arc<RetainedIngestHeaders>),
}

impl<'a> IngestRowHeaders<'a> {
    /// The headers of a message that carries none.
    pub const NONE: IngestRowHeaders<'static> = IngestRowHeaders::Borrowed(&NoIngestHeaders);

    /// The headers themselves, however the message lends them.
    pub fn headers(self) -> &'a dyn IngestMessageHeaders {
        match self {
            Self::Borrowed(headers) => headers,
            Self::Shared(headers) => headers.as_ref(),
        }
    }
}

/// Where a message's metadata values go: exactly one call for each field its entity declares, in
/// the order the declaration lists them: the call of the field's declared type, `absent` where the
/// message carries no value, `unrepresentable` where its declared type cannot hold the value, or
/// `invalid` where its transport cannot supply a valid value. A `deferred` call supplies one of
/// these only if the sink requests the field.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the ingestor host appends the metadata a program reads for each admitted record"
    )
)]
pub trait IngestMetadataValues {
    /// Produces one field of type `ty` only when its value is needed. The callback emits exactly
    /// one value through this sink. An owned capture requests every field; a projection requests
    /// only the fields its programs read.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the connector supplies a synchronous, borrowed field producer")
    )]
    fn deferred(&mut self, ty: IngestorMetadataType, emit: &dyn Fn(&mut dyn IngestMetadataValues));
    /// The value of a `STRING` field.
    fn string(&mut self, value: &str);
    /// The value of a `STRING` field the message writes in place rather than holding as text, such
    /// as a socket address, so that no text is allocated for it per message.
    fn rendered(&mut self, value: &dyn fmt::Display);
    /// The value of a `BYTES` field.
    fn bytes(&mut self, value: &[u8]);
    /// The value of a `BOOL` field.
    fn bool(&mut self, value: bool);
    /// The value of a `U8` field.
    fn u8(&mut self, value: u8);
    /// The value of a `U16` field.
    fn u16(&mut self, value: u16);
    /// The value of a `U32` field.
    fn u32(&mut self, value: u32);
    /// The value of an `I32` field.
    fn i32(&mut self, value: i32);
    /// The value of an `I64` field.
    fn i64(&mut self, value: i64);
    /// The value of a `U64` field.
    fn u64(&mut self, value: u64);
    /// The value of a `DATETIME` field.
    fn datetime(&mut self, value: Timestamp);
    /// The message carries no value for the field, which reads as a typed null.
    fn absent(&mut self);
    /// The message carries a value for a field of type `ty` that `ty` cannot hold, such as an
    /// instant after the last one a `DATETIME` holds, and `value` describes it as its transport
    /// wrote it, never with payload content. The host refuses the message where a program reads
    /// the field and refuses nothing where none does: the value never reads as null.
    fn unrepresentable(&mut self, ty: IngestorMetadataType, value: &dyn fmt::Display);
    /// The transport cannot supply a valid value for this field. Its typed cause survives capture
    /// and replay and becomes a row refusal only where a program reads the field.
    fn invalid(&mut self, ty: IngestorMetadataType, failure: &IngestMetadataFailure);
}

/// An immutable typed transport-field failure shared by retained metadata and its replay.
/// Equality identifies the same failure instance, which a capture and its clones retain together.
/// The thin shared pointer fits the existing scalar and projection-refusal slots. Valid values
/// and fields no program requests create no failure allocation.
#[derive(Clone, Debug)]
pub struct IngestMetadataFailure(StdArc<Box<dyn Error + Send + Sync>>);

impl IngestMetadataFailure {
    pub fn new(error: impl Error + Send + Sync + 'static) -> Self {
        Self(StdArc::new(Box::new(error)))
    }

    /// The original typed error, including its source chain.
    pub fn error(&self) -> &(dyn Error + Send + Sync + 'static) {
        self.0.as_ref().as_ref()
    }
}

impl PartialEq for IngestMetadataFailure {
    fn eq(&self, other: &Self) -> bool {
        StdArc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for IngestMetadataFailure {}

/// The typed metadata of one ingestor message, which hands the host the value of every field the
/// message's entity declares.
///
/// Connectors implement this over their own borrowed message, as they implement
/// [`IngestMessageHeaders`], so the host appends the values a program reads straight into its
/// columns, without an owned row per message.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the ingestor host visits the metadata a program reads for each admitted record"
    )
)]
pub trait IngestMessageMetadata: Send + Sync {
    /// The original transport body length, retained independently of decoding and row selection.
    /// The host reads it only when projecting `payload.bytes` or retaining this message.
    fn payload_bytes(&self) -> usize;

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the synchronous value sink; local sink \
                                   bodies remain analyzed")
    )]
    fn visit_metadata(&self, values: &mut dyn IngestMetadataValues);
}

/// The metadata of a message whose entity declares no metadata field.
pub struct NoIngestMetadata(pub usize);

impl IngestMessageMetadata for NoIngestMetadata {
    fn payload_bytes(&self) -> usize {
        self.0
    }
    fn visit_metadata(&self, _values: &mut dyn IngestMetadataValues) {}
}

/// One metadata value of a message, owned so it outlives the message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RetainedIngestMetadataValue {
    /// The message carried no value for the field.
    Absent,
    String(String),
    Bytes(Vec<u8>),
    Bool(bool),
    U8(u8),
    U16(u16),
    U32(u32),
    I32(i32),
    I64(i64),
    U64(u64),
    Datetime(Timestamp),
    /// The message carried a value its field's declared type `ty` cannot hold, which `value`
    /// describes as its transport wrote it.
    Unrepresentable {
        ty: IngestorMetadataType,
        value: String,
    },
    /// The field could not be read, with its original typed cause retained.
    Invalid {
        ty: IngestorMetadataType,
        failure: IngestMetadataFailure,
    },
}

impl RetainedIngestMetadataValue {
    /// The declared type this value is for, or `None` for a field the message carried no value
    /// for, which fits a field of any type.
    pub fn ty(&self) -> Option<IngestorMetadataType> {
        match self {
            Self::Absent => None,
            Self::String(_) => Some(IngestorMetadataType::String),
            Self::Bytes(_) => Some(IngestorMetadataType::Bytes),
            Self::Bool(_) => Some(IngestorMetadataType::Bool),
            Self::U8(_) => Some(IngestorMetadataType::U8),
            Self::U16(_) => Some(IngestorMetadataType::U16),
            Self::U32(_) => Some(IngestorMetadataType::U32),
            Self::I32(_) => Some(IngestorMetadataType::I32),
            Self::I64(_) => Some(IngestorMetadataType::I64),
            Self::U64(_) => Some(IngestorMetadataType::U64),
            Self::Datetime(_) => Some(IngestorMetadataType::Datetime),
            Self::Unrepresentable { ty, .. } => Some(*ty),
            Self::Invalid { ty, .. } => Some(*ty),
        }
    }
}

/// The metadata values of a message copied out of it, in its entity's declared order, so they
/// outlive it: the quiesce buffer replays them long after the message was dropped, and a paced
/// ingestor returns its poll's messages owned.
///
/// A clone shares the values rather than copying them, so messages that carry the same values, such
/// as the samples of one poll, hold them once however many there are. A declaration without fields
/// holds nothing, so an entity that declares none allocates nothing per message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetainedIngestMetadata {
    fields: Option<Arc<[RetainedIngestMetadataValue]>>,
    payload_bytes: usize,
}

impl RetainedIngestMetadata {
    /// Copies the values `metadata` hands over right now.
    pub fn capture(metadata: &dyn IngestMessageMetadata) -> Self {
        let mut values = Vec::new();
        metadata.visit_metadata(&mut RetainedIngestMetadataCapture(&mut values));
        Self::from_values(metadata.payload_bytes(), values)
    }

    /// The metadata of a message whose entity declares no metadata field.
    pub fn none(payload_bytes: usize) -> Self {
        Self {
            fields: None,
            payload_bytes,
        }
    }

    /// The values, in declared order, of a message a connector already holds owned.
    pub fn from_values(payload_bytes: usize, values: Vec<RetainedIngestMetadataValue>) -> Self {
        if values.is_empty() {
            return Self::none(payload_bytes);
        }
        Self {
            fields: Some(Arc::from(values)),
            payload_bytes,
        }
    }

    /// The retained values in declared order.
    pub fn values(&self) -> &[RetainedIngestMetadataValue] {
        match &self.fields {
            Some(values) => values,
            None => &[],
        }
    }
}

impl IngestMessageMetadata for RetainedIngestMetadata {
    fn payload_bytes(&self) -> usize {
        self.payload_bytes
    }
    fn visit_metadata(&self, values: &mut dyn IngestMetadataValues) {
        visit_retained_values(self.values(), values);
    }
}

/// The metadata of a message whose payload arrives after the message was taken in, such as a
/// polled answer read value by value as it arrives: the values of the fields its entity
/// declares, without the payload's size, which is not known while its messages flow.
///
/// Its entity refuses every read of `payload.bytes` when a codec reads the payload as it
/// arrives, and the host retains no such message: a pause that keeps one reads its payload whole
/// first and retains it with its size, through [`Self::retained`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArrivingIngestMetadata {
    fields: Option<Arc<[RetainedIngestMetadataValue]>>,
}

impl ArrivingIngestMetadata {
    /// The values, in declared order, of a message whose payload is still arriving.
    pub fn from_values(values: Vec<RetainedIngestMetadataValue>) -> Self {
        if values.is_empty() {
            return Self { fields: None };
        }
        Self {
            fields: Some(Arc::from(values)),
        }
    }

    /// The same values with the size of the payload, once all `payload_bytes` of it arrived.
    pub fn retained(&self, payload_bytes: usize) -> RetainedIngestMetadata {
        RetainedIngestMetadata {
            fields: self.fields.clone(),
            payload_bytes,
        }
    }

    /// The values in declared order.
    pub fn values(&self) -> &[RetainedIngestMetadataValue] {
        match &self.fields {
            Some(values) => values,
            None => &[],
        }
    }
}

impl IngestMessageMetadata for ArrivingIngestMetadata {
    /// A payload still arriving has no size. Nothing asks for it: its entity refuses
    /// `payload.bytes` with a codec that reads the payload as it arrives, a polled entity takes no
    /// `RATE LIMIT`, and the host retains such a message only through [`Self::retained`].
    fn payload_bytes(&self) -> usize {
        unreachable!(
            "no projection, allowance or retention reads the size of a payload still arriving"
        )
    }
    fn visit_metadata(&self, values: &mut dyn IngestMetadataValues) {
        visit_retained_values(self.values(), values);
    }
}

/// Hands `retained` values, in declared order, to `values`.
fn visit_retained_values(
    retained: &[RetainedIngestMetadataValue],
    values: &mut dyn IngestMetadataValues,
) {
    for value in retained {
        match value {
            RetainedIngestMetadataValue::Absent => values.absent(),
            RetainedIngestMetadataValue::String(value) => values.string(value),
            RetainedIngestMetadataValue::Bytes(value) => values.bytes(value),
            RetainedIngestMetadataValue::Bool(value) => values.bool(*value),
            RetainedIngestMetadataValue::U8(value) => values.u8(*value),
            RetainedIngestMetadataValue::U16(value) => values.u16(*value),
            RetainedIngestMetadataValue::U32(value) => values.u32(*value),
            RetainedIngestMetadataValue::I32(value) => values.i32(*value),
            RetainedIngestMetadataValue::I64(value) => values.i64(*value),
            RetainedIngestMetadataValue::U64(value) => values.u64(*value),
            RetainedIngestMetadataValue::Datetime(value) => values.datetime(*value),
            RetainedIngestMetadataValue::Unrepresentable { ty, value } => {
                values.unrepresentable(*ty, value);
            }
            RetainedIngestMetadataValue::Invalid { ty, failure } => {
                values.invalid(*ty, failure);
            }
        }
    }
}

/// Appends every value a message hands over to the owned copy being taken of it.
struct RetainedIngestMetadataCapture<'a>(&'a mut Vec<RetainedIngestMetadataValue>);

impl IngestMetadataValues for RetainedIngestMetadataCapture<'_> {
    fn deferred(
        &mut self,
        _ty: IngestorMetadataType,
        emit: &dyn Fn(&mut dyn IngestMetadataValues),
    ) {
        emit(self);
    }

    fn string(&mut self, value: &str) {
        self.0
            .push(RetainedIngestMetadataValue::String(value.to_string()));
    }

    fn rendered(&mut self, value: &dyn fmt::Display) {
        self.0
            .push(RetainedIngestMetadataValue::String(value.to_string()));
    }

    fn bytes(&mut self, value: &[u8]) {
        self.0
            .push(RetainedIngestMetadataValue::Bytes(value.to_vec()));
    }

    fn bool(&mut self, value: bool) {
        self.0.push(RetainedIngestMetadataValue::Bool(value));
    }

    fn u8(&mut self, value: u8) {
        self.0.push(RetainedIngestMetadataValue::U8(value));
    }

    fn u16(&mut self, value: u16) {
        self.0.push(RetainedIngestMetadataValue::U16(value));
    }

    fn u32(&mut self, value: u32) {
        self.0.push(RetainedIngestMetadataValue::U32(value));
    }

    fn i32(&mut self, value: i32) {
        self.0.push(RetainedIngestMetadataValue::I32(value));
    }

    fn i64(&mut self, value: i64) {
        self.0.push(RetainedIngestMetadataValue::I64(value));
    }

    fn u64(&mut self, value: u64) {
        self.0.push(RetainedIngestMetadataValue::U64(value));
    }

    fn datetime(&mut self, value: Timestamp) {
        self.0.push(RetainedIngestMetadataValue::Datetime(value));
    }

    fn absent(&mut self) {
        self.0.push(RetainedIngestMetadataValue::Absent);
    }

    fn unrepresentable(&mut self, ty: IngestorMetadataType, value: &dyn fmt::Display) {
        self.0.push(RetainedIngestMetadataValue::Unrepresentable {
            ty,
            value: value.to_string(),
        });
    }

    fn invalid(&mut self, ty: IngestorMetadataType, failure: &IngestMetadataFailure) {
        self.0.push(RetainedIngestMetadataValue::Invalid {
            ty,
            failure: failure.clone(),
        });
    }
}

/// Where on its transport a message was read, which a decode rejection of its payload names.
///
/// A position is the transport's own coordinate, never a header value its sender wrote, and only
/// the transports that give one name it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IngestTransportPosition<'a> {
    /// The topic, partition and offset of a Kafka record.
    Kafka {
        topic: &'a str,
        partition: i32,
        offset: i64,
    },
    /// The peer a syslog frame came from.
    Syslog { peer: SocketAddr },
}

/// One message's ingest metadata, read from its ingestor message: the values of its entity's
/// declared metadata fields, its transport headers and, where its transport names one, its
/// position.
///
/// The parts borrow the ingestor message, so copying a row copies only those borrows.
#[derive(Clone, Copy)]
pub struct IngestMetadataRow<'a> {
    pub fields: &'a dyn IngestMessageMetadata,
    pub headers: IngestRowHeaders<'a>,
    pub position: Option<IngestTransportPosition<'a>>,
}

impl<'a> IngestMetadataRow<'a> {
    /// The row of a message that lends its headers alone: its entity declares no metadata field and
    /// its transport names no position.
    pub fn headers(
        headers: &'a dyn IngestMessageHeaders,
        fields: &'a dyn IngestMessageMetadata,
    ) -> Self {
        Self {
            fields,
            headers: IngestRowHeaders::Borrowed(headers),
            position: None,
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::net::SocketAddr;

    use nervix_models::{IngestorMetadataType, Timestamp};

    use super::{
        IngestMessageMetadata, IngestMetadataRow, IngestMetadataValues, IngestRowHeaders,
        NoIngestHeaders, NoIngestMetadata, RetainedIngestMetadata, RetainedIngestMetadataValue,
    };

    /// A message whose entity declares one field of every type, in a fixed order.
    struct EveryType {
        peer: SocketAddr,
        observed_at: Timestamp,
    }

    impl IngestMessageMetadata for EveryType {
        fn payload_bytes(&self) -> usize {
            0
        }

        fn visit_metadata(&self, values: &mut dyn IngestMetadataValues) {
            values.string("orders");
            values.rendered(&self.peer);
            values.bytes(b"key");
            values.bool(true);
            values.u8(u8::MAX);
            values.u16(206);
            values.u32(u32::MAX);
            values.i32(-3);
            values.i64(42);
            values.u64(u64::MAX);
            values.datetime(self.observed_at);
            values.absent();
            values.unrepresentable(IngestorMetadataType::Datetime, &self.peer);
        }
    }

    #[test]
    fn a_retained_copy_visits_every_value_in_the_order_its_message_handed_them_over() {
        let message = EveryType {
            peer: SocketAddr::from(([127, 0, 0, 1], 514)),
            observed_at: Timestamp::from_unix_nanos(1_234),
        };

        let retained = RetainedIngestMetadata::capture(&message);

        assert_eq!(
            retained.values(),
            [
                RetainedIngestMetadataValue::String("orders".to_string()),
                RetainedIngestMetadataValue::String("127.0.0.1:514".to_string()),
                RetainedIngestMetadataValue::Bytes(b"key".to_vec()),
                RetainedIngestMetadataValue::Bool(true),
                RetainedIngestMetadataValue::U8(u8::MAX),
                RetainedIngestMetadataValue::U16(206),
                RetainedIngestMetadataValue::U32(u32::MAX),
                RetainedIngestMetadataValue::I32(-3),
                RetainedIngestMetadataValue::I64(42),
                RetainedIngestMetadataValue::U64(u64::MAX),
                RetainedIngestMetadataValue::Datetime(Timestamp::from_unix_nanos(1_234)),
                RetainedIngestMetadataValue::Absent,
                RetainedIngestMetadataValue::Unrepresentable {
                    ty: IngestorMetadataType::Datetime,
                    value: "127.0.0.1:514".to_string(),
                },
            ]
        );
        let mut types = Vec::new();
        for value in retained.values() {
            types.push(value.ty());
        }
        assert_eq!(
            types,
            [
                Some(IngestorMetadataType::String),
                Some(IngestorMetadataType::String),
                Some(IngestorMetadataType::Bytes),
                Some(IngestorMetadataType::Bool),
                Some(IngestorMetadataType::U8),
                Some(IngestorMetadataType::U16),
                Some(IngestorMetadataType::U32),
                Some(IngestorMetadataType::I32),
                Some(IngestorMetadataType::I64),
                Some(IngestorMetadataType::U64),
                Some(IngestorMetadataType::Datetime),
                None,
                Some(IngestorMetadataType::Datetime),
            ]
        );
        assert_eq!(RetainedIngestMetadata::capture(&retained), retained);
    }

    /// The samples of one poll carry the same values, so a clone per sample must not cost a copy of
    /// them.
    #[test]
    fn a_clone_shares_its_values_with_the_copy_it_came_from() {
        let retained = RetainedIngestMetadata::from_values(
            0,
            vec![
                RetainedIngestMetadataValue::String("up".to_string()),
                RetainedIngestMetadataValue::Datetime(Timestamp::from_unix_nanos(1_234)),
            ],
        );

        let clone = retained.clone();

        assert_eq!(clone, retained);
        assert_eq!(clone.values().as_ptr(), retained.values().as_ptr());
    }

    #[test]
    fn payload_size_retention_without_metadata_allocates_no_value_list() {
        let retained = RetainedIngestMetadata::capture(&NoIngestMetadata(1_337));
        assert!(retained.fields.is_none());
        assert_eq!(retained.payload_bytes(), 1_337);
        assert_eq!(retained.clone().payload_bytes(), 1_337);
    }

    #[test]
    fn a_message_without_declared_fields_or_headers_hands_over_nothing() {
        assert!(
            RetainedIngestMetadata::capture(&NoIngestMetadata(0))
                .values()
                .is_empty()
        );
        assert_eq!(
            RetainedIngestMetadata::none(0),
            RetainedIngestMetadata::from_values(0, Vec::new())
        );

        let row = IngestMetadataRow::headers(&NoIngestHeaders, &NoIngestMetadata(0));
        assert!(
            RetainedIngestMetadata::capture(row.fields)
                .values()
                .is_empty()
        );
        assert!(row.position.is_none());
        let mut visited = 0;
        row.headers.headers().visit(&mut |_, _| visited += 1);
        IngestRowHeaders::NONE
            .headers()
            .visit(&mut |_, _| visited += 1);
        assert_eq!(visited, 0);
    }
}
