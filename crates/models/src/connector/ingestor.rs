//! The external transports an ingestor reads, and what every one of them declares.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The union of transport ingestor Models and the kind that names every ingestor pair,
//!   the declaration each ingestor entity makes whatever its statement says, the contract the body
//!   of an ingestor statement fulfils, the union of the alterations an `ALTER … INGESTOR` statement
//!   holds, and the quiesce, delivery and acknowledgement vocabulary those bodies share.
//! - **Depends on.** The connector modules' entity Models and alterations, the metadata
//!   namespaces, the shapes a declaration is written in, and the names a body references.
//! - **Must not know.** How an ingestor is opened, polled, quiesced or acknowledged at run time.
//!
//! The head of an ingestor statement names the pair it reads, so an alteration holds the
//! operations of one pair's entity Model and can set no ingestor of another pair.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{
    fmt::{Display, Formatter},
    num::{NonZeroU16, NonZeroU64},
};

use error_stack::Report;
use meticulous::OptionExt as _;
use rkyv::{
    Archive, Deserialize as RkyvDeserialize, Place, Serialize as RkyvSerialize,
    primitive::ArchivedU64, rancor::Fallible,
};
use serde::{Deserialize, Serialize};
use strum::{AsRefStr, EnumIter};

use super::{
    ChoiceRequirement, ClientIngestorAlteration, DeclaredBounds, ExternalAnswers,
    ExternalOutcomeDeclaration, HeaderModel, HttpIngestor, HttpRequestIngestorAlteration,
    IngestorHostPolicy, KafkaIngestor, KafkaTopicIngestorAlteration, LocatorDeclaration,
    MqttIngestor, MqttTopicIngestorAlteration, NatsIngestor, NatsSubjectIngestorAlteration,
    OptionDeclaration, PrometheusIngestor, PrometheusQueryIngestorAlteration, PulsarIngestor,
    PulsarTopicIngestorAlteration, QuiescedIntake, RabbitMqIngestor,
    RabbitMqQueueIngestorAlteration, RedisIngestor, RedisIngestorAlteration, RuntimeCapability,
    SqsIngestor, SqsQueueIngestorAlteration, SyslogIngestor, SyslogListenerIngestorAlteration,
    WebsocketsIngestor, WebsocketsIngestorAlteration, WrittenChoice, ZeroMqIngestor,
    ZeroMqPullIngestorAlteration,
    entity_union::{entity_union, ingestor_alteration_union},
};
use crate::{
    AlterIngestorError, ClientName, ConnectorKind, EndpointName, EndpointType, IngestorEntityKind,
    IngestorInput, IngestorMetadataDeclaration, Model, ModelKind, ModelName, RetryPolicy,
};

/// How an entity may instantiate its intake; a single ingestor has no `INSTANCES` clause.
///
/// Only an entity whose transport keeps partitions, which Nervix observes, can follow them. A
/// transport without partitions offers its readers nothing of their own to read, so they compete
/// for the same source and the entity declares a fixed count only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr)]
#[strum(serialize_all = "snake_case")]
pub enum IngestorInstancingCapability {
    Single,
    /// A fixed count of instances, which compete for the same source.
    Instances,
    /// A fixed count, or `INSTANCES PER TRANSPORT PARTITION`: one instance per partition of the
    /// parametrizer its routes parametrize by, with the transport's partitions dealt among them.
    PerTransportPartition {
        /// The choices of the entity's options a statement must make to write `INSTANCES PER
        /// TRANSPORT PARTITION`, such as the domain-owned offsets each instance of a Kafka topic
        /// keeps for the partitions dealt to it. Empty where every statement can write it.
        requires: &'static [ChoiceRequirement],
        /// The choices of the entity's options a statement must make to write a fixed count above
        /// one, whose instances compete for the whole source, such as the Pulsar subscription
        /// types more than one consumer reads at a time. Empty where every statement can write
        /// any count.
        competing_requires: &'static [ChoiceRequirement],
    },
}

impl IngestorInstancingCapability {
    pub const fn permits(self, instances: IngestorInstances) -> bool {
        matches!(
            (self, instances),
            (
                Self::Instances | Self::PerTransportPartition { .. },
                IngestorInstances::Count(_)
            ) | (
                Self::PerTransportPartition { .. },
                IngestorInstances::PerTransportPartition
            )
        )
    }

    /// The choices of the entity's options a statement must make to write `instances`: none for one
    /// instance, and what the entity declares for a fixed count above one and for the
    /// transport-partition form. A form this capability does not permit requires nothing here,
    /// because the grammar refuses it.
    pub const fn requires(self, instances: IngestorInstances) -> &'static [ChoiceRequirement] {
        match (self, instances) {
            (
                Self::PerTransportPartition { requires, .. },
                IngestorInstances::PerTransportPartition,
            ) => requires,
            (Self::PerTransportPartition { .. }, IngestorInstances::Count(_))
                if instances.competes() =>
            {
                self.competing_requires()
            }
            (
                Self::Single | Self::Instances | Self::PerTransportPartition { .. },
                IngestorInstances::Count(_),
            )
            | (Self::Single | Self::Instances, IngestorInstances::PerTransportPartition) => &[],
        }
    }

    /// The choices of the entity's options a statement must make to write a fixed count above one,
    /// whose instances compete for the whole source. A capability that declares none leaves every
    /// count to every statement.
    pub const fn competing_requires(self) -> &'static [ChoiceRequirement] {
        match self {
            Self::PerTransportPartition {
                competing_requires, ..
            } => competing_requires,
            Self::Single | Self::Instances => &[],
        }
    }
}

/// The intake units an instance-capable ingestor declares. Fixed counts retain their full-width
/// positive count; the transport-partition form takes the constructed parametrizer's partition
/// count and deals the transport's partitions among its instances.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum IngestorInstances {
    Count(NonZeroU64),
    PerTransportPartition,
}

impl IngestorInstances {
    pub const ONE: Self = Self::Count(NonZeroU64::MIN);

    pub const fn choice(self) -> &'static str {
        match self {
            Self::Count(_) => "<count>",
            Self::PerTransportPartition => "PER TRANSPORT PARTITION",
        }
    }

    /// Whether this declares instances that compete for the whole source: a fixed count above one.
    /// One instance competes with none, and the transport-partition form deals the transport's
    /// partitions among its instances instead.
    pub const fn competes(self) -> bool {
        match self {
            Self::Count(count) => count.get() > 1,
            Self::PerTransportPartition => false,
        }
    }

    /// Zero encodes the transport-partition form; every positive value encodes its exact count.
    fn archive_count(self) -> u64 {
        match self {
            Self::Count(count) => count.get(),
            Self::PerTransportPartition => 0,
        }
    }
}

impl Archive for IngestorInstances {
    type Archived = ArchivedU64;
    type Resolver = <u64 as Archive>::Resolver;

    fn resolve(&self, resolver: Self::Resolver, out: Place<Self::Archived>) {
        self.archive_count().resolve(resolver, out);
    }
}

impl<S: Fallible + ?Sized> RkyvSerialize<S> for IngestorInstances
where
    u64: RkyvSerialize<S>,
{
    fn serialize(&self, serializer: &mut S) -> Result<Self::Resolver, S::Error> {
        RkyvSerialize::serialize(&self.archive_count(), serializer)
    }
}

impl<D: Fallible + ?Sized> RkyvDeserialize<IngestorInstances, D> for ArchivedU64 {
    fn deserialize(&self, _deserializer: &mut D) -> Result<IngestorInstances, D::Error> {
        let count = self.to_native();
        Ok(match count {
            0 => IngestorInstances::PerTransportPartition,
            _ => IngestorInstances::Count(
                NonZeroU64::new(count).verified("the transport-partition zero case returned above"),
            ),
        })
    }
}

impl Display for IngestorInstances {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Count(count) => count.fmt(f),
            Self::PerTransportPartition => f.write_str("PER TRANSPORT PARTITION"),
        }
    }
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum IngestQuiesceOverflow {
    DropOldest,
    DropNewest,
}

/// When an endpoint answers for a request that fits in its pause buffer.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum EndpointPauseResponse {
    Immediate,
    AfterResume,
}

impl EndpointPauseResponse {
    pub const fn phrase(self) -> &'static str {
        match self {
            Self::Immediate => "RESPOND IMMEDIATE",
            Self::AfterResume => "RESPOND AFTER RESUME",
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum IngestQuiesceMode {
    Suspend,
    Buffer {
        max_size: String,
        overflow: IngestQuiesceOverflow,
    },
    Drop,
    Reject {
        retry_after: String,
    },
    EndpointBuffer {
        max_size: String,
        response: EndpointPauseResponse,
    },
}

impl IngestQuiesceMode {
    pub const fn kind_label(&self) -> &'static str {
        self.kind().keyword()
    }

    /// Which of the quiesce modes this one is, whatever sizes and durations it writes.
    pub const fn kind(&self) -> IngestQuiesceKind {
        match self {
            Self::Suspend => IngestQuiesceKind::Suspend,
            Self::Buffer { .. } => IngestQuiesceKind::Buffer,
            Self::Drop => IngestQuiesceKind::Drop,
            Self::Reject { .. } => IngestQuiesceKind::Reject,
            Self::EndpointBuffer {
                response: EndpointPauseResponse::Immediate,
                ..
            } => IngestQuiesceKind::EndpointBufferImmediate,
            Self::EndpointBuffer {
                response: EndpointPauseResponse::AfterResume,
                ..
            } => IngestQuiesceKind::EndpointBufferAfterResume,
        }
    }
}

/// The quiesce modes an `ON QUIESCE` clause names, whatever sizes and durations it writes.
///
/// An endpoint buffers what it admits without an overflow choice, so its buffer is a kind of its
/// own, which only an endpoint can honor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, EnumIter)]
pub enum IngestQuiesceKind {
    Suspend,
    Buffer,
    Drop,
    Reject,
    EndpointBufferImmediate,
    EndpointBufferAfterResume,
}

impl IngestQuiesceKind {
    /// The control value of the declared quiesce keyword in a visual editor.
    pub fn form_key(self) -> String {
        self.keyword().to_ascii_lowercase().replace(' ', "-")
    }

    /// The keyword that opens the mode after `ON QUIESCE`.
    pub const fn keyword(self) -> &'static str {
        match self {
            Self::Suspend => "SUSPEND",
            Self::Buffer => "BUFFER",
            Self::Drop => "DROP",
            Self::Reject => "REJECT",
            Self::EndpointBufferImmediate => "BUFFER RESPOND IMMEDIATE",
            Self::EndpointBufferAfterResume => "BUFFER RESPOND AFTER RESUME",
        }
    }

    /// The mode written in full after `ON QUIESCE`, as documentation and generated statements
    /// write it.
    pub const fn example(self) -> &'static str {
        match self {
            Self::Suspend => "SUSPEND",
            Self::Buffer => "BUFFER MAX SIZE 64MiB ON OVERFLOW DROP OLDEST",
            Self::Drop => "DROP",
            Self::Reject => "REJECT RETRY AFTER 5s",
            Self::EndpointBufferImmediate => "BUFFER MAX SIZE 64MiB RESPOND IMMEDIATE",
            Self::EndpointBufferAfterResume => "BUFFER MAX SIZE 64MiB RESPOND AFTER RESUME",
        }
    }

    /// The response choice written by an endpoint buffer.
    pub const fn endpoint_response(self) -> Option<EndpointPauseResponse> {
        match self {
            Self::EndpointBufferImmediate => Some(EndpointPauseResponse::Immediate),
            Self::EndpointBufferAfterResume => Some(EndpointPauseResponse::AfterResume),
            Self::Suspend | Self::Buffer | Self::Drop | Self::Reject => None,
        }
    }
}

/// One quiesce mode an entity's transport can honor, and the option choices it needs written
/// beside it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeclaredQuiesce {
    pub kind: IngestQuiesceKind,
    /// The choices of the entity's options a statement must make for its ingestor to honor this
    /// mode, such as the persistent session at QoS 1 an MQTT broker keeps messages for.
    pub requires: &'static [ChoiceRequirement],
    /// The delivery mode this clause requires, where an entity restricts the pairing.
    delivery: Option<IngestDeliveryKind>,
}

impl DeclaredQuiesce {
    pub const SUSPEND: Self = Self::honoring(IngestQuiesceKind::Suspend);
    pub const BUFFER: Self = Self::honoring(IngestQuiesceKind::Buffer);
    pub const DROP: Self = Self::honoring(IngestQuiesceKind::Drop);
    pub const REJECT: Self = Self::honoring(IngestQuiesceKind::Reject);
    pub const ENDPOINT_BUFFER_IMMEDIATE: Self = Self {
        delivery: Some(IngestDeliveryKind::NoAck),
        ..Self::honoring(IngestQuiesceKind::EndpointBufferImmediate)
    };
    pub const ENDPOINT_BUFFER_AFTER_RESUME: Self =
        Self::honoring(IngestQuiesceKind::EndpointBufferAfterResume);
    pub const ACKNOWLEDGED_ENDPOINT_BUFFER_AFTER_RESUME: Self = Self {
        delivery: Some(IngestDeliveryKind::AckRequest),
        ..Self::ENDPOINT_BUFFER_AFTER_RESUME
    };

    /// A quiesce mode every statement of the entity can name.
    const fn honoring(kind: IngestQuiesceKind) -> Self {
        Self {
            kind,
            requires: &[],
            delivery: None,
        }
    }

    pub fn allows_delivery(self, kind: IngestDeliveryKind) -> bool {
        self.delivery.is_none_or(|required| required == kind)
    }

    /// This mode, honored only where a statement makes the `requires` choices.
    pub const fn requiring(self, requires: &'static [ChoiceRequirement]) -> Self {
        Self { requires, ..self }
    }
}

/// The acknowledgement an ingestor's `MODE` clause names, whatever window and durations it
/// writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, EnumIter)]
pub enum IngestDeliveryKind {
    NoAck,
    /// Each endpoint request waits independently, within its declared request window.
    AckRequest,
    AckSequential,
    AckParallel,
}

impl IngestDeliveryKind {
    /// The control value of the declared delivery phrase in a visual editor.
    pub fn form_key(self) -> String {
        self.phrase().to_ascii_lowercase().replace(' ', "-")
    }

    /// Whether delivery waits for a downstream acknowledgement.
    pub const fn acknowledged(self) -> bool {
        match self {
            Self::NoAck => false,
            Self::AckRequest | Self::AckSequential | Self::AckParallel => true,
        }
    }

    /// How a `MODE` clause names it.
    pub const fn phrase(self) -> &'static str {
        match self {
            Self::NoAck => "NO ACK",
            Self::AckRequest => "ACK",
            Self::AckSequential => "ACK SEQUENTIAL",
            Self::AckParallel => "ACK PARALLEL",
        }
    }
}

/// One delivery mode an entity's ingestors may name, and the option choices it needs written
/// beside it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeclaredDelivery {
    pub kind: IngestDeliveryKind,
    /// The mode written in full after `MODE`, as documentation and generated statements write it.
    pub example: &'static str,
    /// The choices of the entity's options a statement must make to name this mode.
    pub requires: &'static [ChoiceRequirement],
}

impl DeclaredDelivery {
    pub const ACK_REQUEST: Self = Self {
        kind: IngestDeliveryKind::AckRequest,
        example: "ACK MAX 8 ACK TIMEOUT 5s",
        requires: &[],
    };
    pub const NO_ACK: Self = Self {
        kind: IngestDeliveryKind::NoAck,
        example: "NO ACK",
        requires: &[],
    };
    pub const ACK_SEQUENTIAL: Self = Self {
        kind: IngestDeliveryKind::AckSequential,
        example: "ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s",
        requires: &[],
    };
    /// A parallel window that collects acknowledgements for up to its batch timeout before it
    /// confirms them together.
    pub const ACK_PARALLEL: Self = Self {
        kind: IngestDeliveryKind::AckParallel,
        example: "ACK PARALLEL MAX 8 BATCH TIMEOUT 100ms ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s \
                  MAX 30s",
        requires: &[],
    };

    /// This mode, named only where a statement makes the `requires` choices.
    pub const fn requiring(self, requires: &'static [ChoiceRequirement]) -> Self {
        Self { requires, ..self }
    }
}

/// The acknowledgement an ingestor's delivery mode declares, with its durations as written.
///
/// Every delivery mode states its acknowledgement through this one shape, so validating a mode and
/// parsing it into the policy an ingestor runs read the same declaration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestAcknowledgement<'a, Maximum = NonZeroU64> {
    /// No message waits on an acknowledgement.
    Unacknowledged,
    /// An endpoint's independent requests, whose senders own retry.
    Request { max: NonZeroU16, timeout: &'a str },
    /// One message at a time waits on its acknowledgement.
    Sequential {
        timeout: &'a str,
        retry: &'a RetryPolicy,
    },
    /// Up to `max` messages wait on their acknowledgements together.
    Parallel {
        max: Maximum,
        batch_timeout: &'a str,
        timeout: &'a str,
        retry: &'a RetryPolicy,
    },
}

/// What kind of model the body of an ingestor statement names to read from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IngestorReferenceKind {
    /// A configured client of one connector.
    Client(ConnectorKind),
    /// An endpoint of one type this cluster serves.
    Endpoint(EndpointType),
    /// The schema every batch a producer submits matches.
    Schema,
}

impl IngestorReferenceKind {
    /// The kind of the model a body of this reference kind names.
    pub const fn model_kind(self) -> ModelKind {
        match self {
            Self::Client(_) => ModelKind::Client,
            Self::Endpoint(_) => ModelKind::Endpoint,
            Self::Schema => ModelKind::Schema,
        }
    }

    /// The connector a referenced client must configure. A body that names an endpoint or a
    /// schema references no client.
    pub const fn client_connector(self) -> Option<ConnectorKind> {
        match self {
            Self::Client(connector) => Some(connector),
            Self::Endpoint(_) | Self::Schema => None,
        }
    }

    /// The type a referenced endpoint must be. A body that names a client or a schema references
    /// no endpoint.
    pub const fn endpoint_type(self) -> Option<EndpointType> {
        match self {
            Self::Endpoint(endpoint_type) => Some(endpoint_type),
            Self::Client(_) | Self::Schema => None,
        }
    }

    /// Whether a body of this reference kind can name `model`: a client of its connector, an
    /// endpoint of its type, or a schema.
    pub fn admits<Version>(self, model: &Model<Version>) -> bool {
        match self {
            Self::Client(connector) => model.connector_kind() == Some(connector),
            Self::Endpoint(endpoint_type) => {
                let Model::Endpoint(endpoint) = model else {
                    return false;
                };
                endpoint.kind.endpoint_type() == endpoint_type
            }
            Self::Schema => model.kind() == ModelKind::Schema,
        }
    }
}

impl<'a, Maximum> IngestAcknowledgement<'a, Maximum> {
    /// Which delivery mode declares this acknowledgement.
    pub const fn kind(&self) -> IngestDeliveryKind {
        match self {
            Self::Unacknowledged => IngestDeliveryKind::NoAck,
            Self::Request { .. } => IngestDeliveryKind::AckRequest,
            Self::Sequential { .. } => IngestDeliveryKind::AckSequential,
            Self::Parallel { .. } => IngestDeliveryKind::AckParallel,
        }
    }

    /// Carries the same declaration across a transport-specific window count's widening.
    pub fn map_parallel_max<Target>(
        self,
        widen: impl FnOnce(Maximum) -> Target,
    ) -> IngestAcknowledgement<'a, Target> {
        match self {
            Self::Unacknowledged => IngestAcknowledgement::Unacknowledged,
            Self::Request { max, timeout } => IngestAcknowledgement::Request { max, timeout },
            Self::Sequential { timeout, retry } => {
                IngestAcknowledgement::Sequential { timeout, retry }
            }
            Self::Parallel {
                max,
                batch_timeout,
                timeout,
                retry,
            } => IngestAcknowledgement::Parallel {
                max: widen(max),
                batch_timeout,
                timeout,
                retry,
            },
        }
    }
}

/// Where an ingestor starts when the position it keeps on its broker holds nothing it can use: an
/// owned Pulsar subscription's new cursor, or a Kafka consumer group's partition without a usable
/// committed offset. A usable position prevails.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    strum::EnumIter,
    strum::Display,
    strum::AsRefStr,
)]
#[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
pub enum IngestStartPosition {
    /// The earliest record the broker retains.
    Earliest,
    /// The broker's end, so only records produced after the start are read.
    Latest,
}

/// Whether an endpoint answers on admission or after its request's downstream acknowledgement.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum EndpointIngestMode {
    NoAck,
    Ack { max: NonZeroU16, timeout: String },
}

impl EndpointIngestMode {
    pub fn acknowledgement(&self) -> IngestAcknowledgement<'_> {
        match self {
            Self::NoAck => IngestAcknowledgement::Unacknowledged,
            Self::Ack { max, timeout } => IngestAcknowledgement::Request { max: *max, timeout },
        }
    }
}

/// The model the body of one transport ingestor names to read from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestorReference<'a> {
    Client(&'a ClientName),
    Endpoint(&'a EndpointName),
}

impl IngestorReference<'_> {
    pub fn name(self) -> ModelName {
        match self {
            Self::Client(client) => client.into(),
            Self::Endpoint(endpoint) => endpoint.into(),
        }
    }
}

/// What an ingestor's message positions still mean once the connection that delivered them is gone,
/// and so what a host does with an acknowledgement or a rejection it could not complete.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr)]
#[strum(serialize_all = "snake_case")]
pub enum PositionClass {
    /// A position names a place in a log the ingestor can seek back to on any connection, such as
    /// a Kafka offset. A rejection that failed is retried with the same positions after the
    /// ingestor reconnects, before it reads again.
    Replayable,
    /// A position names one delivery on one connection, such as a RabbitMQ delivery tag, an SQS
    /// receipt handle or an MQTT packet identifier. Once that connection is lost the broker
    /// redelivers everything it delivered and was not acknowledged, so after a reconnect an
    /// acknowledgement or a rejection still pending for it is discarded and counted as a
    /// transport redelivery.
    BrokerRedelivered,
    /// The ingestor keeps no position: nothing is acknowledged or rejected on the transport, so
    /// nothing is ever pending.
    None,
}

/// How far an ingestor's transport has confirmed its positions once acknowledging them returns.
///
/// The host reports no progress for an acknowledged batch until acknowledging it returns, so this
/// is what that progress means on the transport.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr)]
#[strum(serialize_all = "snake_case")]
pub enum AcknowledgementConfirmation {
    /// The transport answers every acknowledgement or commit, and acknowledging returns once the
    /// answer arrived, such as an SQS `DeleteMessage` response, a Kafka consumer-group commit or a
    /// Pulsar `CommandAckResponse`.
    Answered,
    /// The protocol does not answer an acknowledgement, and acknowledging returns once it is
    /// written to the connection, such as a RabbitMQ `basic.ack` or an MQTT `PUBACK`.
    Written,
    /// The ingestor acknowledges nothing on its transport.
    None,
}

/// Whether an entity exposes an enumerable external partition set and the immutable metadata
/// field its connector fills from the transport position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestorExternalPartitions {
    None,
    Enumerated(crate::IngestorMetadataField),
}

/// What every ingestor of one entity declares, whatever its statement says: everything a statement
/// can say about it, and what it does with what a statement says.
///
/// This lives in the vocabulary so the registry can validate an ingestor, and a host can prepare
/// one, without naming the connector crate that implements its ingestor. The grammar, completion,
/// documentation and the generated conformance tests read the same declaration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IngestorEntityCapabilities {
    /// The transport observations its connector may count through the host.
    pub events: crate::DeclaredEvents,
    /// The instancing forms its intake can honor.
    pub instancing: IngestorInstancingCapability,
    /// External partition provenance available to inherited parametrizer routes.
    pub external_partitions: IngestorExternalPartitions,
    /// How its messages carry the transport headers that `read_header` and `read_headers` read,
    /// or `None` where they carry none.
    pub headers: Option<HeaderModel>,
    /// The typed `metadata` namespace its messages expose to the ingestor's programs.
    pub metadata: IngestorMetadataDeclaration,
    /// The required facts of its original transport payload or submitted batch.
    pub payload: crate::IngestorPayloadDeclaration,
    /// How the host runs its ingestors.
    pub host: IngestorHostPolicy,
    /// What its body names to read from.
    pub reference: IngestorReferenceKind,
    /// What its message positions mean once the connection that delivered them is gone.
    pub position_class: PositionClass,
    /// How far its transport has confirmed its positions once acknowledging them returns.
    pub acknowledgement_confirmation: AcknowledgementConfirmation,
    /// The delivery modes its ingestors may name, each kind at most once.
    pub delivery: &'static [DeclaredDelivery],
    /// The quiesce modes its transport can honor, each kind at most once.
    pub quiesce: &'static [DeclaredQuiesce],
    /// Whether its ingestors can hold their source back, which a `RATE LIMIT` needs, and in which
    /// delivery modes.
    pub rate_limit: crate::RateLimitDeclaration,
    /// The name that locates what it reads, for an entity whose body names one. A body may write
    /// one of the entity's [alternative locators](IngestorDeclaration::ALTERNATIVE_LOCATORS)
    /// instead, and [`IngestorEntityKind::locators`] reads them together.
    pub locator: Option<LocatorDeclaration>,
    /// The options its body writes after the locator, in the order a statement writes them.
    pub options: &'static [OptionDeclaration],
    /// What its connector holds and how long it waits.
    pub bounds: DeclaredBounds,
}

impl IngestorEntityCapabilities {
    /// Whether its messages carry transport headers that `read_header` and `read_headers` can
    /// read.
    pub const fn reads_headers(&self) -> bool {
        self.headers.is_some()
    }

    /// What becomes of input its ingestors take in while they are paused.
    pub const fn quiesced_intake(&self) -> QuiescedIntake {
        QuiescedIntake::of(self.host.drive, self.quiesce)
    }

    /// The declaration of the delivery mode `kind`, where the entity declares it.
    ///
    /// An entity declares at most one entry per kind, of the three kinds there are.
    pub fn declared_delivery(&self, kind: IngestDeliveryKind) -> Option<&'static DeclaredDelivery> {
        self.delivery.iter().find(|delivery| delivery.kind == kind)
    }

    /// The declaration of the quiesce mode `kind`, where the entity's transport can honor it.
    ///
    /// An entity declares at most one entry per kind.
    pub fn declared_quiesce(&self, kind: IngestQuiesceKind) -> Option<&'static DeclaredQuiesce> {
        self.quiesce.iter().find(|quiesce| quiesce.kind == kind)
    }

    /// The option its body opens with `keywords`, where it declares one.
    ///
    /// An entity declares a handful of options in one constant, so scanning them is bounded by
    /// the declaration.
    pub fn option(&self, keywords: &str) -> Option<&'static OptionDeclaration> {
        self.options
            .iter()
            .find(|option| option.keywords == keywords)
    }

    /// What a statement can make every ingestor of the entity do at run time: deliver in each
    /// declared mode, write each option or choice, read each typed metadata field, and report a
    /// stalled peer within each deadline key its waits name.
    pub fn runtime_capabilities(&self) -> Vec<RuntimeCapability> {
        let mut capabilities = Vec::new();
        if let IngestorExternalPartitions::Enumerated(_) = self.external_partitions {
            capabilities.push(RuntimeCapability::InheritedPartitions);
        }
        for delivery in self.delivery {
            capabilities.push(RuntimeCapability::Delivery(delivery.kind));
        }
        for quiesce in self.quiesce {
            if let Some(response) = quiesce.kind.endpoint_response() {
                capabilities.push(RuntimeCapability::EndpointPause(response));
            }
        }
        if self.rate_limit.supports_return_in_some_mode() {
            capabilities.push(RuntimeCapability::RateLimitReturn);
        }
        capabilities.extend(RuntimeCapability::of_options(self.options));
        for field in self.metadata.fields() {
            capabilities.push(RuntimeCapability::Metadata {
                field: field.name(),
            });
        }
        for field in self.payload.fields() {
            capabilities.push(RuntimeCapability::Payload {
                field: field.name(),
            });
        }
        capabilities.extend(RuntimeCapability::of_bounds(self.bounds));
        capabilities.extend(
            self.events
                .as_slice()
                .iter()
                .copied()
                .map(RuntimeCapability::Event),
        );
        capabilities
    }

    /// Whether an ingestor of this entity whose body is `body` can honor `quiesce`: the entity
    /// declares the mode, and the body makes every option choice the declaration requires for
    /// it.
    pub fn honors_quiesce(
        &self,
        quiesce: &IngestQuiesceMode,
        body: &dyn IngestorEntityBody,
    ) -> bool {
        self.honors_quiesce_kind(quiesce.kind(), body)
    }

    pub fn honors_quiesce_kind(
        &self,
        kind: IngestQuiesceKind,
        body: &dyn IngestorEntityBody,
    ) -> bool {
        let Some(declared) = self.declared_quiesce(kind) else {
            return false;
        };
        declared.allows_delivery(body.acknowledgement().kind())
            && ChoiceRequirement::all_met(declared.requires, &|option| body.chosen(option))
    }

    /// The requirement of the delivery mode `delivery` that a statement of the pair `entity`
    /// leaves unmet: the option choices the entity declares the mode needs written beside it,
    /// where the statement does not make every one. `chosen` names the choice the statement makes
    /// for an option, by the option's keywords. A mode the entity does not declare is the
    /// grammar's to refuse, so it has no requirement here.
    pub fn unmet_delivery(
        &self,
        entity: IngestorEntityKind,
        delivery: IngestDeliveryKind,
        chosen: &dyn Fn(&str) -> Option<&'static str>,
    ) -> Option<UnmetDeliveryRequirement> {
        let declared = self.declared_delivery(delivery)?;
        if ChoiceRequirement::all_met(declared.requires, chosen) {
            return None;
        }
        Some(UnmetDeliveryRequirement {
            entity,
            delivery,
            requires: declared.requires,
            written: WrittenChoice::of(declared.requires, chosen),
        })
    }

    /// The requirement of the instancing form `instances` that a statement of the pair `entity`
    /// leaves unmet: the option choices the entity declares the form needs written beside it,
    /// where the statement does not make every one. `chosen` names the choice the statement makes
    /// for an option, by the option's keywords. A form the entity does not offer is the grammar's
    /// to refuse, so it has no requirement here.
    pub fn unmet_instancing(
        &self,
        entity: IngestorEntityKind,
        instances: IngestorInstances,
        chosen: &dyn Fn(&str) -> Option<&'static str>,
    ) -> Option<UnmetInstancingRequirement> {
        let requires = self.instancing.requires(instances);
        if ChoiceRequirement::all_met(requires, chosen) {
            return None;
        }
        Some(UnmetInstancingRequirement {
            entity,
            instances,
            requires,
            written: WrittenChoice::of(requires, chosen),
        })
    }
}

/// An instancing form a statement writes without the option choices its entity declares the form
/// needs written beside it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "checking an instancing form against its entity's declaration is a pure refusal"
    )
)]
#[error(
    "{entity} ingestors write INSTANCES {instances} only with {required}; the statement writes \
     {written}",
    required = ChoiceRequirement::conjunction(.requires),
    written = WrittenChoice::conjunction(.written)
)]
pub struct UnmetInstancingRequirement {
    /// The pair the statement reads.
    pub entity: IngestorEntityKind,
    /// The instancing form the statement writes.
    pub instances: IngestorInstances,
    /// Every choice requirement the entity declares for the form, all of which a statement meets.
    pub requires: &'static [ChoiceRequirement],
    /// The choice the statement makes for each option a requirement names, in the order the
    /// requirements name them.
    pub written: Vec<WrittenChoice>,
}

/// A delivery mode a statement names without the option choices its entity declares the mode
/// needs written beside it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "checking a delivery mode against its entity's declaration is a pure refusal"
    )
)]
#[error(
    "{entity} ingestors name MODE {delivery} only with {required}; the statement writes {written}",
    delivery = .delivery.phrase(),
    required = ChoiceRequirement::conjunction(.requires),
    written = WrittenChoice::conjunction(.written)
)]
pub struct UnmetDeliveryRequirement {
    /// The pair the statement reads.
    pub entity: IngestorEntityKind,
    /// The delivery mode the statement names.
    pub delivery: IngestDeliveryKind,
    /// Every choice requirement the entity declares for the mode, all of which a statement meets.
    pub requires: &'static [ChoiceRequirement],
    /// The choice the statement makes for each option a requirement names, in the order the
    /// requirements name them.
    pub written: Vec<WrittenChoice>,
}

/// The declaration one ingestor entity's Model makes for every statement of that entity.
pub trait IngestorDeclaration {
    const CAPABILITIES: IngestorEntityCapabilities;

    /// The other names a body may locate what it reads by instead of the capabilities' locator,
    /// each opened by its own keywords, such as a Redis Pub/Sub ingestor's `PATTERN` beside its
    /// `CHANNEL`. A body writes exactly one locator. Empty for an entity whose body locates what
    /// it reads one way, or by none.
    const ALTERNATIVE_LOCATORS: &'static [LocatorDeclaration] = &[];

    /// The outcomes this entity declares for specific answers of its outside system, which its
    /// connector classifies a failed connection, lookup, read or acknowledgement by. Empty for an
    /// entity that declares none.
    const EXTERNAL_OUTCOMES: &'static [ExternalOutcomeDeclaration] = &[];

    /// Whether this entity's outside system answers its connector at all, and what an answer can
    /// judge. An entity whose transport carries no answer declares [`ExternalAnswers::None`] and,
    /// having nothing to classify, no external outcome; one whose every answer judges a whole
    /// operation declares [`ExternalAnswers::WholeOperation`] and no record rejection; one whose
    /// statement writes what every answer means declares [`ExternalAnswers::Statement`] and no
    /// outcome of its own.
    const EXTERNAL_ANSWERS: ExternalAnswers = ExternalAnswers::Classified;

    /// Whether this ingestor can honor `quiesce`, as its entity declares.
    fn supports_quiesce(&self, quiesce: &IngestQuiesceMode) -> bool
    where
        Self: IngestorEntityBody + Sized,
    {
        Self::CAPABILITIES.honors_quiesce(quiesce, self)
    }

    /// The requirement of this ingestor's delivery mode its statement leaves unmet, as its entity
    /// declares the mode.
    fn unmet_delivery(&self) -> Option<UnmetDeliveryRequirement>
    where
        Self: IngestorEntityBody + IngestorEntityModel + Sized,
    {
        let delivery = self.acknowledgement().kind();
        Self::CAPABILITIES.unmet_delivery(Self::KIND, delivery, &|option| self.chosen(option))
    }

    /// The requirement of this ingestor's instancing form its statement leaves unmet, as its
    /// entity declares the form. A body that declares no instances writes no form.
    fn unmet_instancing(&self) -> Option<UnmetInstancingRequirement>
    where
        Self: IngestorEntityBody + IngestorEntityModel + Sized,
    {
        let instances = self.instances()?;
        Self::CAPABILITIES.unmet_instancing(Self::KIND, instances, &|option| self.chosen(option))
    }
}

/// What the body of one transport ingestor statement states: what it reads through, how it behaves
/// while its ingestor is quiesced, and what its delivery mode acknowledges.
pub trait IngestorEntityBody {
    /// The declared instance units, absent for an entity that executes as one ingestor.
    fn instances(&self) -> Option<IngestorInstances> {
        None
    }

    /// The client or endpoint the body names.
    fn reference(&self) -> IngestorReference<'_>;

    fn quiesce(&self) -> &IngestQuiesceMode;

    fn quiesce_mut(&mut self) -> &mut IngestQuiesceMode;

    /// The `RATE LIMIT` clauses the body writes. An entity that neither holds its source nor
    /// throttles excess payloads writes none.
    fn rate_limits(&self) -> &crate::RateLimits {
        &crate::connector::NO_RATE_LIMITS
    }

    /// The clauses `SET RATE LIMIT` and `DROP RATE LIMIT` replace, for an entity whose ingestors
    /// hold their source or throttle excess payloads in some delivery mode.
    fn rate_limits_mut(&mut self) -> Option<&mut crate::RateLimits> {
        None
    }

    /// The acknowledgement this body's delivery mode declares. A body that declares no delivery
    /// mode acknowledges nothing.
    fn acknowledgement(&self) -> IngestAcknowledgement<'_>;

    /// The name of the choice this body makes, or holds by default, for the declared option its
    /// entity opens with `option`. A body answers for the options a declared requirement names;
    /// its entity's declaration states which those are.
    fn chosen(&self, option: &str) -> Option<&'static str> {
        match option {
            "INSTANCES" => self.instances().map(IngestorInstances::choice),
            _ => None,
        }
    }

    /// The client the body reads through, for an entity that reads through one: what
    /// `SET CLIENT` replaces. A body that names an endpoint or a schema has none.
    fn client_mut(&mut self) -> Option<&mut ClientName> {
        None
    }

    /// Refuses a client configuration this entity cannot read, beyond the keys its side reads. A
    /// value that holds a template is judged when the entity starts.
    fn validate_client_config(
        &self,
        _config: &[crate::ClientConfigEntry],
    ) -> Result<(), Report<crate::ClientConfigSchemaError>> {
        Ok(())
    }
}

/// The connector/entity pair this Model implements, named by its statement head.
pub trait IngestorEntityModel {
    const KIND: IngestorEntityKind;

    /// One change an `ALTER` writes to what a body of this entity states, without restating the
    /// rest of the body.
    type Change: IngestorEntityChange<Entity = Self>
        + Clone
        + std::fmt::Debug
        + PartialEq
        + Eq
        + Serialize
        + serde::de::DeserializeOwned;
}

/// One change an `ALTER` writes to what the body of an ingestor's entity states: a locator, an
/// option or the delivery mode, each as the entity's own grammar writes it.
pub trait IngestorEntityChange {
    /// The entity Model whose body the change writes to.
    type Entity;

    /// Writes the change into `entity`, or leaves `entity` as it was and says why the change does
    /// not apply to it.
    fn apply_to(&self, entity: &mut Self::Entity) -> error_stack::Result<(), AlterIngestorError>;

    /// The change as the `ALTER` operation that writes it, such as `SET TOPIC 'orders'`.
    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError>;
}

/// An ingestor Model an alteration's `SET FROM` states, and how the alteration reaches the stored
/// input of the ingestor it changes, which reads this Model's pair.
///
/// The enclosing alteration compares the stored pair with the pair its head names before it
/// applies any operation, so the stored input always holds a Model of this pair.
pub(crate) trait AlteredIngestorEntity: IngestorEntityModel + Clone {
    /// The ingestor Model `input` reads.
    fn entity_of_mut(input: &mut IngestorInput) -> &mut Self;

    /// Makes this Model the ingestor `input` reads.
    fn set_into(&self, input: &mut IngestorInput) {
        *Self::entity_of_mut(input) = self.clone();
    }

    /// Sets the quiesce mode of the ingestor `input` reads. Whether its pair honors the mode beside
    /// the rest of the body is a question for the complete result, once every operation applied.
    fn set_quiesce_of(
        input: &mut IngestorInput,
        quiesce: IngestQuiesceMode,
    ) -> error_stack::Result<(), AlterIngestorError>;

    /// The client the ingestor `input` reads through, where its pair reads through one.
    fn client_of_mut(input: &mut IngestorInput) -> Option<&mut ClientName>;

    /// The `RATE LIMIT` clauses of the ingestor `input` reads, where its pair's ingestors can hold
    /// their source back in some delivery mode.
    fn rate_limits_of_mut(input: &mut IngestorInput) -> Option<&mut crate::RateLimits>;
}

entity_union! {
    /// An external transport an ingestor reads, nested by the connector that serves it and the
    /// entity it consumes.
    ///
    /// A client ingestor is not one of these: its batches need no codec, so
    /// [`IngestorInput`](crate::IngestorInput) holds it beside the transport contract instead.
    pub enum IngestorEntity as IngestorEntityBody;
    kind IngestorEntityKind;
    models {
        Http(HttpIngestor),
        Kafka(KafkaIngestor),
        Pulsar(PulsarIngestor),
        Mqtt(MqttIngestor),
        Nats(NatsIngestor),
        RabbitMq(RabbitMqIngestor),
        Redis(RedisIngestor),
        Prometheus(PrometheusIngestor),
        ZeroMq(ZeroMqIngestor),
        Sqs(SqsIngestor),
        Websockets(WebsocketsIngestor),
        Syslog(SyslogIngestor),
    }
}

ingestor_alteration_union! {
    /// The operations of one `ALTER <CONNECTOR> <ENTITY> INGESTOR` statement, nested by the pair
    /// its head names, so its `SET FROM` can only state an ingestor of that pair.
    pub enum IngestorAlteration;
    Client(ClientIngestorAlteration),
    Http(HttpRequestIngestorAlteration),
    Kafka(KafkaTopicIngestorAlteration),
    Pulsar(PulsarTopicIngestorAlteration),
    Mqtt(MqttTopicIngestorAlteration),
    Nats(NatsSubjectIngestorAlteration),
    RabbitMq(RabbitMqQueueIngestorAlteration),
    Redis(RedisIngestorAlteration),
    Prometheus(PrometheusQueryIngestorAlteration),
    ZeroMq(ZeroMqPullIngestorAlteration),
    Sqs(SqsQueueIngestorAlteration),
    Websockets(WebsocketsIngestorAlteration),
    Syslog(SyslogListenerIngestorAlteration),
}

impl IngestorEntityCapabilities {
    /// What every ingestor of `kind` declares.
    pub const fn of(kind: IngestorEntityKind) -> Self {
        match kind {
            IngestorEntityKind::Client(entity) => {
                super::client::ingestor_entity_capabilities(entity)
            }
            IngestorEntityKind::Http(entity) => super::http::ingestor_entity_capabilities(entity),
            IngestorEntityKind::Kafka(entity) => super::kafka::ingestor_entity_capabilities(entity),
            IngestorEntityKind::Pulsar(entity) => {
                super::pulsar::ingestor_entity_capabilities(entity)
            }
            IngestorEntityKind::Mqtt(entity) => super::mqtt::ingestor_entity_capabilities(entity),
            IngestorEntityKind::Nats(entity) => super::nats::ingestor_entity_capabilities(entity),
            IngestorEntityKind::RabbitMq(entity) => {
                super::rabbitmq::ingestor_entity_capabilities(entity)
            }
            IngestorEntityKind::Redis(entity) => super::redis::ingestor_entity_capabilities(entity),
            IngestorEntityKind::Prometheus(entity) => {
                super::prometheus::ingestor_entity_capabilities(entity)
            }
            IngestorEntityKind::ZeroMq(entity) => {
                super::zeromq::ingestor_entity_capabilities(entity)
            }
            IngestorEntityKind::Sqs(entity) => super::sqs::ingestor_entity_capabilities(entity),
            IngestorEntityKind::Websockets(entity) => {
                super::websockets::ingestor_entity_capabilities(entity)
            }
            IngestorEntityKind::Syslog(entity) => {
                super::syslog::ingestor_entity_capabilities(entity)
            }
        }
    }

    /// Alternative locators declared for `kind`, beyond its primary `locator`.
    pub const fn alternative_locators_of(
        kind: IngestorEntityKind,
    ) -> &'static [LocatorDeclaration] {
        match kind {
            IngestorEntityKind::Client(entity) => {
                super::client::ingestor_alternative_locators(entity)
            }
            IngestorEntityKind::Http(entity) => super::http::ingestor_alternative_locators(entity),
            IngestorEntityKind::Kafka(entity) => {
                super::kafka::ingestor_alternative_locators(entity)
            }
            IngestorEntityKind::Pulsar(entity) => {
                super::pulsar::ingestor_alternative_locators(entity)
            }
            IngestorEntityKind::Mqtt(entity) => super::mqtt::ingestor_alternative_locators(entity),
            IngestorEntityKind::Nats(entity) => super::nats::ingestor_alternative_locators(entity),
            IngestorEntityKind::RabbitMq(entity) => {
                super::rabbitmq::ingestor_alternative_locators(entity)
            }
            IngestorEntityKind::Redis(entity) => {
                super::redis::ingestor_alternative_locators(entity)
            }
            IngestorEntityKind::Prometheus(entity) => {
                super::prometheus::ingestor_alternative_locators(entity)
            }
            IngestorEntityKind::ZeroMq(entity) => {
                super::zeromq::ingestor_alternative_locators(entity)
            }
            IngestorEntityKind::Sqs(entity) => super::sqs::ingestor_alternative_locators(entity),
            IngestorEntityKind::Websockets(entity) => {
                super::websockets::ingestor_alternative_locators(entity)
            }
            IngestorEntityKind::Syslog(entity) => {
                super::syslog::ingestor_alternative_locators(entity)
            }
        }
    }

    /// Every name a body of `kind` may locate what it reads by: the declared locator, then its
    /// alternatives.
    pub fn locators_of(kind: IngestorEntityKind) -> Vec<LocatorDeclaration> {
        let mut locators = Vec::new();
        if let Some(locator) = Self::of(kind).locator {
            locators.push(locator);
        }
        locators.extend_from_slice(Self::alternative_locators_of(kind));
        locators
    }

    /// The outcomes `kind` declares for specific answers of its outside system.
    pub const fn external_outcomes_of(
        kind: IngestorEntityKind,
    ) -> &'static [ExternalOutcomeDeclaration] {
        match kind {
            IngestorEntityKind::Client(entity) => super::client::ingestor_external_outcomes(entity),
            IngestorEntityKind::Http(entity) => super::http::ingestor_external_outcomes(entity),
            IngestorEntityKind::Kafka(entity) => super::kafka::ingestor_external_outcomes(entity),
            IngestorEntityKind::Pulsar(entity) => super::pulsar::ingestor_external_outcomes(entity),
            IngestorEntityKind::Mqtt(entity) => super::mqtt::ingestor_external_outcomes(entity),
            IngestorEntityKind::Nats(entity) => super::nats::ingestor_external_outcomes(entity),
            IngestorEntityKind::RabbitMq(entity) => {
                super::rabbitmq::ingestor_external_outcomes(entity)
            }
            IngestorEntityKind::Redis(entity) => super::redis::ingestor_external_outcomes(entity),
            IngestorEntityKind::Prometheus(entity) => {
                super::prometheus::ingestor_external_outcomes(entity)
            }
            IngestorEntityKind::ZeroMq(entity) => super::zeromq::ingestor_external_outcomes(entity),
            IngestorEntityKind::Sqs(entity) => super::sqs::ingestor_external_outcomes(entity),
            IngestorEntityKind::Websockets(entity) => {
                super::websockets::ingestor_external_outcomes(entity)
            }
            IngestorEntityKind::Syslog(entity) => super::syslog::ingestor_external_outcomes(entity),
        }
    }

    /// Whether `kind`'s outside system answers its connector at all.
    pub const fn external_answers_of(kind: IngestorEntityKind) -> ExternalAnswers {
        match kind {
            IngestorEntityKind::Client(entity) => super::client::ingestor_external_answers(entity),
            IngestorEntityKind::Http(entity) => super::http::ingestor_external_answers(entity),
            IngestorEntityKind::Kafka(entity) => super::kafka::ingestor_external_answers(entity),
            IngestorEntityKind::Pulsar(entity) => super::pulsar::ingestor_external_answers(entity),
            IngestorEntityKind::Mqtt(entity) => super::mqtt::ingestor_external_answers(entity),
            IngestorEntityKind::Nats(entity) => super::nats::ingestor_external_answers(entity),
            IngestorEntityKind::RabbitMq(entity) => {
                super::rabbitmq::ingestor_external_answers(entity)
            }
            IngestorEntityKind::Redis(entity) => super::redis::ingestor_external_answers(entity),
            IngestorEntityKind::Prometheus(entity) => {
                super::prometheus::ingestor_external_answers(entity)
            }
            IngestorEntityKind::ZeroMq(entity) => super::zeromq::ingestor_external_answers(entity),
            IngestorEntityKind::Sqs(entity) => super::sqs::ingestor_external_answers(entity),
            IngestorEntityKind::Websockets(entity) => {
                super::websockets::ingestor_external_answers(entity)
            }
            IngestorEntityKind::Syslog(entity) => super::syslog::ingestor_external_answers(entity),
        }
    }
}

impl IngestorEntity {
    pub fn capabilities(&self) -> IngestorEntityCapabilities {
        IngestorEntityCapabilities::of(self.kind())
    }

    pub fn instances(&self) -> Option<IngestorInstances> {
        self.body().instances()
    }

    /// The connector that serves this ingestor.
    pub fn connector(&self) -> ConnectorKind {
        self.kind().connector()
    }

    /// Refuses a client this source cannot read through, beyond the keys its side reads.
    pub fn validate_client_config(
        &self,
        config: &[crate::ClientConfigEntry],
    ) -> Result<(), Report<crate::ClientConfigSchemaError>> {
        self.body().validate_client_config(config)
    }

    pub fn executes_on_every_cluster_node(&self) -> bool {
        self.capabilities().host.execution.is_every_node()
    }

    /// The client or endpoint this ingestor's body names.
    pub fn reference(&self) -> IngestorReference<'_> {
        self.body().reference()
    }

    /// The name of the client or endpoint this ingestor reads through.
    pub fn source_ref(&self) -> ModelName {
        self.reference().name()
    }

    /// The kind of the model [`Self::source_ref`] names.
    pub fn entity_kind(&self) -> ModelKind {
        self.capabilities().reference.model_kind()
    }

    /// Whether the messages this ingestor reads carry transport headers that `read_header` and
    /// `read_headers` can read.
    pub fn reads_headers(&self) -> bool {
        self.capabilities().reads_headers()
    }

    /// The acknowledgement this ingestor's delivery mode declares. An ingestor whose statement declares
    /// no delivery mode acknowledges nothing.
    pub fn acknowledgement(&self) -> IngestAcknowledgement<'_> {
        self.body().acknowledgement()
    }

    pub fn quiesce(&self) -> &IngestQuiesceMode {
        self.body().quiesce()
    }

    /// The `RATE LIMIT` clauses this ingestor's body writes.
    pub fn rate_limits(&self) -> &crate::RateLimits {
        self.body().rate_limits()
    }

    /// Whether this ingestor can honor `quiesce`: its entity declares the mode, and this ingestor's
    /// statement makes every option choice the declaration requires for it.
    pub fn supports_quiesce(&self, quiesce: &IngestQuiesceMode) -> bool {
        self.capabilities().honors_quiesce(quiesce, self.body())
    }

    pub fn supports_quiesce_kind(&self, kind: IngestQuiesceKind) -> bool {
        self.capabilities().honors_quiesce_kind(kind, self.body())
    }

    /// The requirement of this ingestor's delivery mode its statement leaves unmet: its entity
    /// declares option choices the mode needs written beside it, and the statement does not make
    /// every one.
    pub fn unmet_delivery(&self) -> Option<UnmetDeliveryRequirement> {
        let kind = self.kind();
        let delivery = self.acknowledgement().kind();
        self.capabilities()
            .unmet_delivery(kind, delivery, &|option| self.chosen(option))
    }

    /// The requirement of this ingestor's instancing form its statement leaves unmet: its entity
    /// declares option choices the form needs written beside it, and the statement does not make
    /// every one. A body that declares no instances writes no form.
    pub fn unmet_instancing(&self) -> Option<UnmetInstancingRequirement> {
        let kind = self.kind();
        let instances = self.instances()?;
        self.capabilities()
            .unmet_instancing(kind, instances, &|option| self.chosen(option))
    }

    /// The choice this ingestor's statement makes, or holds by default, for the declared option
    /// opened by `option`.
    pub fn chosen(&self, option: &str) -> Option<&'static str> {
        self.body().chosen(option)
    }

    /// Makes `quiesce` the mode this ingestor holds while it is paused. Whether the ingestor
    /// honors it beside the rest of its body is checked on the complete Model.
    pub fn set_quiesce(&mut self, quiesce: IngestQuiesceMode) {
        *self.body_mut().quiesce_mut() = quiesce;
    }
}
