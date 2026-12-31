//! Presentation of the entity a configured ingestor reads or emitter writes.
//!
//! Layer: vocabulary.
//! - **Owns.** The entity reference, locator, declared options and effective mode shared by
//!   canonical Plexus and inspection, including the distinction between a written option and
//!   its declared default.
//! - **Depends on.** Current semantic Models, their entity declarations and canonical value
//!   rendering.
//! - **Must not know.** Parsing, registry validation, runtime status, drivers or browser controls.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::collections::BTreeMap;

use meticulous::OptionExt as _;

use super::{
    CanonicalPlexusError, Clause, IngestorBodyPlexus, duration_literal, expression_to_plexus,
    ingest_quiesce_to_plexus, retry_policy_to_plexus, string_literal, value_mapping_items,
};
use crate::{
    BigQueryEmitter, ClickHouseEmitter, ClientProducerIngestor, ElasticsearchDocumentId,
    ElasticsearchEmitter, EmitterEntity, EmitterEntityKind, EmitterReference, HttpEmitter,
    HttpEndpointIngestor, HttpIngestor, HttpRequestHeader, HttpRequestHeaderValue,
    HttpRequestIngestor, IcebergCatalog, IcebergEmitter, IngestAcknowledgement, IngestQuiesceMode,
    IngestorDeclaration, IngestorEntity, IngestorEntityBody, IngestorEntityKind,
    IngestorEntityModel, IngestorInput, KafkaEmitter, KafkaIngestor, KafkaOffsetMode,
    KafkaTopicIngestor, LocatorDeclaration, MongoDbEmitter, MqttEmitter, MqttIngestor,
    MqttTopicIngestor, MySqlEmitter, NatsEmitter, NatsIngestor, NatsStreamIngestor,
    NatsSubjectIngestor, OptionDeclaration, OptionPresence, OtelEmitter, OtelMetric,
    OtelMetricKind, OtelScope, PostgresEmitter, PrometheusEmitter, PrometheusExpositionEmitter,
    PrometheusIngestor, PrometheusQueryIngestor, PulsarEmitter, PulsarIngestor, PulsarSubscription,
    PulsarSubscriptionName, PulsarSubscriptionOwnership, PulsarTopicIngestor, RabbitMqEmitter,
    RabbitMqIngestor, RabbitMqQueueIngestor, RedisEmitter, RedisIngestor, RedisPubSubIngestor,
    SentryEmitter, SnowflakeEmitter, SqsEmitter, SqsIngestor, SqsQueueIngestor, SyslogIngestor,
    SyslogListenerIngestor, WebsocketsConnectionIngestor, WebsocketsEndpointIngestor,
    WebsocketsIngestor, WebsocketsUpgradeHeader, ZeroMqIngestor, ZeroMqPullIngestor,
};

#[derive(Debug, Clone, Copy)]
enum EntityBoundary {
    Ingestor(IngestorEntityKind),
    Emitter(EmitterEntityKind),
}

impl EntityBoundary {
    fn phrase(self) -> &'static str {
        match self {
            Self::Ingestor(kind) => kind.phrase(),
            Self::Emitter(kind) => kind.phrase(),
        }
    }

    fn locator(self) -> Option<LocatorDeclaration> {
        match self {
            Self::Ingestor(kind) => crate::IngestorEntityCapabilities::of(kind).locator,
            Self::Emitter(kind) => crate::EmitterEntityCapabilities::of(kind).locator,
        }
    }

    /// Every locator the entity declares, its alternatives included.
    fn locators(self) -> Vec<LocatorDeclaration> {
        match self {
            Self::Ingestor(kind) => crate::IngestorEntityCapabilities::locators_of(kind),
            Self::Emitter(kind) => crate::EmitterEntityCapabilities::of(kind)
                .locator
                .into_iter()
                .collect(),
        }
    }

    fn options(self) -> &'static [OptionDeclaration] {
        match self {
            Self::Ingestor(kind) => crate::IngestorEntityCapabilities::of(kind).options,
            Self::Emitter(kind) => crate::EmitterEntityCapabilities::of(kind).options,
        }
    }

    fn reference_label(self) -> &'static str {
        match self {
            Self::Ingestor(_) => "from",
            Self::Emitter(_) => "to",
        }
    }
}

#[derive(Debug, Clone)]
enum PayloadOption {
    Mapping(Vec<String>),
    Text(String),
}

impl PayloadOption {
    fn value(&self) -> String {
        match self {
            Self::Mapping(items) => format!("{{ {} }}", items.join(", ")),
            Self::Text(text) => text.clone(),
        }
    }

    fn clause(&self, keywords: &'static str) -> Clause {
        match self {
            Self::Mapping(items) => Clause::braced(keywords, items.clone()),
            Self::Text(text) => Clause::line(format!("{keywords} {text}")),
        }
    }
}

#[derive(Debug, Clone)]
enum PresentedOption {
    /// The value the statement writes after the option's keywords.
    Written(String),
    /// The option as the statement writes it, its keywords included: one whose value opens with
    /// clauses of its own before them.
    WrittenInFull(String),
    Default(&'static str),
    Payload(PayloadOption),
}

impl PresentedOption {
    /// The option in full, opened by `keywords` where its text does not already hold them.
    fn text(&self, keywords: &str) -> String {
        match self {
            Self::Written(value) => format!("{keywords} {value}"),
            Self::WrittenInFull(text) => text.clone(),
            Self::Default(value) => format!("{keywords} {value}"),
            Self::Payload(value) => format!("{keywords} {}", value.value()),
        }
    }

    /// Whether the entity's body writes the option before its mode.
    fn is_written_in_body(&self) -> bool {
        match self {
            Self::Written(_) | Self::WrittenInFull(_) => true,
            Self::Default(_) | Self::Payload(_) => false,
        }
    }
}

/// One entity's configuration projected for canonical Plexus and human inspection.
///
/// The declaration supplies the phrase, locator keywords, option order and defaults. A default
/// is visible to inspection while canonical text preserves an omitted optional Model field.
#[derive(Debug, Clone)]
pub struct EntityPresentation {
    boundary: EntityBoundary,
    reference: String,
    locator: Option<String>,
    options: BTreeMap<&'static str, PresentedOption>,
    mode: Option<String>,
    /// The `RATE LIMIT` clauses an ingestor's body writes after its mode, in order. Rendering one
    /// can fail, so a presentation keeps the Models and renders them where it is written out.
    rate_limits: crate::RateLimits,
    quiesce: Option<String>,
    conflict: Option<String>,
    /// The envelope section an emitter writes, as one line of canonical Plexus. Absent for an
    /// ingestor and for an emitter that writes none.
    envelope: Option<String>,
}

impl EntityPresentation {
    fn ingestor<T: IngestorDeclaration + IngestorEntityBody + IngestorEntityModel>(
        entity: &T,
    ) -> Self {
        Self {
            boundary: EntityBoundary::Ingestor(T::KIND),
            reference: entity.reference().name().to_string(),
            locator: None,
            options: BTreeMap::new(),
            mode: Some(entity.acknowledgement().to_canonical_plexus()),
            rate_limits: entity.rate_limits().clone(),
            quiesce: Some(ingest_quiesce_to_plexus(entity.quiesce())),
            conflict: None,
            envelope: None,
        }
    }

    fn declaration(&self, keywords: &str) -> &'static OptionDeclaration {
        // A current entity declares at most six options. Callers below name the options of
        // their concrete Model; generated canonical round trips exercise every entity.
        self.boundary
            .options()
            .iter()
            .find(|option| option.keywords == keywords)
            .assured("the concrete entity adapter names an option in its constant declaration")
    }

    fn external_locator(&mut self, name: &str) {
        let declaration = self
            .boundary
            .locator()
            .assured("this concrete entity declares its external locator");
        self.locator = Some(format!("{} {}", declaration.keywords, string_literal(name)));
    }

    /// Writes `name` after the keywords of `locator`, the one of its entity's declared locators the
    /// concrete Model holds.
    fn declared_locator(&mut self, locator: LocatorDeclaration, name: &str) {
        // An entity declares one locator and at most a handful of alternatives in its constant
        // declaration, so the scan is bounded by that declaration.
        let declared = self
            .boundary
            .locators()
            .into_iter()
            .find(|candidate| *candidate == locator)
            .assured("the concrete Model names a locator its entity declares");
        self.locator = Some(format!("{} {}", declared.keywords, string_literal(name)));
    }

    fn written_option(&mut self, keywords: &str, value: String) {
        let declaration = self.declaration(keywords);
        self.options
            .insert(declaration.keywords, PresentedOption::Written(value));
    }

    /// The `ON RESPONSE` option of an HTTP request: its arms, after the clauses that say how they
    /// read a body where one tests it.
    fn response_arms(&mut self, responses: &crate::HttpResponseRules) {
        let declaration = self.declaration(crate::HTTP_RESPONSE_ARM_CLAUSE);
        self.options.insert(
            declaration.keywords,
            PresentedOption::WrittenInFull(responses.to_canonical_plexus()),
        );
    }

    fn defaulted_option(&mut self, keywords: &str, value: String) {
        let declaration = self.declaration(keywords);
        let presentation = match declaration.presence {
            OptionPresence::Optional {
                default: Some(default),
            } if default == value => PresentedOption::Default(default),
            OptionPresence::Required | OptionPresence::Optional { .. } => {
                PresentedOption::Written(value)
            }
        };
        self.options.insert(declaration.keywords, presentation);
    }

    fn optional_option(&mut self, keywords: &str, value: Option<String>) {
        let declaration = self.declaration(keywords);
        match value {
            Some(value) => self.written_option(keywords, value),
            None => {
                if let OptionPresence::Optional {
                    default: Some(default),
                } = declaration.presence
                {
                    self.options
                        .insert(declaration.keywords, PresentedOption::Default(default));
                }
            }
        }
    }

    fn payload_option(&mut self, keywords: &str, value: PayloadOption) {
        let declaration = self.declaration(keywords);
        self.options
            .insert(declaration.keywords, PresentedOption::Payload(value));
    }

    /// The connector and entity phrase, from the vocabulary's kind.
    pub fn phrase(&self) -> &'static str {
        self.boundary.phrase()
    }

    /// The entity phrase, configured reference and external locator, without its options or mode.
    pub fn location_to_plexus(&self) -> String {
        let mut location = format!("{} {}", self.phrase(), self.reference);
        if let Some(locator) = &self.locator {
            location.push(' ');
            location.push_str(locator);
        }
        location
    }

    /// Effective options in declared order, including declared defaults and payload options.
    pub fn options_to_plexus(&self) -> String {
        let mut options = Vec::new();
        for declaration in self.boundary.options() {
            if let Some(option) = self.options.get(declaration.keywords) {
                options.push(option.text(declaration.keywords));
            }
        }
        if let Some(conflict) = &self.conflict {
            options.push(conflict.clone());
        }
        options.join(" ")
    }

    /// The same ordered configuration rows for either side of a connector: one `rate limit:` row
    /// for each `RATE LIMIT` clause an ingestor's body writes, after its mode.
    pub fn describe_lines(&self) -> error_stack::Result<Vec<String>, CanonicalPlexusError> {
        let options = self.options_to_plexus();
        let options = if options.is_empty() { "none" } else { &options };
        let quiesce = self.quiesce.as_deref().unwrap_or("none");
        let mut lines = vec![
            format!(
                "{}: {}",
                self.boundary.reference_label(),
                self.location_to_plexus()
            ),
            format!("options: {options}"),
            format!("mode: {}", self.mode.as_deref().unwrap_or("none")),
        ];
        for clause in self.rate_limits.clauses() {
            lines.push(format!("rate limit: {}", clause.to_canonical_plexus()?));
        }
        lines.push(format!("quiesce: {quiesce}"));
        lines.push(format!(
            "envelope: {}",
            self.envelope.as_deref().unwrap_or("none")
        ));
        Ok(lines)
    }

    /// This presentation of an emitter's entity with the envelope section the emitter writes.
    pub fn with_envelope(
        mut self,
        envelope: &crate::EmitterEnvelope,
    ) -> error_stack::Result<Self, CanonicalPlexusError> {
        if !envelope.is_empty() {
            self.envelope = Some(envelope.to_canonical_plexus()?);
        }
        Ok(self)
    }

    pub(super) fn reference_to_plexus(&self) -> String {
        let mut words = vec![self.reference.clone()];
        if let Some(locator) = &self.locator {
            words.push(locator.clone());
        }
        for declaration in self.boundary.options() {
            if let Some(option) = self.options.get(declaration.keywords)
                && option.is_written_in_body()
            {
                words.push(option.text(declaration.keywords));
            }
        }
        words.join(" ")
    }

    pub(super) fn ingestor_body_to_plexus(
        &self,
    ) -> error_stack::Result<String, CanonicalPlexusError> {
        let mode = self
            .mode
            .as_deref()
            .assured("every ingestor declares a publishing mode");
        let mut body = format!("{} MODE {mode}", self.reference_to_plexus());
        if !self.rate_limits.is_empty() {
            body.push(' ');
            body.push_str(&self.rate_limits.to_canonical_plexus()?);
        }
        if let Some(quiesce) = &self.quiesce {
            body.push_str(" ON QUIESCE ");
            body.push_str(quiesce);
        }
        Ok(body)
    }

    pub(super) fn payload_clauses(&self) -> Vec<Clause> {
        let mut clauses = Vec::new();
        for declaration in self.boundary.options() {
            if let Some(PresentedOption::Payload(value)) = self.options.get(declaration.keywords) {
                clauses.push(value.clause(declaration.keywords));
            }
        }
        if let Some(conflict) = &self.conflict {
            clauses.push(Clause::line(conflict.clone()));
        }
        clauses
    }
}

impl<Maximum: std::fmt::Display> IngestAcknowledgement<'_, Maximum> {
    /// The complete MODE value of a transport ingestor.
    pub fn to_canonical_plexus(self) -> String {
        let phrase = self.kind().phrase();
        match self {
            Self::Unacknowledged => phrase.to_owned(),
            Self::Request { max, timeout } => format!("{phrase} MAX {max} ACK TIMEOUT {timeout}"),
            Self::Sequential { timeout, retry } => {
                format!(
                    "{phrase} ACK TIMEOUT {timeout} RETRY POLICY {}",
                    retry_policy_to_plexus(retry)
                )
            }
            Self::Parallel {
                max,
                batch_timeout,
                timeout,
                retry,
            } => format!(
                "{phrase} MAX {max} BATCH TIMEOUT {batch_timeout} ACK TIMEOUT {timeout} RETRY \
                 POLICY {}",
                retry_policy_to_plexus(retry)
            ),
        }
    }
}

pub(super) trait IngestorPresentationModel {
    fn entity_presentation(&self) -> EntityPresentation;
}

impl<T: IngestorPresentationModel> IngestorBodyPlexus for T {
    fn body_to_plexus(&self) -> error_stack::Result<String, CanonicalPlexusError> {
        self.entity_presentation().ingestor_body_to_plexus()
    }
}

impl IngestorPresentationModel for ClientProducerIngestor {
    fn entity_presentation(&self) -> EntityPresentation {
        EntityPresentation {
            boundary: EntityBoundary::Ingestor(Self::KIND),
            reference: format!("SCHEMA {}", self.schema.as_str()),
            locator: None,
            options: BTreeMap::new(),
            mode: Some(self.mode.to_canonical_plexus()),
            rate_limits: self.rate_limits.clone(),
            quiesce: Some(ingest_quiesce_to_plexus(&IngestQuiesceMode::Suspend)),
            conflict: None,
            envelope: None,
        }
    }
}

macro_rules! reference_ingestor_presentations {
    ($($Model:ty),+ $(,)?) => {
        $(impl IngestorPresentationModel for $Model {
            fn entity_presentation(&self) -> EntityPresentation {
                EntityPresentation::ingestor(self)
            }
        })+
    };
}

reference_ingestor_presentations!(
    HttpEndpointIngestor,
    WebsocketsEndpointIngestor,
    ZeroMqPullIngestor,
    SyslogListenerIngestor,
);

/// What `HEADERS` writes for the headers a WebSocket client sends with its upgrade request.
pub(crate) fn upgrade_headers_to_plexus(headers: &[WebsocketsUpgradeHeader]) -> String {
    let fields: Vec<_> = headers
        .iter()
        .map(|header| {
            format!(
                "{} = {}",
                string_literal(&header.name),
                string_literal(&header.value)
            )
        })
        .collect();
    braced_fields(&fields)
}

/// What `HEADERS` writes for the headers a polled request sends, each a literal or the secret of
/// the client that holds it.
pub(crate) fn request_headers_to_plexus(headers: &[HttpRequestHeader]) -> String {
    let fields: Vec<_> = headers
        .iter()
        .map(|header| {
            let value = match &header.value {
                HttpRequestHeaderValue::Literal(value) => string_literal(value),
                HttpRequestHeaderValue::ClientSecret(key) => {
                    format!("CLIENT SECRET {}", string_literal(key))
                }
            };
            format!("{} = {value}", string_literal(&header.name))
        })
        .collect();
    braced_fields(&fields)
}

/// `fields` between braces, `{}` when there are none.
fn braced_fields(fields: &[String]) -> String {
    if fields.is_empty() {
        return "{}".to_owned();
    }
    format!("{{ {} }}", fields.join(", "))
}

impl IngestorPresentationModel for WebsocketsConnectionIngestor {
    fn entity_presentation(&self) -> EntityPresentation {
        let mut presentation = EntityPresentation::ingestor(self);
        if !self.headers.is_empty() {
            presentation.written_option("HEADERS", upgrade_headers_to_plexus(&self.headers));
        }
        presentation
    }
}

impl IngestorPresentationModel for HttpRequestIngestor {
    fn entity_presentation(&self) -> EntityPresentation {
        let mut presentation = EntityPresentation::ingestor(self);
        presentation.written_option("METHOD", string_literal(&self.method));
        if !self.headers.is_empty() {
            presentation.written_option("HEADERS", request_headers_to_plexus(&self.headers));
        }
        presentation.optional_option(
            "MAX BODY SIZE",
            self.max_body_size.map(|limit| limit.to_string()),
        );
        presentation.response_arms(&self.responses);
        presentation.written_option("EVERY", duration_literal(self.every.as_nanos()));
        presentation
    }
}

impl KafkaOffsetMode {
    /// What `OFFSET BY` writes for this mode.
    pub(crate) fn to_canonical_plexus(&self) -> String {
        match self {
            Self::Domain => "DOMAIN".to_owned(),
            Self::ConsumerGroup { group, start_at } => {
                format!(
                    "CONSUMER GROUP {} START AT {start_at}",
                    string_literal(group.as_str())
                )
            }
        }
    }
}

impl IngestorPresentationModel for KafkaTopicIngestor {
    fn entity_presentation(&self) -> EntityPresentation {
        let mut presentation = EntityPresentation::ingestor(self);
        presentation.external_locator(self.topic.as_str());
        presentation.written_option("OFFSET BY", self.offset_mode.to_canonical_plexus());
        presentation.defaulted_option("INSTANCES", self.instances.to_string());
        presentation
    }
}

impl PulsarSubscription {
    /// What `SUBSCRIPTION` writes for this subscription: its name, then who owns it. The type it
    /// reads as is an option of its own, `TYPE`.
    pub(crate) fn to_canonical_plexus(&self) -> String {
        self.ownership.subscription_clause(&self.name)
    }
}

impl PulsarSubscriptionOwnership {
    /// What `SUBSCRIPTION` writes for the subscription `name` this owner holds: its name, then who
    /// owns it.
    pub(crate) fn subscription_clause(self, name: &PulsarSubscriptionName) -> String {
        format!("{} {}", string_literal(name.as_str()), self.keywords())
    }
}

impl IngestorPresentationModel for PulsarTopicIngestor {
    fn entity_presentation(&self) -> EntityPresentation {
        let mut presentation = EntityPresentation::ingestor(self);
        presentation.external_locator(self.topic.as_str());
        presentation.written_option("SUBSCRIPTION", self.subscription.to_canonical_plexus());
        presentation.written_option("TYPE", self.subscription.kind.to_string());
        presentation.defaulted_option("INSTANCES", self.instances.to_string());
        presentation
    }
}

impl IngestorPresentationModel for MqttTopicIngestor {
    fn entity_presentation(&self) -> EntityPresentation {
        let mut presentation = EntityPresentation::ingestor(self);
        presentation.external_locator(self.topic.as_str());
        presentation.defaulted_option("INSTANCES", self.instances.to_string());
        presentation.written_option("SESSION", self.session.keyword().to_owned());
        presentation.written_option("QOS", self.qos.spelling().to_owned());
        presentation
    }
}

impl IngestorPresentationModel for NatsSubjectIngestor {
    fn entity_presentation(&self) -> EntityPresentation {
        let mut presentation = EntityPresentation::ingestor(self);
        presentation.external_locator(self.subject.as_str());
        presentation.written_option("QUEUE GROUP", string_literal(self.queue_group.as_str()));
        presentation.defaulted_option("INSTANCES", self.instances.to_string());
        presentation
    }
}

impl IngestorPresentationModel for NatsStreamIngestor {
    fn entity_presentation(&self) -> EntityPresentation {
        let mut presentation = EntityPresentation::ingestor(self);
        presentation.external_locator(self.stream.as_str());
        presentation.written_option("CONSUMER", string_literal(self.consumer.as_str()));
        presentation
    }
}

macro_rules! queue_ingestor_presentations {
    ($($Model:ty),+ $(,)?) => {
        $(impl IngestorPresentationModel for $Model {
            fn entity_presentation(&self) -> EntityPresentation {
                let mut presentation = EntityPresentation::ingestor(self);
                presentation.external_locator(self.queue.as_str());
                presentation.defaulted_option("INSTANCES", self.instances.to_string());
                presentation
            }
        })+
    };
}

queue_ingestor_presentations!(RabbitMqQueueIngestor, SqsQueueIngestor);

impl IngestorPresentationModel for RedisPubSubIngestor {
    fn entity_presentation(&self) -> EntityPresentation {
        let mut presentation = EntityPresentation::ingestor(self);
        presentation.declared_locator(self.subscription.locator(), self.subscription.as_str());
        presentation
    }
}

impl IngestorPresentationModel for PrometheusQueryIngestor {
    fn entity_presentation(&self) -> EntityPresentation {
        let mut presentation = EntityPresentation::ingestor(self);
        presentation.written_option("QUERY", string_literal(&self.query));
        let limit = self.max_body_size.map(|limit| limit.to_string());
        presentation.optional_option("MAX BODY SIZE", limit);
        presentation.written_option("EVERY", duration_literal(self.every.as_nanos()));
        presentation
    }
}

impl IngestorEntity {
    /// The shared presentation of this current transport entity.
    pub fn entity_presentation(&self) -> EntityPresentation {
        match self {
            Self::Http(HttpIngestor::Request(entity)) => entity.entity_presentation(),
            Self::Http(HttpIngestor::Endpoint(entity)) => entity.entity_presentation(),
            Self::Kafka(KafkaIngestor::Topic(entity)) => entity.entity_presentation(),
            Self::Pulsar(PulsarIngestor::Topic(entity)) => entity.entity_presentation(),
            Self::Mqtt(MqttIngestor::Topic(entity)) => entity.entity_presentation(),
            Self::Nats(NatsIngestor::Subject(entity)) => entity.entity_presentation(),
            Self::Nats(NatsIngestor::Stream(entity)) => entity.entity_presentation(),
            Self::RabbitMq(RabbitMqIngestor::Queue(entity)) => entity.entity_presentation(),
            Self::Redis(RedisIngestor::PubSub(entity)) => entity.entity_presentation(),
            Self::Prometheus(PrometheusIngestor::Query(entity)) => entity.entity_presentation(),
            Self::ZeroMq(ZeroMqIngestor::Pull(entity)) => entity.entity_presentation(),
            Self::Sqs(SqsIngestor::Queue(entity)) => entity.entity_presentation(),
            Self::Websockets(WebsocketsIngestor::Connection(entity)) => {
                entity.entity_presentation()
            }
            Self::Websockets(WebsocketsIngestor::Endpoint(entity)) => entity.entity_presentation(),
            Self::Syslog(SyslogIngestor::Listener(entity)) => entity.entity_presentation(),
        }
    }
}

impl IngestorInput {
    /// The same entity configuration used by SHOW CREATE and DESCRIBE.
    pub fn entity_presentation(&self) -> EntityPresentation {
        match self {
            Self::Transport(input) => input.source.entity_presentation(),
            Self::Client(entity) => entity.entity_presentation(),
        }
    }
}

impl EmitterEntity {
    /// The same declared entity configuration used by canonical Plexus and inspection.
    pub fn entity_presentation(
        &self,
    ) -> error_stack::Result<EntityPresentation, CanonicalPlexusError> {
        let reference = match self.reference() {
            EmitterReference::Client(reference) => reference.client.as_str().to_owned(),
            EmitterReference::StorageClient(client) => client.as_str().to_owned(),
            EmitterReference::Endpoint(endpoint) => endpoint.as_str().to_owned(),
            EmitterReference::Schema(schema) => format!("SCHEMA {}", schema.as_str()),
        };
        let mut presentation = EntityPresentation {
            boundary: EntityBoundary::Emitter(self.kind()),
            reference,
            locator: None,
            options: BTreeMap::new(),
            mode: self.publishing().to_canonical_plexus_opt(),
            rate_limits: crate::RateLimits::NONE,
            quiesce: None,
            conflict: None,
            envelope: None,
        };
        self.present_options(&mut presentation)?;
        Ok(presentation)
    }

    fn present_options(
        &self,
        presentation: &mut EntityPresentation,
    ) -> error_stack::Result<(), CanonicalPlexusError> {
        match self {
            Self::Client(_) | Self::ZeroMq(_) | Self::Syslog(_) => {}
            Self::Sentry(SentryEmitter::Event(entity)) => {
                presentation
                    .optional_option("PLATFORM", entity.platform.as_deref().map(string_literal));
            }
            Self::Http(HttpEmitter::Request(entity)) => {
                presentation.written_option("METHOD", string_literal(&entity.method));
                presentation.written_option("PATH", string_literal(&entity.path));
                if !entity.headers.is_empty() {
                    presentation
                        .written_option("HEADERS", request_headers_to_plexus(&entity.headers));
                }
                presentation.response_arms(&entity.responses);
            }
            Self::Kafka(KafkaEmitter::Topic(entity)) => {
                presentation.external_locator(entity.topic.as_str())
            }
            Self::Pulsar(PulsarEmitter::Topic(entity)) => {
                presentation.external_locator(entity.topic.as_str())
            }
            Self::RabbitMq(entity) => entity.present_options(presentation)?,
            Self::Redis(RedisEmitter::PubSub(entity)) => {
                presentation.external_locator(entity.channel.as_str())
            }
            Self::Mqtt(MqttEmitter::Topic(entity)) => {
                presentation.external_locator(entity.topic.as_str());
                presentation.written_option("QOS", entity.qos.spelling().to_owned());
            }
            Self::Nats(entity) => entity.present_options(presentation),
            Self::Sqs(SqsEmitter::Queue(entity)) => {
                presentation.external_locator(entity.queue.as_str());
                let group = match &entity.fifo_group {
                    Some(group) => Some(expression_to_plexus(group)?),
                    None => None,
                };
                presentation.optional_option("FIFO GROUP", group);
                presentation.written_option("SEND", entity.send.keyword().to_owned());
            }
            Self::Otel(entity) => presentation.otel_options(entity)?,
            Self::Prometheus(PrometheusEmitter::Exposition(entity)) => {
                presentation.prometheus_exposition_options(entity)?;
            }
            Self::ClickHouse(ClickHouseEmitter::Table(entity)) => {
                presentation.external_locator(entity.table.as_str())
            }
            Self::BigQuery(BigQueryEmitter::Table(entity)) => {
                presentation.external_locator(entity.table.as_str())
            }
            Self::Elasticsearch(ElasticsearchEmitter::Index(entity)) => {
                presentation
                    .elasticsearch_options(entity.index.as_str(), entity.document_id.as_ref())?;
            }
            Self::Elasticsearch(ElasticsearchEmitter::DataStream(entity)) => {
                presentation
                    .elasticsearch_options(entity.stream.as_str(), entity.document_id.as_ref())?;
            }
            Self::Postgres(PostgresEmitter::Table(entity)) => {
                presentation.external_locator(entity.table.as_str());
                presentation.conflict = entity.conflict_action.conflict_clause();
            }
            Self::MySql(MySqlEmitter::Table(entity)) => {
                presentation.external_locator(entity.table.as_str());
                presentation.conflict = entity.conflict_action.conflict_clause();
            }
            Self::MongoDb(MongoDbEmitter::Collection(entity)) => {
                presentation.external_locator(entity.collection.as_str());
                presentation.conflict = entity.conflict_action.conflict_clause();
            }
            Self::Snowflake(SnowflakeEmitter::Table(entity)) => {
                presentation.external_locator(entity.table.as_str())
            }
            Self::Iceberg(IcebergEmitter::Table(entity)) => {
                presentation.external_locator(entity.table.as_str());
                presentation.written_option("NAMESPACE", string_literal(entity.namespace.as_str()));
                presentation.written_option("LOCATION", string_literal(&entity.location));
                let IcebergCatalog::Rest { client } = &entity.catalog;
                presentation.written_option("CATALOG", client.as_str().to_owned());
                presentation.written_option(
                    "COMMIT EACH",
                    format!("{} MAX SIZE {}", entity.commit_each, entity.max_commit_size),
                );
            }
        }
        Ok(())
    }
}

impl NatsEmitter {
    fn present_options(&self, presentation: &mut EntityPresentation) {
        match self {
            Self::Subject(entity) => presentation.external_locator(entity.subject.as_str()),
            Self::Stream(entity) => {
                presentation.external_locator(entity.stream.as_str());
                presentation.written_option("SUBJECT", string_literal(entity.subject.as_str()));
            }
        }
    }
}

impl RabbitMqEmitter {
    fn present_options(
        &self,
        presentation: &mut EntityPresentation,
    ) -> error_stack::Result<(), CanonicalPlexusError> {
        match self {
            Self::Queue(entity) => presentation.external_locator(entity.queue.as_str()),
            Self::Exchange(entity) => {
                presentation.external_locator(entity.exchange.as_str());
                presentation
                    .written_option("ROUTING KEY", expression_to_plexus(&entity.routing_key)?);
            }
        }
        Ok(())
    }
}

impl EntityPresentation {
    fn elasticsearch_options(
        &mut self,
        locator: &str,
        document_id: Option<&ElasticsearchDocumentId>,
    ) -> error_stack::Result<(), CanonicalPlexusError> {
        self.external_locator(locator);
        let provisioned = self.declaration("PROVISIONED");
        self.options.insert(
            provisioned.keywords,
            PresentedOption::WrittenInFull(provisioned.keywords.to_owned()),
        );
        let document_id = match document_id {
            Some(id) => Some(expression_to_plexus(id.expression())?),
            None => None,
        };
        self.optional_option("DOCUMENT ID", document_id);
        Ok(())
    }

    fn otel_options(
        &mut self,
        entity: &OtelEmitter,
    ) -> error_stack::Result<(), CanonicalPlexusError> {
        if let OtelEmitter::Metrics(entity) = entity {
            self.written_option("METRIC", entity.metric.to_canonical_plexus());
        }
        let mappings = entity.mappings();
        if !mappings.attributes.is_empty() {
            let items = value_mapping_items(&mappings.attributes)?;
            self.payload_option("ATTRIBUTES", PayloadOption::Mapping(items));
        }
        if !mappings.resource.is_empty() {
            let items = value_mapping_items(&mappings.resource)?;
            self.payload_option("RESOURCE", PayloadOption::Mapping(items));
        }
        if let Some(scope) = &mappings.scope {
            self.payload_option("SCOPE", PayloadOption::Text(scope.value_to_plexus()));
        }
        Ok(())
    }

    fn prometheus_exposition_options(
        &mut self,
        entity: &PrometheusExpositionEmitter,
    ) -> error_stack::Result<(), CanonicalPlexusError> {
        self.written_option("METRIC", entity.metric.to_canonical_plexus());
        self.written_option("MAX SERIES", entity.max_series.to_string());
        if !entity.labels.is_empty() {
            let items = value_mapping_items(&entity.labels)?;
            self.payload_option("LABELS", PayloadOption::Mapping(items));
        }
        Ok(())
    }
}

impl OtelScope {
    /// What `SCOPE` writes for this scope: its name, then its version where it has one.
    fn value_to_plexus(&self) -> String {
        let mut value = string_literal(&self.name);
        if let Some(version) = &self.version {
            value.push_str(" VERSION ");
            value.push_str(&string_literal(version));
        }
        value
    }

    /// The scope written as its `SCOPE` clause.
    pub(crate) fn to_canonical_plexus(&self) -> String {
        format!("SCOPE {}", self.value_to_plexus())
    }
}

impl OtelMetric {
    /// What `METRIC` writes for this metric: its name and unit, its description where it has one,
    /// then its kind.
    pub(crate) fn to_canonical_plexus(&self) -> String {
        let mut words = vec![
            string_literal(&self.name),
            "UNIT".to_owned(),
            string_literal(&self.unit),
        ];
        if let Some(description) = &self.description {
            words.push("DESCRIPTION".to_owned());
            words.push(string_literal(description));
        }
        match &self.kind {
            OtelMetricKind::Gauge => words.push("GAUGE".to_owned()),
            OtelMetricKind::Sum {
                monotonic,
                temporality,
            } => {
                words.push("SUM".to_owned());
                if *monotonic {
                    words.push("MONOTONIC".to_owned());
                }
                words.push(temporality.as_ref().to_owned());
            }
            OtelMetricKind::Histogram { temporality } => {
                words.push("HISTOGRAM".to_owned());
                words.push(temporality.as_ref().to_owned());
            }
        }
        words.join(" ")
    }
}
