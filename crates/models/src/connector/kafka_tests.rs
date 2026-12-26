//! Tests of the Kafka vocabulary's executable topic contract.
//!
//! Layer: test harness.
//! - **Owns.** Kafka declaration, client configuration, topic-name and consumer-group-name
//!   contract checks through the public vocabulary.
//! - **Depends on.** Kafka Models, entity kinds and shared declaration types.
//! - **Must not know.** librdkafka, parsing, planning or how a topic is consumed or produced to.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use rstest::rstest;

use super::*;
use crate::{
    ClientConfigEntry, ClientConfigNamespace, ClientConfigOwner, ClientConfigPresence,
    ClientConfigSchemaError, ClientConfigValue, ClientPooling, ConnectorOutcome, CreateClientKafka,
    EmitterEntityCapabilities, EmitterEntityKind, EmitterPublishingModeKind, IngestDeliveryKind,
    IngestQuiesceKind, IngestorEntityCapabilities, IngestorEntityKind, KafkaEmitterEntity,
    KafkaIngestorEntity, defined_names,
};

/// The keys Nervix sets on every Kafka consumer or producer it runs.
const NERVIX_OWNED: [&str; 5] = [
    "auto.offset.reset",
    "delivery.report.only.error",
    "enable.auto.commit",
    "enable.partition.eof",
    "group.id",
];

/// The Kafka outcome table is its sections, row for row and in their order. The emitter declares
/// the whole table, and the ingestor every row after a produced record's own refusals, which are
/// the only record rejections. The authentication section a connector reads apart is a section of
/// that one table, and each of its rows a misconfiguration.
#[test]
fn the_kafka_outcome_table_is_its_sections_in_order() {
    let mut rows = Vec::new();
    for section in KAFKA_OUTCOME_SECTIONS {
        rows.extend_from_slice(section);
    }

    assert_eq!(KAFKA_OUTCOMES, rows.as_slice());
    let emitter = KafkaTopicEmitter::CAPABILITIES
        .external_code
        .assured("the Kafka emitter declares the codes its broker answers with");
    assert_eq!(emitter.outcomes, rows.as_slice());
    let (record_refusals, ingestor) = rows.split_at(KAFKA_RECORD_REFUSALS.len());
    assert_eq!(KafkaTopicIngestor::EXTERNAL_OUTCOMES, ingestor);
    for row in record_refusals {
        assert_eq!(
            row.outcome,
            ConnectorOutcome::RecordRejection,
            "{}",
            row.answer
        );
    }
    for row in ingestor {
        assert_ne!(
            row.outcome,
            ConnectorOutcome::RecordRejection,
            "{}",
            row.answer
        );
    }
    assert!(KAFKA_OUTCOME_SECTIONS.contains(&KAFKA_AUTHENTICATION_REFUSALS));
    for row in KAFKA_AUTHENTICATION_REFUSALS {
        assert_eq!(
            row.outcome,
            ConnectorOutcome::Misconfiguration,
            "{}",
            row.answer
        );
    }
}

#[test]
fn topic_declarations_match_the_replayable_log_and_its_producer() {
    let ingest =
        IngestorEntityCapabilities::of(IngestorEntityKind::Kafka(KafkaIngestorEntity::Topic));
    let emit = EmitterEntityCapabilities::of(EmitterEntityKind::Kafka(KafkaEmitterEntity::Topic));

    assert_eq!(
        ingest.delivery,
        &[
            DeclaredDelivery::NO_ACK,
            DeclaredDelivery::ACK_SEQUENTIAL,
            DeclaredDelivery::ACK_PARALLEL
        ]
    );
    assert_eq!(
        ingest.declared_delivery(IngestDeliveryKind::AckRequest),
        None
    );
    assert_eq!(ingest.position_class, PositionClass::Replayable);
    assert_eq!(
        ingest.acknowledgement_confirmation,
        AcknowledgementConfirmation::Answered
    );
    assert!(!ingest.host.execution.is_every_node());
    assert_eq!(ingest.quiesce, &[DeclaredQuiesce::SUSPEND]);
    for undeclared in [
        IngestQuiesceKind::Buffer,
        IngestQuiesceKind::Drop,
        IngestQuiesceKind::Reject,
        IngestQuiesceKind::EndpointBufferImmediate,
        IngestQuiesceKind::EndpointBufferAfterResume,
    ] {
        assert_eq!(ingest.declared_quiesce(undeclared), None);
    }
    assert_eq!(
        emit.publishing_kinds(),
        &[
            EmitterPublishingModeKind::NoAck,
            EmitterPublishingModeKind::BrokerAck
        ]
    );
    assert_eq!(emit.body, EmitterBodyForm::Codec);
    assert!(!emit.requires_batch_transformation);
}

#[test]
fn both_topic_directions_share_the_topic_rule_and_the_client() {
    let ingest =
        IngestorEntityCapabilities::of(IngestorEntityKind::Kafka(KafkaIngestorEntity::Topic));
    let emit = EmitterEntityCapabilities::of(EmitterEntityKind::Kafka(KafkaEmitterEntity::Topic));
    let topic = Some(LocatorDeclaration {
        keywords: "TOPIC",
        name: LocatorName::External(KafkaTopicName::DECLARATION),
    });

    assert_eq!(ingest.locator, topic);
    assert_eq!(emit.locator, topic);
    assert_eq!(
        ingest.reference,
        IngestorReferenceKind::Client(ConnectorKind::Kafka)
    );
    assert_eq!(
        emit.reference,
        EmitterReferenceKind::Client(ConnectorKind::Kafka)
    );
    assert_eq!(
        CreateClientKafka::<u64>::DECLARATION.pooling,
        ClientPooling::Unpooled
    );
    assert!(CreateClientKafka::<u64>::DECLARATION.options.is_empty());
}

#[test]
fn records_carry_ordered_repeated_headers_and_their_log_position() {
    let ingest =
        IngestorEntityCapabilities::of(IngestorEntityKind::Kafka(KafkaIngestorEntity::Topic));
    let emit = EmitterEntityCapabilities::of(EmitterEntityKind::Kafka(KafkaEmitterEntity::Topic));
    let ordered = HeaderModel::exact(HeaderLayout::OrderedRepeats);
    let read = ingest
        .headers
        .assured("Kafka topic ingestors declare a header model");

    assert_eq!(read.layout, ordered.layout);
    assert_eq!(read.names, ordered.names);
    assert_eq!(read.values, ordered.values);
    let rule = read
        .value_reading
        .assured("Kafka declares how its header values are converted to text");
    assert!(rule.contains("each invalid sequence with U+FFFD"));
    assert!(rule.contains("A null value reads as an empty string."));
    assert_eq!(emit.headers, Some(ordered));
    assert_eq!(
        ingest.metadata.fields(),
        [
            IngestorMetadataField::new("topic", IngestorMetadataType::String),
            IngestorMetadataField::new("partition", IngestorMetadataType::I32),
            IngestorMetadataField::new("offset", IngestorMetadataType::I64),
            IngestorMetadataField::new("key", IngestorMetadataType::Bytes),
            IngestorMetadataField::new("timestamp", IngestorMetadataType::Datetime),
            IngestorMetadataField::new("timestamp_type", IngestorMetadataType::String),
            IngestorMetadataField::new("tombstone", IngestorMetadataType::Bool),
        ]
    );
    assert!(emit.options.is_empty());
    assert_eq!(
        emit.envelope,
        [
            EnvelopeClauseKind::Key,
            EnvelopeClauseKind::PartitionFromBranch,
            EnvelopeClauseKind::Timestamp,
        ]
    );
    assert!(
        defined_names(ConnectorKind::Kafka)
            .properties_for(EmitterEntityKind::Kafka(KafkaEmitterEntity::Topic))
            .is_empty()
    );
}

#[test]
fn offsets_belong_to_the_domain_or_to_a_named_consumer_group() {
    let ingest =
        IngestorEntityCapabilities::of(IngestorEntityKind::Kafka(KafkaIngestorEntity::Topic));
    let [offsets, instances] = ingest.options else {
        panic!("a Kafka topic ingestor declares its offset ownership and its instances");
    };

    assert_eq!(*instances, OptionDeclaration::TRANSPORT_PARTITION_INSTANCES);
    assert_eq!(offsets.keywords, "OFFSET BY");
    assert_eq!(offsets.presence, OptionPresence::Required);
    let OptionForm::Choice([domain, earliest, latest]) = offsets.form else {
        panic!("OFFSET BY chooses the domain or a consumer group with its start position");
    };
    assert_eq!(domain.name, "DOMAIN");
    assert_eq!(domain.value, None);
    assert_eq!(earliest.name, "CONSUMER GROUP START AT EARLIEST");
    assert_eq!(latest.name, "CONSUMER GROUP START AT LATEST");
    for group in [earliest, latest] {
        assert_eq!(
            group.value,
            Some(OptionValue::Name(KafkaConsumerGroupName::DECLARATION))
        );
    }
}

/// A topic ingestor of `topic` whose offsets `offset_mode` owns, running as `instances`.
fn topic_ingestor(
    offset_mode: KafkaOffsetMode,
    instances: crate::IngestorInstances,
) -> KafkaTopicIngestor {
    KafkaTopicIngestor {
        client: ClientName::parse("broker").assured("the fixture name is valid"),
        topic: KafkaTopicName::parse("orders").assured("the fixture name is valid"),
        offset_mode,
        instances,
        mode: KafkaIngestMode::NoAck,
        rate_limits: crate::RateLimits::NONE,
        quiesce: IngestQuiesceMode::Suspend,
    }
}

/// The offsets a consumer group named `readers` owns, starting at `start_at`.
fn group_offsets(start_at: IngestStartPosition) -> KafkaOffsetMode {
    KafkaOffsetMode::ConsumerGroup {
        group: KafkaConsumerGroupName::parse("readers").assured("the fixture name is valid"),
        start_at,
    }
}

/// Each instance of `INSTANCES PER TRANSPORT PARTITION` owns the offsets of the partitions dealt
/// to it, so the declaration requires the domain's offsets for that form and nothing for a count.
/// An ingestor names the `OFFSET BY` choice it makes as the option declares it, and the
/// vocabulary refuses the form beside every consumer group, naming the choice the statement makes.
#[rstest]
#[case::domain(KafkaOffsetMode::Domain, None)]
#[case::group_from_earliest(
    group_offsets(IngestStartPosition::Earliest),
    Some(
        "KAFKA TOPIC ingestors write INSTANCES PER TRANSPORT PARTITION only with OFFSET BY \
         DOMAIN; the statement writes OFFSET BY CONSUMER GROUP START AT EARLIEST"
    )
)]
#[case::group_from_latest(
    group_offsets(IngestStartPosition::Latest),
    Some(
        "KAFKA TOPIC ingestors write INSTANCES PER TRANSPORT PARTITION only with OFFSET BY \
         DOMAIN; the statement writes OFFSET BY CONSUMER GROUP START AT LATEST"
    )
)]
fn transport_partition_instances_require_the_domains_offsets(
    #[case] offset_mode: KafkaOffsetMode,
    #[case] refusal: Option<&str>,
) {
    let declared = KafkaTopicIngestor::CAPABILITIES;
    assert_eq!(
        declared.instancing,
        crate::IngestorInstancingCapability::PerTransportPartition {
            requires: &[ChoiceRequirement {
                option: "OFFSET BY",
                choices: &["DOMAIN"],
            }],
            competing_requires: &[],
        }
    );
    let Some(offsets) = declared.option("OFFSET BY") else {
        panic!("a Kafka topic ingestor declares its offset ownership");
    };
    assert!(offsets.choice(offset_mode.choice()).is_some());

    let counted = topic_ingestor(offset_mode.clone(), crate::IngestorInstances::ONE);
    assert_eq!(counted.chosen("OFFSET BY"), Some(offset_mode.choice()));
    assert_eq!(counted.chosen("INSTANCES"), Some("<count>"));
    assert_eq!(counted.unmet_instancing(), None);

    let following = topic_ingestor(offset_mode, crate::IngestorInstances::PerTransportPartition);
    assert_eq!(
        following.chosen("INSTANCES"),
        Some("PER TRANSPORT PARTITION")
    );
    assert_eq!(
        following
            .unmet_instancing()
            .map(|unmet| unmet.to_string())
            .as_deref(),
        refusal
    );
}

#[test]
fn batching_is_optional_and_bounded_by_what_the_producer_learns() {
    let emit = EmitterEntityCapabilities::of(EmitterEntityKind::Kafka(KafkaEmitterEntity::Topic));

    assert_eq!(emit.batch, EmitterBatchLegality::Optional { maximum: None });
}

#[test]
fn no_client_deadline_key_bounds_a_kafka_wait() {
    let ingest =
        IngestorEntityCapabilities::of(IngestorEntityKind::Kafka(KafkaIngestorEntity::Topic));
    let emit = EmitterEntityCapabilities::of(EmitterEntityKind::Kafka(KafkaEmitterEntity::Topic));

    assert!(ingest.bounds.deadline_keys().is_empty());
    assert!(emit.bounds.deadline_keys().is_empty());
    let confirmed_delivery = emit
        .bounds
        .waits
        .iter()
        .find(|wait| wait.wait == "delivery under ACK")
        .assured("the emitter declares its confirmed delivery wait");
    assert_eq!(confirmed_delivery.bound, WaitBound::Clause("ACK TIMEOUT"));
    let given_up_wait =
        "a failed publish under ACK, for the reports of the records its purge gave up";
    let given_up = emit
        .bounds
        .waits
        .iter()
        .find(|wait| wait.wait == given_up_wait)
        .assured("the emitter declares the wait of a failed confirmed publish for its purge");
    assert_eq!(given_up.bound, WaitBound::Clause("ACK TIMEOUT"));
}

fn config_entry(key: &str, value: &str) -> ClientConfigEntry {
    ClientConfigEntry {
        key: key.to_string(),
        value: value.to_string(),
    }
}

#[test]
fn client_schema_requires_the_broker_list_and_passes_every_property_to_the_driver() {
    let config = CreateClientKafka::<u64>::DECLARATION.config;
    let bootstrap = config
        .key("bootstrap.servers")
        .assured("the Kafka client declares its broker list");

    assert_eq!(bootstrap.presence, ClientConfigPresence::Required);
    assert_eq!(bootstrap.value, ClientConfigValue::String);
    for key in config.keys() {
        assert_eq!(
            key.owner,
            ClientConfigOwner::Driver,
            "librdkafka interprets '{}'",
            key.name
        );
    }
    for secret in [
        "sasl.oauthbearer.config",
        "sasl.password",
        "sasl.username",
        "ssl.key.password",
        "ssl.key.pem",
    ] {
        let key = config
            .key(secret)
            .assured("the declared key list names every Kafka credential");
        assert!(key.confidential, "{secret} is redacted by inspection");
    }
    assert_eq!(config.namespaces(), &[ClientConfigNamespace::All]);
    assert_eq!(config.reserved(), &NERVIX_OWNED);
    assert_eq!(
        config.ownership_label(),
        "declared keys and driver-delegated property namespaces"
    );
}

#[test]
fn client_schema_refuses_a_client_without_a_broker_list() {
    let refusal = CreateClientKafka::<u64>::DECLARATION
        .config
        .validate(&[config_entry("client.id", "nervix")])
        .expect_err("a Kafka client reaches no broker without bootstrap.servers");

    assert_eq!(
        refusal.current_context(),
        &ClientConfigSchemaError::MissingRequired {
            key: "bootstrap.servers"
        }
    );
}

#[test]
fn client_schema_refuses_every_key_nervix_sets() {
    for key in NERVIX_OWNED {
        let refusal = CreateClientKafka::<u64>::DECLARATION
            .config
            .validate(&[
                config_entry("bootstrap.servers", "127.0.0.1:9092"),
                config_entry(key, "value"),
            ])
            .expect_err("Nervix sets this key on every Kafka consumer or producer it runs");
        let statement_key = key == "auto.offset.reset";
        match refusal.current_context() {
            ClientConfigSchemaError::SetByStatement { key: refused, .. } if statement_key => {
                assert_eq!(refused, key);
            }
            ClientConfigSchemaError::Reserved { key: refused } if !statement_key => {
                assert_eq!(refused, key);
            }
            refusal => panic!("'{key}' is refused for the wrong reason: {refusal}"),
        }
    }
}

#[test]
fn client_schema_accepts_the_drivers_topic_creation_setting() {
    for value in ["true", "false"] {
        CreateClientKafka::<u64>::DECLARATION
            .config
            .validate(&[
                config_entry("bootstrap.servers", "127.0.0.1:9092"),
                config_entry("allow.auto.create.topics", value),
            ])
            .assured("the Kafka client passes topic creation policy to librdkafka");
    }
}

#[test]
fn client_schema_refuses_auto_offset_reset_and_names_the_clause_that_sets_it() {
    let refusal = CreateClientKafka::<u64>::DECLARATION
        .config
        .validate(&[
            config_entry("bootstrap.servers", "127.0.0.1:9092"),
            config_entry("auto.offset.reset", "earliest"),
        ])
        .expect_err("START AT sets where a consumer group starts");

    assert_eq!(
        refusal.current_context(),
        &ClientConfigSchemaError::SetByStatement {
            key: "auto.offset.reset".to_string(),
            clause: "START AT on the consumer group of the KAFKA TOPIC ingestor",
        }
    );
    assert_eq!(
        refusal.current_context().to_string(),
        "client config key 'auto.offset.reset' is set by a statement; write START AT on the \
         consumer group of the KAFKA TOPIC ingestor"
    );
}

#[test]
fn client_schema_accepts_each_librdkafka_property_under_the_java_clients_name() {
    let config = CreateClientKafka::<u64>::DECLARATION.config;
    let broker = config_entry("bootstrap.servers", "127.0.0.1:9092");
    let pairs: Vec<_> = config
        .aliases()
        .iter()
        .map(|alias| (alias.alias, alias.accepted))
        .collect();
    assert_eq!(
        pairs,
        [
            ("compression.codec", "compression.type"),
            ("fetch.message.max.bytes", "max.partition.fetch.bytes"),
            ("max.in.flight", "max.in.flight.requests.per.connection"),
            ("message.send.max.retries", "retries"),
            ("message.timeout.ms", "delivery.timeout.ms"),
            ("metadata.broker.list", "bootstrap.servers"),
            ("queue.buffering.max.ms", "linger.ms"),
            ("request.required.acks", "acks"),
            ("sasl.mechanisms", "sasl.mechanism"),
            (
                "sasl.oauthbearer.client.id",
                "sasl.oauthbearer.client.credentials.client.id"
            ),
            (
                "sasl.oauthbearer.client.secret",
                "sasl.oauthbearer.client.credentials.client.secret"
            ),
        ]
    );
    for alias in config.aliases() {
        assert_eq!(
            config.key(alias.alias),
            None,
            "'{}' is no declared key",
            alias.alias
        );
        let refusal = config
            .validate(&[broker.clone(), config_entry(alias.alias, "1")])
            .expect_err("a Kafka client writes each librdkafka property under one name");
        assert_eq!(
            refusal.current_context(),
            &ClientConfigSchemaError::DriverAlias {
                key: alias.alias.to_string(),
                accepted: alias.accepted,
            }
        );
        let mut accepted = vec![config_entry(alias.accepted, "1")];
        if alias.accepted != "bootstrap.servers" {
            accepted.push(broker.clone());
        }
        config
            .validate(&accepted)
            .assured("librdkafka reads the accepted name and checks its value offline");
    }
}

#[test]
fn client_schema_refuses_a_key_written_under_librdkafkas_topic_prefix() {
    let config = CreateClientKafka::<u64>::DECLARATION.config;
    let broker = config_entry("bootstrap.servers", "127.0.0.1:9092");
    let stripped = config
        .stripped_prefix()
        .assured("the Kafka client declares librdkafka's topic prefix");
    assert_eq!(stripped.prefix, "topic.");
    for key in [
        "topic.message.timeout.ms",
        "topic.delivery.timeout.ms",
        "topic.acks",
        "topic.auto.offset.reset",
        "topic.compression.type",
        "topic.enable.auto.commit",
    ] {
        let refusal = config
            .validate(&[broker.clone(), config_entry(key, "1")])
            .expect_err("librdkafka reads the key as a default-topic property's other name");
        assert_eq!(
            refusal.current_context(),
            &ClientConfigSchemaError::DriverPrefix {
                key: key.to_string(),
                prefix: "topic.",
            }
        );
    }
    assert_eq!(
        stripped.properties,
        [
            "topic.blacklist",
            "topic.metadata.propagation.max.ms",
            "topic.metadata.refresh.fast.cnt",
            "topic.metadata.refresh.fast.interval.ms",
            "topic.metadata.refresh.interval.ms",
            "topic.metadata.refresh.sparse",
        ]
    );
    for property in stripped.properties {
        config
            .validate(&[broker.clone(), config_entry(property, "1000")])
            .assured("librdkafka's own global properties under the prefix pass through");
    }
}

#[test]
fn client_schema_accepts_the_broker_list_with_any_driver_property() {
    CreateClientKafka::<u64>::DECLARATION
        .config
        .validate(&[
            config_entry("bootstrap.servers", "broker-1:9092,broker-2:9092"),
            config_entry("security.protocol", "sasl_ssl"),
            config_entry("sasl.password", "declared-secret"),
            config_entry("topic.metadata.refresh.interval.ms", "1000"),
        ])
        .assured("librdkafka owns every property beside the broker list and checks it offline");
}

#[rstest]
#[case("orders")]
#[case("Orders.EU_v2-1")]
#[case("..orders")]
#[case("a")]
fn topic_names_preserve_every_literal_character(#[case] raw: &str) {
    let topic = KafkaTopicName::try_from(raw).assured("each fixture is a valid Kafka topic");

    assert_eq!(topic.as_str(), raw);
    assert_eq!(topic.to_string(), raw);
}

#[test]
fn a_topic_fills_at_most_249_bytes() {
    let at_bound = "t".repeat(249);
    let topic =
        KafkaTopicName::try_from(at_bound.as_str()).assured("249 bytes fit the Kafka topic bound");
    assert_eq!(topic.as_str(), at_bound);

    let above_bound = "t".repeat(250);
    assert_eq!(
        KafkaTopicName::try_from(above_bound.as_str()),
        Err(ExternalNameError::TooLong {
            max: 249,
            actual: 250,
        })
    );
}

#[rstest]
#[case("", ExternalNameError::Empty)]
#[case(".", ExternalNameError::Reserved { name: "." })]
#[case("..", ExternalNameError::Reserved { name: ".." })]
#[case("orders/eu", ExternalNameError::InvalidChar { ch: '/' })]
#[case("Orders EU", ExternalNameError::InvalidChar { ch: ' ' })]
#[case("orders:eu", ExternalNameError::InvalidChar { ch: ':' })]
#[case("commandes-été", ExternalNameError::InvalidChar { ch: 'é' })]
fn topic_names_outside_the_kafka_rule_are_refused(
    #[case] raw: &str,
    #[case] refusal: ExternalNameError,
) {
    assert_eq!(KafkaTopicName::try_from(raw), Err(refusal));
}

#[rstest]
#[case("readers")]
#[case("Readers EU")]
#[case("nervix/orders.v2")]
#[case("lecteurs-été")]
fn consumer_group_names_preserve_every_literal_character(#[case] raw: &str) {
    let group =
        KafkaConsumerGroupName::try_from(raw).assured("each fixture is a valid consumer group");

    assert_eq!(group.as_str(), raw);
}

#[test]
fn a_consumer_group_fills_at_most_255_bytes() {
    let at_bound = "g".repeat(255);
    let group = KafkaConsumerGroupName::try_from(at_bound.as_str())
        .assured("255 bytes fit the consumer group bound");
    assert_eq!(group.as_str(), at_bound);

    let multibyte_above_bound = "é".repeat(128);
    assert_eq!(
        KafkaConsumerGroupName::try_from(multibyte_above_bound.as_str()),
        Err(ExternalNameError::TooLong {
            max: 255,
            actual: 256,
        })
    );
}

#[rstest]
#[case("", ExternalNameError::Empty)]
#[case("readers\tEU", ExternalNameError::InvalidChar { ch: '\t' })]
#[case("readers\u{0}", ExternalNameError::InvalidChar { ch: '\u{0}' })]
fn consumer_group_names_outside_the_rule_are_refused(
    #[case] raw: &str,
    #[case] refusal: ExternalNameError,
) {
    assert_eq!(KafkaConsumerGroupName::try_from(raw), Err(refusal));
}
