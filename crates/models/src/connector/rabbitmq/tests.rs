//! RabbitMQ's executable declaration contract.
//!
//! Layer: test harness.
//! - **Owns.** Queue- and exchange-name protocol boundaries and the current client, ingest and emit
//!   contracts.
//! - **Depends on.** The RabbitMQ vocabulary and shared declaration types.
//! - **Must not know.** The AMQP driver, graph execution or language grammar.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "qualifies RabbitMQ vocabulary declarations and external names"
    )
)]

use meticulous::{OptionExt as _, ResultExt as _};
use rstest::rstest;

use super::*;
use crate::{
    ClientConfigBlock, ClientConfigEntity, ClientConfigEntry, ClientConfigKey,
    ClientConfigPresence, ClientConfigReaders, ClientConfigSchemaError, ClientConfigValue,
    ClientPooling, EmitterEntityCapabilities, EmitterEntityKind, EmitterPublishingModeKind,
    ExternalNameError, IngestorEntityCapabilities, IngestorEntityKind, LostInFlightAction,
    RabbitMqEmitterEntity, RabbitMqIngestorEntity, RuntimeCapability, ZeroMqIngestorEntity,
    defined_names,
};

const RABBITMQ_MAX_MESSAGE_SIZE: &str =
    nervix_connector_rabbitmq_declarations::MAX_MESSAGE_SIZE.name;

#[rstest]
#[case::mixed_case("Orders.Mixed-01".to_owned())]
#[case::quoted("Orders 'north' \\ \"east\"".to_owned())]
#[case::ascii_limit("Q".repeat(255))]
#[case::utf8_limit(format!("{}Z", "é".repeat(127)))]
fn queue_names_preserve_the_complete_external_spelling(#[case] text: String) {
    let queue = RabbitMqQueueName::parse(&text).assured("the case is a valid AMQP queue name");
    assert_eq!(queue.as_str(), text);
    assert_eq!(queue.to_string(), text);
}

#[rstest]
#[case::empty(String::new(), ExternalNameError::Empty)]
#[case::ascii_over_limit("Q".repeat(256), ExternalNameError::TooLong { max: 255, actual: 256 })]
#[case::utf8_over_limit("é".repeat(128), ExternalNameError::TooLong { max: 255, actual: 256 })]
fn queue_names_report_the_protocol_byte_boundary(
    #[case] text: String,
    #[case] expected: ExternalNameError,
) {
    let failure = RabbitMqQueueName::parse(&text).expect_err("the case exceeds the name contract");
    assert_eq!(failure.current_context(), &expected);
}

#[rstest]
#[case::mixed_case("Events.Mixed-01".to_owned())]
#[case::predeclared("amq.topic".to_owned())]
#[case::ascii_limit("X".repeat(255))]
#[case::utf8_limit(format!("{}Z", "é".repeat(127)))]
fn exchange_names_preserve_the_complete_external_spelling(#[case] text: String) {
    let exchange =
        RabbitMqExchangeName::parse(&text).assured("the case is a valid AMQP exchange name");
    assert_eq!(exchange.as_str(), text);
}

/// The default exchange's empty name is the one a QUEUE emitter publishes through, never one an
/// EXCHANGE emitter names.
#[rstest]
#[case::default_exchange(String::new(), ExternalNameError::Empty)]
#[case::ascii_over_limit("X".repeat(256), ExternalNameError::TooLong { max: 255, actual: 256 })]
#[case::utf8_over_limit("é".repeat(128), ExternalNameError::TooLong { max: 255, actual: 256 })]
fn exchange_names_report_the_protocol_byte_boundary(
    #[case] text: String,
    #[case] expected: ExternalNameError,
) {
    let failure =
        RabbitMqExchangeName::parse(&text).expect_err("the case exceeds the name contract");
    assert_eq!(failure.current_context(), &expected);
}

#[test]
fn client_configuration_keeps_uri_queries_at_the_driver_boundary() {
    let declaration = CreateClientRabbitMq::<u64>::DECLARATION;
    assert_eq!(
        CreateClientRabbitMq::<u64>::CONNECTOR,
        ConnectorKind::RabbitMq
    );
    assert_eq!(declaration.pooling, ClientPooling::Unpooled);
    assert_eq!(
        declaration.config.key("addr").map(|key| key.value),
        Some(ClientConfigValue::DriverAddress)
    );
    assert_eq!(declaration.options, &[]);
}

const QUEUE_INGESTOR: ClientConfigEntity =
    ClientConfigEntity::Ingestor(IngestorEntityKind::RabbitMq(RabbitMqIngestorEntity::Queue));

fn entry(key: &str, value: &str) -> ClientConfigEntry {
    ClientConfigEntry {
        key: key.to_owned(),
        value: value.to_owned(),
    }
}

#[test]
fn a_queue_ingestor_requires_the_largest_message_body_its_client_assembles() {
    let schema = CreateClientRabbitMq::<u64>::DECLARATION.config;
    let key = schema
        .key(RABBITMQ_MAX_MESSAGE_SIZE)
        .assured("RabbitMQ declares max_message_size");
    assert_eq!(key.name, "max_message_size");
    assert_eq!(key.presence, ClientConfigPresence::Required);
    assert_eq!(key.value, ClientConfigValue::PositiveInteger);
    assert_eq!(key.block, ClientConfigBlock::Ingestor);
    assert_eq!(key.readers, ClientConfigReaders::Only(&[QUEUE_INGESTOR]));

    let address = entry("addr", "amqp://broker.example.net:5672");
    schema
        .validate(std::slice::from_ref(&address))
        .assured("a client that no queue ingestor reads through needs no limit");
    let missing = schema
        .validate_entity_requirements(std::slice::from_ref(&address), QUEUE_INGESTOR)
        .expect_err("a queue ingestor refuses a client without the limit");
    assert_eq!(
        missing.current_context(),
        &ClientConfigSchemaError::MissingEntityKey {
            key: "max_message_size",
            block: ClientConfigBlock::Ingestor,
            entity: QUEUE_INGESTOR,
        }
    );
    assert_eq!(
        format!("{missing:#}"),
        "missing client config key 'max_message_size' in INGESTOR, required by RABBITMQ QUEUE \
         ingestor"
    );
    schema
        .validate_entity_requirements(
            &[address.clone(), entry(RABBITMQ_MAX_MESSAGE_SIZE, "1048576")],
            QUEUE_INGESTOR,
        )
        .assured("a queue ingestor reads a client that sets the limit");
    for emitter in [
        RabbitMqEmitterEntity::Queue,
        RabbitMqEmitterEntity::Exchange,
    ] {
        schema
            .validate_entity_requirements(
                std::slice::from_ref(&address),
                ClientConfigEntity::Emitter(EmitterEntityKind::RabbitMq(emitter)),
            )
            .assured("an emitter never reads the limit, so it needs none");
    }
    let zero = schema
        .validate(&[address, entry(RABBITMQ_MAX_MESSAGE_SIZE, "0")])
        .expect_err("a limit of no bytes is refused before commit");
    assert!(
        format!("{zero:#}").contains("max_message_size"),
        "the refusal names the key: {zero:#}"
    );
}

#[rstest]
#[case::trust(&["tls_ca_file"], "tls_ca_file")]
#[case::identity(&["tls_cert_file", "tls_key_file"], "tls_cert_file")]
#[case::trust_and_identity(&["tls_ca_file", "tls_cert_file", "tls_key_file"], "tls_ca_file")]
fn tls_files_require_amqps_at_each_configuration_boundary(
    #[case] files: &[&str],
    #[case] refused_key: &'static str,
    #[values(false, true)] rendered: bool,
) {
    let schema = CreateClientRabbitMq::<u64>::DECLARATION.config;
    let mut config = vec![ClientConfigEntry {
        key: "addr".to_owned(),
        value: "amqp://private-user:private-password@private-broker:5672/private-vhost".to_owned(),
    }];
    for key in files {
        config.push(ClientConfigEntry {
            key: (*key).to_owned(),
            value: format!("/private-files/{key}.pem"),
        });
    }
    let result = if rendered {
        schema.validate_rendered(&config)
    } else {
        schema.validate(&config)
    };
    let failure = result.expect_err("TLS files require an amqps address before file inspection");
    assert_eq!(
        failure.current_context(),
        &ClientConfigSchemaError::RequiresScheme {
            key: refused_key,
            address: "addr",
            scheme: "amqps",
        }
    );
    assert_eq!(
        format!("{failure:#}"),
        format!("client config key '{refused_key}' requires 'addr' to use amqps")
    );

    config[0].value =
        "amqps://private-user:private-password@private-broker:5671/private-vhost".to_owned();
    let result = if rendered {
        schema.validate_rendered(&config)
    } else {
        schema.validate(&config)
    };
    result.assured("the same complete TLS configuration is valid with amqps");
    for key in files {
        let declaration = schema.key(key).assured("RabbitMQ declares each TLS file");
        assert_eq!(
            declaration.presence,
            ClientConfigPresence::OptionalForScheme {
                address: "addr",
                scheme: "amqps",
            }
        );
    }
}

#[test]
fn queue_ingestion_declares_current_consumer_modes_and_transport_bounds() {
    let declaration = RabbitMqQueueIngestor::CAPABILITIES;
    assert_eq!(
        declaration.reference,
        IngestorReferenceKind::Client(ConnectorKind::RabbitMq)
    );
    assert_eq!(
        declaration.delivery,
        &[
            DeclaredDelivery::NO_ACK,
            DeclaredDelivery::ACK_SEQUENTIAL,
            DeclaredDelivery::ACK_PARALLEL,
        ]
    );
    assert_eq!(declaration.quiesce, &[DeclaredQuiesce::SUSPEND]);
    assert_eq!(declaration.position_class, PositionClass::BrokerRedelivered);
    assert_eq!(
        declaration.acknowledgement_confirmation,
        AcknowledgementConfirmation::Written
    );
    assert!(!declaration.host.execution.is_every_node());
    assert_eq!(declaration.options, &[OptionDeclaration::INSTANCES]);
    let mut metadata = Vec::new();
    for field in declaration.metadata.fields() {
        metadata.push((field.name(), field.ty()));
    }
    assert_eq!(
        metadata,
        [
            ("exchange", IngestorMetadataType::String),
            ("routing_key", IngestorMetadataType::String),
            ("delivery_tag", IngestorMetadataType::U64),
            ("redelivered", IngestorMetadataType::Bool),
            ("content_type", IngestorMetadataType::String),
            ("content_encoding", IngestorMetadataType::String),
            ("message_id", IngestorMetadataType::String),
            ("correlation_id", IngestorMetadataType::String),
            ("reply_to", IngestorMetadataType::String),
            ("type", IngestorMetadataType::String),
            ("app_id", IngestorMetadataType::String),
            ("user_id", IngestorMetadataType::String),
            ("priority", IngestorMetadataType::U8),
            ("expiration", IngestorMetadataType::String),
            ("timestamp", IngestorMetadataType::Datetime),
        ]
    );
    assert_eq!(
        declaration.headers,
        Some(HeaderModel::exact(HeaderLayout::SortedByName))
    );
    assert_eq!(
        declaration.locator,
        Some(LocatorDeclaration {
            keywords: "QUEUE",
            name: LocatorName::External(RabbitMqQueueName::DECLARATION),
        })
    );
    assert_eq!(declaration.bounds.buffers.len(), 4);
    assert_eq!(
        declaration.bounds.buffers[0].bound,
        BufferBound::Bounded {
            capacity: BufferCapacity::Setting("one frame_max each way, at least 64 KiB"),
            overflow: BufferOverflow::Backpressure,
        }
    );
    assert_eq!(
        declaration.bounds.buffers[1].bound,
        BufferBound::Bounded {
            capacity: BufferCapacity::client(
                &nervix_connector_rabbitmq_declarations::MAX_MESSAGE_SIZE,
                crate::BufferLimitUnit::Bytes,
                crate::BufferLimitScope::PerMessage
            ),
            overflow: BufferOverflow::DropAndCount,
        }
    );
    const NO_ACK_LIMIT: BufferCapacity = BufferCapacity::client(
        &nervix_connector_rabbitmq_declarations::NO_ACK_BUFFER_MESSAGES,
        crate::BufferLimitUnit::Messages,
        crate::BufferLimitScope::PerOwner,
    );
    assert_eq!(
        declaration.bounds.buffers[2].bound,
        BufferBound::Bounded {
            capacity: BufferCapacity::DeliveryMessages {
                description: "no_ack_buffer_messages under NO ACK, 8 by default; 1 under ACK \
                              SEQUENTIAL; ACK PARALLEL MAX otherwise",
                no_ack: &NO_ACK_LIMIT,
            },
            overflow: BufferOverflow::Backpressure,
        }
    );
    assert_eq!(
        declaration.bounds.buffers[3].bound,
        BufferBound::Bounded {
            capacity: BufferCapacity::DeliveryMessages {
                description: "1 under NO ACK and ACK SEQUENTIAL; ACK PARALLEL MAX otherwise, at \
                              most 65,535",
                no_ack: &BufferCapacity::Items {
                    count: 1,
                    unit: crate::BufferLimitUnit::Messages,
                    detail: "delivery",
                },
            },
            overflow: BufferOverflow::Backpressure,
        }
    );
    assert_eq!(declaration.bounds.waits.len(), 5);
    assert_eq!(
        declaration.bounds.waits[0].bound,
        WaitBound::Clause("BATCH TIMEOUT")
    );
    assert_eq!(
        declaration.bounds.waits[1].bound,
        WaitBound::Key {
            key: ClientConfigKey::CONNECT_TIMEOUT,
            omitted: OmittedDeadline::Default(DEFAULT_CONNECT_TIMEOUT),
        }
    );
    assert_eq!(
        declaration.bounds.waits[2].bound,
        WaitBound::Key {
            key: ClientConfigKey::CONNECT_TIMEOUT,
            omitted: OmittedDeadline::Default(DEFAULT_CONNECT_TIMEOUT),
        }
    );
    assert_eq!(
        declaration.bounds.waits[3].bound,
        WaitBound::Key {
            key: ClientConfigKey::CONNECT_TIMEOUT,
            omitted: OmittedDeadline::Default(DEFAULT_CONNECT_TIMEOUT),
        }
    );
    assert_eq!(
        declaration.bounds.waits[4].bound,
        WaitBound::Driver("twice the negotiated heartbeat")
    );
    assert_eq!(
        declaration.bounds.deadline_keys(),
        vec![ClientConfigKey::CONNECT_TIMEOUT]
    );
}

#[test]
fn queue_emission_declares_codec_batches_and_broker_confirmation_modes() {
    let declaration = RabbitMqQueueEmitter::CAPABILITIES;
    assert_eq!(
        declaration.reference,
        EmitterReferenceKind::Client(ConnectorKind::RabbitMq)
    );
    assert_eq!(declaration.body, EmitterBodyForm::Codec);
    assert_eq!(
        declaration.batch,
        EmitterBatchLegality::Optional { maximum: None }
    );
    assert!(!declaration.requires_batch_transformation);
    assert_eq!(
        declaration.publishing_kinds(),
        &[
            EmitterPublishingModeKind::NoAck,
            EmitterPublishingModeKind::BrokerAck,
        ]
    );
    assert!(
        declaration
            .lost_in_flight
            .requires_in_every_transport(EmitterPublishingModeKind::NoAck)
    );
    assert!(
        !declaration
            .lost_in_flight
            .offered_in(EmitterPublishingModeKind::BrokerAck)
    );
    assert_eq!(
        declaration.headers,
        Some(HeaderModel::exact(HeaderLayout::SortedByName))
    );
    assert_eq!(
        declaration.locator,
        RabbitMqQueueIngestor::CAPABILITIES.locator
    );
    assert_eq!(declaration.options, &[]);
    assert_emitter_envelope(
        EmitterEntityKind::RabbitMq(RabbitMqEmitterEntity::Queue),
        declaration,
    );
    assert_emitter_buffers(declaration.bounds);
    assert_eq!(
        declaration.bounds.deadline_keys(),
        vec![ClientConfigKey::TIMEOUT, ClientConfigKey::CONNECT_TIMEOUT]
    );
}

fn assert_emitter_envelope(kind: EmitterEntityKind, declaration: EmitterEntityCapabilities) {
    assert_eq!(
        declaration.envelope,
        &[
            EnvelopeClauseKind::Persistent,
            EnvelopeClauseKind::Mandatory,
            EnvelopeClauseKind::Timestamp,
        ]
    );
    let properties = defined_names(ConnectorKind::RabbitMq)
        .properties_for(kind)
        .iter()
        .map(|property| (property.name, property.ty))
        .collect::<Vec<_>>();
    assert_eq!(
        properties,
        vec![
            ("content_type", crate::PropertyType::String),
            ("content_encoding", crate::PropertyType::String),
            ("message_id", crate::PropertyType::String),
            ("correlation_id", crate::PropertyType::String),
            ("reply_to", crate::PropertyType::String),
            ("expiration", crate::PropertyType::String),
            ("priority", crate::PropertyType::U8),
            ("type", crate::PropertyType::String),
            ("app_id", crate::PropertyType::String),
            ("user_id", crate::PropertyType::String),
        ]
    );
}

/// Both emitter entities hold the same buffers: Lapin's receive and send buffers, the frames of the
/// publishes it queues, the confirmation window, and the messages the broker returns under
/// MANDATORY, which a write reads before it ends.
fn assert_emitter_buffers(bounds: DeclaredBounds) {
    assert_eq!(bounds.buffers.len(), 4);
    assert_eq!(
        bounds.buffers[0].bound,
        BufferBound::Bounded {
            capacity: BufferCapacity::Setting("one frame_max each way, at least 64 KiB"),
            overflow: BufferOverflow::Backpressure,
        }
    );
    assert_eq!(
        bounds.buffers[1].bound,
        BufferBound::Bounded {
            capacity: BufferCapacity::Setting("the publishes awaiting confirmation"),
            overflow: BufferOverflow::Backpressure,
        }
    );
    assert_eq!(
        bounds.buffers[2].bound,
        BufferBound::Bounded {
            capacity: BufferCapacity::Acknowledgements {
                description: "ACK PARALLEL MAX, 1 under ACK SEQUENTIAL",
                unit: crate::BufferLimitUnit::Messages,
                scope: crate::BufferLimitScope::PerOwner,
                additional: 0
            },
            overflow: BufferOverflow::Backpressure,
        }
    );
    assert_eq!(
        bounds.buffers[3].bound,
        BufferBound::Bounded {
            capacity: BufferCapacity::Setting("the messages of one write"),
            overflow: BufferOverflow::Backpressure,
        }
    );
}

/// The answers the broker gives both sides mean the same there, and only an emitter has records the
/// broker can refuse.
#[test]
fn each_entity_declares_what_the_brokers_answers_mean_to_it() {
    let outcome = |answer, outcome| ExternalOutcomeDeclaration { answer, outcome };
    let refused_access = outcome(
        ExternalResponseCode::Number(403),
        ConnectorOutcome::Misconfiguration,
    );
    let not_found = outcome(
        ExternalResponseCode::Number(404),
        ConnectorOutcome::Misconfiguration,
    );
    for declaration in [
        RabbitMqQueueEmitter::CAPABILITIES,
        RabbitMqExchangeEmitter::CAPABILITIES,
    ] {
        assert_eq!(declaration.external_code, Some(RABBITMQ_REPLY_CODES));
    }
    assert_eq!(
        RABBITMQ_REPLY_CODES.outcomes,
        &[
            outcome(
                ExternalResponseCode::Number(311),
                ConnectorOutcome::RecordRejection,
            ),
            outcome(
                ExternalResponseCode::Number(312),
                ConnectorOutcome::RecordRejection,
            ),
            refused_access,
            not_found,
            outcome(
                ExternalResponseCode::Text("PRECONDITION_FAILED - message size"),
                ConnectorOutcome::RecordRejection,
            ),
        ]
    );

    let queue = IngestorEntityKind::RabbitMq(RabbitMqIngestorEntity::Queue);
    assert_eq!(
        IngestorEntityCapabilities::external_outcomes_of(queue),
        &[refused_access, not_found]
    );
    let undeclared = IngestorEntityKind::ZeroMq(ZeroMqIngestorEntity::Pull);
    assert!(IngestorEntityCapabilities::external_outcomes_of(undeclared).is_empty());
}

#[test]
fn exchange_emission_declares_its_locator_routing_key_and_the_queue_emitters_contract() {
    let declaration = RabbitMqExchangeEmitter::CAPABILITIES;
    let queue = RabbitMqQueueEmitter::CAPABILITIES;
    assert_eq!(declaration.reference, queue.reference);
    assert_eq!(declaration.body, EmitterBodyForm::Codec);
    assert_eq!(declaration.batch, queue.batch);
    assert!(!declaration.requires_batch_transformation);
    assert_eq!(declaration.publishing_modes, queue.publishing_modes);
    assert_eq!(declaration.lost_in_flight, queue.lost_in_flight);
    assert_eq!(declaration.headers, queue.headers);
    assert_eq!(
        declaration.locator,
        Some(LocatorDeclaration {
            keywords: "EXCHANGE",
            name: LocatorName::External(RabbitMqExchangeName::DECLARATION),
        })
    );
    let [routing_key] = declaration.options else {
        panic!("an exchange emitter declares one option");
    };
    assert_eq!(routing_key.keywords, "ROUTING KEY");
    assert_eq!(routing_key.presence, OptionPresence::Required);
    assert_eq!(
        routing_key.form,
        OptionForm::Value {
            value: OptionValue::Expression,
            example: "ROUTING KEY input.category",
        }
    );
    assert_emitter_envelope(
        EmitterEntityKind::RabbitMq(RabbitMqEmitterEntity::Exchange),
        declaration,
    );
    assert_emitter_buffers(declaration.bounds);
    assert_eq!(declaration.bounds.waits.len(), queue.bounds.waits.len());
    assert!(
        declaration.bounds.waits[0]
            .wait
            .ends_with("the exchange check"),
        "{}",
        declaration.bounds.waits[0].wait
    );
    assert_eq!(
        declaration.bounds.deadline_keys(),
        vec![ClientConfigKey::TIMEOUT, ClientConfigKey::CONNECT_TIMEOUT]
    );
    assert_eq!(
        declaration
            .runtime_capabilities(EmitterEntityKind::RabbitMq(RabbitMqEmitterEntity::Exchange)),
        vec![
            RuntimeCapability::Publishing(EmitterPublishingModeKind::NoAck),
            RuntimeCapability::Publishing(EmitterPublishingModeKind::BrokerAck),
            RuntimeCapability::GiveUp,
            RuntimeCapability::LostInFlight(LostInFlightAction::Resend),
            RuntimeCapability::LostInFlight(LostInFlightAction::AssumeDelivered),
            RuntimeCapability::LostInFlight(LostInFlightAction::Fail),
            RuntimeCapability::Option {
                keywords: "ROUTING KEY"
            },
            RuntimeCapability::Batch,
            RuntimeCapability::Envelope(EnvelopeClauseKind::Persistent),
            RuntimeCapability::Envelope(EnvelopeClauseKind::Mandatory),
            RuntimeCapability::Envelope(EnvelopeClauseKind::Timestamp),
            RuntimeCapability::Property {
                name: "content_type"
            },
            RuntimeCapability::Property {
                name: "content_encoding"
            },
            RuntimeCapability::Property { name: "message_id" },
            RuntimeCapability::Property {
                name: "correlation_id"
            },
            RuntimeCapability::Property { name: "reply_to" },
            RuntimeCapability::Property { name: "expiration" },
            RuntimeCapability::Property { name: "priority" },
            RuntimeCapability::Property { name: "type" },
            RuntimeCapability::Property { name: "app_id" },
            RuntimeCapability::Property { name: "user_id" },
            RuntimeCapability::ExternalCode,
            RuntimeCapability::StalledPeer(ClientConfigKey::TIMEOUT),
            RuntimeCapability::StalledPeer(ClientConfigKey::CONNECT_TIMEOUT),
        ]
    );
}

#[test]
fn only_an_exchange_emitter_computes_a_routing_key() {
    let routing_key = crate::Expression::Literal(crate::Literal::String("orders".to_string()));
    let exchange = crate::EmitterEntity::from(RabbitMqExchangeEmitter {
        mode: RabbitMqExchangePublishingMode::NoAck {
            retry_policy: crate::EmitterRetryPolicy {
                pacing: RetryPolicy {
                    backoff: "1s".to_string(),
                    max_backoff: "30s".to_string(),
                },
                give_up_after: None,
                lost_in_flight: Some(crate::LostInFlightAction::Resend),
            },
        },
        client: ClientName::parse("broker").assured("broker is a client name"),
        exchange: RabbitMqExchangeName::parse("events").assured("events is an exchange name"),
        routing_key: routing_key.clone(),
    });
    assert_eq!(exchange.routing_key(), Some(&routing_key));
    assert_eq!(
        exchange.kind(),
        EmitterEntityKind::RabbitMq(RabbitMqEmitterEntity::Exchange)
    );

    let queue = crate::EmitterEntity::from(RabbitMqQueueEmitter {
        mode: RabbitMqQueuePublishingMode::NoAck {
            retry_policy: crate::EmitterRetryPolicy {
                pacing: RetryPolicy {
                    backoff: "1s".to_string(),
                    max_backoff: "30s".to_string(),
                },
                give_up_after: None,
                lost_in_flight: Some(crate::LostInFlightAction::Resend),
            },
        },
        client: ClientName::parse("broker").assured("broker is a client name"),
        queue: RabbitMqQueueName::parse("orders").assured("orders is a queue name"),
    });
    assert_eq!(queue.routing_key(), None);
}
