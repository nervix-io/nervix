//! Tests of the NATS vocabulary's executable Core subject and JetStream stream contracts.
//!
//! Layer: test harness.
//! - **Owns.** NATS declaration, subject, queue-group, stream, consumer and client-configuration
//!   contract checks through the public vocabulary.
//! - **Depends on.** NATS Models, entity kinds and shared declaration types.
//! - **Must not know.** The NATS driver, parsing, planning or runtime subscriptions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use rstest::rstest;

use super::*;
use crate::{
    ClientConfig, ClientConfigBlock, ClientConfigEntity, ClientConfigEntry, ClientConfigFile,
    ClientConfigKey, ClientConfigOwner, ClientConfigPresence, ClientConfigSchemaError,
    ClientConfigValue, ClientPooling, ConnectorOutcome, EmitterEntityCapabilities,
    EmitterEntityKind, EmitterPublishingModeKind, ExternalResponseCode, IngestDeliveryKind,
    IngestQuiesceKind, IngestorEntityCapabilities, IngestorEntityKind, NatsEmitterEntity,
    NatsIngestorEntity, defined_names,
};

const NATS_MAX_MESSAGE_SIZE_KEY: &str = nervix_connector_nats_declarations::MAX_MESSAGE_SIZE.name;
const NATS_MAX_PULL_BYTES_KEY: &str = nervix_connector_nats_declarations::MAX_PULL_BYTES.name;

#[test]
fn subject_ingestion_declares_an_unacknowledged_queue_subscription() {
    let ingest =
        IngestorEntityCapabilities::of(IngestorEntityKind::Nats(NatsIngestorEntity::Subject));

    assert_eq!(
        ingest.reference,
        IngestorReferenceKind::Client(ConnectorKind::Nats)
    );
    assert!(!ingest.host.execution.is_every_node());
    assert_eq!(ingest.delivery, &[DeclaredDelivery::NO_ACK]);
    assert_eq!(
        ingest.declared_delivery(IngestDeliveryKind::AckSequential),
        None
    );
    assert_eq!(
        ingest.declared_delivery(IngestDeliveryKind::AckParallel),
        None
    );
    assert_eq!(ingest.position_class, PositionClass::None);
    assert_eq!(
        ingest.acknowledgement_confirmation,
        AcknowledgementConfirmation::None
    );
    assert_eq!(
        ingest.quiesce,
        &[DeclaredQuiesce::BUFFER, DeclaredQuiesce::DROP]
    );
    assert_eq!(ingest.declared_quiesce(IngestQuiesceKind::Suspend), None);
}

#[test]
fn subject_ingestion_requires_its_queue_group_and_instance_count() {
    let ingest =
        IngestorEntityCapabilities::of(IngestorEntityKind::Nats(NatsIngestorEntity::Subject));

    assert_eq!(
        ingest.locator,
        Some(LocatorDeclaration {
            keywords: "SUBJECT",
            name: LocatorName::External(NatsSubjectName::DECLARATION),
        })
    );
    let keywords: Vec<&str> = ingest
        .options
        .iter()
        .map(|option| option.keywords)
        .collect();
    assert_eq!(keywords, vec!["QUEUE GROUP", "INSTANCES"]);
    let queue_group = ingest
        .option("QUEUE GROUP")
        .assured("the subject ingestor declares its queue group option");
    assert!(queue_group.is_required());
    assert_eq!(
        queue_group.form,
        OptionForm::Value {
            value: OptionValue::Name(NatsQueueGroupName::DECLARATION),
            example: "QUEUE GROUP 'workers'",
        }
    );
    assert_eq!(
        ingest.option("INSTANCES"),
        Some(&OptionDeclaration::INSTANCES.required())
    );
}

#[test]
fn subject_and_stream_emission_declare_their_publication_contracts() {
    let emit = EmitterEntityCapabilities::of(EmitterEntityKind::Nats(NatsEmitterEntity::Subject));

    assert_eq!(
        emit.reference,
        EmitterReferenceKind::Client(ConnectorKind::Nats)
    );
    assert_eq!(emit.publishing_kinds(), &[EmitterPublishingModeKind::NoAck]);
    assert_eq!(emit.body, EmitterBodyForm::Codec);
    assert_eq!(emit.batch, EmitterBatchLegality::Optional { maximum: None });
    assert!(!emit.requires_batch_transformation);
    assert_eq!(
        emit.locator,
        Some(LocatorDeclaration {
            keywords: "SUBJECT",
            name: LocatorName::External(NatsPublishSubjectName::DECLARATION),
        })
    );
    assert!(emit.options.is_empty());
    assert_eq!(emit.envelope, &[EnvelopeClauseKind::ReplyTo]);
    assert!(
        defined_names(ConnectorKind::Nats)
            .properties_for(EmitterEntityKind::Nats(NatsEmitterEntity::Subject))
            .is_empty()
    );

    let stream = EmitterEntityCapabilities::of(EmitterEntityKind::Nats(NatsEmitterEntity::Stream));
    assert_eq!(
        stream.publishing_kinds(),
        &[EmitterPublishingModeKind::BrokerAck]
    );
    assert_eq!(
        stream.reference,
        EmitterReferenceKind::Client(ConnectorKind::Nats)
    );
    assert_eq!(stream.body, EmitterBodyForm::Codec);
    assert_eq!(
        stream.batch,
        EmitterBatchLegality::Optional { maximum: None }
    );
    assert_eq!(
        stream.locator,
        Some(LocatorDeclaration {
            keywords: "STREAM",
            name: LocatorName::External(NatsStreamName::DECLARATION),
        })
    );
    assert_eq!(stream.options[0].keywords, "SUBJECT");
    assert_eq!(stream.envelope, &[EnvelopeClauseKind::MessageId]);
}

/// The outcome `kind`'s ingestor declares for `answer`, absent where it declares none.
fn ingestor_outcome(
    kind: NatsIngestorEntity,
    answer: ExternalResponseCode<'_>,
) -> Option<ConnectorOutcome> {
    ExternalOutcomeDeclaration::outcome_of(
        IngestorEntityCapabilities::external_outcomes_of(IngestorEntityKind::Nats(kind)),
        answer,
    )
}

/// The outcome `kind`'s emitter declares for `answer`, absent where it declares none.
fn emitter_outcome(
    kind: NatsEmitterEntity,
    answer: ExternalResponseCode<'_>,
) -> Option<ConnectorOutcome> {
    ExternalOutcomeDeclaration::outcome_of(
        EmitterEntityCapabilities::external_outcomes_of(EmitterEntityKind::Nats(kind)),
        answer,
    )
}

#[test]
fn every_entity_declares_a_refused_login_a_misconfiguration() {
    let login = ExternalResponseCode::Code(NATS_AUTHORIZATION_VIOLATION);
    for ingestor in NatsIngestorEntity::ALL {
        assert_eq!(
            ingestor_outcome(*ingestor, login),
            Some(ConnectorOutcome::Misconfiguration),
            "{ingestor:?}"
        );
    }
    for emitter in NatsEmitterEntity::ALL {
        assert_eq!(
            emitter_outcome(*emitter, login),
            Some(ConnectorOutcome::Misconfiguration),
            "{emitter:?}"
        );
    }
}

#[test]
fn a_refused_subject_is_a_misconfiguration_of_each_entity_that_uses_it() {
    let publish = "Permissions Violation for Publish to \"orders.created\"";
    let subscription =
        "Permissions Violation for Subscription to \"orders.>\" using queue \"workers\"";
    let refused_publish = ExternalResponseCode::Text(publish);
    let refused_subscription = ExternalResponseCode::Text(subscription);

    // A SUBJECT ingestor only subscribes, and a SUBJECT emitter only publishes.
    assert_eq!(
        ingestor_outcome(NatsIngestorEntity::Subject, refused_subscription),
        Some(ConnectorOutcome::Misconfiguration)
    );
    assert_eq!(
        ingestor_outcome(NatsIngestorEntity::Subject, refused_publish),
        None
    );
    assert_eq!(
        emitter_outcome(NatsEmitterEntity::Subject, refused_publish),
        Some(ConnectorOutcome::Misconfiguration)
    );
    assert_eq!(
        emitter_outcome(NatsEmitterEntity::Subject, refused_subscription),
        None
    );
    // Both STREAM entities publish JetStream requests and subscribe to the inbox answers arrive
    // on.
    for answer in [refused_publish, refused_subscription] {
        assert_eq!(
            ingestor_outcome(NatsIngestorEntity::Stream, answer),
            Some(ConnectorOutcome::Misconfiguration)
        );
        assert_eq!(
            emitter_outcome(NatsEmitterEntity::Stream, answer),
            Some(ConnectorOutcome::Misconfiguration)
        );
    }
}

#[test]
fn a_missing_stream_or_consumer_is_a_misconfiguration_and_other_codes_are_undeclared() {
    let stream_not_found = ExternalResponseCode::Number(10059);
    let consumer_not_found = ExternalResponseCode::Number(10014);
    assert_eq!(
        ingestor_outcome(NatsIngestorEntity::Stream, stream_not_found),
        Some(ConnectorOutcome::Misconfiguration)
    );
    assert_eq!(
        ingestor_outcome(NatsIngestorEntity::Stream, consumer_not_found),
        Some(ConnectorOutcome::Misconfiguration)
    );
    assert_eq!(
        emitter_outcome(NatsEmitterEntity::Stream, stream_not_found),
        Some(ConnectorOutcome::Misconfiguration)
    );
    // JetStream's "stream store failed" names nothing of the setup, so no entity declares it.
    let store_failed = ExternalResponseCode::Number(10077);
    assert_eq!(
        ingestor_outcome(NatsIngestorEntity::Stream, store_failed),
        None
    );
    assert_eq!(
        emitter_outcome(NatsEmitterEntity::Stream, store_failed),
        None
    );
}

#[test]
fn a_stream_emitter_holds_messages_no_stream_of_its_takes_and_rejects_oversized_ones() {
    let stream = NatsEmitterEntity::Stream;
    assert_eq!(
        emitter_outcome(stream, ExternalResponseCode::Code(NATS_NO_RESPONDERS)),
        Some(ConnectorOutcome::Misconfiguration)
    );
    assert_eq!(
        emitter_outcome(stream, ExternalResponseCode::Number(10060)),
        Some(ConnectorOutcome::Misconfiguration)
    );
    assert_eq!(
        emitter_outcome(stream, ExternalResponseCode::Number(10054)),
        Some(ConnectorOutcome::RecordRejection)
    );
    let over_max_payload = ExternalResponseCode::Code(NATS_MAX_PAYLOAD_EXCEEDED);
    for emitter in NatsEmitterEntity::ALL {
        assert_eq!(
            emitter_outcome(*emitter, over_max_payload),
            Some(ConnectorOutcome::RecordRejection),
            "{emitter:?}"
        );
    }
}

#[test]
fn the_stream_emitter_declares_its_outcomes_beside_its_code_and_the_subject_emitter_apart() {
    let subject = EmitterEntityKind::Nats(NatsEmitterEntity::Subject);
    assert_eq!(EmitterEntityCapabilities::of(subject).external_code, None);
    assert!(!EmitterEntityCapabilities::external_outcomes_of(subject).is_empty());

    let stream = EmitterEntityKind::Nats(NatsEmitterEntity::Stream);
    let code = EmitterEntityCapabilities::of(stream)
        .external_code
        .assured("a JetStream server answers a refused publish with its error code");
    assert_eq!(code, NATS_STREAM_EMITTER_CODES);
    assert_eq!(
        EmitterEntityCapabilities::external_outcomes_of(stream),
        code.outcomes
    );
}

#[test]
fn both_entities_declare_ordered_headers_and_their_complete_metadata() {
    let headers = Some(HeaderModel::exact(HeaderLayout::OrderedRepeats));
    for entity in [NatsIngestorEntity::Subject, NatsIngestorEntity::Stream] {
        let ingest = IngestorEntityCapabilities::of(IngestorEntityKind::Nats(entity));
        assert_eq!(ingest.headers, headers);
        assert!(ingest.reads_headers());
    }
    for entity in [NatsEmitterEntity::Subject, NatsEmitterEntity::Stream] {
        assert_eq!(
            EmitterEntityCapabilities::of(EmitterEntityKind::Nats(entity)).headers,
            headers
        );
    }
    let fields = |entity| {
        IngestorEntityCapabilities::of(IngestorEntityKind::Nats(entity))
            .metadata
            .fields()
            .iter()
            .map(|field| (field.name(), field.ty()))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        fields(NatsIngestorEntity::Subject),
        vec![
            ("subject", IngestorMetadataType::String),
            ("reply", IngestorMetadataType::String),
        ]
    );
    assert_eq!(
        fields(NatsIngestorEntity::Stream),
        vec![
            ("subject", IngestorMetadataType::String),
            ("reply", IngestorMetadataType::String),
            ("stream", IngestorMetadataType::String),
            ("consumer", IngestorMetadataType::String),
            ("sequence", IngestorMetadataType::U64),
            ("timestamp", IngestorMetadataType::Datetime),
            ("delivered", IngestorMetadataType::U64),
        ]
    );
}

#[test]
fn subject_ingestion_declares_the_drivers_read_ahead_and_unkeyed_waits() {
    let ingest =
        IngestorEntityCapabilities::of(IngestorEntityKind::Nats(NatsIngestorEntity::Subject));

    let buffers: Vec<BufferBound> = ingest.bounds.buffers.iter().map(|b| b.bound).collect();
    assert_eq!(
        buffers,
        vec![
            BufferBound::Bounded {
                capacity: BufferCapacity::client(
                    &nervix_connector_nats_declarations::MAX_MESSAGE_SIZE,
                    crate::BufferLimitUnit::Bytes,
                    crate::BufferLimitScope::PerFrame
                ),
                overflow: BufferOverflow::StopClient,
            },
            BufferBound::Bounded {
                capacity: BufferCapacity::driver(
                    "65,536 messages",
                    65_536,
                    crate::BufferLimitUnit::Messages,
                    crate::BufferLimitScope::PerOwner
                ),
                overflow: BufferOverflow::DropUncounted,
            },
        ]
    );
    let waits: Vec<WaitBound> = ingest.bounds.waits.iter().map(|wait| wait.bound).collect();
    assert_eq!(
        waits,
        vec![
            WaitBound::Unbounded,
            WaitBound::Driver("5 s per address"),
            WaitBound::Unbounded,
            WaitBound::Driver("a ping every 60 s; the connection ends after 2 go unanswered"),
        ]
    );
    assert!(ingest.bounds.deadline_keys().is_empty());
    assert_eq!(ingest.bounds.driver_limits, &[NATS_ANNOUNCED_LIMIT]);
}

#[test]
fn subject_emission_bounds_a_core_write_by_its_client_timeout() {
    let emit = EmitterEntityCapabilities::of(EmitterEntityKind::Nats(NatsEmitterEntity::Subject));

    assert_eq!(emit.bounds.buffers.len(), 2);
    assert_eq!(
        emit.bounds.buffers[0].bound,
        BufferBound::Bounded {
            capacity: BufferCapacity::client(
                &nervix_connector_nats_declarations::MAX_MESSAGE_SIZE,
                crate::BufferLimitUnit::Bytes,
                crate::BufferLimitScope::PerFrame
            ),
            overflow: BufferOverflow::StopClient,
        }
    );
    assert_eq!(
        emit.bounds.buffers[1].bound,
        BufferBound::Bounded {
            capacity: BufferCapacity::driver(
                "2048 commands",
                2048,
                crate::BufferLimitUnit::Commands,
                crate::BufferLimitScope::PerOwner
            ),
            overflow: BufferOverflow::Backpressure,
        }
    );
    let waits: Vec<WaitBound> = emit.bounds.waits.iter().map(|wait| wait.bound).collect();
    assert_eq!(
        waits,
        vec![
            WaitBound::Unbounded,
            WaitBound::Driver("5 s per address"),
            WaitBound::Key {
                key: ClientConfigKey::TIMEOUT,
                omitted: OmittedDeadline::Unbounded,
            },
        ]
    );
    assert_eq!(emit.bounds.deadline_keys(), vec![ClientConfigKey::TIMEOUT]);
    assert_eq!(
        emit.bounds.driver_limits,
        &[
            "Messages above the server's max_payload are rejected.",
            NATS_ANNOUNCED_LIMIT,
        ]
    );
}

#[test]
fn stream_emission_bounds_pub_ack_answers_by_its_window() {
    let emit = EmitterEntityCapabilities::of(EmitterEntityKind::Nats(NatsEmitterEntity::Stream));
    assert_eq!(emit.bounds.buffers.len(), 3);
    assert_eq!(
        emit.bounds.buffers[0].bound,
        BufferBound::Bounded {
            capacity: BufferCapacity::client(
                &nervix_connector_nats_declarations::MAX_MESSAGE_SIZE,
                crate::BufferLimitUnit::Bytes,
                crate::BufferLimitScope::PerFrame
            ),
            overflow: BufferOverflow::StopClient,
        }
    );
    assert_eq!(
        emit.bounds.buffers[2].bound,
        BufferBound::Bounded {
            capacity: BufferCapacity::Acknowledgements {
                description: "ACK PARALLEL MAX, 1 under ACK SEQUENTIAL",
                unit: crate::BufferLimitUnit::Receipts,
                scope: crate::BufferLimitScope::PerOwner,
                additional: 0
            },
            overflow: BufferOverflow::Backpressure,
        }
    );
    assert_eq!(emit.bounds.waits[2].bound, WaitBound::Clause("ACK TIMEOUT"));
    assert_eq!(emit.bounds.waits[3].bound, WaitBound::Clause("ACK TIMEOUT"));
}

fn config_entry(key: &str, value: &str) -> ClientConfigEntry {
    ClientConfigEntry {
        key: key.to_string(),
        value: value.to_string(),
    }
}

#[test]
fn client_declaration_keeps_the_address_at_the_driver_boundary() {
    let declaration = CreateClientNats::<u64>::DECLARATION;
    assert_eq!(CreateClientNats::<u64>::CONNECTOR, ConnectorKind::Nats);
    assert_eq!(declaration.pooling, ClientPooling::Unpooled);
    assert!(declaration.options.is_empty());

    let config = declaration.config;
    let names: Vec<&str> = config.keys().iter().map(|key| key.name).collect();
    assert_eq!(
        names,
        vec![
            "addr",
            "credentials_file",
            NATS_MAX_MESSAGE_SIZE_KEY,
            NATS_MAX_PULL_BYTES_KEY,
            "nkey_seed",
            "timeout_ms",
            "tls_ca_file",
            "tls_cert_file",
            "tls_key_file",
            "token"
        ]
    );
    for key in config.keys() {
        assert_eq!(key.owner, ClientConfigOwner::Nervix, "{}", key.name);
        assert_eq!(
            key.confidential,
            matches!(key.name, "credentials_file" | "nkey_seed" | "token"),
            "{}",
            key.name
        );
    }
    let address = config
        .key("addr")
        .assured("the NATS client declares its server address");
    assert_eq!(address.presence, ClientConfigPresence::Required);
    assert_eq!(address.value, ClientConfigValue::DriverAddress);
    let receive_size = config
        .key(NATS_MAX_MESSAGE_SIZE_KEY)
        .assured("every NATS client declares a receive size");
    assert_eq!(receive_size.presence, ClientConfigPresence::Required);
    assert_eq!(receive_size.value, ClientConfigValue::PositiveInteger);
    let pull_bytes = config
        .key(NATS_MAX_PULL_BYTES_KEY)
        .assured("a NATS STREAM ingestor requires a pull byte limit");
    assert_eq!(pull_bytes.block, crate::ClientConfigBlock::Ingestor);
    assert_eq!(pull_bytes.presence, ClientConfigPresence::Required);
    assert_eq!(pull_bytes.value, ClientConfigValue::PositiveInteger);
    assert!(
        pull_bytes
            .readers
            .reads(crate::ClientConfigEntity::Ingestor(
                IngestorEntityKind::Nats(NatsIngestorEntity::Stream),
            ))
    );
    assert!(
        !pull_bytes
            .readers
            .reads(crate::ClientConfigEntity::Ingestor(
                IngestorEntityKind::Nats(NatsIngestorEntity::Subject),
            ))
    );
    for (name, value) in [
        (
            "credentials_file",
            ClientConfigValue::File(ClientConfigFile::MountedFile),
        ),
        ("nkey_seed", ClientConfigValue::String),
        ("timeout_ms", ClientConfigValue::Milliseconds),
        (
            "tls_ca_file",
            ClientConfigValue::File(ClientConfigFile::CertificateAuthority),
        ),
        (
            "tls_cert_file",
            ClientConfigValue::File(ClientConfigFile::Certificate),
        ),
        (
            "tls_key_file",
            ClientConfigValue::File(ClientConfigFile::PrivateKey),
        ),
        ("token", ClientConfigValue::String),
    ] {
        let key = config
            .key(name)
            .assured("the fixture lists only keys the NATS client declares");
        assert_eq!(key.presence, ClientConfigPresence::Optional, "{name}");
        assert_eq!(key.value, value, "{name}");
    }
    assert_eq!(
        config.ownership_label(),
        "Nervix; address query delegated to driver"
    );
    assert!(config.namespaces().is_empty());
    assert!(config.reserved().is_empty());
}

#[test]
fn client_schema_accepts_the_current_connection_settings() {
    let schema = CreateClientNats::<u64>::DECLARATION.config;
    schema
        .validate(&[
            config_entry("max_message_size", "1048576"),
            config_entry("addr", "nats://reader:secret@127.0.0.1:4222"),
        ])
        .assured("URL userinfo stays with the driver, which authenticates with it");
    schema
        .validate(&[
            config_entry("max_message_size", "1048576"),
            config_entry("addr", "tls://nats.example.com:4222"),
            config_entry("timeout_ms", "2500"),
            config_entry("tls_ca_file", "trust.pem"),
            config_entry("tls_cert_file", "identity.pem"),
            config_entry("tls_key_file", "identity.key"),
        ])
        .assured("every declared key admits a value of its declared type");
}

const SUBJECT_INGESTOR: ClientConfigEntity =
    ClientConfigEntity::Ingestor(IngestorEntityKind::Nats(NatsIngestorEntity::Subject));
const STREAM_INGESTOR: ClientConfigEntity =
    ClientConfigEntity::Ingestor(IngestorEntityKind::Nats(NatsIngestorEntity::Stream));
const SUBJECT_EMITTER: ClientConfigEntity =
    ClientConfigEntity::Emitter(EmitterEntityKind::Nats(NatsEmitterEntity::Subject));
const STREAM_EMITTER: ClientConfigEntity =
    ClientConfigEntity::Emitter(EmitterEntityKind::Nats(NatsEmitterEntity::Stream));

/// The settings a NATS client that sets a time limit hands one of its entities.
fn limited_settings(entity: ClientConfigEntity) -> Vec<ClientConfigEntry> {
    let config = ClientConfig {
        global: vec![
            config_entry("addr", "nats://127.0.0.1:4222"),
            config_entry(NATS_MAX_MESSAGE_SIZE_KEY, "1048576"),
            config_entry("timeout_ms", "2000"),
        ],
        ..ClientConfig::default()
    };
    CreateClientNats::<u64>::DECLARATION
        .config
        .validate_blocks(ConnectorKind::Nats, &config)
        .assured("every NATS client may set its time limit in CONFIG");
    config.entries_for(entity.block()).into_owned()
}

#[rstest]
#[case::subject_emitter(SUBJECT_EMITTER)]
#[case::stream_ingestor(STREAM_INGESTOR)]
fn an_entity_that_uses_the_time_limit_accepts_a_client_that_sets_it(
    #[case] entity: ClientConfigEntity,
) {
    CreateClientNats::<u64>::DECLARATION
        .config
        .validate_entity_readers(&limited_settings(entity), entity)
        .assured("the entity's own wait ends at timeout_ms");
}

#[rstest]
#[case::subject_ingestor(SUBJECT_INGESTOR)]
#[case::stream_emitter(STREAM_EMITTER)]
fn an_entity_that_would_ignore_the_time_limit_refuses_a_client_that_sets_it(
    #[case] entity: ClientConfigEntity,
) {
    let refusal = CreateClientNats::<u64>::DECLARATION
        .config
        .validate_entity_readers(&limited_settings(entity), entity)
        .expect_err("none of the entity's waits ends at timeout_ms");
    assert_eq!(
        refusal.current_context(),
        &ClientConfigSchemaError::KeyNotRead {
            key: "timeout_ms",
            block: ClientConfigBlock::Global,
            entity,
        }
    );
}

#[test]
fn the_time_limit_is_read_by_exactly_the_entities_that_declare_a_wait_it_ends() {
    let timeout = CreateClientNats::<u64>::DECLARATION
        .config
        .key(ClientConfigKey::TIMEOUT.name)
        .assured("the NATS client declares its time limit");
    let mut entities = Vec::new();
    for kind in IngestorEntityKind::all() {
        if kind.connector() == ConnectorKind::Nats {
            entities.push((
                ClientConfigEntity::Ingestor(kind),
                IngestorEntityCapabilities::of(kind).bounds.deadline_keys(),
            ));
        }
    }
    for kind in EmitterEntityKind::all() {
        if kind.connector() == ConnectorKind::Nats {
            entities.push((
                ClientConfigEntity::Emitter(kind),
                EmitterEntityCapabilities::of(kind).bounds.deadline_keys(),
            ));
        }
    }
    assert_eq!(
        entities.len(),
        4,
        "NATS has two ingestor and two emitter entities"
    );
    for (entity, deadlines) in entities {
        assert_eq!(
            timeout.readers.reads(entity),
            deadlines.contains(&ClientConfigKey::TIMEOUT),
            "{entity}"
        );
    }
}

#[rstest]
#[case::token("token", "private-token")]
#[case::nkey("nkey_seed", "private-seed")]
#[case::credentials("credentials_file", "{{identity}}/user.creds")]
fn authentication_inspection_preserves_complete_configuration_and_masks_the_secret(
    #[case] key: &str,
    #[case] value: &str,
) {
    let schema = CreateClientNats::<u64>::DECLARATION.config;
    let entries = [
        config_entry("max_message_size", "1048576"),
        config_entry("addr", "nats://127.0.0.1:4222"),
        config_entry(key, value),
    ];
    schema
        .validate(&entries)
        .assured("the declaration accepts one authentication method");
    assert_eq!(
        schema.inspection_entries(&entries),
        [
            entries[0].clone(),
            entries[1].clone(),
            config_entry(key, crate::CLIENT_CONFIG_REDACTION),
        ]
    );
    assert_eq!(entries[2].value, value);
}

#[rstest]
#[case::zero_timeout("timeout_ms", "0")]
#[case::fractional_timeout("timeout_ms", "1.5s")]
#[case::empty_address("addr", "")]
#[case::zero_receive_size("max_message_size", "0")]
fn client_schema_refuses_values_outside_their_declared_type(
    #[case] key: &str,
    #[case] value: &str,
) {
    let mut entries = vec![config_entry(key, value)];
    if key != "addr" {
        entries.push(config_entry("addr", "nats://127.0.0.1:4222"));
    }
    if key != NATS_MAX_MESSAGE_SIZE_KEY {
        entries.push(config_entry(NATS_MAX_MESSAGE_SIZE_KEY, "1048576"));
    }
    let refusal = CreateClientNats::<u64>::DECLARATION
        .config
        .validate(&entries)
        .expect_err("a Nervix-owned key's value must satisfy its declared type");
    assert!(
        matches!(refusal.current_context(), ClientConfigSchemaError::InvalidValue { key: refused, .. } if refused == key)
    );
}

#[test]
fn client_schema_refuses_a_missing_address_and_an_undeclared_key() {
    let schema = CreateClientNats::<u64>::DECLARATION.config;

    let missing = schema
        .validate(&[config_entry("timeout_ms", "100")])
        .expect_err("a NATS client cannot connect without an address");
    assert_eq!(
        missing.current_context(),
        &ClientConfigSchemaError::MissingRequired { key: "addr" }
    );

    let undeclared = schema
        .validate(&[
            config_entry("max_message_size", "1048576"),
            config_entry("addr", "nats://127.0.0.1:4222"),
            config_entry("adrr", "nats://127.0.0.1:4222"),
        ])
        .expect_err("every NATS client key is Nervix-owned, so an undeclared key is a mistake");
    assert_eq!(
        undeclared.current_context(),
        &ClientConfigSchemaError::UnknownKey {
            key: "adrr".to_string(),
        }
    );
}

#[test]
fn client_schema_requires_both_halves_of_a_tls_identity() {
    let schema = CreateClientNats::<u64>::DECLARATION.config;
    let address = config_entry("addr", "tls://127.0.0.1:4222");
    for (present, required) in [
        ("tls_cert_file", "tls_key_file"),
        ("tls_key_file", "tls_cert_file"),
    ] {
        let refusal = schema
            .validate(&[
                address.clone(),
                config_entry(NATS_MAX_MESSAGE_SIZE_KEY, "1048576"),
                config_entry(present, "identity.pem"),
            ])
            .expect_err("one half of a TLS client identity cannot authenticate a NATS client");
        assert_eq!(
            refusal.current_context(),
            &ClientConfigSchemaError::RequiresKey {
                key: present,
                required,
            }
        );
    }
}

#[rstest]
#[case::mixed_case("Orders.Created")]
#[case::single_token_wildcard("orders.*.EU")]
#[case::tail_wildcard("orders.>")]
#[case::only_wildcards("*.>")]
#[case::every_token(">")]
#[case::system_prefix("$JS.API.STREAM.INFO.Orders")]
#[case::utf8("telemetry.Événements.東京")]
// Examples from https://docs.nats.io/concepts/subjects (Core subject hierarchy and wildcards).
#[case::nats_docs_literal("orders.retail.placed")]
#[case::nats_docs_one_token("orders.*.placed")]
#[case::nats_docs_tail("sensor.>")]
fn subscription_subjects_keep_their_spelling_and_whole_token_wildcards(#[case] raw: &str) {
    let subject = NatsSubjectName::try_from(raw)
        .assured("each fixture has nonempty tokens and wildcards only as whole tokens");
    assert_eq!(subject.as_str(), raw);
    assert_eq!(subject.to_string(), raw);
}

#[rstest]
#[case::empty("", ExternalNameError::Empty)]
#[case::empty_middle_token("orders..created", ExternalNameError::EmptyLevel { separator: '.' })]
#[case::leading_separator(".orders", ExternalNameError::EmptyLevel { separator: '.' })]
#[case::trailing_separator("orders.", ExternalNameError::EmptyLevel { separator: '.' })]
#[case::star_inside_token("orders.cre*", ExternalNameError::WildcardInsideLevel { wildcard: '*' })]
#[case::tail_inside_token("orders.>x", ExternalNameError::WildcardInsideLevel { wildcard: '>' })]
#[case::tail_before_last("orders.>.created", ExternalNameError::WildcardBeforeLastLevel { wildcard: '>' })]
#[case::space("orders created", ExternalNameError::InvalidChar { ch: ' ' })]
#[case::tab("orders\tcreated", ExternalNameError::InvalidChar { ch: '\t' })]
#[case::control("orders.\u{7}", ExternalNameError::InvalidChar { ch: '\u{7}' })]
#[case::partial_wildcard("time.New*.east", ExternalNameError::WildcardInsideLevel { wildcard: '*' })]
#[case::leading_tail(">.created", ExternalNameError::WildcardBeforeLastLevel { wildcard: '>' })]
fn subscription_subjects_refuse_what_the_subject_rule_excludes(
    #[case] raw: &str,
    #[case] expected: ExternalNameError,
) {
    assert_eq!(NatsSubjectName::try_from(raw), Err(expected));
}

#[test]
fn publication_subjects_report_malformed_patterns_before_a_wildcard() {
    assert_eq!(
        NatsPublishSubjectName::try_from("orders.*..created"),
        Err(ExternalNameError::EmptyLevel { separator: '.' })
    );
    assert_eq!(
        NatsPublishSubjectName::try_from("orders.>.created"),
        Err(ExternalNameError::WildcardBeforeLastLevel { wildcard: '>' })
    );
    assert_eq!(
        NatsPublishSubjectName::try_from("orders.*.created"),
        Err(ExternalNameError::InvalidChar { ch: '*' })
    );
}

#[test]
fn bolero_nats_subjects_preserve_subscription_and_publication_bounds() {
    // Corpus bytes '0' through ';' map in order to these grammar and refusal characters.
    const SYMBOLS: [char; 12] = [
        'a', 'Z', '.', '*', '>', '$', '_', '-', ' ', '\t', '\u{7}', 'é',
    ];
    bolero::check!()
        .with_iterations(256)
        .with_max_len(1152)
        .for_each(|bytes: &[u8]| {
            let raw: String = bytes
                .iter()
                .map(|byte| SYMBOLS[usize::from(*byte) % SYMBOLS.len()])
                .collect();
            let subscribed = NatsSubjectName::try_from(raw.as_str());
            let published = NatsPublishSubjectName::try_from(raw.as_str());

            if let Ok(subject) = &subscribed {
                assert_eq!(subject.as_str(), raw);
                assert!((1..=1024).contains(&raw.len()));
                assert!(!raw.chars().any(char::is_whitespace));
                assert!(!raw.chars().any(char::is_control));
                let tokens: Vec<_> = raw.split('.').collect();
                assert!(tokens.iter().all(|token| !token.is_empty()));
                for (position, token) in tokens.iter().enumerate() {
                    assert!(
                        !token.chars().any(|ch| matches!(ch, '*' | '>'))
                            || matches!(*token, "*" | ">"),
                        "wildcards must occupy a whole token: {raw:?}"
                    );
                    if *token == ">" {
                        assert_eq!(position + 1, tokens.len(), "tail wildcard: {raw:?}");
                    }
                }
            }
            if let Ok(subject) = &published {
                assert_eq!(subject.as_str(), raw);
                assert!(
                    subscribed.is_ok(),
                    "a literal subject is also a subscription"
                );
                assert!(!raw.chars().any(|ch| matches!(ch, '*' | '>')));
            }
        });
}

#[test]
fn publication_subjects_follow_the_subject_rule_without_wildcards() {
    for raw in [
        "Orders.Created",
        "$JS.API.STREAM.INFO.Orders",
        "telemetry.Événements",
    ] {
        let subject = NatsPublishSubjectName::try_from(raw)
            .assured("each fixture is a literal subject without wildcards");
        assert_eq!(subject.as_str(), raw);
    }
    assert_eq!(
        NatsPublishSubjectName::try_from("orders.*"),
        Err(ExternalNameError::InvalidChar { ch: '*' })
    );
    assert_eq!(
        NatsPublishSubjectName::try_from("orders.>"),
        Err(ExternalNameError::InvalidChar { ch: '>' })
    );
    assert_eq!(
        NatsPublishSubjectName::try_from("orders..created"),
        Err(ExternalNameError::EmptyLevel { separator: '.' })
    );
    assert_eq!(
        NatsPublishSubjectName::try_from("orders created"),
        Err(ExternalNameError::InvalidChar { ch: ' ' })
    );
}

#[test]
fn subjects_are_bounded_in_utf8_bytes_in_both_directions() {
    let at_bound = format!("{}.{}", "é".repeat(256), "x".repeat(511));
    assert_eq!(at_bound.len(), 1024);
    let subscribed = NatsSubjectName::try_from(at_bound.as_str())
        .assured("two tokens of 512 and 511 bytes fill the declared 1,024-byte bound");
    assert_eq!(subscribed.as_str(), at_bound);
    let published = NatsPublishSubjectName::try_from(at_bound.as_str())
        .assured("the same literal subject fits the publication bound");
    assert_eq!(published.as_str(), at_bound);

    let above_bound = format!("{at_bound}x");
    let too_long = ExternalNameError::TooLong {
        max: 1024,
        actual: 1025,
    };
    assert_eq!(
        NatsSubjectName::try_from(above_bound.as_str()),
        Err(too_long.clone())
    );
    assert_eq!(
        NatsPublishSubjectName::try_from(above_bound.as_str()),
        Err(too_long)
    );
}

#[rstest]
#[case::lower("workers")]
#[case::mixed_case("Readers-EU")]
#[case::dotted("billing.readers")]
#[case::utf8("lecteurs-é")]
fn queue_groups_are_joined_exactly_as_written(#[case] raw: &str) {
    let group = NatsQueueGroupName::try_from(raw)
        .assured("each fixture is a nonempty queue group without whitespace");
    assert_eq!(group.as_str(), raw);
}

#[test]
fn queue_groups_are_bounded_and_refuse_whitespace() {
    let at_bound = "q".repeat(255);
    let group = NatsQueueGroupName::try_from(at_bound.as_str())
        .assured("255 bytes fit the declared queue-group bound");
    assert_eq!(group.as_str(), at_bound);
    assert_eq!(
        NatsQueueGroupName::try_from("q".repeat(256).as_str()),
        Err(ExternalNameError::TooLong {
            max: 255,
            actual: 256,
        })
    );
    assert_eq!(
        NatsQueueGroupName::try_from(""),
        Err(ExternalNameError::Empty)
    );
    assert_eq!(
        NatsQueueGroupName::try_from("work ers"),
        Err(ExternalNameError::InvalidChar { ch: ' ' })
    );
    assert_eq!(
        NatsQueueGroupName::try_from("workers\n"),
        Err(ExternalNameError::InvalidChar { ch: '\n' })
    );
}

#[test]
fn stream_ingestion_declares_acknowledged_pulls_answered_by_the_server() {
    let ingest =
        IngestorEntityCapabilities::of(IngestorEntityKind::Nats(NatsIngestorEntity::Stream));

    assert_eq!(
        ingest.reference,
        IngestorReferenceKind::Client(ConnectorKind::Nats)
    );
    assert!(!ingest.host.execution.is_every_node());
    assert_eq!(
        ingest.delivery,
        &[
            DeclaredDelivery::ACK_SEQUENTIAL,
            DeclaredDelivery::ACK_PARALLEL
        ]
    );
    assert_eq!(ingest.declared_delivery(IngestDeliveryKind::NoAck), None);
    assert_eq!(ingest.position_class, PositionClass::BrokerRedelivered);
    assert_eq!(
        ingest.acknowledgement_confirmation,
        AcknowledgementConfirmation::Answered
    );
    assert_eq!(
        ingest.quiesce,
        &[
            DeclaredQuiesce::SUSPEND,
            DeclaredQuiesce::BUFFER,
            DeclaredQuiesce::DROP,
        ]
    );
    assert_eq!(
        ingest.headers,
        Some(HeaderModel::exact(HeaderLayout::OrderedRepeats))
    );
}

#[test]
fn stream_ingestion_requires_its_consumer_and_names_no_instance_count() {
    let ingest =
        IngestorEntityCapabilities::of(IngestorEntityKind::Nats(NatsIngestorEntity::Stream));

    assert_eq!(
        ingest.locator,
        Some(LocatorDeclaration {
            keywords: "STREAM",
            name: LocatorName::External(NatsStreamName::DECLARATION),
        })
    );
    let keywords: Vec<&str> = ingest
        .options
        .iter()
        .map(|option| option.keywords)
        .collect();
    assert_eq!(keywords, vec!["CONSUMER"]);
    let consumer = ingest
        .option("CONSUMER")
        .assured("the stream ingestor declares its consumer option");
    assert!(consumer.is_required());
    assert_eq!(
        consumer.form,
        OptionForm::Value {
            value: OptionValue::Name(NatsConsumerName::DECLARATION),
            example: "CONSUMER 'nervix'",
        }
    );
    assert_eq!(ingest.option("INSTANCES"), None);
}

#[test]
fn stream_ingestion_declares_the_pull_window_and_release_waits() {
    let ingest =
        IngestorEntityCapabilities::of(IngestorEntityKind::Nats(NatsIngestorEntity::Stream));

    let buffers: Vec<BufferBound> = ingest.bounds.buffers.iter().map(|b| b.bound).collect();
    assert_eq!(
        buffers,
        vec![
            BufferBound::Bounded {
                capacity: BufferCapacity::client(
                    &nervix_connector_nats_declarations::MAX_MESSAGE_SIZE,
                    crate::BufferLimitUnit::Bytes,
                    crate::BufferLimitScope::PerFrame
                ),
                overflow: BufferOverflow::StopClient,
            },
            BufferBound::Bounded {
                capacity: BufferCapacity::client(
                    &nervix_connector_nats_declarations::MAX_PULL_BYTES,
                    crate::BufferLimitUnit::Bytes,
                    crate::BufferLimitScope::PerRequest
                ),
                overflow: BufferOverflow::Backpressure,
            },
            BufferBound::Bounded {
                capacity: BufferCapacity::Acknowledgements {
                    description: "ACK PARALLEL MAX plus 2, 3 under ACK SEQUENTIAL",
                    unit: crate::BufferLimitUnit::Messages,
                    scope: crate::BufferLimitScope::PerRequest,
                    additional: 2
                },
                overflow: BufferOverflow::Backpressure,
            },
        ]
    );
    assert!(
        ingest.bounds.buffers[2]
            .holds
            .contains("one request's deliveries and two completion statuses"),
        "the inbox holds a whole pull"
    );
    let waits: Vec<WaitBound> = ingest.bounds.waits.iter().map(|wait| wait.bound).collect();
    let release_bound = WaitBound::Key {
        key: ClientConfigKey::TIMEOUT,
        omitted: OmittedDeadline::Unbounded,
    };
    assert_eq!(
        waits,
        vec![
            WaitBound::Unbounded,
            WaitBound::Driver("5 s per address"),
            WaitBound::Driver("5 s request timeout"),
            WaitBound::Driver("10 s request timeout"),
            WaitBound::Driver("a ping every 60 s; the connection ends after 2 go unanswered"),
            release_bound,
            release_bound,
            release_bound,
            release_bound,
        ]
    );
    assert_eq!(
        ingest.bounds.deadline_keys(),
        vec![ClientConfigKey::TIMEOUT]
    );
    assert_eq!(ingest.bounds.driver_limits.len(), 5);
    assert!(
        ingest.bounds.driver_limits[2].contains("a pull request asks for at most"),
        "the declaration states the most one pull request asks for"
    );
    assert_eq!(ingest.bounds.driver_limits[4], NATS_ANNOUNCED_LIMIT);
}

#[test]
fn stream_modes_take_their_acknowledgement_windows_from_the_statement() {
    let retry_policy = RetryPolicy {
        backoff: "100ms".to_string(),
        max_backoff: "1s".to_string(),
    };
    let sequential = NatsStreamIngestMode::AckSequential {
        timeout: "10s".to_string(),
        retry_policy: retry_policy.clone(),
    };
    assert_eq!(
        sequential.acknowledgement(),
        IngestAcknowledgement::Sequential {
            timeout: "10s",
            retry: &retry_policy,
        }
    );
    let max = NonZeroU64::new(4).assured("a fixed window of four is positive");
    let parallel = NatsStreamIngestMode::AckParallel {
        max,
        batch_timeout: "50ms".to_string(),
        timeout: "10s".to_string(),
        retry_policy: retry_policy.clone(),
    };
    assert_eq!(
        parallel.acknowledgement(),
        IngestAcknowledgement::Parallel {
            max,
            batch_timeout: "50ms",
            timeout: "10s",
            retry: &retry_policy,
        }
    );
}

#[rstest]
#[case::lower("orders")]
#[case::mixed_case("Orders-EU")]
#[case::underscores("orders_2026")]
#[case::utf8("Événements-東京")]
#[case::punctuation("orders:v2$")]
fn stream_and_consumer_names_are_kept_exactly_as_written(#[case] raw: &str) {
    let stream = NatsStreamName::try_from(raw)
        .assured("each fixture holds no separator, wildcard, whitespace or control character");
    assert_eq!(stream.as_str(), raw);
    let consumer =
        NatsConsumerName::try_from(raw).assured("a consumer name follows the stream name rule");
    assert_eq!(consumer.as_str(), raw);
}

#[rstest]
#[case::empty("", ExternalNameError::Empty)]
#[case::subject_separator("orders.eu", ExternalNameError::InvalidChar { ch: '.' })]
#[case::token_wildcard("orders*", ExternalNameError::InvalidChar { ch: '*' })]
#[case::tail_wildcard("orders>", ExternalNameError::InvalidChar { ch: '>' })]
#[case::path_separator("orders/eu", ExternalNameError::InvalidChar { ch: '/' })]
#[case::windows_path_separator("orders\\eu", ExternalNameError::InvalidChar { ch: '\\' })]
#[case::space("orders eu", ExternalNameError::InvalidChar { ch: ' ' })]
#[case::control("orders\u{7}", ExternalNameError::InvalidChar { ch: '\u{7}' })]
fn stream_and_consumer_names_refuse_what_jetstream_refuses(
    #[case] raw: &str,
    #[case] expected: ExternalNameError,
) {
    assert_eq!(NatsStreamName::try_from(raw), Err(expected.clone()));
    assert_eq!(NatsConsumerName::try_from(raw), Err(expected));
}

#[test]
fn stream_and_consumer_names_are_bounded_at_the_servers_name_length() {
    let at_bound = format!("{}{}", "é".repeat(127), "x");
    assert_eq!(at_bound.len(), 255);
    let stream = NatsStreamName::try_from(at_bound.as_str())
        .assured("255 bytes fit the JetStream name bound");
    assert_eq!(stream.as_str(), at_bound);
    let consumer = NatsConsumerName::try_from(at_bound.as_str())
        .assured("255 bytes fit the JetStream name bound");
    assert_eq!(consumer.as_str(), at_bound);

    let above_bound = format!("{at_bound}x");
    let too_long = ExternalNameError::TooLong {
        max: 255,
        actual: 256,
    };
    assert_eq!(
        NatsStreamName::try_from(above_bound.as_str()),
        Err(too_long.clone())
    );
    assert_eq!(
        NatsConsumerName::try_from(above_bound.as_str()),
        Err(too_long)
    );
}
