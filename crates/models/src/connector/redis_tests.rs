//! Tests of the Redis vocabulary's executable Pub/Sub contract.
//!
//! Layer: test harness.
//! - **Owns.** Redis declaration and channel-name contract checks through the public vocabulary.
//! - **Depends on.** Redis Models, entity kinds and shared declaration types.
//! - **Must not know.** Redis drivers, parsing, planning or runtime subscriptions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use rstest::rstest;

use super::*;
use crate::{
    ClientConfig, ClientConfigBlock, ClientConfigEntity, ClientConfigEntry, ClientConfigKey,
    ClientConfigOwner, ClientConfigPresence, ClientConfigReaders, ClientConfigSchemaError,
    ClientConfigValue, ClientPooling, CreateClientRedis, EmitterEntityCapabilities,
    EmitterEntityKind, IngestDeliveryKind, IngestQuiesceKind, IngestorEntityCapabilities,
    IngestorEntityKind, RedisEmitterEntity, RedisIngestorEntity, defined_names,
};

#[test]
fn pubsub_declarations_match_the_unacknowledged_transport() {
    let ingest =
        IngestorEntityCapabilities::of(IngestorEntityKind::Redis(RedisIngestorEntity::PubSub));
    let emit = EmitterEntityCapabilities::of(EmitterEntityKind::Redis(RedisEmitterEntity::PubSub));

    assert_eq!(ingest.delivery, &[DeclaredDelivery::NO_ACK]);
    assert_eq!(ingest.position_class, PositionClass::None);
    assert!(!ingest.host.execution.is_every_node());
    assert_eq!(
        ingest.acknowledgement_confirmation,
        AcknowledgementConfirmation::None
    );
    assert_eq!(
        ingest.declared_delivery(IngestDeliveryKind::NoAck),
        Some(&DeclaredDelivery::NO_ACK)
    );
    assert_eq!(
        ingest.quiesce,
        &[DeclaredQuiesce::BUFFER, DeclaredQuiesce::DROP]
    );
    assert_eq!(
        ingest.declared_quiesce(IngestQuiesceKind::Buffer),
        Some(&DeclaredQuiesce::BUFFER)
    );
    assert_eq!(
        emit.publishing_kinds(),
        &[crate::EmitterPublishingModeKind::NoAck]
    );
    assert_eq!(emit.body, EmitterBodyForm::Codec);
    assert_eq!(emit.batch, EmitterBatchLegality::Optional { maximum: None });
    assert!(!emit.requires_batch_transformation);
}

#[test]
fn pubsub_declares_setup_refusals_for_both_directions_and_size_refusals_for_publish() {
    let ingest = IngestorEntityKind::Redis(RedisIngestorEntity::PubSub);
    let emit = EmitterEntityKind::Redis(RedisEmitterEntity::PubSub);
    let setup = [
        ExternalResponseCode::Code("NOAUTH"),
        ExternalResponseCode::Code("WRONGPASS"),
        ExternalResponseCode::Code("NOPERM"),
        ExternalResponseCode::Text("called without any password configured for the default user"),
        ExternalResponseCode::Text("client sent auth, but no password is set"),
    ]
    .map(|answer| ExternalOutcomeDeclaration {
        answer,
        outcome: ConnectorOutcome::Misconfiguration,
    });
    let publish = [
        ExternalResponseCode::Text("protocol error: invalid bulk length"),
        ExternalResponseCode::Text("string exceeds maximum allowed size"),
    ]
    .map(|answer| ExternalOutcomeDeclaration {
        answer,
        outcome: ConnectorOutcome::RecordRejection,
    });

    assert_eq!(
        IngestorEntityCapabilities::external_outcomes_of(ingest),
        setup
    );
    let emit_codes = EmitterEntityCapabilities::of(emit)
        .external_code
        .assured("the Redis Pub/Sub emitter declares server replies");
    let (emit_setup, emit_publish) = emit_codes
        .outcomes
        .split_at_checked(setup.len())
        .assured("the emitter includes all setup and publish replies");
    assert_eq!(emit_setup, setup);
    assert_eq!(emit_publish, publish);
}

#[test]
fn both_pubsub_directions_share_the_channel_and_client_contract() {
    let ingest =
        IngestorEntityCapabilities::of(IngestorEntityKind::Redis(RedisIngestorEntity::PubSub));
    let emit = EmitterEntityCapabilities::of(EmitterEntityKind::Redis(RedisEmitterEntity::PubSub));
    let channel = Some(LocatorDeclaration {
        keywords: "CHANNEL",
        name: LocatorName::External(RedisChannelName::DECLARATION),
    });

    assert_eq!(ingest.locator, channel);
    assert_eq!(emit.locator, channel);
    assert_eq!(
        IngestorEntityCapabilities::locators_of(IngestorEntityKind::Redis(
            RedisIngestorEntity::PubSub
        )),
        [
            LocatorDeclaration {
                keywords: "CHANNEL",
                name: LocatorName::External(RedisChannelName::DECLARATION),
            },
            LocatorDeclaration {
                keywords: "PATTERN",
                name: LocatorName::External(RedisChannelPattern::DECLARATION),
            },
        ]
    );
    assert_eq!(
        ingest.reference,
        IngestorReferenceKind::Client(ConnectorKind::Redis)
    );
    assert_eq!(
        emit.reference,
        EmitterReferenceKind::Client(ConnectorKind::Redis)
    );
    assert_eq!(
        CreateClientRedis::<u64>::DECLARATION.pooling,
        ClientPooling::Pooled
    );
    let config = CreateClientRedis::<u64>::DECLARATION.config;
    assert_eq!(
        config
            .key("addr")
            .map(|key| (key.presence, key.value, key.owner)),
        Some((
            ClientConfigPresence::Required,
            ClientConfigValue::DriverAddress,
            ClientConfigOwner::Nervix
        ))
    );
    assert_eq!(
        config.ownership_label(),
        "Nervix; address query delegated to driver"
    );
    assert!(config.namespaces().is_empty());
    assert!(CreateClientRedis::<u64>::DECLARATION.options.is_empty());
}

#[test]
fn pubsub_declares_payloads_without_headers_or_an_envelope() {
    let ingest =
        IngestorEntityCapabilities::of(IngestorEntityKind::Redis(RedisIngestorEntity::PubSub));
    let emit = EmitterEntityCapabilities::of(EmitterEntityKind::Redis(RedisEmitterEntity::PubSub));

    assert_eq!(ingest.headers, None);
    assert_eq!(emit.headers, None);
    assert_eq!(
        ingest.metadata.fields(),
        [
            IngestorMetadataField::new("channel", IngestorMetadataType::String),
            IngestorMetadataField::new("pattern", IngestorMetadataType::String),
        ]
    );
    assert!(ingest.options.is_empty());
    assert!(emit.options.is_empty());
    assert!(emit.envelope.is_empty());
    assert!(
        defined_names(ConnectorKind::Redis)
            .properties_for(EmitterEntityKind::Redis(RedisEmitterEntity::PubSub))
            .is_empty()
    );
}

#[test]
fn pubsub_declares_its_reply_bound_connection_deadlines_and_server_limits() {
    let ingest =
        IngestorEntityCapabilities::of(IngestorEntityKind::Redis(RedisIngestorEntity::PubSub));
    let emit = EmitterEntityCapabilities::of(EmitterEntityKind::Redis(RedisEmitterEntity::PubSub));

    // The reply decoder is the ingestor's only buffer: nothing reads ahead of the host.
    assert_eq!(ingest.bounds.buffers.len(), 1);
    assert_eq!(
        ingest.bounds.buffers[0].bound,
        BufferBound::Bounded {
            capacity: BufferCapacity::client(
                &nervix_connector_redis_declarations::MAX_MESSAGE_SIZE,
                crate::BufferLimitUnit::Bytes,
                crate::BufferLimitScope::PerMessage
            ),
            overflow: BufferOverflow::DropAndCount,
        }
    );
    assert_eq!(
        ingest.bounds.deadline_keys(),
        vec![
            ClientConfigKey::CONNECT_TIMEOUT,
            ClientConfigKey::IDLE_TIMEOUT
        ]
    );
    assert_eq!(
        ingest.bounds.waits[0].bound,
        WaitBound::Key {
            key: ClientConfigKey::CONNECT_TIMEOUT,
            omitted: OmittedDeadline::Default(DEFAULT_CONNECT_TIMEOUT),
        }
    );
    assert_eq!(
        ingest.bounds.waits[1].bound,
        WaitBound::Key {
            key: ClientConfigKey::IDLE_TIMEOUT,
            omitted: OmittedDeadline::Required,
        }
    );
    assert_eq!(ingest.bounds.driver_limits.len(), 1);
    assert_eq!(
        emit.bounds.buffers[0].bound,
        BufferBound::Bounded {
            capacity: BufferCapacity::PoolConnections(crate::BufferLimitScope::PerOwner),
            overflow: BufferOverflow::Backpressure,
        }
    );
    assert_eq!(
        emit.bounds.deadline_keys(),
        vec![ClientConfigKey::TIMEOUT, ClientConfigKey::CONNECT_TIMEOUT]
    );
    assert_eq!(emit.bounds.waits[0].bound, WaitBound::Unbounded);
    assert_eq!(
        emit.bounds.waits[1].bound,
        WaitBound::Key {
            key: ClientConfigKey::CONNECT_TIMEOUT,
            omitted: OmittedDeadline::Default(DEFAULT_CONNECT_TIMEOUT),
        }
    );
    // Redis's answer to each command is the client's own deadline, half a second where it leaves
    // the key out, as the driver allows of its own accord.
    assert_eq!(
        emit.bounds.waits[2].bound,
        WaitBound::Key {
            key: ClientConfigKey::TIMEOUT,
            omitted: OmittedDeadline::Default(DEFAULT_REDIS_COMMAND_TIMEOUT),
        }
    );
    assert_eq!(DEFAULT_REDIS_COMMAND_TIMEOUT, Duration::from_millis(500));
    assert_eq!(
        emit.bounds.driver_limits,
        &[
            "A payload above the server's proto-max-bulk-len is rejected, and Redis then closes \
             the connection that sent it.",
            "The pool tries again to open a connection that failed, after 400 ms and then twice \
             as long each time, at most half of connect_timeout_ms, and stops at the first \
             failure after connect_timeout_ms has passed since its first try. A publish whose \
             checkout ends without a connection fails, and RETRY POLICY decides the next attempt."
        ]
    );
}

fn config_entry(key: &str, value: &str) -> ClientConfigEntry {
    ClientConfigEntry {
        key: key.to_string(),
        value: value.to_string(),
    }
}

#[test]
fn client_schema_keeps_subscription_options_optional_and_typed() {
    let schema = CreateClientRedis::<u64>::DECLARATION.config;
    let address = config_entry("addr", "redis://localhost:6379/2?protocol=resp3");
    schema
        .validate(std::slice::from_ref(&address))
        .assured("an emitter client needs no subscription-only settings");
    schema
        .validate(&[
            address,
            config_entry("connect_timeout_ms", "1000"),
            config_entry("idle_timeout_ms", "30000"),
            config_entry("max_message_size", "1048576"),
        ])
        .assured("the shared schema admits the current Redis connection and intake settings");
}

#[test]
fn client_schema_declares_the_command_pool_lifetimes_with_defaults() {
    let schema = CreateClientRedis::<u64>::DECLARATION.config;
    for (name, default) in [
        ("pool_idle_timeout_ms", "600000"),
        ("pool_max_lifetime_ms", "1800000"),
    ] {
        let declared = ClientConfigKey {
            name,
            presence: ClientConfigPresence::Defaulted(default),
            value: ClientConfigValue::Milliseconds,
            owner: ClientConfigOwner::Nervix,
            confidential: false,
            block: crate::ClientConfigBlock::Global,
            readers: ClientConfigReaders::All,
            choice: None,
            mounted: false,
        };
        assert_eq!(schema.key(name), Some(&declared));
    }

    let address = config_entry("addr", "redis://localhost:6379");
    assert_eq!(
        schema.effective_entries(std::slice::from_ref(&address)),
        vec![
            address.clone(),
            config_entry("pool_idle_timeout_ms", "600000"),
            config_entry("pool_max_lifetime_ms", "1800000"),
        ]
    );
    let authored = vec![address, config_entry("pool_max_lifetime_ms", "5000")];
    let mut effective = authored.clone();
    effective.push(config_entry("pool_idle_timeout_ms", "600000"));
    assert_eq!(schema.effective_entries(&authored), effective);
    schema
        .validate(&effective)
        .assured("declared lifetimes are positive, schedulable milliseconds");
}

#[test]
fn client_schema_lets_its_emitters_bound_how_long_redis_takes_to_answer() {
    let schema = CreateClientRedis::<u64>::DECLARATION.config;
    const EMITTER: ClientConfigEntity =
        ClientConfigEntity::Emitter(EmitterEntityKind::Redis(RedisEmitterEntity::PubSub));
    assert_eq!(
        schema.key("timeout_ms"),
        Some(&ClientConfigKey::TIMEOUT.in_block(
            ClientConfigBlock::Emitter,
            ClientConfigReaders::Only(&[EMITTER]),
        ))
    );
    let address = config_entry("addr", "redis://localhost:6379");
    // Left out, the key adds nothing: the emitter reads the declared default where it waits.
    assert_eq!(
        schema.effective_entries(std::slice::from_ref(&address)),
        vec![
            address.clone(),
            config_entry("pool_idle_timeout_ms", "600000"),
            config_entry("pool_max_lifetime_ms", "1800000"),
        ]
    );
    let timeout = config_entry("timeout_ms", "60000");
    let config = ClientConfig {
        global: vec![address.clone()],
        emitter: Some(vec![timeout.clone()]),
        ..ClientConfig::default()
    };
    schema
        .validate_blocks(ConnectorKind::Redis, &config)
        .assured("a positive, schedulable answer deadline is valid in EMITTER");
    let emitted = config.entries_for(ClientConfigBlock::Emitter);
    schema
        .validate_entity_readers(&emitted, EMITTER)
        .assured("the Pub/Sub emitter reads the shared address and the command deadline");
    assert_eq!(emitted.as_ref(), [address.clone(), timeout.clone()]);
    assert_eq!(
        config.entries_for(ClientConfigBlock::Ingestor).as_ref(),
        std::slice::from_ref(&address),
    );
    let misplaced = ClientConfig::from(vec![address, timeout]);
    let refusal = schema
        .validate_blocks(ConnectorKind::Redis, &misplaced)
        .expect_err("the deadline for command replies belongs in EMITTER");
    assert!(matches!(
        refusal.current_context(),
        ClientConfigSchemaError::WrongBlock {
            key,
            expected: ClientConfigBlock::Emitter,
            found: ClientConfigBlock::Global,
        } if key == "timeout_ms"
    ));
}

#[rstest]
#[case("connect_timeout_ms", "0")]
#[case("timeout_ms", "0")]
#[case("timeout_ms", "1.5s")]
#[case("idle_timeout_ms", "not-a-duration")]
#[case("pool_idle_timeout_ms", "0")]
#[case("pool_idle_timeout_ms", "1.5s")]
#[case("pool_max_lifetime_ms", "-1")]
#[case("pool_max_lifetime_ms", "18446744073709551616")]
#[case("max_message_size", "0")]
#[case("max_message_size", "1.5")]
fn client_schema_refuses_invalid_nervix_options(#[case] key: &str, #[case] value: &str) {
    let refusal = CreateClientRedis::<u64>::DECLARATION
        .config
        .validate(&[
            config_entry("addr", "redis://localhost:6379"),
            config_entry(key, value),
        ])
        .expect_err("Nervix-owned options must satisfy their declared value contract");
    assert!(
        matches!(refusal.current_context(), ClientConfigSchemaError::InvalidValue { key: refused, .. } if refused == key)
    );
}

#[test]
fn client_schema_requires_both_halves_of_a_mounted_tls_identity() {
    let schema = CreateClientRedis::<u64>::DECLARATION.config;
    let address = config_entry("addr", "rediss://localhost:6379");
    schema
        .validate(&[
            address.clone(),
            config_entry("tls_ca_file", "trust.pem"),
            config_entry("tls_cert_file", "identity.pem"),
            config_entry("tls_key_file", "identity.key"),
        ])
        .assured("the complete TLS file declaration is accepted before mount resolution");
    for (present, required) in [
        ("tls_cert_file", "tls_key_file"),
        ("tls_key_file", "tls_cert_file"),
    ] {
        let refusal = schema
            .validate(&[address.clone(), config_entry(present, "identity.pem")])
            .expect_err("one half of a TLS client identity cannot configure Redis");
        assert!(
            matches!(refusal.current_context(), ClientConfigSchemaError::RequiresKey { key, required: missing } if *key == present && *missing == required)
        );
    }
}

#[rstest]
#[case("Orders:EU/*")]
#[case(" Channel with spaces ")]
#[case("通道:Événements")]
fn channel_names_preserve_every_literal_byte(#[case] raw: &str) {
    let channel = RedisChannelName::try_from(raw)
        .assured("each fixture is nonempty and fits the declared channel byte bound");
    assert_eq!(channel.as_str(), raw);
    assert_eq!(channel.to_string(), raw);
}

#[test]
fn channel_length_is_bounded_in_utf8_bytes() {
    let at_bound = "é".repeat(512);
    let channel = RedisChannelName::try_from(at_bound.as_str())
        .assured("512 two-byte characters fit the declared 1024-byte bound");
    assert_eq!(channel.as_str(), at_bound);

    let above_bound = format!("{at_bound}a");
    assert_eq!(
        RedisChannelName::try_from(above_bound.as_str()),
        Err(ExternalNameError::TooLong {
            max: 1024,
            actual: 1025,
        })
    );
    assert_eq!(
        RedisChannelName::try_from(""),
        Err(ExternalNameError::Empty)
    );
    assert_eq!(
        RedisChannelName::try_from("a")
            .assured("one byte is a nonempty channel within the byte bound")
            .as_str(),
        "a"
    );
}

#[rstest]
#[case("orders.*")]
#[case("Orders:[EU]?/[^x]*")]
#[case("literal\\*star")]
#[case(" pattern with spaces ")]
fn channel_patterns_preserve_every_literal_byte(#[case] raw: &str) {
    let pattern = RedisChannelPattern::try_from(raw)
        .assured("each fixture is nonempty and fits the declared pattern byte bound");
    assert_eq!(pattern.as_str(), raw);
    assert_eq!(pattern.to_string(), raw);
}

#[test]
fn channel_pattern_length_is_bounded_in_utf8_bytes() {
    let at_bound = "é".repeat(512);
    let pattern = RedisChannelPattern::try_from(at_bound.as_str())
        .assured("512 two-byte characters fit the declared 1024-byte bound");
    assert_eq!(pattern.as_str(), at_bound);
    assert_eq!(
        RedisChannelPattern::try_from(format!("{at_bound}*").as_str()),
        Err(ExternalNameError::TooLong {
            max: 1024,
            actual: 1025,
        })
    );
    assert_eq!(
        RedisChannelPattern::try_from(""),
        Err(ExternalNameError::Empty)
    );
}

#[test]
fn a_subscription_names_the_locator_it_is_written_with() {
    let channel = RedisSubscriptionTarget::Channel(
        RedisChannelName::try_from("orders").assured("a plain channel is within the bound"),
    );
    let pattern = RedisSubscriptionTarget::Pattern(
        RedisChannelPattern::try_from("orders.*").assured("a plain pattern is within the bound"),
    );
    assert_eq!(channel.locator().keywords, "CHANNEL");
    assert_eq!(pattern.locator().keywords, "PATTERN");
    assert_eq!(channel.as_str(), "orders");
    assert_eq!(pattern.as_str(), "orders.*");
    assert_eq!(channel.to_string(), "channel 'orders'");
    assert_eq!(pattern.to_string(), "pattern 'orders.*'");
    let locators = IngestorEntityCapabilities::locators_of(IngestorEntityKind::Redis(
        RedisIngestorEntity::PubSub,
    ));
    assert!(locators.contains(&channel.locator()));
    assert!(locators.contains(&pattern.locator()));
}
