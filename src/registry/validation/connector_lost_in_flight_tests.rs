//! Validation of an emitter's `ON LOST IN FLIGHT` against its entity, mode and client transport.
//!
//! Layer: test harness.
//!
//! - **Owns.** Assertions that the clause is required where the entity's declaration says a
//!   transfer can break partway over the client's transport, refused over a transport that cannot
//!   break partway, and refused by name on an entity that declares no partial transfer.
//! - **Depends on.** The connector validation and the registry test fixtures.
//! - **Must not know.** How a connector reports the records a broken transfer wrote.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::{
    ClientConfigEntry, ClientName, CreateClientSyslog, EmitterRetryPolicy, LostInFlightAction,
    RetryPolicy, SyslogCollectorEmitter, SyslogCollectorPublishingMode, SyslogEmitter,
};

use super::*;
use crate::registry::test_fixtures::{emitter, named};

fn retry_policy(lost_in_flight: Option<LostInFlightAction>) -> EmitterRetryPolicy {
    EmitterRetryPolicy {
        pacing: RetryPolicy {
            backoff: "250ms".to_string(),
            max_backoff: "30s".to_string(),
        },
        give_up_after: None,
        lost_in_flight,
    }
}

/// A Syslog collector writing `lost_in_flight` through the client `forwarder`.
fn collector(lost_in_flight: Option<LostInFlightAction>) -> CreateEmitter {
    let Model::Emitter(mut collector) = emitter("forward", "events", "event_codec", "forwarder")
    else {
        unreachable!("the emitter fixture builds an emitter Model")
    };
    *collector.connector =
        EmitterEntity::Syslog(SyslogEmitter::Collector(SyslogCollectorEmitter {
            mode: SyslogCollectorPublishingMode::NoAck {
                retry_policy: retry_policy(lost_in_flight),
            },
            client: named("forwarder"),
        }));
    collector
}

/// The collector's client `forwarder` over `protocol`.
fn forwarder(protocol: &str) -> Model {
    let mut config = vec![
        ClientConfigEntry {
            key: "protocol".to_string(),
            value: protocol.to_string(),
        },
        ClientConfigEntry {
            key: "addr".to_string(),
            value: "127.0.0.1:6514".to_string(),
        },
    ];
    if protocol == "tls" {
        config.push(ClientConfigEntry {
            key: "tls_ca_file".to_string(),
            value: "/certificates/ca.pem".to_string(),
        });
    }
    Model::ClientSyslog(CreateClientSyslog {
        labels: Default::default(),
        name: ClientName::parse("forwarder").expect("valid client name"),
        mount: None,
        config,
    })
}

#[test]
fn a_collector_over_a_stream_must_say_what_happens_to_the_frames_it_wrote() {
    let domain = DomainName::parse("default").expect("valid domain");
    for protocol in ["tcp", "tls"] {
        let missing = collector(None);
        let error = validate_emitter_client(
            &domain,
            &ModelName::from(&missing.name),
            &missing,
            &forwarder(protocol),
        )
        .expect_err("a stream transport requires the clause");
        let rendered = format!("{error:#}");
        assert!(
            rendered.contains(
                "SYSLOG COLLECTOR emitter 'forward' in domain 'default' cannot use client \
                 'forwarder'"
            ),
            "{rendered}"
        );
        assert!(
            rendered.contains(&format!(
                "a write over protocol '{protocol}' can break after part of it was written, so \
                 the emitter must write ON LOST IN FLIGHT RESEND, ASSUME DELIVERED or FAIL"
            )),
            "{rendered}"
        );
        for action in LostInFlightAction::ALL {
            let written = collector(Some(action));
            validate_emitter_client(
                &domain,
                &ModelName::from(&written.name),
                &written,
                &forwarder(protocol),
            )
            .unwrap_or_else(|error| panic!("{protocol} takes {action:?}: {error:#}"));
        }
    }
}

#[test]
fn a_collector_over_udp_takes_no_clause() {
    let domain = DomainName::parse("default").expect("valid domain");
    let written = collector(Some(LostInFlightAction::Resend));
    let error = validate_emitter_client(
        &domain,
        &ModelName::from(&written.name),
        &written,
        &forwarder("udp"),
    )
    .expect_err("a datagram transport refuses the clause");
    let rendered = format!("{error:#}");
    assert!(
        rendered.contains(
            "SYSLOG COLLECTOR emitter 'forward' in domain 'default' cannot use client 'forwarder'"
        ),
        "{rendered}"
    );
    assert!(
        rendered.contains(
            "a write over protocol 'udp' cannot break after part of it was written, so the \
             emitter takes no ON LOST IN FLIGHT"
        ),
        "{rendered}"
    );
    let unwritten = collector(None);
    validate_emitter_client(
        &domain,
        &ModelName::from(&unwritten.name),
        &unwritten,
        &forwarder("udp"),
    )
    .expect("a datagram transport needs no clause");
}

/// The emitter alone decides a refusal by its entity or mode; the client's transport is judged
/// where the emitter binds its client.
#[test]
fn the_publishing_contract_refuses_the_clause_where_the_entity_declares_no_partial_transfer() {
    let domain = DomainName::parse("default").expect("valid domain");
    let Model::Emitter(mut kafka) = emitter("emit", "events", "event_codec", "broker_out") else {
        unreachable!("the emitter fixture builds an emitter Model")
    };
    let EmitterEntity::Kafka(nervix_models::KafkaEmitter::Topic(topic)) = kafka.connector.as_mut()
    else {
        unreachable!("the emitter fixture builds a Kafka topic emitter")
    };
    topic.mode = nervix_models::KafkaTopicPublishingMode::NoAck {
        retry_policy: retry_policy(Some(LostInFlightAction::Fail)),
    };
    let error = validate_emitter_publishing_contract(
        &domain,
        &ModelName::from(&kafka.name),
        &ModelIndex::new(),
        &kafka,
    )
    .expect_err("a Kafka emitter takes no clause");
    assert!(
        format!("{error:#}").contains("KAFKA TOPIC emitters take no ON LOST IN FLIGHT"),
        "{error:#}"
    );

    for lost_in_flight in [None, Some(LostInFlightAction::AssumeDelivered)] {
        let syslog = collector(lost_in_flight);
        validate_emitter_publishing_contract(
            &domain,
            &ModelName::from(&syslog.name),
            &ModelIndex::new(),
            &syslog,
        )
        .unwrap_or_else(|error| panic!("{lost_in_flight:?}: {error:#}"));
    }
}

/// A protocol still written as a template is judged once it renders, before the change commits, so
/// the binding check leaves the clause alone either way.
#[test]
fn a_templated_protocol_is_left_to_the_rendered_check() {
    let domain = DomainName::parse("default").expect("valid domain");
    for lost_in_flight in [None, Some(LostInFlightAction::Resend)] {
        let collector = collector(lost_in_flight);
        validate_emitter_client(
            &domain,
            &ModelName::from(&collector.name),
            &collector,
            &forwarder("{{ transport }}"),
        )
        .unwrap_or_else(|error| panic!("{lost_in_flight:?}: {error:#}"));
    }
}
