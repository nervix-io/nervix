//! Tests of the counts and periods a `RATE LIMIT` clause writes.
//!
//! Layer: test harness.
//! - **Owns.** How a written count, byte size and period read, and the refusals of text that
//!   writes none.
//! - **Depends on.** The rate-limit vocabulary alone.
//! - **Must not know.** Parsing, planning, the allowance engine or how a host holds a source back.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;

use super::*;

#[test]
fn a_count_keeps_its_spelling_and_counts_its_units() {
    for (text, units) in [("100", 100), ("16MiB", 16 * 1024 * 1024), ("1KiB", 1024)] {
        let quantity = RateQuantity::parse(text).assured("the text writes a positive count");
        assert_eq!(quantity.as_str(), text);
        let counted = quantity
            .units()
            .assured("a parsed quantity counts its units");
        assert_eq!(counted.get(), units, "{text}");
    }
}

#[test]
fn a_zero_count_is_refused() {
    let error = RateQuantity::parse("0").expect_err("a count must be positive");
    assert_eq!(error.current_context(), &RateQuantityError::Zero);
}

#[test]
fn unreadable_text_is_refused_with_the_parser_cause_beneath_it() {
    let error = RateQuantity::parse("ten").expect_err("`ten` is no count");
    assert_eq!(
        error.current_context(),
        &RateQuantityError::Unreadable {
            text: "ten".to_owned()
        }
    );
    assert!(
        error.downcast_ref::<RateQuantityCause>().is_some(),
        "the byte-size parser's refusal stays in the report: {error:?}"
    );
}

#[test]
fn a_period_must_be_a_duration_longer_than_zero() {
    let clause = |period: &str| RateLimit {
        count: RateQuantity::parse("1").assured("one is a count"),
        measure: None,
        period: period.to_owned(),
        burst: RateQuantity::parse("1").assured("one is a count"),
        behavior: RateLimitBehavior::Pause,
    };
    let period = clause("250ms")
        .period()
        .assured("250ms is a positive duration");
    assert_eq!(period, Duration::from_millis(250));
    let zero = clause("0s")
        .period()
        .expect_err("a zero period refills nothing");
    assert_eq!(zero.current_context(), &RatePeriodError::Zero);
    let unreadable = clause("soon").period().expect_err("`soon` is no duration");
    assert_eq!(unreadable.current_context(), &RatePeriodError::Unreadable);
}

#[test]
fn every_declaration_states_which_behaviors_each_delivery_mode_allows() {
    use crate::{
        ClientIngestorEntity, HttpIngestorEntity, KafkaIngestorEntity, MqttIngestorEntity,
        NatsIngestorEntity, PrometheusIngestorEntity, PulsarIngestorEntity, RabbitMqIngestorEntity,
        RedisIngestorEntity, SqsIngestorEntity, SyslogIngestorEntity, WebsocketsIngestorEntity,
        ZeroMqIngestorEntity,
    };

    let kafka = IngestorEntityKind::Kafka(KafkaIngestorEntity::Topic);
    let kafka_capabilities = crate::IngestorEntityCapabilities::of(kafka);
    let kafka_declaration = kafka_capabilities.rate_limit;
    assert!(kafka_declaration.supports_return_in_some_mode());
    for delivery in kafka_capabilities.delivery {
        assert_eq!(
            kafka_declaration.allowed_behaviors(delivery.kind),
            &[RateLimitBehavior::Pause, RateLimitBehavior::Skip],
            "{kafka} {}",
            delivery.kind.phrase()
        );
        assert!(kafka_declaration.supports_return(delivery.kind));
        assert_eq!(
            kafka_declaration.behavior_refusal(
                kafka,
                delivery.kind,
                RateLimitBehavior::Pause,
                false
            ),
            None
        );
        assert_eq!(
            kafka_declaration.behavior_refusal(
                kafka,
                delivery.kind,
                RateLimitBehavior::Pause,
                true
            ),
            None
        );
        assert_eq!(
            kafka_declaration.behavior_refusal(kafka, delivery.kind, RateLimitBehavior::Skip, true),
            None
        );
    }

    for kind in [
        IngestorEntityKind::Pulsar(PulsarIngestorEntity::Topic),
        IngestorEntityKind::Nats(NatsIngestorEntity::Stream),
        IngestorEntityKind::Sqs(SqsIngestorEntity::Queue),
    ] {
        let capabilities = crate::IngestorEntityCapabilities::of(kind);
        let declaration = capabilities.rate_limit;
        assert!(!declaration.supports_return_in_some_mode(), "{kind}");
        for delivery in capabilities.delivery {
            assert_eq!(
                declaration.allowed_behaviors(delivery.kind),
                &[RateLimitBehavior::Pause, RateLimitBehavior::Skip],
                "{kind} {}",
                delivery.kind.phrase()
            );
            assert!(!declaration.supports_return(delivery.kind), "{kind}");
            assert_eq!(
                declaration.behavior_refusal(kind, delivery.kind, RateLimitBehavior::Pause, false),
                None
            );
            assert_eq!(
                declaration.behavior_refusal(kind, delivery.kind, RateLimitBehavior::Pause, true),
                Some(RateLimitRefusal::MeasuredPauseUnsupported { entity: kind })
            );
            assert_eq!(
                declaration.behavior_refusal(kind, delivery.kind, RateLimitBehavior::Skip, true),
                None
            );
        }
    }

    let rabbit = IngestorEntityKind::RabbitMq(RabbitMqIngestorEntity::Queue);
    let rabbit_decl = crate::IngestorEntityCapabilities::of(rabbit).rate_limit;
    assert_eq!(
        rabbit_decl.allowed_behaviors(IngestDeliveryKind::AckSequential),
        &[RateLimitBehavior::Pause, RateLimitBehavior::Skip]
    );
    assert_eq!(
        rabbit_decl.allowed_behaviors(IngestDeliveryKind::AckParallel),
        &[RateLimitBehavior::Pause, RateLimitBehavior::Skip]
    );
    assert_eq!(
        rabbit_decl.allowed_behaviors(IngestDeliveryKind::NoAck),
        &[RateLimitBehavior::Skip]
    );
    assert_eq!(
        rabbit_decl.behavior_refusal(
            rabbit,
            IngestDeliveryKind::NoAck,
            RateLimitBehavior::Pause,
            false
        ),
        Some(RateLimitRefusal::PauseUnsupported {
            entity: rabbit,
            delivery: IngestDeliveryKind::NoAck,
            reason: RateLimitPauseRefusal::BrokerDeletesNoAck,
        })
    );

    for (kind, reason) in [
        (
            IngestorEntityKind::Mqtt(MqttIngestorEntity::Topic),
            RateLimitPauseRefusal::ReadCannotReturn,
        ),
        (
            IngestorEntityKind::ZeroMq(ZeroMqIngestorEntity::Pull),
            RateLimitPauseRefusal::ReadCannotReturn,
        ),
        (
            IngestorEntityKind::Syslog(SyslogIngestorEntity::Listener),
            RateLimitPauseRefusal::ReadCannotReturn,
        ),
        (
            IngestorEntityKind::Nats(NatsIngestorEntity::Subject),
            RateLimitPauseRefusal::ServerPushesWithoutKeeping,
        ),
        (
            IngestorEntityKind::Redis(RedisIngestorEntity::PubSub),
            RateLimitPauseRefusal::ServerPushesWithoutKeeping,
        ),
        (
            IngestorEntityKind::Websockets(WebsocketsIngestorEntity::Connection),
            RateLimitPauseRefusal::ServerPushesWithoutKeeping,
        ),
        (
            IngestorEntityKind::Client(ClientIngestorEntity::Producer),
            RateLimitPauseRefusal::BatchesNotAnsweredPerRow,
        ),
    ] {
        let capabilities = crate::IngestorEntityCapabilities::of(kind);
        let declaration = capabilities.rate_limit;
        for delivery in capabilities.delivery {
            assert_eq!(
                declaration.allowed_behaviors(delivery.kind),
                &[RateLimitBehavior::Skip],
                "{kind} {}",
                delivery.kind.phrase()
            );
            assert_eq!(
                declaration.behavior_refusal(kind, delivery.kind, RateLimitBehavior::Pause, false),
                Some(RateLimitRefusal::PauseUnsupported {
                    entity: kind,
                    delivery: delivery.kind,
                    reason,
                })
            );
            assert_eq!(
                declaration.behavior_refusal(kind, delivery.kind, RateLimitBehavior::Skip, true),
                None
            );
        }
    }

    for kind in [
        IngestorEntityKind::Http(HttpIngestorEntity::Endpoint),
        IngestorEntityKind::Websockets(WebsocketsIngestorEntity::Endpoint),
    ] {
        assert_eq!(
            crate::IngestorEntityCapabilities::of(kind).rate_limit,
            RateLimitDeclaration::Unheld
        );
    }
    for kind in [
        IngestorEntityKind::Http(HttpIngestorEntity::Request),
        IngestorEntityKind::Prometheus(PrometheusIngestorEntity::Query),
    ] {
        assert_eq!(
            crate::IngestorEntityCapabilities::of(kind).rate_limit,
            RateLimitDeclaration::Paced
        );
    }
}
