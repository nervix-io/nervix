use rstest::rstest;

use super::*;
use crate::{KafkaEmitterEntity, NatsEmitterEntity, SyslogEmitterEntity};

const COLLECTOR: EmitterEntityKind = EmitterEntityKind::Syslog(SyslogEmitterEntity::Collector);
const TOPIC: EmitterEntityKind = EmitterEntityKind::Kafka(KafkaEmitterEntity::Topic);
const NATS_SUBJECT: EmitterEntityKind = EmitterEntityKind::Nats(NatsEmitterEntity::Subject);
const NATS_STREAM: EmitterEntityKind = EmitterEntityKind::Nats(NatsEmitterEntity::Stream);

/// A transfer that can break partway in `NO ACK` over the stream protocols of a `protocol` key.
const STREAMED: LostInFlightDeclaration = LostInFlightDeclaration::Partial(PartialTransfers {
    unit: TransferUnit::StreamedFrames,
    modes: &[EmitterPublishingModeKind::NoAck],
    transports: LostInFlightTransports::Choice {
        key: "protocol",
        choices: &["tcp", "tls"],
    },
});

/// A transfer that can break partway in `NO ACK` over every transport.
const ANY_TRANSPORT: LostInFlightDeclaration = LostInFlightDeclaration::Partial(PartialTransfers {
    unit: TransferUnit::StreamedFrames,
    modes: &[EmitterPublishingModeKind::NoAck],
    transports: LostInFlightTransports::Any,
});

fn protocol(value: &'static str) -> impl Fn(&str) -> Option<String> {
    move |key| {
        if key == "protocol" {
            Some(value.to_string())
        } else {
            None
        }
    }
}

fn unwritten(_key: &str) -> Option<String> {
    None
}

#[rstest]
#[case("tcp")]
#[case("tls")]
fn a_stream_transport_requires_the_clause(#[case] transport: &'static str) {
    let missing = STREAMED.check(
        COLLECTOR,
        EmitterPublishingModeKind::NoAck,
        None,
        &protocol(transport),
    );
    assert_eq!(
        missing,
        Err(LostInFlightRefusal::MissingOver {
            key: "protocol",
            value: transport.to_string(),
        })
    );
    for action in LostInFlightAction::ALL {
        assert_eq!(
            STREAMED.check(
                COLLECTOR,
                EmitterPublishingModeKind::NoAck,
                Some(action),
                &protocol(transport)
            ),
            Ok(())
        );
    }
}

#[test]
fn a_datagram_transport_refuses_the_clause_and_needs_none() {
    assert_eq!(
        STREAMED.check(
            COLLECTOR,
            EmitterPublishingModeKind::NoAck,
            Some(LostInFlightAction::Resend),
            &protocol("udp"),
        ),
        Err(LostInFlightRefusal::RefusedOver {
            key: "protocol",
            value: "udp".to_string(),
        })
    );
    assert_eq!(
        STREAMED.check(
            COLLECTOR,
            EmitterPublishingModeKind::NoAck,
            None,
            &protocol("udp")
        ),
        Ok(())
    );
}

#[test]
fn a_transport_the_client_does_not_write_literally_is_left_to_its_rendered_value() {
    for written in [None, Some(LostInFlightAction::Fail)] {
        assert_eq!(
            STREAMED.check(
                COLLECTOR,
                EmitterPublishingModeKind::NoAck,
                written,
                &unwritten
            ),
            Ok(())
        );
    }
}

#[test]
fn a_mode_without_partial_transfers_refuses_the_clause_and_needs_none() {
    assert_eq!(
        STREAMED.check(
            COLLECTOR,
            EmitterPublishingModeKind::BrokerAck,
            Some(LostInFlightAction::AssumeDelivered),
            &protocol("tcp"),
        ),
        Err(LostInFlightRefusal::Mode {
            entity: COLLECTOR,
            mode: EmitterPublishingModeKind::BrokerAck,
        })
    );
    assert_eq!(
        STREAMED.check(
            COLLECTOR,
            EmitterPublishingModeKind::BrokerAck,
            None,
            &protocol("tcp")
        ),
        Ok(())
    );
}

#[test]
fn every_transport_requires_the_clause_where_the_entity_declares_any() {
    assert_eq!(
        ANY_TRANSPORT.check(
            COLLECTOR,
            EmitterPublishingModeKind::NoAck,
            None,
            &unwritten
        ),
        Err(LostInFlightRefusal::Missing {
            entity: COLLECTOR,
            mode: EmitterPublishingModeKind::NoAck,
        })
    );
    assert_eq!(
        ANY_TRANSPORT.check(
            COLLECTOR,
            EmitterPublishingModeKind::NoAck,
            Some(LostInFlightAction::Resend),
            &unwritten,
        ),
        Ok(())
    );
}

#[test]
fn a_core_nats_write_requires_an_action_while_a_stream_refuses_one() {
    let subject = crate::EmitterEntityCapabilities::of(NATS_SUBJECT).lost_in_flight;
    assert_eq!(
        subject.check(
            NATS_SUBJECT,
            EmitterPublishingModeKind::NoAck,
            None,
            &unwritten,
        ),
        Err(LostInFlightRefusal::Missing {
            entity: NATS_SUBJECT,
            mode: EmitterPublishingModeKind::NoAck,
        })
    );
    for action in LostInFlightAction::ALL {
        assert_eq!(
            subject.check(
                NATS_SUBJECT,
                EmitterPublishingModeKind::NoAck,
                Some(action),
                &unwritten,
            ),
            Ok(())
        );
    }
    assert_eq!(
        crate::EmitterEntityCapabilities::of(NATS_STREAM)
            .lost_in_flight
            .refusal(NATS_STREAM, EmitterPublishingModeKind::BrokerAck,),
        Some(LostInFlightRefusal::Undeclared {
            entity: NATS_STREAM,
        })
    );
}

#[test]
fn an_entity_that_declares_no_partial_transfers_refuses_the_clause_everywhere() {
    let refused = LostInFlightDeclaration::Refused;
    assert_eq!(
        refused.check(
            TOPIC,
            EmitterPublishingModeKind::BrokerAck,
            Some(LostInFlightAction::Resend),
            &unwritten,
        ),
        Err(LostInFlightRefusal::Undeclared { entity: TOPIC })
    );
    assert_eq!(
        refused.check(
            TOPIC,
            EmitterPublishingModeKind::BrokerAck,
            None,
            &unwritten
        ),
        Ok(())
    );
    assert_eq!(
        refused.alteration_refusal(TOPIC),
        Some(LostInFlightRefusal::Undeclared { entity: TOPIC })
    );
    assert!(!refused.offered());
    assert!(!refused.offered_in(EmitterPublishingModeKind::NoAck));
}

#[test]
fn the_grammar_offers_the_clause_only_in_the_declared_modes() {
    assert!(STREAMED.offered());
    assert!(STREAMED.offered_in(EmitterPublishingModeKind::NoAck));
    assert!(!STREAMED.offered_in(EmitterPublishingModeKind::RequestAck));
    assert_eq!(
        STREAMED.refusal(COLLECTOR, EmitterPublishingModeKind::NoAck),
        None
    );
    assert_eq!(
        STREAMED.refusal(COLLECTOR, EmitterPublishingModeKind::RequestAck),
        Some(LostInFlightRefusal::Mode {
            entity: COLLECTOR,
            mode: EmitterPublishingModeKind::RequestAck,
        })
    );
    assert_eq!(STREAMED.alteration_refusal(COLLECTOR), None);
}

#[test]
fn every_refusal_names_the_clause_and_what_decides_it() {
    assert_eq!(
        LostInFlightRefusal::Undeclared { entity: TOPIC }.to_string(),
        "KAFKA TOPIC emitters take no ON LOST IN FLIGHT"
    );
    assert_eq!(
        LostInFlightRefusal::MissingOver {
            key: "protocol",
            value: "tcp".to_string(),
        }
        .to_string(),
        "a write over protocol 'tcp' can break after part of it was written, so the emitter must \
         write ON LOST IN FLIGHT RESEND, ASSUME DELIVERED or FAIL"
    );
    assert_eq!(
        LostInFlightRefusal::RefusedOver {
            key: "protocol",
            value: "udp".to_string(),
        }
        .to_string(),
        "a write over protocol 'udp' cannot break after part of it was written, so the emitter \
         takes no ON LOST IN FLIGHT"
    );
}

#[test]
fn each_action_has_its_keywords_its_label_and_its_place() {
    let spelled =
        LostInFlightAction::ALL.map(|action| (action.keywords(), action.label(), action.index()));
    assert_eq!(
        spelled,
        [
            ("RESEND", "resend", 0),
            ("ASSUME DELIVERED", "assume_delivered", 1),
            ("FAIL", "fail", 2),
        ]
    );
}

#[test]
fn a_streamed_transfer_describes_its_unit() {
    assert_eq!(
        TransferUnit::StreamedFrames.description(),
        "the frames of the current batch written on the broken connection, a partly written frame \
         included"
    );
    assert_eq!(
        TransferUnit::CoreNatsWriteRecords.description(),
        "the records one Core NATS write handed to its client before its connection changed or \
         its timeout_ms expired, with no completed flush"
    );
}

/// An entity whose transfers can break partway can be made to settle them by every action, and
/// its capability inventory names each one as its statement writes it; an entity that takes no
/// clause names none.
#[test]
fn every_action_is_a_runtime_capability_only_where_a_transfer_can_break_partway() {
    let lost = |kind: EmitterEntityKind| {
        let mut names = Vec::new();
        for capability in crate::EmitterEntityCapabilities::of(kind).runtime_capabilities(kind) {
            if let crate::RuntimeCapability::LostInFlight(_) = capability {
                names.push(capability.to_string());
            }
        }
        names
    };
    assert_eq!(
        lost(COLLECTOR),
        vec![
            "ON LOST IN FLIGHT RESEND".to_string(),
            "ON LOST IN FLIGHT ASSUME DELIVERED".to_string(),
            "ON LOST IN FLIGHT FAIL".to_string(),
        ]
    );
    assert_eq!(lost(NATS_SUBJECT), lost(COLLECTOR));
    assert!(lost(NATS_STREAM).is_empty());
    assert!(lost(TOPIC).is_empty());
}
