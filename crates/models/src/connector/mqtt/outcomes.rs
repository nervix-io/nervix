//! The MQTT topic entities' broker outcomes.
//!
//! Layer: vocabulary.
//! - **Owns.** The outcomes of MQTT connection, subscription and publication answers.
//! - **Depends on.** The shared connector outcome declaration.
//! - **Must not know.** The MQTT driver, session state or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use crate::{
    ConnectorOutcome, ExternalCodeDeclaration, ExternalOutcomeDeclaration, ExternalResponseCode,
};

/// A CONNACK refusal whose meaning both MQTT topic entities declare.
#[derive(Clone, Copy)]
pub enum MqttConnectRefusal {
    ProtocolError,
    UnsupportedProtocolVersion,
    ClientIdentifierNotValid,
    BadUserNamePassword,
    NotAuthorized,
    ServerUnavailable,
    ServerBusy,
    Banned,
    BadAuthenticationMethod,
    QuotaExceeded,
    ConnectionRateExceeded,
}

impl MqttConnectRefusal {
    const fn declaration(self) -> ExternalOutcomeDeclaration {
        use ConnectorOutcome::{Misconfiguration, Transient};
        let (code, outcome) = match self {
            Self::ProtocolError => ("CONNACK ProtocolError", Misconfiguration),
            Self::UnsupportedProtocolVersion => {
                ("CONNACK UnsupportedProtocolVersion", Misconfiguration)
            }
            Self::ClientIdentifierNotValid => {
                ("CONNACK ClientIdentifierNotValid", Misconfiguration)
            }
            Self::BadUserNamePassword => ("CONNACK BadUserNamePassword", Misconfiguration),
            Self::NotAuthorized => ("CONNACK NotAuthorized", Misconfiguration),
            Self::ServerUnavailable => ("CONNACK ServerUnavailable", Transient),
            Self::ServerBusy => ("CONNACK ServerBusy", Transient),
            Self::Banned => ("CONNACK Banned", Misconfiguration),
            Self::BadAuthenticationMethod => ("CONNACK BadAuthenticationMethod", Misconfiguration),
            Self::QuotaExceeded => ("CONNACK QuotaExceeded", Transient),
            Self::ConnectionRateExceeded => ("CONNACK ConnectionRateExceeded", Transient),
        };
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Code(code),
            outcome,
        }
    }

    pub const fn outcome(self) -> ConnectorOutcome {
        self.declaration().outcome
    }
}

macro_rules! mqtt_outcomes {
    ($($entity_answer:expr),* $(,)?) => {
        &[
            MqttConnectRefusal::ProtocolError.declaration(),
            MqttConnectRefusal::UnsupportedProtocolVersion.declaration(),
            MqttConnectRefusal::ClientIdentifierNotValid.declaration(),
            MqttConnectRefusal::BadUserNamePassword.declaration(),
            MqttConnectRefusal::NotAuthorized.declaration(),
            MqttConnectRefusal::ServerUnavailable.declaration(),
            MqttConnectRefusal::ServerBusy.declaration(),
            MqttConnectRefusal::Banned.declaration(),
            MqttConnectRefusal::BadAuthenticationMethod.declaration(),
            MqttConnectRefusal::QuotaExceeded.declaration(),
            MqttConnectRefusal::ConnectionRateExceeded.declaration(),
            $($entity_answer,)*
        ]
    };
}

/// MQTT ingestors always use a shared subscription, so this advertised capability matters even
/// when the broker retained an earlier session.
pub const MQTT_SHARED_SUBSCRIPTIONS_UNAVAILABLE: ExternalOutcomeDeclaration =
    ExternalOutcomeDeclaration {
        answer: ExternalResponseCode::Code("CONNACK shared subscriptions unavailable"),
        outcome: ConnectorOutcome::Misconfiguration,
    };

const fn reason_code(number: u32, outcome: ConnectorOutcome) -> ExternalOutcomeDeclaration {
    ExternalOutcomeDeclaration {
        answer: ExternalResponseCode::Number(number),
        outcome,
    }
}

pub(super) const INGESTOR_OUTCOMES: &[ExternalOutcomeDeclaration] = mqtt_outcomes![
    MQTT_SHARED_SUBSCRIPTIONS_UNAVAILABLE,
    // SUBACK: Not authorized, Quota exceeded and Shared subscriptions not supported.
    reason_code(135, ConnectorOutcome::Misconfiguration),
    reason_code(151, ConnectorOutcome::Transient),
    reason_code(158, ConnectorOutcome::Misconfiguration),
];

/// A broker's publish reason code is the decimal value of the byte carried by its answer.
/// Unlisted failed operations are transient, including failures that carry no broker reason.
pub const MQTT_EMITTER_REASON_CODES: ExternalCodeDeclaration = ExternalCodeDeclaration {
    space: "MQTT 5 reason code",
    form: "a decimal number, the reason code byte of the broker's PUBACK, PUBREC or PUBCOMP",
    example: "135",
    outcomes: mqtt_outcomes![
        // PUBACK and PUBREC: Not authorized, Topic name invalid, Quota exceeded, Payload format invalid.
        reason_code(135, ConnectorOutcome::Misconfiguration),
        reason_code(144, ConnectorOutcome::RecordRejection),
        reason_code(151, ConnectorOutcome::Transient),
        reason_code(153, ConnectorOutcome::RecordRejection),
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Code("SessionReset"),
            outcome: ConnectorOutcome::Transient,
        },
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Code("RequestChannelFull"),
            outcome: ConnectorOutcome::Transient,
        },
    ],
};
