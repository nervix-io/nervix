//! The Sentry connector's vocabulary.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The Sentry client Model, the event emitter Model, and what it declares.
//!   Client declarations also own public configuration keys, types and confidentiality.
//! - **Depends on.** The shared emitter declarations and the names a body references.
//! - **Must not know.** The Sentry envelope protocol or how an event is submitted.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use super::{
    bounds::{DeadlineKey, DeclaredBounds, DeclaredWait, OmittedDeadline, WaitBound},
    configured_client::configured_client,
    entity_union::connector_emitters,
};
use crate::{
    ClientName, ConnectorKind, ConnectorOutcome, EmitterBatchLegality, EmitterBodyForm,
    EmitterClientReference, EmitterDeclaration, EmitterEntityBody, EmitterEntityCapabilities,
    EmitterReference, EmitterReferenceKind, ExternalCodeDeclaration, ExternalOutcomeDeclaration,
    ExternalResponseCode, OptionDeclaration, OptionForm, OptionPresence, OptionValue,
};

#[cfg(test)]
mod tests;

configured_client!(Sentry: unpooled, config CLIENT_CONFIG, CreateClientSentry => SentryConfigEntry);

/// The platform supplied only when both the codec and the statement omit it.
pub const SENTRY_DEFAULT_PLATFORM: &str = "other";

/// Sentry's decompressed event-body limit, excluding envelope headers and framing.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Sentry's event ingestion contract limits an event to 1 MB"
    )
)]
pub const SENTRY_MAX_EVENT_BYTES: usize = 1_000_000;

/// The current keys this connector reads, shared by validation, completion and inspection.
const CLIENT_CONFIG: crate::ClientConfigSchema = {
    use crate::{ClientConfigKey as K, ClientConfigSchema, ClientConfigValue as V};
    ClientConfigSchema::new(
        &[
            K::required("dsn", V::Url(&["http", "https"])).secret(),
            K::HTTP2_CONNECTION_WINDOW,
            K::HTTP2_STREAM_WINDOW,
            K::required("timeout_ms", V::Milliseconds),
            K::TLS_CA,
            K::TLS_CERT,
            K::TLS_KEY,
        ],
        &[],
        &[],
    )
};

/// The events of the Sentry project a client's configuration addresses.
///
/// Preparation preserves every supplied event field. An absent `event_id` is generated once per
/// prepared payload; an absent `timestamp` takes the batch's execution time; an absent `platform`
/// takes this entity's effective platform. Retries retain the complete prepared envelope.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct SentryEventEmitter {
    pub mode: SentryEventPublishingMode,
    pub client: ClientName,
    /// The literal platform clause, absent when the statement leaves it out. Serialized Models
    /// always carry this field, including an explicit null for an omitted clause.
    #[serde(deserialize_with = "Option::deserialize")]
    pub platform: Option<String>,
}

impl SentryEventEmitter {
    /// The platform a prepared event uses when its codec supplies none.
    pub fn platform(&self) -> &str {
        match &self.platform {
            Some(platform) => platform,
            None => SENTRY_DEFAULT_PLATFORM,
        }
    }
}

/// What the connector of a SENTRY EVENT holds and how long it waits.
const SENTRY_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[super::bounds::HTTP2_RESPONSE_WINDOW],
    waits: &[DeclaredWait {
        wait: "a request: name resolution, connection, TLS and the response headers",
        bound: WaitBound::Key {
            key: DeadlineKey::Timeout,
            omitted: OmittedDeadline::Required,
        },
    }],
    driver_limits: &["An event above 1,000,000 bytes is rejected."],
};

/// What the HTTP status Sentry answers an envelope with means for the event the envelope carries.
///
/// Sentry refuses an event for good with one of three statuses, and with three others the project
/// the client's `dsn` names or its key, which only an operator repairs. A status named nowhere here,
/// every `5xx` included, is transient.
pub const SENTRY_EVENT_STATUS_CODES: ExternalCodeDeclaration = ExternalCodeDeclaration {
    space: "HTTP status code",
    form: "three decimal digits",
    example: "400",
    outcomes: &[
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Number(400),
            outcome: ConnectorOutcome::RecordRejection,
        },
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Number(413),
            outcome: ConnectorOutcome::RecordRejection,
        },
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Number(422),
            outcome: ConnectorOutcome::RecordRejection,
        },
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Number(401),
            outcome: ConnectorOutcome::Misconfiguration,
        },
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Number(403),
            outcome: ConnectorOutcome::Misconfiguration,
        },
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Number(404),
            outcome: ConnectorOutcome::Misconfiguration,
        },
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Number(429),
            outcome: ConnectorOutcome::Transient,
        },
    ],
};

impl EmitterDeclaration for SentryEventEmitter {
    /// A Sentry envelope carries at most one `event` item, so a batch is one event, and only the
    /// codec's batch transformation can say where in that event the members go.
    const CAPABILITIES: EmitterEntityCapabilities = EmitterEntityCapabilities {
        events: crate::DeclaredEvents::NONE,
        instancing: crate::EmitterInstancingCapability::Instances,
        headers: None,
        reference: EmitterReferenceKind::Client(ConnectorKind::Sentry),
        body: EmitterBodyForm::Codec,
        payload: super::EmitterPayloadFormat::Codec,
        batch: EmitterBatchLegality::Optional { maximum: None },
        requires_batch_transformation: true,
        publishing_modes: SentryEventPublishingMode::KINDS,
        lost_in_flight: crate::LostInFlightDeclaration::Refused,
        locator: None,
        options: &[OptionDeclaration {
            keywords: "PLATFORM",
            presence: OptionPresence::Optional {
                default: Some(SENTRY_DEFAULT_PLATFORM),
            },
            form: OptionForm::Value {
                value: OptionValue::Text,
                example: "PLATFORM 'python'",
            },
        }],
        envelope: &[],
        properties: &[],
        external_code: Some(SENTRY_EVENT_STATUS_CODES),
        bounds: SENTRY_BOUNDS,
    };
}

impl EmitterEntityBody for SentryEventEmitter {
    fn reference(&self) -> EmitterReference<'_> {
        EmitterReference::Client(EmitterClientReference {
            client: &self.client,
            connector: ConnectorKind::Sentry,
        })
    }

    fn client_mut(&mut self) -> Option<&mut ClientName> {
        Some(&mut self.client)
    }
}

/// One change an `ALTER SENTRY EVENT EMITTER` writes to the body of the emitter it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum SentryEventEmitterChange {
    /// `SET PLATFORM '<platform>'`.
    Platform(String),
    /// `DROP PLATFORM`: the emitter names no platform.
    DropPlatform,
    /// `SET MODE <mode>`.
    Mode(SentryEventPublishingMode),
}

impl crate::EmitterEntityChange for SentryEventEmitterChange {
    type Entity = SentryEventEmitter;

    fn apply_to(
        &self,
        entity: &mut SentryEventEmitter,
    ) -> error_stack::Result<(), crate::AlterEmitterError> {
        match self {
            Self::Platform(platform) => entity.platform = Some(platform.clone()),
            Self::DropPlatform => {
                if entity.platform.take().is_none() {
                    return Err(error_stack::Report::new(
                        crate::AlterEmitterError::OptionNotWritten {
                            entity: <SentryEventEmitter as crate::EmitterEntityModel>::KIND,
                            option: "PLATFORM",
                        },
                    ));
                }
            }
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Platform(platform) => format!("SET PLATFORM {}", crate::string_literal(platform)),
            Self::DropPlatform => "DROP PLATFORM".to_owned(),
            Self::Mode(mode) => format!("SET MODE {}", mode.publishing().to_canonical_plexus()),
        };
        Ok(text)
    }
}

connector_emitters! {
    connector Sentry = "SENTRY";
    /// What a Sentry emitter writes.
    pub enum SentryEmitter;
    /// A publishing-policy change for one of this connector's emitter entities.
    pub enum SentryEventEmitterMode;
    /// One change to the body of one of this connector's emitter entities.
    pub enum SentryEmitterChange;
    /// The entities a Sentry emitter writes.
    pub enum SentryEmitterEntity {
        Event(SentryEventEmitter, SentryEventPublishingMode, SentryEventEmitterChange) = "EVENT";
    }
}

super::publishing::emitter_modes! {
    pub enum SentryEventPublishingMode {
        Ack { retry_policy: crate::EmitterRetryPolicy } => RequestAck,
    }
}
