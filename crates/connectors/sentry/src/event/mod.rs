//! Sentry emitter connector.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The Sentry DSN and envelope endpoint, envelope encoding with its event defaults,
//!   one event identity per prepared payload, per-record response classification, and the wait a
//!   rate-limited project's `X-Sentry-Rate-Limits` asks for.
//! - **Depends on.** The connector contract, its back-off hint and one reading of `Retry-After`
//!   included, vocabulary values, `error-stack`, Tokio, `reqwest` and `sentry-types`.
//! - **Must not know.** Runtime batches, relays, branches, schedules, registry state, or another
//!   connector implementation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "the host supplies a validated connector plan")
)]
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        dns,
        tls_policy,
        reason = "the Sentry event emitter dials through its node's resolver under the node's \
                  outward TLS policy"
    )
)]

use std::time::Duration;

use async_trait::async_trait;
use error_stack::{Report, ResultExt as _};
use nervix_connector::{
    BackoffHint, BackoffHintSource, EmitterFinish, EmitterFinishResult, EmitterHost,
    EmitterLifecycle, EmitterOpenError, EmitterRecord, EmitterRecordId, EmitterStartResult,
    EmitterWriteError, HttpClientConfig, OfflineClientConfigError, PerRecordOutcome, RecordEmitter,
    client_config_value, physical_time::actual_utc_now,
};
use nervix_models::{
    ClientConfigEntry, ConnectorKind, ExternalErrorCode, MessageErrorOperation, RaisedMessageError,
    RejectedErrorClass, Timestamp,
};
use nervix_primitives::time::Instant;
use reqwest::{
    Client as HttpClient, StatusCode,
    header::{CONTENT_TYPE, HeaderMap, HeaderValue},
};
use sentry_types::{Dsn, protocol::v7::Event};
use thiserror::Error;

const SENTRY: &str = "sentry";
/// The client setting that names the project.
const DSN: &str = "dsn";
const SENTRY_AUTH_HEADER: &str = "x-sentry-auth";
const SENTRY_ENVELOPE_CONTENT_TYPE: &str = "application/x-sentry-envelope";
const SENTRY_CLIENT_AGENT: &str = concat!("nervix/", env!("CARGO_PKG_VERSION"));
const SENTRY_RATE_LIMITS_HEADER: &str = "x-sentry-rate-limits";

/// What one Sentry emitter opens with: the project its client's `dsn` names, the platform its
/// events take when they carry none of their own, and the client's other settings, which its HTTP
/// client is built from.
///
/// The node resolver its client dials through and the outward TLS policy its handshakes take
/// reach the emitter through its host handle.
pub struct SentryEventEmitterConfig {
    /// The project, read by Sentry's own parser. Its text holds the DSN's keys, so the plan has no
    /// `Debug` and nothing prints it.
    dsn: Dsn,
    /// The plan's resolved platform, used only when the encoded event omits its own.
    platform: String,
    /// The client's settings without its `dsn`, in the order the client gives them.
    settings: Vec<ClientConfigEntry>,
}

impl SentryEventEmitterConfig {
    /// Converts a client's rendered settings and the platform its events take to the plan the
    /// emitter opens with.
    ///
    /// Settings without a `dsn` that names a Sentry project are a configuration the emitter can
    /// never open with, so they are refused. The refusal keeps the parser's cause and never the
    /// DSN's value.
    pub fn from_rendered_config(
        mut settings: Vec<ClientConfigEntry>,
        platform: String,
    ) -> EmitterStartResult<Self> {
        let dsn = Self::dsn_of(&settings)
            .change_context(EmitterOpenError::InvalidConfiguration { connector: SENTRY })?;
        settings.retain(|entry| !entry.key.eq_ignore_ascii_case(DSN));
        Ok(Self {
            dsn,
            platform,
            settings,
        })
    }

    /// The project the client's settings name.
    pub fn dsn(&self) -> &Dsn {
        &self.dsn
    }

    /// The platform an event takes when it carries none of its own.
    pub fn platform(&self) -> &str {
        &self.platform
    }

    /// The client's settings without its `dsn`, in the order the client gives them.
    pub fn settings(&self) -> &[ClientConfigEntry] {
        &self.settings
    }

    /// The project `settings` name, read by Sentry's own parser.
    fn dsn_of(
        settings: &[ClientConfigEntry],
    ) -> error_stack::Result<Dsn, OfflineClientConfigError> {
        let dsn = client_config_value(settings, DSN, ConnectorKind::Sentry.keyword())
            .change_context(OfflineClientConfigError::key(DSN))?;
        dsn.parse::<Dsn>()
            .change_context(OfflineClientConfigError::key(DSN))
    }
}

pub struct SentryEventEmitter {
    client: HttpClient,
    envelope_url: url::Url,
    auth: HeaderValue,
    platform: String,
}

/// Validate the complete DSN with the event driver's parser without connecting or resolving a host.
/// The public refusal names the key; the driver's typed cause remains in the internal report.
pub fn validate_client_configuration(
    config: &[ClientConfigEntry],
) -> error_stack::Result<(), OfflineClientConfigError> {
    SentryEventEmitterConfig::dsn_of(config).map(|_| ())
}

/// Why one record's payload is not a Sentry event this emitter can send.
#[derive(Debug, Error)]
enum SentryEventError {
    #[error("Sentry codec payload is not a valid event JSON object")]
    EventJson {
        #[source]
        source: serde_json::Error,
    },
    #[error("Sentry codec payload is not a valid event")]
    Event {
        #[source]
        source: serde_json::Error,
    },
    #[error("failed to serialize Sentry event")]
    SerializeEvent {
        #[source]
        source: serde_json::Error,
    },
    #[error("encoded Sentry event is {size} bytes; maximum is {maximum}")]
    OversizedEvent { size: usize, maximum: usize },
    #[error("failed to serialize Sentry envelope header")]
    SerializeEnvelopeHeader {
        #[source]
        source: serde_json::Error,
    },
    #[error("failed to serialize Sentry envelope item header")]
    SerializeItemHeader {
        #[source]
        source: serde_json::Error,
    },
}

impl SentryEventError {
    /// The class of the rejection of an event this refuses before it is sent: an event over
    /// Sentry's size limit is over the destination's limit, an event Sentry cannot read is a value
    /// it cannot hold, and an envelope that cannot be written is a row that could not be encoded.
    fn class(&self) -> RejectedErrorClass {
        match self {
            Self::OversizedEvent { .. } => RejectedErrorClass::DestinationLimit,
            Self::EventJson { .. } | Self::Event { .. } => RejectedErrorClass::Validation,
            Self::SerializeEvent { .. }
            | Self::SerializeEnvelopeHeader { .. }
            | Self::SerializeItemHeader { .. } => RejectedErrorClass::Codec,
        }
    }
}

impl SentryEventEmitter {
    fn prepare(plan: SentryEventEmitterConfig, host: EmitterHost) -> EmitterStartResult<Self> {
        // A node without its resolver cannot open the emitter at all, so that is reported before
        // anything its client's settings say. The project they name was read when the plan was
        // converted.
        let dns = host
            .dns()
            .change_context(EmitterOpenError::Initialize { connector: SENTRY })?;
        let tls_policy = host.tls_policy();
        let client = {
            let mapping_input =
                HttpClientConfig::new(&plan.settings, "Sentry", &dns, &tls_policy).build();
            match mapping_input {
                Ok(mapped_value) => Ok(mapped_value),
                Err(error) => Err({
                    let message = error.current_context().to_string();
                    error
                        .change_context(EmitterOpenError::InvalidConfiguration {
                            connector: SENTRY,
                        })
                        .attach_printable(message)
                }),
            }
        }?;
        let envelope_url = plan.dsn.envelope_api_url();
        let auth = HeaderValue::from_str(&plan.dsn.to_auth(Some(SENTRY_CLIENT_AGENT)).to_string())
            .map_err(|error| {
                Self::config_error(format!("invalid Sentry authentication header: {error}"))
            })?;
        Ok(Self {
            client,
            envelope_url,
            auth,
            platform: plan.platform,
        })
    }

    fn config_error(error: impl std::fmt::Display) -> Report<EmitterOpenError> {
        Report::new(EmitterOpenError::InvalidConfiguration { connector: SENTRY })
            .attach_printable(error.to_string())
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "formats the typed external Sentry driver failure; no \
                                   internal runtime ownership is inferred")
    )]
    fn publish_error(error: impl std::fmt::Display) -> Report<EmitterWriteError> {
        Report::new(EmitterWriteError::Publish { connector: SENTRY })
            .attach_printable(error.to_string())
    }

    /// The status Sentry answered an envelope with, as `error.external_code` holds it: its three
    /// decimal digits, such as `400`.
    fn status_code(status: StatusCode) -> Option<ExternalErrorCode> {
        ExternalErrorCode::new(status.as_str())
    }

    fn is_record_status(status: StatusCode) -> bool {
        matches!(
            status,
            StatusCode::BAD_REQUEST
                | StatusCode::PAYLOAD_TOO_LARGE
                | StatusCode::UNPROCESSABLE_ENTITY
        )
    }

    /// The back-off hint a failing answer states: the one valid `Retry-After` it carries, measured
    /// from its arrival at `received_at`, or the longest wait its `X-Sentry-Rate-Limits` quotas
    /// name, whichever asks for longer.
    fn backoff_hint(headers: &HeaderMap, received_at: Timestamp) -> Option<BackoffHint> {
        let retry_after = BackoffHint::retry_after(headers, received_at);
        let rate_limits = match Self::rate_limits_delay(
            headers
                .get(SENTRY_RATE_LIMITS_HEADER)
                .and_then(|value| value.to_str().ok()),
        ) {
            Some(delay) => BackoffHint::new(delay, BackoffHintSource::SentryRateLimits),
            None => None,
        };
        match (retry_after, rate_limits) {
            (Some(retry_after), Some(rate_limits)) if rate_limits.delay() > retry_after.delay() => {
                Some(rate_limits)
            }
            (Some(retry_after), _) => Some(retry_after),
            (None, rate_limits) => rate_limits,
        }
    }

    /// The longest wait the quotas of an `X-Sentry-Rate-Limits` value name.
    fn rate_limits_delay(sentry_rate_limits: Option<&str>) -> Option<Duration> {
        let value = sentry_rate_limits?;
        let mut longest: Option<Duration> = None;
        for quota in value.split(',') {
            let Some(seconds) = quota.trim().split(':').next() else {
                continue;
            };
            let Ok(seconds) = seconds.trim().parse::<f64>() else {
                continue;
            };
            if !seconds.is_finite() || seconds < 0.0 {
                continue;
            }
            let Ok(delay) = Duration::try_from_secs_f64(seconds) else {
                continue;
            };
            longest = Some(match longest {
                Some(current) => current.max(delay),
                None => delay,
            });
        }
        longest
    }

    fn encode_envelope(
        payload: &[u8],
        occurred_at: Timestamp,
        platform: &str,
    ) -> Result<Vec<u8>, Report<SentryEventError>> {
        let mut event =
            serde_json::from_slice::<serde_json::Map<String, serde_json::Value>>(payload)
                .map_err(|source| Report::new(SentryEventError::EventJson { source }))?;
        let parsed =
            serde_json::from_value::<Event<'static>>(serde_json::Value::Object(event.clone()))
                .map_err(|source| Report::new(SentryEventError::Event { source }))?;
        let event_id = event
            .entry("event_id".to_string())
            .or_insert_with(|| serde_json::Value::String(parsed.event_id.simple().to_string()))
            .clone();
        event
            .entry("platform".to_string())
            .or_insert_with(|| serde_json::Value::String(platform.to_owned()));
        if !event.contains_key("timestamp") {
            event.insert(
                "timestamp".to_string(),
                serde_json::Value::String(occurred_at.as_datetime().to_rfc3339()),
            );
        }

        let event = serde_json::to_vec(&event)
            .map_err(|source| Report::new(SentryEventError::SerializeEvent { source }))?;
        if event.len() > nervix_models::SENTRY_MAX_EVENT_BYTES {
            return Err(Report::new(SentryEventError::OversizedEvent {
                size: event.len(),
                maximum: nervix_models::SENTRY_MAX_EVENT_BYTES,
            }));
        }
        let envelope_header = serde_json::json!({ "event_id": event_id });
        let item_header = serde_json::json!({
            "type": "event",
            "length": event.len(),
            "content_type": "application/json",
        });
        let mut envelope = serde_json::to_vec(&envelope_header)
            .map_err(|source| Report::new(SentryEventError::SerializeEnvelopeHeader { source }))?;
        envelope.push(b'\n');
        serde_json::to_writer(&mut envelope, &item_header)
            .map_err(|source| Report::new(SentryEventError::SerializeItemHeader { source }))?;
        envelope.push(b'\n');
        envelope.extend_from_slice(&event);
        envelope.push(b'\n');
        Ok(envelope)
    }

    fn envelope_request(&self, payload: Vec<u8>) -> reqwest::RequestBuilder {
        self.client
            .post(self.envelope_url.clone())
            .header(SENTRY_AUTH_HEADER, self.auth.clone())
            .header(CONTENT_TYPE, SENTRY_ENVELOPE_CONTENT_TYPE)
            .body(payload)
    }
}

impl SentryEventEmitter {
    pub const KIND: nervix_models::EmitterEntityKind =
        nervix_models::EmitterEntityKind::Sentry(nervix_models::SentryEmitterEntity::Event);
}

#[async_trait]
impl EmitterLifecycle for SentryEventEmitter {
    fn kind(&self) -> nervix_models::EmitterEntityKind {
        Self::KIND
    }

    /// Each envelope is answered before the publish returns, so the client holds nothing.
    async fn finish(&mut self, _deadline: Instant) -> EmitterFinishResult {
        Ok(EmitterFinish::NothingHeld)
    }
}

#[async_trait]
impl RecordEmitter for SentryEventEmitter {
    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            outcome,
            reason = "projects the complete Sentry preparation report into its message rejection"
        )
    )]
    fn prepare_payload(
        &mut self,
        payload: Vec<u8>,
        occurred_at: Timestamp,
    ) -> Result<Vec<u8>, RaisedMessageError<RejectedErrorClass>> {
        // An event Sentry's envelope contract can never carry (an event JSON it cannot read, an id
        // or timestamp it does not accept, an event over its size limit) is refused for good before
        // it is sent, as Sentry would refuse it.
        Self::encode_envelope(&payload, occurred_at, &self.platform).map_err(|error| {
            RaisedMessageError {
                reference: uuid::Uuid::now_v7(),
                class: error.current_context().class(),
                message: format!("{error:#}"),
                operation: MessageErrorOperation::Publish,
                operation_index: None,
                fields: Default::default(),
                occurred_at,
                external_code: None,
            }
        })
    }

    async fn publish(&mut self, records: Vec<EmitterRecord>) -> PerRecordOutcome<EmitterRecordId> {
        let mut outcome = PerRecordOutcome::with_capacity(records.len());
        for mut record in records {
            nervix_primitives::task::consume_budget().await;
            let request = self
                .envelope_request(std::mem::take(&mut record.payload))
                .send();
            let response = match request.await {
                Ok(response) => response,
                Err(error) => {
                    outcome.fail(Self::publish_error(format!(
                        "Sentry envelope request failed: {error}"
                    )));
                    return outcome;
                }
            };
            let status = response.status();
            if status.is_success() {
                outcome.deliver(record.id);
                continue;
            }
            if Self::is_record_status(status) {
                let message = format!("Sentry rejected the event with HTTP status {status}");
                let code = Self::status_code(status);
                outcome.reject(if status == StatusCode::PAYLOAD_TOO_LARGE {
                    record.over_destination_limit(message, code)
                } else {
                    record.rejected(message, code)
                });
                continue;
            }
            let backoff_hint = Self::backoff_hint(response.headers(), actual_utc_now());
            // The status stays with the failure, so an event the emitter gives up on names it as
            // `error.external_code`.
            let mut error = Self::publish_error(format!(
                "Sentry envelope request returned HTTP status {status}"
            ));
            if let Some(code) = Self::status_code(status) {
                error = error.attach(code);
            }
            outcome.fail(match backoff_hint {
                Some(hint) => error.attach(hint),
                None => error,
            });
            return outcome;
        }
        outcome
    }
}

impl nervix_connector::EmitterConnector for SentryEventEmitter {
    const KIND: nervix_models::EmitterEntityKind = Self::KIND;
    type Plan = SentryEventEmitterConfig;
    async fn open(plan: Self::Plan, host: EmitterHost) -> EmitterStartResult<Self> {
        Self::prepare(plan, host)
    }
}

#[cfg(test)]
mod envelope_properties;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;

    const PLATFORM: &str = nervix_models::SENTRY_DEFAULT_PLATFORM;

    #[test]
    fn dsn_validation_is_offline_and_preserves_the_typed_key_refusal() {
        let config = |value: &str| {
            [ClientConfigEntry {
                key: "dsn".to_owned(),
                value: value.to_owned(),
            }]
        };
        for value in [
            "https://key@sentry.invalid/prefix/42",
            "https://key@sentry.invalid/project",
        ] {
            assert!(validate_client_configuration(&config(value)).is_ok());
        }
        for value in [
            "https://private-key@sentry.invalid/",
            "https://sentry.invalid/42",
            "ftp://private-key@sentry.invalid/42",
        ] {
            let Err(error) = validate_client_configuration(&config(value)) else {
                panic!("the event driver must refuse {value}");
            };
            assert!(error.contains::<sentry_types::ParseDsnError>());
            assert!(matches!(
                error.current_context(),
                OfflineClientConfigError::InvalidKey { key } if key == "dsn"
            ));
            assert_eq!(error.to_string(), "invalid client config key 'dsn'");
        }
    }

    #[test]
    fn envelope_preserves_event_fields_and_adds_protocol_defaults() {
        let occurred_at = Timestamp::from_unix_nanos(946_684_800_000_000_000);
        let envelope = SentryEventEmitter::encode_envelope(
            br#"{"message":"failed","environment":"test","future":{"nested":true}}"#,
            occurred_at,
            PLATFORM,
        )
        .expect("event should encode");
        let mut lines = envelope.split(|byte| *byte == b'\n');
        let header: serde_json::Value =
            serde_json::from_slice(lines.next().expect("envelope header")).expect("valid header");
        let item_header: serde_json::Value =
            serde_json::from_slice(lines.next().expect("item header")).expect("valid item header");
        let event_bytes = lines.next().expect("event payload");
        let event: serde_json::Value = serde_json::from_slice(event_bytes).expect("valid event");

        assert_eq!(header["event_id"], event["event_id"]);
        assert_eq!(item_header["type"], "event");
        assert_eq!(item_header["length"], event_bytes.len());
        assert_eq!(event["platform"], "other");
        assert_eq!(event["timestamp"], occurred_at.as_datetime().to_rfc3339());
        assert_eq!(event["future"]["nested"], true);
    }

    #[test]
    fn envelope_preserves_an_explicit_event_timestamp() {
        let envelope = SentryEventEmitter::encode_envelope(
            br#"{"message":"failed","timestamp":"2010-05-06T07:08:09Z"}"#,
            Timestamp::from_unix_nanos(946_684_800_000_000_000),
            PLATFORM,
        )
        .expect("event should encode");
        let event_bytes = envelope
            .split(|byte| *byte == b'\n')
            .nth(2)
            .expect("envelope must contain an event payload");
        let event: serde_json::Value =
            serde_json::from_slice(event_bytes).expect("event payload must be JSON");

        assert_eq!(event["timestamp"], "2010-05-06T07:08:09Z");
    }

    #[test]
    fn envelope_keeps_every_digit_of_an_event_number() {
        let envelope = SentryEventEmitter::encode_envelope(
            br#"{"message":"failed","extra":{"reading":1.4000000000000001}}"#,
            Timestamp::from_unix_nanos(946_684_800_000_000_000),
            PLATFORM,
        )
        .expect("event should encode");
        let event_bytes = envelope
            .split(|byte| *byte == b'\n')
            .nth(2)
            .expect("envelope must contain an event payload");
        let event = std::str::from_utf8(event_bytes).expect("event payload must be UTF-8");

        assert!(
            event.contains(r#""reading":1.4000000000000001"#),
            "the event keeps its number: {event}"
        );
    }

    #[test]
    fn a_payload_that_is_not_an_event_names_its_parser_error_once() {
        let occurred_at = Timestamp::from_unix_nanos(946_684_800_000_000_000);
        let not_json = SentryEventEmitter::encode_envelope(b"not json", occurred_at, PLATFORM)
            .expect_err("text that is not JSON is not an event");
        let json_cause =
            serde_json::from_slice::<serde_json::Map<String, serde_json::Value>>(b"not json")
                .expect_err("text that is not JSON does not parse");
        let wrong_level =
            SentryEventEmitter::encode_envelope(br#"{"level":5}"#, occurred_at, PLATFORM)
                .expect_err("a numeric level is not a Sentry level");
        let event_cause = serde_json::from_value::<Event<'static>>(serde_json::json!({"level": 5}))
            .expect_err("a numeric level does not read as an event");

        assert_eq!(
            format!("{not_json:#}"),
            format!("Sentry codec payload is not a valid event JSON object: {json_cause}")
        );
        assert_eq!(
            format!("{wrong_level:#}"),
            format!("Sentry codec payload is not a valid event: {event_cause}")
        );
    }

    #[test]
    fn envelope_rejects_an_event_above_sentrys_decompressed_limit() {
        let payload = format!(
            r#"{{"message":"{}"}}"#,
            "x".repeat(nervix_models::SENTRY_MAX_EVENT_BYTES)
        );
        let result = SentryEventEmitter::encode_envelope(
            payload.as_bytes(),
            Timestamp::from_unix_nanos(946_684_800_000_000_000),
            PLATFORM,
        );
        let Err(refusal) = result else {
            panic!("an oversized event must be rejected locally");
        };
        assert!(matches!(
            refusal.current_context(),
            SentryEventError::OversizedEvent { maximum, .. }
                if *maximum == nervix_models::SENTRY_MAX_EVENT_BYTES
        ));
        assert_eq!(
            refusal.current_context().class(),
            RejectedErrorClass::DestinationLimit,
            "an event above Sentry's limit is over the destination's limit"
        );
    }

    /// An event Sentry cannot read is a value it cannot hold, an envelope that cannot be written
    /// is a row that could not be encoded, and an event over Sentry's limit is over the
    /// destination's limit.
    #[test]
    fn each_preparation_refusal_names_the_class_of_its_rejection() {
        let Err(json) = serde_json::from_slice::<serde_json::Value>(b"not json") else {
            panic!("the fixture is not JSON");
        };
        let Err(event) =
            serde_json::from_value::<Event<'static>>(serde_json::json!({ "level": 7 }))
        else {
            panic!("a numeric level is not a Sentry event level");
        };
        let Err(serialize) = serde_json::from_slice::<serde_json::Value>(b"{") else {
            panic!("the fixture is not complete JSON");
        };
        assert_eq!(
            SentryEventError::EventJson { source: json }.class(),
            RejectedErrorClass::Validation
        );
        assert_eq!(
            SentryEventError::Event { source: event }.class(),
            RejectedErrorClass::Validation
        );
        assert_eq!(
            SentryEventError::SerializeEvent { source: serialize }.class(),
            RejectedErrorClass::Codec
        );
        assert_eq!(
            SentryEventError::OversizedEvent {
                size: 2,
                maximum: 1,
            }
            .class(),
            RejectedErrorClass::DestinationLimit
        );
    }

    #[test]
    fn classifies_only_definitive_client_responses_as_record_errors() {
        for status in [
            StatusCode::BAD_REQUEST,
            StatusCode::PAYLOAD_TOO_LARGE,
            StatusCode::UNPROCESSABLE_ENTITY,
        ] {
            assert!(SentryEventEmitter::is_record_status(status));
        }
        for (status, code) in [
            (StatusCode::BAD_REQUEST, "400"),
            (StatusCode::PAYLOAD_TOO_LARGE, "413"),
            (StatusCode::UNPROCESSABLE_ENTITY, "422"),
            (StatusCode::TOO_MANY_REQUESTS, "429"),
        ] {
            assert_eq!(
                SentryEventEmitter::status_code(status),
                ExternalErrorCode::new(code),
                "a status is its bare three digits, without its reason phrase"
            );
        }
        for status in [
            StatusCode::UNAUTHORIZED,
            StatusCode::FORBIDDEN,
            StatusCode::NOT_FOUND,
            StatusCode::REQUEST_TIMEOUT,
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::SERVICE_UNAVAILABLE,
        ] {
            assert!(!SentryEventEmitter::is_record_status(status));
        }
    }

    #[test]
    fn a_failing_answer_states_the_longer_of_its_retry_after_and_its_rate_limits() {
        let received_at = Timestamp::from_unix_nanos(1_785_931_200_000_000_000);
        let mut headers = HeaderMap::new();
        headers.insert(reqwest::header::RETRY_AFTER, HeaderValue::from_static("15"));
        headers.insert(
            SENTRY_RATE_LIMITS_HEADER,
            HeaderValue::from_static("60:error;transaction:organization:quota, 30::project"),
        );
        let hint = SentryEventEmitter::backoff_hint(&headers, received_at)
            .expect("the answer states two waits");
        assert_eq!(hint.delay(), Duration::from_secs(60));
        assert_eq!(hint.source(), BackoffHintSource::SentryRateLimits);

        headers.insert(reqwest::header::RETRY_AFTER, HeaderValue::from_static("90"));
        let hint = SentryEventEmitter::backoff_hint(&headers, received_at)
            .expect("the answer states two waits");
        assert_eq!(hint.delay(), Duration::from_secs(90));
        assert_eq!(hint.source(), BackoffHintSource::RetryAfter);
    }

    #[test]
    fn a_retry_after_is_read_as_rfc_9110_states_it() {
        // 2026-08-05T12:00:00Z.
        let received_at = Timestamp::from_unix_nanos(1_785_931_200_000_000_000);
        let hint_of = |value: &'static str| {
            let mut headers = HeaderMap::new();
            headers.insert(
                reqwest::header::RETRY_AFTER,
                HeaderValue::from_static(value),
            );
            SentryEventEmitter::backoff_hint(&headers, received_at)
        };
        let dated = hint_of("Wed, 05 Aug 2026 12:00:20 GMT").expect("an HTTP-date states a wait");
        assert_eq!(dated.delay(), Duration::from_secs(20));
        assert_eq!(dated.source(), BackoffHintSource::RetryAfter);
        for neither_form in ["1.5", "Wed, 05 Aug 2026 12:00:20 +0000"] {
            assert_eq!(
                hint_of(neither_form),
                None,
                "{neither_form} is no Retry-After value"
            );
        }
    }

    /// One of a client's settings.
    fn setting(key: &str, value: &str) -> ClientConfigEntry {
        ClientConfigEntry {
            key: key.to_owned(),
            value: value.to_owned(),
        }
    }

    /// What an emitter of the fixture project opens with. Opening connects nowhere, so the project
    /// its DSN names does not have to exist.
    fn event_config() -> SentryEventEmitterConfig {
        SentryEventEmitterConfig::from_rendered_config(
            vec![setting("dsn", "https://key@sentry.invalid/42")],
            PLATFORM.to_owned(),
        )
        .expect("the fixture's DSN names a project")
    }

    #[test]
    fn a_plan_holds_its_project_and_every_other_setting_in_the_client_s_order() {
        let plan = SentryEventEmitterConfig::from_rendered_config(
            vec![
                setting("timeout_ms", "5000"),
                setting(
                    "DSN",
                    "https://key:secret@sentry.invalid:9000/behind/a-proxy/42",
                ),
                setting("tls_ca_file", "/ca.pem"),
            ],
            "python".to_owned(),
        )
        .expect("the DSN names a project");

        assert_eq!(plan.platform(), "python");
        assert_eq!(
            plan.settings(),
            [
                setting("timeout_ms", "5000"),
                setting("tls_ca_file", "/ca.pem")
            ],
            "the plan keeps the settings its HTTP client reads and not the DSN"
        );
        let dsn = plan.dsn();
        assert_eq!(dsn.public_key(), "key");
        assert_eq!(dsn.secret_key(), Some("secret"));
        assert_eq!(dsn.project_id().value(), "42");
        assert_eq!(
            dsn.envelope_api_url().as_str(),
            "https://sentry.invalid:9000/behind/a-proxy/api/42/envelope/"
        );
    }

    #[test]
    fn settings_that_name_no_project_make_no_plan() {
        let refused = [
            vec![setting("timeout_ms", "5000")],
            vec![setting("dsn", "not a URL")],
            vec![setting("dsn", "https://private-key@sentry.invalid/")],
            vec![setting("dsn", "https://sentry.invalid/42")],
            vec![setting("dsn", "ftp://private-key@sentry.invalid/42")],
        ];
        for settings in refused {
            let Err(refusal) =
                SentryEventEmitterConfig::from_rendered_config(settings, PLATFORM.to_owned())
            else {
                panic!("settings that name no project must make no plan");
            };
            assert_eq!(
                refusal.current_context(),
                &EmitterOpenError::InvalidConfiguration { connector: SENTRY }
            );
            assert!(matches!(
                refusal.downcast_ref::<OfflineClientConfigError>(),
                Some(OfflineClientConfigError::InvalidKey { key }) if key == "dsn"
            ));
            let reported = format!("{refusal:#}");
            assert!(
                !reported.contains("private-key"),
                "a refused DSN is never shown: {reported}"
            );
        }
    }

    #[nervix_primitives::test]
    async fn an_emitter_on_a_node_without_its_resolver_fails_to_open_and_names_the_resolver() {
        let opened = <SentryEventEmitter as nervix_connector::EmitterConnector>::open(
            event_config(),
            nervix_connector_fake::FakeEmitterHost::default().host(),
        )
        .await;
        let error = match opened {
            Ok(_) => panic!("an emitter that dials by name needs its node's resolver"),
            Err(error) => error,
        };

        // The failure is the node's, not the configuration's, so the host opens the emitter again.
        assert_eq!(
            *error.current_context(),
            EmitterOpenError::Initialize { connector: SENTRY }
        );
        assert_eq!(
            error
                .frames()
                .find_map(|frame| frame.downcast_ref::<nervix_connector::HostServiceError>()),
            Some(&nervix_connector::HostServiceError::DnsNotInstalled)
        );
    }

    /// An emitter's HTTP client is built once, when it opens, so a TLS file its settings name that
    /// cannot be read then is a configuration it cannot open with.
    #[nervix_primitives::test]
    async fn an_emitter_whose_client_names_an_unreadable_tls_file_cannot_open() {
        let dns = nervix_dns::DnsResolver::load(
            nervix_dns::DnsConfiguration::system(),
            nervix_dns::DnsSettings::default(),
        )
        .await
        .expect("the host's resolver configuration loads");
        let plan = SentryEventEmitterConfig::from_rendered_config(
            vec![
                setting("dsn", "https://key@sentry.invalid/42"),
                setting("tls_ca_file", "/does/not/exist/ca.pem"),
            ],
            PLATFORM.to_owned(),
        )
        .expect("the DSN names a project");

        let opened = <SentryEventEmitter as nervix_connector::EmitterConnector>::open(
            plan,
            nervix_connector_fake::FakeEmitterHost::default()
                .with_dns(dns)
                .host(),
        )
        .await;

        let Err(refusal) = opened else {
            panic!("an unreadable TLS file leaves nothing to open");
        };
        assert_eq!(
            refusal.current_context(),
            &EmitterOpenError::InvalidConfiguration { connector: SENTRY }
        );
        assert!(
            matches!(
                refusal.downcast_ref::<nervix_connector::HttpClientConfigError>(),
                Some(nervix_connector::HttpClientConfigError::Tls { label: "Sentry" })
            ),
            "the refusal keeps the cause of the client that could not be built: {refusal:#}"
        );
    }

    #[nervix_primitives::test]
    async fn an_emitter_takes_its_resolver_and_tls_policy_from_the_handle_it_is_opened_with() {
        let dns = nervix_dns::DnsResolver::load(
            nervix_dns::DnsConfiguration::system(),
            nervix_dns::DnsSettings::default(),
        )
        .await
        .expect("the host's resolver configuration loads");
        let opened = <SentryEventEmitter as nervix_connector::EmitterConnector>::open(
            event_config(),
            nervix_connector_fake::FakeEmitterHost::default()
                .with_dns(dns)
                .host(),
        )
        .await
        .expect("the node provides the resolver the client dials through");

        assert_eq!(
            opened.envelope_url.as_str(),
            "https://sentry.invalid/api/42/envelope/"
        );
        assert_eq!(opened.platform, PLATFORM);
    }
}
