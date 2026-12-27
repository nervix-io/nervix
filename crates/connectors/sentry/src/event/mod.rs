//! Sentry event emitter.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The plan a Sentry event emitter opens from and its conversion from a client's
//!   rendered entries and platform, which reads the client's `dsn` once with Sentry's own parser,
//!   the same network-free check of a `dsn` before a client is committed, and the one HTTP client
//!   the emitter sends through, with the envelope endpoint and the `X-Sentry-Auth` header the `dsn`
//!   gives. Each payload's envelope: its event with the defaults it lacked and its one identity,
//!   prepared once before the host retains it. The requests a write sends, one envelope at a time,
//!   where an answer ends the write, and the wait a rate-limited project's `X-Sentry-Rate-Limits`
//!   asks for. What an answer that did not take its envelope means belongs to the `answer` module.
//! - **Depends on.** The `answer` module beside it; the connector contract's record emitter, host
//!   handle, shared HTTP client configuration, reading of client entries, back-off hint with its
//!   one reading of `Retry-After`, and physical time; the node's DNS resolver and outward TLS
//!   policy, which the host handle hands over; vocabulary values; the primitives boundary's
//!   cooperative budget and instants; and `async-trait`, `error-stack`, `thiserror`, `reqwest`,
//!   `sentry-types`, `serde_json`, `url` and `uuid`.
//! - **Must not know.** How a name is looked up or a connection secured, the cadence the host
//!   publishes on or what it makes of a failed write, runtime batches, relays, branches, schedules,
//!   registry state, placement, or another connector implementation.
//!
//! Current boundary violation: opening the emitter reads its client's TLS files and the host's
//! trust store on the host's asynchronous task. The connector contract gives such work to the
//! node's bounded executor.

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
    BackoffHint, BackoffHintSource, ClientConfigReader, ClientConfigReaderExt as _,
    ConnectorDeclarations, ConnectorDefinedNames, EmitterFinish, EmitterFinishResult, EmitterHost,
    EmitterLifecycle, EmitterOpenError, EmitterRecord, EmitterRecordId, EmitterStartResult,
    EmitterWriteError, HttpClientConfig, OfflineClientConfigError, PerRecordOutcome, RecordEmitter,
    physical_time::actual_utc_now,
};
use nervix_connector_sentry_declarations as sentry_decl;
use nervix_models::{
    ClientConfigEntry, MessageErrorOperation, RaisedMessageError, RejectedErrorClass, Timestamp,
};
use nervix_primitives::time::{Instant, uuid_v7};
use reqwest::{
    Client as HttpClient,
    header::{CONTENT_TYPE, HeaderMap, HeaderValue},
};
use sentry_types::{Dsn, protocol::v7::Event};
use thiserror::Error;

use self::answer::RefusedEnvelope;

mod answer;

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
        let connector = SentryEventEmitter::connector_label();
        let dsn = Self::dsn_of(&settings)
            .change_context(EmitterOpenError::InvalidConfiguration { connector })?;
        ClientConfigReader::strip_key(sentry_decl::CLIENT_CONFIG, &mut settings, &sentry_decl::DSN);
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
        let reader = ClientConfigReader::for_connector::<sentry_decl::SentryDeclarations>(settings);
        let dsn = reader
            .required_config(&sentry_decl::DSN)
            .change_context(OfflineClientConfigError::key(sentry_decl::DSN.name))?;
        dsn.parse::<Dsn>()
            .change_context(OfflineClientConfigError::key(sentry_decl::DSN.name))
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

#[derive(Debug, Error)]
enum SentryRequestError {
    #[error("invalid Sentry authentication header")]
    AuthenticationHeader,
    #[error("Sentry envelope request failed")]
    UnansweredEnvelope,
}

impl SentryEventEmitter {
    fn prepare(plan: SentryEventEmitterConfig, host: EmitterHost) -> EmitterStartResult<Self> {
        let connector = Self::connector_label();
        // A node without its resolver cannot open the emitter at all, so that is reported before
        // anything its client's settings say. The project they name was read when the plan was
        // converted.
        let dns = host
            .dns()
            .change_context(EmitterOpenError::Initialize { connector })?;
        let tls_policy = host.tls_policy();
        let reader =
            ClientConfigReader::for_connector::<sentry_decl::SentryDeclarations>(&plan.settings);
        let client = match HttpClientConfig::new(reader, connector, &dns, &tls_policy).build() {
            Ok(client) => client,
            Err(error) => {
                let message = error.current_context().to_string();
                return Err(error
                    .change_context(EmitterOpenError::InvalidConfiguration { connector })
                    .attach_printable(message));
            }
        };
        let envelope_url = plan.dsn.envelope_api_url();
        let authentication = plan.dsn.to_auth(Some(SENTRY_CLIENT_AGENT));
        let auth = Self::authentication_header(&authentication.to_string())?;
        Ok(Self {
            client,
            envelope_url,
            auth,
            platform: plan.platform,
        })
    }

    fn authentication_header(value: &str) -> EmitterStartResult<HeaderValue> {
        match HeaderValue::from_str(value) {
            Ok(header) => Ok(header),
            Err(source) => {
                let error =
                    Report::new(source).change_context(SentryRequestError::AuthenticationHeader);
                let description = format!("{error:#}");
                Err(error
                    .change_context(EmitterOpenError::InvalidConfiguration {
                        connector: Self::connector_label(),
                    })
                    .attach_printable(description))
            }
        }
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

    fn connector_label() -> &'static str {
        Self::KIND.connector().keyword()
    }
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
                reference: uuid_v7(),
                class: error.current_context().class(),
                message: format!("{error:#}"),
                operation: MessageErrorOperation::Publish,
                operation_index: None,
                fields: Default::default(),
                occurred_at,
                external_code: None,
                retry_after: None,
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
                Err(source) => {
                    let source = source.without_url();
                    let context = SentryRequestError::UnansweredEnvelope;
                    let description = format!("{context}: {source}");
                    let failure = Report::new(source)
                        .change_context(context)
                        .change_context(EmitterWriteError::Publish {
                            connector: Self::connector_label(),
                        })
                        .attach_printable(description);
                    outcome.fail(failure);
                    return outcome;
                }
            };
            let status = response.status();
            if status.is_success() {
                outcome.deliver(record.id);
                continue;
            }
            let answer = RefusedEnvelope {
                status,
                headers: response.headers(),
                received_at: actual_utc_now(),
            };
            match answer.settle(&record) {
                Ok(rejected) => outcome.reject(rejected),
                Err(failure) => {
                    outcome.fail(failure);
                    return outcome;
                }
            }
        }
        outcome
    }
}

impl ConnectorDeclarations for SentryEventEmitter {
    const DEFINED_NAMES: ConnectorDefinedNames = sentry_decl::SentryDeclarations::DEFINED_NAMES;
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
    use error_stack::{AttachmentKind, FrameKind};
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_primitives::net::TcpListener;
    use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};

    use super::*;

    const PLATFORM: &str = nervix_models::SENTRY_DEFAULT_PLATFORM;

    #[test]
    fn an_invalid_authentication_header_keeps_its_cause_and_hides_its_value() {
        let Err(refusal) =
            SentryEventEmitter::authentication_header("Sentry sentry_key=fixture-key\n")
        else {
            panic!("a newline is invalid in an HTTP header value");
        };
        assert_eq!(
            refusal.current_context(),
            &EmitterOpenError::InvalidConfiguration {
                connector: nervix_models::ConnectorKind::Sentry.keyword(),
            }
        );
        assert!(refusal.contains::<reqwest::header::InvalidHeaderValue>());
        assert!(!format!("{refusal:?}").contains("fixture-key"));
    }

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

    /// Reads one complete envelope before replying. An empty reply closes the connection without
    /// answering for the event.
    async fn receive_envelope(listener: &TcpListener, payload: &[u8], reply: &[u8]) {
        let (stream, _) = listener.accept().await.assured("the emitter connects");
        let mut request = BufReader::new(stream);
        let mut head = String::new();
        loop {
            let start = head.len();
            let read = request
                .read_line(&mut head)
                .await
                .assured("the emitter writes ASCII headers to the loopback receiver");
            assert_ne!(read, 0, "the emitter closed before the request head ended");
            if &head[start..] == "\r\n" {
                break;
            }
        }
        assert!(head.starts_with("POST /private-project-route/api/42/envelope/ HTTP/1.1\r\n"));
        let head = head.to_ascii_lowercase();
        assert!(
            head.lines()
                .any(|line| line == "content-type: application/x-sentry-envelope")
        );
        assert!(
            head.lines()
                .any(|line| line.starts_with("x-sentry-auth: sentry "))
        );
        let content_length = format!("content-length: {}", payload.len());
        assert!(head.lines().any(|line| line == content_length));
        let mut body = vec![0; payload.len()];
        request
            .read_exact(&mut body)
            .await
            .assured("the emitter writes the prepared payload to the loopback receiver");
        assert_eq!(body, payload);
        request
            .into_inner()
            .write_all(reply)
            .await
            .assured("the emitter awaits the receiver's HTTP reply");
    }

    #[nervix_primitives::test]
    async fn publish_preserves_settled_records_and_the_typed_cause_of_an_unanswered_envelope() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .assured("the test host has a free loopback port");
        let address = listener.local_addr().assured("the listener is bound");
        let plan = SentryEventEmitterConfig::from_rendered_config(
            vec![
                setting(
                    "dsn",
                    &format!("http://test-key@{address}/private-project-route/42"),
                ),
                setting("timeout_ms", "10000"),
            ],
            PLATFORM.to_owned(),
        )
        .assured("the DSN names the loopback listener and a project");
        let dns = nervix_dns::DnsResolver::load(
            nervix_dns::DnsConfiguration::system(),
            nervix_dns::DnsSettings::default(),
        )
        .await
        .assured("the test host provides its resolver configuration");
        let host = nervix_connector_fake::FakeEmitterHost::default()
            .with_dns(dns)
            .host();
        let mut emitter =
            <SentryEventEmitter as nervix_connector::EmitterConnector>::open(plan, host)
                .await
                .assured("the fixture provides the emitter's plan, resolver and TLS policy");
        let occurred_at = Timestamp::from_unix_nanos(946_684_800_000_000_000);
        let payload = emitter
            .prepare_payload(br#"{"message":"report"}"#.to_vec(), occurred_at)
            .assured("the fixture event fits the Sentry envelope");
        let records = (0..4)
            .map(|id| {
                EmitterRecord::new(
                    EmitterRecordId::new(id),
                    None,
                    payload.clone(),
                    Vec::new(),
                    occurred_at,
                )
            })
            .collect();
        let serve = async {
            receive_envelope(
                &listener,
                &payload,
                b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await;
            receive_envelope(
                &listener,
                &payload,
                b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await;
            receive_envelope(&listener, &payload, b"").await;
        };
        let (outcome, ()) = nervix_primitives::time::timeout(Duration::from_secs(30), async {
            tokio::join!(emitter.publish(records), serve)
        })
        .await
        .assured("the receiver answers or closes each request before the publish can return");
        let later_request =
            nervix_primitives::time::timeout(Duration::from_millis(100), listener.accept()).await;
        assert!(
            later_request.is_err(),
            "the fourth envelope must stay pending"
        );

        let outcome = outcome.into_parts();
        assert_eq!(outcome.delivered, [EmitterRecordId::new(0)]);
        let [rejected] = outcome.rejected.as_slice() else {
            panic!("only the event the server refused is rejected");
        };
        assert_eq!(rejected.id, EmitterRecordId::new(1));
        assert_eq!(
            rejected
                .error
                .external_code
                .as_ref()
                .map(|code| code.as_str()),
            Some("400")
        );

        let failure = outcome
            .infrastructure_error
            .assured("the receiver closed the connection without answering for the third event");
        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Publish {
                connector: nervix_models::ConnectorKind::Sentry.keyword(),
            }
        );
        assert!(!failure.contains::<nervix_models::ExternalErrorCode>());
        let Some(cause) = failure.downcast_ref::<reqwest::Error>() else {
            panic!("the report must retain the HTTP driver's request error: {failure:?}");
        };
        assert!(cause.is_request());
        assert!(cause.url().is_none());
        let diagnostic = failure.frames().find_map(|frame| match frame.kind() {
            FrameKind::Attachment(AttachmentKind::Printable(value)) => Some(value.to_string()),
            _ => None,
        });
        assert_eq!(
            diagnostic.as_deref(),
            Some("Sentry envelope request failed: error sending request")
        );
        let rendered = format!("{failure:?}");
        assert!(!rendered.contains("private-project-route"));
        assert!(!rendered.contains("test-key"));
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
                &EmitterOpenError::InvalidConfiguration {
                    connector: nervix_models::ConnectorKind::Sentry.keyword(),
                }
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
            EmitterOpenError::Initialize {
                connector: nervix_models::ConnectorKind::Sentry.keyword(),
            }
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
        let connector = nervix_models::ConnectorKind::Sentry.keyword();
        assert_eq!(
            refusal.current_context(),
            &EmitterOpenError::InvalidConfiguration { connector }
        );
        assert!(
            matches!(
                refusal.downcast_ref::<nervix_connector::HttpClientConfigError>(),
                Some(nervix_connector::HttpClientConfigError::Tls { label }) if *label == connector
            ),
            "the refusal keeps the cause of the client that could not be built: {refusal:#}"
        );
        assert!(matches!(
            refusal.downcast_ref::<nervix_connector::TlsClientConfigError>(),
            Some(nervix_connector::TlsClientConfigError::ReadCaCertificate { .. })
        ));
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
