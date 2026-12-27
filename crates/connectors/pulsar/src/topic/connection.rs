//! The shared builder for Pulsar driver clients.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Preparing a driver client locally from its address, authentication, the supplied
//!   outward TLS policy, certificate trust settings and the client's own receive limit. It builds
//!   and connects the prepared client on request, configures one attempt per connection or
//!   operation, carries typed connection failures and broker refusals back to the caller, with the
//!   outcome an entity's declaration gives a refusal, and hands each receive-limit refusal the
//!   driver reports to the instance's client stop.
//! - **Depends on.** The connector contract's TLS configuration, client stop and offline refusal,
//!   typed client configuration entries, the outcomes the Pulsar vocabulary declares,
//!   `error-stack` and `pulsar`.
//! - **Must not know.** Ingestors, emitters, topics, subscriptions, why a caller connects, or the
//!   host's retry cadence.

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

use std::{fmt, num::NonZeroU32, time::Duration};

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use nervix_connector::{
    ClientConfigReader, ClientConfigReaderExt as _, ClientReceiveLimitExceeded, ClientReceiveStop,
    OfflineClientConfigError, RustlsClientConfigProvider, ServerCertificateTrust, client_tls_paths,
};
use nervix_connector_pulsar_declarations::{
    ADDR, AUTH_TOKEN, MAX_MESSAGE_SIZE, PULSAR_TLS_SCHEME, PulsarDeclarations,
    TLS_ALLOW_INSECURE_CONNECTION, TLS_HOSTNAME_VERIFICATION_ENABLED,
};
use nervix_models::{
    ClientConfigEntry, ConnectorKind, ConnectorOutcome, ExternalOutcomeDeclaration,
    ExternalResponseCode,
};
use pulsar::{
    Authentication, ConnectionRetryOptions, Error as PulsarError, OperationRetryOptions, Pulsar,
    PulsarBuilder, ReceiveLimit, ReceiveLimitExceeded, TokioExecutor,
    error::{
        ConnectionError as PulsarConnectionError, ConsumerError as PulsarConsumerError,
        ProducerError as PulsarProducerError, ServiceDiscoveryError as PulsarServiceDiscoveryError,
    },
    message::proto::ServerError as PulsarServerError,
};
use thiserror::Error;
use url::Url;

use super::outbound_capacity;

/// The method a broker authenticates a token under.
const TOKEN_AUTHENTICATION: &str = "token";
/// The method a broker authenticates a client certificate under. The certificate itself is the
/// credential, so this method carries no data.
const TLS_AUTHENTICATION: &str = "tls";

/// What a Pulsar broker answered when it refused a request: its server error, absent when the
/// client does not know the error's code, and the reason it gave, absent when it gave none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PulsarRefusal {
    pub error: Option<PulsarServerError>,
    pub reason: Option<String>,
}

impl fmt::Display for PulsarRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.error {
            Some(error) => formatter.write_str(error.as_str_name())?,
            None => formatter.write_str("a server error this client does not know")?,
        }
        if let Some(reason) = &self.reason {
            write!(formatter, ": {reason}")?;
        }
        Ok(())
    }
}

impl PulsarRefusal {
    /// What the broker refused a request with, when `error` says it answered one with a refusal: a
    /// consumer's subscribe or unsubscribe, a producer's registration or one of its messages, or
    /// the topic lookup before either. Any other failure of the request is not the broker's
    /// refusal.
    pub(super) fn of_request(error: &PulsarError) -> Option<Self> {
        let (code, reason) = match error {
            PulsarError::Connection(PulsarConnectionError::PulsarError(code, reason))
            | PulsarError::Consumer(PulsarConsumerError::Connection(
                PulsarConnectionError::PulsarError(code, reason),
            ))
            | PulsarError::Producer(PulsarProducerError::Connection(
                PulsarConnectionError::PulsarError(code, reason),
            ))
            | PulsarError::ServiceDiscovery(PulsarServiceDiscoveryError::Query(code, reason)) => {
                (code, reason)
            }
            _ => return None,
        };
        Some(Self {
            error: *code,
            reason: reason.clone(),
        })
    }

    /// The refusal as the outcomes a Pulsar entity declares name it: the name of its server error,
    /// with the reason the broker gave beside it where it gave one. A server error this client does
    /// not know has no name to match.
    pub(super) fn answer(&self) -> Option<ExternalResponseCode<'_>> {
        let code = self.error?.as_str_name();
        Some(match self.reason.as_deref() {
            Some(text) => ExternalResponseCode::CodeWithText { code, text },
            None => ExternalResponseCode::Code(code),
        })
    }

    /// The outcome `declared` gives this refusal. One it does not name is transient.
    pub(super) fn outcome(&self, declared: &[ExternalOutcomeDeclaration]) -> ConnectorOutcome {
        let Some(answer) = self.answer() else {
            return ConnectorOutcome::Transient;
        };
        match ExternalOutcomeDeclaration::outcome_of(declared, answer) {
            Some(outcome) => outcome,
            None => ConnectorOutcome::Transient,
        }
    }

    /// Whether the broker refused for what holds right now rather than for what the statement
    /// declares, so the same join can pass later: another consumer holds the subscription, or the
    /// broker has not yet loaded the topic.
    pub(super) fn holds_only_for_now(&self) -> bool {
        matches!(
            self.error,
            Some(PulsarServerError::ConsumerBusy | PulsarServerError::ServiceNotReady)
        )
    }
}

/// Why a Pulsar client did not connect.
#[derive(Debug, Error)]
pub enum PulsarClientError {
    /// The client's entries do not describe a connection; the cause beneath says why.
    #[error("invalid {connector} client configuration", connector = ConnectorKind::Pulsar)]
    Configuration,
    /// The broker answered the connection by refusing it, such as a credential it does not accept.
    #[error(
        "the {connector} broker refused the connection with {refusal}",
        connector = ConnectorKind::Pulsar
    )]
    Refused { refusal: PulsarRefusal },
    /// No connection opened, such as an address nothing answers or a TLS handshake that failed;
    /// the client's error is the cause beneath.
    #[error("no connection to the {connector} broker opened", connector = ConnectorKind::Pulsar)]
    NotOpened,
}

impl PulsarClientError {
    /// The outcome `declared` gives this failure: the broker's refusal of the connection is
    /// classified as declared, and a client its entries cannot describe is misconfigured. A
    /// connection that never opened is transient.
    pub(super) fn outcome(&self, declared: &[ExternalOutcomeDeclaration]) -> ConnectorOutcome {
        match self {
            Self::Configuration => ConnectorOutcome::Misconfiguration,
            Self::Refused { refusal } => refusal.outcome(declared),
            Self::NotOpened => ConnectorOutcome::Transient,
        }
    }

    /// What failing to connect with `error` means: the refusal the broker answered with, or a
    /// connection that never opened.
    fn connecting(error: PulsarError) -> Report<Self> {
        if let PulsarError::Connection(PulsarConnectionError::PulsarError(code, reason)) = &error {
            return Report::new(Self::Refused {
                refusal: PulsarRefusal {
                    error: *code,
                    reason: reason.clone(),
                },
            });
        }
        Report::new(error).change_context(Self::NotOpened)
    }
}

/// Why a client's entries give it no receive limit the driver can keep.
#[derive(Debug, Error)]
#[error(
    "'{key}' must be a positive byte count of at most {maximum}",
    key = MAX_MESSAGE_SIZE.name,
    maximum = u32::MAX
)]
pub struct PulsarReceiveSizeError;

/// The largest message, in bytes, a client's connections take from a broker: its required
/// `max_message_size`, which the driver's frame lengths and announced sizes count in.
pub(super) fn receive_size(
    reader: ClientConfigReader<'_>,
) -> error_stack::Result<NonZeroU32, PulsarReceiveSizeError> {
    let value = reader
        .required_config(&MAX_MESSAGE_SIZE)
        .change_context(PulsarReceiveSizeError)?;
    value
        .parse::<NonZeroU32>()
        .change_context(PulsarReceiveSizeError)
}

/// Checks, without a broker, that a client's entries give it a receive limit the driver can keep,
/// before the client is committed.
pub fn validate_client_configuration(
    config: &[ClientConfigEntry],
) -> error_stack::Result<(), OfflineClientConfigError> {
    let reader = ClientConfigReader::for_connector::<PulsarDeclarations>(config);
    receive_size(reader).change_context(OfflineClientConfigError::key(MAX_MESSAGE_SIZE.name))?;
    Ok(())
}

/// The receive limit of `max_message_size` bytes, whose refusals end the instance `stop` belongs
/// to, whichever operation of the client met them.
fn receive_limit(max_message_size: NonZeroU32, stop: ClientReceiveStop) -> ReceiveLimit {
    ReceiveLimit::new(max_message_size, move |exceeded| {
        stop.stop(client_failure(exceeded));
    })
}

/// The driver's refusal as the client failure the host reports.
fn client_failure(exceeded: ReceiveLimitExceeded) -> ClientReceiveLimitExceeded {
    match exceeded {
        ReceiveLimitExceeded::Announced {
            announced,
            max_message_size,
        } => ClientReceiveLimitExceeded::Announced {
            announced: u64::from(announced),
            maximum: max_message_size.arch_into(),
        },
        ReceiveLimitExceeded::Frame {
            size,
            max_frame_size,
        } => {
            let size: u64 = size.arch_into();
            ClientReceiveLimitExceeded::Frame {
                required: u128::from(size),
                maximum: max_frame_size,
            }
        }
    }
}

/// One connection a client's entries declare, with the operation timeout its user holds the driver
/// to and the client stop of the instance it serves. Both directions connect through this, so they
/// cannot disagree on how.
pub(super) struct PulsarClientConnection<'a> {
    tls_policy: &'a nervix_connector::OutwardTlsPolicy,
    reader: ClientConfigReader<'a>,
    /// The time the driver gives one operation, or the driver's own 30 seconds when absent.
    operation_timeout: Option<Duration>,
    /// Told of every connection the client's receive limit refuses.
    receive_stop: ClientReceiveStop,
}

pub(super) struct PreparedPulsarClient {
    address: String,
    authentication: Option<Authentication>,
    tls: Option<nervix_primitives::sync::StdArc<rustls::ClientConfig>>,
    operation_timeout: Option<Duration>,
    receive_limit: ReceiveLimit,
}

impl PreparedPulsarClient {
    pub(super) async fn open(&self) -> Result<Pulsar<TokioExecutor>, Report<PulsarClientError>> {
        self.builder()
            .build()
            .await
            .map_err(PulsarClientError::connecting)
    }

    pub(super) fn builder(&self) -> PulsarBuilder<TokioExecutor> {
        let mut builder = Pulsar::builder(self.address.clone(), TokioExecutor)
            .with_connection_retry_options(PulsarClientConnection::connection_retries())
            .with_operation_retry_options(PulsarClientConnection::operation_retry_options(
                self.operation_timeout,
            ))
            .with_outbound_channel_size(outbound_capacity())
            .with_receive_limit(self.receive_limit.clone());
        if let Some(auth) = &self.authentication {
            builder = builder.with_auth(auth.clone());
        }
        if let Some(tls) = &self.tls {
            builder = builder.with_rustls_client_config(tls.clone());
        }
        builder
    }
}

impl<'a> PulsarClientConnection<'a> {
    pub(super) fn new(
        config: &'a [ClientConfigEntry],
        operation_timeout: Option<Duration>,
        tls_policy: &'a nervix_connector::OutwardTlsPolicy,
        receive_stop: ClientReceiveStop,
    ) -> Self {
        Self {
            tls_policy,
            reader: ClientConfigReader::for_connector::<PulsarDeclarations>(config),
            operation_timeout,
            receive_stop,
        }
    }

    /// Connects once. The client it returns keeps the host's retry contract: it retries neither a
    /// connection nor an operation, so what fails reaches the host, which alone decides when to
    /// try again.
    pub(super) async fn open(&self) -> Result<Pulsar<TokioExecutor>, Report<PulsarClientError>> {
        self.builder()?
            .build()
            .await
            .map_err(PulsarClientError::connecting)
    }

    pub(super) fn prepare(&self) -> Result<PreparedPulsarClient, Report<PulsarClientError>> {
        let address = self
            .reader
            .required_config(&ADDR)
            .change_context(PulsarClientError::Configuration)?;
        let parsed = Url::parse(address).change_context(PulsarClientError::Configuration)?;
        let tls = if parsed.scheme() == PULSAR_TLS_SCHEME {
            Some(
                RustlsClientConfigProvider::new(self.reader, self.tls_policy)
                    .build_with_server_trust(self.server_certificate_trust()?)
                    .change_context(PulsarClientError::Configuration)?,
            )
        } else {
            None
        };
        let max_message_size =
            receive_size(self.reader).change_context(PulsarClientError::Configuration)?;
        Ok(PreparedPulsarClient {
            address: address.to_owned(),
            authentication: self.authentication(),
            tls,
            operation_timeout: self.operation_timeout,
            receive_limit: receive_limit(max_message_size, self.receive_stop.clone()),
        })
    }

    fn builder(&self) -> Result<PulsarBuilder<TokioExecutor>, Report<PulsarClientError>> {
        Ok(self.prepare()?.builder())
    }

    /// The driver makes one attempt at a connection.
    fn connection_retries() -> ConnectionRetryOptions {
        ConnectionRetryOptions {
            max_retries: 0,
            ..Default::default()
        }
    }

    /// The driver makes one attempt at an operation, within this connection's operation timeout.
    pub(super) fn operation_retry_options(
        operation_timeout: Option<Duration>,
    ) -> OperationRetryOptions {
        let mut options = OperationRetryOptions {
            max_retries: Some(0),
            ..Default::default()
        };
        if let Some(operation_timeout) = operation_timeout {
            options.operation_timeout = operation_timeout;
        }
        options
    }

    /// What the client authenticates with. A token names the client's role. A certificate alone
    /// does too, under the method a broker reads the TLS session for. Beside a token, a certificate
    /// only satisfies a broker that requires one on connect.
    fn authentication(&self) -> Option<Authentication> {
        if let Some(token) = self.reader.optional(&AUTH_TOKEN) {
            return Some(Authentication {
                name: TOKEN_AUTHENTICATION.to_string(),
                data: token.as_bytes().to_vec(),
            });
        }
        let presents_certificate = client_tls_paths(self.reader).cert_file.is_some();
        if !presents_certificate {
            return None;
        }
        Some(Authentication {
            name: TLS_AUTHENTICATION.to_string(),
            data: Vec::new(),
        })
    }

    /// How much of a broker's certificate this client confirms.
    fn server_certificate_trust(
        &self,
    ) -> Result<ServerCertificateTrust, Report<PulsarClientError>> {
        let allow_insecure = self
            .reader
            .optional_bool_config(&TLS_ALLOW_INSECURE_CONNECTION)
            .change_context(PulsarClientError::Configuration)?;
        if allow_insecure == Some(true) {
            return Ok(ServerCertificateTrust::Unconfirmed);
        }
        let verifies_hostname = self
            .reader
            .optional_bool_config(&TLS_HOSTNAME_VERIFICATION_ENABLED)
            .change_context(PulsarClientError::Configuration)?;
        if verifies_hostname == Some(false) {
            return Ok(ServerCertificateTrust::Anchored);
        }
        Ok(ServerCertificateTrust::NamedAndAnchored)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "connection_tests.rs"]
pub(super) mod tests;
