//! The options one MQTT client connects to its broker with, for an ingestor instance and an emitter
//! alike.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Turning one rendered client configuration into the driver's connection options: the
//!   identity a connection presents, its broker and TLS, the username and password it authenticates
//!   with, and the keep-alive it asks for, with the dialer that reaches the broker through the node
//!   resolver installed once a side has completed the options. Refusing a damaged TLS file before
//!   the driver, whose own error repeats what the file holds, has it.
//! - **Depends on.** The vocabulary's typed MQTT client configuration, the connector contract's TLS
//!   files, the crate's dialer, `error-stack` and `rumqttc`.
//! - **Must not know.** Sessions, subscriptions, acknowledgements, publishing modes, the host or
//!   Models.

#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "connector host supplies validated plans")
)]
#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::path::Path;

use error_stack::ResultExt as _;
use nervix_connector::TlsFile;
use nervix_dns::DnsResolver;
use nervix_models::{
    ClientConfigEntry, DomainName, EmitterName, IngestorName, MqttClientConfig, MqttTransport,
};
use rumqttc::{MqttOptions, TlsConfiguration, Transport as DriverTransport};
use thiserror::Error;

use super::connection::MqttDialer;

/// The broker identity Nervix generates from an entity's domain and name when its client
/// configuration does not declare a `client_id`.
#[derive(Clone, Debug)]
pub struct MqttDefaultClientId(String);

impl MqttDefaultClientId {
    pub fn for_ingestor(domain: &DomainName, ingestor: &IngestorName) -> Self {
        Self::from_name(domain, ingestor.as_str())
    }

    pub fn for_emitter(domain: &DomainName, emitter: &EmitterName) -> Self {
        Self::from_name(domain, emitter.as_str())
    }

    fn from_name(domain: &DomainName, name: &str) -> Self {
        Self(format!("{}~{name}", domain.as_str()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Why one MQTT client configuration yields no connection options.
#[derive(Debug, Error)]
pub enum MqttClientOptionsError {
    /// The vocabulary's refusal of the rendered configuration is beneath.
    #[error("invalid MQTT client configuration")]
    Configuration,
    /// The connector contract's report of the file it could not read, or read and found damaged, is
    /// beneath.
    #[error("the MQTT client cannot use its {file}")]
    TlsFile { file: &'static str },
}

/// The connection options one MQTT client configuration declares, before a side completes them
/// with its session, quality of service and request capacity.
pub(crate) struct MqttClientOptions {
    config: MqttClientConfig,
    options: MqttOptions,
}

impl MqttClientOptions {
    /// The options `entries` declare. A connection presents the identity they render, or
    /// `default_client_id` where they declare none.
    pub(crate) fn from_config(
        entries: &[ClientConfigEntry],
        default_client_id: &str,
    ) -> error_stack::Result<Self, MqttClientOptionsError> {
        let config = MqttClientConfig::parse(entries)
            .change_context(MqttClientOptionsError::Configuration)?;
        let client_id = match config.client_id() {
            Some(client_id) => client_id,
            None => default_client_id,
        };
        let broker = config.broker();
        let mut options = MqttOptions::new(client_id, (broker.host(), broker.port().get()));
        options.set_keep_alive(config.keep_alive_seconds().get());
        match (config.username(), config.password()) {
            (Some(username), Some(password)) => {
                options.set_credentials(username, password.expose().to_owned());
            }
            (Some(username), None) => {
                options.set_username(username);
            }
            (None, Some(password)) => {
                options.set_password(password.expose().to_owned());
            }
            (None, None) => {}
        }
        if let MqttTransport::Tls(files) = config.transport() {
            let ca = Self::certificates(files.certificate_authority(), "TLS CA certificate")?;
            let client_auth = match files.identity() {
                Some(identity) => Some((
                    Self::certificates(identity.certificate(), "TLS certificate")?,
                    Self::private_key(identity.private_key(), "TLS private key")?,
                )),
                None => None,
            };
            options.set_transport(DriverTransport::Tls(TlsConfiguration::Simple {
                ca,
                alpn: None,
                client_auth,
            }));
        }
        Ok(Self { config, options })
    }

    /// The PEM text at `path`, which the configuration names as its `file` and which must hold a
    /// certificate.
    ///
    /// The driver parses the text again for every connection and refuses it by the same rules.
    fn certificates(
        path: &Path,
        file: &'static str,
    ) -> error_stack::Result<Vec<u8>, MqttClientOptionsError> {
        let text = TlsFile::read(path.to_path_buf(), file)
            .change_context(MqttClientOptionsError::TlsFile { file })?;
        text.required_certificates()
            .change_context(MqttClientOptionsError::TlsFile { file })?;
        Ok(text.into_pem())
    }

    /// The PEM text at `path`, which the configuration names as its `file` and which must hold a
    /// private key, as the driver demands it for every connection.
    fn private_key(
        path: &Path,
        file: &'static str,
    ) -> error_stack::Result<Vec<u8>, MqttClientOptionsError> {
        let text = TlsFile::read(path.to_path_buf(), file)
            .change_context(MqttClientOptionsError::TlsFile { file })?;
        text.required_private_key()
            .change_context(MqttClientOptionsError::TlsFile { file })?;
        Ok(text.into_pem())
    }

    /// The configuration the options were built from.
    pub(crate) fn config(&self) -> &MqttClientConfig {
        &self.config
    }

    /// The options, for a side to complete with what only it decides.
    pub(crate) fn options_mut(&mut self) -> &mut MqttOptions {
        &mut self.options
    }

    /// The completed options, with the dialer every connection reaches the broker through. The
    /// dialer is installed last, so its budget is the connect timeout the driver enforces.
    pub(crate) fn dialing_through(mut self, dns: DnsResolver) -> MqttOptions {
        MqttDialer::install(&mut self.options, dns);
        self.options
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "client_options_tests.rs"]
mod tests;
