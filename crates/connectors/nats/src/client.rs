//! The connection options every NATS client connects with.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Checking a client's rendered entries against its declared schema, parsing `addr`
//!   with the driver's own parser, the one authentication the entries name (a `token`, a user
//!   `nkey_seed` or a mounted `credentials_file`), requiring TLS for a `tls://` address, the CA and
//!   identity files the driver trusts and presents, and keeping every header pair in wire order.
//!   Why a client's options could not be prepared, and what is wrong with a TLS file the driver
//!   refused.
//! - **Depends on.** The connector contract's readers of client entries and TLS files, the node's
//!   bounded executor, the vocabulary's client schema, the authentication, credentials and TLS file
//!   modules beneath it, `error-stack`, and `async-nats`' connection options and server address.
//! - **Must not know.** How a connection is opened or reported lost, subscriptions, publishing,
//!   placement, or the host's retry policy.
//!
//! Current boundary violation: the TLS these options configure is the driver's own. Every TLS
//! connection the driver opens builds its configuration again, reading the CA and identity files
//! named here on Tokio's blocking pool and, when the client names no `tls_ca_file`, the platform's
//! trust store with blocking file I/O on the asynchronous task that connects. The connector
//! contract gives such work to the node's bounded executor, and outward TLS to the node's committed
//! policy. The driver also resolves the server's name itself, through Tokio's `lookup_host`, where
//! the node's resolver owns name resolution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns NATS client option preparation")
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "the host supplies resolved client entries")
)]

use std::num::NonZeroUsize;

use arch_into::ArchInto as _;
use async_nats::{ConnectOptions, ServerAddr};
use error_stack::ResultExt as _;
use meticulous::OptionExt as _;
use nervix_connector::{client_config_value, client_tls_paths, optional_client_config_value};
use nervix_execution::Executor;
use nervix_models::{ClientConfigEntry, ConnectorKind, NATS_MAX_MESSAGE_SIZE_KEY};
use thiserror::Error;

mod authentication;
mod credentials;
mod tls_files;

pub(crate) use tls_files::NatsTlsFiles;

#[derive(Clone, Copy, Debug, Error)]
pub(crate) enum NatsClientOptionsError {
    #[error("invalid {connector} client configuration", connector = ConnectorKind::Nats)]
    Configuration,
    #[error(
        "'max_message_size' must be a positive byte count within a single buffer's allocation \
         limit"
    )]
    ReceiveSize,
    #[error("failed to parse the {connector} server address", connector = ConnectorKind::Nats)]
    Address,
    #[error("failed to load the {connector} credentials_file", connector = ConnectorKind::Nats)]
    CredentialsFile,
    #[error("failed to run the {connector} credentials_file preparation", connector = ConnectorKind::Nats)]
    CredentialsPreparation,
    #[error("failed to prepare the {connector} nkey_seed", connector = ConnectorKind::Nats)]
    NkeySeed,
}

pub(crate) struct NatsClientOptions {
    pub(crate) address: ServerAddr,
    pub(crate) options: ConnectOptions,
    /// The files the driver reads for every connection these options open over TLS.
    pub(crate) tls_files: NatsTlsFiles,
    max_message_size: NonZeroUsize,
}

impl NatsClientOptions {
    pub(crate) async fn from_config(
        executor: &Executor,
        config: &[ClientConfigEntry],
    ) -> error_stack::Result<Self, NatsClientOptionsError> {
        let schema = ConnectorKind::Nats
            .client()
            .assured("NATS declares its configured client")
            .config;
        schema
            .validate_rendered(config)
            .change_context(NatsClientOptionsError::Configuration)?;
        let max_message_size = receive_size(config)?;
        let address = client_config_value(config, "addr", ConnectorKind::Nats)
            .change_context(NatsClientOptionsError::Configuration)?;
        let address = address
            .parse::<ServerAddr>()
            .change_context(NatsClientOptionsError::Address)?;
        let mut options = if let Some(token) = optional_client_config_value(config, "token") {
            ConnectOptions::new().token(token.to_owned())
        } else if let Some(seed) = optional_client_config_value(config, "nkey_seed") {
            authentication::nkey_options(seed).change_context(NatsClientOptionsError::NkeySeed)?
        } else if let Some(path) = optional_client_config_value(config, "credentials_file") {
            credentials::options(executor, path.to_owned()).await?
        } else {
            ConnectOptions::new()
        };
        options = options
            .ordered_headers()
            .require_tls(address.tls_required());
        let tls = client_tls_paths(config);
        let tls_files = NatsTlsFiles::new(tls.clone(), executor.clone());
        if let Some(ca_file) = tls.ca_file {
            options = options.add_root_certificates(ca_file);
        }
        // The declared schema above already established a complete client identity or its absence.
        if let (Some(cert_file), Some(key_file)) = (tls.cert_file, tls.key_file) {
            options = options.add_client_certificate(cert_file, key_file);
        }
        Ok(Self {
            address,
            options,
            tls_files,
            max_message_size,
        })
    }

    /// Carries the driver's typed connection failure into the owning Nervix instance: a frame
    /// above `max_message_size`, or a server whose `INFO` announces a larger `max_payload`, at
    /// connect, on reconnect or later on an open connection.
    pub(crate) fn stopping_on_receive_limit(
        mut self,
        receive_stop: nervix_connector::ClientReceiveStop,
    ) -> Self {
        self.options = self
            .options
            .max_receive_bytes(self.max_message_size, move |error| {
                receive_stop.stop(client_receive_failure(error));
            });
        self
    }
}

/// The connector contract's form of the driver's receive-limit failure.
fn client_receive_failure(
    error: async_nats::ReceiveLimitExceeded,
) -> nervix_connector::ClientReceiveLimitExceeded {
    match error {
        async_nats::ReceiveLimitExceeded::Frame { required, maximum } => {
            nervix_connector::ClientReceiveLimitExceeded::Frame { required, maximum }
        }
        async_nats::ReceiveLimitExceeded::Announced { announced, maximum } => {
            nervix_connector::ClientReceiveLimitExceeded::Announced {
                announced: announced.arch_into(),
                maximum,
            }
        }
    }
}

pub(crate) fn receive_size(
    config: &[ClientConfigEntry],
) -> error_stack::Result<NonZeroUsize, NatsClientOptionsError> {
    let value = client_config_value(config, NATS_MAX_MESSAGE_SIZE_KEY, ConnectorKind::Nats)
        .change_context(NatsClientOptionsError::ReceiveSize)?;
    let size = value
        .parse::<NonZeroUsize>()
        .change_context(NatsClientOptionsError::ReceiveSize)?;
    if size.get() > isize::MAX.cast_unsigned() {
        return Err(error_stack::Report::new(
            NatsClientOptionsError::ReceiveSize,
        ));
    }
    Ok(size)
}

#[cfg(test)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_connector::ClientReceiveLimitExceeded;
    use nervix_models::{ClientConfigEntry, ClientConfigSchemaError};

    use super::{NatsClientOptions, NatsClientOptionsError};
    use crate::subject::scripted_server::ScriptedServer;

    fn entry(key: &str, value: &str) -> ClientConfigEntry {
        ClientConfigEntry {
            key: key.to_string(),
            value: value.to_string(),
        }
    }

    #[nervix_primitives::test]
    async fn preparation_preserves_the_driver_address_refusal() {
        let Err(report) = NatsClientOptions::from_config(
            &nervix_execution::Executor::default(),
            &[
                entry("max_message_size", "1048576"),
                entry("addr", "https://localhost:4222"),
            ],
        )
        .await
        else {
            panic!("the NATS driver accepts only its transport schemes");
        };
        assert!(matches!(
            report.current_context(),
            NatsClientOptionsError::Address
        ));
        let source = report
            .downcast_ref::<std::io::Error>()
            .assured("the driver parsing failure remains typed");
        assert_eq!(source.kind(), std::io::ErrorKind::InvalidInput);
    }

    #[nervix_primitives::test]
    async fn preparation_preserves_the_typed_schema_refusal() {
        let Err(report) = NatsClientOptions::from_config(
            &nervix_execution::Executor::default(),
            &[
                entry("max_message_size", "1048576"),
                entry("addr", "nats://localhost:4222"),
                entry("token", "test-token"),
                entry("nkey_seed", "test-seed"),
            ],
        )
        .await
        else {
            panic!("two declared authentication methods cannot prepare a connection");
        };
        assert!(matches!(
            report.current_context(),
            NatsClientOptionsError::Configuration
        ));
        assert_eq!(
            report.downcast_ref::<ClientConfigSchemaError>(),
            Some(&ClientConfigSchemaError::MutuallyExclusive {
                first: "nkey_seed",
                second: "token"
            })
        );
    }

    #[nervix_primitives::test]
    async fn preparation_refuses_a_receive_size_above_the_allocation_limit() {
        let too_large = isize::MAX
            .cast_unsigned()
            .checked_add(1)
            .expect("the maximum signed allocation is smaller than usize::MAX");
        let config = [
            entry("addr", "nats://127.0.0.1:1"),
            entry("max_message_size", &too_large.to_string()),
        ];
        let error = NatsClientOptions::from_config(&nervix_execution::Executor::default(), &config)
            .await
            .err()
            .assured("one frame cannot require more bytes than a single allocation supports");
        assert!(matches!(
            error.current_context(),
            NatsClientOptionsError::ReceiveSize
        ));
    }

    #[nervix_primitives::test]
    async fn preparation_preserves_credentials_file_io_without_rendering_its_path() {
        let missing_path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../docker/nats/no-such-credentials"
        );
        let Err(report) = NatsClientOptions::from_config(
            &nervix_execution::Executor::default(),
            &[
                entry("max_message_size", "1048576"),
                entry("addr", "nats://localhost:4222"),
                entry("credentials_file", missing_path),
            ],
        )
        .await
        else {
            panic!("unavailable or malformed credentials cannot prepare a connection");
        };
        assert!(matches!(
            report.current_context(),
            NatsClientOptionsError::CredentialsFile
        ));
        let source = report
            .downcast_ref::<std::io::Error>()
            .assured("the filesystem failure remains typed");
        assert_eq!(source.kind(), std::io::ErrorKind::NotFound);
        assert_eq!(
            report.to_string(),
            "failed to load the NATS credentials_file"
        );
        assert_eq!(
            format!("{report:#}"),
            "failed to load the NATS credentials_file"
        );
    }

    #[nervix_primitives::test]
    async fn preparation_preserves_the_typed_credentials_decoder_refusal() {
        let seed_path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../docker/nats/auth-user.nk"
        );
        let Err(report) = NatsClientOptions::from_config(
            &nervix_execution::Executor::default(),
            &[
                entry("max_message_size", "1048576"),
                entry("addr", "nats://localhost:4222"),
                entry("credentials_file", seed_path),
            ],
        )
        .await
        else {
            panic!("a credentials file requires a complete JWT and user seed");
        };
        assert!(matches!(
            report.current_context(),
            NatsClientOptionsError::CredentialsFile
        ));
        assert!(matches!(
            report.downcast_ref::<super::authentication::NatsAuthenticationError>(),
            Some(super::authentication::NatsAuthenticationError::Credentials)
        ));
        assert!(!format!("{report:#}").contains(seed_path));
    }

    #[nervix_primitives::test]
    async fn credentials_preparation_runs_one_ordinary_blocking_call_and_releases_its_bytes() {
        let executor = nervix_execution::Executor::default();
        let before = executor.ordinary_blocking().submitted;
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../docker/nats/auth-user.creds"
        );
        let _prepared = NatsClientOptions::from_config(
            &executor,
            &[
                entry("max_message_size", "1048576"),
                entry("addr", "nats://127.0.0.1:1"),
                entry("credentials_file", path),
            ],
        )
        .await
        .expect("valid mounted credentials prepare without connecting");
        assert_eq!(executor.ordinary_blocking().submitted, before + 1);
        assert_eq!(
            executor
                .memory(nervix_execution::MemoryClass::Credentials)
                .reserved_bytes,
            0
        );
    }

    /// The bound on each check's wait for the client to answer the scripted server.
    const CHECK_BOUND: std::time::Duration = std::time::Duration::from_secs(30);

    async fn limited_client(
        addr: &str,
        receive_stop: nervix_connector::ClientReceiveStop,
    ) -> NatsClientOptions {
        NatsClientOptions::from_config(
            &nervix_execution::Executor::default(),
            &[entry("max_message_size", "1048576"), entry("addr", addr)],
        )
        .await
        .assured("a loopback client with a receive limit prepares")
        .stopping_on_receive_limit(receive_stop)
    }

    /// A server greeting the client with a larger `max_payload` than its `max_message_size` is
    /// refused before the client logs in, and the instance's stop names both sizes.
    #[nervix_primitives::test]
    async fn a_server_announcing_more_than_the_receive_limit_stops_the_client_before_its_login() {
        let server = ScriptedServer::start().await;
        let receive_stop = nervix_connector::ClientReceiveStop::default();
        let prepared = limited_client(&server.addr(), receive_stop.clone()).await;
        let (sent, connected) = nervix_primitives::time::timeout(CHECK_BOUND, async {
            futures_util::join!(
                server.announce(2 * 1024 * 1024),
                prepared.options.connect(prepared.address)
            )
        })
        .await
        .assured("the client refuses the server within the check bound");
        assert!(
            sent.is_empty(),
            "a refused server must not see the client's login: {sent:?}"
        );
        assert!(connected.is_err(), "the refused connection fails");
        assert_eq!(
            receive_stop.failure(),
            Some(ClientReceiveLimitExceeded::Announced {
                announced: 2 * 1024 * 1024,
                maximum: 1024 * 1024,
            })
        );
    }

    /// A frame above the client's `max_message_size` stops the client from its size line, naming
    /// the frame's size and the limit, although the server announced exactly the limit.
    #[nervix_primitives::test]
    async fn a_frame_above_the_receive_limit_stops_the_client() {
        let server = ScriptedServer::start().await;
        let receive_stop = nervix_connector::ClientReceiveStop::default();
        let prepared = limited_client(&server.addr(), receive_stop.clone()).await;
        let (mut connection, client) = nervix_primitives::time::timeout(CHECK_BOUND, async {
            futures_util::join!(
                server.accept(1024 * 1024),
                prepared.options.connect(prepared.address)
            )
        })
        .await
        .assured("the client connects within the check bound");
        let _client = client.assured("a server announcing exactly the limit is accepted");

        let payload = 2 * 1024 * 1024;
        let line = connection.send_message_line(payload).await;
        let failure = nervix_primitives::time::timeout(CHECK_BOUND, receive_stop.wait())
            .await
            .assured("the oversized frame stops the client within the check bound");
        // The frame is its line, its payload and two line terminators.
        let required = [line, payload, 4]
            .into_iter()
            .map(|bytes| u128::try_from(bytes).assured("a check's byte count fits u128"))
            .sum();
        assert_eq!(
            failure,
            ClientReceiveLimitExceeded::Frame {
                required,
                maximum: 1024 * 1024,
            }
        );
    }

    /// An updated `INFO` announcing exactly the client's `max_message_size` changes nothing, and
    /// one announcing more stops the client on its open connection, naming both sizes.
    #[nervix_primitives::test]
    async fn an_updated_info_announcing_more_than_the_receive_limit_stops_the_client() {
        let server = ScriptedServer::start().await;
        let receive_stop = nervix_connector::ClientReceiveStop::default();
        let prepared = limited_client(&server.addr(), receive_stop.clone()).await;
        let (mut connection, client) = nervix_primitives::time::timeout(CHECK_BOUND, async {
            futures_util::join!(
                server.accept(1024 * 1024),
                prepared.options.connect(prepared.address)
            )
        })
        .await
        .assured("the client connects within the check bound");
        let _client = client.assured("a server announcing exactly the limit is accepted");

        connection.announce(1024 * 1024).await;
        // The client answers the ping only once it has read the update before it.
        nervix_primitives::time::timeout(CHECK_BOUND, connection.ping_client())
            .await
            .assured("the client answers within the check bound");
        assert_eq!(receive_stop.failure(), None);

        connection.announce(2 * 1024 * 1024).await;
        let failure = nervix_primitives::time::timeout(CHECK_BOUND, receive_stop.wait())
            .await
            .assured("the larger announcement stops the client within the check bound");
        assert_eq!(
            failure,
            ClientReceiveLimitExceeded::Announced {
                announced: 2 * 1024 * 1024,
                maximum: 1024 * 1024,
            }
        );
    }
}
