//! Signing in to BigQuery as a Google service account, through the identity of the node's machine.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The one sign-in all emitters of a named client share on a node: opening it from the
//!   client's settings, and the current token of the client's service account with the error an
//!   emitter reports where there is none.
//! - **Depends on.** The connector contract's pooled client and HTTP client, the node's resolver
//!   and outward TLS policy, and the private modules for the exchange, its failures and the
//!   renewal.
//! - **Must not know.** What a token is used for, BigQuery's tables and appends, or how the host
//!   keeps and shares the sign-in.
//!
//! A machine on Google Cloud has an identity of its own, which Google's metadata server on that
//! machine vouches for. The sign-in exchanges it for a short-lived token of the account the client
//! names, and BigQuery sees that second token only. Google decides who may make the exchange, so
//! no node keeps a secret for it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the sign-in one BigQuery client shares on a node"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        dns,
        metrics,
        tls_policy,
        reason = "the sign-in resolves Google's services through the node DNS resolver, reaches \
                  them under the node outward TLS policy, and records each of its requests"
    )
)]

mod exchange;
mod failure;
mod renewal;
#[cfg(test)]
pub(crate) mod scripted;

use async_trait::async_trait;
use error_stack::{Report, ResultExt as _};
use nervix_connector::{
    ClientConfigError, ClientConfigReader, ConfiguredDeadline, ConnectorDeclarations,
    ConnectorDefinedNames, EmitterHost, EmitterOpenError, EntityVerificationError,
    HttpClientConfig, PooledClient, PooledClientHost, WithoutPool,
};
use nervix_connector_bigquery_declarations::{
    BigQueryDeclarations, ServiceAccountEmail, WORKLOAD_SERVICE_ACCOUNT,
};
use nervix_models::{ClientConfigEntry, ConnectorKind};
use nervix_primitives::sync::{Arc, StdArc};
use tracing::debug;

pub(crate) use self::renewal::{HeldToken, TokenMark, TokenNumber};
use self::{
    exchange::{GoogleServices, SignInExchange, SignInServices},
    renewal::TokenRenewal,
};
use crate::{
    config::{BigQuerySettings, SignInSettings, invalid_configuration},
    transport::http2_windows,
};

const BIGQUERY: ConnectorKind = ConnectorKind::BigQuery;

/// The sign-in every emitter of one BigQuery client shares on a node.
///
/// The host opens it once per named client and keeps it while an emitter leases it, so a client
/// that changes signs in anew and a token never outlives the settings it was granted for.
pub struct BigQuerySignIn {
    account: ServiceAccountEmail,
    exchange: SignInExchange,
    renewal: TokenRenewal,
}

impl BigQuerySignIn {
    /// Whether the client of `config` signs in this way rather than with a token file.
    pub fn serves(config: &[ClientConfigEntry]) -> bool {
        ClientConfigReader::for_connector::<BigQueryDeclarations>(config)
            .optional(&WORKLOAD_SERVICE_ACCOUNT)
            .is_some()
    }

    /// A sign-in as `account` that asks `services` and has `timeout` for each exchange.
    pub(crate) fn through(
        account: ServiceAccountEmail,
        services: StdArc<dyn SignInServices>,
        timeout: ConfiguredDeadline,
    ) -> Self {
        let exchange = SignInExchange::new(&account, services, timeout);
        Self {
            account,
            exchange,
            renewal: TokenRenewal::new(timeout),
        }
    }

    /// The account's current token for a request an emitter is about to make, other than
    /// `refused`, which BigQuery no longer accepts.
    ///
    /// Only an emitter that is about to make a request asks, so nothing signs in while the
    /// client's emitters are idle. `host` records the requests of an exchange this emitter
    /// carries out itself.
    pub(crate) async fn current(
        &self,
        host: &EmitterHost,
        refused: Option<TokenNumber>,
    ) -> Result<Arc<HeldToken>, Report<EntityVerificationError>> {
        let exchange = |deadline| async move {
            let granted = self.exchange.run(host, deadline).await?;
            debug!(
                account = %self.account,
                expires = %granted.expires,
                "signed in to Google as the BigQuery client's service account"
            );
            Ok(granted)
        };
        match self.renewal.current(refused, exchange).await {
            Ok(token) => Ok(token),
            Err(failure) => Err(failure.report(&self.account)),
        }
    }
}

impl ConnectorDeclarations for BigQuerySignIn {
    const DEFINED_NAMES: ConnectorDefinedNames = BigQueryDeclarations::DEFINED_NAMES;
}

#[async_trait]
impl PooledClient for BigQuerySignIn {
    const CONNECTOR: ConnectorKind = BIGQUERY;

    type Bounds = WithoutPool;
    type OpenError = EmitterOpenError;

    /// Prepares the sign-in without asking Google anything. The first emitter with something to
    /// send makes the first exchange.
    async fn open(
        config: &[ClientConfigEntry],
        _bounds: WithoutPool,
        host: &PooledClientHost,
    ) -> Result<Self, Report<EmitterOpenError>> {
        let settings = BigQuerySettings::parse(config)?;
        let SignInSettings::WorkloadServiceAccount(account) = settings.sign_in else {
            return Err(invalid_configuration(Report::new(
                ClientConfigError::MissingRequired {
                    connector: BIGQUERY,
                    key: WORKLOAD_SERVICE_ACCOUNT.name.to_owned(),
                },
            )));
        };
        let dns = host.dns().change_context(EmitterOpenError::Initialize {
            connector: BIGQUERY.keyword(),
        })?;
        let reader = ClientConfigReader::for_connector::<BigQueryDeclarations>(config);
        let client = HttpClientConfig::new(reader, BIGQUERY.keyword(), &dns, host.tls_policy())
            .with_connect_deadline(settings.connect_timeout)
            .with_http2_windows(http2_windows())
            .build()
            .map_err(invalid_configuration)?;
        let services =
            GoogleServices::new(client, settings.connect_timeout, settings.request_timeout);
        Ok(Self::through(
            account,
            StdArc::new(services),
            settings.request_timeout,
        ))
    }
}
