//! The token each of an emitter's requests to BigQuery carries.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Which token authorizes the next request, the mounted file's or the one of the
//!   client's service account, whether an open append stream may go on with the token it was
//!   opened with, and which of the service account's tokens BigQuery no longer accepts.
//! - **Depends on.** The client's sign-in settings, the access token a mounted file holds, and the
//!   client's shared sign-in with the lease the host took on it.
//! - **Must not know.** How a service account's token is obtained or renewed, or what a request
//!   asks of BigQuery.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the authorization of one BigQuery emitter's requests"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        executor,
        pool,
        reason = "the authorization reads a mounted token file on the bounded executor, or takes \
                  the sign-in the host shares between the client's emitters"
    )
)]

use error_stack::{Report, ResultExt as _};
use nervix_connector::{
    EmitterHost, EmitterOpenError, EmitterStartResult, EntityVerificationError, PooledClientLease,
};
use nervix_models::{ConnectorKind, Timestamp};
use nervix_primitives::sync::Arc;

use crate::{
    config::{AccessToken, SignInSettings, invalid_configuration},
    sign_in::{BigQuerySignIn, HeldToken, TokenMark, TokenNumber},
};

const BIGQUERY: ConnectorKind = ConnectorKind::BigQuery;

/// What one emitter authorizes its requests to BigQuery with.
pub(crate) enum Authorization {
    /// The token the client's mounted file held when the emitter opened. Nervix does not know when
    /// it expires, and only a new version of the file replaces it.
    TokenFile(Arc<AccessToken>),
    /// The tokens of the client's service account.
    ServiceAccount {
        sign_in: PooledClientLease<BigQuerySignIn>,
        /// The last token BigQuery refused this emitter, which it asks for no more.
        refused: Option<TokenNumber>,
    },
}

/// The token of one request.
pub(crate) enum RequestToken {
    TokenFile(Arc<AccessToken>),
    ServiceAccount(Arc<HeldToken>),
}

impl RequestToken {
    pub(crate) fn value(&self) -> &AccessToken {
        match self {
            Self::TokenFile(token) => token,
            Self::ServiceAccount(token) => &token.value,
        }
    }

    /// What tells this token from the service account's others, or nothing for a file's token,
    /// which has no others.
    pub(crate) fn mark(&self) -> Option<TokenMark> {
        match self {
            Self::TokenFile(_) => None,
            Self::ServiceAccount(token) => Some(token.mark),
        }
    }
}

impl Authorization {
    /// Prepares the way `settings` say the client signs in: reads its token file, or takes the
    /// sign-in all its emitters on this node share. Neither asks Google anything.
    pub(crate) async fn open(
        settings: &SignInSettings,
        host: &EmitterHost,
    ) -> EmitterStartResult<Self> {
        match settings {
            SignInSettings::TokenFile(path) => {
                let token = AccessToken::read_on_executor(&host.executor(), path.clone())
                    .await
                    .map_err(invalid_configuration)?;
                Ok(Self::TokenFile(Arc::new(token)))
            }
            SignInSettings::WorkloadServiceAccount(_) => {
                let sign_in =
                    host.pool::<BigQuerySignIn>()
                        .change_context(EmitterOpenError::Initialize {
                            connector: BIGQUERY.keyword(),
                        })?;
                Ok(Self::ServiceAccount {
                    sign_in,
                    refused: None,
                })
            }
        }
    }

    /// The token the next request carries. A service account's token can take a sign-in first,
    /// whose failure says what Google refused or why it did not answer.
    pub(crate) async fn token(
        &self,
        host: &EmitterHost,
    ) -> Result<RequestToken, Report<EntityVerificationError>> {
        match self {
            Self::TokenFile(token) => Ok(RequestToken::TokenFile(token.clone())),
            Self::ServiceAccount { sign_in, refused } => {
                let token = sign_in.client().current(host, *refused).await?;
                Ok(RequestToken::ServiceAccount(token))
            }
        }
    }

    /// Whether the stream that was opened with the token of `opened_with` may take another append
    /// at `now`. A stream keeps that token for as long as it is open, so it ends where the token
    /// is due for renewal or BigQuery has refused it.
    pub(crate) fn admits(&self, opened_with: Option<TokenMark>, now: Timestamp) -> bool {
        match (self, opened_with) {
            (Self::ServiceAccount { refused, .. }, Some(mark)) => mark.is_usable(*refused, now),
            (Self::TokenFile(_) | Self::ServiceAccount { .. }, _) => true,
        }
    }

    /// Notes that BigQuery no longer accepts the token of `mark`, so the next request carries
    /// another one. A file's token stays, because the emitter has no other.
    pub(crate) fn refuse(&mut self, mark: Option<TokenMark>) {
        if let (Self::ServiceAccount { refused, .. }, Some(mark)) = (self, mark) {
            *refused = Some(mark.number);
        }
    }
}
