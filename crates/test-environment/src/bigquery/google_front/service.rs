//! Outside the layer order: the services of Google's that the front stands in for.
//!
//! - **Owns.** Their names, what each may be shown, the access scopes each accepts, and the ways a
//!   scenario can make one fail.
//! - **Depends on.** The kinds of token the front issues.
//! - **Must not know.** How an answer is built or who asks.

use std::time::Duration;

use super::record::TokenKind;

const SCOPE_CLOUD_PLATFORM: &str = "https://www.googleapis.com/auth/cloud-platform";
const SCOPE_CLOUD_PLATFORM_READ: &str = "https://www.googleapis.com/auth/cloud-platform.read-only";
const SCOPE_IAM: &str = "https://www.googleapis.com/auth/iam";
/// One of the scopes a machine of Compute Engine has by default.
pub(super) const SCOPE_STORAGE_READ: &str = "https://www.googleapis.com/auth/devstorage.read_only";
const SCOPE_BIGQUERY: &str = "https://www.googleapis.com/auth/bigquery";
const SCOPE_BIGQUERY_READ: &str = "https://www.googleapis.com/auth/bigquery.readonly";
const SCOPE_BIGQUERY_INSERT: &str = "https://www.googleapis.com/auth/bigquery.insertdata";

/// A Google service the stand-ins answer for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, strum::Display, strum::EnumString)]
pub enum Service {
    /// The metadata server of the machine, which gives out machine tokens over plain HTTP.
    #[strum(serialize = "metadata server")]
    Metadata,
    /// The IAM Credentials API, which gives out account tokens.
    #[strum(serialize = "IAM service")]
    IamCredentials,
    /// The BigQuery REST API, which describes a table.
    #[strum(serialize = "BigQuery API")]
    BigQuery,
    /// The BigQuery Storage Write API, which appends rows.
    #[strum(serialize = "BigQuery write API")]
    BigQueryStorage,
}

impl Service {
    pub const ALL: [Self; 4] = [
        Self::Metadata,
        Self::IamCredentials,
        Self::BigQuery,
        Self::BigQueryStorage,
    ];

    /// The name every client reaches the service by.
    #[must_use]
    pub const fn host(self) -> &'static str {
        match self {
            Self::Metadata => "metadata.google.internal",
            Self::IamCredentials => "iamcredentials.googleapis.com",
            Self::BigQuery => "bigquery.googleapis.com",
            Self::BigQueryStorage => "bigquerystorage.googleapis.com",
        }
    }

    /// The service every client reaches by the name `host`.
    pub(super) fn named(host: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|service| service.host() == host)
    }

    /// Whether the service answers over TLS.
    pub(super) const fn is_https(self) -> bool {
        !matches!(self, Self::Metadata)
    }

    /// Whether this service may see a token of `kind`.
    pub(super) const fn may_see(self, kind: TokenKind) -> bool {
        match self {
            Self::Metadata => false,
            Self::IamCredentials => matches!(kind, TokenKind::Machine),
            Self::BigQuery | Self::BigQueryStorage => matches!(kind, TokenKind::Account),
        }
    }

    /// The scopes of which a token needs one to use this service as a writer does.
    pub(super) const fn accepted_scopes(self) -> &'static [&'static str] {
        match self {
            Self::Metadata => &[],
            Self::IamCredentials => &[SCOPE_CLOUD_PLATFORM, SCOPE_IAM],
            Self::BigQuery => &[
                SCOPE_BIGQUERY,
                SCOPE_CLOUD_PLATFORM,
                SCOPE_BIGQUERY_READ,
                SCOPE_CLOUD_PLATFORM_READ,
            ],
            Self::BigQueryStorage => &[SCOPE_BIGQUERY, SCOPE_BIGQUERY_INSERT, SCOPE_CLOUD_PLATFORM],
        }
    }
}

/// How a service answers every request until the scenario repairs it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// A connection is taken, but its TLS handshake ends only after the repair.
    HandshakeHeld,
    /// The handshake shows a certificate that no authority the machine trusts has signed.
    Untrusted,
    /// The connection ends at its first request, with a text of the service's choice instead of an
    /// answer.
    EndsConnection,
    /// A request waits for the repair, and then gets its ordinary answer.
    Held,
    /// `307`, pointing at the front's decoy, which is no address of Google's.
    SentElsewhere,
    /// `503`, with the service's error body.
    Unavailable,
    /// `429`, asking the client to wait this long.
    Throttled { retry_after: Duration },
    /// A success whose JSON ends in the middle.
    Truncated,
    /// A success with a token whose lifetime is already over.
    Expired,
    /// A success without the header that marks an answer of the metadata server.
    Unmarked,
    /// A token for the scopes the machine was created with, which do not cover the IAM service.
    NarrowScopes,
    /// `404`, because no service account is attached to the machine.
    NoMachineAccount,
    /// `404`, because nobody created the service account the request names.
    NoSuchAccount,
}

impl Fault {
    /// Whether `service` can answer this way at all.
    pub(super) const fn applies_to(self, service: Service) -> bool {
        match self {
            Self::Held | Self::Unavailable | Self::Throttled { .. } => true,
            Self::HandshakeHeld | Self::Untrusted | Self::EndsConnection => service.is_https(),
            Self::SentElsewhere | Self::Truncated | Self::Expired => {
                matches!(service, Service::Metadata | Service::IamCredentials)
            }
            Self::Unmarked | Self::NarrowScopes | Self::NoMachineAccount => {
                matches!(service, Service::Metadata)
            }
            Self::NoSuchAccount => matches!(service, Service::IamCredentials),
        }
    }

    /// Whether a new connection meets the fault, which no request on an open one would notice.
    pub(super) const fn breaks_connections(self) -> bool {
        matches!(
            self,
            Self::HandshakeHeld | Self::Untrusted | Self::EndsConnection
        )
    }
}
