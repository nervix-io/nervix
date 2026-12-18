//! The services a remote wrapping authority reaches its key service through: the governed resolver
//! and the outward TLS policy.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Carrying the resolver's configuration and the TLS policy from the edge that chose
//!   them to the authorities that dial, and loading the resolver when one is opened.
//! - **Depends on.** `nervix-dns`'s resolver and its configuration, and `nervix-tls`'s outward
//!   policy.
//! - **Must not know.** Which edge chose them, command lines or runtime policy.
//!
//! The command line passes its own resolver options and the boundary's default outward policy. The
//! resolver is loaded only when a remote authority is opened, so a command that uses only local
//! keys reads no resolver configuration.

use error_stack::Report;
use nervix_dns::{DnsConfiguration, DnsConfigurationError, DnsResolver, DnsSettings};
use nervix_tls::OutwardTlsPolicy;

/// How a remote authority resolves and secures its connections.
#[derive(Debug, Clone)]
pub struct Outward {
    dns: DnsConfiguration,
    tls: OutwardTlsPolicy,
}

impl Outward {
    #[must_use]
    pub fn new(dns: DnsConfiguration, tls: OutwardTlsPolicy) -> Self {
        Self { dns, tls }
    }

    /// The resolver every connection to a key service and its token endpoint dials through, loaded
    /// from the configuration with the resolver's own default settings, as every client does.
    pub async fn resolver(&self) -> Result<DnsResolver, Report<DnsConfigurationError>> {
        DnsResolver::load(self.dns.clone(), DnsSettings::default()).await
    }

    /// The algorithms every TLS connection to a key service negotiates within.
    #[must_use]
    pub fn tls(&self) -> &OutwardTlsPolicy {
        &self.tls
    }
}
