//! What a remote authority reaches its key service through: the resolver every connection it opens
//! resolves its host with, loaded from its configuration once, when the first remote authority of a
//! run needs it.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Loading the run's resolver once and sharing it with every remote authority of the run.
//! - **Depends on.** The node resolver, its configuration and its settings.
//! - **Must not know.** Authorities, key services, documents or command lines.
//!
//! A local authority opens no connection, so a run that uses only local keys never reads the
//! resolver's files.

use error_stack::Result;
use nervix_dns::{DnsConfiguration, DnsConfigurationError, DnsResolver, DnsSettings};
use nervix_primitives::sync::OnceCell;

/// The resolver of one provisioning run, loaded on first use.
pub struct Outward {
    configuration: DnsConfiguration,
    settings: DnsSettings,
    resolver: OnceCell<DnsResolver>,
}

impl Outward {
    /// The services of a run whose resolver reads `configuration` under `settings`.
    #[must_use]
    pub fn new(configuration: DnsConfiguration, settings: DnsSettings) -> Self {
        Self {
            configuration,
            settings,
            resolver: OnceCell::new(),
        }
    }

    /// The run's resolver, loaded by the first call; a call after a failed load tries again.
    pub async fn resolver(&self) -> Result<DnsResolver, DnsConfigurationError> {
        let resolver = self
            .resolver
            .get_or_try_init(|| DnsResolver::load(self.configuration.clone(), self.settings))
            .await?;
        Ok(resolver.clone())
    }
}

impl std::fmt::Debug for Outward {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Outward")
            .field("resolver_loaded", &self.resolver.initialized())
            .finish_non_exhaustive()
    }
}
