//! Network configuration shared by the remote authorities of one offline operation.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The resolver and outbound TLS policy that remote authorities share during an operation.
//! - **Depends on.** Nervix DNS, outbound TLS and the primitive for initializing shared state once.
//! - **Must not know.** Provider credentials, wrapping protocols or cluster sessions.

use error_stack::{Result, ResultExt as _};
use nervix_dns::{DnsConfiguration, DnsResolver, DnsSettings};
use nervix_primitives::sync::OnceCell;
use nervix_tls::OutwardTlsPolicy;

use crate::provider::Unavailability;

/// The operator's resolver configuration and the outbound TLS policy.
/// Local operations never initialize a resolver.
#[derive(Debug)]
pub struct Outward {
    configuration: DnsConfiguration,
    network: OnceCell<(DnsResolver, OutwardTlsPolicy)>,
}

impl Outward {
    #[must_use]
    pub fn new(configuration: DnsConfiguration) -> Self {
        Self {
            configuration,
            network: OnceCell::new(),
        }
    }

    pub(super) async fn network(&self) -> Result<&(DnsResolver, OutwardTlsPolicy), Unavailability> {
        self.network
            .get_or_try_init(|| async {
                let resolver =
                    DnsResolver::load(self.configuration.clone(), DnsSettings::default())
                        .await
                        .change_context(Unavailability::SourceUnreachable)?;
                Ok((resolver, OutwardTlsPolicy::default()))
            })
            .await
    }
}
