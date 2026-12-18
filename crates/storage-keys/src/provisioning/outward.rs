//! Network configuration shared by the remote authorities of one offline operation.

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
                        .map_err(|_| Unavailability::SourceUnreachable)?;
                Ok((resolver, OutwardTlsPolicy::default()))
            })
            .await
    }
}
