//! The resolver a peer's advertised host name goes through before the transport dials it.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Passing peer lookups to the node's resolver.
//! - **Depends on.** The node's resolver in `nervix-dns`.
//! - **Must not know.** Sockets, TLS, HTTP/2, peer identity, or transport operations.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{net::SocketAddr, time::Duration};

use error_stack::Report;
use nervix_dns::{DnsLookupError, DnsResolver};

/// Resolves the host a peer advertised into the addresses the transport dials.
///
/// Production resolves through the node's Hickory resolver, whose cache and configuration belong
/// to the node that loaded it. The simulation build resolves through the simulated host's own DNS
/// table and never constructs a production resolver.
#[derive(Clone)]
pub struct PeerResolver {
    dns: DnsResolver,
}

impl PeerResolver {
    /// Resolve peers through `dns`, the resolver this node loaded at startup.
    pub fn new(dns: DnsResolver) -> Self {
        Self { dns }
    }

    /// Every address `host` resolves to now, each with `port`, in resolution order, within
    /// `budget`. A successful result holds at least one address.
    pub(crate) async fn resolve(
        &self,
        host: &str,
        port: u16,
        budget: Duration,
    ) -> Result<Vec<SocketAddr>, Report<DnsLookupError>> {
        self.dns.resolve(host, port, budget).await
    }
}

#[cfg(feature = "turmoil")]
impl PeerResolver {
    /// Resolve peers through the simulated host's DNS table.
    pub fn simulated() -> Self {
        Self::new(DnsResolver::simulated(nervix_dns::DnsSettings::default()))
    }
}
