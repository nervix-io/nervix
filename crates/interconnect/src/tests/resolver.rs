//! The identity and peer resolver every library test transport is built with.
//!
//! Layer: test harness.
//!
//! - **Owns.** A transport identity advertising `localhost` with the join terms every test transport
//!   shares, a resolver that answers it without a name server, and resolvers over other hosts files
//!   and name servers.
//! - **Depends on.** `nervix-dns` in production builds and the simulated resolver in the Turmoil
//!   build.
//! - **Must not know.** What the tests that use them check.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

#[cfg(not(feature = "turmoil"))]
use std::net::SocketAddr;
use std::time::Duration;

#[cfg(not(feature = "turmoil"))]
use meticulous::ResultExt as _;
use nervix_models::{ClusterNodeName, PrerequisiteTimings, RaftLogDurability};
#[cfg(not(feature = "turmoil"))]
use tempfile::tempdir;

use crate::{JoinTerms, PeerResolver, TransportIdentity};

pub(crate) fn localhost_identity(cluster_id: &str, node_id: ClusterNodeName) -> TransportIdentity {
    TransportIdentity {
        cluster_id: cluster_id.to_string(),
        node_id,
        advertised_host: "localhost".to_string(),
        join_terms: test_join_terms(),
    }
}

/// The join terms every test transport brings unless a test gives it others, so their handshakes
/// accept each other.
pub(crate) fn test_join_terms() -> JoinTerms {
    JoinTerms {
        durability: RaftLogDurability::FsyncEveryAppend,
        timings: PrerequisiteTimings {
            raft_heartbeat_interval: Duration::from_millis(250),
            gossip_interval: Duration::from_millis(500),
            clock_skew_tolerance: Duration::from_millis(500),
        },
    }
}

/// A resolver that answers `localhost` from its own hosts file and asks no name server.
#[cfg(not(feature = "turmoil"))]
pub(crate) async fn test_resolver() -> PeerResolver {
    resolver_over(
        "127.0.0.1 localhost\n",
        SocketAddr::from(([192, 0, 2, 53], 53)),
    )
    .await
}

/// A resolver that answers every name of the hosts file `hosts` itself and asks `name_server` for
/// any other.
#[cfg(not(feature = "turmoil"))]
pub(crate) async fn resolver_over(hosts: &str, name_server: SocketAddr) -> PeerResolver {
    let files = tempdir().assured("a temporary directory can be created");
    let resolver_configuration = files.path().join("resolv.conf");
    let hosts_file = files.path().join("hosts");
    std::fs::write(&resolver_configuration, "nameserver 192.0.2.53\n")
        .assured("the test resolver configuration can be written");
    std::fs::write(&hosts_file, hosts).assured("the test hosts file can be written");
    let dns = nervix_dns::DnsResolver::load(
        nervix_dns::DnsConfiguration {
            resolver_configuration,
            hosts_file,
            name_servers: nervix_dns::NameServers::Explicit(vec![name_server]),
        },
        nervix_dns::DnsSettings::default(),
    )
    .await
    .assured("the test resolver configuration is valid");
    PeerResolver::new(dns)
}

/// The simulated host's resolver.
#[cfg(feature = "turmoil")]
pub(crate) async fn test_resolver() -> PeerResolver {
    PeerResolver::simulated()
}
