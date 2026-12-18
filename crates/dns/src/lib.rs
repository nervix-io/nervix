//! Asynchronous host name resolution for the connections a node opens.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** One node's resolver: reading the resolver configuration and hosts file it is given,
//!   reading them again for a node file reload and publishing what they configure to every holder
//!   of the resolver, the answer cache and its TTL bounds, the bound on concurrent lookups, the
//!   typed outcome of every lookup, and the hooks that hand the resolver to the client libraries a
//!   node connects with.
//! - **Depends on.** Hickory's Tokio resolver, the `resolv.conf` grammar, and the DNS hooks of the
//!   client libraries the node's connections are made with: both Reqwest versions, `hyper-util`'s
//!   connector, and Smithy's HTTP client.
//! - **Must not know.** Models, peers, connectors, graphs, or any protocol's retry policy.
//!
//! # Resolution order
//!
//! A literal IPv4 or IPv6 address, bracketed or not, is its own answer and sends no query. Any other
//! host is looked up in the hosts file exactly as written, and an entry there answers alone: no DNS
//! query is sent for it, for either address family. Everything else goes to the configured name
//! servers, completed by the search list according to `ndots`, asking for IPv4 and IPv6 addresses
//! together and answering IPv4 addresses first. A name with a trailing dot is fully qualified and
//! is queried exactly as written.
//!
//! # Bounds
//!
//! Every lookup runs within the budget its caller gives it, so name resolution never outlasts the
//! connection or request deadline it belongs to. At most `dns-concurrent-lookups` DNS lookups run
//! at once; a lookup beyond that waits for a slot inside its own budget. Answers are cached for
//! their DNS TTL, bounded above by one hour for addresses and thirty seconds for a name that does not
//! exist or has no address, in a cache of 4,096 entries. An expired answer is looked up again on the
//! next resolution. The host configuration's `timeout` and `attempts` bound each query to one name
//! server; the caller's budget bounds the lookup as a whole.
//!
//! # Reloads
//!
//! A node file reload reads both files again with the same grammar and settings, and builds the
//! resolver they configure without changing the one in use. Once every file of the reload passed
//! its check, the new configuration is published: every clone of the resolver, the client-library
//! hooks included, resolves through it from its next lookup on, while a lookup already under way
//! finishes with the configuration it started with. The bound on concurrent lookups and the hook
//! budget are the node's settings, not the files', so a reload keeps them. Files that hold what
//! the resolver uses already change nothing, and keep its answer cache; a changed configuration
//! starts with an empty cache.
//!
//! # Client library hooks
//!
//! A client library that resolves hosts itself is handed the resolver through its own DNS hook:
//! Reqwest 0.13 and 0.12, `hyper-util`'s `HttpConnector`, and Smithy's HTTP client. A hook cannot
//! see the deadline of the request it resolves for, so its lookups get the declared hook budget, and
//! the library's own request or connection deadline cancels a lookup sooner. A failed lookup reaches
//! the library as a [`DnsLookupReport`], which keeps the lookup's whole report through the hook's
//! standard-error bound; the library keeps it among the causes of its own connection error, and
//! [`DnsLookupError::find_in`] finds the typed failure there again.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{
    fmt,
    net::{IpAddr, SocketAddr},
    time::Duration,
};

use error_stack::Report;
#[cfg(not(feature = "turmoil"))]
use hickory_resolver::{
    TokioResolver,
    net::{NetError, runtime::TokioRuntimeProvider},
    proto::rr::Name,
};
use indexmap::IndexSet;
#[cfg(not(feature = "turmoil"))]
use meticulous::ResultExt as _;
use nervix_primitives::sync::Arc;
#[cfg(not(feature = "turmoil"))]
use nervix_primitives::{
    publication::ArcSwap,
    sync::{Semaphore, StdArc},
    time::timeout,
};

mod configuration;
mod dial;
#[cfg(not(feature = "turmoil"))]
mod hosts;
mod hyper;
mod lookup;
mod reqwest;
mod settings;
mod smithy;
pub use configuration::{
    DnsConfiguration, DnsConfigurationError, NameServers, SYSTEM_HOSTS_FILE,
    SYSTEM_RESOLVER_CONFIGURATION,
};
pub use dial::{AddressAttempt, LookupShare, OperationBudget};
pub use lookup::{DnsLookupError, DnsLookupFailure, DnsLookupReport};
pub use settings::*;

#[cfg(not(feature = "turmoil"))]
use crate::{
    configuration::{ConfigurationFiles, LoadedConfiguration},
    hosts::HostsTable,
};

/// One node's resolver. Clones share the configuration, the hosts file, the answer cache, and the
/// concurrency bound, and every clone resolves through the configuration a reload published last;
/// the resolver's background tasks end when the last clone is dropped.
#[derive(Clone)]
pub struct DnsResolver {
    inner: Arc<ResolverState>,
}

struct ResolverState {
    /// What the files configure now. A lookup loads it once and finishes with what it loaded.
    #[cfg(not(feature = "turmoil"))]
    configured: ArcSwap<Configured>,
    /// Where the files are, and the settings they are read under, for a reload.
    #[cfg(not(feature = "turmoil"))]
    configuration: DnsConfiguration,
    #[cfg(not(feature = "turmoil"))]
    settings: DnsSettings,
    #[cfg(not(feature = "turmoil"))]
    lookups: Semaphore,
    hook_budget: Duration,
}

/// The resolver and hosts table one read of the files configures.
#[cfg(not(feature = "turmoil"))]
struct Configured {
    dns: TokioResolver,
    hosts: HostsTable,
    files: ConfigurationFiles,
}

#[cfg(not(feature = "turmoil"))]
impl Configured {
    /// Builds the resolver `loaded` configures.
    fn build(loaded: LoadedConfiguration) -> Result<Self, Report<DnsConfigurationError>> {
        let LoadedConfiguration {
            resolver,
            options,
            hosts,
            files,
        } = loaded;
        let mut builder =
            TokioResolver::builder_with_config(resolver, TokioRuntimeProvider::default());
        *builder.options_mut() = options;
        let dns = builder
            .build()
            .map_err(|error| Report::new(DnsConfigurationError::Build).attach_printable(error))?;
        Ok(Self { dns, hosts, files })
    }
}

/// What a reload's check found in the resolver's files: the configuration they build, or nothing
/// when they hold what the resolver uses already.
pub struct PreparedResolution {
    #[cfg(not(feature = "turmoil"))]
    replacement: Option<Configured>,
}

/// Reads `configuration` under `settings` on the blocking pool, so a slow filesystem never stalls
/// the caller's reactor.
#[cfg(not(feature = "turmoil"))]
async fn read_configuration(
    configuration: DnsConfiguration,
    settings: DnsSettings,
) -> Result<LoadedConfiguration, Report<DnsConfigurationError>> {
    let reading =
        nervix_primitives::task::spawn_blocking(move || configuration.read(settings)).await;
    match reading {
        Ok(loaded) => loaded,
        Err(error) => Err(Report::new(DnsConfigurationError::Interrupted).attach_printable(error)),
    }
}

impl DnsResolver {
    /// The configured deadline for client-library hooks without an operation budget.
    pub fn hook_budget(&self) -> Duration {
        self.inner.hook_budget
    }

    /// Read `configuration` and construct the resolver under the caller's resolved `settings`.
    ///
    /// The configuration and hosts files are read on the blocking pool, so a slow filesystem never
    /// stalls the caller's reactor. They are read again only by a node file reload.
    #[cfg(not(feature = "turmoil"))]
    pub async fn load(
        configuration: DnsConfiguration,
        settings: DnsSettings,
    ) -> Result<Self, Report<DnsConfigurationError>> {
        let loaded = read_configuration(configuration.clone(), settings).await?;
        let configured = Configured::build(loaded)?;
        Ok(Self {
            inner: Arc::new(ResolverState {
                configured: ArcSwap::from_pointee(configured),
                configuration,
                settings,
                lookups: Semaphore::new(*settings.concurrent_lookups.value()),
                hook_budget: *settings.hook_lookup_budget.value(),
            }),
        })
    }

    /// Reads both files again and builds the resolver they configure, or finds that they hold what
    /// the resolver uses already. Changes nothing a lookup sees.
    #[cfg(not(feature = "turmoil"))]
    pub async fn prepare_reload(
        &self,
    ) -> Result<PreparedResolution, Report<DnsConfigurationError>> {
        let loaded =
            read_configuration(self.inner.configuration.clone(), self.inner.settings).await?;
        if loaded.files == self.inner.configured.load().files {
            return Ok(PreparedResolution { replacement: None });
        }
        let configured = Configured::build(loaded)?;
        Ok(PreparedResolution {
            replacement: Some(configured),
        })
    }

    /// Publishes a checked configuration for every later lookup of every clone, and returns whether
    /// it changed the configuration. Cannot fail.
    #[cfg(not(feature = "turmoil"))]
    pub fn apply_reload(&self, prepared: PreparedResolution) -> bool {
        let Some(configured) = prepared.replacement else {
            return false;
        };
        self.inner.configured.store(StdArc::new(configured));
        true
    }

    /// The simulation provides every host's resolver configuration, so there is nothing to read.
    #[cfg(feature = "turmoil")]
    pub async fn prepare_reload(
        &self,
    ) -> Result<PreparedResolution, Report<DnsConfigurationError>> {
        Ok(PreparedResolution {})
    }

    /// The simulation provides every host's resolver configuration, so nothing changes.
    #[cfg(feature = "turmoil")]
    pub fn apply_reload(&self, _prepared: PreparedResolution) -> bool {
        false
    }

    /// The simulation provides the resolver configuration for every simulated host.
    #[cfg(feature = "turmoil")]
    pub async fn load(
        _configuration: DnsConfiguration,
        settings: DnsSettings,
    ) -> Result<Self, Report<DnsConfigurationError>> {
        Ok(Self::simulated(settings))
    }

    /// Resolve names through the current simulated host's DNS table and the declared hook budget.
    #[cfg(feature = "turmoil")]
    pub fn simulated(settings: DnsSettings) -> Self {
        Self {
            inner: Arc::new(ResolverState {
                hook_budget: *settings.hook_lookup_budget.value(),
            }),
        }
    }

    /// Every address `host` resolves to now, each paired with `port`, in resolution order.
    ///
    /// The lookup ends within `budget`, including any wait for a lookup slot. A successful result
    /// holds at least one address.
    pub async fn resolve(
        &self,
        host: &str,
        port: u16,
        budget: Duration,
    ) -> Result<Vec<SocketAddr>, Report<DnsLookupError>> {
        let addresses = self.resolve_addresses(host, budget).await?;
        let mut sockets = Vec::with_capacity(addresses.len());
        for ip in addresses {
            sockets.push(SocketAddr::new(ip, port));
        }
        Ok(sockets)
    }

    /// Every address `host` resolves to now, for a client library's DNS hook, which applies the
    /// port itself. The lookup gets the declared hook budget.
    ///
    /// A hook hands its library the report's [`DnsLookupError`] itself rather than the report: the
    /// library needs an error it can keep as a cause, and a caller finds that typed failure again
    /// with [`DnsLookupError::find_in`].
    pub(crate) async fn hook_addresses(
        &self,
        host: &str,
    ) -> Result<IndexSet<IpAddr>, Report<DnsLookupError>> {
        self.resolve_addresses(host, self.inner.hook_budget).await
    }

    #[cfg(not(feature = "turmoil"))]
    async fn resolve_addresses(
        &self,
        host: &str,
        budget: Duration,
    ) -> Result<IndexSet<IpAddr>, Report<DnsLookupError>> {
        let written = unbracketed(host);
        if let Ok(ip) = written.parse::<IpAddr>() {
            return Ok(IndexSet::from([ip]));
        }
        let name = match Name::from_utf8(written) {
            Ok(name) => name,
            Err(error) => {
                let failure = DnsLookupError::new(host, DnsLookupFailure::InvalidName);
                return Err(Report::new(failure).attach_printable(error));
            }
        };
        let configured = self.inner.configured.load_full();
        if let Some(addresses) = configured.hosts.addresses(&name) {
            return Ok(addresses);
        }
        let Ok(queried) = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(budget, self.query(&configured, name))
        )
        .await
        else {
            let failure = DnsLookupError::new(host, DnsLookupFailure::Timeout);
            return Err(Report::new(failure).attach_printable(format!("budget {budget:?}")));
        };
        let addresses = match queried {
            Ok(addresses) => addresses,
            Err(error) => {
                let failure = DnsLookupError::new(host, DnsLookupFailure::of(&error));
                return Err(Report::new(failure).attach_printable(error));
            }
        };
        if addresses.is_empty() {
            let failure = DnsLookupError::new(host, DnsLookupFailure::NoAddresses);
            return Err(Report::new(failure));
        }
        Ok(addresses)
    }

    #[cfg(feature = "turmoil")]
    async fn resolve_addresses(
        &self,
        host: &str,
        _budget: Duration,
    ) -> Result<IndexSet<IpAddr>, Report<DnsLookupError>> {
        let written = unbracketed(host);
        let resolved = nervix_primitives::net::lookup_host((written, 0))
            .await
            .map_err(|error| {
                Report::new(DnsLookupError::new(host, DnsLookupFailure::NameNotFound))
                    .attach_printable(error)
            })?;
        let addresses = resolved.map(|socket| socket.ip()).collect::<IndexSet<_>>();
        if addresses.is_empty() {
            return Err(Report::new(DnsLookupError::new(
                host,
                DnsLookupFailure::NoAddresses,
            )));
        }
        Ok(addresses)
    }

    /// Ask the name servers `configured` names for `name` once a lookup slot is free.
    #[cfg(not(feature = "turmoil"))]
    async fn query(
        &self,
        configured: &Configured,
        name: Name,
    ) -> Result<IndexSet<IpAddr>, NetError> {
        let _slot = self
            .inner
            .lookups
            .acquire()
            .await
            .assured("the resolver never closes its lookup semaphore");
        let lookup = configured.dns.lookup_ip(name).await?;
        let mut addresses = IndexSet::new();
        for ip in lookup.iter() {
            addresses.insert(ip);
        }
        Ok(addresses)
    }
}

impl fmt::Debug for DnsResolver {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("DnsResolver")
    }
}

/// `host` without the brackets that enclose a literal IPv6 address in an authority.
fn unbracketed(host: &str) -> &str {
    let Some(inner) = host.strip_prefix('[') else {
        return host;
    };
    let Some(inner) = inner.strip_suffix(']') else {
        return host;
    };
    inner
}
