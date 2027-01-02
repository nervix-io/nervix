//! One live pooled client per named client on this node, shared by every local user of that client.
//!
//! Layer: data plane.
//! Owns: the pooled-client service of the emitter host: the instance behind each named client on
//! this node, whatever connector opened it, the interest its local users hold in it, its optional
//! minimum-connection maintenance, and the wait a user publishes while borrowing a connection.
//! Depends on: the vocabulary that names a domain, a client and a connector, the bounds its
//! statement declares, the resolved client configuration, and the connector contract's pooled
//! client, through which a connector crate says how its client opens.
//! Must not know: any connector crate or driver, which graph node asked for a connection, how a
//! batch is built, or how a schedule was decided.
//!
//! A pool belongs to one named client in one domain on one physical node. Every local emitter of
//! that client borrows from the same instance, which is what makes the declared bounds a property
//! of the transport rather than of whoever happened to open a connection first. The service is
//! keyed by connector kind and generic over the pooled client: the composition root names the pool
//! type of the emitter it opens, and nothing here names a transport. A client whose emitters share
//! something other than connections, such as one sign-in, has the same one instance, without the
//! bounds of a pool.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "named client pools are registered, replaced and retired when their users attach"
    )
)]

use std::any::Any;

use error_stack::{Report, ResultExt as _};
use nervix_connector::{
    ClientPlaces, ClientPlacesUsed, ClientResourceMounts, PooledClient, PooledClientBounds as _,
    PooledClientHost, PooledClientWaits, ResolvedClientConfig,
};
use nervix_models::{ClientPoolBounds, ConnectorKind};
use nervix_primitives::{collections::dash_map::Entry, task::spawn};
use url::Url;

use super::*;

/// Why this node refused to open one client's pooled client before its connector saw it.
///
/// The connector names itself so a diagnostic says whose client was refused, and no variant
/// carries a credential or a complete connection address.
#[derive(Debug, thiserror::Error)]
pub(in crate::runtime) enum OpenClientError {
    /// A configuration entry or address parameter sizes the pool beside the client's `POOL SIZE`.
    #[error(
        "invalid {connector} client configuration: '{key}' sizes the connection pool, which is \
         declared by POOL SIZE MIN ... MAX ... on the client"
    )]
    SizesPool {
        connector: ConnectorKind,
        key: String,
    },
}

/// Reject connector configuration that tries to size the connection pool.
///
/// Capacity is declared once, in the client's `POOL SIZE` clause. A raw entry or address parameter
/// that also sizes the pool is rejected rather than ignored, so an operator never has two
/// disagreeing answers with the winner decided by which driver read which.
fn reject_pool_sizing(
    connector: ConnectorKind,
    config: &[nervix_models::ClientConfigEntry],
) -> Result<(), Report<OpenClientError>> {
    let rejected = |key: &str| {
        Report::new(OpenClientError::SizesPool {
            connector,
            key: key.to_string(),
        })
    };
    for entry in config {
        if nervix_models::ClientPooling::Pooled.reserves_config_key(&entry.key) {
            return Err(rejected(&entry.key));
        }
        // Only an address carries query parameters, and only its parameters can reach a driver's
        // own sizing; other values are opaque strings the driver never parses that way.
        if !entry.key.eq_ignore_ascii_case("addr") {
            continue;
        }
        let Ok(url) = Url::parse(&entry.value) else {
            continue;
        };
        for (key, _) in url.query_pairs() {
            if nervix_models::ClientPooling::Pooled.reserves_config_key(&key) {
                return Err(rejected(&key));
            }
        }
    }
    Ok(())
}

/// Why this node could not supply a shared client.
///
/// A client that could not open keeps its cause beneath it: this node's own refusal of its
/// configuration, or the typed failure of the connector that opens it.
#[derive(Debug, thiserror::Error)]
pub(in crate::runtime) enum SharedClientError {
    #[error("failed to open client '{client}'")]
    Open { client: String },
    #[error("client '{client}' is not a {expected} client")]
    WrongConnector {
        client: String,
        expected: ConnectorKind,
    },
    #[error("request places for client '{client}' disagree with its applied definition")]
    RequestPlaces { client: ClientName },
}

/// The open instance of one named client, as a memory report reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct ObservedClient {
    /// The bounds given to its driver, or `None` when its users share something other than
    /// connections.
    pub(in crate::runtime) pool: Option<ClientPoolBounds>,
}

/// One named client's instance on this node, together with everything it needs to stay usable.
pub(in crate::runtime) struct SharedClient {
    /// The one maintenance task the host runs for a driver that needs help filling its minimum.
    _maintenance: Option<AbortOnDropHandle<()>>,
    /// The pooled client its connector opened, behind the type only that connector's crate and
    /// the composition root name: the shared `Arc` of its [`PooledClient`].
    instance: Box<dyn Any + Send + Sync>,
    /// The bounds given to the live driver, or `None` for an instance without connections of its
    /// own: a client's request places, or the sign-in its emitters share.
    pool: Option<ClientPoolBounds>,
    /// The rendered resource mount this instance reads its TLS material from.
    ///
    /// The instance outlives every individual user, so the mount is held here rather than by the
    /// user that happened to resolve it first, and is released when the instance closes.
    _mounts: Option<Arc<ClientResourceMounts>>,
}

impl SharedClient {
    /// The pooled client behind this client as connector `K`'s, or an error naming the mismatch.
    fn pooled<K: PooledClient>(
        &self,
        client: &ClientName,
    ) -> Result<Arc<K>, Report<SharedClientError>> {
        match self.instance.downcast_ref::<Arc<K>>() {
            Some(pooled) => Ok(pooled.clone()),
            None => Err(Report::new(SharedClientError::WrongConnector {
                client: client.as_str().to_string(),
                expected: K::CONNECTOR,
            })),
        }
    }
}

/// One slot of the registry: the instance and the number of local users holding it open.
pub(in crate::runtime) struct SharedClientSlot {
    /// Built once however many users race to be first, so a burst of emitters starting together
    /// opens one pool rather than one pool each.
    instance: StdArc<nervix_primitives::sync::OnceCell<StdArc<SharedClient>>>,
    users: usize,
}

/// The registry key of a shared client instance on this node.
///
/// Pooled connector clients are isolated by their mounted resource version so a live mount rebind
/// opens a fresh pool generation for reloaded emitters while any peer finishing an in-flight
/// operation on the previous version keeps its old pool open until its lease drops. Shared
/// `MAX REQUESTS` places stay keyed by client alone so concurrent generations share one limit.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(in crate::runtime) enum SharedClientKey {
    Pooled {
        client: DomainNodeRef,
        mount_version: Option<u64>,
    },
    RequestPlaces(DomainNodeRef),
}

impl SharedClientKey {
    pub(in crate::runtime) fn pooled(
        domain: &DomainName,
        name: &ClientName,
        mount_version: Option<u64>,
    ) -> Self {
        Self::Pooled {
            client: DomainNodeRef::node_in(domain.clone(), ModelKind::Client, name.clone()),
            mount_version,
        }
    }

    pub(in crate::runtime) fn request_places(domain: &DomainName, name: &ClientName) -> Self {
        Self::RequestPlaces(DomainNodeRef::node_in(
            domain.clone(),
            ModelKind::Client,
            name.clone(),
        ))
    }
}

/// One local user's interest in this node's shared instance of a client.
///
/// A lease starts before its emitter waits for the pool to open and ends when startup is cancelled,
/// open fails, or the emitter is done with the pool. The last release closes the instance and
/// releases the connections and the resource mount together.
pub(in crate::runtime) struct SharedClientLease {
    runtime: Runtime,
    key: SharedClientKey,
    /// Retains this user's slot through initialization and its published pool through use.
    instance: StdArc<nervix_primitives::sync::OnceCell<StdArc<SharedClient>>>,
}

impl Drop for SharedClientLease {
    fn drop(&mut self) {
        self.runtime.release_shared_client(&self.key);
    }
}

/// One emitter's lease on its client's pooled client, as its connector's type.
pub(in crate::runtime) struct LeasedPooledClient<K> {
    /// The node's shared instance, which the emitter writes through.
    pub(in crate::runtime) pooled: Arc<K>,
    /// The emitter's interest in that instance, given back when it is dropped.
    pub(in crate::runtime) interest: SharedClientLease,
}

/// What a graph node is waiting for while it holds no connection yet.
///
/// `DESCRIBE` reads this, so an emitter blocked on a full pool reports the wait instead of looking
/// idle next to a connection it does not have.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct PoolWait {
    pub(in crate::runtime) client: ClientName,
    pub(in crate::runtime) since: Instant,
    kind: ClientWaitKind,
}

#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) enum ClientWaitKind {
    Connection,
    Request,
}

impl PoolWait {
    /// How this wait reads in `DESCRIBE`, naming the client and how long the node has waited.
    pub(in crate::runtime) fn describe(&self) -> String {
        let waited = Duration::from_secs(self.since.elapsed().as_secs());
        let place = match self.kind {
            ClientWaitKind::Connection => "connection",
            ClientWaitKind::Request => "request place",
        };
        format!(
            "waiting for a {place} from client '{}' for {}",
            self.client.as_str(),
            humantime::format_duration(waited)
        )
    }
}

/// Publication retained by one pooled emitter. Its connector serializes connection borrows.
pub(in crate::runtime) struct PoolWaitSlot {
    client: ClientName,
    active: ArcSwapOption<PoolWait>,
    interactions: EmitterInteractionMetrics,
    kind: ClientWaitKind,
}

impl PoolWaitSlot {
    fn new(
        client: ClientName,
        interactions: EmitterInteractionMetrics,
        kind: ClientWaitKind,
    ) -> Self {
        Self {
            client,
            active: ArcSwapOption::empty(),
            interactions,
            kind,
        }
    }
}

/// One pooled emitter's wait publication, which its lease publishes its checkouts' waits through.
///
/// Registry interest follows the emitter lifetime, independently of individual connection borrows.
pub(in crate::runtime) struct PoolWaitRegistration {
    pub(in crate::runtime) slot: Arc<PoolWaitSlot>,
    runtime: Runtime,
    key: DomainNodeUnitRef,
}

impl PooledClientWaits for PoolWaitRegistration {
    /// Publishes the wait of a checkout the pool did not answer at once. A checkout that is ready
    /// never reaches this, so it performs no publication or registry operation.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "a pending checkout publishes its wait through the emitter's retained slot"
        )
    )]
    fn begin(&self, since: Instant) {
        self.slot.active.store(Some(StdArc::new(PoolWait {
            client: self.slot.client.clone(),
            since,
            kind: self.slot.kind,
        })));
    }

    /// Records the wait and clears its publication: on success, failure or cancellation of the
    /// checkout that published it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "an answered or abandoned checkout records and withdraws its wait through \
                      the emitter's retained slot"
        )
    )]
    fn end(&self, since: Instant) {
        self.slot.interactions.record_pool_wait(since.elapsed());
        self.slot.active.store(None);
    }
}

impl Drop for PoolWaitRegistration {
    fn drop(&mut self) {
        self.runtime
            .inner
            .pool_waits
            .remove_if(&self.key, |_, current| Arc::ptr_eq(current, &self.slot));
    }
}

impl Runtime {
    /// This node's shared instance of `client` as connector `K`'s pooled client, opening it on
    /// first local use with `bounds`.
    ///
    /// The instance is built from the first user's resolved configuration. Every pool-capable
    /// client renders the same configuration for all of its users, so the instance a later user
    /// joins is the one its own configuration describes.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "emitter installation retains one shared-client lease for its configuration"
        )
    )]
    pub(in crate::runtime) async fn lease_shared_client<K: PooledClient>(
        &self,
        domain: &DomainName,
        client: &EmitterClientSpec,
        bounds: K::Bounds,
    ) -> Result<LeasedPooledClient<K>, Report<SharedClientError>> {
        let name = &client.name;
        let key = SharedClientKey::pooled(domain, name, client.config.mount_version());
        let interest = self.retain_shared_client(key);
        let shared = interest
            .instance
            .get_or_try_init(|| self.open_shared_client::<K>(name, bounds, &client.config))
            .await?;
        let pooled = shared.pooled::<K>(name)?;
        Ok(LeasedPooledClient { pooled, interest })
    }

    /// The node's shared request limit for a client. Mount-only live reloads share this limit
    /// across generations; structural client alterations still drain local users before changing
    /// the maximum.
    pub(in crate::runtime) async fn lease_request_places(
        &self,
        domain: &DomainName,
        client: &ClientName,
        maximum: std::num::NonZeroU32,
    ) -> Result<LeasedPooledClient<ClientPlaces>, Report<SharedClientError>> {
        let key = SharedClientKey::request_places(domain, client);
        let interest = self.retain_shared_client(key);
        let shared = interest
            .instance
            .get_or_init(|| async {
                StdArc::new(SharedClient {
                    _maintenance: None,
                    instance: Box::new(Arc::new(ClientPlaces::new(maximum))),
                    pool: None,
                    _mounts: None,
                })
            })
            .await;
        let Some(places) = shared.instance.downcast_ref::<Arc<ClientPlaces>>() else {
            return Err(Report::new(SharedClientError::RequestPlaces {
                client: client.clone(),
            }));
        };
        let expected =
            usize::try_from(maximum.get()).assured("a native connector count fits usize");
        if places.maximum() != expected {
            return Err(Report::new(SharedClientError::RequestPlaces {
                client: client.clone(),
            }));
        }
        Ok(LeasedPooledClient {
            pooled: places.clone(),
            interest,
        })
    }

    /// Reads this node's running and waiting requests for a named client without leasing it.
    pub(crate) fn client_request_places(
        &self,
        domain: &DomainName,
        client: &ClientName,
    ) -> Option<ClientPlacesUsed> {
        let key = SharedClientKey::request_places(domain, client);
        let slot = self.inner.shared_clients.get(&key)?;
        let shared = slot.instance.get()?;
        let places = shared.instance.downcast_ref::<Arc<ClientPlaces>>()?;
        Some(places.used())
    }

    /// Read the open instance of a named client without opening one or retaining a lease.
    #[cfg_attr(
        nervix_lint,
        nervix::context(observer, reason = "a memory report reads one local shared client")
    )]
    pub(in crate::runtime) fn observed_client(
        &self,
        domain: &DomainName,
        client: &ClientName,
    ) -> Option<ObservedClient> {
        let target = DomainNodeRef::node_in(domain.clone(), ModelKind::Client, client.clone());
        for entry in self.inner.shared_clients.iter() {
            let SharedClientKey::Pooled { client, .. } = entry.key() else {
                continue;
            };
            if client == &target
                && let Some(shared) = entry.value().instance.get()
            {
                return Some(ObservedClient { pool: shared.pool });
            }
        }
        None
    }

    fn retain_shared_client(&self, key: SharedClientKey) -> SharedClientLease {
        let instance = {
            let mut slot = self
                .inner
                .shared_clients
                .entry(key.clone())
                .or_insert_with(|| SharedClientSlot {
                    instance: StdArc::new(nervix_primitives::sync::OnceCell::new()),
                    users: 0,
                });
            slot.users = slot
                .users
                .checked_add(1)
                .assured("a node holds far fewer clients open than usize can count");
            StdArc::clone(&slot.instance)
        };

        // The lease owns the interest before the open can suspend, including while another
        // emitter is opening the same pool.
        SharedClientLease {
            runtime: self.clone(),
            key,
            instance,
        }
    }

    /// Build the pooled client behind one pool-capable client, as its connector opens it.
    async fn open_shared_client<K: PooledClient>(
        &self,
        name: &ClientName,
        bounds: K::Bounds,
        resolved: &ResolvedClientConfig,
    ) -> Result<StdArc<SharedClient>, Report<SharedClientError>> {
        let unopened = || SharedClientError::Open {
            client: name.as_str().to_string(),
        };
        let config = resolved.entries.as_slice();
        let pool = bounds.pool();
        if pool.is_some() {
            reject_pool_sizing(K::CONNECTOR, config).change_context_lazy(unopened)?;
        }
        // A pool opens before any emitter of its client exists, so it takes the node's services
        // here rather than from an emitter's handle.
        let host = PooledClientHost::new(
            self.dns().cloned(),
            self.inner.executor.clone(),
            self.outward_tls().clone(),
        );
        // A connector states its own open failure, and the client names which one could not open.
        let pooled = K::open(config, bounds, &host)
            .await
            .change_context_lazy(unopened)?;
        let maintenance = match pooled.minimum_maintenance() {
            Some(work) => {
                let mounts = resolved.mounts.clone();
                let task = spawn(async move {
                    // Aborting is asynchronous. Keep the paths alive until the work actually ends.
                    let _mounts = mounts;
                    work.await;
                });
                Some(AbortOnDropHandle::new(task))
            }
            None => None,
        };
        Ok(StdArc::new(SharedClient {
            _maintenance: maintenance,
            instance: Box::new(Arc::new(pooled)),
            pool,
            _mounts: resolved.mounts.clone(),
        }))
    }

    /// Give back one user's interest, closing the instance once the last one leaves.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "emitter teardown releases its exact shared-client lease"
        )
    )]
    fn release_shared_client(&self, key: &SharedClientKey) {
        let Entry::Occupied(mut entry) = self.inner.shared_clients.entry(key.clone()) else {
            return;
        };
        let slot = entry.get_mut();
        slot.users = slot
            .users
            .checked_sub(1)
            .verified("a lease is created only after its slot took an interest");
        if slot.users == 0 {
            // Remove under the entry guard so a new writer cannot join between the check and the
            // removal. The lease still retains the pool until the guard has been released.
            drop(entry.remove());
        }
    }

    /// Register one pooled emitter's stable wait publication for observers.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "emitter installation retains one pool-wait publication slot"
        )
    )]
    pub(in crate::runtime) fn register_pool_wait(
        &self,
        waiter: DomainNodeUnitRef,
        client: ClientName,
        interactions: EmitterInteractionMetrics,
    ) -> PoolWaitRegistration {
        self.register_client_wait(waiter, client, interactions, ClientWaitKind::Connection)
    }

    pub(in crate::runtime) fn register_client_wait(
        &self,
        waiter: DomainNodeUnitRef,
        client: ClientName,
        interactions: EmitterInteractionMetrics,
        kind: ClientWaitKind,
    ) -> PoolWaitRegistration {
        let slot = Arc::new(PoolWaitSlot::new(client, interactions, kind));
        self.inner.pool_waits.insert(waiter.clone(), slot.clone());
        PoolWaitRegistration {
            slot,
            runtime: self.clone(),
            key: waiter,
        }
    }

    pub(in crate::runtime) fn pool_wait(&self, waiter: &DomainNodeUnitRef) -> Option<PoolWait> {
        let slot = self.inner.pool_waits.get(waiter)?;
        let wait = slot.active.load_full()?;
        Some((*wait).clone())
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_connector::{HostServiceError, PooledClientLease};
    use nervix_connector_fake::{
        FakePooledClient, FakePooledClientError, OtherFakePooledClient, REFUSE_OPEN,
        RESOLVE_THROUGH_NODE,
    };
    use nervix_models::ClientConfigEntry;

    use super::*;

    fn assert_pool_outcomes(slot: &PoolWaitSlot, expected: u64) {
        let suffix = format!("total={expected}");
        assert!(slot.interactions.describe_lines().iter().any(|line| {
            line.starts_with("nervix_emitter_pool_waits_total{") && line.ends_with(&suffix)
        }));
    }

    fn pool_metrics(runtime: &Runtime) -> EmitterInteractionMetrics {
        runtime.inner.metrics.register_emitter_interactions(
            &domain("pool_wait"),
            &named::<EmitterName>("emitter"),
            Unit::SINGLE,
            None,
            nervix_models::EmitterEntityKind::Postgres(nervix_models::PostgresEmitterEntity::Table),
        )
    }

    fn bounds() -> ClientPoolBounds {
        ClientPoolBounds::new(0, nonzero_ext::nonzero!(1u32)).assured("zero is below one")
    }

    fn client(name: &str, entries: &[(&str, &str)]) -> EmitterClientSpec {
        EmitterClientSpec {
            name: named(name),
            config: ResolvedClientConfig {
                entries: entries
                    .iter()
                    .map(|(key, value)| ClientConfigEntry {
                        key: key.to_string(),
                        value: value.to_string(),
                    })
                    .collect(),
                mounts: None,
            },
        }
    }

    fn client_key(name: &str) -> SharedClientKey {
        SharedClientKey::pooled(&domain("pool_wait"), &named::<ClientName>(name), None)
    }

    #[derive(Default)]
    struct MaintenanceSignals {
        scheduled: AtomicUsize,
        started: Notify,
        finished: Notify,
        stopped: AtomicBool,
    }

    struct RunningMaintenance(Arc<MaintenanceSignals>);

    impl Drop for RunningMaintenance {
        fn drop(&mut self) {
            self.0.stopped.store(true, Ordering::SeqCst);
            self.0.finished.notify_one();
        }
    }

    #[derive(Default)]
    struct MaintainedPool {
        signals: Arc<MaintenanceSignals>,
    }

    impl nervix_connector::ConnectorDeclarations for MaintainedPool {
        const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames =
            nervix_models::defined_names(Self::CONNECTOR);
    }

    #[async_trait::async_trait]
    impl PooledClient for MaintainedPool {
        const CONNECTOR: ConnectorKind = ConnectorKind::MySql;
        type Bounds = ClientPoolBounds;
        type OpenError = FakePooledClientError;

        async fn open(
            _config: &[ClientConfigEntry],
            _bounds: ClientPoolBounds,
            _host: &PooledClientHost,
        ) -> Result<Self, Report<Self::OpenError>> {
            Ok(Self::default())
        }

        fn minimum_maintenance(&self) -> Option<impl Future<Output = ()> + Send + 'static> {
            self.signals.scheduled.fetch_add(1, Ordering::SeqCst);
            let signals = self.signals.clone();
            Some(async move {
                let _running = RunningMaintenance(signals.clone());
                signals.started.notify_one();
                std::future::pending().await
            })
        }
    }

    // The diagnostic workload runs in a fresh process and installs the detector before the
    // ordinary async test entry point constructs its runtime, whose fault injection state holds
    // a tracked lock.
    #[cfg(feature = "deloxide")]
    #[test]
    fn diagnostic_shared_pool_maintenance_ends_with_its_last_lease() {
        let directory = std::env::var_os("NERVIX_DEADLOCK_EVIDENCE_DIRECTORY")
            .map(nervix_deadlock::EvidenceDirectory::new);
        nervix_deadlock::DiagnosticRun::start(directory)
            .assured("the shared pool maintenance diagnostic process starts its detector once");
        shared_pool_maintenance_ends_with_its_last_lease();
    }

    #[nervix_primitives::test]
    async fn shared_pool_maintenance_ends_with_its_last_lease() {
        let runtime = Runtime::new();
        let domain = domain("pool_wait");
        let spec = client("database", &[]);
        let bounds = ClientPoolBounds::new(1, nonzero_ext::nonzero!(1u32))
            .assured("the maintenance pool has a fixed size of one");
        let first = runtime
            .lease_shared_client::<MaintainedPool>(&domain, &spec, bounds)
            .await
            .assured("the first emitter starts the shared pool");
        let second = runtime
            .lease_shared_client::<MaintainedPool>(&domain, &spec, bounds)
            .await
            .assured("the second emitter takes its own lease on that pool");

        assert!(Arc::ptr_eq(&first.pooled, &second.pooled));
        let pooled = first.pooled.clone();
        let signals = &pooled.signals;
        let bound = Duration::from_secs(30);
        nervix_primitives::time::timeout(bound, signals.started.notified())
            .await
            .assured("the host runs the shared pool's maintenance");
        assert_eq!(signals.scheduled.load(Ordering::SeqCst), 1);

        drop(first);
        assert!(!signals.stopped.load(Ordering::SeqCst));
        drop(second);

        nervix_primitives::time::timeout(bound, signals.finished.notified())
            .await
            .assured("dropping the last lease stops its maintenance task");
        assert!(signals.stopped.load(Ordering::SeqCst));
        assert!(
            !runtime
                .inner
                .shared_clients
                .contains_key(&client_key("database"))
        );
    }

    struct PendingPool;

    impl nervix_connector::ConnectorDeclarations for PendingPool {
        const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames =
            nervix_models::defined_names(Self::CONNECTOR);
    }

    #[async_trait::async_trait]
    impl PooledClient for PendingPool {
        const CONNECTOR: ConnectorKind = ConnectorKind::MySql;
        type Bounds = ClientPoolBounds;
        type OpenError = FakePooledClientError;

        async fn open(
            _config: &[ClientConfigEntry],
            _bounds: ClientPoolBounds,
            _host: &PooledClientHost,
        ) -> Result<Self, Report<Self::OpenError>> {
            std::future::pending().await
        }
    }

    #[nervix_primitives::test]
    async fn cancelling_a_pool_open_releases_its_interest() {
        let runtime = Runtime::new();
        let domain = domain("pool_wait");
        let spec = client("database", &[]);
        let key = client_key("database");
        let mut opening =
            Box::pin(runtime.lease_shared_client::<PendingPool>(&domain, &spec, bounds()));
        assert!(futures_util::poll!(&mut opening).is_pending());
        assert!(runtime.inner.shared_clients.contains_key(&key));

        drop(opening);

        assert!(
            !runtime.inner.shared_clients.contains_key(&key),
            "cancelling the opener must release the pool slot so a later client can open it"
        );

        let later = runtime
            .lease_shared_client::<OtherFakePooledClient>(&domain, &spec, bounds())
            .await
            .assured("a later writer can open a fresh pool");
        drop(later);
        assert!(!runtime.inner.shared_clients.contains_key(&key));
    }

    #[nervix_primitives::test]
    async fn cancelling_a_pool_wait_releases_only_that_writers_interest() {
        let runtime = Runtime::new();
        let domain = domain("pool_wait");
        let spec = client("database", &[]);
        let key = client_key("database");
        let mut opening =
            Box::pin(runtime.lease_shared_client::<PendingPool>(&domain, &spec, bounds()));
        assert!(futures_util::poll!(&mut opening).is_pending());

        let mut cancelled = Box::pin(runtime.lease_shared_client::<OtherFakePooledClient>(
            &domain,
            &spec,
            bounds(),
        ));
        let mut waiting = Box::pin(runtime.lease_shared_client::<OtherFakePooledClient>(
            &domain,
            &spec,
            bounds(),
        ));
        assert!(futures_util::poll!(&mut cancelled).is_pending());
        assert!(futures_util::poll!(&mut waiting).is_pending());
        drop(cancelled);
        let users = runtime
            .inner
            .shared_clients
            .get(&key)
            .assured("the opener and remaining waiter still hold interests")
            .users;
        assert_eq!(users, 2, "only the cancelled waiter gave up its interest");

        drop(opening);
        let first = waiting
            .await
            .assured("a waiting writer can open the pool after the opener is cancelled");
        let next = runtime
            .lease_shared_client::<OtherFakePooledClient>(&domain, &spec, bounds())
            .await
            .assured("the next writer joins the open pool");
        assert!(Arc::ptr_eq(&first.pooled, &next.pooled));
        drop(first);
        assert!(runtime.inner.shared_clients.contains_key(&key));
        drop(next);
        assert!(!runtime.inner.shared_clients.contains_key(&key));
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn shuttle_a_pool_release_racing_a_new_writer_keeps_one_live_slot() {
        nervix_model_harness::shuttle::check_dfs(
            || {
                shuttle::future::block_on(async {
                    let runtime = Runtime::new();
                    let domain = domain("pool_wait");
                    let spec = client("database", &[]);
                    let first = runtime
                        .lease_shared_client::<OtherFakePooledClient>(&domain, &spec, bounds())
                        .await
                        .assured("the first writer opens the pool");
                    let releasing = spawn(async move { drop(first) });
                    let joined = runtime
                        .lease_shared_client::<OtherFakePooledClient>(&domain, &spec, bounds())
                        .await
                        .assured("a writer can acquire while the first releases");
                    releasing
                        .await
                        .assured("the first writer released its claim");
                    let next = runtime
                        .lease_shared_client::<OtherFakePooledClient>(&domain, &spec, bounds())
                        .await
                        .assured("a later writer acquires the registered pool");
                    assert!(
                        Arc::ptr_eq(&joined.pooled, &next.pooled),
                        "the registered pool must still be the one the joining writer holds"
                    );
                    drop(joined);
                    drop(next);
                    assert!(
                        !runtime
                            .inner
                            .shared_clients
                            .contains_key(&client_key("database"))
                    );
                });
            },
            Some(128),
        );
    }

    /// A lease on a scripted pool whose waits the emitter `key` publishes through this node.
    fn waiting_lease(
        runtime: &Runtime,
        key: &DomainNodeUnitRef,
        pooled: Arc<FakePooledClient>,
    ) -> (PooledClientLease<FakePooledClient>, Arc<PoolWaitSlot>) {
        let registration =
            runtime.register_pool_wait(key.clone(), named("database"), pool_metrics(runtime));
        let slot = registration.slot.clone();
        (PooledClientLease::new(pooled, registration, ()), slot)
    }

    #[nervix_primitives::test]
    async fn retained_pool_wait_reports_only_pending_borrows_and_clears_on_cancel() {
        let runtime = Runtime::new();
        let key = DomainNodeUnitRef::single(DomainNodeRef::node_in(
            domain("pool_wait"),
            ModelKind::Emitter,
            named::<EmitterName>("emitter"),
        ));
        let opened = runtime
            .lease_shared_client::<FakePooledClient>(
                &domain("pool_wait"),
                &client("database", &[]),
                bounds(),
            )
            .await
            .assured("the scripted pool opens");
        let (lease, slot) = waiting_lease(&runtime, &key, opened.pooled.clone());
        for _ in 0..100 {
            assert_eq!(lease.checkout(std::future::ready(7)).await, 7);
        }
        assert!(slot.active.load().is_none());
        assert_pool_outcomes(&slot, 0);
        let (sender, receiver) = oneshot::channel::<u8>();
        let mut borrow = Box::pin(lease.checkout(receiver));
        std::future::poll_fn(|context| {
            assert!(borrow.as_mut().poll(context).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let waiting = runtime
            .pool_wait(&key)
            .assured("the pending borrow is visible to DESCRIBE");
        assert_eq!(waiting.client, named::<ClientName>("database"));
        sender.send(9).assured("the borrow retains its receiver");
        assert_eq!(borrow.await.assured("the connection borrow succeeds"), 9);
        assert!(slot.active.load().is_none());
        assert_pool_outcomes(&slot, 1);
        let mut borrow = Box::pin(lease.checkout(std::future::pending::<()>()));
        std::future::poll_fn(|context| {
            assert!(borrow.as_mut().poll(context).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        assert!(slot.active.load().is_some());
        drop(borrow);
        assert!(slot.active.load().is_none());
        assert_pool_outcomes(&slot, 2);
        let (sender, receiver) = oneshot::channel::<()>();
        let mut failed = Box::pin(lease.checkout(receiver));
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(failed.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        drop(sender);
        assert!(failed.await.is_err());
        assert_pool_outcomes(&slot, 3);
        assert!(
            lease
                .checkout(std::future::ready(Err::<(), ()>(())))
                .await
                .is_err()
        );
        assert_pool_outcomes(&slot, 3);
        drop(lease);
        assert!(runtime.pool_wait(&key).is_none());
        assert!(!runtime.inner.pool_waits.contains_key(&key));
    }

    #[test]
    fn pool_registration_teardown_preserves_a_replacement_emitter() {
        let runtime = Runtime::new();
        let key = DomainNodeUnitRef::single(DomainNodeRef::node_in(
            domain("pool_wait"),
            ModelKind::Emitter,
            named::<EmitterName>("emitter"),
        ));
        let first =
            runtime.register_pool_wait(key.clone(), named("database"), pool_metrics(&runtime));
        let replacement =
            runtime.register_pool_wait(key.clone(), named("database"), pool_metrics(&runtime));
        drop(first);
        let since = Instant::now();
        replacement.begin(since);
        assert!(runtime.pool_wait(&key).is_some());
        replacement.end(since);
        drop(replacement);
        assert!(!runtime.inner.pool_waits.contains_key(&key));
    }

    #[nervix_primitives::test]
    async fn local_emitters_of_one_client_share_one_instance_until_the_last_lets_it_go() {
        let runtime = Runtime::new();
        let spec = client("database", &[("addr", "db.internal")]);
        let first = runtime
            .lease_shared_client::<FakePooledClient>(&domain("pool_wait"), &spec, bounds())
            .await
            .assured("the first local emitter opens the pool");
        let second = runtime
            .lease_shared_client::<FakePooledClient>(&domain("pool_wait"), &spec, bounds())
            .await
            .assured("a later local emitter joins the pool");

        assert!(
            Arc::ptr_eq(&first.pooled, &second.pooled),
            "both emitters borrow from the one instance of their client"
        );
        assert_eq!(first.pooled.opening.config, spec.config.entries);
        assert_eq!(first.pooled.opening.bounds, bounds());
        let key = client_key("database");
        drop(first);
        assert!(
            runtime.inner.shared_clients.contains_key(&key),
            "removing one emitter preserves the pool for the other"
        );
        drop(second);
        assert!(
            !runtime.inner.shared_clients.contains_key(&key),
            "the last lease closes the instance"
        );
    }

    #[nervix_primitives::test]
    async fn a_client_another_connector_opened_is_refused_by_name_and_keeps_its_users() {
        let runtime = Runtime::new();
        let spec = client("database", &[]);
        let opened = runtime
            .lease_shared_client::<FakePooledClient>(&domain("pool_wait"), &spec, bounds())
            .await
            .assured("the scripted pool opens");

        let Err(refused) = runtime
            .lease_shared_client::<OtherFakePooledClient>(&domain("pool_wait"), &spec, bounds())
            .await
        else {
            panic!("a client is the pooled client of the one connector that opened it");
        };

        assert!(matches!(
            refused.current_context(),
            SharedClientError::WrongConnector { client, expected }
                if client == "database" && *expected == ConnectorKind::MySql
        ));
        // The refused lease gave its interest back, and the user that holds the client keeps it.
        let key = client_key("database");
        assert!(runtime.inner.shared_clients.contains_key(&key));
        drop(opened);
        assert!(!runtime.inner.shared_clients.contains_key(&key));
    }

    #[nervix_primitives::test]
    async fn a_pool_that_fails_to_open_keeps_its_typed_cause_beneath_its_client_and_is_retried() {
        let runtime = Runtime::new();
        let refusing = client("cache", &[(REFUSE_OPEN, "")]);
        let Err(error) = runtime
            .lease_shared_client::<FakePooledClient>(&domain("pool_wait"), &refusing, bounds())
            .await
        else {
            panic!("the configuration scripts a refusal");
        };

        assert!(matches!(
            error.current_context(),
            SharedClientError::Open { client } if client == "cache"
        ));
        assert_eq!(
            error
                .frames()
                .find_map(|frame| frame.downcast_ref::<FakePooledClientError>()),
            Some(&FakePooledClientError::Refused),
            "the connector's own failure stays beneath the client that could not open"
        );
        // The failed open gave its interest back and left nothing behind, so the next user opens
        // the client again from its own configuration.
        assert!(
            !runtime
                .inner
                .shared_clients
                .contains_key(&client_key("cache"))
        );
        runtime
            .lease_shared_client::<FakePooledClient>(
                &domain("pool_wait"),
                &client("cache", &[]),
                bounds(),
            )
            .await
            .assured("the next user retries the open");
    }

    #[nervix_primitives::test]
    async fn a_pool_that_dials_by_name_reports_a_missing_node_resolver_beneath_its_client() {
        let error = Runtime::default()
            .lease_shared_client::<FakePooledClient>(
                &domain("pool_wait"),
                &client("cache", &[(RESOLVE_THROUGH_NODE, "")]),
                bounds(),
            )
            .await
            .err()
            .assured("a pool that resolves through its node requires the node resolver");

        assert!(matches!(
            error.current_context(),
            SharedClientError::Open { client } if client == "cache"
        ));
        assert_eq!(
            error
                .frames()
                .find_map(|frame| frame.downcast_ref::<HostServiceError>()),
            Some(&HostServiceError::DnsNotInstalled)
        );
    }

    #[nervix_primitives::test]
    async fn configuration_that_sizes_the_pool_is_refused_before_its_connector_opens() {
        let runtime = Runtime::new();
        for (entries, sizing_key) in [
            (vec![("pool_max", "8")], "pool_max"),
            (
                vec![("addr", "db://db.internal/app?pool_max=8")],
                "pool_max",
            ),
        ] {
            let Err(error) = runtime
                .lease_shared_client::<FakePooledClient>(
                    &domain("pool_wait"),
                    &client("database", &entries),
                    bounds(),
                )
                .await
            else {
                panic!("capacity is declared once, by POOL SIZE on the client");
            };

            assert!(matches!(
                error.current_context(),
                SharedClientError::Open { client } if client == "database"
            ));
            let cause = error
                .frames()
                .find_map(|frame| frame.downcast_ref::<OpenClientError>())
                .assured("the node's own refusal stays beneath the client");
            assert!(matches!(
                cause,
                OpenClientError::SizesPool { connector, key }
                    if *connector == ConnectorKind::Postgres && key == sizing_key
            ));
            assert_eq!(
                cause.to_string(),
                format!(
                    "invalid POSTGRES client configuration: '{sizing_key}' sizes the connection \
                     pool, which is declared by POOL SIZE MIN ... MAX ... on the client"
                )
            );
            assert!(
                error.downcast_ref::<FakePooledClientError>().is_none(),
                "the connector never saw the refused configuration"
            );
        }
    }

    #[nervix_primitives::test]
    async fn shared_pool_isolates_mount_versions_while_sharing_request_places() {
        let runtime = Runtime::new();
        let domain = domain("pool_wait");
        let spec_for_version = |version: u64| EmitterClientSpec {
            name: named("database"),
            config: ResolvedClientConfig {
                entries: Vec::new(),
                mounts: Some(Arc::new(
                    nervix_connector::ClientResourceMounts::with_version(
                        tempfile::tempdir().assured("tempdir for mount version test"),
                        std::collections::BTreeMap::new(),
                        version,
                    ),
                )),
            },
        };
        let v1_spec = spec_for_version(1);
        let v2_spec = spec_for_version(2);
        let bounds = ClientPoolBounds::new(1, nonzero_ext::nonzero!(1u32))
            .assured("the maintenance pool has a fixed size of one");

        let v1_first = runtime
            .lease_shared_client::<MaintainedPool>(&domain, &v1_spec, bounds)
            .await
            .assured("the first v1 emitter opens generation 1");
        let v1_second = runtime
            .lease_shared_client::<MaintainedPool>(&domain, &v1_spec, bounds)
            .await
            .assured("a second v1 emitter shares generation 1");
        assert!(Arc::ptr_eq(&v1_first.pooled, &v1_second.pooled));

        let v2_first = runtime
            .lease_shared_client::<MaintainedPool>(&domain, &v2_spec, bounds)
            .await
            .assured("a reloaded v2 emitter opens an isolated generation 2 pool");
        assert!(
            !Arc::ptr_eq(&v1_first.pooled, &v2_first.pooled),
            "reloading to mount version 2 must isolate pooled connections from mount version 1"
        );

        let v1_signals = v1_first.pooled.signals.clone();
        let v2_signals = v2_first.pooled.signals.clone();
        let bound = Duration::from_secs(30);
        nervix_primitives::time::timeout(bound, v1_signals.started.notified())
            .await
            .assured("generation 1 maintenance starts");
        nervix_primitives::time::timeout(bound, v2_signals.started.notified())
            .await
            .assured("generation 2 maintenance starts");

        let places_before = runtime
            .lease_request_places(
                &domain,
                &named::<ClientName>("database"),
                nonzero_ext::nonzero!(2u32),
            )
            .await
            .assured("first request-places lease succeeds");
        let places_after = runtime
            .lease_request_places(
                &domain,
                &named::<ClientName>("database"),
                nonzero_ext::nonzero!(2u32),
            )
            .await
            .assured("second request-places lease succeeds");
        assert!(
            Arc::ptr_eq(&places_before.pooled, &places_after.pooled),
            "MAX REQUESTS concurrency places remain shared across client mount generations"
        );
        drop(places_before);
        drop(places_after);

        drop(v1_first);
        drop(v1_second);
        nervix_primitives::time::timeout(bound, v1_signals.finished.notified())
            .await
            .assured("dropping the last generation 1 lease retires generation 1");
        assert!(v1_signals.stopped.load(Ordering::SeqCst));
        assert!(
            !v2_signals.stopped.load(Ordering::SeqCst),
            "retiring generation 1 must not disturb generation 2"
        );
        assert!(
            !runtime
                .inner
                .shared_clients
                .contains_key(&SharedClientKey::pooled(
                    &domain,
                    &named::<ClientName>("database"),
                    Some(1),
                ))
        );
        assert!(
            runtime
                .inner
                .shared_clients
                .contains_key(&SharedClientKey::pooled(
                    &domain,
                    &named::<ClientName>("database"),
                    Some(2),
                ))
        );

        drop(v2_first);
        nervix_primitives::time::timeout(bound, v2_signals.finished.notified())
            .await
            .assured("dropping the last generation 2 lease retires generation 2");
    }
}
