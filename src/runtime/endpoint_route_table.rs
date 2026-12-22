//! Published server endpoint definitions and ingestor intake lifetimes.
//!
//! Layer: data plane.
//! - **Owns.** Whole-table endpoint publication, the exact lifetime of each bound intake, and the
//!   hostnames whose previous owners go on answering until the next ones do.
//! - **Depends on.** Typed domain identities, prepared endpoint metadata, the hostnames a plan holds
//!   and publication primitives.
//! - **Must not know.** Decoding, request transport, graph planning, or ingestor task scheduling.
//!
//! What a route publishes and which intakes it reaches are two facts. A domain's execution declares
//! the routes, and a revision publishes the declarations of every domain at once. An ingestor binds
//! its intake whenever it starts and ends it whenever it stops. The table keeps every lifetime that
//! can still admit a request, on a published route or not, and derives from both what a request
//! reaches. No route therefore keeps an intake its declaration no longer names, and no teardown,
//! retry or called-off stop brings a declaration back that the installed revision does not make.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{
    cmp::Ordering as Comparison,
    collections::{BTreeMap, BTreeSet},
};

use ahash::{HashMap, HashMapExt as _};
use nervix_connector_websockets::CompiledSignalingProtocol;
use nervix_primitives::{
    publication::{ArcSwap, ArcSwapOption, Guard},
    sync::{
        Arc, CancellationToken, StdArc,
        atomic::{AtomicU64, Ordering},
    },
    task::{TaskTracker, TaskTrackerToken},
};
use sorted_vec::SortedVec;

use super::{
    DomainName, DomainNodeRef, EndpointType, HttpRouteKey, RoutedEndpoint,
    endpoint::normalize_http_host,
};
use crate::registry::HeldHostname;

/// A source's identity and optional intake stay shared across every published route it binds.
pub(super) struct EndpointBinding<T> {
    inner: Arc<EndpointBindingLifetime<T>>,
}

struct EndpointBindingLifetime<T> {
    #[cfg_attr(
        nervix_lint,
        nervix::identity(node, reason = "endpoint intake belongs to this domain node")
    )]
    identity: DomainNodeRef,
    /// When the route table created this lifetime, relative to every other it created. A route
    /// keeps its bindings in this order, so a binding that a later publication puts on a route
    /// again takes its place there, and the first failure of a request stays the one of the
    /// earliest binding.
    sequence: u64,
    intake: ArcSwapOption<T>,
    handoffs: TaskTracker,
    interrupted: CancellationToken,
    /// Whether this lifetime stands in for an ingestor whose source stopped while the ingestor's
    /// quiesce was engaged. It admits requests only into that quiesce, and the ingestor's next
    /// source replaces it on every route when it binds.
    stands_in: bool,
    /// The stand-in this lifetime handed over to when its source stopped while its ingestor's
    /// quiesce was engaged. Set before this lifetime ends, and never cleared, so a request that
    /// still holds it reaches the stand-in.
    successor: ArcSwapOption<EndpointBinding<T>>,
}

impl<T> Clone for EndpointBinding<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

/// Bindings compare by their creation sequence, which the one route table that creates them makes
/// unique, so equal bindings are the same lifetime.
impl<T> PartialEq for EndpointBinding<T> {
    fn eq(&self, other: &Self) -> bool {
        self.inner.sequence == other.inner.sequence
    }
}

impl<T> Eq for EndpointBinding<T> {}

impl<T> PartialOrd for EndpointBinding<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Comparison> {
        Some(self.cmp(other))
    }
}

impl<T> Ord for EndpointBinding<T> {
    fn cmp(&self, other: &Self) -> Comparison {
        self.inner.sequence.cmp(&other.inner.sequence)
    }
}

impl<T> EndpointBinding<T> {
    pub(super) fn identity(&self) -> &DomainNodeRef {
        &self.inner.identity
    }

    /// Looks at the published intake for readiness and request metadata: this lifetime's own while
    /// its source runs, the stand-in's once the source stopped inside its ingestor's quiesce, and
    /// none once it ended any other way.
    pub(super) fn intake(&self) -> Guard<Option<StdArc<T>>> {
        let intake = self.inner.intake.load();
        if intake.is_some() {
            return intake;
        }
        match &*self.inner.successor.load() {
            Some(stand_in) => stand_in.intake(),
            None => intake,
        }
    }

    /// Borrows the intake until this request finishes its handoff. The tracker counts the token
    /// before checking its closed bit, so a close either counts this handoff or refuses it. A
    /// lifetime that handed over to a stand-in names it before it closes, so a request this
    /// lifetime refuses then borrows from the stand-in, which never hands over in its turn.
    pub(super) fn borrow_for_handoff(
        &self,
    ) -> Option<(Guard<Option<StdArc<T>>>, TaskTrackerToken)> {
        let intake = self.inner.intake.load();
        if intake.is_some() {
            let handoff = self.inner.handoffs.token();
            if !self.inner.handoffs.is_closed() {
                return Some((intake, handoff));
            }
        }
        self.inner.successor.load().as_ref()?.borrow_for_handoff()
    }

    /// Whether this lifetime stands in for an ingestor whose source stopped inside its quiesce.
    fn stands_in(&self) -> bool {
        self.inner.stands_in
    }

    fn close_admission(&self) {
        self.inner.handoffs.close();
        self.inner.intake.store(None);
    }

    /// The source closed admission. Wait for the requests that already borrowed its intake.
    pub(super) async fn wait_for_handoffs(&self) {
        self.inner.handoffs.wait().await;
    }

    /// Ends admission and interrupts requests that still depend on this exact lifetime.
    pub(super) fn interrupt(&self) {
        self.close_admission();
        self.inner.interrupted.cancel();
    }

    /// Whether this source lifetime ended, after which no route publishes it again.
    fn has_ended(&self) -> bool {
        self.inner.intake.load().is_none()
    }

    /// Whether this is a stand-in of `identity`.
    fn stands_in_for(&self, identity: &DomainNodeRef) -> bool {
        self.stands_in() && self.identity() == identity
    }

    /// Whether this is a source of the same identity as `binding`, other than `binding` itself.
    fn is_other_source_of(&self, binding: &Self) -> bool {
        !self.stands_in() && self.identity() == binding.identity() && self != binding
    }

    /// Resolves if an enforced end interrupts this exact lifetime.
    pub(super) async fn interrupted(&self) {
        self.inner.interrupted.cancelled().await;
    }
}

/// One immutable resolved route, retained by a request or an entire WebSocket connection.
pub(crate) struct EndpointIntakeRoute<T> {
    definitions: BTreeMap<DomainName, RoutedEndpoint>,
    selected: RoutedEndpoint,
    /// In the order the route table created them.
    bindings: SortedVec<EndpointBinding<T>>,
}

impl<T> Clone for EndpointIntakeRoute<T> {
    fn clone(&self) -> Self {
        Self {
            definitions: self.definitions.clone(),
            selected: self.selected.clone(),
            bindings: self.bindings.clone(),
        }
    }
}

impl<T> EndpointIntakeRoute<T> {
    pub(crate) fn endpoint_type(&self) -> EndpointType {
        self.selected.kind.endpoint_type()
    }

    pub(crate) fn signaling_protocol(&self) -> Option<&Arc<CompiledSignalingProtocol>> {
        self.selected.kind.signaling_protocol()
    }

    pub(super) fn bindings(&self) -> &[EndpointBinding<T>] {
        &self.bindings
    }

    /// The route `definitions` declare, which reaches no intake yet. None when nothing declares it.
    fn declared(definitions: BTreeMap<DomainName, RoutedEndpoint>) -> Option<Self> {
        // WebSocket routing takes precedence when domains publish both transport kinds. Among
        // definitions of that kind, domain order makes signaling selection deterministic.
        let mut websockets = definitions
            .values()
            .filter(|definition| definition.kind.endpoint_type() == EndpointType::Websockets);
        let selected = match websockets.next() {
            Some(definition) => definition,
            None => definitions.values().next()?,
        };
        let selected = selected.clone();
        Some(Self {
            definitions,
            selected,
            bindings: SortedVec::new(),
        })
    }
}

/// What a request finds for its host and path in the node's current route publication.
pub(crate) enum EndpointResolution<R> {
    /// The published route, which the request retains for its whole lifetime.
    Routed(R),
    /// The node installed its routes, and no domain publishes one for this host and path.
    Unrouted,
    /// The node has installed no revision since it started, so an absent route may still be one
    /// the cluster binds: the request is refused as temporarily unavailable, never as missing.
    Uninstalled,
}

#[cfg(test)]
impl<R> EndpointResolution<R> {
    /// The published route, or `None` for either kind of absence.
    pub(crate) fn into_route(self) -> Option<R> {
        match self {
            Self::Routed(route) => Some(route),
            Self::Unrouted | Self::Uninstalled => None,
        }
    }
}

/// Whether the table holds every route of an installed revision, so that a missing route is final.
#[derive(Clone, Copy, Default)]
enum RouteTableInstallation {
    /// No revision was installed since the node started or since the runtime cleared the table.
    #[default]
    Awaiting,
    /// A revision installed every domain's routes; later revisions keep the table current.
    Installed,
}

/// What the domains of one revision declare for one hostname: for each path, the definition of every
/// domain that declares it.
#[derive(Clone, Default)]
struct HostDefinitions {
    paths: HashMap<String, BTreeMap<DomainName, RoutedEndpoint>>,
}

impl HostDefinitions {
    fn declare(&mut self, path: &str, domain: &DomainName, definition: &RoutedEndpoint) {
        self.paths
            .entry(path.to_owned())
            .or_default()
            .insert(domain.clone(), definition.clone());
    }

    fn definition(&self, path: &str, domain: &DomainName) -> Option<&RoutedEndpoint> {
        self.paths.get(path)?.get(domain)
    }

    fn withdraw(&mut self, domain: &DomainName) {
        self.paths.retain(|_, definitions| {
            definitions.remove(domain);
            !definitions.is_empty()
        });
    }
}

/// Every published route by host and path, with the intakes each reaches.
struct PublishedHosts<T> {
    hosts: HashMap<String, HashMap<String, Arc<EndpointIntakeRoute<T>>>>,
}

impl<T> Default for PublishedHosts<T> {
    fn default() -> Self {
        Self {
            hosts: HashMap::new(),
        }
    }
}

impl<T> Clone for PublishedHosts<T> {
    fn clone(&self) -> Self {
        Self {
            hosts: self.hosts.clone(),
        }
    }
}

impl<T> PublishedHosts<T> {
    fn route(&self, host: &str, path: &str) -> Option<&Arc<EndpointIntakeRoute<T>>> {
        self.hosts.get(host)?.get(path)
    }

    /// Whether the route of `key` publishes a definition of `domain`.
    fn declares(&self, key: &HttpRouteKey, domain: &DomainName) -> bool {
        match self.route(&key.host, &key.path) {
            Some(route) => route.definitions.contains_key(domain),
            None => false,
        }
    }

    /// Publishes `definitions` as the whole route set of `host`, which reaches no intake yet. A
    /// host without a definition is not published.
    fn declare(&mut self, host: &str, definitions: HostDefinitions) {
        let mut paths = HashMap::with_capacity(definitions.paths.len());
        for (path, definitions) in definitions.paths {
            if let Some(route) = EndpointIntakeRoute::declared(definitions) {
                paths.insert(path, Arc::new(route));
            }
        }
        if paths.is_empty() {
            self.hosts.remove(host);
        } else {
            self.hosts.insert(host.to_owned(), paths);
        }
    }

    /// Puts `lifetime` on the route of `key` if the route publishes a definition of its domain.
    fn attach(&mut self, key: &HttpRouteKey, lifetime: &BoundLifetime<T>) {
        if !self.declares(key, &lifetime.binding.identity().domain) {
            return;
        }
        if let Some(paths) = self.hosts.get_mut(&key.host)
            && let Some(route) = paths.get_mut(&key.path)
        {
            Arc::make_mut(route)
                .bindings
                .insert(lifetime.binding.clone());
        }
    }

    /// Takes `lifetime` off every route it is on.
    fn detach(&mut self, lifetime: &BoundLifetime<T>) {
        for key in lifetime.keys.iter() {
            if let Some(paths) = self.hosts.get_mut(&key.host)
                && let Some(route) = paths.get_mut(&key.path)
                && route.bindings().contains(&lifetime.binding)
            {
                Arc::make_mut(route)
                    .bindings
                    .retain(|binding| binding != &lifetime.binding);
            }
        }
    }

    /// Takes every definition and binding of `domain` off the routes.
    fn withdraw(&mut self, domain: &DomainName) {
        self.hosts.retain(|_, paths| {
            paths.retain(|_, route| {
                if !route.definitions.contains_key(domain) {
                    return true;
                }
                let mut definitions = route.definitions.clone();
                definitions.remove(domain);
                let Some(mut remaining) = EndpointIntakeRoute::declared(definitions) else {
                    return false;
                };
                for binding in route.bindings() {
                    if &binding.identity().domain != domain {
                        remaining.bindings.insert(binding.clone());
                    }
                }
                *route = Arc::new(remaining);
                true
            });
            !paths.is_empty()
        });
    }
}

/// A lifetime that can still admit a request, with every route its ingestor reads from.
struct BoundLifetime<T> {
    binding: EndpointBinding<T>,
    keys: Arc<[HttpRouteKey]>,
}

impl<T> Clone for BoundLifetime<T> {
    fn clone(&self) -> Self {
        Self {
            binding: self.binding.clone(),
            keys: self.keys.clone(),
        }
    }
}

impl<T> BoundLifetime<T> {
    /// Whether a source that still admits requests for `host` runs under this lifetime.
    fn answers(&self, host: &str) -> bool {
        !self.binding.stands_in()
            && !self.binding.has_ended()
            && self.keys.iter().any(|key| key.host == host)
    }
}

/// A hostname whose previous owners go on answering, and what it publishes once the next ones do.
#[derive(Clone)]
struct HeldHost {
    /// The domains whose routes on the hostname stay as they were.
    parties: BTreeSet<DomainName>,
    /// The ingestors of the parties that those routes reach.
    serving: BTreeSet<DomainNodeRef>,
    /// The ingestors that each need a source on the hostname before it switches.
    awaited: BTreeSet<DomainNodeRef>,
    /// What the revision declares for the hostname.
    next: HostDefinitions,
}

/// The hostnames of the installed revision that wait for their next owners.
#[derive(Clone, Default)]
struct HeldHosts {
    hosts: BTreeMap<String, HeldHost>,
    /// The ingestors the revision dropped. They run on only to answer the hostnames above.
    released: BTreeSet<DomainNodeRef>,
}

impl HeldHosts {
    /// Whether a published route of `host` may reach `ingestor`.
    fn admits(&self, host: &str, ingestor: &DomainNodeRef) -> bool {
        if let Some(held) = self.hosts.get(host)
            && held.parties.contains(&ingestor.domain)
        {
            return held.serving.contains(ingestor);
        }
        !self.released.contains(ingestor)
    }
}

/// Whether requests resolve the routes a domain declares.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum RouteVisibility {
    Published,
    /// The domain is stopping. Its intakes keep their lifetimes for the requests they admitted,
    /// and the routes keep the stand-ins an ingestor's quiesce left on them.
    Withheld,
}

/// The routes one domain's execution declares.
pub(super) struct DomainRoutes {
    pub(super) visibility: RouteVisibility,
    pub(super) definitions: HashMap<HttpRouteKey, RoutedEndpoint>,
}

/// The endpoint routes of one installed revision.
#[derive(Default)]
pub(super) struct RevisionRoutes {
    pub(super) domains: BTreeMap<DomainName, DomainRoutes>,
    /// The hostnames that keep their previous owners for now.
    pub(super) held: BTreeMap<String, HeldHostname>,
    /// The ingestors the revision drops that go on answering those hostnames.
    pub(super) released: BTreeSet<DomainNodeRef>,
}

impl RevisionRoutes {
    /// Whether `domain` declares the route of `key`, published or withheld.
    fn declares(&self, key: &HttpRouteKey, domain: &DomainName) -> bool {
        match self.domains.get(domain) {
            Some(routes) => routes.definitions.contains_key(key),
            None => false,
        }
    }

    /// What requests may resolve of the revision, by hostname.
    fn published(&self) -> BTreeMap<&str, HostDefinitions> {
        let mut hosts = BTreeMap::<&str, HostDefinitions>::new();
        for (domain, routes) in &self.domains {
            if let RouteVisibility::Withheld = routes.visibility {
                continue;
            }
            for (key, definition) in &routes.definitions {
                hosts
                    .entry(&key.host)
                    .or_default()
                    .declare(&key.path, domain, definition);
            }
        }
        hosts
    }
}

struct EndpointRouteTable<T> {
    published: PublishedHosts<T>,
    /// Every lifetime that can still admit a request, by its sequence.
    lifetimes: BTreeMap<u64, BoundLifetime<T>>,
    held: HeldHosts,
    installation: RouteTableInstallation,
}

impl<T> Default for EndpointRouteTable<T> {
    fn default() -> Self {
        Self {
            published: PublishedHosts::default(),
            lifetimes: BTreeMap::new(),
            held: HeldHosts::default(),
            installation: RouteTableInstallation::default(),
        }
    }
}

impl<T> Clone for EndpointRouteTable<T> {
    fn clone(&self) -> Self {
        Self {
            published: self.published.clone(),
            lifetimes: self.lifetimes.clone(),
            held: self.held.clone(),
            installation: self.installation,
        }
    }
}

impl<T> EndpointRouteTable<T> {
    /// The table once this node installed `revision`. Every hostname publishes what the revision
    /// declares, except a held one, which publishes what [`Self::hold`] keeps. Every lifetime goes
    /// on, but a stand-in ends when no route it was left on is declared any more.
    fn installing(&self, revision: &RevisionRoutes) -> Self {
        let mut next = Self {
            published: PublishedHosts::default(),
            lifetimes: BTreeMap::new(),
            held: HeldHosts {
                hosts: BTreeMap::new(),
                released: revision.released.clone(),
            },
            installation: RouteTableInstallation::Installed,
        };
        let mut declared = revision.published();
        for (host, hostname) in &revision.held {
            let definitions = declared.remove(host.as_str()).unwrap_or_default();
            let held = self.hold(host, hostname, definitions);
            next.published.declare(host, self.kept_routes(host, &held));
            next.held.hosts.insert(host.clone(), held);
        }
        for (host, definitions) in declared {
            next.published.declare(host, definitions);
        }
        for (sequence, lifetime) in &self.lifetimes {
            let domain = &lifetime.binding.identity().domain;
            if lifetime.binding.stands_in()
                && !lifetime.keys.iter().any(|key| {
                    next.published.declares(key, domain) || revision.declares(key, domain)
                })
            {
                lifetime.binding.interrupt();
                continue;
            }
            next.register(*sequence, lifetime.clone());
        }
        next
    }

    /// `hostname` as this node holds it from now on. Its routes go on reaching the ingestors that
    /// answered it when the revision was planned and the stand-ins they left on it since.
    fn hold(&self, host: &str, hostname: &HeldHostname, next: HostDefinitions) -> HeldHost {
        let mut serving = hostname.serving.clone();
        if let Some(paths) = self.published.hosts.get(host) {
            for route in paths.values() {
                for binding in route.bindings() {
                    serving.insert(binding.identity().clone());
                }
            }
        }
        HeldHost {
            parties: hostname.parties.clone(),
            serving,
            awaited: hostname.awaited.clone(),
            next,
        }
    }

    /// What `host` publishes while it is held: the routes its parties had, and what the revision
    /// declares for every other domain. A party that keeps a route in the revision serves it as the
    /// revision declares it, since its ingestor may start again before the switch.
    fn kept_routes(&self, host: &str, held: &HeldHost) -> HostDefinitions {
        let mut kept = held.next.clone();
        for party in &held.parties {
            kept.withdraw(party);
        }
        let Some(paths) = self.published.hosts.get(host) else {
            return kept;
        };
        for (path, route) in paths {
            for (domain, previous) in &route.definitions {
                if !held.parties.contains(domain) {
                    continue;
                }
                let definition = match held.next.definition(path, domain) {
                    Some(next) if next.kind.endpoint_type() == previous.kind.endpoint_type() => {
                        next
                    }
                    Some(_) | None => previous,
                };
                kept.declare(path, domain, definition);
            }
        }
        kept
    }

    /// Keeps `lifetime` and puts it on every published route that may reach it.
    fn register(&mut self, sequence: u64, lifetime: BoundLifetime<T>) {
        for key in lifetime.keys.iter() {
            if self.held.admits(&key.host, lifetime.binding.identity()) {
                self.published.attach(key, &lifetime);
            }
        }
        self.lifetimes.insert(sequence, lifetime);
    }

    /// Takes the lifetime of `binding` out of the table and off its routes, and returns it if the
    /// table still held it.
    fn deregister(&mut self, binding: &EndpointBinding<T>) -> Option<BoundLifetime<T>> {
        let lifetime = self.lifetimes.remove(&binding.inner.sequence)?;
        self.published.detach(&lifetime);
        Some(lifetime)
    }

    /// Takes every lifetime `ending` selects out of the table and off its routes, and returns them
    /// without ending them.
    fn deregister_each(
        &mut self,
        ending: impl Fn(&EndpointBinding<T>) -> bool,
    ) -> Vec<BoundLifetime<T>> {
        let mut taken = Vec::new();
        self.lifetimes.retain(|_, lifetime| {
            if !ending(&lifetime.binding) {
                return true;
            }
            taken.push(lifetime.clone());
            false
        });
        for lifetime in &taken {
            self.published.detach(lifetime);
        }
        taken
    }

    /// The held hostnames whose next owners all answer on this node.
    fn ready_hosts(&self) -> BTreeSet<String> {
        let mut ready = BTreeSet::new();
        for (host, held) in &self.held.hosts {
            let mut answering = BTreeSet::new();
            for lifetime in self.lifetimes.values() {
                if lifetime.answers(host) {
                    answering.insert(lifetime.binding.identity());
                }
            }
            if held
                .awaited
                .iter()
                .all(|ingestor| answering.contains(ingestor))
            {
                ready.insert(host.clone());
            }
        }
        ready
    }

    /// Publishes what the revision declares for the held `host`, with the intakes that answer it.
    fn switch(&mut self, host: &str) {
        let Some(held) = self.held.hosts.remove(host) else {
            return;
        };
        self.published.declare(host, held.next);
        for lifetime in self.lifetimes.values() {
            for key in lifetime.keys.iter() {
                if key.host == host && self.held.admits(host, lifetime.binding.identity()) {
                    self.published.attach(key, lifetime);
                }
            }
        }
    }
}

/// Cold lifecycle writers derive a whole replacement; readers perform borrowed map lookups.
pub(super) struct EndpointIntakeRoutes<T> {
    current: ArcSwap<EndpointRouteTable<T>>,
    /// The creation sequence of the next binding. It only names an order, so a relaxed increment
    /// that is unique suffices.
    next_binding: AtomicU64,
}

impl<T> Default for EndpointIntakeRoutes<T> {
    fn default() -> Self {
        Self {
            current: ArcSwap::from_pointee(EndpointRouteTable::default()),
            next_binding: AtomicU64::new(0),
        }
    }
}

impl<T> EndpointIntakeRoutes<T> {
    /// Resolves the host and path against one load of the publication, so the route and whether
    /// its absence is final come from the same table.
    pub(super) fn resolve(
        &self,
        host: &str,
        path: &str,
    ) -> EndpointResolution<Arc<EndpointIntakeRoute<T>>> {
        let current = self.current.load();
        if let Some(route) = current.published.route(&normalize_http_host(host), path) {
            return EndpointResolution::Routed(route.clone());
        }
        match current.installation {
            RouteTableInstallation::Installed => EndpointResolution::Unrouted,
            RouteTableInstallation::Awaiting => EndpointResolution::Uninstalled,
        }
    }

    /// Publishes every route of an installed `revision` in one step, after which a missing route is
    /// one that no domain publishes. A held hostname keeps the routes it had until
    /// [`Self::switch`].
    pub(super) fn install_revision(&self, revision: &RevisionRoutes) {
        self.current.rcu(|current| current.installing(revision));
    }

    /// The ingestors with a source on a route of each published hostname.
    pub(super) fn serving_ingestors(&self) -> BTreeMap<String, BTreeSet<DomainNodeRef>> {
        let current = self.current.load();
        let mut serving = BTreeMap::new();
        for (host, paths) in &current.published.hosts {
            let mut ingestors = BTreeSet::new();
            for route in paths.values() {
                for binding in route.bindings() {
                    if !binding.stands_in() && !binding.has_ended() {
                        ingestors.insert(binding.identity().clone());
                    }
                }
            }
            if !ingestors.is_empty() {
                serving.insert(host.clone(), ingestors);
            }
        }
        serving
    }

    /// The hostnames that wait for their next owners.
    pub(super) fn held_hosts(&self) -> BTreeSet<String> {
        self.current.load().held.hosts.keys().cloned().collect()
    }

    /// Every ingestor a held hostname waits for.
    pub(super) fn awaited_ingestors(&self) -> BTreeSet<DomainNodeRef> {
        let current = self.current.load();
        let mut awaited = BTreeSet::new();
        for held in current.held.hosts.values() {
            awaited.extend(held.awaited.iter().cloned());
        }
        awaited
    }

    /// Hands every held hostname whose next owners all answer over to them, in one publication, and
    /// returns those hostnames. A request that resolved a route before keeps the intakes it found
    /// there.
    pub(super) fn switch(&self) -> BTreeSet<String> {
        let mut switched = self.current.load().ready_hosts();
        if switched.is_empty() {
            return switched;
        }
        self.current.rcu(|current| {
            switched = current.ready_hosts();
            let mut next = current.as_ref().clone();
            for host in &switched {
                next.switch(host);
            }
            next
        });
        switched
    }

    /// Ends every lifetime of `domain`, whose execution stops for good, and leaves its routes to
    /// the revision that drops them with everything else it changes.
    pub(super) fn end_domain(&self, domain: &DomainName) {
        self.end_each(|binding| &binding.identity().domain == domain);
    }

    /// Ends every source of `domain` that outlived the execution it belongs to, which another
    /// execution replaces. A stand-in goes on until its ingestor's next source binds.
    pub(super) fn end_sources(&self, domain: &DomainName) {
        self.end_each(|binding| !binding.stands_in() && &binding.identity().domain == domain);
    }

    /// Ends every stand-in of `identity` and withdraws it, once the ingestor's quiesce they admit
    /// into is gone.
    pub(super) fn end_stand_ins(&self, identity: &DomainNodeRef) {
        self.end_each(|binding| binding.stands_in_for(identity));
    }

    fn end_each(&self, ending: impl Fn(&EndpointBinding<T>) -> bool) {
        let current = self.current.load();
        if !current
            .lifetimes
            .values()
            .any(|lifetime| ending(&lifetime.binding))
        {
            return;
        }
        self.current.rcu(|current| {
            let mut next = current.as_ref().clone();
            for lifetime in next.deregister_each(&ending) {
                lifetime.binding.interrupt();
            }
            next
        });
    }

    /// Withdraws every route of `domain` and ends every lifetime bound to them.
    pub(super) fn withdraw_domain(&self, domain: &DomainName) {
        self.current.rcu(|current| {
            let mut next = current.as_ref().clone();
            for lifetime in next.deregister_each(|binding| &binding.identity().domain == domain) {
                lifetime.binding.interrupt();
            }
            next.published.withdraw(domain);
            for held in next.held.hosts.values_mut() {
                held.next.withdraw(domain);
            }
            next
        });
    }

    /// A new lifetime of `identity` that admits through `intake`.
    fn lifetime(&self, identity: DomainNodeRef, intake: T, stands_in: bool) -> EndpointBinding<T> {
        EndpointBinding {
            inner: Arc::new(EndpointBindingLifetime {
                identity,
                sequence: self.next_binding.fetch_add(1, Ordering::Relaxed),
                intake: ArcSwapOption::from(Some(StdArc::new(intake))),
                handoffs: TaskTracker::new(),
                interrupted: CancellationToken::new(),
                stands_in,
                successor: ArcSwapOption::empty(),
            }),
        }
    }

    /// Binds `intake` of `identity`, which reads from every route of `keys`: from each its domain
    /// publishes now, and from each a later publication brings. A hostname that is held for its next
    /// owners reaches a source of one of them only once it switches. A source replaces every
    /// stand-in of its identity, without ending them: a request that still holds one keeps reaching
    /// the quiesce, whose payloads this source's replay delivers.
    pub(super) fn bind(
        &self,
        identity: DomainNodeRef,
        intake: T,
        keys: &[HttpRouteKey],
    ) -> EndpointBinding<T> {
        let binding = self.lifetime(identity, intake, false);
        let lifetime = BoundLifetime {
            binding: binding.clone(),
            keys: Arc::from(keys.to_vec()),
        };
        self.current.rcu(|current| {
            let mut next = current.as_ref().clone();
            next.deregister_each(|candidate| candidate.stands_in_for(binding.identity()));
            next.register(binding.inner.sequence, lifetime.clone());
            next
        });
        binding
    }

    /// Ends `binding`, whose source stops while its ingestor's quiesce is engaged, and puts a
    /// stand-in that admits through `stand_in` in its place on every route it reads from, in one
    /// publication, and returns the stand-in. The stand-in is named as `binding`'s successor before
    /// `binding` closes, so a request that still holds `binding` reaches it.
    pub(super) fn hand_over(
        &self,
        binding: &EndpointBinding<T>,
        stand_in: T,
    ) -> EndpointBinding<T> {
        let stand_in = self.lifetime(binding.identity().clone(), stand_in, true);
        binding
            .inner
            .successor
            .store(Some(StdArc::new(stand_in.clone())));
        binding.close_admission();
        self.current.rcu(|current| {
            let mut next = current.as_ref().clone();
            // A lifetime its domain's teardown already took out of the table leaves nothing behind.
            let Some(ended) = next.deregister(binding) else {
                return next;
            };
            // A newer source of the same ingestor that bound first keeps its routes to itself, so
            // no request reaches both; a request that still holds `binding` reaches the stand-in,
            // whose quiesce that source replays.
            let mut keys = Vec::new();
            for key in ended.keys.iter() {
                let newer = next.lifetimes.values().any(|candidate| {
                    candidate.binding.is_other_source_of(binding) && candidate.keys.contains(key)
                });
                if !newer {
                    keys.push(key.clone());
                }
            }
            if !keys.is_empty() {
                next.register(
                    stand_in.inner.sequence,
                    BoundLifetime {
                        binding: stand_in.clone(),
                        keys: Arc::from(keys),
                    },
                );
            }
            next
        });
        stand_in
    }

    pub(super) fn unbind(&self, binding: &EndpointBinding<T>) {
        // End admission first, including through route allocations retained by connections.
        binding.close_admission();
        self.current.rcu(|current| {
            let mut next = current.as_ref().clone();
            next.deregister(binding);
            next
        });
    }

    pub(super) fn clear(&self) {
        self.current.rcu(|current| {
            for lifetime in current.lifetimes.values() {
                lifetime.binding.interrupt();
            }
            EndpointRouteTable::default()
        });
    }
}

#[cfg(test)]
#[path = "endpoint_route_table_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "endpoint_route_table_properties.rs"]
mod properties;

#[cfg(all(test, feature = "shuttle"))]
#[path = "endpoint_route_table_shuttle_tests.rs"]
mod shuttle_tests;
