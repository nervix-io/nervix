//! Published server endpoint definitions and ingestor intake lifetimes.
//!
//! Layer: data plane.
//! - **Owns.** Whole-table endpoint publication, the exact lifetime of each bound intake, the
//!   hostnames whose previous owners go on answering until the next ones do, and the routes that
//!   stay as they are while a domain does not run the revision.
//! - **Depends on.** Typed domain identities, prepared endpoint metadata, the hostnames a plan holds,
//!   what a pass that failed left as it was, and publication primitives.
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
use crate::registry::{HeldHostname, UnfinishedPass};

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

    /// Takes away every definition of the domains that `leaving` selects.
    fn withdraw(&mut self, leaving: impl Fn(&DomainName) -> bool) {
        self.paths.retain(|_, definitions| {
            definitions.retain(|domain, _| !leaving(domain));
            !definitions.is_empty()
        });
    }

    fn extend(&mut self, other: Self) {
        for (path, definitions) in other.paths {
            self.paths.entry(path).or_default().extend(definitions);
        }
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

/// A hostname that the domains which give it up go on answering.
#[derive(Clone)]
enum HeldHost {
    /// Every domain here runs the revision, so the hostname switches once its next owners answer.
    Prepared(HostSwitch),
    /// A domain here does not run the revision yet, so what the hostname passes to is incomplete.
    Unprepared,
}

/// What a held hostname waits for, and what it publishes from then on.
#[derive(Clone)]
struct HostSwitch {
    /// The ingestors that each need a source on the hostname before it switches.
    awaited: BTreeSet<DomainNodeRef>,
    /// What the revision declares for the hostname.
    next: HostDefinitions,
}

/// The routes of one hostname that stayed as they were when the revision was installed.
#[derive(Clone, Default)]
struct KeptRoutes {
    /// The domains whose routes they are.
    domains: BTreeSet<DomainName>,
    /// The ingestors of these domains that the routes do not reach: the ones they did not reach
    /// before, and the ones the revision brings to the hostname.
    excluded: BTreeSet<DomainNodeRef>,
}

/// What the installed revision left as it was, for the hostnames that pass on later and for the
/// domains that do not run it yet.
#[derive(Clone, Default)]
struct HeldHosts {
    /// The hostnames that pass from one domain to another and did not yet.
    hosts: BTreeMap<String, HeldHost>,
    /// The routes that stayed, by hostname.
    kept: BTreeMap<String, KeptRoutes>,
    /// The ingestors the revision dropped. They run on only to answer routes that stayed.
    released: BTreeSet<DomainNodeRef>,
}

impl HeldHosts {
    /// Whether a published route of `host` may reach `ingestor`.
    fn admits(&self, host: &str, ingestor: &DomainNodeRef) -> bool {
        let excluded = match self.kept.get(host) {
            Some(kept) if kept.domains.contains(&ingestor.domain) => &kept.excluded,
            Some(_) | None => &self.released,
        };
        !excluded.contains(ingestor)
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
    /// What stays as it is because the pass over the domains failed. None once every domain of the
    /// node runs the revision.
    pub(super) unfinished: Option<UnfinishedPass>,
}

impl RevisionRoutes {
    /// Whether the routes that `domain` has on `host` stay as they are.
    fn keeps(&self, host: &str, domain: &DomainName) -> bool {
        if let Some(hostname) = self.held.get(host)
            && hostname.parties.contains(domain)
        {
            return true;
        }
        match &self.unfinished {
            Some(unfinished) => unfinished.keeps(host, domain),
            None => false,
        }
    }

    /// Whether the pass failed before `domain` ran the revision.
    fn is_behind(&self, domain: &DomainName) -> bool {
        match &self.unfinished {
            Some(unfinished) => unfinished.behind.contains(domain),
            None => false,
        }
    }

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
    /// declares, except where [`Self::keep_routes`] leaves the routes of a domain as they are. Every
    /// lifetime goes on, but a stand-in ends when its domain runs the revision and declares no route
    /// it was left on any more.
    fn installing(&self, revision: &RevisionRoutes) -> Self {
        let mut next = Self {
            published: PublishedHosts::default(),
            lifetimes: BTreeMap::new(),
            held: HeldHosts {
                released: revision.released.clone(),
                ..HeldHosts::default()
            },
            installation: match revision.unfinished {
                None => RouteTableInstallation::Installed,
                // A domain that does not run the revision yet may declare the missing route.
                Some(_) => self.installation,
            },
        };
        if let Some(unfinished) = &revision.unfinished {
            for host in unfinished.passing.keys() {
                next.held.hosts.insert(host.clone(), HeldHost::Unprepared);
            }
        }
        let mut hosts = revision.published();
        // Routes can stay on a hostname that the revision declares nothing for.
        for host in self.published.hosts.keys().chain(revision.held.keys()) {
            hosts.entry(host.as_str()).or_default();
        }
        for (host, mut definitions) in hosts {
            if let Some(hostname) = revision.held.get(host) {
                let held = match revision.unfinished {
                    None => HeldHost::Prepared(HostSwitch {
                        awaited: hostname.awaited.clone(),
                        next: definitions.clone(),
                    }),
                    Some(_) => HeldHost::Unprepared,
                };
                next.held.hosts.insert(host.to_owned(), held);
            }
            let kept = self.keep_routes(host, revision, &mut definitions);
            if !kept.domains.is_empty() {
                next.held.kept.insert(host.to_owned(), kept);
            }
            next.published.declare(host, definitions);
        }
        for (sequence, lifetime) in &self.lifetimes {
            let domain = &lifetime.binding.identity().domain;
            if lifetime.binding.stands_in()
                && !revision.is_behind(domain)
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

    /// Leaves the routes that stay on `host` as they are: puts them into `definitions`, which hold
    /// what `revision` declares there, in place of everything it declares for their domains. A
    /// domain whose route the revision declares too serves it as the revision does, since its
    /// ingestor may start again before the hostname passes on.
    ///
    /// The routes go on reaching the ingestors they reached, the ones that answered when the
    /// revision was planned and start again since included, and none that the revision brings to the
    /// hostname.
    fn keep_routes(
        &self,
        host: &str,
        revision: &RevisionRoutes,
        definitions: &mut HostDefinitions,
    ) -> KeptRoutes {
        let mut kept = KeptRoutes::default();
        let mut answering = BTreeSet::new();
        let mut staying = HostDefinitions::default();
        if let Some(paths) = self.published.hosts.get(host) {
            for (path, route) in paths {
                for (domain, previous) in &route.definitions {
                    if !revision.keeps(host, domain) {
                        continue;
                    }
                    let definition = match definitions.definition(path, domain) {
                        Some(next)
                            if next.kind.endpoint_type() == previous.kind.endpoint_type() =>
                        {
                            next
                        }
                        Some(_) | None => previous,
                    };
                    staying.declare(path, domain, definition);
                    kept.domains.insert(domain.clone());
                }
                for binding in route.bindings() {
                    answering.insert(binding.identity());
                }
            }
        }
        definitions.withdraw(|domain| revision.keeps(host, domain));
        definitions.extend(staying);
        if let Some(hostname) = revision.held.get(host) {
            for ingestor in &hostname.awaited {
                if !hostname.serving.contains(ingestor) && !answering.contains(ingestor) {
                    kept.excluded.insert(ingestor.clone());
                }
            }
        }
        let mut excluded = self.held.released.iter().collect::<BTreeSet<_>>();
        if let Some(before) = self.held.kept.get(host) {
            excluded.extend(&before.excluded);
        }
        for ingestor in excluded {
            if kept.domains.contains(&ingestor.domain) && !self.held.admits(host, ingestor) {
                kept.excluded.insert(ingestor.clone());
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
            let HeldHost::Prepared(switch) = held else {
                continue;
            };
            let mut answering = BTreeSet::new();
            for lifetime in self.lifetimes.values() {
                if lifetime.answers(host) {
                    answering.insert(lifetime.binding.identity());
                }
            }
            if switch
                .awaited
                .iter()
                .all(|ingestor| answering.contains(ingestor))
            {
                ready.insert(host.clone());
            }
        }
        ready
    }

    /// Publishes what the revision declares for `host`, which [`Self::ready_hosts`] named, with the
    /// intakes that answer it.
    fn switch(&mut self, host: &str) {
        let Some(HeldHost::Prepared(switch)) = self.held.hosts.remove(host) else {
            return;
        };
        self.held.kept.remove(host);
        self.published.declare(host, switch.next);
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
    /// [`Self::switch`]. After a pass that failed, what the revision's
    /// [`UnfinishedPass`] names stays as it is, and only an earlier revision that every domain ran
    /// makes a missing route final.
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

    /// The domains with a route on each published hostname.
    pub(super) fn publishing_domains(&self) -> BTreeMap<String, BTreeSet<DomainName>> {
        let current = self.current.load();
        let mut publishing = BTreeMap::new();
        for (host, paths) in &current.published.hosts {
            let mut domains = BTreeSet::new();
            for route in paths.values() {
                domains.extend(route.definitions.keys().cloned());
            }
            publishing.insert(host.clone(), domains);
        }
        publishing
    }

    /// The hostnames whose routes are still the ones of the domains that give them up. A hostname
    /// that lost every route since, with a domain that failed, is none of them.
    pub(super) fn held_hosts(&self) -> BTreeSet<String> {
        let current = self.current.load();
        let mut held = BTreeSet::new();
        for host in current.held.hosts.keys() {
            if current.published.hosts.contains_key(host) {
                held.insert(host.clone());
            }
        }
        held
    }

    /// The ingestors of `domain` that the revision dropped and that only routes which stayed reach.
    pub(super) fn released_ingestors(&self, domain: &DomainName) -> BTreeSet<DomainNodeRef> {
        let current = self.current.load();
        let mut released = BTreeSet::new();
        for ingestor in &current.held.released {
            if &ingestor.domain == domain {
                released.insert(ingestor.clone());
            }
        }
        released
    }

    /// Every ingestor a held hostname waits for.
    pub(super) fn awaited_ingestors(&self) -> BTreeSet<DomainNodeRef> {
        let current = self.current.load();
        let mut awaited = BTreeSet::new();
        for held in current.held.hosts.values() {
            if let HeldHost::Prepared(switch) = held {
                awaited.extend(switch.awaited.iter().cloned());
            }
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
                if let HeldHost::Prepared(switch) = held {
                    switch.next.withdraw(|leaving| leaving == domain);
                }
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
