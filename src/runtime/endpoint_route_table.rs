//! Published server endpoint definitions and ingestor intake lifetimes.
//!
//! Layer: data plane.
//! - **Owns.** Whole-table endpoint publication and the exact lifetime of each bound intake.
//! - **Depends on.** Typed domain identities, prepared endpoint metadata, and publication primitives.
//! - **Must not know.** Decoding, request transport, graph planning, or ingestor task scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{cmp::Ordering as Comparison, collections::BTreeMap};

use ahash::{HashMap, HashMapExt as _};
use meticulous::OptionExt as _;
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
    /// keeps its bindings in this order, so a binding published again after its domain's stop was
    /// called off returns to its place, and the first failure of a request stays the one of the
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
        !self.stands_in()
            && self.identity() == binding.identity()
            && !Arc::ptr_eq(&self.inner, &binding.inner)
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

    fn select_definition(&mut self) {
        // WebSocket routing takes precedence when domains publish both transport kinds. Among
        // definitions of that kind, domain order makes signaling selection deterministic.
        let selected = self
            .definitions
            .values()
            .find(|definition| definition.kind.endpoint_type() == EndpointType::Websockets)
            .or_else(|| self.definitions.values().next())
            .assured("a published endpoint route has at least one configured definition");
        self.selected = selected.clone();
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

struct EndpointRouteTable<T> {
    hosts: HashMap<String, HashMap<String, Arc<EndpointIntakeRoute<T>>>>,
    /// What each stopping domain published before its stop withdrew it, kept until the stop ends,
    /// which ends it, or is called off, which publishes it again.
    withdrawn: BTreeMap<DomainName, WithdrawnRoutes<T>>,
    installation: RouteTableInstallation,
}

impl<T> Default for EndpointRouteTable<T> {
    fn default() -> Self {
        Self {
            hosts: HashMap::new(),
            withdrawn: BTreeMap::new(),
            installation: RouteTableInstallation::default(),
        }
    }
}

impl<T> Clone for EndpointRouteTable<T> {
    fn clone(&self) -> Self {
        Self {
            hosts: self.hosts.clone(),
            withdrawn: self.withdrawn.clone(),
            installation: self.installation,
        }
    }
}

/// The routes a stopping domain published before its stop withdrew them: each route's definition,
/// and each binding of the domain's ingestors with the route it was bound to. A withdrawn binding
/// keeps its intake lifetime, so a request it admitted before the stop finishes through it.
struct WithdrawnRoutes<T> {
    definitions: HashMap<HttpRouteKey, RoutedEndpoint>,
    bindings: Vec<WithdrawnBinding<T>>,
}

impl<T> Default for WithdrawnRoutes<T> {
    fn default() -> Self {
        Self {
            definitions: HashMap::new(),
            bindings: Vec::new(),
        }
    }
}

impl<T> Clone for WithdrawnRoutes<T> {
    fn clone(&self) -> Self {
        Self {
            definitions: self.definitions.clone(),
            bindings: self.bindings.clone(),
        }
    }
}

/// A binding of a withdrawn route, with the route it returns to.
struct WithdrawnBinding<T> {
    key: HttpRouteKey,
    binding: EndpointBinding<T>,
}

impl<T> Clone for WithdrawnBinding<T> {
    fn clone(&self) -> Self {
        Self {
            key: self.key.clone(),
            binding: self.binding.clone(),
        }
    }
}

impl<T> EndpointRouteTable<T> {
    fn route(&self, host: &str, path: &str) -> Option<&Arc<EndpointIntakeRoute<T>>> {
        self.hosts.get(host)?.get(path)
    }

    /// Whether any route publishes a definition of `domain`. The scan visits every route once, as
    /// the cold writers that derive a replacement table do.
    fn publishes(&self, domain: &DomainName) -> bool {
        for paths in self.hosts.values() {
            for route in paths.values() {
                if route.definitions.contains_key(domain) {
                    return true;
                }
            }
        }
        false
    }

    /// Publishes `definition` of `domain` on the route of `key`, creating the route where no domain
    /// publishes it yet.
    fn insert_definition(
        &mut self,
        domain: &DomainName,
        key: &HttpRouteKey,
        definition: &RoutedEndpoint,
    ) {
        let paths = self.hosts.entry(key.host.clone()).or_default();
        if let Some(route) = paths.get_mut(&key.path) {
            let route = Arc::make_mut(route);
            route.definitions.insert(domain.clone(), definition.clone());
            route.select_definition();
        } else {
            paths.insert(
                key.path.clone(),
                Arc::new(EndpointIntakeRoute {
                    definitions: BTreeMap::from([(domain.clone(), definition.clone())]),
                    selected: definition.clone(),
                    bindings: SortedVec::new(),
                }),
            );
        }
    }

    /// Moves what `domain` publishes out of the routes into its withdrawn routes. Each of its
    /// bindings keeps its intake lifetime.
    fn withdraw(&mut self, domain: &DomainName) {
        let mut withdrawn = self.withdrawn.remove(domain).unwrap_or_default();
        self.hosts.retain(|host, paths| {
            paths.retain(|path, route| {
                let Some(definition) = route.definitions.get(domain) else {
                    return true;
                };
                let key = HttpRouteKey {
                    host: host.clone(),
                    path: path.clone(),
                };
                withdrawn
                    .definitions
                    .insert(key.clone(), definition.clone());
                let route = Arc::make_mut(route);
                route.definitions.remove(domain);
                route.bindings.retain(|binding| {
                    if &binding.identity().domain != domain {
                        return true;
                    }
                    withdrawn.bindings.push(WithdrawnBinding {
                        key: key.clone(),
                        binding: binding.clone(),
                    });
                    false
                });
                if route.definitions.is_empty() {
                    return false;
                }
                route.select_definition();
                true
            });
            !paths.is_empty()
        });
        self.withdrawn.insert(domain.clone(), withdrawn);
    }

    /// Publishes again what `domain` published before its stop withdrew it, with each binding whose
    /// intake lifetime goes on, in its place among the route's bindings.
    fn restore(&mut self, domain: &DomainName) {
        let Some(withdrawn) = self.withdrawn.remove(domain) else {
            return;
        };
        for (key, definition) in &withdrawn.definitions {
            self.insert_definition(domain, key, definition);
        }
        for withdrawn_binding in withdrawn.bindings {
            if withdrawn_binding.binding.has_ended() {
                continue;
            }
            let Some(paths) = self.hosts.get_mut(&withdrawn_binding.key.host) else {
                continue;
            };
            let Some(route) = paths.get_mut(&withdrawn_binding.key.path) else {
                continue;
            };
            Arc::make_mut(route)
                .bindings
                .insert(withdrawn_binding.binding);
        }
    }

    /// Whether a route or the withdrawn routes hold a stand-in of `identity`. The scan visits every
    /// route once, as the cold writers that derive a replacement table do.
    fn has_stand_in(&self, identity: &DomainNodeRef) -> bool {
        self.hosts.values().any(|paths| {
            paths.values().any(|route| {
                route
                    .bindings
                    .iter()
                    .any(|binding| binding.stands_in_for(identity))
            })
        }) || self
            .withdrawn
            .get(&identity.domain)
            .is_some_and(|withdrawn| {
                withdrawn
                    .bindings
                    .iter()
                    .any(|withdrawn_binding| withdrawn_binding.binding.stands_in_for(identity))
            })
    }

    /// Takes every stand-in of `identity` off the routes and out of the withdrawn routes, and
    /// returns them without ending them.
    fn take_stand_ins(&mut self, identity: &DomainNodeRef) -> Vec<EndpointBinding<T>> {
        let mut taken = Vec::new();
        for paths in self.hosts.values_mut() {
            for route in paths.values_mut() {
                if !route
                    .bindings
                    .iter()
                    .any(|binding| binding.stands_in_for(identity))
                {
                    continue;
                }
                Arc::make_mut(route).bindings.retain(|binding| {
                    if binding.stands_in_for(identity) {
                        taken.push(binding.clone());
                        return false;
                    }
                    true
                });
            }
        }
        if let Some(withdrawn) = self.withdrawn.get_mut(&identity.domain) {
            withdrawn.bindings.retain(|withdrawn_binding| {
                if withdrawn_binding.binding.stands_in_for(identity) {
                    taken.push(withdrawn_binding.binding.clone());
                    return false;
                }
                true
            });
        }
        taken
    }

    /// Takes every stand-in of `domain`'s ingestors off the routes, with the route each was on.
    fn take_domain_stand_ins(
        &mut self,
        domain: &DomainName,
    ) -> Vec<(HttpRouteKey, EndpointBinding<T>)> {
        let mut taken = Vec::new();
        for (host, paths) in &mut self.hosts {
            for (path, route) in paths.iter_mut() {
                let stands_in = |binding: &EndpointBinding<T>| {
                    binding.stands_in() && &binding.identity().domain == domain
                };
                if !route.bindings.iter().any(stands_in) {
                    continue;
                }
                let key = HttpRouteKey {
                    host: host.clone(),
                    path: path.clone(),
                };
                Arc::make_mut(route).bindings.retain(|binding| {
                    if stands_in(binding) {
                        taken.push((key.clone(), binding.clone()));
                        return false;
                    }
                    true
                });
            }
        }
        taken
    }

    fn remove_domain(&mut self, domain: &DomainName) {
        // A domain whose stop withdrew its routes ends them with every lifetime bound to them.
        if let Some(withdrawn) = self.withdrawn.remove(domain) {
            for withdrawn_binding in &withdrawn.bindings {
                withdrawn_binding.binding.interrupt();
            }
        }
        self.hosts.retain(|_, paths| {
            paths.retain(|_, route| {
                if !route.definitions.contains_key(domain) {
                    return true;
                }
                let route = Arc::make_mut(route);
                route.definitions.remove(domain);
                route.bindings.retain(|binding| {
                    if &binding.identity().domain == domain {
                        binding.interrupt();
                        return false;
                    }
                    true
                });
                if route.definitions.is_empty() {
                    return false;
                }
                route.select_definition();
                true
            });
            !paths.is_empty()
        });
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
        if let Some(route) = current.route(&normalize_http_host(host), path) {
            return EndpointResolution::Routed(route.clone());
        }
        match current.installation {
            RouteTableInstallation::Installed => EndpointResolution::Unrouted,
            RouteTableInstallation::Awaiting => EndpointResolution::Uninstalled,
        }
    }

    /// Records that a revision installed every domain's routes, after which a missing route is
    /// one that no domain publishes.
    pub(super) fn mark_installed(&self) {
        if let RouteTableInstallation::Installed = self.current.load().installation {
            return;
        }
        self.current.rcu(|current| {
            let mut next = current.as_ref().clone();
            next.installation = RouteTableInstallation::Installed;
            next
        });
    }

    /// Replaces every definition `domain` publishes with `definitions` and ends the lifetimes bound
    /// to its routes. A stand-in of one of its ingestors stays on a route the domain still
    /// publishes, so a request keeps following that ingestor's quiesce until its next source binds;
    /// one whose route the domain no longer publishes ends.
    pub(super) fn replace_domain(
        &self,
        domain: &DomainName,
        definitions: Vec<(HttpRouteKey, RoutedEndpoint)>,
    ) {
        self.current.rcu(|current| {
            let mut next = current.as_ref().clone();
            let stand_ins = next.take_domain_stand_ins(domain);
            next.remove_domain(domain);
            for (key, definition) in &definitions {
                next.insert_definition(domain, key, definition);
            }
            for (key, stand_in) in stand_ins {
                match next
                    .hosts
                    .get_mut(&key.host)
                    .and_then(|paths| paths.get_mut(&key.path))
                {
                    Some(route) if route.definitions.contains_key(domain) => {
                        Arc::make_mut(route).bindings.insert(stand_in);
                    }
                    Some(_) | None => stand_in.interrupt(),
                }
            }
            next
        });
    }

    pub(super) fn withdraw_domain(&self, domain: &DomainName) {
        self.current.rcu(|current| {
            let mut next = current.as_ref().clone();
            next.remove_domain(domain);
            next
        });
    }

    /// Withdraws every route a stopping `domain` publishes, so a request that arrives later finds
    /// none. Each binding of the domain's ingestors keeps its intake lifetime: a request admitted
    /// before the stop finishes through the intake it borrowed, and the stop's teardown or its
    /// calling off decides what follows.
    pub(super) fn withdraw_stopping_domain(&self, domain: &DomainName) {
        if !self.current.load().publishes(domain) {
            return;
        }
        self.current.rcu(|current| {
            let mut next = current.as_ref().clone();
            next.withdraw(domain);
            next
        });
    }

    /// Publishes again every route a called-off stop of `domain` withdrew, with the bindings whose
    /// intake lifetime goes on.
    pub(super) fn restore_withdrawn_domain(&self, domain: &DomainName) {
        if !self.current.load().withdrawn.contains_key(domain) {
            return;
        }
        self.current.rcu(|current| {
            let mut next = current.as_ref().clone();
            next.restore(domain);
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

    /// Binds `intake` of `identity` to every route of `keys` its domain publishes. A source binding
    /// replaces every stand-in of its identity, without ending them: a request that still holds
    /// one keeps reaching the quiesce, whose payloads this source's replay delivers.
    pub(super) fn bind(
        &self,
        identity: DomainNodeRef,
        intake: T,
        keys: &[HttpRouteKey],
    ) -> EndpointBinding<T> {
        let binding = self.lifetime(identity, intake, false);
        self.current.rcu(|current| {
            let mut next = current.as_ref().clone();
            next.take_stand_ins(binding.identity());
            // A binding of a domain whose stop withdrew its routes waits with them, and is published
            // with them if the stop is called off.
            if let Some(withdrawn) = next.withdrawn.get_mut(&binding.identity().domain) {
                for key in keys {
                    if withdrawn.definitions.contains_key(key) {
                        withdrawn.bindings.push(WithdrawnBinding {
                            key: key.clone(),
                            binding: binding.clone(),
                        });
                    }
                }
                return next;
            }
            for key in keys {
                let Some(paths) = next.hosts.get_mut(&key.host) else {
                    continue;
                };
                let Some(route) = paths.get_mut(&key.path) else {
                    continue;
                };
                if route.definitions.contains_key(&binding.identity().domain) {
                    Arc::make_mut(route).bindings.insert(binding.clone());
                }
            }
            next
        });
        binding
    }

    /// Ends `binding`, whose source stops while its ingestor's quiesce is engaged, and puts a
    /// stand-in that admits through `stand_in` in its place on every route of `keys` it was bound
    /// to, and among its domain's withdrawn routes, in one publication, and returns the stand-in.
    /// The stand-in is named as `binding`'s successor before `binding` closes, so a request that
    /// still holds `binding` reaches it.
    pub(super) fn hand_over(
        &self,
        binding: &EndpointBinding<T>,
        stand_in: T,
        keys: &[HttpRouteKey],
    ) -> EndpointBinding<T> {
        let stand_in = self.lifetime(binding.identity().clone(), stand_in, true);
        binding
            .inner
            .successor
            .store(Some(StdArc::new(stand_in.clone())));
        binding.close_admission();
        self.current.rcu(|current| {
            let mut next = current.as_ref().clone();
            for key in keys {
                let Some(route) = next
                    .hosts
                    .get_mut(&key.host)
                    .and_then(|paths| paths.get_mut(&key.path))
                else {
                    continue;
                };
                if !route
                    .bindings
                    .iter()
                    .any(|candidate| Arc::ptr_eq(&candidate.inner, &binding.inner))
                {
                    continue;
                }
                // A newer source of the same ingestor that bound first keeps the route to itself,
                // so no request reaches both; a request that still holds `binding` reaches the
                // stand-in, whose quiesce that source replays.
                let newer = route
                    .bindings
                    .iter()
                    .any(|candidate| candidate.is_other_source_of(binding));
                let route = Arc::make_mut(route);
                route
                    .bindings
                    .retain(|candidate| !Arc::ptr_eq(&candidate.inner, &binding.inner));
                if !newer {
                    route.bindings.insert(stand_in.clone());
                }
            }
            if let Some(withdrawn) = next.withdrawn.get_mut(&binding.identity().domain) {
                let newer: Vec<HttpRouteKey> = withdrawn
                    .bindings
                    .iter()
                    .filter(|withdrawn_binding| {
                        withdrawn_binding.binding.is_other_source_of(binding)
                    })
                    .map(|withdrawn_binding| withdrawn_binding.key.clone())
                    .collect();
                withdrawn.bindings.retain_mut(|withdrawn_binding| {
                    if !Arc::ptr_eq(&withdrawn_binding.binding.inner, &binding.inner) {
                        return true;
                    }
                    withdrawn_binding.binding = stand_in.clone();
                    !newer.contains(&withdrawn_binding.key)
                });
            }
            next
        });
        stand_in
    }

    /// Ends every stand-in of `identity` and withdraws it, once the ingestor's quiesce they admit
    /// into is gone.
    pub(super) fn end_stand_ins(&self, identity: &DomainNodeRef) {
        if !self.current.load().has_stand_in(identity) {
            return;
        }
        self.current.rcu(|current| {
            let mut next = current.as_ref().clone();
            for stand_in in next.take_stand_ins(identity) {
                stand_in.interrupt();
            }
            next
        });
    }

    pub(super) fn unbind(&self, binding: &EndpointBinding<T>, keys: &[HttpRouteKey]) {
        // End admission first, including through route allocations retained by connections.
        binding.close_admission();
        self.current.rcu(|current| {
            let mut next = current.as_ref().clone();
            for key in keys {
                let Some(paths) = next.hosts.get_mut(&key.host) else {
                    continue;
                };
                let Some(route) = paths.get_mut(&key.path) else {
                    continue;
                };
                Arc::make_mut(route)
                    .bindings
                    .retain(|candidate| !Arc::ptr_eq(&candidate.inner, &binding.inner));
            }
            // A binding its domain's stop withdrew is never published again once it ended.
            if let Some(withdrawn) = next.withdrawn.get_mut(&binding.identity().domain) {
                withdrawn
                    .bindings
                    .retain(|candidate| !Arc::ptr_eq(&candidate.binding.inner, &binding.inner));
            }
            next
        });
    }

    pub(super) fn clear(&self) {
        self.current.rcu(|current| {
            for paths in current.hosts.values() {
                for route in paths.values() {
                    for binding in route.bindings() {
                        binding.interrupt();
                    }
                }
            }
            for withdrawn in current.withdrawn.values() {
                for withdrawn_binding in &withdrawn.bindings {
                    withdrawn_binding.binding.interrupt();
                }
            }
            EndpointRouteTable::default()
        });
    }
}

#[cfg(test)]
#[path = "endpoint_route_table_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "endpoint_route_table_shuttle_tests.rs"]
mod shuttle_tests;
