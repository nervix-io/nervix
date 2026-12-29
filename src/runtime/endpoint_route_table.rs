//! Published server endpoint definitions, ingestors' seats on them, and intake lifetimes.
//!
//! Layer: data plane.
//! - **Owns.** Whole-table endpoint publication, the seat each ingestor has on a route, which its
//!   sources take in turn, the exact lifetime of each bound intake, the hostnames whose previous
//!   owners go on answering until the next ones do, and the routes that stay as they are while a
//!   domain does not run the revision.
//! - **Depends on.** Typed domain identities, prepared endpoint metadata, the hostnames a plan holds,
//!   what a pass that failed left as it was, and publication primitives.
//! - **Must not know.** Decoding, request transport, graph planning, or ingestor task scheduling.
//!
//! What a route publishes and which ingestors it reaches are two facts. A domain's execution declares
//! the routes, and a revision publishes the declarations of every domain at once. Each route belongs
//! to the one domain that declares it, since a hostname belongs to the one domain whose VHOST serves
//! it, and reaches only that domain's ingestors. An ingestor takes its seats when its first source
//! binds, and gives them up when it ends. The table keeps every seat an ingestor goes on with, on a
//! published route or not, and derives from both what a request reaches. No route therefore keeps a
//! seat its declaration no longer names, and no teardown, retry or called-off stop brings a
//! declaration back that the installed revision does not make.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{
    cmp::Ordering as Comparison,
    collections::{BTreeMap, BTreeSet, hash_map::Entry},
};

use ahash::{HashMap, HashMapExt as _};
use meticulous::OptionExt as _;
use nervix_connector_websockets::CompiledSignalingProtocol;
use nervix_primitives::{
    publication::{ArcSwap, Guard},
    sync::{Arc, CancellationToken, StdArc, blocking::Mutex},
    task::{TaskTracker, TaskTrackerToken},
};
use sorted_vec::SortedVec;

use super::{
    DomainName, DomainNodeRef, EndpointType, HttpRouteKey, RoutedEndpoint,
    endpoint::normalize_http_host, endpoint_acknowledgement::EndpointReplies,
};
use crate::registry::{HeldHostname, UnfinishedPass};

/// The intake of one source of an ingestor, or of the stand-in such a source leaves, shared by
/// every seat it takes.
pub(super) struct EndpointBinding<T> {
    inner: Arc<EndpointBindingLifetime<T>>,
}

struct EndpointBindingLifetime<T> {
    #[cfg_attr(
        nervix_lint,
        nervix::identity(node, reason = "endpoint intake belongs to this domain node")
    )]
    identity: DomainNodeRef,
    intake: T,
    /// Whether this lifetime stands in for an ingestor between two of its sources. It admits
    /// requests only into the ingestor's quiesce, and the next source takes its seats when it
    /// binds.
    stands_in: bool,
    handoffs: TaskTracker,
    interrupted: CancellationToken,
}

impl<T> Clone for EndpointBinding<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T> EndpointBinding<T> {
    /// The intake of a source of `identity`.
    fn source(identity: DomainNodeRef, intake: T) -> Self {
        Self {
            inner: Arc::new(EndpointBindingLifetime {
                identity,
                intake,
                stands_in: false,
                handoffs: TaskTracker::new(),
                interrupted: CancellationToken::new(),
            }),
        }
    }

    /// The stand-in of `source`, which admits through `intake`.
    fn stand_in_for(source: &Self, intake: T) -> Self {
        Self {
            inner: Arc::new(EndpointBindingLifetime {
                identity: source.identity().clone(),
                intake,
                stands_in: true,
                handoffs: TaskTracker::new(),
                interrupted: CancellationToken::new(),
            }),
        }
    }

    pub(super) fn identity(&self) -> &DomainNodeRef {
        &self.inner.identity
    }

    /// The intake, which whoever holds this lifetime keeps past the end of its admission.
    pub(super) fn intake(&self) -> &T {
        &self.inner.intake
    }

    /// Whether this lifetime still admits requests.
    pub(super) fn admits(&self) -> bool {
        !self.inner.handoffs.is_closed()
    }

    fn is(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    fn close_admission(&self) {
        self.inner.handoffs.close();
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
}

/// Who has a seat, and so what becomes of a request or a frame that reaches it.
enum SeatOccupancy<T> {
    /// A source of the ingestor, or its stand-in, takes requests and frames.
    Taken(EndpointBinding<T>),
    /// The ingestor goes on at another seat of the same route, on terms this seat's connections did
    /// not open with: its next source replies to frames otherwise, or the route signals otherwise.
    /// Such a connection closes, so its client opens one that reaches the ingestor there. A request
    /// already on its way here still reaches the ingestor `through` the intake that had the seat.
    Reseated { through: EndpointBinding<T> },
    /// The ingestor's next source reads other routes. A request already on its way here still
    /// reaches the ingestor's quiesce `through` its stand-in, and nothing takes a frame here.
    Departed { through: EndpointBinding<T> },
    /// The ingestor ended here, so nothing takes what reaches the seat.
    Vacated,
}

/// What a client finds at a seat: what lets it through, or why nothing takes what it sends.
pub(super) enum SeatAdmission<A> {
    Through(A),
    /// The ingestor goes on at another seat of the route, which only a connection opened since
    /// reaches.
    Reseated,
    Ended,
}

impl<T> SeatOccupancy<T> {
    /// What a `client` finds here, whether or not the intake it names has closed since. A request
    /// asks once, so any intake of the ingestor may take it. A connection stays, so it goes on only
    /// where it opened.
    fn admission(&self, client: EndpointType) -> SeatAdmission<&EndpointBinding<T>> {
        match (self, client) {
            (Self::Taken(binding), EndpointType::Http | EndpointType::Websockets)
            | (
                Self::Reseated { through: binding } | Self::Departed { through: binding },
                EndpointType::Http,
            ) => SeatAdmission::Through(binding),
            (Self::Reseated { .. }, EndpointType::Websockets) => SeatAdmission::Reseated,
            (Self::Departed { .. }, EndpointType::Websockets)
            | (Self::Vacated, EndpointType::Http | EndpointType::Websockets)
            | (_, EndpointType::Prometheus) => SeatAdmission::Ended,
        }
    }
}

/// Keeps the intake that had a seat for whoever found it there, also after the seat changed hands.
pub(super) struct EndpointIntakeLease<T> {
    occupancy: Guard<StdArc<SeatOccupancy<T>>>,
}

impl<T> EndpointIntakeLease<T> {
    fn binding(&self) -> &EndpointBinding<T> {
        match &**self.occupancy {
            SeatOccupancy::Taken(binding)
            | SeatOccupancy::Reseated { through: binding }
            | SeatOccupancy::Departed { through: binding } => binding,
            SeatOccupancy::Vacated => unreachable!("a lease is taken from a seat with an intake"),
        }
    }

    pub(super) fn intake(&self) -> &T {
        self.binding().intake()
    }

    /// Resolves if an enforced end interrupts the exact lifetime of this intake.
    pub(super) async fn interrupted(&self) {
        self.binding().inner.interrupted.cancelled().await;
    }
}

/// The intake one request or frame borrowed from a seat.
pub(super) struct EndpointHandoff<T> {
    pub(super) lease: EndpointIntakeLease<T>,
    /// Keeps the intake's graceful end waiting until the borrower handed its records over.
    pub(super) token: TaskTrackerToken,
}

/// The seat one ingestor has on one route. Its sources take the seat in turn, with a stand-in
/// between two of them, so a request or a connection that holds the seat keeps reaching the
/// ingestor while a statement replaces its source.
pub(super) struct EndpointSeat<T> {
    inner: Arc<EndpointSeatState<T>>,
}

struct EndpointSeatState<T> {
    #[cfg_attr(
        nervix_lint,
        nervix::identity(node, reason = "a seat belongs to the ingestor of this domain node")
    )]
    identity: DomainNodeRef,
    /// When the route table created this seat, relative to every other it created. A route keeps
    /// its seats in this order, so an ingestor keeps its place through its next sources, and a seat
    /// that a later publication puts on a route again takes its place there. The first failure of a
    /// request therefore stays the one of the earliest seat.
    sequence: u64,
    /// How the ingestor replies to the frames it takes here. A source that replies otherwise takes
    /// another seat, so this holds for as long as a connection has the seat.
    replies: EndpointReplies,
    /// Written only by the change of the route table whose turn it is.
    occupancy: ArcSwap<SeatOccupancy<T>>,
}

impl<T> Clone for EndpointSeat<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

/// Seats compare by their creation sequence, which the one route table that creates them makes
/// unique, so equal seats are the same seat.
impl<T> PartialEq for EndpointSeat<T> {
    fn eq(&self, other: &Self) -> bool {
        self.inner.sequence == other.inner.sequence
    }
}

impl<T> Eq for EndpointSeat<T> {}

impl<T> PartialOrd for EndpointSeat<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Comparison> {
        Some(self.cmp(other))
    }
}

impl<T> Ord for EndpointSeat<T> {
    fn cmp(&self, other: &Self) -> Comparison {
        self.inner.sequence.cmp(&other.inner.sequence)
    }
}

impl<T> EndpointSeat<T> {
    pub(super) fn identity(&self) -> &DomainNodeRef {
        &self.inner.identity
    }

    /// Looks at the intake a `client` goes through here now, without counting as one of its
    /// handoffs. A source gives its seats up before it closes, so one found closed is read again
    /// until the seat names who followed it.
    pub(super) fn lease(&self, client: EndpointType) -> SeatAdmission<EndpointIntakeLease<T>> {
        let mut occupancy = self.inner.occupancy.load();
        loop {
            match occupancy.admission(client) {
                SeatAdmission::Through(binding) if binding.admits() => {
                    return SeatAdmission::Through(EndpointIntakeLease { occupancy });
                }
                SeatAdmission::Through(_) => {}
                SeatAdmission::Reseated => return SeatAdmission::Reseated,
                SeatAdmission::Ended => return SeatAdmission::Ended,
            }
            let next = self.inner.occupancy.load();
            if StdArc::ptr_eq(&occupancy, &next) {
                // An enforced stop interrupted the source, which gives its seats up as it closes.
                return SeatAdmission::Ended;
            }
            occupancy = next;
        }
    }

    /// Borrows the intake a `client` goes through here until its request or frame finishes its
    /// handoff. The tracker counts the token before its closed bit is checked, so a close either
    /// counts this handoff or refuses it, and what it refuses reaches whoever has the seat next.
    fn borrow_for_handoff(&self, client: EndpointType) -> SeatAdmission<EndpointHandoff<T>> {
        loop {
            let lease = match self.lease(client) {
                SeatAdmission::Through(lease) => lease,
                SeatAdmission::Reseated => return SeatAdmission::Reseated,
                SeatAdmission::Ended => return SeatAdmission::Ended,
            };
            let token = lease.binding().inner.handoffs.token();
            if lease.binding().admits() {
                return SeatAdmission::Through(EndpointHandoff { lease, token });
            }
        }
    }

    fn occupy(&self, occupancy: SeatOccupancy<T>) {
        self.inner.occupancy.store(StdArc::new(occupancy));
    }

    /// The intake that has this seat, if one does.
    fn occupant(&self) -> Option<EndpointBinding<T>> {
        match &**self.inner.occupancy.load() {
            SeatOccupancy::Taken(binding) => Some(binding.clone()),
            SeatOccupancy::Reseated { .. }
            | SeatOccupancy::Departed { .. }
            | SeatOccupancy::Vacated => None,
        }
    }

    /// The stand-in that has this seat, if one does.
    fn stand_in(&self) -> Option<EndpointBinding<T>> {
        match self.occupant() {
            Some(binding) if binding.inner.stands_in => Some(binding),
            Some(_) | None => None,
        }
    }

    /// The source that has this seat, if one does.
    fn source(&self) -> Option<EndpointBinding<T>> {
        match self.occupant() {
            Some(binding) if !binding.inner.stands_in => Some(binding),
            Some(_) | None => None,
        }
    }

    /// Whether a source that still admits requests has this seat.
    pub(super) fn answers(&self) -> bool {
        match self.source() {
            Some(source) => source.admits(),
            None => false,
        }
    }

    fn is_taken_by(&self, source: &EndpointBinding<T>) -> bool {
        self.source().is_some_and(|current| current.is(source))
    }

    /// Whether another source of the same ingestor as `source` has this seat.
    fn is_taken_by_other_than(&self, source: &EndpointBinding<T>) -> bool {
        self.identity() == source.identity()
            && self.source().is_some_and(|current| !current.is(source))
    }

    /// Ends this seat, and interrupts the source that has it with every request that still depends
    /// on it. A stand-in only loses this seat, since it may keep its ingestor's others.
    fn end(&self) {
        if let Some(source) = self.vacate() {
            source.interrupt();
        }
    }

    /// Ends this seat, and returns the source that had it, if one did.
    fn vacate(&self) -> Option<EndpointBinding<T>> {
        let source = self.source();
        self.occupy(SeatOccupancy::Vacated);
        source
    }
}

/// A seat its ingestor gives up for another one. Whoever holds it learns so once the table that
/// lists the other is published.
struct LeftSeat<T> {
    seat: EndpointSeat<T>,
    /// What a request already on its way to the seat still goes through.
    through: EndpointBinding<T>,
}

impl<T> LeftSeat<T> {
    /// The ingestor goes on at another seat of this route.
    fn reseat(self) {
        let Self { seat, through } = self;
        seat.occupy(SeatOccupancy::Reseated { through });
    }

    /// The ingestor goes on at other routes.
    fn depart(self) {
        let Self { seat, through } = self;
        seat.occupy(SeatOccupancy::Departed { through });
    }
}

/// One immutable resolved route, retained by a request or an entire WebSocket connection. It
/// belongs to the domain that declares it, and only the seats of that domain's ingestors are on it.
pub(crate) struct EndpointIntakeRoute<T> {
    declaration: RouteDeclaration,
    /// In the order the route table created them.
    seats: SortedVec<EndpointSeat<T>>,
}

impl<T> Clone for EndpointIntakeRoute<T> {
    fn clone(&self) -> Self {
        Self {
            declaration: self.declaration.clone(),
            seats: self.seats.clone(),
        }
    }
}

impl<T> EndpointIntakeRoute<T> {
    pub(crate) fn endpoint_type(&self) -> EndpointType {
        self.declaration.definition.endpoint_type()
    }

    pub(crate) fn signaling_protocol(&self) -> Option<&Arc<CompiledSignalingProtocol>> {
        let installed = self.declaration.definition.signaling_protocol()?;
        Some(installed.compiled())
    }

    /// The domain's measurements are served from the registry retained by the resolved route.
    pub(crate) fn prometheus_registry(
        &self,
    ) -> Option<&nervix_connector_prometheus::PrometheusExpositionRegistry> {
        self.declaration
            .definition
            .prometheus_registry()
            .map(StdArc::as_ref)
    }

    /// The domain that declares this route.
    fn owner(&self) -> &DomainName {
        &self.declaration.domain
    }

    pub(super) fn seats(&self) -> &[EndpointSeat<T>] {
        &self.seats
    }

    /// Borrows, for one request or frame of a client that holds this route, the intake of every
    /// ingestor that still takes it. An ingestor that ended here takes no part, so the others decide
    /// what the client is told. Nothing is borrowed for a connection that no longer has what it
    /// opened with: one of its ingestors goes on where the connection does not reach it, or the last
    /// one that answered its frames ended. It closes, and its client sends the frame again on a
    /// connection that reaches every ingestor.
    pub(super) fn borrow_for_handoff(&self) -> Vec<EndpointHandoff<T>> {
        let client = self.endpoint_type();
        let mut handoffs = Vec::with_capacity(self.seats.len());
        let mut answers_remain = false;
        let mut answers_ended = false;
        for seat in &self.seats {
            let answers = seat.inner.replies == EndpointReplies::Acknowledged;
            match seat.borrow_for_handoff(client) {
                SeatAdmission::Through(handoff) => {
                    answers_remain |= answers;
                    handoffs.push(handoff);
                }
                SeatAdmission::Ended => answers_ended |= answers,
                SeatAdmission::Reseated => return Vec::new(),
            }
        }
        match client {
            EndpointType::Websockets if answers_ended && !answers_remain => Vec::new(),
            EndpointType::Websockets | EndpointType::Http => handoffs,
            EndpointType::Prometheus => Vec::new(),
        }
    }

    /// The route `declaration` declares, which reaches no ingestor yet.
    fn declared(declaration: RouteDeclaration) -> Self {
        Self {
            declaration,
            seats: SortedVec::new(),
        }
    }
}

/// What one domain declares for one host and path.
#[derive(Clone)]
struct RouteDeclaration {
    domain: DomainName,
    definition: RoutedEndpoint,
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

/// What the domains of one revision declare for one hostname: for each path, the domain that
/// declares it and its definition.
#[derive(Clone, Default)]
struct HostDefinitions {
    paths: HashMap<String, RouteDeclaration>,
}

impl HostDefinitions {
    fn declare(&mut self, path: &str, domain: &DomainName, definition: &RoutedEndpoint) {
        self.add(
            path.to_owned(),
            RouteDeclaration {
                domain: domain.clone(),
                definition: definition.clone(),
            },
        );
    }

    /// Gives the route of `path` to `declaration`. Two domains declare one host and path only in
    /// state from before a hostname belonged to one domain, and the first of them in name order
    /// keeps the route then, as the registry names that one as the hostname's owner.
    fn add(&mut self, path: String, declaration: RouteDeclaration) {
        match self.paths.entry(path) {
            Entry::Vacant(vacant) => {
                vacant.insert(declaration);
            }
            Entry::Occupied(mut occupied) => {
                if declaration.domain <= occupied.get().domain {
                    occupied.insert(declaration);
                }
            }
        }
    }

    /// What `domain` declares for `path`, if the route is its.
    fn definition(&self, path: &str, domain: &DomainName) -> Option<&RoutedEndpoint> {
        let declaration = self.paths.get(path)?;
        if declaration.domain != *domain {
            return None;
        }
        Some(&declaration.definition)
    }

    /// Takes away every route of the domains that `leaving` selects.
    fn withdraw(&mut self, leaving: impl Fn(&DomainName) -> bool) {
        self.paths
            .retain(|_, declaration| !leaving(&declaration.domain));
    }

    /// Puts the routes in `staying` in place of whatever is declared for their paths, since a route
    /// that stays as it was keeps its owner.
    fn keep(&mut self, staying: Self) {
        self.paths.extend(staying.paths);
    }
}

/// Every published route by host and path, with the seats of the ingestors each reaches.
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

    fn route_mut(&mut self, key: &HttpRouteKey) -> Option<&mut Arc<EndpointIntakeRoute<T>>> {
        self.hosts.get_mut(&key.host)?.get_mut(&key.path)
    }

    /// What `domain` declares on the published route of `key`, if the route is its.
    fn definition(&self, key: &HttpRouteKey, domain: &DomainName) -> Option<&RoutedEndpoint> {
        let route = self.route(&key.host, &key.path)?;
        if route.owner() != domain {
            return None;
        }
        Some(&route.declaration.definition)
    }

    /// Publishes `definitions` as the whole route set of `host`, which reaches no ingestor yet. A
    /// host without a definition is not published.
    fn declare(&mut self, host: &str, definitions: HostDefinitions) {
        let mut paths = HashMap::with_capacity(definitions.paths.len());
        for (path, declaration) in definitions.paths {
            paths.insert(path, Arc::new(EndpointIntakeRoute::declared(declaration)));
        }
        if paths.is_empty() {
            self.hosts.remove(host);
        } else {
            self.hosts.insert(host.to_owned(), paths);
        }
    }

    /// Puts `seat` on the published route of `key`, in its place among the route's seats.
    fn attach(&mut self, key: &HttpRouteKey, seat: &EndpointSeat<T>) {
        if let Some(route) = self.route_mut(key) {
            Arc::make_mut(route).seats.insert(seat.clone());
        }
    }

    /// Takes `seat` off the route of `key`, if it is on it.
    fn detach(&mut self, key: &HttpRouteKey, seat: &EndpointSeat<T>) {
        if let Some(route) = self.route_mut(key)
            && route.seats.binary_search(seat).is_ok()
        {
            Arc::make_mut(route).seats.remove_item(seat);
        }
    }

    /// Takes every route of `domain` away. The seats of its ingestors ended already, and no other
    /// domain's ingestor has a seat on its routes.
    fn withdraw(&mut self, domain: &DomainName) {
        self.hosts.retain(|_, paths| {
            paths.retain(|_, route| route.owner() != domain);
            !paths.is_empty()
        });
    }
}

/// A seat its ingestor goes on with. An intake of the ingestor has it.
struct ListedSeat<T> {
    seat: EndpointSeat<T>,
    key: Arc<HttpRouteKey>,
    /// What the ingestor's domain declared for the route when a publication last put the seat on
    /// it, which the connections that hold the seat opened with. None before the first one does.
    opened_with: Option<RoutedEndpoint>,
}

impl<T> Clone for ListedSeat<T> {
    fn clone(&self) -> Self {
        Self {
            seat: self.seat.clone(),
            key: self.key.clone(),
            opened_with: self.opened_with.clone(),
        }
    }
}

impl<T> ListedSeat<T> {
    fn new(seat: EndpointSeat<T>, key: &HttpRouteKey) -> Self {
        Self {
            seat,
            key: Arc::new(key.clone()),
            opened_with: None,
        }
    }

    fn domain(&self) -> &DomainName {
        &self.seat.identity().domain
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
    /// The domain is stopping. Its ingestors keep their seats for the requests they admitted, and
    /// for the revision that calls the stop off.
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
    /// The ingestors that the revision drops, or an earlier one did in a domain that is behind, and
    /// that go on answering those hostnames.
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
    /// Every seat an ingestor goes on with, by its sequence.
    seats: BTreeMap<u64, ListedSeat<T>>,
    held: HeldHosts,
    installation: RouteTableInstallation,
}

impl<T> Default for EndpointRouteTable<T> {
    fn default() -> Self {
        Self {
            published: PublishedHosts::default(),
            seats: BTreeMap::new(),
            held: HeldHosts::default(),
            installation: RouteTableInstallation::default(),
        }
    }
}

impl<T> Clone for EndpointRouteTable<T> {
    fn clone(&self) -> Self {
        Self {
            published: self.published.clone(),
            seats: self.seats.clone(),
            held: self.held.clone(),
            installation: self.installation,
        }
    }
}

/// The table a revision leads to, and what becomes of the seats it does not list.
struct InstallingTable<T> {
    table: EndpointRouteTable<T>,
    /// The seats whose ingestor goes on at another seat of the route.
    reseated: Vec<LeftSeat<T>>,
    /// The seats on routes that their domain no longer declares.
    ended: Vec<EndpointSeat<T>>,
}

impl<T> EndpointRouteTable<T> {
    /// The table once this node installed `revision`. Every hostname publishes what the revision
    /// declares, except where [`Self::keep_routes`] leaves the routes of a domain as they are. Every
    /// ingestor goes on, but a stand-in loses its seat on a route once its domain runs the revision
    /// and no longer declares the route.
    fn installing(
        &self,
        revision: &RevisionRoutes,
        turn: &mut EndpointRouteTurn,
    ) -> InstallingTable<T> {
        let mut next = Self {
            published: PublishedHosts::default(),
            seats: BTreeMap::new(),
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
        let mut reseated = Vec::new();
        let mut ended = Vec::new();
        for listed in self.seats.values() {
            let domain = listed.domain();
            if listed.seat.stand_in().is_some()
                && !revision.is_behind(domain)
                && next.published.definition(&listed.key, domain).is_none()
                && !revision.declares(&listed.key, domain)
            {
                ended.push(listed.seat.clone());
                continue;
            }
            reseated.extend(next.list(listed.clone(), turn));
        }
        InstallingTable {
            table: next,
            reseated,
            ended,
        }
    }

    /// Leaves the routes that stay on `host` as they are: puts them into `definitions`, which hold
    /// what `revision` declares there, in place of everything it declares for their domains and of
    /// whatever another domain declares on their paths. A domain whose route the revision declares
    /// too serves it as the revision does, since its ingestor may start again before the hostname
    /// passes on.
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
                let domain = route.owner();
                if revision.keeps(host, domain) {
                    let previous = &route.declaration.definition;
                    let definition = match definitions.definition(path, domain) {
                        Some(next) if next.endpoint_type() == previous.endpoint_type() => next,
                        Some(_) | None => previous,
                    };
                    staying.declare(path, domain, definition);
                    kept.domains.insert(domain.clone());
                }
                for seat in route.seats() {
                    answering.insert(seat.identity());
                }
            }
        }
        definitions.withdraw(|domain| revision.keeps(host, domain));
        definitions.keep(staying);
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

    /// Lists `listed`, and puts its seat on its route where the ingestor's domain publishes one that
    /// may reach the ingestor.
    ///
    /// The connections that hold the seat opened with what the domain declared there before. Where
    /// it declares something else now, the ingestor goes on at a new seat of `turn`, and the one it
    /// leaves is returned, for its connections to learn so once the table that lists the new one is
    /// published.
    fn list(
        &mut self,
        mut listed: ListedSeat<T>,
        turn: &mut EndpointRouteTurn,
    ) -> Option<LeftSeat<T>> {
        let mut left = None;
        if self.held.admits(&listed.key.host, listed.seat.identity())
            && let Some(definition) = self.published.definition(&listed.key, listed.domain())
            && definition.endpoint_type() != EndpointType::Prometheus
        {
            let definition = definition.clone();
            if let Some(opened_with) = &listed.opened_with
                && *opened_with != definition
                && let Some(through) = listed.seat.occupant()
            {
                let seat = turn.seat(&through, listed.seat.inner.replies);
                let seat = std::mem::replace(&mut listed.seat, seat);
                left = Some(LeftSeat { seat, through });
            }
            listed.opened_with = Some(definition);
            self.published.attach(&listed.key, &listed.seat);
        }
        self.seats.insert(listed.seat.inner.sequence, listed);
        left
    }

    /// Takes `listed` out of the table and off its route.
    fn unlist(&mut self, listed: &ListedSeat<T>) {
        self.seats.remove(&listed.seat.inner.sequence);
        self.published.detach(&listed.key, &listed.seat);
    }

    /// Every seat that `chosen` selects. The scan visits each seat once, as the cold writers that
    /// derive a replacement table do.
    fn chosen(&self, chosen: impl Fn(&ListedSeat<T>) -> bool) -> Vec<ListedSeat<T>> {
        let mut seats = Vec::new();
        for listed in self.seats.values() {
            if chosen(listed) {
                seats.push(listed.clone());
            }
        }
        seats
    }

    /// Takes every seat that `leaving` selects out of the table and off its route, and returns them
    /// as they are.
    fn unlist_each(&mut self, leaving: impl Fn(&ListedSeat<T>) -> bool) -> Vec<EndpointSeat<T>> {
        let mut unlisted = Vec::new();
        for listed in self.chosen(leaving) {
            self.unlist(&listed);
            unlisted.push(listed.seat);
        }
        unlisted
    }

    /// The held hostnames whose next owners all answer on this node.
    fn ready_hosts(&self) -> BTreeSet<String> {
        let mut ready = BTreeSet::new();
        for (host, held) in &self.held.hosts {
            let HeldHost::Prepared(switch) = held else {
                continue;
            };
            let mut answering = BTreeSet::new();
            for listed in self.seats.values() {
                if &listed.key.host == host && listed.seat.answers() {
                    answering.insert(listed.seat.identity());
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
    /// ingestors that answer it. Returns the seats that an ingestor leaves for another one there.
    fn switch(&mut self, host: &str, turn: &mut EndpointRouteTurn) -> Vec<LeftSeat<T>> {
        let mut left = Vec::new();
        let Some(HeldHost::Prepared(switch)) = self.held.hosts.remove(host) else {
            return left;
        };
        self.held.kept.remove(host);
        self.published.declare(host, switch.next);
        for listed in self.chosen(|listed| listed.key.host == host) {
            self.seats.remove(&listed.seat.inner.sequence);
            left.extend(self.list(listed, turn));
        }
        left
    }
}

/// What a lifecycle change of the table uses while it has its turn.
#[derive(Default)]
struct EndpointRouteTurn {
    /// The creation sequence of the next seat.
    next_seat: u64,
}

impl EndpointRouteTurn {
    /// A new seat of the ingestor of `binding`, which has it and replies to frames as `replies`
    /// says.
    fn seat<T>(
        &mut self,
        binding: &EndpointBinding<T>,
        replies: EndpointReplies,
    ) -> EndpointSeat<T> {
        let sequence = self.next_seat;
        self.next_seat = sequence
            .checked_add(1)
            .assured("a node creates fewer seats than u64 counts");
        EndpointSeat {
            inner: Arc::new(EndpointSeatState {
                identity: binding.identity().clone(),
                sequence,
                replies,
                occupancy: ArcSwap::from_pointee(SeatOccupancy::Taken(binding.clone())),
            }),
        }
    }
}

/// Cold lifecycle writers derive a whole replacement; readers perform borrowed map lookups.
///
/// One lifecycle change spans the table and the seats it lists, so changes take turns, and each
/// finds what the previous one left: every listed seat has an intake, and a seat that leaves the
/// table never changes hands again. Requests and connections wait for no turn. A change that moves
/// an ingestor to another seat publishes that seat before it closes the connections of the first,
/// so a client that connects again at once finds the ingestor there.
pub(super) struct EndpointIntakeRoutes<T> {
    current: ArcSwap<EndpointRouteTable<T>>,
    turn: Mutex<EndpointRouteTurn>,
}

impl<T> Default for EndpointIntakeRoutes<T> {
    fn default() -> Self {
        Self {
            current: ArcSwap::from_pointee(EndpointRouteTable::default()),
            turn: Mutex::new(EndpointRouteTurn::default()),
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
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a schedule application, the start and end of an ingestor's source, a domain's \
                  stop and the node's shutdown each change the table once; requests and \
                  connections only read what they publish"
    )
)]
impl<T> EndpointIntakeRoutes<T> {
    /// The current table, for the change whose turn it is to derive the next one from.
    fn derive(&self) -> EndpointRouteTable<T> {
        EndpointRouteTable::clone(&self.current.load())
    }

    fn publish(&self, next: EndpointRouteTable<T>) {
        self.current.store(StdArc::new(next));
    }

    /// Publishes every route of an installed `revision` in one step, after which a missing route is
    /// one that no domain publishes. A held hostname keeps the routes it had until
    /// [`Self::switch`]. After a pass that failed, what the revision's
    /// [`UnfinishedPass`] names stays as it is, and only an earlier revision that every domain ran
    /// makes a missing route final.
    ///
    /// A stand-in stays on a route its domain still declares, so requests and connections keep
    /// following that ingestor's quiesce until its next source binds. Where the declaration
    /// changed, it has another seat of the route from here on, because the connections of the first
    /// opened with other signaling.
    pub(super) fn install_revision(&self, revision: &RevisionRoutes) {
        let mut turn = self.turn.lock();
        let InstallingTable {
            table,
            reseated,
            ended,
        } = self.current.load().installing(revision, &mut turn);
        self.publish(table);
        for left in reseated {
            left.reseat();
        }
        for seat in ended {
            seat.end();
        }
    }

    /// The ingestors with a source on a route of each published hostname.
    pub(super) fn serving_ingestors(&self) -> BTreeMap<String, BTreeSet<DomainNodeRef>> {
        let current = self.current.load();
        let mut serving = BTreeMap::new();
        for (host, paths) in &current.published.hosts {
            let mut ingestors = BTreeSet::new();
            for route in paths.values() {
                for seat in route.seats() {
                    if seat.answers() {
                        ingestors.insert(seat.identity().clone());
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
                domains.insert(route.owner().clone());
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
    /// returns those hostnames. A request that resolved a route before, and a connection that opened
    /// on one, keep the ingestors they found there.
    pub(super) fn switch(&self) -> BTreeSet<String> {
        let mut turn = self.turn.lock();
        let mut next = self.derive();
        let switched = next.ready_hosts();
        if switched.is_empty() {
            return switched;
        }
        let mut reseated = Vec::new();
        for host in &switched {
            reseated.extend(next.switch(host, &mut turn));
        }
        self.publish(next);
        for left in reseated {
            left.reseat();
        }
        switched
    }

    /// Ends every seat of `domain`, whose execution stops for good, and leaves its routes to the
    /// revision that drops them with everything else it changes.
    pub(super) fn end_domain(&self, domain: &DomainName) {
        self.end_each(|listed| listed.domain() == domain);
    }

    /// Ends every source of `domain` that outlived the execution it belongs to, which another
    /// execution replaces. A stand-in goes on until its ingestor's next source binds.
    pub(super) fn end_sources(&self, domain: &DomainName) {
        self.end_each(|listed| listed.domain() == domain && listed.seat.source().is_some());
    }

    /// Ends every seat that `ending` selects, and interrupts the sources that have them.
    fn end_each(&self, ending: impl Fn(&ListedSeat<T>) -> bool) {
        let _turn = self.turn.lock();
        let mut next = self.derive();
        let ended = next.unlist_each(ending);
        if ended.is_empty() {
            return;
        }
        self.publish(next);
        for seat in ended {
            seat.end();
        }
    }

    /// Withdraws every route of `domain` and ends every seat its ingestors have.
    pub(super) fn withdraw_domain(&self, domain: &DomainName) {
        let _turn = self.turn.lock();
        let mut next = self.derive();
        let ended = next.unlist_each(|listed| listed.domain() == domain);
        next.published.withdraw(domain);
        for held in next.held.hosts.values_mut() {
            if let HeldHost::Prepared(switch) = held {
                switch.next.withdraw(|leaving| leaving == domain);
            }
        }
        self.publish(next);
        for seat in ended {
            seat.end();
        }
    }

    /// Binds `intake`, a new source of `identity` that replies to frames as `replies` says, and
    /// that reads from every route of `keys`: from each its domain publishes now, and from each a
    /// later publication brings. A route of `keys` that another domain publishes takes no seat of
    /// the source; the table keeps the seat until a publication gives that route to the source's
    /// domain. So a hostname that is held for its next owners reaches a source of one of them only
    /// once it switches.
    ///
    /// The source takes the seat of its ingestor's stand-in, with the requests and connections that
    /// hold it, unless it replies to frames otherwise than the source before it: then it takes a
    /// seat of its own. A stand-in on any other route leaves it, since its ingestor no longer reads
    /// there. No stand-in ends: a request that still goes through one reaches the quiesce, whose
    /// payloads this source's replay delivers.
    pub(super) fn bind(
        &self,
        identity: DomainNodeRef,
        intake: T,
        replies: EndpointReplies,
        keys: &[HttpRouteKey],
    ) -> EndpointBinding<T> {
        let source = EndpointBinding::source(identity, intake);
        let mut turn = self.turn.lock();
        let mut next = self.derive();
        // A route has at most one seat a stand-in of the ingestor has, because the next source to
        // bind takes it before that source can leave another.
        let mut standing = HashMap::new();
        for listed in next.chosen(|listed| listed.seat.identity() == source.identity()) {
            if let Some(through) = listed.seat.stand_in() {
                standing.insert(
                    HttpRouteKey::clone(&listed.key),
                    StandInSeat { listed, through },
                );
            }
        }
        let mut reseated = Vec::new();
        for key in keys {
            if let Some(StandInSeat { listed, through }) = standing.remove(key) {
                if listed.seat.inner.replies == replies {
                    listed.seat.occupy(SeatOccupancy::Taken(source.clone()));
                    continue;
                }
                next.unlist(&listed);
                reseated.push(LeftSeat {
                    seat: listed.seat,
                    through,
                });
            }
            next.list(ListedSeat::new(turn.seat(&source, replies), key), &mut turn);
        }
        let mut departed = Vec::new();
        for StandInSeat { listed, through } in standing.into_values() {
            next.unlist(&listed);
            departed.push(LeftSeat {
                seat: listed.seat,
                through,
            });
        }
        self.publish(next);
        for left in reseated {
            left.reseat();
        }
        for left in departed {
            left.depart();
        }
        source
    }

    /// Ends `source`, whose ingestor goes on, and leaves a stand-in that admits through `stand_in`
    /// in every seat it has. The stand-in has the seats before `source` closes, so whoever `source`
    /// refuses finds it there.
    pub(super) fn hand_over(&self, source: &EndpointBinding<T>, stand_in: T) {
        let stand_in = EndpointBinding::stand_in_for(source, stand_in);
        let _turn = self.turn.lock();
        let mut next = self.derive();
        let mut reseated = Vec::new();
        for listed in next.chosen(|listed| listed.seat.is_taken_by(source)) {
            // A newer source of the same ingestor that bound first keeps the route to itself, so no
            // request reaches both. A request on its way to `source` reaches the stand-in, whose
            // quiesce that source replays.
            let newer = next
                .seats
                .values()
                .any(|other| other.key == listed.key && other.seat.is_taken_by_other_than(source));
            if newer {
                next.unlist(&listed);
                reseated.push(LeftSeat {
                    seat: listed.seat,
                    through: stand_in.clone(),
                });
            } else {
                listed.seat.occupy(SeatOccupancy::Taken(stand_in.clone()));
            }
        }
        self.publish(next);
        for left in reseated {
            left.reseat();
        }
        source.close_admission();
    }

    /// Ends every seat of `identity`, on a published route or not: its ingestor takes no more input
    /// on this node. A source that still has one admits nothing further, and finishes what it
    /// admitted.
    pub(super) fn retire(&self, identity: &DomainNodeRef) {
        let _turn = self.turn.lock();
        let mut next = self.derive();
        let ended = next.unlist_each(|listed| listed.seat.identity() == identity);
        if ended.is_empty() {
            return;
        }
        self.publish(next);
        // A source gives up every seat before it closes, so whoever finds it closed finds the seat
        // empty.
        let mut sources = Vec::new();
        for seat in ended {
            sources.extend(seat.vacate());
        }
        for source in sources {
            source.close_admission();
        }
    }

    /// Ends `source` and every seat it has, on a published route or not.
    pub(super) fn unbind(&self, source: &EndpointBinding<T>) {
        let _turn = self.turn.lock();
        let mut next = self.derive();
        // End admission first, including through route allocations retained by connections.
        for seat in next.unlist_each(|listed| listed.seat.is_taken_by(source)) {
            seat.occupy(SeatOccupancy::Vacated);
        }
        source.close_admission();
        self.publish(next);
    }

    pub(super) fn clear(&self) {
        let _turn = self.turn.lock();
        let cleared = self.current.load_full();
        self.publish(EndpointRouteTable::default());
        for listed in cleared.seats.values() {
            listed.seat.end();
        }
    }
}

/// A listed seat that a stand-in has.
struct StandInSeat<T> {
    listed: ListedSeat<T>,
    through: EndpointBinding<T>,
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
