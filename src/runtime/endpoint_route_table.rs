//! Published server endpoint definitions, ingestors' seats on them, and intake lifetimes.
//!
//! Layer: data plane.
//! - **Owns.** Whole-table endpoint publication, the seat each ingestor has on a route, which its
//!   sources take in turn, and the exact lifetime of each bound intake.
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
    publication::{ArcSwap, Guard},
    sync::{Arc, CancellationToken, StdArc, blocking::Mutex},
    task::{TaskTracker, TaskTrackerToken},
};
use sorted_vec::SortedVec;

use super::{
    DomainName, DomainNodeRef, EndpointType, HttpRouteKey, RoutedEndpoint,
    endpoint::normalize_http_host, endpoint_acknowledgement::EndpointReplies,
};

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
    /// already on its way here still reaches the ingestor's quiesce through `stand_in`.
    Reseated { stand_in: EndpointBinding<T> },
    /// The ingestor's next source reads other routes. A request already on its way here still
    /// reaches the ingestor's quiesce through `stand_in`, and nothing takes a frame here.
    Departed { stand_in: EndpointBinding<T> },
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
                Self::Reseated { stand_in: binding } | Self::Departed { stand_in: binding },
                EndpointType::Http,
            ) => SeatAdmission::Through(binding),
            (Self::Reseated { .. }, EndpointType::Websockets) => SeatAdmission::Reseated,
            (Self::Departed { .. }, EndpointType::Websockets)
            | (Self::Vacated, EndpointType::Http | EndpointType::Websockets) => {
                SeatAdmission::Ended
            }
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
            | SeatOccupancy::Reseated { stand_in: binding }
            | SeatOccupancy::Departed { stand_in: binding } => binding,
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
    /// its seats in this order, so an ingestor keeps its place through its next sources and through
    /// a stop of its domain that is called off, and the first failure of a request stays the one of
    /// the earliest seat.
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

    /// Whether `identity` has one of `seats`.
    fn any_of(seats: &[Self], identity: &DomainNodeRef) -> bool {
        seats.iter().any(|seat| seat.identity() == identity)
    }

    /// Takes every seat `identity` has out of `seats`.
    fn take_all_of(seats: &mut SortedVec<Self>, identity: &DomainNodeRef) -> Vec<Self> {
        let mut taken = Vec::new();
        seats.retain(|seat| {
            if seat.identity() != identity {
                return true;
            }
            taken.push(seat.clone());
            false
        });
        taken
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

    /// The stand-in that has this seat, if one does.
    fn stand_in(&self) -> Option<EndpointBinding<T>> {
        match &**self.inner.occupancy.load() {
            SeatOccupancy::Taken(binding) if binding.inner.stands_in => Some(binding.clone()),
            SeatOccupancy::Taken(_)
            | SeatOccupancy::Reseated { .. }
            | SeatOccupancy::Departed { .. }
            | SeatOccupancy::Vacated => None,
        }
    }

    /// The source that has this seat, if one does.
    fn source(&self) -> Option<EndpointBinding<T>> {
        match &**self.inner.occupancy.load() {
            SeatOccupancy::Taken(binding) if !binding.inner.stands_in => Some(binding.clone()),
            SeatOccupancy::Taken(_)
            | SeatOccupancy::Reseated { .. }
            | SeatOccupancy::Departed { .. }
            | SeatOccupancy::Vacated => None,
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

/// A seat a stand-in has.
struct StandInSeat<T> {
    seat: EndpointSeat<T>,
    stand_in: EndpointBinding<T>,
}

impl<T> StandInSeat<T> {
    /// The seat of `identity` a stand-in has among `seats`. A route has at most one, because the
    /// next source to bind takes it before that source can leave another.
    fn of(seats: &[EndpointSeat<T>], identity: &DomainNodeRef) -> Option<Self> {
        for seat in seats {
            if seat.identity() == identity
                && let Some(stand_in) = seat.stand_in()
            {
                return Some(Self {
                    seat: seat.clone(),
                    stand_in,
                });
            }
        }
        None
    }

    /// The ingestor goes on at another seat of this route.
    fn reseat(self) {
        let Self { seat, stand_in } = self;
        seat.occupy(SeatOccupancy::Reseated { stand_in });
    }

    /// The ingestor goes on at other routes.
    fn depart(self) {
        let Self { seat, stand_in } = self;
        seat.occupy(SeatOccupancy::Departed { stand_in });
    }
}

/// One immutable resolved route, retained by a request or an entire WebSocket connection.
pub(crate) struct EndpointIntakeRoute<T> {
    definitions: BTreeMap<DomainName, RoutedEndpoint>,
    selected: RoutedEndpoint,
    /// In the order the route table created them.
    seats: SortedVec<EndpointSeat<T>>,
}

impl<T> Clone for EndpointIntakeRoute<T> {
    fn clone(&self) -> Self {
        Self {
            definitions: self.definitions.clone(),
            selected: self.selected.clone(),
            seats: self.seats.clone(),
        }
    }
}

impl<T> EndpointIntakeRoute<T> {
    pub(crate) fn endpoint_type(&self) -> EndpointType {
        self.selected.kind.endpoint_type()
    }

    pub(crate) fn signaling_protocol(&self) -> Option<&Arc<CompiledSignalingProtocol>> {
        let installed = self.selected.kind.signaling_protocol()?;
        Some(installed.compiled())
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
        }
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

/// What one domain has on one route: its definition and its ingestors' seats.
struct DomainRoute<T> {
    definition: RoutedEndpoint,
    seats: SortedVec<EndpointSeat<T>>,
}

impl<T> Clone for DomainRoute<T> {
    fn clone(&self) -> Self {
        Self {
            definition: self.definition.clone(),
            seats: self.seats.clone(),
        }
    }
}

struct EndpointRouteTable<T> {
    hosts: HashMap<String, HashMap<String, Arc<EndpointIntakeRoute<T>>>>,
    /// What each stopping domain published before its stop withdrew it, kept until the stop ends,
    /// which ends it, or is called off, which publishes it again. Whoever has a withdrawn seat keeps
    /// it, so a request admitted before the stop finishes there.
    withdrawn: BTreeMap<DomainName, HashMap<HttpRouteKey, DomainRoute<T>>>,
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

    /// Publishes what `domain` has on the route of `key`, creating the route where no domain
    /// publishes it yet. Its seats take their places among the route's.
    fn publish(&mut self, domain: &DomainName, key: HttpRouteKey, route: DomainRoute<T>) {
        let DomainRoute { definition, seats } = route;
        let paths = self.hosts.entry(key.host).or_default();
        if let Some(published) = paths.get_mut(&key.path) {
            let published = Arc::make_mut(published);
            published.definitions.insert(domain.clone(), definition);
            published.seats.extend(seats);
            published.select_definition();
        } else {
            paths.insert(
                key.path,
                Arc::new(EndpointIntakeRoute {
                    definitions: BTreeMap::from([(domain.clone(), definition.clone())]),
                    selected: definition,
                    seats,
                }),
            );
        }
    }

    /// Takes what `domain` publishes off the routes. Whoever has one of its seats keeps it.
    fn take_domain(&mut self, domain: &DomainName) -> HashMap<HttpRouteKey, DomainRoute<T>> {
        let mut taken = HashMap::new();
        self.hosts.retain(|host, paths| {
            paths.retain(|path, route| {
                let Some(definition) = route.definitions.get(domain).cloned() else {
                    return true;
                };
                let route = Arc::make_mut(route);
                route.definitions.remove(domain);
                let mut seats = SortedVec::new();
                route.seats.retain(|seat| {
                    if &seat.identity().domain != domain {
                        return true;
                    }
                    seats.insert(seat.clone());
                    false
                });
                taken.insert(
                    HttpRouteKey {
                        host: host.clone(),
                        path: path.clone(),
                    },
                    DomainRoute { definition, seats },
                );
                if route.definitions.is_empty() {
                    return false;
                }
                route.select_definition();
                true
            });
            !paths.is_empty()
        });
        taken
    }

    /// Takes everything `domain` has out of the table, what its stop withdrew included, and returns
    /// the seats its ingestors had.
    fn remove_domain(&mut self, domain: &DomainName) -> Vec<EndpointSeat<T>> {
        let mut seats = Vec::new();
        for route in self
            .withdrawn
            .remove(domain)
            .unwrap_or_default()
            .into_values()
        {
            seats.extend(route.seats);
        }
        for route in self.take_domain(domain).into_values() {
            seats.extend(route.seats);
        }
        seats
    }

    /// The seats on the route of `key`, if `domain` publishes a definition on it or its stop
    /// withdrew one from it.
    fn seats_mut(
        &mut self,
        domain: &DomainName,
        key: &HttpRouteKey,
    ) -> Option<&mut SortedVec<EndpointSeat<T>>> {
        if let Some(withdrawn) = self.withdrawn.get_mut(domain) {
            return Some(&mut withdrawn.get_mut(key)?.seats);
        }
        let route = self.hosts.get_mut(&key.host)?.get_mut(&key.path)?;
        if !route.definitions.contains_key(domain) {
            return None;
        }
        Some(&mut Arc::make_mut(route).seats)
    }

    /// Whether `identity` has a seat on a route or on a withdrawn one. The scan visits every route
    /// once, as the cold writers that derive a replacement table do.
    fn has_seat_of(&self, identity: &DomainNodeRef) -> bool {
        for paths in self.hosts.values() {
            for route in paths.values() {
                if EndpointSeat::any_of(&route.seats, identity) {
                    return true;
                }
            }
        }
        if let Some(withdrawn) = self.withdrawn.get(&identity.domain) {
            for route in withdrawn.values() {
                if EndpointSeat::any_of(&route.seats, identity) {
                    return true;
                }
            }
        }
        false
    }

    /// Takes every seat of `identity` out of the table, withdrawn ones included.
    fn take_seats_of(&mut self, identity: &DomainNodeRef) -> Vec<EndpointSeat<T>> {
        let mut taken = Vec::new();
        for paths in self.hosts.values_mut() {
            for route in paths.values_mut() {
                if EndpointSeat::any_of(&route.seats, identity) {
                    let route = Arc::make_mut(route);
                    taken.extend(EndpointSeat::take_all_of(&mut route.seats, identity));
                }
            }
        }
        if let Some(withdrawn) = self.withdrawn.get_mut(&identity.domain) {
            for route in withdrawn.values_mut() {
                taken.extend(EndpointSeat::take_all_of(&mut route.seats, identity));
            }
        }
        taken
    }

    /// Takes every seat a stand-in of `identity` has out of the table.
    fn take_stand_ins(&mut self, identity: &DomainNodeRef) -> Vec<StandInSeat<T>> {
        let mut taken = Vec::new();
        for paths in self.hosts.values_mut() {
            for route in paths.values_mut() {
                if let Some(standing) = StandInSeat::of(&route.seats, identity) {
                    Arc::make_mut(route).seats.remove_item(&standing.seat);
                    taken.push(standing);
                }
            }
        }
        if let Some(withdrawn) = self.withdrawn.get_mut(&identity.domain) {
            for route in withdrawn.values_mut() {
                if let Some(standing) = StandInSeat::of(&route.seats, identity) {
                    route.seats.remove_item(&standing.seat);
                    taken.push(standing);
                }
            }
        }
        taken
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
/// finds what the previous one left: every seat a source has is listed, and a seat that leaves the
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
        if let Some(route) = current.route(&normalize_http_host(host), path) {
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

    /// Records that a revision installed every domain's routes, after which a missing route is
    /// one that no domain publishes.
    pub(super) fn mark_installed(&self) {
        if let RouteTableInstallation::Installed = self.current.load().installation {
            return;
        }
        let _turn = self.turn.lock();
        let mut next = self.derive();
        next.installation = RouteTableInstallation::Installed;
        self.publish(next);
    }

    /// Replaces every definition `domain` publishes with `definitions` and ends the sources bound to
    /// its routes. A stand-in of one of its ingestors stays on a route the domain still publishes,
    /// so requests and connections keep following that ingestor's quiesce until its next source
    /// binds. Where the definition changed, it takes another seat of the route, because the
    /// connections of the first opened with other signaling. On a route the domain no longer
    /// publishes its seat ends.
    pub(super) fn replace_domain(
        &self,
        domain: &DomainName,
        definitions: Vec<(HttpRouteKey, RoutedEndpoint)>,
    ) {
        let mut turn = self.turn.lock();
        let mut next = self.derive();
        // A stop that withdrew the domain's routes ends them here with every lifetime bound to them.
        let mut ended = Vec::new();
        for route in next
            .withdrawn
            .remove(domain)
            .unwrap_or_default()
            .into_values()
        {
            ended.extend(route.seats);
        }
        let mut replaced = next.take_domain(domain);
        let mut reseated = Vec::new();
        for (key, definition) in definitions {
            let mut seats = SortedVec::new();
            if let Some(route) = replaced.remove(&key) {
                for seat in route.seats {
                    let Some(stand_in) = seat.stand_in() else {
                        ended.push(seat);
                        continue;
                    };
                    if route.definition == definition {
                        seats.insert(seat);
                    } else {
                        seats.insert(turn.seat(&stand_in, seat.inner.replies));
                        reseated.push(StandInSeat { seat, stand_in });
                    }
                }
            }
            next.publish(domain, key, DomainRoute { definition, seats });
        }
        for route in replaced.into_values() {
            ended.extend(route.seats);
        }
        self.publish(next);
        for standing in reseated {
            standing.reseat();
        }
        for seat in ended {
            seat.end();
        }
    }

    pub(super) fn withdraw_domain(&self, domain: &DomainName) {
        let _turn = self.turn.lock();
        let mut next = self.derive();
        let ended = next.remove_domain(domain);
        self.publish(next);
        for seat in ended {
            seat.end();
        }
    }

    /// Withdraws every route a stopping `domain` publishes, so a request that arrives later finds
    /// none. Whoever has a seat of the domain's ingestors keeps it: a request admitted before the
    /// stop finishes through the intake it borrowed, and the stop's teardown or its calling off
    /// decides what follows.
    pub(super) fn withdraw_stopping_domain(&self, domain: &DomainName) {
        let _turn = self.turn.lock();
        if !self.current.load().publishes(domain) {
            return;
        }
        let mut next = self.derive();
        let withdrawn = next.take_domain(domain);
        next.withdrawn.insert(domain.clone(), withdrawn);
        self.publish(next);
    }

    /// Publishes again every route a called-off stop of `domain` withdrew, each with the seats its
    /// ingestors still have, in their places among the route's seats.
    pub(super) fn restore_withdrawn_domain(&self, domain: &DomainName) {
        let _turn = self.turn.lock();
        let mut next = self.derive();
        let Some(withdrawn) = next.withdrawn.remove(domain) else {
            return;
        };
        for (key, route) in withdrawn {
            next.publish(domain, key, route);
        }
        self.publish(next);
    }

    /// Binds `intake`, a new source of `identity` that replies to frames as `replies` says, to
    /// every route of `keys` its domain publishes, or that wait for the outcome of its domain's
    /// stop. The source takes the seat of its ingestor's stand-in, with the requests and connections
    /// that hold it, unless it replies to frames otherwise than the source before it: then it takes
    /// a seat of its own. A stand-in on any other route leaves it, since its ingestor no longer reads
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
        let mut reseated = Vec::new();
        for key in keys {
            let Some(seats) = next.seats_mut(&source.identity().domain, key) else {
                continue;
            };
            if let Some(standing) = StandInSeat::of(seats, source.identity()) {
                if standing.seat.inner.replies == replies {
                    standing.seat.occupy(SeatOccupancy::Taken(source.clone()));
                    continue;
                }
                seats.remove_item(&standing.seat);
                reseated.push(standing);
            }
            seats.insert(turn.seat(&source, replies));
        }
        let departed = next.take_stand_ins(source.identity());
        self.publish(next);
        for standing in reseated {
            standing.reseat();
        }
        for standing in departed {
            standing.depart();
        }
        source
    }

    /// Ends `source`, whose ingestor goes on, and leaves a stand-in that admits through `stand_in`
    /// in every seat it has on the routes of `keys`, withdrawn ones included. The stand-in has the
    /// seats before `source` closes, so whoever `source` refuses finds it there.
    pub(super) fn hand_over(
        &self,
        source: &EndpointBinding<T>,
        stand_in: T,
        keys: &[HttpRouteKey],
    ) {
        let stand_in = EndpointBinding::stand_in_for(source, stand_in);
        let _turn = self.turn.lock();
        let mut next = self.derive();
        let mut reseated = Vec::new();
        for key in keys {
            let Some(seats) = next.seats_mut(&source.identity().domain, key) else {
                continue;
            };
            let Some(seat) = seats.iter().find(|seat| seat.is_taken_by(source)).cloned() else {
                continue;
            };
            // A newer source of the same ingestor that bound first keeps the route to itself, so no
            // request reaches both. A request on its way to `source` reaches the stand-in, whose
            // quiesce that source replays.
            if seats
                .iter()
                .any(|other| other.is_taken_by_other_than(source))
            {
                seats.remove_item(&seat);
                reseated.push(StandInSeat {
                    seat,
                    stand_in: stand_in.clone(),
                });
            } else {
                seat.occupy(SeatOccupancy::Taken(stand_in.clone()));
            }
        }
        self.publish(next);
        for standing in reseated {
            standing.reseat();
        }
        source.close_admission();
    }

    /// Ends every seat of `identity`, withdrawn ones included: its ingestor takes no more input on
    /// this node. A source that still has one admits nothing further, and finishes what it
    /// admitted.
    pub(super) fn retire(&self, identity: &DomainNodeRef) {
        let _turn = self.turn.lock();
        if !self.current.load().has_seat_of(identity) {
            return;
        }
        let mut next = self.derive();
        let ended = next.take_seats_of(identity);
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

    /// Ends `source` and every seat it has on the routes of `keys`, withdrawn ones included.
    pub(super) fn unbind(&self, source: &EndpointBinding<T>, keys: &[HttpRouteKey]) {
        let _turn = self.turn.lock();
        let mut next = self.derive();
        // End admission first, including through route allocations retained by connections.
        for key in keys {
            let Some(seats) = next.seats_mut(&source.identity().domain, key) else {
                continue;
            };
            seats.retain(|seat| {
                if !seat.is_taken_by(source) {
                    return true;
                }
                seat.occupy(SeatOccupancy::Vacated);
                false
            });
        }
        source.close_admission();
        self.publish(next);
    }

    pub(super) fn clear(&self) {
        let _turn = self.turn.lock();
        let cleared = self.current.load_full();
        self.publish(EndpointRouteTable::default());
        for paths in cleared.hosts.values() {
            for route in paths.values() {
                for seat in route.seats() {
                    seat.end();
                }
            }
        }
        for withdrawn in cleared.withdrawn.values() {
            for route in withdrawn.values() {
                for seat in &route.seats {
                    seat.end();
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "endpoint_route_table_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "endpoint_route_table_shuttle_tests.rs"]
mod shuttle_tests;
