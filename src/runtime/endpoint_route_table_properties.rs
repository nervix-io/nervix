//! Whole revisions, switches, seats and intake lifetimes over the production endpoint table.
//!
//! Layer: test harness.
//! - **Owns.** The reference that derives from scratch, after every generated change, which domain
//!   owns each route and what a request finds there, what a connection that opened earlier still
//!   reaches, and what a hostname must keep while it waits for its next owners or for a domain that
//!   does not run the revision. Each generated revision gives a hostname to one domain at most, as
//!   the registry does.
//! - **Depends on.** The production endpoint table and typed domain identities.
//! - **Must not know.** HTTP transport, decoding, how a plan chooses the hostnames it holds, or why
//!   a pass failed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use meticulous::ResultExt as _;
use nervix_connector_websockets::SignalingWire;
use nervix_jaq::JaqNativeFormat;
use nervix_models::{IngestorName, ModelKind, SignalingProtocolName, SignalingWireFormat};
use nervix_primitives::sync::Arc;

use super::*;
use crate::{
    registry::PlannedSignalingProtocol, runtime::signaling_protocols::InstalledSignalingProtocol,
};

const DOMAINS: u8 = 3;
const HOSTS: u8 = 2;
const PATHS: u8 = 2;
/// The ingestors of every domain together, two of each.
const INGESTORS: u8 = 2 * DOMAINS;
/// How many routes the check goes on holding, as a request or a connection does.
const RETAINED_ROUTES: usize = 32;

/// One generated change of the table.
#[derive(Debug, bolero::TypeGenerator)]
enum TableChange {
    Install(GeneratedRevision),
    /// A source starts, of an ingestor whose frames are answered or not.
    Bind {
        ingestor: u8,
        routes: u8,
        acknowledged: bool,
    },
    Unbind {
        source: u8,
    },
    HandOver {
        source: u8,
    },
    Retire {
        ingestor: u8,
    },
    EndSources {
        domain: u8,
    },
    EndDomain {
        domain: u8,
    },
    WithdrawDomain {
        domain: u8,
    },
    Switch,
    Clear,
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedRevision {
    /// What each of the domains declares.
    domains: [GeneratedRoutes; 3],
    /// For each hostname, how the revision holds it, if it does.
    holds: [Option<GeneratedHold>; 2],
    /// The ingestors that go on only for the held hostnames, by bit.
    released: u8,
    /// What stays as it is because the pass over the domains failed, if it did.
    unfinished: Option<GeneratedUnfinished>,
}

#[derive(Debug, bolero::TypeGenerator)]
enum GeneratedRoutes {
    /// The revision has no such domain.
    Absent,
    Published(GeneratedEndpoints),
    /// The domain is stopping.
    Withheld(GeneratedEndpoints),
}

/// The endpoints a domain declares, one bit for each route.
#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedEndpoints {
    declared: u8,
    /// What a client finds behind each of them, two bits for each route.
    kinds: u8,
}

impl GeneratedEndpoints {
    fn as_definitions(&self) -> HashMap<HttpRouteKey, RoutedEndpoint> {
        let mut definitions = HashMap::new();
        for (index, key) in (0..).zip(every_key()) {
            if chosen(self.declared, index) {
                definitions.insert(key, definition(self.kinds >> (2 * index)));
            }
        }
        definitions
    }
}

/// How a revision holds a hostname. Each set is one bit for each domain or ingestor.
#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedHold {
    parties: u8,
    serving: u8,
    awaited: u8,
}

/// What a pass that failed leaves as it is. Each set is one bit for each domain.
#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedUnfinished {
    behind: u8,
    /// For each hostname, the domains it passes between, if it does.
    passing: [Option<u8>; 2],
}

impl GeneratedUnfinished {
    fn as_pass(&self) -> UnfinishedPass {
        let mut passing = BTreeMap::new();
        for (index, parties) in (0..).zip(&self.passing) {
            if let Some(parties) = parties {
                passing.insert(host(index), chosen_domains(*parties));
            }
        }
        UnfinishedPass {
            behind: chosen_domains(self.behind),
            passing,
        }
    }
}

fn chosen(bits: u8, index: u8) -> bool {
    bits & (1 << index) != 0
}

fn domain(index: u8) -> DomainName {
    DomainName::parse(&format!("domain_{}", index % DOMAINS))
        .assured("the property uses valid domain names")
}

fn chosen_domains(bits: u8) -> BTreeSet<DomainName> {
    let mut domains = BTreeSet::new();
    for index in 0..DOMAINS {
        if chosen(bits, index) {
            domains.insert(domain(index));
        }
    }
    domains
}

fn ingestor(index: u8) -> DomainNodeRef {
    let index = index % INGESTORS;
    DomainNodeRef::node_in(
        domain(index / 2),
        ModelKind::Ingestor,
        IngestorName::parse(&format!("source_{}", index % 2))
            .assured("the property uses valid ingestor names"),
    )
}

fn chosen_ingestors(bits: u8) -> BTreeSet<DomainNodeRef> {
    let mut ingestors = BTreeSet::new();
    for index in 0..INGESTORS {
        if chosen(bits, index) {
            ingestors.insert(ingestor(index));
        }
    }
    ingestors
}

fn host(index: u8) -> String {
    format!("host{index}.example.com")
}

fn key(host_index: u8, path: u8) -> HttpRouteKey {
    HttpRouteKey {
        host: host(host_index),
        path: format!("/path{path}"),
    }
}

/// Every route a domain may declare, in the order of the generated bits.
fn every_key() -> Vec<HttpRouteKey> {
    let mut keys = Vec::new();
    for host in 0..HOSTS {
        for path in 0..PATHS {
            keys.push(key(host, path));
        }
    }
    keys
}

fn chosen_keys(bits: u8) -> Vec<HttpRouteKey> {
    let mut keys = Vec::new();
    for (index, key) in (0..).zip(every_key()) {
        if chosen(bits, index) {
            keys.push(key);
        }
    }
    keys
}

/// One of the endpoints a client can tell apart, by the lowest two bits of `selection`.
fn definition(selection: u8) -> RoutedEndpoint {
    let kind = match selection % 4 {
        0 => nervix_models::EndpointKind::Http,
        1 => nervix_models::EndpointKind::Websockets {
            signaling_protocol: None,
        },
        2 => nervix_models::EndpointKind::Websockets {
            signaling_protocol: Some(signaling("first")),
        },
        _ => nervix_models::EndpointKind::Websockets {
            signaling_protocol: Some(signaling("second")),
        },
    };
    RoutedEndpoint { kind }
}

/// A JSON signaling protocol without steps, compiled anew as every domain execution does.
fn signaling(name: &str) -> InstalledSignalingProtocol {
    let planned = PlannedSignalingProtocol {
        name: SignalingProtocolName::parse(name).assured("the property uses valid protocol names"),
        format: SignalingWireFormat::Json,
        accept_data: true,
        steps: Vec::new(),
        fail_matchers: Vec::new(),
        timeout: std::time::Duration::from_secs(5),
    };
    let compiled = planned
        .compile(SignalingWire::Native(JaqNativeFormat::Json))
        .assured("a native signaling protocol without steps compiles");
    InstalledSignalingProtocol::new(Arc::new(planned), compiled)
}

/// The domain a route belongs to, with what it declares there.
#[derive(Clone)]
struct RouteOwner {
    domain: DomainName,
    definition: RoutedEndpoint,
}

/// What the reference knows of one domain in the installed revision.
#[derive(Clone)]
struct ReferenceDomain {
    published: bool,
    endpoints: HashMap<HttpRouteKey, RoutedEndpoint>,
}

impl ReferenceDomain {
    fn as_routes(&self) -> DomainRoutes {
        let visibility = if self.published {
            RouteVisibility::Published
        } else {
            RouteVisibility::Withheld
        };
        DomainRoutes {
            visibility,
            definitions: self.endpoints.clone(),
        }
    }
}

/// What a hostname that did not pass on yet waits for.
enum ReferenceHold {
    /// A source of each of these ingestors.
    NextOwners(BTreeSet<DomainNodeRef>),
    /// A pass that brings every domain to the revision.
    Pass,
}

/// The routes of one hostname that the installed revision left as they were.
struct ReferenceStay {
    /// The domains whose routes stay.
    domains: BTreeSet<DomainName>,
    /// The route of these domains on each path of the hostname that has one.
    owners: HashMap<HttpRouteKey, RouteOwner>,
    /// Every ingestor that the routes of these domains do not reach.
    barred: BTreeSet<DomainNodeRef>,
}

/// A source the check bound.
struct ReferenceSource {
    handle: EndpointBinding<usize>,
    /// Whether it admits nothing more.
    ended: bool,
}

/// Who has a seat, by the value the intake holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReferenceOccupancy {
    Source(usize),
    StandIn(usize),
    /// The ingestor goes on at another seat of the route.
    Reseated(usize),
    /// The ingestor goes on at other routes.
    Departed(usize),
    Vacated,
}

/// One seat the table created.
struct ReferenceSeat {
    ingestor: DomainNodeRef,
    key: HttpRouteKey,
    replies: EndpointReplies,
    occupancy: ReferenceOccupancy,
    /// What a connection to this seat opened with, once a route had it.
    opened_with: Option<RoutedEndpoint>,
}

impl ReferenceSeat {
    /// Whether the ingestor goes on with the seat.
    fn is_kept(&self) -> bool {
        match self.occupancy {
            ReferenceOccupancy::Source(_) | ReferenceOccupancy::StandIn(_) => true,
            ReferenceOccupancy::Reseated(_)
            | ReferenceOccupancy::Departed(_)
            | ReferenceOccupancy::Vacated => false,
        }
    }

    fn has_source(&self) -> bool {
        matches!(self.occupancy, ReferenceOccupancy::Source(_))
    }

    /// The intake that has the seat, if one does.
    fn occupant(&self) -> Option<usize> {
        match self.occupancy {
            ReferenceOccupancy::Source(id) | ReferenceOccupancy::StandIn(id) => Some(id),
            ReferenceOccupancy::Reseated(_)
            | ReferenceOccupancy::Departed(_)
            | ReferenceOccupancy::Vacated => None,
        }
    }
}

/// What a client finds at a seat.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Found {
    Intake(usize),
    Reseated,
    Ended,
}

/// What a request or a frame of `client` finds at `seat` when it borrows an intake there, which is
/// also what a look at the seat finds.
fn found(seat: &EndpointSeat<usize>, client: EndpointType) -> Found {
    let looked = match seat.lease(client) {
        SeatAdmission::Through(lease) => Found::Intake(*lease.intake()),
        SeatAdmission::Reseated => Found::Reseated,
        SeatAdmission::Ended => Found::Ended,
    };
    let borrowed = match seat.borrow_for_handoff(client) {
        SeatAdmission::Through(handoff) => Found::Intake(*handoff.lease.intake()),
        SeatAdmission::Reseated => Found::Reseated,
        SeatAdmission::Ended => Found::Ended,
    };
    assert_eq!(looked, borrowed, "a look finds what a borrower does");
    looked
}

/// What some of the domains answer on one route.
#[derive(Debug, PartialEq, Eq)]
struct Answered {
    transports: BTreeMap<DomainName, EndpointType>,
    /// The intakes of these domains that a request reaches.
    intakes: BTreeSet<usize>,
}

/// A table that keeps only facts, and derives every route from them each time it is asked.
#[derive(Default)]
struct Reference {
    installed: bool,
    domains: BTreeMap<DomainName, ReferenceDomain>,
    released: BTreeSet<DomainNodeRef>,
    held: BTreeMap<String, ReferenceHold>,
    /// What stayed on each hostname.
    stays: BTreeMap<String, ReferenceStay>,
    /// Every seat ever created, in that order.
    seats: Vec<ReferenceSeat>,
    /// Every source ever bound, by the value its intake holds.
    sources: BTreeMap<usize, ReferenceSource>,
}

impl Reference {
    /// The domain that owns the route of `key`: the one whose route stays there, or else the one
    /// domain that publishes it.
    fn owner(&self, key: &HttpRouteKey) -> Option<RouteOwner> {
        let stay = self.stays.get(&key.host);
        if let Some(stayed) = stay.and_then(|stay| stay.owners.get(key)) {
            return Some(stayed.clone());
        }
        let mut owner = None;
        for (domain, declared) in &self.domains {
            if !declared.published || stay.is_some_and(|stay| stay.domains.contains(domain)) {
                continue;
            }
            if let Some(definition) = declared.endpoints.get(key) {
                assert!(
                    owner.is_none(),
                    "a generated revision gives {key:?} to one domain at most"
                );
                owner = Some(RouteOwner {
                    domain: domain.clone(),
                    definition: definition.clone(),
                });
            }
        }
        owner
    }

    /// Whether the route of `key` belongs to `domain`.
    fn owns(&self, key: &HttpRouteKey, domain: &DomainName) -> bool {
        self.owner(key).is_some_and(|owner| owner.domain == *domain)
    }

    /// Whether a route of `host` may reach `ingestor`.
    fn admits(&self, host: &str, ingestor: &DomainNodeRef) -> bool {
        match self.stays.get(host) {
            Some(stay) if stay.domains.contains(&ingestor.domain) => {
                !stay.barred.contains(ingestor)
            }
            Some(_) | None => !self.released.contains(ingestor),
        }
    }

    /// The seats a new client finds on `key`, in the order the table created them: only seats of
    /// the ingestors of the route's owner.
    fn reached(&self, key: &HttpRouteKey) -> Vec<usize> {
        let Some(owner) = self.owner(key) else {
            return Vec::new();
        };
        let mut reached = Vec::new();
        for (index, seat) in self.seats.iter().enumerate() {
            if seat.is_kept()
                && &seat.key == key
                && seat.ingestor.domain == owner.domain
                && self.admits(&key.host, &seat.ingestor)
            {
                reached.push(index);
            }
        }
        reached
    }

    /// Whether the intake `id` still admits. A stand-in does for as long as anyone reaches it.
    fn admits_through(&self, id: usize) -> bool {
        self.sources.get(&id).is_none_or(|source| !source.ended)
    }

    /// What a request or a frame of `client` finds at the seat of this `index`.
    fn found(&self, index: usize, client: EndpointType) -> Found {
        match (self.seats[index].occupancy, client) {
            (
                ReferenceOccupancy::Source(id) | ReferenceOccupancy::StandIn(id),
                EndpointType::Http | EndpointType::Websockets,
            )
            | (
                ReferenceOccupancy::Reseated(id) | ReferenceOccupancy::Departed(id),
                EndpointType::Http,
            ) => {
                if self.admits_through(id) {
                    Found::Intake(id)
                } else {
                    Found::Ended
                }
            }
            (ReferenceOccupancy::Reseated(_), EndpointType::Websockets) => Found::Reseated,
            (ReferenceOccupancy::Departed(_), EndpointType::Websockets)
            | (ReferenceOccupancy::Vacated, EndpointType::Http | EndpointType::Websockets) => {
                Found::Ended
            }
        }
    }

    /// The domains with a route on each hostname that has one.
    fn publishing(&self) -> BTreeMap<String, BTreeSet<DomainName>> {
        let mut publishing = BTreeMap::<String, BTreeSet<DomainName>>::new();
        for key in every_key() {
            if let Some(owner) = self.owner(&key) {
                publishing
                    .entry(key.host.clone())
                    .or_default()
                    .insert(owner.domain);
            }
        }
        publishing
    }

    /// The hostnames whose next owners all have a source on them.
    fn ready(&self) -> BTreeSet<String> {
        let mut ready = BTreeSet::new();
        for (host, hold) in &self.held {
            let ReferenceHold::NextOwners(next_owners) = hold else {
                continue;
            };
            let answered = next_owners.iter().all(|awaited| {
                self.seats.iter().any(|seat| {
                    seat.has_source() && &seat.ingestor == awaited && &seat.key.host == host
                })
            });
            if answered {
                ready.insert(host.clone());
            }
        }
        ready
    }

    fn add_seat(&mut self, seat: ReferenceSeat) {
        self.seats.push(seat);
        self.place(self.seats.len() - 1);
    }

    /// Puts the seat of this `index` on its route, if the route reaches its ingestor. Where a client
    /// finds something else there than the seat's connections did, the ingestor leaves them for a
    /// new seat.
    fn place(&mut self, index: usize) {
        let seat = &self.seats[index];
        if !seat.is_kept() || !self.admits(&seat.key.host, &seat.ingestor) {
            return;
        }
        let Some(owner) = self.owner(&seat.key) else {
            return;
        };
        if owner.domain != seat.ingestor.domain {
            return;
        }
        let definition = owner.definition;
        let differs = seat
            .opened_with
            .as_ref()
            .is_some_and(|opened| *opened != definition);
        if !differs {
            self.seats[index].opened_with = Some(definition);
            return;
        }
        let next = ReferenceSeat {
            ingestor: seat.ingestor.clone(),
            key: seat.key.clone(),
            replies: seat.replies,
            occupancy: seat.occupancy,
            opened_with: Some(definition),
        };
        let through = seat
            .occupant()
            .verified("the seat was just found to be kept, which an intake has");
        self.seats[index].occupancy = ReferenceOccupancy::Reseated(through);
        self.seats.push(next);
    }

    /// Puts every seat of the hostnames that `moved` selects on its route.
    fn place_each(&mut self, moved: impl Fn(&str) -> bool) {
        for index in 0..self.seats.len() {
            if moved(&self.seats[index].key.host) {
                self.place(index);
            }
        }
    }

    fn end_source(&mut self, id: usize) {
        self.sources
            .get_mut(&id)
            .assured("every source the check bound stays in the reference")
            .ended = true;
    }

    /// Ends each seat the ingestor of which goes on and that `ending` selects, with its source.
    fn end_each(&mut self, ending: impl Fn(&ReferenceSeat) -> bool) {
        for index in 0..self.seats.len() {
            let seat = &self.seats[index];
            if !seat.is_kept() || !ending(seat) {
                continue;
            }
            if let ReferenceOccupancy::Source(id) = seat.occupancy {
                self.end_source(id);
            }
            self.seats[index].occupancy = ReferenceOccupancy::Vacated;
        }
    }

    fn bind(
        &mut self,
        id: usize,
        ingestor: &DomainNodeRef,
        replies: EndpointReplies,
        keys: &[HttpRouteKey],
    ) {
        for key in keys {
            let mut takes_over = false;
            for seat in &mut self.seats {
                let ReferenceOccupancy::StandIn(stand_in) = seat.occupancy else {
                    continue;
                };
                if &seat.ingestor != ingestor || &seat.key != key {
                    continue;
                }
                if seat.replies == replies {
                    seat.occupancy = ReferenceOccupancy::Source(id);
                    takes_over = true;
                } else {
                    seat.occupancy = ReferenceOccupancy::Reseated(stand_in);
                }
            }
            if !takes_over {
                self.add_seat(ReferenceSeat {
                    ingestor: ingestor.clone(),
                    key: key.clone(),
                    replies,
                    occupancy: ReferenceOccupancy::Source(id),
                    opened_with: None,
                });
            }
        }
        for seat in &mut self.seats {
            if &seat.ingestor == ingestor
                && let ReferenceOccupancy::StandIn(stand_in) = seat.occupancy
            {
                seat.occupancy = ReferenceOccupancy::Departed(stand_in);
            }
        }
    }

    fn hand_over(&mut self, id: usize, stand_in: usize) {
        for index in 0..self.seats.len() {
            let seat = &self.seats[index];
            if seat.occupancy != ReferenceOccupancy::Source(id) {
                continue;
            }
            // Another source of the ingestor keeps the route to itself.
            let another = self.seats.iter().any(|other| {
                other.ingestor == seat.ingestor
                    && other.key == seat.key
                    && other.has_source()
                    && other.occupancy != seat.occupancy
            });
            self.seats[index].occupancy = if another {
                ReferenceOccupancy::Reseated(stand_in)
            } else {
                ReferenceOccupancy::StandIn(stand_in)
            };
        }
        self.end_source(id);
    }
}

/// The production table beside its reference.
#[derive(Default)]
struct TableCheck {
    table: EndpointIntakeRoutes<usize>,
    reference: Reference,
    /// Routes that requests and connections still hold.
    retained: VecDeque<Retained>,
}

/// A route as a request or a connection holds it, with what it opened with at each seat.
struct Retained {
    route: Arc<EndpointIntakeRoute<usize>>,
    seats: Vec<RetainedSeat>,
}

struct RetainedSeat {
    /// The seat's place in [`Reference::seats`].
    index: usize,
    replies: EndpointReplies,
    definition: RoutedEndpoint,
}

impl TableCheck {
    fn apply(&mut self, step: usize, change: &TableChange) {
        match change {
            TableChange::Install(revision) => self.install(revision),
            TableChange::Bind {
                ingestor,
                routes,
                acknowledged,
            } => {
                let ingestor = self::ingestor(*ingestor);
                let keys = chosen_keys(*routes);
                let replies = if *acknowledged {
                    EndpointReplies::Acknowledged
                } else {
                    EndpointReplies::Unanswered
                };
                let handle = self.table.bind(ingestor.clone(), step, replies, &keys);
                self.reference.sources.insert(
                    step,
                    ReferenceSource {
                        handle,
                        ended: false,
                    },
                );
                self.reference.bind(step, &ingestor, replies, &keys);
            }
            TableChange::Unbind { source } => {
                if let Some(id) = self.chosen_source(*source) {
                    self.table.unbind(&self.reference.sources[&id].handle);
                    self.reference
                        .end_each(|seat| seat.occupancy == ReferenceOccupancy::Source(id));
                    self.reference.end_source(id);
                }
            }
            TableChange::HandOver { source } => {
                // Only a source that still runs hands its seats over.
                if let Some(id) = self.chosen_source(*source)
                    && self.reference.admits_through(id)
                {
                    self.table
                        .hand_over(&self.reference.sources[&id].handle, step);
                    self.reference.hand_over(id, step);
                }
            }
            TableChange::Retire { ingestor } => {
                let ingestor = self::ingestor(*ingestor);
                self.table.retire(&ingestor);
                self.reference.end_each(|seat| seat.ingestor == ingestor);
            }
            TableChange::EndSources { domain } => {
                let domain = self::domain(*domain);
                self.table.end_sources(&domain);
                self.reference
                    .end_each(|seat| seat.has_source() && seat.ingestor.domain == domain);
            }
            TableChange::EndDomain { domain } => {
                let domain = self::domain(*domain);
                self.table.end_domain(&domain);
                self.reference
                    .end_each(|seat| seat.ingestor.domain == domain);
            }
            TableChange::WithdrawDomain { domain } => {
                let domain = self::domain(*domain);
                self.table.withdraw_domain(&domain);
                self.reference
                    .end_each(|seat| seat.ingestor.domain == domain);
                self.reference.domains.remove(&domain);
                for stay in self.reference.stays.values_mut() {
                    stay.owners.retain(|_, owner| owner.domain != domain);
                }
            }
            TableChange::Switch => self.switch(),
            TableChange::Clear => {
                self.table.clear();
                self.reference.end_each(|_| true);
                self.reference = Reference {
                    seats: std::mem::take(&mut self.reference.seats),
                    sources: std::mem::take(&mut self.reference.sources),
                    ..Reference::default()
                };
            }
        }
    }

    /// One of the sources bound so far. It can have ended already.
    fn chosen_source(&self, choice: u8) -> Option<usize> {
        let sources = self.reference.sources.len();
        if sources == 0 {
            return None;
        }
        self.reference
            .sources
            .keys()
            .nth(usize::from(choice) % sources)
            .copied()
    }

    fn install(&mut self, generated: &GeneratedRevision) {
        let mut domains = BTreeMap::new();
        for (index, routes) in (0..).zip(&generated.domains) {
            let (published, endpoints) = match routes {
                GeneratedRoutes::Absent => continue,
                GeneratedRoutes::Published(endpoints) => (true, endpoints),
                GeneratedRoutes::Withheld(endpoints) => (false, endpoints),
            };
            domains.insert(
                domain(index),
                ReferenceDomain {
                    published,
                    endpoints: endpoints.as_definitions(),
                },
            );
        }
        let mut held = BTreeMap::new();
        for (index, hold) in (0..).zip(&generated.holds) {
            let Some(hold) = hold else {
                continue;
            };
            held.insert(
                host(index),
                HeldHostname {
                    parties: chosen_domains(hold.parties),
                    serving: chosen_ingestors(hold.serving),
                    awaited: chosen_ingestors(hold.awaited),
                },
            );
        }
        let released = chosen_ingestors(generated.released);
        let unfinished = generated
            .unfinished
            .as_ref()
            .map(GeneratedUnfinished::as_pass);
        self.give_each_hostname_to_one_domain(&mut domains, &held, unfinished.as_ref());
        let mut revision = RevisionRoutes {
            domains: BTreeMap::new(),
            held: held.clone(),
            released: released.clone(),
            unfinished: unfinished.clone(),
        };
        for (domain, declared) in &domains {
            revision
                .domains
                .insert(domain.clone(), declared.as_routes());
        }
        self.table.install_revision(&revision);

        let mut behind = BTreeSet::new();
        let mut holds = BTreeMap::new();
        if let Some(unfinished) = &unfinished {
            behind.extend(unfinished.behind.iter().cloned());
            for host in unfinished.passing.keys().chain(held.keys()) {
                holds.insert(host.clone(), ReferenceHold::Pass);
            }
        } else {
            for (host, hostname) in &held {
                holds.insert(
                    host.clone(),
                    ReferenceHold::NextOwners(hostname.awaited.clone()),
                );
            }
        }
        let mut stays = BTreeMap::new();
        for index in 0..HOSTS {
            let host = host(index);
            let staying = staying_on(&host, &held, unfinished.as_ref());
            let hostname = held.get(&host);
            stays.insert(host.clone(), self.stay(&host, staying, hostname, &domains));
        }
        // What each domain whose routes stay on a hostname answers there is what it answered
        // before, route by route and intake by intake.
        let mut answered = HashMap::new();
        for key in every_key() {
            let staying = &stays[&key.host].domains;
            answered.insert(key.clone(), self.answered_by(&key, staying));
        }
        // A pass that failed leaves open whether a missing route is one its revision brings.
        if unfinished.is_none() {
            self.reference.installed = true;
        }
        self.reference.domains = domains;
        self.reference.released = released;
        self.reference.held = holds;
        self.reference.stays = stays;
        // A stand-in loses its seat on a route once its domain runs the revision and no longer
        // declares the route, shown or not.
        for index in 0..self.reference.seats.len() {
            let seat = &self.reference.seats[index];
            let domain = &seat.ingestor.domain;
            if !matches!(seat.occupancy, ReferenceOccupancy::StandIn(_)) || behind.contains(domain)
            {
                continue;
            }
            let declared = self
                .reference
                .domains
                .get(domain)
                .is_some_and(|declared| declared.endpoints.contains_key(&seat.key));
            if !declared && !self.reference.owns(&seat.key, domain) {
                self.reference.seats[index].occupancy = ReferenceOccupancy::Vacated;
            }
        }
        self.reference.place_each(|_| true);
        for (key, before) in answered {
            let staying = &self.reference.stays[&key.host].domains;
            assert_eq!(
                self.answered_by(&key, staying),
                before,
                "the domains whose routes stay go on answering {key:?} as they did"
            );
        }
    }

    /// Leaves each hostname of `domains` to one domain, as the registry gives it to one: where the
    /// routes of a domain stay on it as they were, the revision declares it for none but the domains
    /// whose routes stay there, and of the domains left that declare a route on it, the first in name
    /// order keeps it.
    fn give_each_hostname_to_one_domain(
        &self,
        domains: &mut BTreeMap<DomainName, ReferenceDomain>,
        held: &BTreeMap<String, HeldHostname>,
        unfinished: Option<&UnfinishedPass>,
    ) {
        for index in 0..HOSTS {
            let host = host(index);
            let staying = staying_on(&host, held, unfinished);
            let mut kept = false;
            for key in every_key() {
                if key.host == host
                    && let Some(owner) = self.reference.owner(&key)
                    && staying.contains(&owner.domain)
                {
                    kept = true;
                }
            }
            let mut owner = None;
            for (domain, declared) in domains.iter_mut() {
                let may_declare = match &owner {
                    Some(_) => false,
                    None => !kept || staying.contains(domain),
                };
                if may_declare {
                    if declared.endpoints.keys().any(|key| key.host == host) {
                        owner = Some(domain.clone());
                    }
                } else {
                    declared.endpoints.retain(|key, _| key.host != host);
                }
            }
        }
    }

    /// What stays of `host` for the domains `staying`, before a revision that plans `hostname`
    /// there, if it holds it, and that declares `domains`.
    fn stay(
        &self,
        host: &str,
        staying: BTreeSet<DomainName>,
        hostname: Option<&HeldHostname>,
        domains: &BTreeMap<DomainName, ReferenceDomain>,
    ) -> ReferenceStay {
        let mut owners = HashMap::new();
        let mut answering = BTreeSet::new();
        for key in every_key() {
            if key.host != host {
                continue;
            }
            for index in self.reference.reached(&key) {
                answering.insert(self.reference.seats[index].ingestor.clone());
            }
            let Some(mut stayed) = self.reference.owner(&key) else {
                continue;
            };
            if !staying.contains(&stayed.domain) {
                continue;
            }
            // A route the revision declares too is served as the revision does, unless that is
            // over another transport.
            if let Some(next) = domains.get(&stayed.domain)
                && next.published
                && let Some(next) = next.endpoints.get(&key)
                && next.kind.endpoint_type() == stayed.definition.kind.endpoint_type()
            {
                stayed.definition = next.clone();
            }
            owners.insert(key, stayed);
        }
        // An ingestor that answered nothing there before is barred where the revision brings it to
        // the hostname, and so is every one that the routes did not reach.
        let mut barred = BTreeSet::new();
        for index in 0..INGESTORS {
            let ingestor = ingestor(index);
            let arrives = match hostname {
                Some(hostname) => {
                    hostname.awaited.contains(&ingestor)
                        && !hostname.serving.contains(&ingestor)
                        && !answering.contains(&ingestor)
                }
                None => false,
            };
            if arrives || !self.reference.admits(host, &ingestor) {
                barred.insert(ingestor);
            }
        }
        ReferenceStay {
            domains: staying,
            owners,
            barred,
        }
    }

    /// What `domains` answer on `key` in the reference.
    fn answered_by(&self, key: &HttpRouteKey, domains: &BTreeSet<DomainName>) -> Answered {
        let mut transports = BTreeMap::new();
        if let Some(owner) = self.reference.owner(key)
            && domains.contains(&owner.domain)
        {
            transports.insert(owner.domain, owner.definition.kind.endpoint_type());
        }
        let mut intakes = BTreeSet::new();
        for index in self.reference.reached(key) {
            let seat = &self.reference.seats[index];
            if domains.contains(&seat.ingestor.domain) {
                intakes.extend(seat.occupant());
            }
        }
        Answered {
            transports,
            intakes,
        }
    }

    fn switch(&mut self) {
        let mut waiting = Vec::new();
        for key in every_key() {
            waiting.push((key.clone(), self.table.resolve(&key.host, &key.path)));
        }
        let ready = self.reference.ready();
        assert_eq!(self.table.switch(), ready);
        for host in &ready {
            self.reference.held.remove(host);
            self.reference.stays.remove(host);
            self.reference.place_each(|placed| placed == host);
        }
        // Every hostname that did not switch keeps the very routes it had.
        for (key, before) in waiting {
            if ready.contains(&key.host) {
                continue;
            }
            let after = self.table.resolve(&key.host, &key.path);
            match (before.into_route(), after.into_route()) {
                (Some(before), Some(after)) => assert!(Arc::ptr_eq(&before, &after)),
                (None, None) => {}
                (before, after) => panic!(
                    "the switch of another hostname changed {key:?}: {} then {}",
                    before.is_some(),
                    after.is_some()
                ),
            }
        }
    }

    /// Everything a request, a held route and the installation can observe agrees with the
    /// reference.
    fn check(&mut self) {
        for (id, source) in &self.reference.sources {
            assert_eq!(source.handle.admits(), !source.ended, "source {id}");
        }
        let mut serving = BTreeMap::<String, BTreeSet<DomainNodeRef>>::new();
        for key in every_key() {
            let owner = self.reference.owner(&key);
            let expected = owner.as_ref().map(|owner| &owner.definition);
            let route = match self.table.resolve(&key.host, &key.path) {
                EndpointResolution::Routed(route) => route,
                EndpointResolution::Unrouted => {
                    assert!(self.reference.installed);
                    assert_eq!(expected, None, "{key:?}");
                    continue;
                }
                EndpointResolution::Uninstalled => {
                    assert!(!self.reference.installed);
                    assert_eq!(expected, None, "{key:?}");
                    continue;
                }
            };
            let owner = owner.assured("a published route has an owner");
            let expected = &owner.definition;
            assert_eq!(route.endpoint_type(), expected.kind.endpoint_type());
            match (
                route.signaling_protocol(),
                expected.kind.signaling_protocol(),
            ) {
                (Some(actual), Some(expected)) => {
                    assert!(Arc::ptr_eq(actual, expected.compiled()), "{key:?}");
                }
                (actual, expected) => assert!(actual.is_none() && expected.is_none()),
            }
            let mut seats = Vec::new();
            for index in self.reference.reached(&key) {
                let seat = &self.reference.seats[index];
                if seat.has_source() {
                    serving
                        .entry(key.host.clone())
                        .or_default()
                        .insert(seat.ingestor.clone());
                }
                assert_eq!(
                    seat.ingestor.domain, owner.domain,
                    "a route reaches only the ingestors of the domain that owns it"
                );
                seats.push(RetainedSeat {
                    index,
                    replies: seat.replies,
                    definition: expected.clone(),
                });
            }
            let retained = Retained { route, seats };
            self.check_retained(&retained);
            self.check_reaches_no_ingestor_twice(&retained);
            let held_already = self
                .retained
                .iter()
                .any(|held| Arc::ptr_eq(&held.route, &retained.route));
            if !held_already {
                if self.retained.len() == RETAINED_ROUTES {
                    self.retained.pop_front();
                }
                self.retained.push_back(retained);
            }
        }
        assert_eq!(self.table.serving_ingestors(), serving);
        let publishing = self.reference.publishing();
        let mut held = BTreeSet::new();
        let mut awaited = BTreeSet::new();
        for (host, hold) in &self.reference.held {
            if publishing.contains_key(host) {
                held.insert(host.clone());
            }
            if let ReferenceHold::NextOwners(next_owners) = hold {
                awaited.extend(next_owners.iter().cloned());
            }
        }
        assert_eq!(self.table.held_hosts(), held);
        assert_eq!(self.table.awaited_ingestors(), awaited);
        assert_eq!(self.table.publishing_domains(), publishing);
        for retained in &self.retained {
            self.check_retained(retained);
        }
    }

    /// Whoever holds a route goes through each seat to the ingestor's intake that has it now, never
    /// to another ingestor. A connection does so only while the ingestor replies as it did, behind
    /// what the connection opened with.
    fn check_retained(&self, retained: &Retained) {
        assert_eq!(retained.route.seats().len(), retained.seats.len());
        for (actual, opened) in retained.route.seats().iter().zip(&retained.seats) {
            let seat = &self.reference.seats[opened.index];
            assert_eq!(actual.identity(), &seat.ingestor);
            for client in [EndpointType::Http, EndpointType::Websockets] {
                assert_eq!(
                    found(actual, client),
                    self.reference.found(opened.index, client)
                );
            }
            if let Found::Intake(_) = found(actual, EndpointType::Websockets) {
                assert_eq!(seat.replies, opened.replies);
                let on_route = self.reference.reached(&seat.key).contains(&opened.index);
                if on_route {
                    let current = self
                        .reference
                        .owner(&seat.key)
                        .map(|owner| owner.definition);
                    assert_eq!(current.as_ref(), Some(&opened.definition));
                }
            }
        }
        let mut borrowed = Vec::new();
        for handoff in retained.route.borrow_for_handoff() {
            borrowed.push(*handoff.lease.intake());
        }
        assert_eq!(borrowed, self.borrowed(retained));
    }

    /// The intakes one request or frame that holds `retained` goes through together: those its
    /// ingestors still have there, or none for a connection that lost what it opened with, which is
    /// an ingestor that goes on elsewhere or the last answer to its frames.
    fn borrowed(&self, retained: &Retained) -> Vec<usize> {
        let client = retained.route.endpoint_type();
        let mut intakes = Vec::new();
        let mut answered_when_opened = false;
        let mut answered = false;
        for opened in &retained.seats {
            let answers = opened.replies == EndpointReplies::Acknowledged;
            answered_when_opened |= answers;
            match self.reference.found(opened.index, client) {
                Found::Intake(id) => {
                    answered |= answers;
                    intakes.push(id);
                }
                Found::Reseated => return Vec::new(),
                Found::Ended => {}
            }
        }
        if client == EndpointType::Websockets && answered_when_opened != answered {
            return Vec::new();
        }
        intakes
    }

    /// A stand-in shares a route with no other seat of its ingestor, so no request is both kept for
    /// the ingestor's next source and taken by one that runs.
    fn check_reaches_no_ingestor_twice(&self, retained: &Retained) {
        for (position, opened) in retained.seats.iter().enumerate() {
            let seat = &self.reference.seats[opened.index];
            if seat.has_source() {
                continue;
            }
            for (other, seat) in retained.route.seats().iter().enumerate() {
                assert!(
                    other == position
                        || seat.identity() != &self.reference.seats[opened.index].ingestor
                );
            }
        }
    }
}

/// The domains whose routes on `host` stay as they were when a revision that holds `held` is
/// installed by a pass that leaves `unfinished` as it is: the ones the pass did not reach, and the
/// ones the hostname passes between.
fn staying_on(
    host: &str,
    held: &BTreeMap<String, HeldHostname>,
    unfinished: Option<&UnfinishedPass>,
) -> BTreeSet<DomainName> {
    let mut staying = BTreeSet::new();
    if let Some(unfinished) = unfinished {
        staying.extend(unfinished.behind.iter().cloned());
        if let Some(parties) = unfinished.passing.get(host) {
            staying.extend(parties.iter().cloned());
        }
    }
    if let Some(hostname) = held.get(host) {
        staying.extend(hostname.parties.iter().cloned());
    }
    staying
}

/// Any sequence of whole revisions, passes that failed, switches, source starts and source ends
/// leaves each route with exactly the owner, endpoint and seats the reference derives: the
/// revision's, or what was there before, on a held hostname for the domains that pass it on and
/// after a failed pass for each domain that does not run the revision. A route reaches only the
/// ingestors of the one domain that owns it. A held hostname switches only once every next
/// owner has a source on it, never after a failed pass, and nothing changes on the others when it
/// does. A connection follows its ingestor from source to source, and only while the address, the
/// signaling and the replies it opened with stay.
#[test]
fn bolero_revisions_and_switches_publish_whole_route_sets_and_exact_intake_lifetimes() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(512)
        .with_type::<Vec<TableChange>>()
        .for_each(|changes| {
            let mut check = TableCheck::default();
            check.check();
            for (step, change) in changes.iter().enumerate() {
                check.apply(step, change);
                check.check();
            }
        });
}
