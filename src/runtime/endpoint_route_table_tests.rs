//! Endpoint publication and intake lifetime regressions.
//!
//! Layer: test harness.
//! - **Owns.** The current route table's visible-route and retained-intake contracts.
//! - **Depends on.** The production endpoint table and typed domain identities.
//! - **Must not know.** HTTP transport, decoding, or graph scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeMap;

use meticulous::ResultExt as _;
use nervix_connector_websockets::SignalingWire;
use nervix_jaq::JaqNativeFormat;
use nervix_models::{IngestorName, ModelKind, SignalingProtocolName, SignalingWireFormat};
use nervix_primitives::sync::Arc;

use super::*;
use crate::{
    registry::PlannedSignalingProtocol, runtime::signaling_protocols::InstalledSignalingProtocol,
};

fn domain(index: u8) -> DomainName {
    DomainName::parse(&format!("domain_{index}")).assured("the test uses valid domain names")
}

fn identity(domain: &DomainName) -> DomainNodeRef {
    DomainNodeRef::node_in(
        domain.clone(),
        ModelKind::Ingestor,
        IngestorName::parse("source").assured("the test uses a valid ingestor name"),
    )
}

fn key(host: u8, path: u8) -> HttpRouteKey {
    HttpRouteKey {
        host: format!("host{host}.example.com"),
        path: format!("/path{path}"),
    }
}

fn endpoint(endpoint_type: EndpointType) -> RoutedEndpoint {
    let kind = match endpoint_type {
        EndpointType::Http => nervix_models::EndpointKind::Http,
        EndpointType::Websockets => nervix_models::EndpointKind::Websockets {
            signaling_protocol: None,
        },
    };
    RoutedEndpoint { kind }
}

/// A WebSocket endpoint that signals with `protocol`.
fn signaling_endpoint(protocol: InstalledSignalingProtocol) -> RoutedEndpoint {
    RoutedEndpoint {
        kind: nervix_models::EndpointKind::Websockets {
            signaling_protocol: Some(protocol),
        },
    }
}

/// A JSON signaling protocol without steps, compiled anew as every domain execution does.
fn signaling(name: &str) -> InstalledSignalingProtocol {
    let planned = PlannedSignalingProtocol {
        name: SignalingProtocolName::parse(name).assured("the test uses a valid protocol name"),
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

/// Publishes the routes of `keys` for `owner`, each serving `definition`.
fn publish<T>(
    routes: &EndpointIntakeRoutes<T>,
    owner: &DomainName,
    keys: &[HttpRouteKey],
    definition: &RoutedEndpoint,
) {
    let mut definitions = Vec::with_capacity(keys.len());
    for key in keys {
        definitions.push((key.clone(), definition.clone()));
    }
    routes.replace_domain(owner, definitions);
}

fn resolved<T>(
    routes: &EndpointIntakeRoutes<T>,
    key: &HttpRouteKey,
) -> Arc<EndpointIntakeRoute<T>> {
    routes
        .resolve(&key.host, &key.path)
        .into_route()
        .assured("the test published this route")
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

/// The intakes one request or frame that holds `route` goes through together, in the route's order.
fn borrowed(route: &EndpointIntakeRoute<usize>) -> Vec<usize> {
    let mut intakes = Vec::new();
    for handoff in route.borrow_for_handoff() {
        intakes.push(*handoff.lease.intake());
    }
    intakes
}

/// The intakes a client of `route` goes through, in the route's order.
fn intakes(route: &EndpointIntakeRoute<usize>) -> Vec<usize> {
    let mut intakes = Vec::new();
    for seat in route.seats() {
        if let Found::Intake(intake) = found(seat, route.endpoint_type()) {
            intakes.push(intake);
        }
    }
    intakes
}

#[test]
fn resolved_routes_borrow_one_intake_allocation_until_unbind() {
    // An intake need not implement Clone. The table only shares its lifetime handle.
    struct Intake;
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0), key(1, 0)];
    routes.replace_domain(
        &owner,
        keys.iter()
            .cloned()
            .map(|key| (key, endpoint(EndpointType::Http)))
            .collect(),
    );
    let binding = routes.bind(identity(&owner), Intake, EndpointReplies::Unanswered, &keys);
    let resolved = routes
        .resolve("host0.example.com", "/path0")
        .into_route()
        .assured("the route is installed");
    for _ in 0..20 {
        let repeated = routes
            .resolve("host0.example.com:8080", "/path0")
            .into_route()
            .assured("the same route is installed");
        assert!(Arc::ptr_eq(&resolved, &repeated));
        let SeatAdmission::Through(lease) = repeated.seats()[0].lease(EndpointType::Http) else {
            panic!("the source is bound");
        };
        assert!(std::ptr::eq(binding.intake(), lease.intake()));
    }
    routes.unbind(&binding, &keys);
    assert!(!binding.admits());
    assert!(matches!(
        resolved.seats()[0].lease(EndpointType::Http),
        SeatAdmission::Ended
    ));
    let current = routes
        .resolve("host1.example.com", "/path0")
        .into_route()
        .assured("the configured route remains installed");
    assert!(current.seats().is_empty());
}

#[test]
fn replacing_one_domain_keeps_other_domains_and_ends_retained_intakes() {
    let routes = EndpointIntakeRoutes::default();
    let first = domain(0);
    let second = domain(1);
    let keys = [key(0, 0)];
    routes.replace_domain(
        &first,
        vec![(keys[0].clone(), endpoint(EndpointType::Http))],
    );
    routes.replace_domain(
        &second,
        vec![(keys[0].clone(), endpoint(EndpointType::Websockets))],
    );
    routes.mark_installed();
    let first_binding = routes.bind(identity(&first), 1, EndpointReplies::Unanswered, &keys);
    let second_binding = routes.bind(identity(&second), 2, EndpointReplies::Unanswered, &keys);
    let retained = routes
        .resolve("host0.example.com", "/path0")
        .into_route()
        .assured("both domains publish the route");
    assert_eq!(retained.endpoint_type(), EndpointType::Websockets);
    assert_eq!(intakes(&retained), vec![1, 2]);
    routes.replace_domain(&first, vec![(key(1, 1), endpoint(EndpointType::Http))]);
    assert!(!first_binding.admits());
    assert_eq!(intakes(&retained), vec![2]);
    let current = routes
        .resolve("host0.example.com", "/path0")
        .into_route()
        .assured("the second domain still publishes the route");
    assert_eq!(intakes(&current), vec![2]);
    routes.withdraw_domain(&second);
    assert!(!second_binding.admits());
    assert!(matches!(
        routes.resolve("host0.example.com", "/path0"),
        EndpointResolution::Unrouted
    ));
    assert_eq!(
        routes
            .resolve("host1.example.com", "/path1")
            .into_route()
            .assured("the first domain's new route is installed")
            .endpoint_type(),
        EndpointType::Http
    );
}

#[test]
fn unbinding_a_preceding_source_does_not_unbind_its_replacement() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0)];
    routes.replace_domain(
        &owner,
        vec![(keys[0].clone(), endpoint(EndpointType::Http))],
    );
    routes.mark_installed();
    let preceding = routes.bind(identity(&owner), 1, EndpointReplies::Unanswered, &keys);
    let retained = routes
        .resolve("host0.example.com", "/path0")
        .into_route()
        .assured("the preceding route is installed");
    let replacement = routes.bind(identity(&owner), 2, EndpointReplies::Unanswered, &keys);
    routes.unbind(&preceding, &keys);
    assert!(intakes(&retained).is_empty());
    assert!(replacement.admits());
    assert_eq!(
        intakes(
            &routes
                .resolve("host0.example.com", "/path0")
                .into_route()
                .assured("the replacement route is installed")
        ),
        vec![2]
    );
    routes.clear();
    assert!(!replacement.admits());
    // Clearing the runtime returns the table to awaiting its next installation.
    assert!(matches!(
        routes.resolve("host0.example.com", "/path0"),
        EndpointResolution::Uninstalled
    ));
}

#[test]
fn bind_after_domain_teardown_cannot_republish_a_route() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0)];
    routes.replace_domain(
        &owner,
        vec![(keys[0].clone(), endpoint(EndpointType::Http))],
    );
    routes.mark_installed();
    routes.withdraw_domain(&owner);
    let binding = routes.bind(identity(&owner), 1, EndpointReplies::Unanswered, &keys);
    assert!(matches!(
        routes.resolve("host0.example.com", "/path0"),
        EndpointResolution::Unrouted
    ));
    routes.unbind(&binding, &keys);
}

#[test]
fn a_missing_route_is_final_only_once_a_revision_installed_the_table() {
    let routes = EndpointIntakeRoutes::<usize>::default();
    let owner = domain(0);
    let published = key(0, 0);
    let missing = key(1, 1);
    assert!(matches!(
        routes.resolve(&missing.host, &missing.path),
        EndpointResolution::Uninstalled
    ));
    routes.replace_domain(
        &owner,
        vec![(published.clone(), endpoint(EndpointType::Http))],
    );
    // A route that is already published is served before the revision completes.
    assert!(matches!(
        routes.resolve(&published.host, &published.path),
        EndpointResolution::Routed(_)
    ));
    assert!(matches!(
        routes.resolve(&missing.host, &missing.path),
        EndpointResolution::Uninstalled
    ));
    routes.mark_installed();
    assert!(matches!(
        routes.resolve(&missing.host, &missing.path),
        EndpointResolution::Unrouted
    ));
    routes.withdraw_domain(&owner);
    assert!(matches!(
        routes.resolve(&published.host, &published.path),
        EndpointResolution::Unrouted
    ));
    routes.mark_installed();
    assert!(matches!(
        routes.resolve(&published.host, &published.path),
        EndpointResolution::Unrouted
    ));
    routes.clear();
    assert!(matches!(
        routes.resolve(&published.host, &published.path),
        EndpointResolution::Uninstalled
    ));
}

#[test]
fn a_retained_route_keeps_its_selected_signaling_allocation() {
    let protocol = signaling("handshake");
    let routes = EndpointIntakeRoutes::<usize>::default();
    let first = domain(0);
    let second = domain(1);
    let key = key(0, 0);
    routes.replace_domain(
        &first,
        vec![(key.clone(), signaling_endpoint(protocol.clone()))],
    );
    routes.replace_domain(&second, vec![(key.clone(), endpoint(EndpointType::Http))]);
    let retained = routes
        .resolve(&key.host, &key.path)
        .into_route()
        .assured("both domains publish the route");
    assert!(Arc::ptr_eq(
        retained
            .signaling_protocol()
            .assured("the selected endpoint has signaling"),
        protocol.compiled()
    ));
    routes.withdraw_domain(&first);
    let current = routes
        .resolve(&key.host, &key.path)
        .into_route()
        .assured("the second domain still publishes its route");
    assert_eq!(current.endpoint_type(), EndpointType::Http);
    assert!(current.signaling_protocol().is_none());
    assert!(Arc::ptr_eq(
        retained
            .signaling_protocol()
            .assured("retained signaling remains pinned"),
        protocol.compiled()
    ));
}

#[test]
fn a_stopping_domains_routes_are_withdrawn_while_its_bindings_keep_their_intake() {
    let routes = EndpointIntakeRoutes::default();
    let stopping = domain(0);
    let running = domain(1);
    let shared = key(0, 0);
    let own = key(1, 0);
    routes.replace_domain(
        &stopping,
        vec![
            (shared.clone(), endpoint(EndpointType::Http)),
            (own.clone(), endpoint(EndpointType::Http)),
        ],
    );
    routes.replace_domain(
        &running,
        vec![(shared.clone(), endpoint(EndpointType::Http))],
    );
    routes.mark_installed();
    let stopping_binding = routes.bind(
        identity(&stopping),
        1,
        EndpointReplies::Unanswered,
        &[shared.clone(), own],
    );
    let running_binding = routes.bind(
        identity(&running),
        2,
        EndpointReplies::Unanswered,
        std::slice::from_ref(&shared),
    );
    let retained = routes
        .resolve("host0.example.com", "/path0")
        .into_route()
        .assured("the shared route is installed");

    routes.withdraw_stopping_domain(&stopping);

    // A request that arrives now finds only the running domain on the shared route, and no route
    // where only the stopping domain published one.
    let current = routes
        .resolve("host0.example.com", "/path0")
        .into_route()
        .assured("the running domain still publishes the shared route");
    assert_eq!(intakes(&current), vec![2]);
    assert!(matches!(
        routes.resolve("host1.example.com", "/path0"),
        EndpointResolution::Unrouted
    ));
    // The stopping domain's binding keeps its intake for a request that already resolved it.
    assert!(stopping_binding.admits());
    assert_eq!(intakes(&retained), vec![1, 2]);
    assert!(running_binding.admits());
}

#[test]
fn a_called_off_stop_publishes_its_routes_again_with_each_live_binding_in_its_place() {
    let routes = EndpointIntakeRoutes::default();
    let stopping = domain(0);
    let running = domain(1);
    let shared = key(0, 0);
    let keys = std::slice::from_ref(&shared);
    routes.replace_domain(
        &stopping,
        vec![(shared.clone(), endpoint(EndpointType::Http))],
    );
    routes.replace_domain(
        &running,
        vec![(shared.clone(), endpoint(EndpointType::Http))],
    );
    routes.mark_installed();
    let first = routes.bind(identity(&stopping), 1, EndpointReplies::Unanswered, keys);
    let between = routes.bind(identity(&running), 2, EndpointReplies::Unanswered, keys);
    let ending = routes.bind(identity(&stopping), 3, EndpointReplies::Unanswered, keys);
    routes.withdraw_stopping_domain(&stopping);
    routes.unbind(&ending, keys);
    // A source of the stopping domain bound while its routes are withdrawn waits with them.
    let later = routes.bind(identity(&stopping), 4, EndpointReplies::Unanswered, keys);
    let during = routes
        .resolve("host0.example.com", "/path0")
        .into_route()
        .assured("the running domain publishes the shared route");
    assert_eq!(intakes(&during), vec![2]);

    routes.restore_withdrawn_domain(&stopping);

    let restored = routes
        .resolve("host0.example.com", "/path0")
        .into_route()
        .assured("the called-off stop published the route again");
    assert_eq!(
        intakes(&restored),
        vec![1, 2, 4],
        "every live binding returns in the order the table created it"
    );
    assert_eq!(
        restored.seats().len(),
        3,
        "a binding that ended while withdrawn is never published again"
    );
    assert!(first.admits());
    assert!(between.admits());
    assert!(later.admits());
}

#[test]
fn the_teardown_of_a_stopped_domain_ends_the_bindings_its_stop_withdrew() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0)];
    routes.replace_domain(
        &owner,
        vec![(keys[0].clone(), endpoint(EndpointType::Http))],
    );
    routes.mark_installed();
    let binding = routes.bind(identity(&owner), 1, EndpointReplies::Unanswered, &keys);
    routes.withdraw_stopping_domain(&owner);

    routes.withdraw_domain(&owner);

    assert!(!binding.admits());
    routes.restore_withdrawn_domain(&owner);
    assert!(matches!(
        routes.resolve("host0.example.com", "/path0"),
        EndpointResolution::Unrouted
    ));
}

#[test]
fn a_rebuild_while_stopping_publishes_routes_its_stop_withdraws_again() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0)];
    let definitions = vec![(keys[0].clone(), endpoint(EndpointType::Http))];
    routes.replace_domain(&owner, definitions.clone());
    routes.mark_installed();
    let binding = routes.bind(identity(&owner), 1, EndpointReplies::Unanswered, &keys);
    routes.withdraw_stopping_domain(&owner);

    // A rebuild tears the execution down, ending its bindings, and publishes the definitions anew.
    routes.replace_domain(&owner, definitions);
    assert!(!binding.admits());
    let rebuilt = routes
        .resolve("host0.example.com", "/path0")
        .into_route()
        .assured("the rebuild published the route");
    assert!(rebuilt.seats().is_empty());
    routes.withdraw_stopping_domain(&owner);
    routes.withdraw_stopping_domain(&owner);
    assert!(matches!(
        routes.resolve("host0.example.com", "/path0"),
        EndpointResolution::Unrouted
    ));

    routes.restore_withdrawn_domain(&owner);
    let restored = routes
        .resolve("host0.example.com", "/path0")
        .into_route()
        .assured("the called-off stop published the route again");
    assert!(restored.seats().is_empty());
}

/// Who the reference records at a seat, by the number each source and stand-in was bound with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReferenceOccupancy {
    Source(usize),
    StandIn(usize),
    Reseated(usize),
    Departed(usize),
    Vacated,
}

struct ReferenceSeat {
    owner: DomainName,
    key: HttpRouteKey,
    occupancy: ReferenceOccupancy,
    /// Whether its route, or its domain's withdrawn routes, list it.
    listed: bool,
}

impl ReferenceSeat {
    fn found(&self, client: EndpointType) -> Found {
        match (self.occupancy, client) {
            (ReferenceOccupancy::Source(id) | ReferenceOccupancy::StandIn(id), _) => {
                Found::Intake(id)
            }
            (
                ReferenceOccupancy::Reseated(id) | ReferenceOccupancy::Departed(id),
                EndpointType::Http,
            ) => Found::Intake(id),
            (ReferenceOccupancy::Reseated(_), EndpointType::Websockets) => Found::Reseated,
            (ReferenceOccupancy::Departed(_), EndpointType::Websockets)
            | (ReferenceOccupancy::Vacated, _) => Found::Ended,
        }
    }
}

struct ReferenceSource {
    owner: DomainName,
    keys: Vec<HttpRouteKey>,
    handle: EndpointBinding<usize>,
    ended: bool,
}

type ReferenceRoutes = ahash::HashMap<HttpRouteKey, RoutedEndpoint>;

/// What the table must show after each operation of a generated sequence.
#[derive(Default)]
struct Reference {
    /// The routes each domain publishes, for a domain that publishes any.
    configured: BTreeMap<DomainName, ReferenceRoutes>,
    /// The routes each stopping domain published before its stop withdrew them. A domain is
    /// configured or withdrawn, never both.
    withdrawn: BTreeMap<DomainName, ReferenceRoutes>,
    /// Whether a revision installed the table since it was created or last cleared, which decides
    /// whether a route no domain publishes is final.
    installed: bool,
    sources: BTreeMap<usize, ReferenceSource>,
    /// How the ingestor behind each source and stand-in replies.
    replies: BTreeMap<usize, EndpointReplies>,
    /// Every seat the table created, in the order it created them.
    seats: Vec<ReferenceSeat>,
}

impl Reference {
    /// The definition `owner` has on `key`, whether or not its stop withdrew it.
    fn definition(&self, owner: &DomainName, key: &HttpRouteKey) -> Option<&RoutedEndpoint> {
        if let Some(routes) = self.configured.get(owner) {
            return routes.get(key);
        }
        self.withdrawn.get(owner)?.get(key)
    }

    fn listed_seats(&self, owner: &DomainName) -> Vec<usize> {
        let mut listed = Vec::new();
        for (index, seat) in self.seats.iter().enumerate() {
            if seat.listed && &seat.owner == owner {
                listed.push(index);
            }
        }
        listed
    }

    fn add_seat(&mut self, owner: &DomainName, key: &HttpRouteKey, occupancy: ReferenceOccupancy) {
        self.seats.push(ReferenceSeat {
            owner: owner.clone(),
            key: key.clone(),
            occupancy,
            listed: true,
        });
    }

    /// The seat leaves the table with its last occupancy.
    fn delist(&mut self, index: usize, occupancy: ReferenceOccupancy) {
        self.seats[index].occupancy = occupancy;
        self.seats[index].listed = false;
    }

    fn end_seat(&mut self, index: usize) {
        if let ReferenceOccupancy::Source(id) = self.seats[index].occupancy {
            self.end_source(id);
        }
        self.delist(index, ReferenceOccupancy::Vacated);
    }

    fn end_source(&mut self, id: usize) {
        self.sources
            .get_mut(&id)
            .assured("a seat names a recorded source")
            .ended = true;
    }

    fn replace_domain(&mut self, owner: &DomainName, next: ReferenceRoutes) {
        let was_withdrawn = self.withdrawn.remove(owner).is_some();
        let previous = self.configured.remove(owner).unwrap_or_default();
        for index in self.listed_seats(owner) {
            let key = self.seats[index].key.clone();
            let ReferenceOccupancy::StandIn(stand_in) = self.seats[index].occupancy else {
                self.end_seat(index);
                continue;
            };
            // A stop's withdrawn routes end with every seat on them.
            if was_withdrawn || !next.contains_key(&key) {
                self.end_seat(index);
            } else if previous.get(&key) != next.get(&key) {
                self.delist(index, ReferenceOccupancy::Reseated(stand_in));
                self.add_seat(owner, &key, ReferenceOccupancy::StandIn(stand_in));
            }
        }
        if !next.is_empty() {
            self.configured.insert(owner.clone(), next);
        }
    }

    fn bind(&mut self, id: usize, source: ReferenceSource, replies: EndpointReplies) {
        let owner = source.owner.clone();
        for key in &source.keys {
            if self.definition(&owner, key).is_none() {
                continue;
            }
            let mut takes_over = false;
            for index in self.listed_seats(&owner) {
                if self.seats[index].key != *key {
                    continue;
                }
                let ReferenceOccupancy::StandIn(stand_in) = self.seats[index].occupancy else {
                    continue;
                };
                if self.replies.get(&stand_in) == Some(&replies) {
                    self.seats[index].occupancy = ReferenceOccupancy::Source(id);
                    takes_over = true;
                } else {
                    self.delist(index, ReferenceOccupancy::Reseated(stand_in));
                }
            }
            if !takes_over {
                self.add_seat(&owner, key, ReferenceOccupancy::Source(id));
            }
        }
        for index in self.listed_seats(&owner) {
            if let ReferenceOccupancy::StandIn(stand_in) = self.seats[index].occupancy {
                self.delist(index, ReferenceOccupancy::Departed(stand_in));
            }
        }
        self.sources.insert(id, source);
        self.replies.insert(id, replies);
    }

    fn unbind(&mut self, id: usize) {
        for index in 0..self.seats.len() {
            if self.seats[index].occupancy == ReferenceOccupancy::Source(id) {
                self.delist(index, ReferenceOccupancy::Vacated);
            }
        }
        self.end_source(id);
    }

    fn hand_over(&mut self, id: usize, stand_in: usize) {
        for index in 0..self.seats.len() {
            if self.seats[index].occupancy != ReferenceOccupancy::Source(id) {
                continue;
            }
            // A newer source of the same ingestor on the route keeps it alone.
            let newer = self.seats.iter().any(|other| {
                other.listed
                    && other.owner == self.seats[index].owner
                    && other.key == self.seats[index].key
                    && matches!(other.occupancy, ReferenceOccupancy::Source(other) if other != id)
            });
            if newer {
                self.delist(index, ReferenceOccupancy::Reseated(stand_in));
            } else {
                self.seats[index].occupancy = ReferenceOccupancy::StandIn(stand_in);
            }
        }
        let replies = *self
            .replies
            .get(&id)
            .assured("every recorded source replies one way");
        self.replies.insert(stand_in, replies);
        self.end_source(id);
    }

    fn retire(&mut self, owner: &DomainName) {
        for index in self.listed_seats(owner) {
            self.end_seat(index);
        }
    }

    fn withdraw_domain(&mut self, owner: &DomainName) {
        self.configured.remove(owner);
        self.withdrawn.remove(owner);
        for index in self.listed_seats(owner) {
            self.end_seat(index);
        }
    }

    /// The definition that decides the transport and signaling of `key`: WebSockets before HTTP, and
    /// then the first domain's.
    fn selected(&self, key: &HttpRouteKey) -> Option<&RoutedEndpoint> {
        let mut selected: Option<&RoutedEndpoint> = None;
        for routes in self.configured.values() {
            let Some(definition) = routes.get(key) else {
                continue;
            };
            let signals = definition.kind.endpoint_type() == EndpointType::Websockets;
            if selected
                .is_none_or(|current| signals && current.kind.endpoint_type() == EndpointType::Http)
            {
                selected = Some(definition);
            }
        }
        selected
    }

    /// The seats a route of `key` lists: those of every domain whose stop has not withdrawn it, in
    /// the order the table created them.
    fn published_seats(&self, key: &HttpRouteKey) -> Vec<usize> {
        let mut published = Vec::new();
        for (index, seat) in self.seats.iter().enumerate() {
            if seat.listed && &seat.key == key && self.configured.contains_key(&seat.owner) {
                published.push(index);
            }
        }
        published
    }

    /// Compares every published route with this reference, and returns the routes.
    fn check(&self, routes: &EndpointIntakeRoutes<usize>) -> Vec<Retained> {
        for (id, source) in &self.sources {
            assert_eq!(source.handle.admits(), !source.ended, "source {id}");
        }
        let mut published = Vec::new();
        for key in generated_keys(0b1111) {
            let actual = routes.resolve(&key.host, &key.path);
            let Some(selected) = self.selected(&key) else {
                if self.installed {
                    assert!(matches!(actual, EndpointResolution::Unrouted));
                } else {
                    assert!(matches!(actual, EndpointResolution::Uninstalled));
                }
                continue;
            };
            let route = actual
                .into_route()
                .assured("the reference contains a configured route");
            assert_eq!(route.endpoint_type(), selected.kind.endpoint_type());
            match (
                route.signaling_protocol(),
                selected.kind.signaling_protocol(),
            ) {
                (Some(actual), Some(expected)) => {
                    assert!(Arc::ptr_eq(actual, expected.compiled()));
                }
                (actual, expected) => assert!(actual.is_none() && expected.is_none()),
            }
            let mut seats = Vec::new();
            for index in self.published_seats(&key) {
                let (ReferenceOccupancy::Source(id) | ReferenceOccupancy::StandIn(id)) =
                    self.seats[index].occupancy
                else {
                    panic!("a route lists only seats an intake has");
                };
                seats.push(RetainedSeat {
                    index,
                    replies: *self
                        .replies
                        .get(&id)
                        .assured("every recorded intake replies one way"),
                    definition: self
                        .definition(&self.seats[index].owner, &key)
                        .assured("a listed seat is on a route its domain publishes")
                        .clone(),
                });
            }
            let retained = Retained { route, seats };
            self.check_retained(&retained);
            self.check_reaches_no_ingestor_twice(&retained);
            published.push(retained);
        }
        published
    }

    /// A request that holds the route goes through each seat to whoever has it now, and a connection
    /// only where its ingestor still replies as it did, behind the definition the connection opened
    /// with.
    fn check_retained(&self, retained: &Retained) {
        assert_eq!(retained.route.seats().len(), retained.seats.len());
        for (actual, opened) in retained.route.seats().iter().zip(&retained.seats) {
            let expected = &self.seats[opened.index];
            for client in [EndpointType::Http, EndpointType::Websockets] {
                assert_eq!(found(actual, client), expected.found(client));
            }
            if let Found::Intake(id) = found(actual, EndpointType::Websockets) {
                assert_eq!(self.replies.get(&id), Some(&opened.replies));
                assert_eq!(
                    self.definition(&expected.owner, &expected.key),
                    Some(&opened.definition)
                );
            }
        }
        assert_eq!(borrowed(&retained.route), self.borrowed(retained));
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
            match self.seats[opened.index].found(client) {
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
        for (position, seat) in retained.seats.iter().enumerate() {
            let ReferenceOccupancy::StandIn(_) = self.seats[seat.index].occupancy else {
                continue;
            };
            let identity = retained.route.seats()[position].identity();
            for (other, seat) in retained.route.seats().iter().enumerate() {
                assert!(other == position || seat.identity() != identity);
            }
        }
    }
}

/// A route as a request or a connection retains it, with what it opened with at each seat.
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

/// The keys of the generated sequences whose bit `selection` sets.
fn generated_keys(selection: u8) -> Vec<HttpRouteKey> {
    let mut keys = Vec::new();
    for index in 0..4_u8 {
        if selection & (1 << index) != 0 {
            keys.push(key(index % 2, index / 2));
        }
    }
    keys
}

/// One of the endpoint kinds of the generated sequences. A signaling protocol is compiled anew each
/// time, as every domain execution compiles its own.
fn generated_definition(selection: u8) -> RoutedEndpoint {
    match selection % 4 {
        0 => endpoint(EndpointType::Http),
        1 => endpoint(EndpointType::Websockets),
        2 => signaling_endpoint(signaling("first")),
        _ => signaling_endpoint(signaling("second")),
    }
}

#[test]
fn bolero_endpoint_sequences_preserve_visible_routes_and_intake_lifetimes() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(128)
        .for_each(|bytes: &[u8]| {
            let routes = EndpointIntakeRoutes::default();
            let mut reference = Reference::default();
            // At most four visible routes per step of the bounded 64-operation sequence.
            let mut retained: Vec<Retained> = Vec::new();
            let (operations, _) = bytes.as_chunks::<2>();
            for (step, [operation, operand]) in operations.iter().copied().enumerate() {
                let owner = domain(operand % 2);
                let keys = generated_keys(operand >> 1);
                let replies = if operand & 128 == 0 {
                    EndpointReplies::Unanswered
                } else {
                    EndpointReplies::Acknowledged
                };
                // A generated source can have ended already, and its absence leaves the table intact.
                let source = reference
                    .sources
                    .keys()
                    .nth(usize::from(operand) % reference.sources.len().max(1))
                    .copied();
                match operation % 10 {
                    0 => {
                        let mut definitions = Vec::new();
                        for key in keys {
                            definitions.push((key, generated_definition(operand >> 5)));
                        }
                        routes.replace_domain(&owner, definitions.clone());
                        reference.replace_domain(&owner, definitions.into_iter().collect());
                    }
                    1 => {
                        let handle = routes.bind(identity(&owner), step, replies, &keys);
                        let source = ReferenceSource {
                            owner,
                            keys,
                            handle,
                            ended: false,
                        };
                        reference.bind(step, source, replies);
                    }
                    2 => {
                        if let Some(id) = source {
                            let source = &reference.sources[&id];
                            routes.unbind(&source.handle, &source.keys);
                            reference.unbind(id);
                        }
                    }
                    3 => {
                        routes.withdraw_domain(&owner);
                        reference.withdraw_domain(&owner);
                    }
                    4 => {
                        routes.clear();
                        for owner in [domain(0), domain(1)] {
                            reference.withdraw_domain(&owner);
                        }
                        reference.installed = false;
                    }
                    5 => {
                        routes.withdraw_stopping_domain(&owner);
                        if let Some(published) = reference.configured.remove(&owner) {
                            reference.withdrawn.insert(owner, published);
                        }
                    }
                    6 => {
                        routes.restore_withdrawn_domain(&owner);
                        if let Some(withdrawn) = reference.withdrawn.remove(&owner) {
                            reference.configured.insert(owner, withdrawn);
                        }
                    }
                    7 => {
                        routes.mark_installed();
                        reference.installed = true;
                    }
                    8 => {
                        // Only a source that still runs hands its seats over.
                        if let Some(id) = source
                            && !reference.sources[&id].ended
                        {
                            let source = &reference.sources[&id];
                            routes.hand_over(&source.handle, step, &source.keys);
                            reference.hand_over(id, step);
                        }
                    }
                    _ => {
                        // The domain's ingestor ends here, whether or not a source of it runs.
                        routes.retire(&identity(&owner));
                        reference.retire(&owner);
                    }
                }
                for route in &retained {
                    reference.check_retained(route);
                }
                for published in reference.check(&routes) {
                    let known = retained
                        .iter()
                        .any(|retained| Arc::ptr_eq(&retained.route, &published.route));
                    if !known {
                        retained.push(published);
                    }
                }
            }
        });
}

/// A source whose ingestor goes on leaves a stand-in on its routes. A request that still holds the
/// stopped source's route reaches the stand-in, the domain's next installation keeps it, and the
/// ingestor's next source takes its seat, with whoever holds it. A request that already went
/// through the stand-in keeps it.
#[test]
fn a_source_leaves_a_stand_in_until_its_ingestors_next_source_binds() {
    for client in [EndpointType::Http, EndpointType::Websockets] {
        let routes = EndpointIntakeRoutes::default();
        let owner = domain(0);
        let keys = [key(0, 0), key(1, 0)];
        publish(&routes, &owner, &keys, &endpoint(client));
        let source = routes.bind(identity(&owner), 1, EndpointReplies::Unanswered, &keys);
        let opened = resolved(&routes, &keys[0]);

        routes.hand_over(&source, 2, &keys);
        assert!(!source.admits());
        let SeatAdmission::Through(kept) = opened.seats()[0].borrow_for_handoff(client) else {
            panic!("whoever holds the stopped source's route reaches its stand-in");
        };
        assert_eq!(kept.lease.intake(), &2);
        for key in &keys {
            assert_eq!(intakes(&resolved(&routes, key)), vec![2]);
        }

        publish(&routes, &owner, &keys, &endpoint(client));
        for key in &keys {
            assert_eq!(
                intakes(&resolved(&routes, key)),
                vec![2],
                "the domain's next installation keeps the stand-in"
            );
        }

        let next = routes.bind(identity(&owner), 3, EndpointReplies::Unanswered, &keys);
        for key in &keys {
            assert_eq!(intakes(&resolved(&routes, key)), vec![3]);
        }
        assert_eq!(
            intakes(&opened),
            vec![3],
            "the next source takes the seat a request or connection already holds"
        );
        assert_eq!(
            kept.lease.intake(),
            &2,
            "a request that went through the stand-in keeps reaching the quiesce"
        );

        routes.unbind(&next, &keys);
        assert_eq!(found(&opened.seats()[0], client), Found::Ended);
    }
}

/// An ingestor that retires while a stand-in has its seats takes nothing more, neither from a client
/// that resolves the route now nor from one that already holds it. The endpoint's definition stays
/// published, and the ingestor's next source, once it is installed again, has a seat of its own.
#[test]
fn a_retired_ingestors_stand_in_ends_on_every_route() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0), key(1, 0)];
    publish(&routes, &owner, &keys, &endpoint(EndpointType::Http));
    let source = routes.bind(identity(&owner), 1, EndpointReplies::Unanswered, &keys);
    let retained = resolved(&routes, &keys[0]);
    routes.hand_over(&source, 2, &keys);

    routes.retire(&identity(&owner));
    for key in &keys {
        assert!(resolved(&routes, key).seats().is_empty());
    }
    assert_eq!(
        found(&retained.seats()[0], EndpointType::Http),
        Found::Ended
    );

    routes.bind(identity(&owner), 3, EndpointReplies::Unanswered, &keys);
    assert_eq!(intakes(&resolved(&routes, &keys[0])), vec![3]);
    assert_eq!(
        found(&retained.seats()[0], EndpointType::Http),
        Found::Ended
    );
}

/// An ingestor that retires while a source of it runs admits nothing more on any route, and
/// finishes what it admitted: the source is not interrupted, and its stop waits for the request.
#[nervix_primitives::test]
async fn a_retired_ingestors_source_finishes_what_it_admitted() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0), key(1, 0)];
    publish(&routes, &owner, &keys, &endpoint(EndpointType::Http));
    let source = routes.bind(identity(&owner), 1, EndpointReplies::Unanswered, &keys);
    let retained = keys.each_ref().map(|key| resolved(&routes, key));
    let SeatAdmission::Through(EndpointHandoff { lease, token }) =
        retained[0].seats()[0].borrow_for_handoff(EndpointType::Http)
    else {
        panic!("a running source takes the request");
    };

    routes.retire(&identity(&owner));
    assert!(!source.admits());
    for (key, retained) in keys.iter().zip(&retained) {
        assert!(resolved(&routes, key).seats().is_empty());
        assert_eq!(
            found(&retained.seats()[0], EndpointType::Http),
            Found::Ended
        );
    }
    let mut interrupted = std::pin::pin!(lease.interrupted());
    assert!(
        futures_util::poll!(interrupted.as_mut()).is_pending(),
        "the admitted request goes on through the retired ingestor"
    );

    // The source closes after its ingestor retired, and has no seat left to give up.
    routes.unbind(&source, &keys);
    let mut finished = std::pin::pin!(source.wait_for_handoffs());
    assert!(
        futures_util::poll!(finished.as_mut()).is_pending(),
        "the source's stop waits for the request it admitted"
    );
    drop(token);
    finished.await;
}

/// A source that hands over after the next source of its ingestor already bound leaves the route to
/// that next source alone, so no request reaches both. A request on its way to the stopped source
/// reaches the stand-in, and a connection of the stopped source has to be opened again.
#[test]
fn a_hand_over_after_the_next_source_bound_leaves_the_route_to_it() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0)];
    publish(&routes, &owner, &keys, &endpoint(EndpointType::Websockets));
    let stopping = routes.bind(identity(&owner), 1, EndpointReplies::Unanswered, &keys);
    let retained = resolved(&routes, &keys[0]);
    let next = routes.bind(identity(&owner), 2, EndpointReplies::Unanswered, &keys);

    routes.hand_over(&stopping, 3, &keys);
    assert_eq!(intakes(&resolved(&routes, &keys[0])), vec![2]);
    assert_eq!(
        found(&retained.seats()[0], EndpointType::Http),
        Found::Intake(3)
    );
    assert_eq!(
        found(&retained.seats()[0], EndpointType::Websockets),
        Found::Reseated
    );
    routes.unbind(&next, &keys);
}

/// A source of a domain whose stop withdrew its routes hands over to a stand-in that waits among
/// the withdrawn routes, and a called-off stop publishes the stand-in with them.
#[test]
fn a_stand_in_waits_with_withdrawn_routes() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0)];
    publish(&routes, &owner, &keys, &endpoint(EndpointType::Http));
    let source = routes.bind(identity(&owner), 1, EndpointReplies::Unanswered, &keys);
    routes.withdraw_stopping_domain(&owner);

    routes.hand_over(&source, 2, &keys);
    assert!(
        routes
            .resolve(&keys[0].host, &keys[0].path)
            .into_route()
            .is_none(),
        "the stopping domain's route stays withdrawn"
    );
    routes.restore_withdrawn_domain(&owner);
    assert_eq!(intakes(&resolved(&routes, &keys[0])), vec![2]);
}

/// An installation that no longer publishes one route of a stand-in ends the stand-in there, and
/// only there: the ingestor's other routes keep it for the next source.
#[test]
fn a_stand_in_ends_only_where_its_route_does() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0), key(1, 0)];
    publish(&routes, &owner, &keys, &endpoint(EndpointType::Websockets));
    let source = routes.bind(identity(&owner), 1, EndpointReplies::Unanswered, &keys);
    let dropped = resolved(&routes, &keys[0]);
    let kept = resolved(&routes, &keys[1]);
    routes.hand_over(&source, 2, &keys);

    publish(
        &routes,
        &owner,
        &keys[1..],
        &endpoint(EndpointType::Websockets),
    );
    assert_eq!(
        found(&dropped.seats()[0], EndpointType::Websockets),
        Found::Ended
    );
    assert_eq!(intakes(&kept), vec![2]);
    routes.bind(identity(&owner), 3, EndpointReplies::Unanswered, &keys[1..]);
    assert_eq!(intakes(&kept), vec![3]);
}

/// A connection's client knows whether its frames are answered. The ingestor's next source that
/// answers otherwise has a seat of its own, so such a connection has to be opened again, while a
/// request already on its way still reaches the ingestor's quiesce.
#[test]
fn a_source_that_replies_otherwise_takes_a_seat_of_its_own() {
    for (before, after) in [
        (EndpointReplies::Unanswered, EndpointReplies::Acknowledged),
        (EndpointReplies::Acknowledged, EndpointReplies::Unanswered),
    ] {
        let routes = EndpointIntakeRoutes::default();
        let owner = domain(0);
        let keys = [key(0, 0)];
        publish(&routes, &owner, &keys, &endpoint(EndpointType::Websockets));
        let source = routes.bind(identity(&owner), 1, before, &keys);
        let opened = resolved(&routes, &keys[0]);
        routes.hand_over(&source, 2, &keys);
        assert_eq!(intakes(&opened), vec![2]);

        routes.bind(identity(&owner), 3, after, &keys);
        assert_eq!(
            found(&opened.seats()[0], EndpointType::Websockets),
            Found::Reseated
        );
        assert_eq!(
            found(&opened.seats()[0], EndpointType::Http),
            Found::Intake(2)
        );
        assert_eq!(intakes(&resolved(&routes, &keys[0])), vec![3]);
    }
}

/// The ingestor's next source can read other routes than the one before it. A connection to a route
/// it left goes on with the route's other ingestors, and a request already on its way there still
/// reaches the ingestor's quiesce.
#[test]
fn a_source_that_reads_other_routes_leaves_its_former_ones() {
    let routes = EndpointIntakeRoutes::default();
    let moving = domain(0);
    let staying = domain(1);
    let keys = [key(0, 0), key(1, 0)];
    publish(&routes, &moving, &keys, &endpoint(EndpointType::Websockets));
    publish(
        &routes,
        &staying,
        &keys[..1],
        &endpoint(EndpointType::Websockets),
    );
    let source = routes.bind(
        identity(&moving),
        1,
        EndpointReplies::Unanswered,
        &keys[..1],
    );
    routes.bind(
        identity(&staying),
        10,
        EndpointReplies::Unanswered,
        &keys[..1],
    );
    let opened = resolved(&routes, &keys[0]);
    assert_eq!(intakes(&opened), vec![1, 10]);
    routes.hand_over(&source, 2, &keys[..1]);

    routes.bind(
        identity(&moving),
        3,
        EndpointReplies::Unanswered,
        &keys[1..],
    );
    assert_eq!(intakes(&opened), vec![10]);
    assert_eq!(
        found(&opened.seats()[0], EndpointType::Http),
        Found::Intake(2)
    );
    assert_eq!(intakes(&resolved(&routes, &keys[0])), vec![10]);
    assert_eq!(intakes(&resolved(&routes, &keys[1])), vec![3]);
}

/// A connection signaled with the protocol its route had when it opened. The domain's next execution
/// compiles its protocols anew, and one whose plan is the same is still that protocol; another
/// protocol gives the stand-in another seat, so the connection has to be opened again.
#[test]
fn a_connection_goes_on_only_behind_the_signaling_protocol_it_opened_with() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0)];
    let handshake = || signaling_endpoint(signaling("handshake"));
    publish(&routes, &owner, &keys, &handshake());
    let source = routes.bind(identity(&owner), 1, EndpointReplies::Acknowledged, &keys);
    let opened = resolved(&routes, &keys[0]);
    routes.hand_over(&source, 2, &keys);

    publish(&routes, &owner, &keys, &handshake());
    assert_eq!(intakes(&opened), vec![2]);

    let other = signaling_endpoint(signaling("other"));
    publish(&routes, &owner, &keys, &other);
    assert_eq!(
        found(&opened.seats()[0], EndpointType::Websockets),
        Found::Reseated
    );
    assert_eq!(
        found(&opened.seats()[0], EndpointType::Http),
        Found::Intake(2)
    );
    let reopened = resolved(&routes, &keys[0]);
    assert_eq!(intakes(&reopened), vec![2]);
    routes.bind(identity(&owner), 3, EndpointReplies::Acknowledged, &keys);
    assert_eq!(intakes(&reopened), vec![3]);
}

/// An ingestor that ended takes no part in what a client is told, and the ones left decide it. A
/// connection goes on with them while one still answers its frames, and has to open again once the
/// last one that did has ended. A request needs no more than the ingestors left.
#[test]
fn a_connection_goes_on_without_an_ended_ingestor_while_another_answers_its_frames() {
    for client in [EndpointType::Http, EndpointType::Websockets] {
        let routes = EndpointIntakeRoutes::default();
        let keys = [key(0, 0)];
        for owner in [domain(0), domain(1), domain(2)] {
            publish(&routes, &owner, &keys, &endpoint(client));
        }
        let _quiet = routes.bind(identity(&domain(0)), 1, EndpointReplies::Unanswered, &keys);
        let answering = routes.bind(
            identity(&domain(1)),
            2,
            EndpointReplies::Acknowledged,
            &keys,
        );
        let other = routes.bind(
            identity(&domain(2)),
            3,
            EndpointReplies::Acknowledged,
            &keys,
        );
        let opened = resolved(&routes, &keys[0]);
        assert_eq!(borrowed(&opened), vec![1, 2, 3]);

        routes.unbind(&other, &keys);
        assert_eq!(borrowed(&opened), vec![1, 2], "one ingestor still answers");

        routes.unbind(&answering, &keys);
        let left = match client {
            EndpointType::Http => vec![1],
            EndpointType::Websockets => Vec::new(),
        };
        assert_eq!(borrowed(&opened), left, "no ingestor answers any more");
        assert_eq!(
            borrowed(&resolved(&routes, &keys[0])),
            vec![1],
            "a client that connects again reaches the ingestor that is left"
        );
    }
}

/// An enforced stop interrupts a source before the source gives its seats up. Nothing goes through a
/// seat it still has, and what already went through it is interrupted.
#[nervix_primitives::test]
async fn an_interrupted_source_admits_nothing_through_the_seats_it_still_has() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0)];
    publish(&routes, &owner, &keys, &endpoint(EndpointType::Http));
    let source = routes.bind(identity(&owner), 1, EndpointReplies::Unanswered, &keys);
    let route = resolved(&routes, &keys[0]);
    let SeatAdmission::Through(borrowed) = route.seats()[0].borrow_for_handoff(EndpointType::Http)
    else {
        panic!("a running source takes the request");
    };

    source.interrupt();
    assert_eq!(found(&route.seats()[0], EndpointType::Http), Found::Ended);
    borrowed.lease.interrupted().await;
    routes.unbind(&source, &keys);
    assert_eq!(found(&route.seats()[0], EndpointType::Http), Found::Ended);
}
