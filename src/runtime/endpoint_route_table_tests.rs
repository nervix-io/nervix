//! Endpoint publication and intake lifetime regressions.
//!
//! Layer: test harness.
//! - **Owns.** The current route table's visible-route, held-hostname, unfinished-pass, seat and
//!   retained-intake contracts.
//! - **Depends on.** The production endpoint table and typed domain identities.
//! - **Must not know.** HTTP transport, decoding, or graph scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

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

fn ingestor(domain: &DomainName, name: &str) -> DomainNodeRef {
    DomainNodeRef::node_in(
        domain.clone(),
        ModelKind::Ingestor,
        IngestorName::parse(name).assured("the test uses a valid ingestor name"),
    )
}

fn identity(domain: &DomainName) -> DomainNodeRef {
    ingestor(domain, "source")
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

fn endpoint(endpoint_type: EndpointType) -> RoutedEndpoint {
    match endpoint_type {
        EndpointType::Http => RoutedEndpoint::Http,
        EndpointType::Websockets => RoutedEndpoint::Websockets {
            signaling_protocol: None,
        },
        EndpointType::Prometheus => {
            RoutedEndpoint::Prometheus(nervix_primitives::sync::StdArc::default())
        }
    }
}

/// A WebSocket endpoint that signals with `protocol`.
fn signaling_endpoint(protocol: InstalledSignalingProtocol) -> RoutedEndpoint {
    RoutedEndpoint::Websockets {
        signaling_protocol: Some(protocol),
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

/// What a domain declares: `endpoint` on each of `keys`.
fn declares_endpoint(endpoint: &RoutedEndpoint, keys: &[HttpRouteKey]) -> DomainRoutes {
    let mut definitions = HashMap::new();
    for key in keys {
        definitions.insert(key.clone(), endpoint.clone());
    }
    DomainRoutes {
        visibility: RouteVisibility::Published,
        definitions,
    }
}

/// What a domain declares: an endpoint of `endpoint_type` on each of `keys`.
fn declares(endpoint_type: EndpointType, keys: &[HttpRouteKey]) -> DomainRoutes {
    declares_endpoint(&endpoint(endpoint_type), keys)
}

/// What a domain that is stopping declares: an HTTP endpoint on each of `keys`.
fn withholds(keys: &[HttpRouteKey]) -> DomainRoutes {
    DomainRoutes {
        visibility: RouteVisibility::Withheld,
        ..declares(EndpointType::Http, keys)
    }
}

/// A revision of `domains` that holds no hostname.
fn revision<const N: usize>(domains: [(&DomainName, DomainRoutes); N]) -> RevisionRoutes {
    let mut revision = RevisionRoutes::default();
    for (domain, routes) in domains {
        revision.domains.insert(domain.clone(), routes);
    }
    revision
}

/// `revision`, which drops the ingestor `source` of `giver` and gives the hostname `host` to
/// `claimants`, each of which answers it through its ingestor `source`.
fn handing_over(
    mut revision: RevisionRoutes,
    host: String,
    giver: &DomainName,
    claimants: &[&DomainName],
) -> RevisionRoutes {
    let mut parties = BTreeSet::from([giver.clone()]);
    let mut awaited = BTreeSet::new();
    for claimant in claimants {
        parties.insert((*claimant).clone());
        awaited.insert(identity(claimant));
    }
    revision.held.insert(
        host,
        HeldHostname {
            parties,
            serving: BTreeSet::from([identity(giver)]),
            awaited,
        },
    );
    revision.released.insert(identity(giver));
    revision
}

/// `revision` as a pass leaves it that failed before the domains `behind` ran it, while each
/// hostname of `passing` passes between the domains beside it.
fn failed<const N: usize>(
    mut revision: RevisionRoutes,
    behind: &[&DomainName],
    passing: [(String, [&DomainName; 2]); N],
) -> RevisionRoutes {
    let mut unfinished = UnfinishedPass {
        behind: BTreeSet::new(),
        passing: BTreeMap::new(),
    };
    for domain in behind {
        unfinished.behind.insert((*domain).clone());
    }
    for (host, parties) in passing {
        unfinished
            .passing
            .insert(host, parties.map(DomainName::clone).into());
    }
    revision.unfinished = Some(unfinished);
    revision
}

/// Starts a source of `ingestor` that answers no frame.
fn start(
    routes: &EndpointIntakeRoutes<usize>,
    ingestor: DomainNodeRef,
    intake: usize,
    keys: &[HttpRouteKey],
) -> EndpointBinding<usize> {
    routes.bind(ingestor, intake, EndpointReplies::Unanswered, keys)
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

/// The intakes a new request finds on `key`, or none where the installed table has no route.
fn answers(routes: &EndpointIntakeRoutes<usize>, key: &HttpRouteKey) -> Option<Vec<usize>> {
    match routes.resolve(&key.host, &key.path) {
        EndpointResolution::Routed(route) => Some(intakes(&route)),
        EndpointResolution::Unrouted => None,
        EndpointResolution::Uninstalled => panic!("a revision installed the table"),
    }
}

#[test]
fn prometheus_routes_share_a_registry_only_with_their_endpoints_other_hostnames() {
    use nervix_models::{EndpointKind, EndpointName};

    use crate::{
        registry::PlannedEndpoint,
        runtime::{endpoint::EndpointRoute, signaling_protocols::DomainSignalingProtocols},
    };

    let plan = PlannedEndpoint {
        name: EndpointName::parse("orders").assured("a valid endpoint name"),
        path: key(0, 0).path,
        hostnames: vec![host(0), host(1)],
        kind: EndpointKind::Prometheus,
    };
    let protocols = DomainSignalingProtocols::default();
    let definition = EndpointRoute::declared(&plan, &protocols, None)
        .assured("the Prometheus route needs no signaling protocol");
    let first = key(0, 0);
    let alias = key(1, 0);
    let other = key(0, 1);
    let mut definitions: HashMap<_, _> = definition.published().collect();
    definitions.insert(other.clone(), endpoint(EndpointType::Prometheus));
    let declarations = DomainRoutes {
        visibility: RouteVisibility::Published,
        definitions,
    };
    let owner = domain(0);
    let routes = EndpointIntakeRoutes::default();
    routes.install_revision(&revision([(&owner, declarations)]));
    start(&routes, identity(&owner), 1, std::slice::from_ref(&first));

    let first = resolved(&routes, &first);
    let alias = resolved(&routes, &alias);
    let other = resolved(&routes, &other);
    assert!(first.seats().is_empty());
    let first = first
        .prometheus_registry()
        .assured("Prometheus has a registry");
    let alias = alias
        .prometheus_registry()
        .assured("its alias has a registry");
    let other = other
        .prometheus_registry()
        .assured("the second endpoint has a registry");
    let orders = prometheus::IntGauge::new("orders_current", "Orders waiting")
        .assured("the test metric has a valid name");
    first
        .register(Box::new(orders))
        .assured("a new registry accepts the metric");
    assert!(std::ptr::eq(first, alias));
    assert_eq!(alias.gather().len(), 1);
    assert!(other.gather().is_empty());
}

#[test]
fn resolved_routes_borrow_one_intake_allocation_until_unbind() {
    // An intake need not implement Clone. The table only shares its lifetime handle.
    struct Intake;
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0), key(1, 0)];
    routes.install_revision(&revision([(&owner, declares(EndpointType::Http, &keys))]));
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
    routes.unbind(&binding);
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

/// Replacing one domain's execution ends its sources, through the routes requests still hold too,
/// and leaves the routes of every other domain as they are.
#[test]
fn replacing_one_domain_keeps_other_domains_and_ends_retained_intakes() {
    let routes = EndpointIntakeRoutes::default();
    let first = domain(0);
    let second = domain(1);
    let first_keys = [key(0, 0)];
    let replaced = [key(0, 1)];
    let second_keys = [key(1, 0)];
    routes.install_revision(&revision([
        (&first, declares(EndpointType::Http, &first_keys)),
        (&second, declares(EndpointType::Websockets, &second_keys)),
    ]));
    let first_binding = start(&routes, identity(&first), 1, &first_keys);
    let second_binding = start(&routes, identity(&second), 2, &second_keys);
    let retained = resolved(&routes, &first_keys[0]);
    let other = resolved(&routes, &second_keys[0]);
    assert_eq!(intakes(&retained), vec![1]);
    assert_eq!(intakes(&other), vec![2]);

    // The first domain's execution is replaced, which ends its sources.
    routes.end_sources(&first);
    routes.install_revision(&revision([
        (&first, declares(EndpointType::Http, &replaced)),
        (&second, declares(EndpointType::Websockets, &second_keys)),
    ]));
    assert!(!first_binding.admits());
    assert!(intakes(&retained).is_empty());
    assert_eq!(answers(&routes, &first_keys[0]), None);
    assert_eq!(answers(&routes, &replaced[0]), Some(Vec::new()));
    assert_eq!(intakes(&other), vec![2]);
    assert_eq!(answers(&routes, &second_keys[0]), Some(vec![2]));

    // The second domain stops for good.
    routes.end_domain(&second);
    assert!(!second_binding.admits());
    assert!(intakes(&other).is_empty());
    routes.install_revision(&revision([(
        &first,
        declares(EndpointType::Http, &replaced),
    )]));
    assert_eq!(answers(&routes, &second_keys[0]), None);
    assert_eq!(
        resolved(&routes, &replaced[0]).endpoint_type(),
        EndpointType::Http
    );
}

/// A route belongs to one domain. Two domains declare one host and path only in state from before
/// a hostname belonged to one domain, and the first of them in name order keeps the route then,
/// whatever its transport; the other's ingestors reach none of it.
#[test]
fn two_domains_that_declare_one_route_leave_it_to_the_first_in_name_order() {
    let routes = EndpointIntakeRoutes::default();
    let first = domain(0);
    let second = domain(1);
    let keys = [key(0, 0)];
    routes.install_revision(&revision([
        (&second, declares(EndpointType::Websockets, &keys)),
        (&first, declares(EndpointType::Http, &keys)),
    ]));
    start(&routes, identity(&second), 2, &keys);
    start(&routes, identity(&first), 1, &keys);

    let route = resolved(&routes, &keys[0]);
    assert_eq!(route.endpoint_type(), EndpointType::Http);
    assert_eq!(intakes(&route), vec![1]);
    assert_eq!(
        routes.publishing_domains(),
        BTreeMap::from([(host(0), BTreeSet::from([first.clone()]))])
    );
    assert_eq!(
        routes.serving_ingestors(),
        BTreeMap::from([(host(0), BTreeSet::from([identity(&first)]))])
    );
}

/// A source reads only the routes its own domain publishes. The table keeps its seat on a route
/// another domain publishes, and puts it there once a publication gives the route to its domain.
#[test]
fn a_source_takes_no_seat_on_a_route_another_domain_publishes() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let reader = domain(1);
    let keys = [key(0, 0)];
    routes.install_revision(&revision([(&owner, declares(EndpointType::Http, &keys))]));
    let owned = start(&routes, identity(&owner), 1, &keys);
    let source = start(&routes, identity(&reader), 2, &keys);
    assert_eq!(answers(&routes, &keys[0]), Some(vec![1]));

    // The owner goes, and the route goes with it.
    routes.withdraw_domain(&owner);
    assert!(!owned.admits());
    assert_eq!(answers(&routes, &keys[0]), None);
    assert!(source.admits());

    routes.install_revision(&revision([(&reader, declares(EndpointType::Http, &keys))]));
    assert_eq!(answers(&routes, &keys[0]), Some(vec![2]));
}

/// A domain whose execution ended keeps its routes until the revision that drops them publishes
/// everything it changes. A request that arrives in between is refused for now, never told that the
/// route is gone while the hostname still has its other routes.
#[test]
fn the_routes_of_an_ended_domain_leave_with_the_revision_that_drops_them() {
    let routes = EndpointIntakeRoutes::default();
    let ended = domain(0);
    let next = domain(1);
    let shared = [key(0, 0)];
    routes.install_revision(&revision([(&ended, declares(EndpointType::Http, &shared))]));
    start(&routes, identity(&ended), 1, &shared);

    routes.end_domain(&ended);
    assert_eq!(answers(&routes, &shared[0]), Some(Vec::new()));

    routes.install_revision(&revision([(
        &next,
        declares(EndpointType::Http, &[key(0, 1)]),
    )]));
    assert_eq!(answers(&routes, &shared[0]), None);
    assert_eq!(answers(&routes, &key(0, 1)), Some(Vec::new()));
}

#[test]
fn unbinding_a_preceding_source_does_not_unbind_its_replacement() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0)];
    routes.install_revision(&revision([(&owner, declares(EndpointType::Http, &keys))]));
    let preceding = start(&routes, identity(&owner), 1, &keys);
    let retained = resolved(&routes, &keys[0]);
    let replacement = start(&routes, identity(&owner), 2, &keys);
    routes.unbind(&preceding);
    assert!(intakes(&retained).is_empty());
    assert!(replacement.admits());
    assert_eq!(answers(&routes, &keys[0]), Some(vec![2]));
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
    routes.install_revision(&revision([(&owner, declares(EndpointType::Http, &keys))]));
    routes.withdraw_domain(&owner);
    let binding = start(&routes, identity(&owner), 1, &keys);
    assert_eq!(answers(&routes, &keys[0]), None);
    routes.unbind(&binding);
}

/// An ingestor that reads an endpoint its domain declares only in a later revision answers there
/// from that revision on.
#[test]
fn a_source_answers_a_route_that_a_later_revision_declares() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0), key(0, 1)];
    routes.install_revision(&revision([(
        &owner,
        declares(EndpointType::Http, &keys[..1]),
    )]));
    start(&routes, identity(&owner), 1, &keys);
    assert_eq!(answers(&routes, &keys[1]), None);

    routes.install_revision(&revision([(&owner, declares(EndpointType::Http, &keys))]));
    assert_eq!(answers(&routes, &keys[1]), Some(vec![1]));
}

#[test]
fn a_missing_route_is_final_only_once_a_revision_installed_the_table() {
    let routes = EndpointIntakeRoutes::<usize>::default();
    let owner = domain(0);
    let published = key(0, 0);
    let missing = key(1, 1);
    let declared = || {
        revision([(
            &owner,
            declares(EndpointType::Http, std::slice::from_ref(&published)),
        )])
    };
    assert!(matches!(
        routes.resolve(&published.host, &published.path),
        EndpointResolution::Uninstalled
    ));
    routes.install_revision(&declared());
    assert!(matches!(
        routes.resolve(&published.host, &published.path),
        EndpointResolution::Routed(_)
    ));
    assert!(matches!(
        routes.resolve(&missing.host, &missing.path),
        EndpointResolution::Unrouted
    ));
    routes.withdraw_domain(&owner);
    assert!(matches!(
        routes.resolve(&published.host, &published.path),
        EndpointResolution::Unrouted
    ));
    routes.install_revision(&RevisionRoutes::default());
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
fn a_retained_route_keeps_its_signaling_allocation() {
    let protocol = signaling("handshake");
    let routes = EndpointIntakeRoutes::<usize>::default();
    let owner = domain(0);
    let keys = [key(0, 0)];
    routes.install_revision(&revision([(
        &owner,
        declares_endpoint(&signaling_endpoint(protocol.clone()), &keys),
    )]));
    let retained = resolved(&routes, &keys[0]);
    assert!(Arc::ptr_eq(
        retained
            .signaling_protocol()
            .assured("the declared endpoint has signaling"),
        protocol.compiled()
    ));
    routes.install_revision(&revision([(&owner, declares(EndpointType::Http, &keys))]));
    let current = resolved(&routes, &keys[0]);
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
fn a_stopping_domains_routes_are_withdrawn_while_its_sources_keep_their_seats() {
    let routes = EndpointIntakeRoutes::default();
    let stopping = domain(0);
    let running = domain(1);
    let stopping_keys = [key(0, 0), key(0, 1)];
    let running_keys = [key(1, 0)];
    let running_routes = || declares(EndpointType::Http, &running_keys);
    routes.install_revision(&revision([
        (&stopping, declares(EndpointType::Http, &stopping_keys)),
        (&running, running_routes()),
    ]));
    let stopping_binding = start(&routes, identity(&stopping), 1, &stopping_keys);
    let running_binding = start(&routes, identity(&running), 2, &running_keys);
    let retained = resolved(&routes, &stopping_keys[0]);

    routes.install_revision(&revision([
        (&stopping, withholds(&stopping_keys)),
        (&running, running_routes()),
    ]));

    // A request that arrives now finds no route of the stopping domain, and every route of the
    // running one.
    assert_eq!(answers(&routes, &stopping_keys[0]), None);
    assert_eq!(answers(&routes, &stopping_keys[1]), None);
    assert_eq!(answers(&routes, &running_keys[0]), Some(vec![2]));
    // The stopping domain's source keeps its seat for a request that already resolved it.
    assert!(stopping_binding.admits());
    assert_eq!(intakes(&retained), vec![1]);
    assert!(running_binding.admits());
}

#[test]
fn a_called_off_stop_publishes_its_routes_again_with_each_live_source_in_its_place() {
    let routes = EndpointIntakeRoutes::default();
    let stopping = domain(0);
    let keys = [key(0, 0)];
    let runs = || revision([(&stopping, declares(EndpointType::Http, &keys))]);
    routes.install_revision(&runs());
    let first = start(&routes, identity(&stopping), 1, &keys);
    let between = start(&routes, ingestor(&stopping, "between"), 2, &keys);
    let ending = start(&routes, ingestor(&stopping, "ending"), 3, &keys);
    routes.install_revision(&revision([(&stopping, withholds(&keys))]));
    routes.unbind(&ending);
    // A source of the stopping domain bound while its routes are withdrawn waits with them.
    let later = start(&routes, ingestor(&stopping, "later"), 4, &keys);
    assert_eq!(answers(&routes, &keys[0]), None);

    routes.install_revision(&runs());

    let restored = resolved(&routes, &keys[0]);
    assert_eq!(
        intakes(&restored),
        vec![1, 2, 4],
        "every live source returns in the order the table created its seat"
    );
    assert_eq!(
        restored.seats().len(),
        3,
        "a source that ended while withdrawn is never published again"
    );
    assert!(first.admits());
    assert!(between.admits());
    assert!(later.admits());
}

/// The revision that calls a stop off decides what the domain publishes again. Its routes from
/// before the stop come back only where that revision still declares them.
#[test]
fn a_called_off_stop_publishes_only_what_its_revision_declares() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let next = domain(1);
    let keys = [key(0, 0), key(1, 0)];
    routes.install_revision(&revision([(&owner, declares(EndpointType::Http, &keys))]));
    start(&routes, identity(&owner), 1, &keys);
    routes.install_revision(&revision([(&owner, withholds(&keys))]));

    // By then the domain dropped its endpoint on the first hostname, which another domain took.
    routes.install_revision(&revision([
        (&owner, declares(EndpointType::Http, &keys[1..])),
        (&next, declares(EndpointType::Http, &keys[..1])),
    ]));

    assert!(resolved(&routes, &keys[0]).seats().is_empty());
    assert_eq!(answers(&routes, &keys[1]), Some(vec![1]));
}

#[test]
fn the_teardown_of_a_stopped_domain_ends_the_sources_its_stop_withdrew() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0)];
    routes.install_revision(&revision([(&owner, declares(EndpointType::Http, &keys))]));
    let binding = start(&routes, identity(&owner), 1, &keys);
    routes.install_revision(&revision([(&owner, withholds(&keys))]));

    routes.end_domain(&owner);

    assert!(!binding.admits());
    routes.install_revision(&RevisionRoutes::default());
    assert_eq!(answers(&routes, &keys[0]), None);
}

#[test]
fn a_rebuild_while_stopping_keeps_its_routes_withdrawn_until_the_stop_is_called_off() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0)];
    routes.install_revision(&revision([(&owner, declares(EndpointType::Http, &keys))]));
    let binding = start(&routes, identity(&owner), 1, &keys);
    routes.install_revision(&revision([(&owner, withholds(&keys))]));

    // A rebuild replaces the execution, which ends its sources, while the domain goes on stopping.
    routes.end_sources(&owner);
    routes.install_revision(&revision([(&owner, withholds(&keys))]));
    assert!(!binding.admits());
    assert_eq!(answers(&routes, &keys[0]), None);

    routes.install_revision(&revision([(&owner, declares(EndpointType::Http, &keys))]));
    assert!(resolved(&routes, &keys[0]).seats().is_empty());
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
        let declared = || revision([(&owner, declares(client, &keys))]);
        routes.install_revision(&declared());
        let source = start(&routes, identity(&owner), 1, &keys);
        let opened = resolved(&routes, &keys[0]);

        routes.hand_over(&source, 2);
        assert!(!source.admits());
        let SeatAdmission::Through(kept) = opened.seats()[0].borrow_for_handoff(client) else {
            panic!("whoever holds the stopped source's route reaches its stand-in");
        };
        assert_eq!(kept.lease.intake(), &2);
        for key in &keys {
            assert_eq!(answers(&routes, key), Some(vec![2]));
        }

        // The domain's execution is replaced, which ends its sources and keeps its stand-ins.
        routes.end_sources(&owner);
        routes.install_revision(&declared());
        for key in &keys {
            assert_eq!(
                answers(&routes, key),
                Some(vec![2]),
                "the domain's next installation keeps the stand-in"
            );
        }

        let next = start(&routes, identity(&owner), 3, &keys);
        for key in &keys {
            assert_eq!(answers(&routes, key), Some(vec![3]));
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

        routes.unbind(&next);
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
    routes.install_revision(&revision([(&owner, declares(EndpointType::Http, &keys))]));
    let source = start(&routes, identity(&owner), 1, &keys);
    let retained = resolved(&routes, &keys[0]);
    routes.hand_over(&source, 2);

    routes.retire(&identity(&owner));
    for key in &keys {
        assert_eq!(answers(&routes, key), Some(Vec::new()));
    }
    assert_eq!(
        found(&retained.seats()[0], EndpointType::Http),
        Found::Ended
    );

    start(&routes, identity(&owner), 3, &keys);
    assert_eq!(answers(&routes, &keys[0]), Some(vec![3]));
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
    routes.install_revision(&revision([(&owner, declares(EndpointType::Http, &keys))]));
    let source = start(&routes, identity(&owner), 1, &keys);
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
    routes.unbind(&source);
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
    routes.install_revision(&revision([(
        &owner,
        declares(EndpointType::Websockets, &keys),
    )]));
    let stopping = start(&routes, identity(&owner), 1, &keys);
    let retained = resolved(&routes, &keys[0]);
    let next = start(&routes, identity(&owner), 2, &keys);

    routes.hand_over(&stopping, 3);
    assert_eq!(answers(&routes, &keys[0]), Some(vec![2]));
    assert_eq!(
        found(&retained.seats()[0], EndpointType::Http),
        Found::Intake(3)
    );
    assert_eq!(
        found(&retained.seats()[0], EndpointType::Websockets),
        Found::Reseated
    );
    routes.unbind(&next);
}

/// A source of a domain whose stop withdrew its routes hands over to a stand-in that waits with
/// them, and a called-off stop publishes the stand-in again. A connection that opened before the
/// stop goes on through it. An installation that no longer declares the stand-in's route ends it.
#[test]
fn a_stand_in_waits_with_withdrawn_routes_and_ends_with_its_route() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0)];
    routes.install_revision(&revision([(&owner, declares(EndpointType::Http, &keys))]));
    let source = start(&routes, identity(&owner), 1, &keys);
    let opened = resolved(&routes, &keys[0]);
    routes.install_revision(&revision([(&owner, withholds(&keys))]));

    routes.hand_over(&source, 2);
    assert_eq!(
        answers(&routes, &keys[0]),
        None,
        "the stopping domain's route stays withdrawn"
    );
    routes.install_revision(&revision([(&owner, declares(EndpointType::Http, &keys))]));
    assert_eq!(answers(&routes, &keys[0]), Some(vec![2]));
    assert_eq!(intakes(&opened), vec![2]);

    routes.install_revision(&revision([(
        &owner,
        declares(EndpointType::Http, &[key(1, 0)]),
    )]));
    assert!(
        intakes(&opened).is_empty(),
        "a stand-in whose route the domain no longer declares ends"
    );
}

/// An installation that no longer publishes one route of a stand-in ends the stand-in there, and
/// only there: the ingestor's other routes keep it for the next source.
#[test]
fn a_stand_in_ends_only_where_its_route_does() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0), key(1, 0)];
    let declared =
        |keys: &[HttpRouteKey]| revision([(&owner, declares(EndpointType::Websockets, keys))]);
    routes.install_revision(&declared(&keys));
    let source = start(&routes, identity(&owner), 1, &keys);
    let dropped = resolved(&routes, &keys[0]);
    let kept = resolved(&routes, &keys[1]);
    routes.hand_over(&source, 2);

    routes.install_revision(&declared(&keys[1..]));
    assert_eq!(
        found(&dropped.seats()[0], EndpointType::Websockets),
        Found::Ended
    );
    assert_eq!(intakes(&kept), vec![2]);
    start(&routes, identity(&owner), 3, &keys[1..]);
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
        routes.install_revision(&revision([(
            &owner,
            declares(EndpointType::Websockets, &keys),
        )]));
        let source = routes.bind(identity(&owner), 1, before, &keys);
        let opened = resolved(&routes, &keys[0]);
        routes.hand_over(&source, 2);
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
        assert_eq!(answers(&routes, &keys[0]), Some(vec![3]));
    }
}

/// The ingestor's next source can read other routes than the one before it. A connection to a route
/// it left goes on with the route's other ingestors, and a request already on its way there still
/// reaches the ingestor's quiesce.
#[test]
fn a_source_that_reads_other_routes_leaves_its_former_ones() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0), key(1, 0)];
    routes.install_revision(&revision([(
        &owner,
        declares(EndpointType::Websockets, &keys),
    )]));
    let source = start(&routes, identity(&owner), 1, &keys[..1]);
    start(&routes, ingestor(&owner, "staying"), 10, &keys[..1]);
    let opened = resolved(&routes, &keys[0]);
    assert_eq!(intakes(&opened), vec![1, 10]);
    routes.hand_over(&source, 2);

    start(&routes, identity(&owner), 3, &keys[1..]);
    assert_eq!(intakes(&opened), vec![10]);
    assert_eq!(
        found(&opened.seats()[0], EndpointType::Http),
        Found::Intake(2)
    );
    assert_eq!(answers(&routes, &keys[0]), Some(vec![10]));
    assert_eq!(answers(&routes, &keys[1]), Some(vec![3]));
}

/// A connection signaled with the protocol its route had when it opened. The domain's next execution
/// compiles its protocols anew, and one whose plan is the same is still that protocol; another
/// protocol gives the stand-in another seat, so the connection has to be opened again.
#[test]
fn a_connection_goes_on_only_behind_the_signaling_protocol_it_opened_with() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0)];
    let signals_with = |protocol: &str| {
        let endpoint = signaling_endpoint(signaling(protocol));
        revision([(&owner, declares_endpoint(&endpoint, &keys))])
    };
    routes.install_revision(&signals_with("handshake"));
    let source = routes.bind(identity(&owner), 1, EndpointReplies::Acknowledged, &keys);
    let opened = resolved(&routes, &keys[0]);
    routes.hand_over(&source, 2);

    routes.install_revision(&signals_with("handshake"));
    assert_eq!(intakes(&opened), vec![2]);

    routes.install_revision(&signals_with("other"));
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

/// A stop that is called off with another signaling protocol on the route brings its connections
/// back to an address that signals otherwise, so they have to be opened again. The stop itself
/// changes nothing for them.
#[test]
fn a_called_off_stop_keeps_the_connections_whose_route_signals_as_before() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0)];
    let signals_with = |protocol: &str, visibility| {
        let endpoint = signaling_endpoint(signaling(protocol));
        let declared = DomainRoutes {
            visibility,
            ..declares_endpoint(&endpoint, &keys)
        };
        revision([(&owner, declared)])
    };
    routes.install_revision(&signals_with("handshake", RouteVisibility::Published));
    start(&routes, identity(&owner), 1, &keys);
    let opened = resolved(&routes, &keys[0]);

    routes.install_revision(&signals_with("handshake", RouteVisibility::Withheld));
    assert_eq!(intakes(&opened), vec![1]);
    routes.install_revision(&signals_with("handshake", RouteVisibility::Published));
    assert_eq!(intakes(&opened), vec![1]);

    routes.install_revision(&signals_with("other", RouteVisibility::Withheld));
    assert_eq!(intakes(&opened), vec![1]);
    routes.install_revision(&signals_with("other", RouteVisibility::Published));
    assert_eq!(
        found(&opened.seats()[0], EndpointType::Websockets),
        Found::Reseated
    );
    assert_eq!(answers(&routes, &keys[0]), Some(vec![1]));
}

/// An ingestor that ended takes no part in what a client is told, and the ones left decide it. A
/// connection goes on with them while one still answers its frames, and has to open again once the
/// last one that did has ended. A request needs no more than the ingestors left.
#[test]
fn a_connection_goes_on_without_an_ended_ingestor_while_another_answers_its_frames() {
    for client in [EndpointType::Http, EndpointType::Websockets] {
        let routes = EndpointIntakeRoutes::default();
        let keys = [key(0, 0)];
        let owner = domain(0);
        routes.install_revision(&revision([(&owner, declares(client, &keys))]));
        let answers = EndpointReplies::Acknowledged;
        start(&routes, ingestor(&owner, "quiet"), 1, &keys);
        let answering = routes.bind(ingestor(&owner, "answering"), 2, answers, &keys);
        let other = routes.bind(ingestor(&owner, "other"), 3, answers, &keys);
        let opened = resolved(&routes, &keys[0]);
        assert_eq!(borrowed(&opened), vec![1, 2, 3]);

        routes.unbind(&other);
        assert_eq!(borrowed(&opened), vec![1, 2], "one ingestor still answers");

        routes.unbind(&answering);
        let left = match client {
            EndpointType::Http => vec![1],
            EndpointType::Websockets | EndpointType::Prometheus => Vec::new(),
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
    routes.install_revision(&revision([(&owner, declares(EndpointType::Http, &keys))]));
    let source = start(&routes, identity(&owner), 1, &keys);
    let route = resolved(&routes, &keys[0]);
    let SeatAdmission::Through(borrowed) = route.seats()[0].borrow_for_handoff(EndpointType::Http)
    else {
        panic!("a running source takes the request");
    };

    source.interrupt();
    assert_eq!(found(&route.seats()[0], EndpointType::Http), Found::Ended);
    borrowed.lease.interrupted().await;
    routes.unbind(&source);
    assert_eq!(found(&route.seats()[0], EndpointType::Http), Found::Ended);
}

/// The previous owner answers its whole route set, and nothing of the next owner shows, until each
/// of its ingestors has a source. Then the hostname switches to the next owner's whole set.
#[test]
fn a_held_hostname_switches_whole_once_every_next_owner_answers() {
    let routes = EndpointIntakeRoutes::default();
    let giver = domain(0);
    let claimant = domain(1);
    let first = identity(&claimant);
    let second = ingestor(&claimant, "second");
    let shared = key(0, 0);
    let given = key(0, 1);
    let claimed = key(0, 2);
    let previous = [shared.clone(), given.clone()];
    let by_first = [shared.clone(), claimed.clone()];
    let by_second = [claimed.clone()];
    routes.install_revision(&revision([(
        &giver,
        declares(EndpointType::Websockets, &previous),
    )]));
    let source = start(&routes, identity(&giver), 1, &previous);
    let retained = routes
        .resolve(&shared.host, &shared.path)
        .into_route()
        .assured("the previous owner publishes the route");

    let mut next = handing_over(
        revision([(&claimant, declares(EndpointType::Http, &by_first))]),
        host(0),
        &giver,
        &[&claimant],
    );
    next.held
        .get_mut(&host(0))
        .assured("the revision holds the hostname")
        .awaited
        .insert(second.clone());
    routes.install_revision(&next);
    let answers_as_before = || {
        assert_eq!(answers(&routes, &shared), Some(vec![1]));
        assert_eq!(answers(&routes, &given), Some(vec![1]));
        assert_eq!(answers(&routes, &claimed), None);
        assert_eq!(
            routes
                .resolve(&shared.host, &shared.path)
                .into_route()
                .assured("the previous owner's route stays")
                .endpoint_type(),
            EndpointType::Websockets
        );
        assert_eq!(routes.held_hosts(), BTreeSet::from([host(0)]));
    };
    answers_as_before();
    assert_eq!(
        routes.awaited_ingestors(),
        BTreeSet::from([first.clone(), second.clone()])
    );
    assert!(routes.switch().is_empty());

    start(&routes, first, 2, &by_first);
    assert!(
        routes.switch().is_empty(),
        "one of the next owner's ingestors still answers nothing"
    );
    answers_as_before();

    start(&routes, second, 3, &by_second);
    answers_as_before();
    assert_eq!(routes.switch(), BTreeSet::from([host(0)]));

    assert_eq!(answers(&routes, &shared), Some(vec![2]));
    assert_eq!(answers(&routes, &given), None);
    assert_eq!(answers(&routes, &claimed), Some(vec![2, 3]));
    assert!(routes.held_hosts().is_empty());
    assert!(routes.awaited_ingestors().is_empty());
    assert_eq!(
        intakes(&retained),
        vec![1],
        "a request that resolved the route before the switch keeps the intake it found"
    );
    assert!(source.admits());
    routes.unbind(&source);
    assert!(intakes(&retained).is_empty());
}

/// A source of the next owner on a path the previous owner answers reaches it only with the rest
/// of the hostname.
#[test]
fn a_next_owners_source_stays_off_the_route_it_takes_until_the_switch() {
    let routes = EndpointIntakeRoutes::default();
    let giver = domain(0);
    let claimant = domain(1);
    let shared = [key(0, 0)];
    routes.install_revision(&revision([(&giver, declares(EndpointType::Http, &shared))]));
    start(&routes, identity(&giver), 1, &shared);
    routes.install_revision(&handing_over(
        revision([(&claimant, declares(EndpointType::Http, &shared))]),
        host(0),
        &giver,
        &[&claimant],
    ));

    start(&routes, identity(&claimant), 2, &shared);
    assert_eq!(answers(&routes, &shared[0]), Some(vec![1]));

    routes.switch();
    assert_eq!(answers(&routes, &shared[0]), Some(vec![2]));
}

/// An ingestor that the revision dropped goes on for the hostname that waits, and for no other.
#[test]
fn a_released_ingestor_answers_only_the_hostname_that_waits() {
    let routes = EndpointIntakeRoutes::default();
    let giver = domain(0);
    let claimant = domain(1);
    let waiting = key(0, 0);
    let dropped = key(1, 0);
    let staying = key(2, 0);
    let all = [waiting.clone(), dropped.clone(), staying.clone()];
    routes.install_revision(&revision([(&giver, declares(EndpointType::Http, &all))]));
    start(&routes, identity(&giver), 1, &all);

    routes.install_revision(&handing_over(
        revision([
            // The domain keeps the endpoint of one more hostname, without its ingestor.
            (
                &giver,
                declares(EndpointType::Http, std::slice::from_ref(&staying)),
            ),
            (
                &claimant,
                declares(EndpointType::Http, std::slice::from_ref(&waiting)),
            ),
        ]),
        host(0),
        &giver,
        &[&claimant],
    ));

    assert_eq!(answers(&routes, &waiting), Some(vec![1]));
    assert_eq!(answers(&routes, &dropped), None);
    assert_eq!(answers(&routes, &staying), Some(Vec::new()));
}

/// Two hostnames that wait for different owners switch apart.
#[test]
fn each_held_hostname_switches_when_its_own_next_owner_answers() {
    let routes = EndpointIntakeRoutes::default();
    let giver = domain(0);
    let first = domain(1);
    let second = domain(2);
    let keys = [key(0, 0), key(1, 0)];
    routes.install_revision(&revision([(&giver, declares(EndpointType::Http, &keys))]));
    start(&routes, identity(&giver), 1, &keys);
    let next = revision([
        (&first, declares(EndpointType::Http, &keys[..1])),
        (&second, declares(EndpointType::Http, &keys[1..])),
    ]);
    let next = handing_over(next, host(0), &giver, &[&first]);
    routes.install_revision(&handing_over(next, host(1), &giver, &[&second]));

    start(&routes, identity(&second), 2, &keys[1..]);
    assert_eq!(routes.switch(), BTreeSet::from([host(1)]));
    assert_eq!(answers(&routes, &keys[0]), Some(vec![1]));
    assert_eq!(answers(&routes, &keys[1]), Some(vec![2]));
    assert_eq!(routes.held_hosts(), BTreeSet::from([host(0)]));

    start(&routes, identity(&first), 3, &keys[..1]);
    assert_eq!(routes.switch(), BTreeSet::from([host(0)]));
    assert_eq!(answers(&routes, &keys[0]), Some(vec![3]));
}

/// A revision that arrives while a hostname waits decides anew what the hostname switches to. The
/// previous owner answers throughout.
#[test]
fn a_newer_revision_decides_what_a_held_hostname_switches_to() {
    let routes = EndpointIntakeRoutes::default();
    let giver = domain(0);
    let overtaken = domain(1);
    let claimant = domain(2);
    let keys = [key(0, 0)];
    let claimed_by = |next: &DomainName| {
        handing_over(
            revision([(next, declares(EndpointType::Http, &keys))]),
            host(0),
            &giver,
            &[next],
        )
    };
    routes.install_revision(&revision([(&giver, declares(EndpointType::Http, &keys))]));
    start(&routes, identity(&giver), 1, &keys);
    routes.install_revision(&claimed_by(&overtaken));
    routes.install_revision(&claimed_by(&claimant));
    assert_eq!(answers(&routes, &keys[0]), Some(vec![1]));

    // A source of the domain that the newer revision left without the hostname switches nothing.
    start(&routes, identity(&overtaken), 2, &keys);
    assert!(routes.switch().is_empty());
    start(&routes, identity(&claimant), 3, &keys);
    routes.switch();
    assert_eq!(answers(&routes, &keys[0]), Some(vec![3]));
}

/// Once a newer revision leaves the hostname without a next owner, nothing holds it any more.
#[test]
fn a_newer_revision_without_a_next_owner_releases_a_held_hostname() {
    let routes = EndpointIntakeRoutes::default();
    let giver = domain(0);
    let claimant = domain(1);
    let keys = [key(0, 0)];
    routes.install_revision(&revision([(&giver, declares(EndpointType::Http, &keys))]));
    start(&routes, identity(&giver), 1, &keys);
    routes.install_revision(&handing_over(
        revision([(&claimant, declares(EndpointType::Http, &keys))]),
        host(0),
        &giver,
        &[&claimant],
    ));

    routes.install_revision(&RevisionRoutes::default());

    assert_eq!(answers(&routes, &keys[0]), None);
    assert!(routes.held_hosts().is_empty());
}

/// A next owner whose execution failed on this node is no longer among what the hostname switches
/// to, and the hostname waits on.
#[test]
fn withdrawing_a_next_owner_keeps_the_hostname_waiting() {
    let routes = EndpointIntakeRoutes::default();
    let giver = domain(0);
    let claimant = domain(1);
    let keys = [key(0, 0)];
    routes.install_revision(&revision([(&giver, declares(EndpointType::Http, &keys))]));
    start(&routes, identity(&giver), 1, &keys);
    routes.install_revision(&handing_over(
        revision([(&claimant, declares(EndpointType::Http, &keys))]),
        host(0),
        &giver,
        &[&claimant],
    ));
    let source = start(&routes, identity(&claimant), 2, &keys);

    routes.withdraw_domain(&claimant);

    assert!(!source.admits());
    assert!(routes.switch().is_empty());
    assert_eq!(answers(&routes, &keys[0]), Some(vec![1]));
}

/// A previous owner whose ingestor starts again while its hostname waits answers through the new
/// source, and through a stand-in in between.
#[test]
fn a_previous_owner_that_starts_again_goes_on_answering_a_held_hostname() {
    let routes = EndpointIntakeRoutes::default();
    let giver = domain(0);
    let claimant = domain(1);
    let keys = [key(0, 0)];
    let earlier = ingestor(&giver, "earlier");
    routes.install_revision(&revision([(&giver, declares(EndpointType::Http, &keys))]));
    let other = start(&routes, earlier.clone(), 1, &keys);
    let source = start(&routes, identity(&giver), 2, &keys);
    let mut held = handing_over(
        revision([(&claimant, declares(EndpointType::Http, &keys))]),
        host(0),
        &giver,
        &[&claimant],
    );
    held.held
        .get_mut(&host(0))
        .assured("the revision holds the hostname")
        .serving
        .insert(earlier.clone());
    held.released.insert(earlier.clone());
    routes.install_revision(&held);

    routes.hand_over(&source, 3);
    routes.hand_over(&other, 4);
    assert_eq!(
        answers(&routes, &keys[0]),
        Some(vec![4, 3]),
        "each ingestor keeps its place"
    );
    start(&routes, identity(&giver), 5, &keys);
    start(&routes, earlier, 6, &keys);
    assert_eq!(answers(&routes, &keys[0]), Some(vec![6, 5]));

    start(&routes, identity(&claimant), 7, &keys);
    routes.switch();
    assert_eq!(answers(&routes, &keys[0]), Some(vec![7]));
}

/// A domain that the pass brought to the revision answers as the revision says. One that is behind
/// goes on with the routes it has, whatever its execution declares by now, through each of its
/// ingestors that starts meanwhile too.
#[test]
fn a_failed_pass_changes_only_the_routes_of_the_domains_it_reached() {
    let routes = EndpointIntakeRoutes::default();
    let reached = domain(0);
    let behind = domain(1);
    let [dropped, created] = [key(0, 0), key(0, 1)];
    let [staying, later] = [key(1, 0), key(1, 1)];
    let declaring = |by_reached: &HttpRouteKey, by_behind: &HttpRouteKey| {
        revision([
            (
                &reached,
                declares(EndpointType::Http, std::slice::from_ref(by_reached)),
            ),
            (
                &behind,
                declares(EndpointType::Http, std::slice::from_ref(by_behind)),
            ),
        ])
    };
    routes.install_revision(&declaring(&dropped, &staying));
    start(
        &routes,
        identity(&reached),
        1,
        &[dropped.clone(), created.clone()],
    );
    let source = start(
        &routes,
        identity(&behind),
        2,
        &[staying.clone(), later.clone()],
    );

    routes.install_revision(&failed(declaring(&created, &later), &[&behind], []));

    assert_eq!(answers(&routes, &dropped), None);
    assert_eq!(answers(&routes, &created), Some(vec![1]));
    assert_eq!(answers(&routes, &staying), Some(vec![2]));
    assert_eq!(answers(&routes, &later), None);
    assert!(routes.held_hosts().is_empty());
    assert_eq!(
        routes.publishing_domains(),
        BTreeMap::from([
            (host(0), BTreeSet::from([reached.clone()])),
            (host(1), BTreeSet::from([behind.clone()])),
        ])
    );
    routes.unbind(&source);
    start(
        &routes,
        ingestor(&behind, "other"),
        3,
        std::slice::from_ref(&staying),
    );
    assert_eq!(answers(&routes, &staying), Some(vec![3]));
}

/// A hostname that passes between two domains of which one is behind keeps its whole set, whichever
/// of them it is and whatever already runs in the other. The pass that succeeds brings the whole
/// next set.
#[test]
fn a_hostname_that_passes_in_a_failed_pass_waits_for_the_one_that_succeeds() {
    let giver = domain(0);
    let claimant = domain(1);
    let [shared, given, claimed] = [key(0, 0), key(0, 1), key(0, 2)];
    let previous = [shared.clone(), given.clone()];
    let next = [shared.clone(), claimed.clone()];
    for behind in [&giver, &claimant] {
        let routes = EndpointIntakeRoutes::default();
        routes.install_revision(&revision([(
            &giver,
            declares(EndpointType::Http, &previous),
        )]));
        start(&routes, identity(&giver), 1, &previous);

        let desired = || revision([(&claimant, declares(EndpointType::Http, &next))]);
        let passing = [(host(0), [&giver, &claimant])];
        routes.install_revision(&failed(desired(), &[behind], passing));
        start(&routes, identity(&claimant), 2, &next);
        assert!(routes.awaited_ingestors().is_empty());
        assert!(routes.switch().is_empty());
        assert_eq!(routes.held_hosts(), BTreeSet::from([host(0)]));
        assert_eq!(answers(&routes, &shared), Some(vec![1]));
        assert_eq!(answers(&routes, &given), Some(vec![1]));
        assert_eq!(answers(&routes, &claimed), None);

        routes.install_revision(&desired());
        assert!(routes.held_hosts().is_empty());
        assert_eq!(answers(&routes, &shared), Some(vec![2]));
        assert_eq!(answers(&routes, &given), None);
        assert_eq!(answers(&routes, &claimed), Some(vec![2]));
    }
}

/// A pass that failed prepares no hostname, although the next owner of a planned one answers. The
/// pass that succeeds does.
#[test]
fn a_held_hostname_switches_only_after_a_pass_that_succeeds() {
    let routes = EndpointIntakeRoutes::default();
    let giver = domain(0);
    let claimant = domain(1);
    let behind = domain(2);
    let keys = [key(0, 0)];
    routes.install_revision(&revision([(&giver, declares(EndpointType::Http, &keys))]));
    start(&routes, identity(&giver), 1, &keys);
    let desired = || {
        handing_over(
            revision([(&claimant, declares(EndpointType::Http, &keys))]),
            host(0),
            &giver,
            &[&claimant],
        )
    };

    routes.install_revision(&failed(desired(), &[&behind], []));
    start(&routes, identity(&claimant), 2, &keys);
    assert!(routes.awaited_ingestors().is_empty());
    assert!(routes.switch().is_empty());
    assert_eq!(routes.held_hosts(), BTreeSet::from([host(0)]));
    assert_eq!(answers(&routes, &keys[0]), Some(vec![1]));

    routes.install_revision(&desired());
    assert_eq!(
        routes.awaited_ingestors(),
        BTreeSet::from([identity(&claimant)])
    );
    assert_eq!(answers(&routes, &keys[0]), Some(vec![1]));
    assert_eq!(routes.switch(), BTreeSet::from([host(0)]));
    assert_eq!(answers(&routes, &keys[0]), Some(vec![2]));
}

/// An ingestor that runs on only for a hostname its domain gave up answers no other route of the
/// domain, also once a later pass fails before it reaches the domain.
#[test]
fn a_failed_pass_brings_no_released_ingestor_back_to_a_route() {
    let routes = EndpointIntakeRoutes::default();
    let giver = domain(0);
    let claimant = domain(1);
    let waiting = key(0, 0);
    let staying = key(1, 0);
    let all = [waiting.clone(), staying.clone()];
    routes.install_revision(&revision([(&giver, declares(EndpointType::Http, &all))]));
    start(&routes, identity(&giver), 1, &all);
    let desired = || {
        handing_over(
            revision([
                (
                    &giver,
                    declares(EndpointType::Http, std::slice::from_ref(&staying)),
                ),
                (
                    &claimant,
                    declares(EndpointType::Http, std::slice::from_ref(&waiting)),
                ),
            ]),
            host(0),
            &giver,
            &[&claimant],
        )
    };
    routes.install_revision(&desired());

    let mut later = failed(desired(), &[&giver], []);
    later.released.clear();
    routes.install_revision(&later);

    assert_eq!(answers(&routes, &waiting), Some(vec![1]));
    assert_eq!(answers(&routes, &staying), Some(Vec::new()));
}

/// Until every domain ran a revision, a route that no domain declares may still be one that a
/// domain behind brings. A later pass that fails makes nothing uncertain that was final.
#[test]
fn a_missing_route_becomes_final_with_the_first_pass_that_succeeds() {
    let routes = EndpointIntakeRoutes::<usize>::default();
    let reached = domain(0);
    let behind = domain(1);
    let keys = [key(0, 0)];
    let missing = key(1, 0);
    let declared = || revision([(&reached, declares(EndpointType::Http, &keys))]);
    let resolve = |key: &HttpRouteKey| routes.resolve(&key.host, &key.path);

    routes.install_revision(&failed(declared(), &[&behind], []));
    assert!(matches!(resolve(&keys[0]), EndpointResolution::Routed(_)));
    assert!(matches!(resolve(&missing), EndpointResolution::Uninstalled));

    routes.install_revision(&declared());
    assert!(matches!(resolve(&missing), EndpointResolution::Unrouted));
    routes.install_revision(&failed(declared(), &[&behind], []));
    assert!(matches!(resolve(&missing), EndpointResolution::Unrouted));
}

#[test]
fn serving_ingestors_are_those_a_request_reaches_through_a_source() {
    let routes = EndpointIntakeRoutes::default();
    let first = domain(0);
    let second = domain(1);
    let keys = [key(0, 0), key(1, 0)];
    routes.install_revision(&revision([
        (&first, declares(EndpointType::Http, &keys)),
        (&second, declares(EndpointType::Http, &[key(2, 0)])),
    ]));
    let source = start(&routes, identity(&first), 1, &keys);
    let undeclared = start(&routes, identity(&second), 2, &keys[1..]);
    assert_eq!(
        routes.serving_ingestors(),
        BTreeMap::from([
            (host(0), BTreeSet::from([identity(&first)])),
            (host(1), BTreeSet::from([identity(&first)])),
        ]),
        "the second domain's source reads a route that the first domain publishes"
    );

    routes.unbind(&undeclared);
    routes.hand_over(&source, 3);
    assert!(
        routes.serving_ingestors().is_empty(),
        "a stand-in answers for an ingestor that has no source"
    );
}

/// A connection that opened on a hostname's previous owner goes on with it after the hostname
/// switched, for as long as that owner's ingestor runs. Then it has to be opened again, and its
/// client finds the next owner.
#[test]
fn a_connection_stays_with_the_previous_owner_until_its_ingestor_ends() {
    let routes = EndpointIntakeRoutes::default();
    let giver = domain(0);
    let claimant = domain(1);
    let keys = [key(0, 0)];
    let declared = || declares(EndpointType::Websockets, &keys);
    routes.install_revision(&revision([(&giver, declared())]));
    let source = start(&routes, identity(&giver), 1, &keys);
    let opened = resolved(&routes, &keys[0]);
    routes.install_revision(&handing_over(
        revision([(&claimant, declared())]),
        host(0),
        &giver,
        &[&claimant],
    ));
    assert_eq!(borrowed(&opened), vec![1]);

    start(&routes, identity(&claimant), 2, &keys);
    assert_eq!(routes.switch(), BTreeSet::from([host(0)]));
    assert_eq!(borrowed(&opened), vec![1]);

    routes.retire(&identity(&giver));
    assert!(!source.admits());
    assert!(borrowed(&opened).is_empty());
    assert_eq!(answers(&routes, &keys[0]), Some(vec![2]));
}

/// A hostname that waits keeps the previous owner's endpoint, of another transport than the one it
/// switches to. A connection that opened on it goes on with the previous owner until that owner's
/// ingestor ends, and a new client finds the next owner's endpoint once the hostname switched.
#[test]
fn a_hostname_that_switches_to_another_transport_keeps_what_opened_before_with_its_owner() {
    let routes = EndpointIntakeRoutes::default();
    let giver = domain(0);
    let claimant = domain(1);
    let shared = [key(0, 0)];
    let all = [key(0, 0), key(0, 1)];
    routes.install_revision(&revision([(
        &giver,
        declares(EndpointType::Websockets, &shared),
    )]));
    start(&routes, identity(&giver), 1, &shared);
    let opened = resolved(&routes, &shared[0]);

    routes.install_revision(&handing_over(
        revision([(&claimant, declares(EndpointType::Http, &all))]),
        host(0),
        &giver,
        &[&claimant],
    ));
    start(&routes, identity(&claimant), 2, &all);
    assert_eq!(borrowed(&opened), vec![1]);
    assert_eq!(
        resolved(&routes, &shared[0]).endpoint_type(),
        EndpointType::Websockets
    );

    assert_eq!(routes.switch(), BTreeSet::from([host(0)]));
    let current = resolved(&routes, &shared[0]);
    assert_eq!(current.endpoint_type(), EndpointType::Http);
    assert_eq!(borrowed(&current), vec![2]);
    assert_eq!(
        found(&opened.seats()[0], EndpointType::Websockets),
        Found::Intake(1)
    );

    routes.retire(&identity(&giver));
    assert_eq!(
        found(&opened.seats()[0], EndpointType::Websockets),
        Found::Ended
    );
    assert_eq!(borrowed(&current), vec![2]);
}
