//! Endpoint publication and intake lifetime regressions.
//!
//! Layer: test harness.
//! - **Owns.** The current route table's visible-route, held-hostname, unfinished-pass and
//!   retained-intake contracts.
//! - **Depends on.** The production endpoint table and typed domain identities.
//! - **Must not know.** HTTP transport, decoding, or graph scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector_websockets::{SignalingPlan, SignalingWire};
use nervix_jaq::JaqNativeFormat;
use nervix_models::{IngestorName, ModelKind, SignalingProtocolName};
use nervix_primitives::sync::Arc;

use super::*;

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
    let kind = match endpoint_type {
        EndpointType::Http => nervix_models::EndpointKind::Http,
        EndpointType::Websockets => nervix_models::EndpointKind::Websockets {
            signaling_protocol: None,
        },
    };
    RoutedEndpoint { kind }
}

/// What a domain declares: an endpoint of `endpoint_type` on each of `keys`.
fn declares(endpoint_type: EndpointType, keys: &[HttpRouteKey]) -> DomainRoutes {
    let mut definitions = HashMap::new();
    for key in keys {
        definitions.insert(key.clone(), endpoint(endpoint_type));
    }
    DomainRoutes {
        visibility: RouteVisibility::Published,
        definitions,
    }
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

/// The intakes a route admits a request to now.
fn intakes(route: &EndpointIntakeRoute<usize>) -> Vec<usize> {
    route
        .bindings()
        .iter()
        .filter_map(|binding| binding.intake().as_deref().copied())
        .collect()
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
fn resolved_routes_borrow_one_intake_allocation_until_unbind() {
    // An intake need not implement Clone. The table only shares its lifetime handle.
    struct Intake;
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0), key(1, 0)];
    routes.install_revision(&revision([(&owner, declares(EndpointType::Http, &keys))]));
    let binding = routes.bind(identity(&owner), Intake, &keys);
    let resolved = routes
        .resolve("host0.example.com", "/path0")
        .into_route()
        .assured("the route is installed");
    let lease = binding.intake();
    let intake = lease.as_deref().assured("the source is bound");
    for _ in 0..20 {
        let repeated = routes
            .resolve("host0.example.com:8080", "/path0")
            .into_route()
            .assured("the same route is installed");
        assert!(Arc::ptr_eq(&resolved, &repeated));
        assert!(std::ptr::eq(
            intake,
            repeated.bindings()[0]
                .intake()
                .as_deref()
                .assured("the source is bound")
        ));
    }
    routes.unbind(&binding);
    assert!(binding.intake().is_none());
    assert!(resolved.bindings()[0].intake().is_none());
    let current = routes
        .resolve("host1.example.com", "/path0")
        .into_route()
        .assured("the configured route remains installed");
    assert!(current.bindings().is_empty());
}

#[test]
fn replacing_one_domain_keeps_other_domains_and_ends_retained_intakes() {
    let routes = EndpointIntakeRoutes::default();
    let first = domain(0);
    let second = domain(1);
    let shared = [key(0, 0)];
    let own = [key(1, 1)];
    routes.install_revision(&revision([
        (&first, declares(EndpointType::Http, &shared)),
        (&second, declares(EndpointType::Websockets, &shared)),
    ]));
    let first_binding = routes.bind(identity(&first), 1, &shared);
    let second_binding = routes.bind(identity(&second), 2, &shared);
    let retained = routes
        .resolve("host0.example.com", "/path0")
        .into_route()
        .assured("both domains publish the route");
    assert_eq!(retained.endpoint_type(), EndpointType::Websockets);
    assert_eq!(intakes(&retained), vec![1, 2]);

    // The first domain's execution is replaced, which ends its sources.
    routes.end_sources(&first);
    routes.install_revision(&revision([
        (&first, declares(EndpointType::Http, &own)),
        (&second, declares(EndpointType::Websockets, &shared)),
    ]));
    assert!(first_binding.intake().is_none());
    assert_eq!(intakes(&retained), vec![2]);
    assert_eq!(answers(&routes, &shared[0]), Some(vec![2]));

    // The second domain stops for good.
    routes.end_domain(&second);
    assert!(second_binding.intake().is_none());
    routes.install_revision(&revision([(&first, declares(EndpointType::Http, &own))]));
    assert_eq!(answers(&routes, &shared[0]), None);
    assert_eq!(
        routes
            .resolve("host1.example.com", "/path1")
            .into_route()
            .assured("the first domain's new route is installed")
            .endpoint_type(),
        EndpointType::Http
    );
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
    routes.bind(identity(&ended), 1, &shared);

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
    let preceding = routes.bind(identity(&owner), 1, &keys);
    let retained = routes
        .resolve("host0.example.com", "/path0")
        .into_route()
        .assured("the preceding route is installed");
    let replacement = routes.bind(identity(&owner), 2, &keys);
    routes.unbind(&preceding);
    assert!(intakes(&retained).is_empty());
    assert_eq!(replacement.intake().as_deref(), Some(&2));
    assert_eq!(answers(&routes, &keys[0]), Some(vec![2]));
    routes.clear();
    assert!(replacement.intake().is_none());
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
    let binding = routes.bind(identity(&owner), 1, &keys);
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
    routes.bind(identity(&owner), 1, &keys);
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
fn a_retained_route_keeps_its_selected_signaling_allocation() {
    let protocol = Arc::new(
        CompiledSignalingProtocol::compile(SignalingPlan {
            protocol: SignalingProtocolName::parse("handshake")
                .assured("the test uses a valid protocol name"),
            wire: SignalingWire::Native(JaqNativeFormat::Json),
            accept_data: true,
            steps: Vec::new(),
            fail_matchers: Vec::new(),
            timeout: std::time::Duration::from_secs(5),
        })
        .assured("an empty native signaling protocol compiles"),
    );
    let routes = EndpointIntakeRoutes::<usize>::default();
    let first = domain(0);
    let second = domain(1);
    let key = key(0, 0);
    let with_signaling = DomainRoutes {
        visibility: RouteVisibility::Published,
        definitions: HashMap::from_iter([(
            key.clone(),
            RoutedEndpoint {
                kind: nervix_models::EndpointKind::Websockets {
                    signaling_protocol: Some(protocol.clone()),
                },
            },
        )]),
    };
    let plain = || declares(EndpointType::Http, std::slice::from_ref(&key));
    routes.install_revision(&revision([(&first, with_signaling), (&second, plain())]));
    let retained = routes
        .resolve(&key.host, &key.path)
        .into_route()
        .assured("both domains publish the route");
    assert!(Arc::ptr_eq(
        retained
            .signaling_protocol()
            .assured("the selected endpoint has signaling"),
        &protocol
    ));
    routes.install_revision(&revision([(&second, plain())]));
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
        &protocol
    ));
}

#[test]
fn a_stopping_domains_routes_are_withdrawn_while_its_bindings_keep_their_intake() {
    let routes = EndpointIntakeRoutes::default();
    let stopping = domain(0);
    let running = domain(1);
    let shared = key(0, 0);
    let both = [shared.clone(), key(1, 0)];
    let running_routes = || declares(EndpointType::Http, std::slice::from_ref(&shared));
    routes.install_revision(&revision([
        (&stopping, declares(EndpointType::Http, &both)),
        (&running, running_routes()),
    ]));
    let stopping_binding = routes.bind(identity(&stopping), 1, &both);
    let running_binding = routes.bind(identity(&running), 2, std::slice::from_ref(&shared));
    let retained = routes
        .resolve("host0.example.com", "/path0")
        .into_route()
        .assured("the shared route is installed");

    routes.install_revision(&revision([
        (&stopping, withholds(&both)),
        (&running, running_routes()),
    ]));

    // A request that arrives now finds only the running domain on the shared route, and no route
    // where only the stopping domain published one.
    assert_eq!(answers(&routes, &shared), Some(vec![2]));
    assert_eq!(answers(&routes, &both[1]), None);
    // The stopping domain's binding keeps its intake for a request that already resolved it.
    assert_eq!(stopping_binding.intake().as_deref(), Some(&1));
    assert_eq!(intakes(&retained), vec![1, 2]);
    assert_eq!(running_binding.intake().as_deref(), Some(&2));
}

#[test]
fn a_called_off_stop_publishes_its_routes_again_with_each_live_binding_in_its_place() {
    let routes = EndpointIntakeRoutes::default();
    let stopping = domain(0);
    let running = domain(1);
    let keys = [key(0, 0)];
    let running_routes = || declares(EndpointType::Http, &keys);
    let both_run = || {
        revision([
            (&stopping, declares(EndpointType::Http, &keys)),
            (&running, running_routes()),
        ])
    };
    routes.install_revision(&both_run());
    let first = routes.bind(identity(&stopping), 1, &keys);
    let between = routes.bind(identity(&running), 2, &keys);
    let ending = routes.bind(identity(&stopping), 3, &keys);
    routes.install_revision(&revision([
        (&stopping, withholds(&keys)),
        (&running, running_routes()),
    ]));
    routes.unbind(&ending);
    // A source of the stopping domain bound while its routes are withdrawn waits with them.
    let later = routes.bind(identity(&stopping), 4, &keys);
    assert_eq!(answers(&routes, &keys[0]), Some(vec![2]));

    routes.install_revision(&both_run());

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
        restored.bindings().len(),
        3,
        "a binding that ended while withdrawn is never published again"
    );
    assert_eq!(first.intake().as_deref(), Some(&1));
    assert_eq!(between.intake().as_deref(), Some(&2));
    assert_eq!(later.intake().as_deref(), Some(&4));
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
    routes.bind(identity(&owner), 1, &keys);
    routes.install_revision(&revision([(&owner, withholds(&keys))]));

    // By then the domain dropped its endpoint on the first hostname, which another domain took.
    routes.install_revision(&revision([
        (&owner, declares(EndpointType::Http, &keys[1..])),
        (&next, declares(EndpointType::Http, &keys[..1])),
    ]));

    let taken = routes
        .resolve("host0.example.com", "/path0")
        .into_route()
        .assured("the next owner publishes the route");
    assert!(taken.bindings().is_empty());
    assert_eq!(answers(&routes, &keys[1]), Some(vec![1]));
}

#[test]
fn the_teardown_of_a_stopped_domain_ends_the_bindings_its_stop_withdrew() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0)];
    routes.install_revision(&revision([(&owner, declares(EndpointType::Http, &keys))]));
    let binding = routes.bind(identity(&owner), 1, &keys);
    routes.install_revision(&revision([(&owner, withholds(&keys))]));

    routes.end_domain(&owner);

    assert!(binding.intake().is_none());
    routes.install_revision(&RevisionRoutes::default());
    assert_eq!(answers(&routes, &keys[0]), None);
}

#[test]
fn a_rebuild_while_stopping_keeps_its_routes_withdrawn_until_the_stop_is_called_off() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0)];
    routes.install_revision(&revision([(&owner, declares(EndpointType::Http, &keys))]));
    let binding = routes.bind(identity(&owner), 1, &keys);
    routes.install_revision(&revision([(&owner, withholds(&keys))]));

    // A rebuild replaces the execution, which ends its sources, while the domain goes on stopping.
    routes.end_sources(&owner);
    routes.install_revision(&revision([(&owner, withholds(&keys))]));
    assert!(binding.intake().is_none());
    assert_eq!(answers(&routes, &keys[0]), None);

    routes.install_revision(&revision([(&owner, declares(EndpointType::Http, &keys))]));
    let restored = routes
        .resolve("host0.example.com", "/path0")
        .into_route()
        .assured("the called-off stop published the route again");
    assert!(restored.bindings().is_empty());
}

/// A source that stops while its ingestor's quiesce is engaged leaves a stand-in on its routes. A
/// request that still holds the stopped source reaches the stand-in, the domain's next installation
/// keeps it, and the ingestor's next source replaces it without ending it.
#[test]
fn a_source_stopping_inside_its_quiesce_leaves_a_stand_in_until_its_next_source_binds() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0)];
    let declared = || revision([(&owner, declares(EndpointType::Http, &keys))]);
    routes.install_revision(&declared());
    let source = routes.bind(identity(&owner), 1, &keys);
    let retained = routes
        .resolve("host0.example.com", "/path0")
        .into_route()
        .assured("the route is installed");

    routes.hand_over(&source, 2);
    let (lease, _handoff) = retained.bindings()[0]
        .borrow_for_handoff()
        .assured("a request that holds the stopped source reaches its stand-in");
    assert_eq!(lease.as_deref(), Some(&2));
    let standing = routes
        .resolve("host0.example.com", "/path0")
        .into_route()
        .assured("the stand-in keeps the route");
    assert_eq!(intakes(&standing), vec![2]);

    // The domain's execution is replaced, which ends its sources and keeps its stand-ins.
    routes.end_sources(&owner);
    routes.install_revision(&declared());
    assert_eq!(answers(&routes, &keys[0]), Some(vec![2]));

    let next = routes.bind(identity(&owner), 3, &keys);
    assert_eq!(answers(&routes, &keys[0]), Some(vec![3]));
    assert_eq!(
        standing.bindings()[0].intake().as_deref(),
        Some(&2),
        "a request that still holds the replaced stand-in keeps reaching the quiesce"
    );
    routes.unbind(&next);
}

/// Ending an ingestor's stand-ins, once the quiesce they admit into is gone, withdraws them and ends
/// what a request that still holds the stopped source would reach.
#[test]
fn ending_an_ingestors_stand_ins_withdraws_them() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0)];
    routes.install_revision(&revision([(&owner, declares(EndpointType::Http, &keys))]));
    let source = routes.bind(identity(&owner), 1, &keys);
    let retained = routes
        .resolve("host0.example.com", "/path0")
        .into_route()
        .assured("the route is installed");
    routes.hand_over(&source, 2);

    routes.end_stand_ins(&identity(&owner));
    assert_eq!(answers(&routes, &keys[0]), Some(Vec::new()));
    assert!(retained.bindings()[0].borrow_for_handoff().is_none());
}

/// A source that hands over after the next source of its ingestor already bound leaves the route to
/// that next source alone, so no request reaches both, while a request that still holds the stopped
/// source reaches the stand-in.
#[test]
fn a_hand_over_after_the_next_source_bound_leaves_the_route_to_it() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0)];
    routes.install_revision(&revision([(&owner, declares(EndpointType::Http, &keys))]));
    let stopping = routes.bind(identity(&owner), 1, &keys);
    let retained = routes
        .resolve("host0.example.com", "/path0")
        .into_route()
        .assured("the route is installed");
    let next = routes.bind(identity(&owner), 2, &keys);

    routes.hand_over(&stopping, 3);
    assert_eq!(answers(&routes, &keys[0]), Some(vec![2]));
    let (lease, _handoff) = retained.bindings()[0]
        .borrow_for_handoff()
        .assured("a request that holds the stopped source reaches its stand-in");
    assert_eq!(lease.as_deref(), Some(&3));
    routes.unbind(&next);
}

/// A source of a domain whose stop withdrew its routes hands over to a stand-in that waits among
/// the withdrawn routes, and a called-off stop publishes the stand-in with them. An installation
/// that no longer declares the stand-in's route ends it.
#[test]
fn a_stand_in_waits_with_withdrawn_routes_and_ends_with_its_route() {
    let routes = EndpointIntakeRoutes::default();
    let owner = domain(0);
    let keys = [key(0, 0)];
    routes.install_revision(&revision([(&owner, declares(EndpointType::Http, &keys))]));
    let source = routes.bind(identity(&owner), 1, &keys);
    routes.install_revision(&revision([(&owner, withholds(&keys))]));

    let stand_in = routes.hand_over(&source, 2);
    assert_eq!(
        answers(&routes, &keys[0]),
        None,
        "the stopping domain's route stays withdrawn"
    );
    routes.install_revision(&revision([(&owner, declares(EndpointType::Http, &keys))]));
    assert_eq!(answers(&routes, &keys[0]), Some(vec![2]));

    routes.install_revision(&revision([(
        &owner,
        declares(EndpointType::Http, &[key(1, 0)]),
    )]));
    assert!(
        stand_in.intake().is_none(),
        "a stand-in whose route the domain no longer declares ends"
    );
}

/// The previous owner answers its whole route set, and nothing of the next owners shows, until each
/// of their ingestors has a source. Then the hostname switches to the next owners' whole set.
#[test]
fn a_held_hostname_switches_whole_once_every_next_owner_answers() {
    let routes = EndpointIntakeRoutes::default();
    let giver = domain(0);
    let first = domain(1);
    let second = domain(2);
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
    let source = routes.bind(identity(&giver), 1, &previous);
    let retained = routes
        .resolve(&shared.host, &shared.path)
        .into_route()
        .assured("the previous owner publishes the route");

    routes.install_revision(&handing_over(
        revision([
            (&first, declares(EndpointType::Http, &by_first)),
            (&second, declares(EndpointType::Http, &by_second)),
        ]),
        host(0),
        &giver,
        &[&first, &second],
    ));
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
        BTreeSet::from([identity(&first), identity(&second)])
    );
    assert!(routes.switch().is_empty());

    routes.bind(identity(&first), 2, &by_first);
    assert!(
        routes.switch().is_empty(),
        "one of the next owners still answers nothing"
    );
    answers_as_before();

    routes.bind(identity(&second), 3, &by_second);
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
    assert_eq!(source.intake().as_deref(), Some(&1));
    routes.unbind(&source);
    assert!(intakes(&retained).is_empty());
}

/// A next owner that already declared a path the previous owner answers reaches it only with the
/// rest of the hostname.
#[test]
fn a_next_owners_new_source_stays_off_a_shared_route_until_the_switch() {
    let routes = EndpointIntakeRoutes::default();
    let giver = domain(0);
    let claimant = domain(1);
    let shared = [key(0, 0)];
    let claimant_routes = || declares(EndpointType::Http, &shared);
    routes.install_revision(&revision([
        (&giver, declares(EndpointType::Http, &shared)),
        (&claimant, claimant_routes()),
    ]));
    routes.bind(identity(&giver), 1, &shared);
    routes.install_revision(&handing_over(
        revision([(&claimant, claimant_routes())]),
        host(0),
        &giver,
        &[&claimant],
    ));

    routes.bind(identity(&claimant), 2, &shared);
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
    routes.bind(identity(&giver), 1, &all);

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
    routes.bind(identity(&giver), 1, &keys);
    let next = revision([
        (&first, declares(EndpointType::Http, &keys[..1])),
        (&second, declares(EndpointType::Http, &keys[1..])),
    ]);
    let next = handing_over(next, host(0), &giver, &[&first]);
    routes.install_revision(&handing_over(next, host(1), &giver, &[&second]));

    routes.bind(identity(&second), 2, &keys[1..]);
    assert_eq!(routes.switch(), BTreeSet::from([host(1)]));
    assert_eq!(answers(&routes, &keys[0]), Some(vec![1]));
    assert_eq!(answers(&routes, &keys[1]), Some(vec![2]));
    assert_eq!(routes.held_hosts(), BTreeSet::from([host(0)]));

    routes.bind(identity(&first), 3, &keys[..1]);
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
    routes.bind(identity(&giver), 1, &keys);
    routes.install_revision(&claimed_by(&overtaken));
    routes.install_revision(&claimed_by(&claimant));
    assert_eq!(answers(&routes, &keys[0]), Some(vec![1]));

    // A source of the domain that the newer revision left without the hostname switches nothing.
    routes.bind(identity(&overtaken), 2, &keys);
    assert!(routes.switch().is_empty());
    routes.bind(identity(&claimant), 3, &keys);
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
    routes.bind(identity(&giver), 1, &keys);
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
    routes.bind(identity(&giver), 1, &keys);
    routes.install_revision(&handing_over(
        revision([(&claimant, declares(EndpointType::Http, &keys))]),
        host(0),
        &giver,
        &[&claimant],
    ));
    let source = routes.bind(identity(&claimant), 2, &keys);

    routes.withdraw_domain(&claimant);

    assert!(source.intake().is_none());
    assert!(routes.switch().is_empty());
    assert_eq!(answers(&routes, &keys[0]), Some(vec![1]));
}

/// A previous owner whose ingestor starts again while its hostname waits answers through the new
/// source, and through a stand-in in between.
#[test]
fn a_previous_owner_that_starts_again_goes_on_answering_a_held_hostname() {
    let routes = EndpointIntakeRoutes::default();
    let staying = domain(0);
    let giver = domain(1);
    let claimant = domain(2);
    let keys = [key(0, 0)];
    routes.install_revision(&revision([
        (&staying, declares(EndpointType::Http, &keys)),
        (&giver, declares(EndpointType::Http, &keys)),
    ]));
    let other = routes.bind(identity(&staying), 1, &keys);
    let source = routes.bind(identity(&giver), 2, &keys);
    routes.install_revision(&handing_over(
        revision([
            (&staying, declares(EndpointType::Http, &keys)),
            (&claimant, declares(EndpointType::Http, &keys)),
        ]),
        host(0),
        &giver,
        &[&claimant],
    ));

    routes.hand_over(&source, 3);
    routes.hand_over(&other, 4);
    assert_eq!(answers(&routes, &keys[0]), Some(vec![3, 4]));
    routes.bind(identity(&giver), 5, &keys);
    routes.bind(identity(&staying), 6, &keys);
    assert_eq!(answers(&routes, &keys[0]), Some(vec![5, 6]));

    routes.bind(identity(&claimant), 7, &keys);
    routes.switch();
    assert_eq!(
        answers(&routes, &keys[0]),
        Some(vec![6, 7]),
        "a domain that stays on the hostname answers it before and after"
    );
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
    routes.bind(identity(&reached), 1, &[dropped.clone(), created.clone()]);
    let source = routes.bind(identity(&behind), 2, &[staying.clone(), later.clone()]);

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
    routes.bind(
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
        routes.bind(identity(&giver), 1, &previous);

        let desired = || revision([(&claimant, declares(EndpointType::Http, &next))]);
        let passing = [(host(0), [&giver, &claimant])];
        routes.install_revision(&failed(desired(), &[behind], passing));
        routes.bind(identity(&claimant), 2, &next);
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
    routes.bind(identity(&giver), 1, &keys);
    let desired = || {
        handing_over(
            revision([(&claimant, declares(EndpointType::Http, &keys))]),
            host(0),
            &giver,
            &[&claimant],
        )
    };

    routes.install_revision(&failed(desired(), &[&behind], []));
    routes.bind(identity(&claimant), 2, &keys);
    assert!(routes.awaited_ingestors().is_empty());
    assert!(routes.switch().is_empty());
    assert_eq!(routes.held_hosts(), BTreeSet::from([host(0)]));
    assert_eq!(answers(&routes, &keys[0]), Some(vec![1]));

    routes.install_revision(&desired());
    assert_eq!(
        routes.awaited_ingestors(),
        BTreeSet::from([identity(&claimant)])
    );
    assert_eq!(
        routes.released_ingestors(&giver),
        BTreeSet::from([identity(&giver)])
    );
    assert!(routes.released_ingestors(&claimant).is_empty());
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
    routes.bind(identity(&giver), 1, &all);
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
        (&second, declares(EndpointType::Http, &keys[..1])),
    ]));
    let source = routes.bind(identity(&first), 1, &keys);
    let undeclared = routes.bind(identity(&second), 2, &keys[1..]);
    assert_eq!(
        routes.serving_ingestors(),
        BTreeMap::from([
            (host(0), BTreeSet::from([identity(&first)])),
            (host(1), BTreeSet::from([identity(&first)])),
        ]),
        "the second domain's source reads a route its domain does not declare"
    );

    routes.unbind(&undeclared);
    routes.hand_over(&source, 3);
    assert!(
        routes.serving_ingestors().is_empty(),
        "a stand-in answers for an ingestor that has no source"
    );
}
