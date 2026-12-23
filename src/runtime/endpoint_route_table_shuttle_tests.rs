//! Publication, switching and source-ending races over the production endpoint owner.
//!
//! Layer: test harness.
//! - **Owns.** Whole-table observations, the owner a request finds while a hostname switches, and
//!   admission through retained source lifetimes.
//! - **Depends on.** The production endpoint publisher and the model harness's Shuttle runner.
//! - **Must not know.** HTTP sockets or the publication primitive's internal memory ordering.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{IngestorName, ModelKind};
use nervix_primitives::{sync::oneshot, task::spawn, thread};

use super::*;

const JOINS: &str = "Shuttle fails the execution when a model thread panics";

const HOST: &str = "edge.example.com";

fn domain() -> DomainName {
    DomainName::parse("endpoint_model").assured("the check uses a valid domain name")
}

/// The domain that takes the hostname over from [`domain`].
fn next_domain() -> DomainName {
    DomainName::parse("next_endpoint_model").assured("the check uses a valid domain name")
}

fn identity() -> DomainNodeRef {
    identity_in(domain())
}

fn identity_in(domain: DomainName) -> DomainNodeRef {
    DomainNodeRef::node_in(
        domain,
        ModelKind::Ingestor,
        IngestorName::parse("source").assured("the check uses a valid ingestor name"),
    )
}

fn key(path: &str) -> HttpRouteKey {
    HttpRouteKey {
        host: HOST.to_string(),
        path: path.to_string(),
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

/// The request or frame that `route` lets through its one seat.
fn borrowed(route: &EndpointIntakeRoute<usize>) -> Option<EndpointHandoff<usize>> {
    route.borrow_for_handoff().pop()
}

/// The intakes the clients of `route` go through now.
fn intakes(route: &EndpointIntakeRoute<usize>) -> Vec<usize> {
    let mut intakes = Vec::new();
    for seat in route.seats() {
        if let SeatAdmission::Through(lease) = seat.lease(route.endpoint_type()) {
            intakes.push(*lease.intake());
        }
    }
    intakes
}

/// A revision in which `domain` declares an endpoint of `endpoint_type` on each of `keys`.
fn revision(
    domain: DomainName,
    endpoint_type: EndpointType,
    keys: &[HttpRouteKey],
) -> RevisionRoutes {
    let mut revision = RevisionRoutes::default();
    declare(&mut revision, domain, endpoint_type, keys);
    revision
}

fn declare(
    revision: &mut RevisionRoutes,
    domain: DomainName,
    endpoint_type: EndpointType,
    keys: &[HttpRouteKey],
) {
    let mut definitions = HashMap::new();
    for key in keys {
        definitions.insert(key.clone(), endpoint(endpoint_type));
    }
    revision.domains.insert(
        domain,
        DomainRoutes {
            visibility: RouteVisibility::Published,
            definitions,
        },
    );
}

/// The revision in which [`next_domain`] takes the hostname over with `keys`, which waits for its
/// source.
fn handover(keys: &[HttpRouteKey]) -> RevisionRoutes {
    let mut revision = revision(next_domain(), EndpointType::Http, keys);
    revision.held.insert(
        HOST.to_owned(),
        HeldHostname {
            parties: BTreeSet::from([domain(), next_domain()]),
            serving: BTreeSet::from([identity()]),
            awaited: BTreeSet::from([identity_in(next_domain())]),
        },
    );
    revision.released.insert(identity());
    revision
}

/// The intakes that one table holds for each path of the hostname.
fn whole_set(table: &EndpointRouteTable<usize>) -> BTreeMap<String, Vec<usize>> {
    let mut set = BTreeMap::new();
    if let Some(paths) = table.published.hosts.get(HOST) {
        for (path, route) in paths {
            set.insert(path.clone(), intakes(route));
        }
    }
    set
}

/// Invariant: a request never finds routes of two revisions on one hostname. The path that a
/// revision takes from one domain and the path it gives to another change together.
fn publication_keeps_every_route_of_a_revision_together() {
    let routes = Arc::new(EndpointIntakeRoutes::<usize>::default());
    let mut before = revision(domain(), EndpointType::Http, &[key("/a")]);
    declare(&mut before, next_domain(), EndpointType::Http, &[key("/b")]);
    routes.install_revision(&before);
    let writer_routes = routes.clone();
    let writer = thread::spawn(move || {
        let mut after = revision(domain(), EndpointType::Websockets, &[key("/b")]);
        declare(
            &mut after,
            next_domain(),
            EndpointType::Websockets,
            &[key("/a")],
        );
        writer_routes.install_revision(&after);
    });
    let reader = thread::spawn(move || {
        for _ in 0..3 {
            let snapshot = routes.current.load();
            let a = snapshot
                .published
                .route(HOST, "/a")
                .assured("every revision defines a");
            let b = snapshot
                .published
                .route(HOST, "/b")
                .assured("every revision defines b");
            assert_eq!(
                a.endpoint_type(),
                b.endpoint_type(),
                "a reader observes the complete installed revision"
            );
            thread::yield_now();
        }
    });
    writer.join().assured(JOINS);
    reader.join().assured(JOINS);
}

#[test]
fn shuttle_endpoint_publication_keeps_every_route_of_a_revision_together() {
    check_interleavings(publication_keeps_every_route_of_a_revision_together);
}

/// Invariant: while a hostname passes to its next owner, a request finds the previous owner's whole
/// set of routes, each with its live intake, or the next owner's whole set, each with its live
/// intake, and once it found the second it never finds the first again.
fn a_request_racing_a_switch_finds_the_whole_set_of_one_owner() {
    let routes = Arc::new(EndpointIntakeRoutes::default());
    let given = [key("/shared"), key("/given")];
    let claimed = [key("/shared"), key("/claimed")];
    routes.install_revision(&revision(domain(), EndpointType::Http, &given));
    routes.bind(identity(), 1, EndpointReplies::Unanswered, &given);
    let switching_routes = routes.clone();
    let switching = thread::spawn(move || {
        switching_routes.install_revision(&handover(&claimed));
        switching_routes.bind(
            identity_in(next_domain()),
            2,
            EndpointReplies::Unanswered,
            &claimed,
        );
        assert_eq!(
            switching_routes.switch(),
            BTreeSet::from([HOST.to_owned()]),
            "the next owner answers"
        );
    });
    let requesting = thread::spawn(move || {
        let previous = BTreeMap::from([
            ("/given".to_owned(), vec![1]),
            ("/shared".to_owned(), vec![1]),
        ]);
        let next = BTreeMap::from([
            ("/claimed".to_owned(), vec![2]),
            ("/shared".to_owned(), vec![2]),
        ]);
        let mut switched = false;
        for _ in 0..4 {
            let found = whole_set(&routes.current.load());
            if switched {
                assert_eq!(found, next, "the previous owner never comes back");
            } else if found == next {
                switched = true;
            } else {
                assert_eq!(found, previous, "a request finds one owner's whole set");
            }
            thread::yield_now();
        }
    });
    switching.join().assured(JOINS);
    requesting.join().assured(JOINS);
}

#[test]
fn shuttle_endpoint_a_request_racing_a_switch_finds_the_whole_set_of_one_owner() {
    check_interleavings(a_request_racing_a_switch_finds_the_whole_set_of_one_owner);
}

/// Invariant: the next owner's source ends while the hostname switches to it. Either the hostname
/// switched before, and publishes the next owner's routes, or it still waits, and the previous owner
/// still answers. A hostname that waits once the source ended never switches on what was read before
/// that end, so it never leaves the previous owner without having reached the next one.
fn a_switch_racing_the_end_of_the_next_owners_source_leaves_one_whole_set() {
    let routes = Arc::new(EndpointIntakeRoutes::default());
    let keys = [key("/events")];
    routes.install_revision(&revision(domain(), EndpointType::Http, &keys));
    let previous = routes.bind(identity(), 1, EndpointReplies::Unanswered, &keys);
    routes.install_revision(&handover(&keys));
    let next = routes.bind(
        identity_in(next_domain()),
        2,
        EndpointReplies::Unanswered,
        &keys,
    );
    let ending_routes = routes.clone();
    let ending = thread::spawn(move || {
        ending_routes.unbind(&next);
        ending_routes.held_hosts()
    });
    let switching_routes = routes.clone();
    let switching = thread::spawn(move || switching_routes.switch());
    let waiting = ending.join().assured(JOINS);
    let switched = switching.join().assured(JOINS);
    let found = whole_set(&routes.current.load());
    if waiting.is_empty() {
        assert_eq!(switched, BTreeSet::from([HOST.to_owned()]));
        assert_eq!(found, BTreeMap::from([("/events".to_owned(), Vec::new())]));
    } else {
        assert!(
            switched.is_empty(),
            "no source of the next owner answers any more"
        );
        assert_eq!(found, BTreeMap::from([("/events".to_owned(), vec![1])]));
    }
    assert_eq!(routes.held_hosts(), waiting);
    assert!(previous.admits(), "a switch ends no source");
}

#[test]
fn shuttle_endpoint_a_switch_racing_the_end_of_the_next_owners_source_leaves_one_whole_set() {
    check_interleavings(a_switch_racing_the_end_of_the_next_owners_source_leaves_one_whole_set);
}

/// Invariant: the previous owner's source stops inside its quiesce while the hostname switches.
/// Its stand-in never answers for the next owner, and a request that resolved the hostname before
/// is admitted by the previous owner's source or stand-in, never by the next owner.
fn a_hand_over_racing_a_switch_leaves_no_stand_in_on_the_next_owners_routes() {
    let routes = Arc::new(EndpointIntakeRoutes::default());
    let keys = [key("/events")];
    routes.install_revision(&revision(domain(), EndpointType::Http, &keys));
    let previous = routes.bind(identity(), 1, EndpointReplies::Unanswered, &keys);
    let retained = routes
        .resolve(HOST, "/events")
        .into_route()
        .assured("the previous owner publishes the route");
    routes.install_revision(&handover(&keys));
    routes.bind(
        identity_in(next_domain()),
        2,
        EndpointReplies::Unanswered,
        &keys,
    );
    let handing_routes = routes.clone();
    let handing = thread::spawn(move || {
        handing_routes.hand_over(&previous, 3);
    });
    let switching_routes = routes.clone();
    let switching = thread::spawn(move || switching_routes.switch());
    let handoff = borrowed(&retained)
        .assured("a request holding the previous owner's route reaches its source or stand-in");
    assert!(matches!(handoff.lease.intake(), 1 | 3));
    handing.join().assured(JOINS);
    assert_eq!(
        switching.join().assured(JOINS),
        BTreeSet::from([HOST.to_owned()])
    );
    assert_eq!(
        whole_set(&routes.current.load()),
        BTreeMap::from([("/events".to_owned(), vec![2])])
    );
    assert_eq!(intakes(&retained), vec![3]);
}

#[test]
fn shuttle_endpoint_a_hand_over_racing_a_switch_leaves_no_stand_in_on_the_next_owners_routes() {
    check_interleavings(a_hand_over_racing_a_switch_leaves_no_stand_in_on_the_next_owners_routes);
}

fn unbind_fences_retained_requests_and_preserves_a_concurrent_replacement() {
    let routes = Arc::new(EndpointIntakeRoutes::default());
    let keys = [key("/events")];
    routes.install_revision(&revision(domain(), EndpointType::Websockets, &keys));
    let preceding = routes.bind(identity(), 1, EndpointReplies::Unanswered, &keys);
    let retained = routes
        .resolve(HOST, "/events")
        .into_route()
        .assured("the initial route is installed");
    let ending_routes = routes.clone();
    let ending = thread::spawn(move || ending_routes.unbind(&preceding));
    let replacement_routes = routes.clone();
    let replacement_keys = keys.clone();
    let replacing = thread::spawn(move || {
        replacement_routes.bind(
            identity(),
            2,
            EndpointReplies::Unanswered,
            &replacement_keys,
        )
    });
    let observing = thread::spawn(move || {
        // A frame admitted before unbind may finish with the intake it borrowed. Its lease keeps
        // that allocation alive; later admission always reads the seat again.
        let admitted = borrowed(&retained);
        thread::yield_now();
        if let Some(handoff) = admitted {
            assert_eq!(handoff.lease.intake(), &1);
        }
        retained
    });
    ending.join().assured(JOINS);
    let replacement = replacing.join().assured(JOINS);
    let retained = observing.join().assured(JOINS);
    assert!(
        intakes(&retained).is_empty(),
        "completed unbind ends intake through the preceding table"
    );
    assert!(replacement.admits());
    let current = routes
        .resolve(HOST, "/events")
        .into_route()
        .assured("the configured route remains installed");
    assert_eq!(
        intakes(&current),
        vec![2],
        "unbind removes only the source lifetime it ended"
    );
}

fn graceful_unbind_waits_for_the_handoff_of_its_own_intake() {
    shuttle::future::block_on(async {
        let routes = EndpointIntakeRoutes::default();
        let keys = [key("/events")];
        routes.install_revision(&revision(domain(), EndpointType::Http, &keys));
        let source = routes.bind(identity(), 1, EndpointReplies::Unanswered, &keys);
        let retained = routes
            .resolve(HOST, "/events")
            .into_route()
            .assured("the initial route is installed");
        let (admitted, is_admitted) = oneshot::channel();
        let (finish, can_finish) = oneshot::channel();
        let request = spawn(async move {
            let handoff =
                borrowed(&retained).assured("the source admits this request before it closes");
            admitted
                .send(())
                .assured("the stop observes this admission");
            can_finish
                .await
                .assured("the observer lets the handoff finish");
            assert_eq!(handoff.lease.intake(), &1);
            drop(handoff);
            retained
        });
        is_admitted
            .await
            .assured("the request already borrows the intake");
        routes.unbind(&source);
        let mut drained = std::pin::pin!(source.wait_for_handoffs());
        assert!(
            futures_util::poll!(drained.as_mut()).is_pending(),
            "the retiring source's routes are still needed by its admitted request"
        );

        routes.bind(identity(), 2, EndpointReplies::Unanswered, &keys);
        let current = routes
            .resolve(HOST, "/events")
            .into_route()
            .assured("the replacement takes the route");
        let _replacement_handoff =
            borrowed(&current).assured("the replacement admits its own request");
        finish.send(()).assured("the retiring request can finish");
        drained.await;
        let retained = request.await.assured(JOINS);
        assert!(borrowed(&retained).is_none());
    });
}

#[test]
fn shuttle_endpoint_graceful_unbind_waits_for_the_handoff_of_its_own_intake() {
    check_interleavings(graceful_unbind_waits_for_the_handoff_of_its_own_intake);
}

#[test]
fn shuttle_endpoint_unbind_fences_retained_requests_and_preserves_a_concurrent_replacement() {
    check_interleavings(unbind_fences_retained_requests_and_preserves_a_concurrent_replacement);
}

fn domain_teardown_ends_intake_even_when_a_request_retains_the_table() {
    let routes = Arc::new(EndpointIntakeRoutes::default());
    let keys = [key("/events")];
    routes.install_revision(&revision(domain(), EndpointType::Http, &keys));
    routes.bind(identity(), 1, EndpointReplies::Unanswered, &keys);
    let ending_routes = routes.clone();
    let ending = thread::spawn(move || ending_routes.withdraw_domain(&domain()));
    let retained = routes.resolve(HOST, "/events");
    ending.join().assured(JOINS);
    if let EndpointResolution::Routed(retained) = retained {
        assert!(borrowed(&retained).is_none());
    }
    assert!(matches!(
        routes.resolve(HOST, "/events"),
        EndpointResolution::Unrouted
    ));
}

#[test]
fn shuttle_endpoint_domain_teardown_ends_intake_even_when_a_request_retains_the_table() {
    check_interleavings(domain_teardown_ends_intake_even_when_a_request_retains_the_table);
}

/// The revision in which [`domain`] is stopping.
fn stopping() -> RevisionRoutes {
    let mut revision = revision(domain(), EndpointType::Http, &[key("/events")]);
    for routes in revision.domains.values_mut() {
        routes.visibility = RouteVisibility::Withheld;
    }
    revision
}

fn a_stopping_domains_withdrawal_keeps_the_intake_a_retained_request_borrowed() {
    let routes = Arc::new(EndpointIntakeRoutes::default());
    let keys = [key("/events")];
    routes.install_revision(&revision(domain(), EndpointType::Http, &keys));
    let source = routes.bind(identity(), 1, EndpointReplies::Unanswered, &keys);
    let withdrawing_routes = routes.clone();
    let withdrawing = thread::spawn(move || withdrawing_routes.install_revision(&stopping()));
    // A request resolves the route before or after the stop withdraws it. One that resolved it
    // before keeps the intake it borrowed, which a withdrawal, unlike a teardown, never ends.
    let retained = routes.resolve(HOST, "/events");
    withdrawing.join().assured(JOINS);
    if let EndpointResolution::Routed(retained) = retained {
        assert_eq!(
            intakes(&retained),
            vec![1],
            "a withdrawal never ends the intake a request borrowed"
        );
    }
    assert!(
        matches!(
            routes.resolve(HOST, "/events"),
            EndpointResolution::Unrouted
        ),
        "a request that arrives after the withdrawal finds no route"
    );
    assert!(source.admits());
}

#[test]
fn shuttle_endpoint_a_stopping_domains_withdrawal_keeps_the_intake_a_retained_request_borrowed() {
    check_interleavings(a_stopping_domains_withdrawal_keeps_the_intake_a_retained_request_borrowed);
}

fn a_source_that_ends_while_its_stop_is_called_off_is_never_published_again() {
    let routes = Arc::new(EndpointIntakeRoutes::default());
    let keys = [key("/events")];
    routes.install_revision(&revision(domain(), EndpointType::Http, &keys));
    let ending_source = routes.bind(identity(), 1, EndpointReplies::Unanswered, &keys);
    let staying_source = routes.bind(identity(), 2, EndpointReplies::Unanswered, &keys);
    routes.install_revision(&stopping());
    let ending_routes = routes.clone();
    let ending = thread::spawn(move || ending_routes.unbind(&ending_source));
    let restoring_routes = routes.clone();
    let restoring = thread::spawn(move || {
        restoring_routes.install_revision(&revision(
            domain(),
            EndpointType::Http,
            &[key("/events")],
        ));
    });
    ending.join().assured(JOINS);
    restoring.join().assured(JOINS);
    let current = routes
        .resolve(HOST, "/events")
        .into_route()
        .assured("the called-off stop published the route again");
    assert_eq!(
        current.seats().len(),
        1,
        "a source that ended while the stop was called off is never published again"
    );
    assert_eq!(intakes(&current), vec![2]);
    assert!(staying_source.admits());
}

#[test]
fn shuttle_endpoint_a_source_that_ends_while_its_stop_is_called_off_is_never_published_again() {
    check_interleavings(a_source_that_ends_while_its_stop_is_called_off_is_never_published_again);
}

/// Invariant: whoever holds a source's route while the source hands over to a stand-in is admitted
/// through one of them. Through the source, it is counted as the source's handoff, so the source's
/// stop waits for it; otherwise it reaches the stand-in.
fn a_client_racing_a_hand_over_reaches_the_source_or_its_stand_in(client: EndpointType) {
    shuttle::future::block_on(async move {
        let routes = Arc::new(EndpointIntakeRoutes::default());
        let keys = [key("/events")];
        routes.install_revision(&revision(domain(), client, &keys));
        let source = routes.bind(identity(), 1, EndpointReplies::Unanswered, &keys);
        let retained = routes
            .resolve(HOST, "/events")
            .into_route()
            .assured("the initial route is installed");
        let handing_routes = routes.clone();
        let handing_source = source.clone();
        let handing = thread::spawn(move || {
            handing_routes.hand_over(&handing_source, 2);
        });
        let handoff = borrowed(&retained)
            .assured("whoever holds the source's route reaches the source or its stand-in");
        let admitted_by = *handoff.lease.intake();
        handing.join().assured(JOINS);
        if admitted_by == 1 {
            let mut drained = std::pin::pin!(source.wait_for_handoffs());
            assert!(
                futures_util::poll!(drained.as_mut()).is_pending(),
                "the stopping source waits for the client it admitted"
            );
            drop(handoff);
            drained.await;
        } else {
            assert_eq!(admitted_by, 2, "the client reaches the stand-in");
        }
        let current = routes
            .resolve(HOST, "/events")
            .into_route()
            .assured("the stand-in keeps the route");
        assert_eq!(intakes(&current), vec![2]);
    });
}

#[test]
fn shuttle_endpoint_a_request_racing_a_hand_over_reaches_the_source_or_its_stand_in() {
    check_interleavings(|| {
        a_client_racing_a_hand_over_reaches_the_source_or_its_stand_in(EndpointType::Http);
    });
}

#[test]
fn shuttle_endpoint_a_frame_racing_a_hand_over_reaches_the_source_or_its_stand_in() {
    check_interleavings(|| {
        a_client_racing_a_hand_over_reaches_the_source_or_its_stand_in(EndpointType::Websockets);
    });
}

/// Invariant: a connection that holds its route while a statement replaces its ingestor's source is
/// never turned away. Each frame goes through the source, then the stand-in, then the next source,
/// and never back to one the ingestor left: a frame can reach the stand-in only until the next
/// source has the seat.
fn a_connection_follows_its_ingestor_through_a_racing_rebuild() {
    let routes = Arc::new(EndpointIntakeRoutes::default());
    let keys = [key("/events")];
    let declared = || revision(domain(), EndpointType::Websockets, &[key("/events")]);
    routes.install_revision(&declared());
    let source = routes.bind(identity(), 1, EndpointReplies::Unanswered, &keys);
    let opened = routes
        .resolve(HOST, "/events")
        .into_route()
        .assured("the connection opened on the initial route");
    let rebuilding_routes = routes.clone();
    let rebuilding = thread::spawn(move || {
        rebuilding_routes.hand_over(&source, 2);
        rebuilding_routes.end_sources(&domain());
        rebuilding_routes.install_revision(&declared());
        rebuilding_routes.bind(identity(), 3, EndpointReplies::Unanswered, &keys)
    });
    let mut reached = 1;
    for _ in 0..3 {
        let handoff = borrowed(&opened)
            .assured("a frame of an open connection reaches its ingestor throughout the rebuild");
        let intake = *handoff.lease.intake();
        assert!(
            reached <= intake,
            "a connection never goes back to an intake its ingestor left"
        );
        reached = intake;
        drop(handoff);
        thread::yield_now();
    }
    let next = rebuilding.join().assured(JOINS);
    assert!(next.admits());
    assert_eq!(
        intakes(&opened),
        vec![3],
        "the connection goes on with the ingestor's next source"
    );
}

#[test]
fn shuttle_endpoint_a_connection_follows_its_ingestor_through_a_racing_rebuild() {
    check_interleavings(a_connection_follows_its_ingestor_through_a_racing_rebuild);
}

/// Invariant: a connection is told that its ingestor went on at another seat only once a client that
/// connects again finds the ingestor there, so no reconnect is answered by a route without it.
fn a_reseated_connection_reaches_its_ingestor_when_it_opens_again() {
    let routes = Arc::new(EndpointIntakeRoutes::default());
    let keys = [key("/events")];
    routes.install_revision(&revision(domain(), EndpointType::Websockets, &keys));
    let source = routes.bind(identity(), 1, EndpointReplies::Unanswered, &keys);
    let opened = routes
        .resolve(HOST, "/events")
        .into_route()
        .assured("the connection opened on the initial route");
    let altering_routes = routes.clone();
    let altering = thread::spawn(move || {
        altering_routes.hand_over(&source, 2);
        altering_routes.bind(identity(), 3, EndpointReplies::Acknowledged, &keys)
    });
    for _ in 0..3 {
        match opened.seats()[0].borrow_for_handoff(EndpointType::Websockets) {
            SeatAdmission::Through(handoff) => {
                assert!(
                    *handoff.lease.intake() < 3,
                    "no frame of the connection reaches a source that replies otherwise"
                );
            }
            SeatAdmission::Reseated => {
                let reopened = routes
                    .resolve(HOST, "/events")
                    .into_route()
                    .assured("the endpoint keeps its route");
                assert_eq!(
                    intakes(&reopened),
                    vec![3],
                    "a client told to connect again reaches the ingestor's next source"
                );
            }
            SeatAdmission::Ended => panic!("the ingestor goes on at the route"),
        }
        thread::yield_now();
    }
    assert!(altering.join().assured(JOINS).admits());
    assert!(matches!(
        opened.seats()[0].borrow_for_handoff(EndpointType::Websockets),
        SeatAdmission::Reseated
    ));
}

#[test]
fn shuttle_endpoint_a_reseated_connection_reaches_its_ingestor_when_it_opens_again() {
    check_interleavings(a_reseated_connection_reaches_its_ingestor_when_it_opens_again);
}

/// Invariant: a hostname switches to an endpoint of another transport on a route that one ingestor
/// answers before and after. A connection that opened before is told so only once a client that asks
/// again finds the ingestor behind the next endpoint, and until then its frames reach the ingestor.
fn a_connection_a_switch_ends_finds_its_ingestor_when_it_asks_again() {
    let routes = Arc::new(EndpointIntakeRoutes::default());
    let keys = [key("/events")];
    routes.install_revision(&revision(next_domain(), EndpointType::Websockets, &keys));
    let source = routes.bind(
        identity_in(next_domain()),
        1,
        EndpointReplies::Unanswered,
        &keys,
    );
    let opened = routes
        .resolve(HOST, "/events")
        .into_route()
        .assured("the connection opened on the initial route");
    routes.install_revision(&handover(&keys));
    let switching_routes = routes.clone();
    let switching = thread::spawn(move || switching_routes.switch());
    for _ in 0..3 {
        match opened.seats()[0].borrow_for_handoff(EndpointType::Websockets) {
            SeatAdmission::Through(handoff) => assert_eq!(handoff.lease.intake(), &1),
            SeatAdmission::Reseated => {
                let asked_again = routes
                    .resolve(HOST, "/events")
                    .into_route()
                    .assured("the hostname keeps its route");
                assert_eq!(asked_again.endpoint_type(), EndpointType::Http);
                assert_eq!(intakes(&asked_again), vec![1]);
            }
            SeatAdmission::Ended => panic!("the ingestor goes on at the route"),
        }
        thread::yield_now();
    }
    assert_eq!(
        switching.join().assured(JOINS),
        BTreeSet::from([HOST.to_owned()])
    );
    assert!(matches!(
        opened.seats()[0].borrow_for_handoff(EndpointType::Websockets),
        SeatAdmission::Reseated
    ));
    assert!(source.admits(), "a switch ends no source");
}

#[test]
fn shuttle_endpoint_a_connection_a_switch_ends_finds_its_ingestor_when_it_asks_again() {
    check_interleavings(a_connection_a_switch_ends_finds_its_ingestor_when_it_asks_again);
}

/// How a statement ends the only answers of the connection below.
#[derive(Clone, Copy)]
enum AnswersEnd {
    /// It drops the ingestor that answers.
    Dropped,
    /// It alters that ingestor to reply to no frame.
    Altered,
}

/// Invariant: a frame reaches every ingestor of its connection or none while a statement ends the
/// connection's only answers, and none gets in once one was refused. A client that sends a refused
/// frame again on another connection therefore repeats nothing and keeps its order.
fn a_frame_reaches_every_ingestor_or_none_while_its_answers_end(end: AnswersEnd) {
    let routes = Arc::new(EndpointIntakeRoutes::default());
    let keys = [key("/events")];
    routes.install_revision(&revision(domain(), EndpointType::Websockets, &keys));
    let quiet = DomainNodeRef::node_in(
        domain(),
        ModelKind::Ingestor,
        IngestorName::parse("quiet").assured("the check uses a valid ingestor name"),
    );
    routes.bind(quiet, 1, EndpointReplies::Unanswered, &keys);
    let answering = routes.bind(identity(), 2, EndpointReplies::Acknowledged, &keys);
    let opened = routes
        .resolve(HOST, "/events")
        .into_route()
        .assured("the connection opened on the initial route");
    let ending_routes = routes.clone();
    let ending = thread::spawn(move || match end {
        AnswersEnd::Dropped => ending_routes.retire(answering.identity()),
        AnswersEnd::Altered => {
            // The stand-in has the same number: it takes frames in the source's name.
            ending_routes.hand_over(&answering, 2);
            ending_routes.bind(identity(), 3, EndpointReplies::Unanswered, &keys);
        }
    });
    let mut refused = false;
    for _ in 0..3 {
        let mut reached = Vec::new();
        for handoff in opened.borrow_for_handoff() {
            reached.push(*handoff.lease.intake());
        }
        if reached.is_empty() {
            refused = true;
        } else {
            assert_eq!(
                reached,
                vec![1, 2],
                "a frame that gets in reaches every ingestor of its connection"
            );
            assert!(!refused, "no frame gets in after a refused one");
        }
        thread::yield_now();
    }
    ending.join().assured(JOINS);
    assert!(
        opened.borrow_for_handoff().is_empty(),
        "no ingestor answers the connection any more"
    );
}

#[test]
fn shuttle_endpoint_a_frame_reaches_every_ingestor_or_none_while_its_answers_end() {
    for end in [AnswersEnd::Dropped, AnswersEnd::Altered] {
        check_interleavings(move || {
            a_frame_reaches_every_ingestor_or_none_while_its_answers_end(end);
        });
    }
}
