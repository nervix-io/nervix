//! Publication and source-ending races over the production endpoint owner.
//!
//! Layer: test harness.
//! - **Owns.** Whole-table observations and admission through retained source lifetimes.
//! - **Depends on.** The production endpoint publisher and the model harness's Shuttle runner.
//! - **Must not know.** HTTP sockets or the publication primitive's internal memory ordering.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{IngestorName, ModelKind};
use nervix_primitives::{sync::oneshot, task::spawn, thread};

use super::*;

const JOINS: &str = "Shuttle fails the execution when a model thread panics";

fn domain() -> DomainName {
    DomainName::parse("endpoint_model").assured("the check uses a valid domain name")
}

fn identity() -> DomainNodeRef {
    DomainNodeRef::node_in(
        domain(),
        ModelKind::Ingestor,
        IngestorName::parse("source").assured("the check uses a valid ingestor name"),
    )
}

fn key(path: &str) -> HttpRouteKey {
    HttpRouteKey {
        host: "edge.example.com".to_string(),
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

fn publication_keeps_every_route_of_a_domain_in_one_revision() {
    let routes = Arc::new(EndpointIntakeRoutes::<usize>::default());
    routes.replace_domain(
        &domain(),
        vec![
            (key("/a"), endpoint(EndpointType::Http)),
            (key("/b"), endpoint(EndpointType::Http)),
        ],
    );
    let writer_routes = routes.clone();
    let writer = thread::spawn(move || {
        writer_routes.replace_domain(
            &domain(),
            vec![
                (key("/a"), endpoint(EndpointType::Websockets)),
                (key("/b"), endpoint(EndpointType::Websockets)),
            ],
        );
    });
    let reader = thread::spawn(move || {
        for _ in 0..3 {
            let snapshot = routes.current.load();
            let a = snapshot
                .route("edge.example.com", "/a")
                .assured("every revision defines a");
            let b = snapshot
                .route("edge.example.com", "/b")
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
fn shuttle_endpoint_publication_keeps_every_route_of_a_domain_in_one_revision() {
    check_interleavings(publication_keeps_every_route_of_a_domain_in_one_revision);
}

fn unbind_fences_retained_requests_and_preserves_a_concurrent_replacement() {
    let routes = Arc::new(EndpointIntakeRoutes::default());
    let keys = [key("/events")];
    routes.replace_domain(
        &domain(),
        vec![(keys[0].clone(), endpoint(EndpointType::Websockets))],
    );
    let preceding = routes.bind(identity(), 1, EndpointReplies::Unanswered, &keys);
    let retained = routes
        .resolve("edge.example.com", "/events")
        .into_route()
        .assured("the initial route is installed");
    let ending_routes = routes.clone();
    let ending_keys = keys.clone();
    let ending = thread::spawn(move || ending_routes.unbind(&preceding, &ending_keys));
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
        .resolve("edge.example.com", "/events")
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
        routes.replace_domain(
            &domain(),
            vec![(keys[0].clone(), endpoint(EndpointType::Http))],
        );
        let source = routes.bind(identity(), 1, EndpointReplies::Unanswered, &keys);
        let retained = routes
            .resolve("edge.example.com", "/events")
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
        routes.unbind(&source, &keys);
        let mut drained = std::pin::pin!(source.wait_for_handoffs());
        assert!(
            futures_util::poll!(drained.as_mut()).is_pending(),
            "the retiring source's routes are still needed by its admitted request"
        );

        routes.bind(identity(), 2, EndpointReplies::Unanswered, &keys);
        let current = routes
            .resolve("edge.example.com", "/events")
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
    routes.replace_domain(
        &domain(),
        vec![(keys[0].clone(), endpoint(EndpointType::Http))],
    );
    routes.mark_installed();
    routes.bind(identity(), 1, EndpointReplies::Unanswered, &keys);
    let ending_routes = routes.clone();
    let ending = thread::spawn(move || ending_routes.withdraw_domain(&domain()));
    let retained = routes.resolve("edge.example.com", "/events");
    ending.join().assured(JOINS);
    if let EndpointResolution::Routed(retained) = retained {
        assert!(borrowed(&retained).is_none());
    }
    assert!(matches!(
        routes.resolve("edge.example.com", "/events"),
        EndpointResolution::Unrouted
    ));
}

#[test]
fn shuttle_endpoint_domain_teardown_ends_intake_even_when_a_request_retains_the_table() {
    check_interleavings(domain_teardown_ends_intake_even_when_a_request_retains_the_table);
}

fn a_stopping_domains_withdrawal_keeps_the_intake_a_retained_request_borrowed() {
    let routes = Arc::new(EndpointIntakeRoutes::default());
    let keys = [key("/events")];
    routes.replace_domain(
        &domain(),
        vec![(keys[0].clone(), endpoint(EndpointType::Http))],
    );
    routes.mark_installed();
    let source = routes.bind(identity(), 1, EndpointReplies::Unanswered, &keys);
    let withdrawing_routes = routes.clone();
    let withdrawing = thread::spawn(move || withdrawing_routes.withdraw_stopping_domain(&domain()));
    // A request resolves the route before or after the stop withdraws it. One that resolved it
    // before keeps the intake it borrowed, which a withdrawal, unlike a teardown, never ends.
    let retained = routes.resolve("edge.example.com", "/events");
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
            routes.resolve("edge.example.com", "/events"),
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
    routes.replace_domain(
        &domain(),
        vec![(keys[0].clone(), endpoint(EndpointType::Http))],
    );
    routes.mark_installed();
    let ending_source = routes.bind(identity(), 1, EndpointReplies::Unanswered, &keys);
    let staying_source = routes.bind(identity(), 2, EndpointReplies::Unanswered, &keys);
    routes.withdraw_stopping_domain(&domain());
    let ending_routes = routes.clone();
    let ending_keys = keys.clone();
    let ending = thread::spawn(move || ending_routes.unbind(&ending_source, &ending_keys));
    let restoring_routes = routes.clone();
    let restoring = thread::spawn(move || restoring_routes.restore_withdrawn_domain(&domain()));
    ending.join().assured(JOINS);
    restoring.join().assured(JOINS);
    let current = routes
        .resolve("edge.example.com", "/events")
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
        routes.replace_domain(&domain(), vec![(keys[0].clone(), endpoint(client))]);
        let source = routes.bind(identity(), 1, EndpointReplies::Unanswered, &keys);
        let retained = routes
            .resolve("edge.example.com", "/events")
            .into_route()
            .assured("the initial route is installed");
        let handing_routes = routes.clone();
        let handing_source = source.clone();
        let handing = thread::spawn(move || {
            handing_routes.hand_over(&handing_source, 2, &keys);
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
            .resolve("edge.example.com", "/events")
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
    let definitions = || vec![(key("/events"), endpoint(EndpointType::Websockets))];
    routes.replace_domain(&domain(), definitions());
    let source = routes.bind(identity(), 1, EndpointReplies::Unanswered, &keys);
    let opened = routes
        .resolve("edge.example.com", "/events")
        .into_route()
        .assured("the connection opened on the initial route");
    let rebuilding_routes = routes.clone();
    let rebuilding = thread::spawn(move || {
        rebuilding_routes.hand_over(&source, 2, &keys);
        rebuilding_routes.replace_domain(&domain(), definitions());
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
    routes.replace_domain(
        &domain(),
        vec![(keys[0].clone(), endpoint(EndpointType::Websockets))],
    );
    let source = routes.bind(identity(), 1, EndpointReplies::Unanswered, &keys);
    let opened = routes
        .resolve("edge.example.com", "/events")
        .into_route()
        .assured("the connection opened on the initial route");
    let altering_routes = routes.clone();
    let altering = thread::spawn(move || {
        altering_routes.hand_over(&source, 2, &keys);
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
                    .resolve("edge.example.com", "/events")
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
    routes.replace_domain(
        &domain(),
        vec![(keys[0].clone(), endpoint(EndpointType::Websockets))],
    );
    let quiet = DomainNodeRef::node_in(
        domain(),
        ModelKind::Ingestor,
        IngestorName::parse("quiet").assured("the check uses a valid ingestor name"),
    );
    routes.bind(quiet, 1, EndpointReplies::Unanswered, &keys);
    let answering = routes.bind(identity(), 2, EndpointReplies::Acknowledged, &keys);
    let opened = routes
        .resolve("edge.example.com", "/events")
        .into_route()
        .assured("the connection opened on the initial route");
    let ending_routes = routes.clone();
    let ending = thread::spawn(move || match end {
        AnswersEnd::Dropped => ending_routes.retire(answering.identity()),
        AnswersEnd::Altered => {
            // The stand-in has the same number: it takes frames in the source's name.
            ending_routes.hand_over(&answering, 2, &keys);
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
