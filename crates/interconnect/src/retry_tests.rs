//! Owner checks of the wait between two sends of a retried request, and of which failures are
//! sent again.
//!
//! Layer: test harness.
//!
//! - **Owns.** The link-driven and paced resend contract on a paused clock, and the classification
//!   of each failure a retried request can meet.
//! - **Depends on.** The production retry wait, back-off and link owner.
//! - **Must not know.** Sockets, connections or what a request asks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{cell::Cell, future::Future, io, time::Duration};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{ClusterNodeName, NodeEndpoint};
use nervix_primitives::{
    sync::{CancellationToken, watch},
    time::{Instant, timeout},
};

use super::{EnvelopeSends, NextSend, PeerRunChanges, RetryBackoff, RetryEnd, wait_to_send_again};
use crate::{
    ExchangeDeadlineKind, PoolClass, RemoteRequestFailure, RequestError, TransportError,
    TransportOptions,
    connection::{MemberLink, MemberLinks},
};

const CLASS: PoolClass = PoolClass::Management;
const AN_HOUR: Duration = Duration::from_secs(3_600);

fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the test's node names are valid")
}

fn read(previous: MemberLink, class: PoolClass, usable: bool) -> MemberLink {
    let mut link = previous;
    link.set_usable(class, usable);
    link
}

/// What never ends the retries.
fn never() -> impl Future<Output = RetryEnd> {
    std::future::pending()
}

/// The dial of a class the transport connects ahead of any request.
fn dialed() {}

/// A member whose `CLASS` link is usable, and a subscription to it.
struct Member {
    links: MemberLinks,
    name: ClusterNodeName,
}

impl Member {
    fn connected() -> Self {
        Self {
            links: MemberLinks::default(),
            name: node("node-b"),
        }
    }

    fn subscribe(&self) -> nervix_primitives::sync::watch::Receiver<MemberLink> {
        self.links
            .subscribe(&self.name, || read(MemberLink::default(), CLASS, true))
    }

    /// A slot of `class` establishes a connection.
    fn establish(&self, class: PoolClass) {
        self.links.publish(&self.name, Some(class), |previous| {
            read(previous, class, true)
        });
    }

    /// The `CLASS` connection closes and no other can carry a request.
    fn lose(&self) {
        self.links
            .publish(&self.name, None, |previous| read(previous, CLASS, false));
    }
}

#[nervix_primitives::test(start_paused = true)]
async fn a_request_whose_link_is_down_waits_with_no_timer_and_goes_at_once_when_it_returns() {
    let member = Member::connected();
    let mut subscription = member.subscribe();
    let sent = *subscription.borrow_and_update();
    member.lose();
    let options = TransportOptions::default();
    let mut backoff = RetryBackoff::new(&options);
    let wait = wait_to_send_again(
        &mut subscription,
        &sent,
        CLASS,
        dialed,
        &mut backoff,
        &options,
        never(),
    );
    let mut wait = std::pin::pin!(wait);

    assert!(
        timeout(AN_HOUR, &mut wait).await.is_err(),
        "a request whose link is down is not sent again on a timer"
    );
    member.establish(CLASS);
    let returned = Instant::now();
    assert_eq!(
        wait.await,
        NextSend::Now,
        "the link's return sends the request again"
    );
    assert_eq!(returned.elapsed(), Duration::ZERO);
}

/// A subscription to the peer runs waits only for a republication after the ones it marked seen,
/// with no timer, and its wait ends once the runs are no longer published.
#[nervix_primitives::test(start_paused = true)]
async fn a_peer_run_subscription_waits_only_for_a_republication_it_has_not_seen() {
    let (announced, subscription) = watch::channel(());
    let mut runs = PeerRunChanges { subscription };
    announced.send_replace(());
    runs.mark_seen();
    assert!(
        timeout(AN_HOUR, runs.changed()).await.is_err(),
        "a subscription that marked every republication seen waits for another"
    );
    announced.send_replace(());
    assert!(
        runs.changed().await,
        "a republication after the mark wakes the subscription"
    );
    drop(announced);
    assert!(
        !runs.changed().await,
        "the end of the publication ends the wait"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_request_failing_over_a_link_that_stays_waits_pauses_doubling_to_the_ceiling() {
    let member = Member::connected();
    let mut subscription = member.subscribe();
    let options = TransportOptions::default();
    let mut backoff = RetryBackoff::new(&options);
    let expected = [200, 400, 800, 1_600, 3_200, 5_000, 5_000].map(Duration::from_millis);

    for pause in expected {
        let sent = *subscription.borrow_and_update();
        let started = Instant::now();
        let next = wait_to_send_again(
            &mut subscription,
            &sent,
            CLASS,
            dialed,
            &mut backoff,
            &options,
            never(),
        )
        .await;
        assert_eq!(next, NextSend::Now, "the pause passes");
        assert_eq!(started.elapsed(), pause);
    }
}

#[nervix_primitives::test(start_paused = true)]
async fn a_connection_established_during_the_pause_sends_at_once_and_restarts_the_pauses() {
    let member = Member::connected();
    let mut subscription = member.subscribe();
    let options = TransportOptions::default();
    let mut backoff = RetryBackoff::new(&options);
    let sent = *subscription.borrow_and_update();
    let next = wait_to_send_again(
        &mut subscription,
        &sent,
        CLASS,
        dialed,
        &mut backoff,
        &options,
        never(),
    )
    .await;
    assert_eq!(next, NextSend::Now, "the first pause passes");

    let sent = *subscription.borrow_and_update();
    {
        let wait = wait_to_send_again(
            &mut subscription,
            &sent,
            CLASS,
            dialed,
            &mut backoff,
            &options,
            never(),
        );
        let mut wait = std::pin::pin!(wait);
        assert!(
            timeout(Duration::from_millis(100), &mut wait)
                .await
                .is_err(),
            "the second pause is still running"
        );
        member.establish(CLASS);
        let established = Instant::now();
        assert_eq!(
            wait.await,
            NextSend::Now,
            "a new connection sends the request again"
        );
        assert_eq!(established.elapsed(), Duration::ZERO);
    }

    let sent = *subscription.borrow_and_update();
    let started = Instant::now();
    let next = wait_to_send_again(
        &mut subscription,
        &sent,
        CLASS,
        dialed,
        &mut backoff,
        &options,
        never(),
    )
    .await;
    assert_eq!(next, NextSend::Now, "the pause passes");
    assert_eq!(started.elapsed(), Duration::from_millis(200));
}

#[nervix_primitives::test(start_paused = true)]
async fn a_change_of_another_class_keeps_the_pause() {
    let member = Member::connected();
    let mut subscription = member.subscribe();
    let options = TransportOptions::default();
    let mut backoff = RetryBackoff::new(&options);
    let sent = *subscription.borrow_and_update();
    let started = Instant::now();
    let wait = wait_to_send_again(
        &mut subscription,
        &sent,
        CLASS,
        dialed,
        &mut backoff,
        &options,
        never(),
    );
    let mut wait = std::pin::pin!(wait);
    assert!(
        timeout(Duration::from_millis(100), &mut wait)
            .await
            .is_err()
    );

    member.establish(PoolClass::Relay);
    assert_eq!(wait.await, NextSend::Now, "the pause passes");
    assert_eq!(started.elapsed(), Duration::from_millis(200));
}

#[nervix_primitives::test(start_paused = true)]
async fn a_link_lost_during_the_pause_drops_the_timer_until_the_link_returns() {
    let member = Member::connected();
    let mut subscription = member.subscribe();
    let options = TransportOptions::default();
    let mut backoff = RetryBackoff::new(&options);
    let sent = *subscription.borrow_and_update();
    let wait = wait_to_send_again(
        &mut subscription,
        &sent,
        CLASS,
        dialed,
        &mut backoff,
        &options,
        never(),
    );
    let mut wait = std::pin::pin!(wait);
    assert!(
        timeout(Duration::from_millis(100), &mut wait)
            .await
            .is_err()
    );

    member.lose();
    assert!(
        timeout(AN_HOUR, &mut wait).await.is_err(),
        "a lost link drops the pause"
    );
    member.establish(CLASS);
    let returned = Instant::now();
    assert_eq!(
        wait.await,
        NextSend::Now,
        "the link's return sends the request again"
    );
    assert_eq!(returned.elapsed(), Duration::ZERO);
}

/// The transport opens the connections of some classes only for a request, and no request leases one
/// while it waits. A target that takes the place of the one the request was sent to has dialed none
/// of them, so the wait dials for every link it reads that is down, and for none that is not.
#[nervix_primitives::test(start_paused = true)]
async fn a_wait_dials_its_class_for_every_link_that_is_down() {
    let member = Member::connected();
    let mut subscription = member.subscribe();
    let options = TransportOptions::default();
    let mut backoff = RetryBackoff::new(&options);
    let dials = Cell::new(0_u32);
    let dial = || {
        let next = dials.get().checked_add(1);
        dials.set(next.assured("the test reads a few links"));
    };
    let sent = *subscription.borrow_and_update();
    let wait = wait_to_send_again(
        &mut subscription,
        &sent,
        CLASS,
        dial,
        &mut backoff,
        &options,
        never(),
    );
    let mut wait = std::pin::pin!(wait);
    assert!(
        timeout(Duration::from_millis(100), &mut wait)
            .await
            .is_err(),
        "the pause is still running"
    );
    assert_eq!(dials.get(), 0, "a link that carries requests needs no dial");

    member.lose();
    assert!(
        timeout(AN_HOUR, &mut wait).await.is_err(),
        "a request whose link is down waits for it"
    );
    assert_eq!(dials.get(), 1, "the lost link is dialed");

    // The target that came connects the classes it dials ahead, and none of them is this one.
    member.establish(PoolClass::Relay);
    assert!(
        timeout(AN_HOUR, &mut wait).await.is_err(),
        "a connection of another class does not carry the request"
    );
    assert_eq!(dials.get(), 2, "the target that came is dialed too");

    member.establish(CLASS);
    assert_eq!(wait.await, NextSend::Now);
    assert_eq!(dials.get(), 2);
}

#[nervix_primitives::test(start_paused = true)]
async fn what_ends_the_retries_ends_the_wait_whether_or_not_a_pause_runs() {
    let member = Member::connected();
    let options = TransportOptions::default();
    for link_stays in [true, false] {
        let mut subscription = member.subscribe();
        let mut backoff = RetryBackoff::new(&options);
        let sent = *subscription.borrow_and_update();
        if !link_stays {
            member.lose();
        }
        let stop = CancellationToken::new();
        let ended = async {
            stop.cancelled().await;
            RetryEnd::CallerStopped
        };
        let wait = wait_to_send_again(
            &mut subscription,
            &sent,
            CLASS,
            dialed,
            &mut backoff,
            &options,
            ended,
        );
        let mut wait = std::pin::pin!(wait);
        assert!(
            timeout(Duration::from_millis(100), &mut wait)
                .await
                .is_err()
        );
        stop.cancel();
        assert_eq!(wait.await, NextSend::Ended(RetryEnd::CallerStopped));
        member.establish(CLASS);
    }
}

fn request_failure(failure: RequestError) -> Report<RequestError> {
    Report::new(failure)
}

fn node_b() -> ClusterNodeName {
    node("node-b")
}

#[test]
fn a_broken_connection_a_full_pool_and_a_starting_or_stopping_peer_are_sent_again() {
    let closed = Report::new(TransportError::Closed(NodeEndpoint::from(
        std::net::SocketAddr::from(([127, 0, 0, 1], 7000)),
    )))
    .change_context(RequestError::Transport {
        node: node_b(),
        request: "probe",
        reason: String::from("closed"),
    });
    assert_eq!(RetryEnd::after(&closed), None);

    let reset = Report::new(TransportError::Io(io::Error::from(
        io::ErrorKind::ConnectionReset,
    )))
    .change_context(RequestError::Transport {
        node: node_b(),
        request: "probe",
        reason: String::from("reset"),
    });
    assert_eq!(RetryEnd::after(&reset), None);

    let full = request_failure(RequestError::ConnectionCapacityExhausted {
        node: node_b(),
        request: "probe",
    });
    assert_eq!(RetryEnd::after(&full), None);

    for failure in [
        RemoteRequestFailure::HandlerNotRegistered,
        RemoteRequestFailure::MemoryBudgetClosed {
            class: PoolClass::Management,
        },
        RemoteRequestFailure::ExecutionPoolClosed {
            class: PoolClass::Management,
        },
    ] {
        let refused = request_failure(RequestError::RemoteRejected {
            node: node_b(),
            request: "probe",
            failure,
        });
        assert_eq!(RetryEnd::after(&refused), None);
    }
}

#[test]
fn every_other_failure_ends_the_retries_saying_why() {
    let cases = [
        (
            RequestError::TargetLeft {
                node: node_b(),
                request: "probe",
            },
            RetryEnd::MemberLeft,
        ),
        (
            RequestError::PeerProcessChanged {
                node: node_b(),
                request: "probe",
                expected: 1,
                actual: 2,
            },
            RetryEnd::RunEnded,
        ),
        (
            RequestError::ShuttingDown {
                node: node_b(),
                request: "probe",
            },
            RetryEnd::TransportStopped,
        ),
        (
            RequestError::Encode { request: "probe" },
            RetryEnd::Unavoidable,
        ),
        (
            RequestError::Decode { request: "probe" },
            RetryEnd::Unavoidable,
        ),
        (
            RequestError::ResponseMismatch {
                node: node_b(),
                request: "probe",
            },
            RetryEnd::Unavoidable,
        ),
        (
            RequestError::RemoteRejected {
                node: node_b(),
                request: "probe",
                failure: RemoteRequestFailure::WrongPoolClass {
                    expected: PoolClass::Commands,
                    actual: PoolClass::Management,
                },
            },
            RetryEnd::Unavoidable,
        ),
    ];
    for (failure, end) in cases {
        assert_eq!(RetryEnd::after(&request_failure(failure)), Some(end));
    }

    let refused = Report::new(TransportError::Encode(String::from("too large"))).change_context(
        RequestError::Transport {
            node: node_b(),
            request: "probe",
            reason: String::from("encode"),
        },
    );
    assert_eq!(RetryEnd::after(&refused), Some(RetryEnd::Unavoidable));

    let neither = Report::new(io::Error::from(io::ErrorKind::ConnectionReset));
    assert_eq!(
        RetryEnd::after(&neither),
        Some(RetryEnd::Unavoidable),
        "a failure that is neither a request's nor its transport's ends the retries"
    );

    let ended = request_failure(RequestError::TargetLeft {
        node: node_b(),
        request: "probe",
    })
    .attach_printable(RetryEnd::MemberLeft);
    assert_eq!(RetryEnd::of(&ended), Some(RetryEnd::MemberLeft));
}

fn endpoint() -> NodeEndpoint {
    NodeEndpoint::from(std::net::SocketAddr::from(([127, 0, 0, 1], 7000)))
}

#[test]
fn an_envelope_whose_connection_broke_or_that_its_peer_refused_is_sent_again() {
    let sent_again = [
        TransportError::Io(io::Error::from(io::ErrorKind::ConnectionReset)),
        TransportError::Closed(endpoint()),
        TransportError::RemoteRejected {
            status: 503,
            message: String::from("unavailable"),
        },
        TransportError::PoolExhausted,
    ];
    for failure in sent_again {
        let failed = Report::new(failure);
        assert_eq!(RetryEnd::after(&failed), None, "{failed:?}");
    }
}

#[test]
fn an_envelope_failure_no_later_send_avoids_ends_its_sends_as_a_requests_does() {
    let cases = [
        (TransportError::ShuttingDown, RetryEnd::TransportStopped),
        (
            TransportError::DeadlinePassed {
                peer: node_b(),
                deadline: ExchangeDeadlineKind::Caller,
            },
            RetryEnd::DeadlinePassed,
        ),
        (
            TransportError::PeerProcessChanged {
                peer: node_b(),
                expected: 1,
                actual: 2,
            },
            RetryEnd::RunEnded,
        ),
        (
            TransportError::Encode(String::from("too large")),
            RetryEnd::Unavoidable,
        ),
        (
            TransportError::PayloadTooLarge {
                class: CLASS,
                size: 2,
                limit: 1,
            },
            RetryEnd::Unavoidable,
        ),
        (
            TransportError::RelayRowDescriptions { limit: 1 },
            RetryEnd::Unavoidable,
        ),
    ];
    for (failure, end) in cases {
        let failed = Report::new(failure);
        assert_eq!(RetryEnd::after(&failed), Some(end), "{failed:?}");
    }
}

/// A member's one `CLASS` connection that a test breaks and restores: a subscription reads it as
/// the transport reads its slots, and each change publishes the member's link.
struct Connection {
    member: Member,
    up: Cell<bool>,
    subscriptions: Cell<u32>,
    sends: Cell<u32>,
}

impl Connection {
    fn up() -> Self {
        Self {
            member: Member::connected(),
            up: Cell::new(true),
            subscriptions: Cell::new(0),
            sends: Cell::new(0),
        }
    }

    fn subscribe(&self) -> nervix_primitives::sync::watch::Receiver<MemberLink> {
        self.subscriptions.set(
            self.subscriptions
                .get()
                .checked_add(1)
                .assured("a test subscribes a handful of times"),
        );
        let up = self.up.get();
        self.member
            .links
            .subscribe(&self.member.name, || read(MemberLink::default(), CLASS, up))
    }

    fn break_link(&self) {
        self.up.set(false);
        self.member.lose();
    }

    fn restore(&self) {
        self.up.set(true);
        self.member.establish(CLASS);
    }

    /// Counts one send of the envelope and returns how many there were.
    fn send(&self) -> u32 {
        let sends = self
            .sends
            .get()
            .checked_add(1)
            .assured("a test sends a handful of times");
        self.sends.set(sends);
        sends
    }

    fn sends<'a>(&'a self, options: &'a TransportOptions) -> EnvelopeSends<'a> {
        EnvelopeSends {
            node: &self.member.name,
            envelope: "ack",
            class: CLASS,
            options,
        }
    }
}

fn reset() -> Report<TransportError> {
    Report::new(TransportError::Io(io::Error::from(
        io::ErrorKind::ConnectionReset,
    )))
}

#[nervix_primitives::test(start_paused = true)]
async fn a_delivered_envelope_follows_no_link() {
    let connection = Connection::up();
    let options = TransportOptions::default();

    connection
        .sends(&options)
        .until_delivered(
            || connection.subscribe(),
            never(),
            || {
                connection.send();
                async { Ok(()) }
            },
        )
        .await
        .assured("a send that succeeds delivers the envelope");

    assert_eq!(connection.sends.get(), 1);
    assert_eq!(
        connection.subscriptions.get(),
        0,
        "a send that succeeds subscribes to no link"
    );
    assert_eq!(
        connection.member.links.published(),
        0,
        "a send that succeeds publishes no link"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn an_envelope_whose_connection_broke_waits_with_no_timer_and_goes_at_once_when_it_returns() {
    let connection = Connection::up();
    let options = TransportOptions::default();
    let delivery = connection.sends(&options).until_delivered(
        || connection.subscribe(),
        never(),
        || {
            let first = connection.send() == 1;
            if first {
                connection.break_link();
            }
            async move { if first { Err(reset()) } else { Ok(()) } }
        },
    );
    let mut delivery = std::pin::pin!(delivery);

    assert!(
        timeout(AN_HOUR, &mut delivery).await.is_err(),
        "an envelope whose connection is down is not sent again on a timer"
    );
    assert_eq!(connection.sends.get(), 1);
    connection.restore();
    let returned = Instant::now();
    delivery
        .await
        .assured("the envelope goes again over the returning connection");
    assert_eq!(
        returned.elapsed(),
        Duration::ZERO,
        "the envelope goes the moment its connection returns"
    );
    assert_eq!(connection.sends.get(), 2);
    assert_eq!(
        connection.subscriptions.get(),
        1,
        "the envelope follows its member's link from its first failure on"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn an_envelope_refused_over_a_connection_that_stays_goes_again_after_each_pause() {
    let connection = Connection::up();
    let options = TransportOptions::default();
    let refusals = 3;
    let started = Instant::now();

    connection
        .sends(&options)
        .until_delivered(
            || connection.subscribe(),
            never(),
            || {
                let refused = connection.send() <= refusals;
                async move {
                    if refused {
                        return Err(Report::new(TransportError::RemoteRejected {
                            status: 503,
                            message: String::from("unavailable"),
                        }));
                    }
                    Ok(())
                }
            },
        )
        .await
        .assured("the peer takes the envelope once it stops refusing");

    assert_eq!(
        started.elapsed(),
        Duration::from_millis(200 + 400 + 800),
        "each refusal waits the next pause of the retry back-off"
    );
    assert_eq!(connection.sends.get(), 4);
    assert_eq!(connection.subscriptions.get(), 1);
}

#[nervix_primitives::test(start_paused = true)]
async fn what_ends_the_sends_ends_a_send_under_way_and_a_wait_between_two_sends() {
    let options = TransportOptions::default();
    for first_send_fails in [false, true] {
        let connection = Connection::up();
        let stop = CancellationToken::new();
        let ended = async {
            stop.cancelled().await;
            RetryEnd::CallerStopped
        };
        let delivery = connection.sends(&options).until_delivered(
            || connection.subscribe(),
            ended,
            || {
                let fails = first_send_fails && connection.send() == 1;
                if fails {
                    connection.break_link();
                }
                async move {
                    if fails {
                        return Err(reset());
                    }
                    // A send that waits for its connection for as long as that connection lives.
                    std::future::pending::<Result<(), Report<TransportError>>>().await
                }
            },
        );
        let mut delivery = std::pin::pin!(delivery);
        assert!(
            timeout(AN_HOUR, &mut delivery).await.is_err(),
            "nothing ends the sends yet"
        );

        stop.cancel();
        let ended = delivery
            .await
            .expect_err("the caller's stop ends the sends unsent");
        assert_eq!(ended.end, RetryEnd::CallerStopped);
        assert_eq!(
            ended.failure.is_some(),
            first_send_fails,
            "the end of a wait between two sends keeps the failure it waited after: {ended:?}"
        );
    }
}

#[nervix_primitives::test(start_paused = true)]
async fn a_failure_no_later_send_avoids_ends_the_sends_with_no_link_followed() {
    let connection = Connection::up();
    let options = TransportOptions::default();

    let ended = connection
        .sends(&options)
        .until_delivered(
            || connection.subscribe(),
            never(),
            || {
                connection.send();
                async { Err(Report::new(TransportError::ShuttingDown)) }
            },
        )
        .await
        .expect_err("a stopped transport delivers nothing");

    assert_eq!(ended.end, RetryEnd::TransportStopped);
    let failure = ended
        .failure
        .assured("the send that failed carries its failure");
    assert!(matches!(
        failure.current_context(),
        TransportError::ShuttingDown
    ));
    assert_eq!(connection.sends.get(), 1);
    assert_eq!(connection.subscriptions.get(), 0);
}

#[nervix_primitives::test(start_paused = true)]
async fn a_transport_stopping_while_an_envelope_waits_fails_it_as_its_next_send_would() {
    let connection = Connection::up();
    let options = TransportOptions::default();
    let stop = CancellationToken::new();
    let ended = async {
        stop.cancelled().await;
        RetryEnd::TransportStopped
    };
    let delivery = connection.sends(&options).until_delivered(
        || connection.subscribe(),
        ended,
        || {
            connection.send();
            connection.break_link();
            async { Err(reset()) }
        },
    );
    let mut delivery = std::pin::pin!(delivery);
    assert!(
        timeout(AN_HOUR, &mut delivery).await.is_err(),
        "the envelope waits for its link"
    );

    stop.cancel();
    let ended = delivery
        .await
        .expect_err("a stopped transport delivers nothing");
    assert_eq!(ended.end, RetryEnd::TransportStopped);
    let failure = ended
        .failure
        .assured("a stopped transport fails the envelope as a send would");
    assert!(
        matches!(failure.current_context(), TransportError::ShuttingDown),
        "{failure:?}"
    );
    assert_eq!(connection.sends.get(), 1);
}

#[test]
fn a_stream_opening_refused_until_later_is_opened_again_and_any_other_refusal_ends() {
    let refused = |status: http::StatusCode| {
        Report::new(TransportError::RemoteRejected {
            status: status.as_u16(),
            message: String::from("refused"),
        })
        .change_context(RequestError::Stream {
            node: node_b(),
            request: "drain",
            reason: String::from("refused"),
        })
    };
    assert_eq!(
        RetryEnd::after(&refused(http::StatusCode::SERVICE_UNAVAILABLE)),
        None
    );
    for status in [
        http::StatusCode::BAD_REQUEST,
        http::StatusCode::FORBIDDEN,
        http::StatusCode::PAYLOAD_TOO_LARGE,
        http::StatusCode::PRECONDITION_FAILED,
    ] {
        assert_eq!(
            RetryEnd::after(&refused(status)),
            Some(RetryEnd::Unavoidable),
            "{status}"
        );
    }
}

/// A peer resets the stream of an opening its connection has no place for before it takes any of
/// it. Any other reset can come after the peer took some of the stream.
#[test]
fn a_stream_opening_reset_by_a_full_connection_is_opened_again_and_any_other_reset_ends() {
    let reset = |reason: h2::Reason| {
        Report::new(TransportError::from(h2::Error::from(reason))).change_context(
            RequestError::Stream {
                node: node_b(),
                request: "drain",
                reason: String::from("reset"),
            },
        )
    };
    assert_eq!(RetryEnd::after(&reset(h2::Reason::REFUSED_STREAM)), None);
    for reason in [
        h2::Reason::CANCEL,
        h2::Reason::INTERNAL_ERROR,
        h2::Reason::PROTOCOL_ERROR,
        h2::Reason::ENHANCE_YOUR_CALM,
    ] {
        assert_eq!(
            RetryEnd::after(&reset(reason)),
            Some(RetryEnd::Unavoidable),
            "{reason}"
        );
    }
}

/// A lost connection leaves open how much of a stream's opening the peer took. A one-way stream only
/// reads, so it is requested again. What the opening of a duplex stream did at the peer is its
/// caller's to find out.
#[test]
fn a_lost_connection_requests_a_one_way_stream_again_and_ends_the_opening_of_a_duplex_one() {
    let losses = || {
        [
            TransportError::Io(io::Error::from(io::ErrorKind::ConnectionReset)),
            TransportError::Closed(NodeEndpoint::new("node-b", 7000)),
        ]
    };
    for loss in losses() {
        let error = RequestError::one_way_stream_with_cause(Report::new(loss), node_b(), "fetch");
        assert_eq!(RetryEnd::after(&error), None, "{error:?}");
        assert!(
            matches!(
                error.current_context(),
                RequestError::StreamConnectionLost { .. }
            ),
            "{error:?}"
        );
    }
    for loss in losses() {
        let error = RequestError::stream_with_cause(Report::new(loss), node_b(), "drain");
        assert_eq!(
            RetryEnd::after(&error),
            Some(RetryEnd::Unavoidable),
            "{error:?}"
        );
    }
}

/// A later fetch of a one-way stream meets these failures the same way: the peer's own answer or
/// reset, and a stream that breaks the bounds it declared.
#[test]
fn a_one_way_stream_that_is_refused_reset_or_damaged_ends_its_retries() {
    let transport_failures = [
        TransportError::from(h2::Error::from(h2::Reason::INTERNAL_ERROR)),
        TransportError::Decode(String::from("no content length")),
        TransportError::RemoteRejected {
            status: http::StatusCode::BAD_REQUEST.as_u16(),
            message: String::from("refused"),
        },
    ];
    for failure in transport_failures {
        let error =
            RequestError::one_way_stream_with_cause(Report::new(failure), node_b(), "fetch");
        assert_eq!(
            RetryEnd::after(&error),
            Some(RetryEnd::Unavoidable),
            "{error:?}"
        );
    }
    let damages = [
        RequestError::StreamLengthMismatch {
            node: node_b(),
            request: "fetch",
            declared: 2,
            received: 1,
        },
        RequestError::StreamChunkBound {
            node: node_b(),
            request: "fetch",
            received: 2,
            limit: 1,
        },
        RequestError::StreamPreconditionChanged {
            node: node_b(),
            request: "fetch",
        },
    ];
    for damage in damages {
        let error = request_failure(damage);
        assert_eq!(
            RetryEnd::after(&error),
            Some(RetryEnd::Unavoidable),
            "{error:?}"
        );
    }
}

/// A stream opening carries no typed failure, so its status alone tells whether a later opening
/// may avoid the refusal: exactly the refusals a later send may avoid answer 503.
#[test]
fn only_a_refusal_a_later_send_may_avoid_answers_service_unavailable() {
    let class = PoolClass::Management;
    let failures = [
        RemoteRequestFailure::HandlerNotRegistered,
        RemoteRequestFailure::InvalidPayload(String::from("invalid")),
        RemoteRequestFailure::ResponseEncode(String::from("unencodable")),
        RemoteRequestFailure::WrongPoolClass {
            expected: PoolClass::Commands,
            actual: class,
        },
        RemoteRequestFailure::PayloadTooLarge {
            actual: 2,
            limit: 1,
        },
        RemoteRequestFailure::MemoryBudgetExceeded {
            class,
            requested: 2,
            capacity: 1,
        },
        RemoteRequestFailure::MemoryBudgetClosed { class },
        RemoteRequestFailure::ExecutionPoolClosed { class },
        RemoteRequestFailure::CoordinationIdentityMismatch,
        RemoteRequestFailure::PreconditionChanged,
    ];
    for failure in failures {
        let refused = TransportError::RemoteRejected {
            status: failure.status().as_u16(),
            message: failure.to_string(),
        };
        assert_eq!(
            refused.refused_until_later(),
            failure.later_send_may_avoid(),
            "{failure:?}"
        );
    }
}
