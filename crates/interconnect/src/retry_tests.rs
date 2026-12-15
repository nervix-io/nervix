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

use std::{future::Future, io, time::Duration};

use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_models::{ClusterNodeName, NodeEndpoint};
use nervix_primitives::{
    sync::CancellationToken,
    time::{Instant, timeout},
};

use super::{NextSend, RetryBackoff, RetryEnd, wait_to_send_again};
use crate::{
    PoolClass, RemoteRequestFailure, RequestError, TransportError, TransportOptions,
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

    let not_a_request = Report::new(TransportError::PoolExhausted);
    assert_eq!(RetryEnd::after(&not_a_request), Some(RetryEnd::Unavoidable));

    let ended = request_failure(RequestError::TargetLeft {
        node: node_b(),
        request: "probe",
    })
    .attach_printable(RetryEnd::MemberLeft);
    assert_eq!(RetryEnd::of(&ended), Some(RetryEnd::MemberLeft));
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
