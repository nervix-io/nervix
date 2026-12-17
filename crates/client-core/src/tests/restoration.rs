//! Restoring desired subscriptions on a replacement exchange, and deleting a subscription that no
//! session holds.
//!
//! The server is played by hand over a loopback exchange. The server's answers follow what a real
//! session answers: a session that never opened a subscription refuses to delete it.

use std::time::Duration;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    ClientRequest, RefusalRecovery, RefusedOpenKind, ReplyBody, SubscribeDisposition,
    SubscribeOutcome, SubscriptionEndReason, SubscriptionRefusal, UnsubscribeDisposition,
    UnsubscribeOutcome,
};
use nervix_models::SubscriptionName;
use nervix_primitives::time::Instant;

use super::{DEADLINE, Loopback, domain, opened_reply, orders_schema, subscription};
use crate::{
    ConnectOptions, RestorationWait, SubscriptionEvent, SubscriptionLifecycle, SubscriptionRequest,
    SubscriptionRestorationCause, connection::ServerDirectory,
};

fn name(value: &str) -> SubscriptionName {
    SubscriptionName::parse(value).assured("the test subscription name is valid")
}

/// The reply of a session that refuses to open a subscription, with nothing to announce when it
/// can be opened again.
fn refused(refusal: SubscriptionRefusal, message: &str) -> ReplyBody {
    refused_until(refusal, RefusalRecovery::Retry, message)
}

/// The reply of a session that refuses to open a subscription, whose `recovery` says what the
/// client waits for.
fn refused_until(
    refusal: SubscriptionRefusal,
    recovery: RefusalRecovery,
    message: &str,
) -> ReplyBody {
    ReplyBody::Subscribe(SubscribeOutcome {
        disposition: SubscribeDisposition::Refused { refusal, recovery },
        message: message.to_string(),
        diagnostics: Vec::new(),
    })
}

/// The reply of a session that holds no subscription of the name it was asked to delete.
fn not_held(subscription_name: &str) -> ReplyBody {
    ReplyBody::Unsubscribe(UnsubscribeOutcome {
        disposition: UnsubscribeDisposition::Failed,
        message: format!("session subscription '{subscription_name}' does not exist"),
        diagnostics: Vec::new(),
    })
}

impl Loopback {
    /// Opens `subscription_name` on `orders`, answering the request with `generation`.
    async fn open(&mut self, subscription_name: &str, generation: u64) {
        let client = self.client.clone();
        let request = SubscriptionRequest::new(subscription_name, "orders");
        let creating =
            nervix_primitives::task::spawn(async move { client.subscribe(&request).await });
        let sent = self.next_request().await;
        let ClientRequest::Subscribe(subscribe) = sent.request else {
            panic!("a subscription opens with a subscribe request");
        };
        assert_eq!(
            subscribe.statement,
            format!("CREATE SUBSCRIPTION {subscription_name} TO orders;")
        );
        assert_eq!(
            subscribe.expected_schema, None,
            "a first subscribe expects no schema"
        );
        self.answer(
            sent.request_id,
            opened_reply(subscription(subscription_name, generation)),
        )
        .await;
        let outcome = creating
            .await
            .assured("the create task completes")
            .assured("the subscription opens");
        assert!(outcome.succeeded(), "{}", outcome.message);
    }

    /// Ends the current exchange the way a lost transport does, without replacing it.
    async fn end_exchange(&self) {
        let generation = self.client.inner.exchange.lock().await.generation.clone();
        self.pending.lock().close();
        self.client
            .inner
            .events
            .emitters
            .close_generation(&generation);
    }

    /// Waits until the lifecycle of `subscription_name` is `expected`.
    async fn wait_for_lifecycle(
        &self,
        subscription_name: &str,
        expected: Option<SubscriptionLifecycle>,
    ) {
        let mut changed = self.client.inner.events.emitters.desired.watch();
        nervix_primitives::time::timeout(DEADLINE, async {
            loop {
                nervix_primitives::task::consume_budget().await;
                if self.client.subscription_lifecycle(&name(subscription_name)) == expected {
                    return;
                }
                changed
                    .changed()
                    .await
                    .assured("the registry remains alive while the client is held");
            }
        })
        .await
        .assured("the subscription reaches the expected lifecycle within the deadline");
    }

    /// Answers every request the way a session that holds no subscription does, until `task`
    /// finishes, and returns what it returned.
    async fn serve_until<T>(&mut self, mut task: nervix_primitives::task::JoinHandle<T>) -> T {
        loop {
            nervix_primitives::task::consume_budget().await;
            let received = nervix_primitives::select! {
                finished = &mut task => {
                    return finished.assured("the served task completes");
                }
                received = self.requests.recv() => received,
            };
            let frame = received.assured("the client keeps its exchange open");
            let frame = frame
                .verify(&crate::exchange::SESSION_LIMITS)
                .assured("a request the client encoded verifies");
            let request = nervix_client_wire::ClientMessage::decode(&frame)
                .assured("a request the client encoded decodes");
            let reply = match &request.request {
                ClientRequest::Unsubscribe(unsubscribe) => {
                    not_held(unsubscribe.subscription.as_str())
                }
                ClientRequest::Subscribe(_) => refused(
                    SubscriptionRefusal::Unavailable,
                    "failed to subscribe to relay 'orders': it is not running",
                ),
                other => panic!("the test serves subscription requests only, not {other:?}"),
            };
            self.answer(request.request_id, reply).await;
        }
    }
}

#[nervix_primitives::test]
async fn deleting_a_subscription_its_ended_session_held_releases_the_name() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    loopback.open("live", 1).await;
    loopback.end_exchange().await;
    let interrupted = loopback
        .client
        .next_subscription()
        .await
        .assured("the lost session reports the subscription's gap");
    assert!(matches!(interrupted, SubscriptionEvent::Interrupted(_)));

    let deleted = loopback
        .client
        .unsubscribe("live")
        .await
        .assured("a subscription no session holds is deleted without the server");
    assert!(deleted.succeeded(), "{}", deleted.message);
    assert_eq!(loopback.client.subscription_lifecycle(&name("live")), None);

    loopback.replace_exchange().await;
    loopback.open("live", 2).await;
    assert!(
        loopback.requests.try_recv().is_err(),
        "the deleted subscription is not restored on the next exchange"
    );
}

#[nervix_primitives::test]
async fn deleting_a_failed_delivery_whose_session_ended_releases_the_name() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    loopback.open("live", 1).await;
    let generation = loopback
        .client
        .inner
        .exchange
        .lock()
        .await
        .generation
        .clone();
    loopback
        .client
        .inner
        .events
        .emitters
        .desired
        .overflow(&subscription("live", 1), &generation);
    assert_eq!(
        loopback.client.subscription_lifecycle(&name("live")),
        Some(SubscriptionLifecycle::DeliveryFailed(subscription(
            "live", 1
        )))
    );
    loopback.end_exchange().await;

    let deleted = loopback
        .client
        .unsubscribe("live")
        .await
        .assured("a subscription no session holds is deleted without the server");
    assert!(deleted.succeeded(), "{}", deleted.message);
    assert_eq!(loopback.client.subscription_lifecycle(&name("live")), None);

    loopback.replace_exchange().await;
    loopback.open("live", 2).await;
}

#[nervix_primitives::test]
async fn deleting_a_subscription_whose_restoration_was_refused_needs_no_server() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    loopback.open("live", 1).await;
    loopback.replace_exchange().await;
    let interrupted = loopback
        .client
        .next_subscription()
        .await
        .assured("the lost session reports the subscription's gap");
    assert!(matches!(interrupted, SubscriptionEvent::Interrupted(_)));
    let restore = loopback.next_request().await;
    assert!(matches!(restore.request, ClientRequest::Subscribe(_)));
    loopback
        .answer(
            restore.request_id,
            refused(
                SubscriptionRefusal::Unavailable,
                "failed to subscribe to relay 'orders': it is not running",
            ),
        )
        .await;
    loopback
        .wait_for_lifecycle(
            "live",
            Some(SubscriptionLifecycle::Interrupted(subscription("live", 1))),
        )
        .await;

    let client = loopback.client.clone();
    let deleting = nervix_primitives::task::spawn(async move { client.unsubscribe("live").await });
    let deleted = loopback
        .serve_until(deleting)
        .await
        .assured("a subscription no session holds is deleted without the server");
    assert!(deleted.succeeded(), "{}", deleted.message);
    assert_eq!(loopback.client.subscription_lifecycle(&name("live")), None);
}

#[nervix_primitives::test(start_paused = true)]
async fn a_refused_restoration_is_repeated_after_a_growing_delay() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    loopback.open("live", 1).await;
    loopback.replace_exchange().await;
    let interrupted = loopback
        .client
        .next_subscription()
        .await
        .assured("the lost session reports the subscription's gap");
    assert!(matches!(interrupted, SubscriptionEvent::Interrupted(_)));

    let mut sent_at = Vec::new();
    let mut reported_waits = Vec::new();
    for _ in 0..3 {
        let restore = loopback.next_request().await;
        assert!(matches!(restore.request, ClientRequest::Subscribe(_)));
        sent_at.push(Instant::now());
        loopback
            .answer(
                restore.request_id,
                refused(
                    SubscriptionRefusal::Unavailable,
                    "relay 'orders' is starting",
                ),
            )
            .await;
        let reported = loopback
            .client
            .next_subscription()
            .await
            .assured("the refused restoration is reported");
        let SubscriptionEvent::RestorationFailed(failure) = reported else {
            panic!("a refused restoration is reported as such: {reported:?}");
        };
        assert_eq!(failure.subscription, subscription("live", 1));
        assert_eq!(failure.cause, SubscriptionRestorationCause::Unavailable);
        assert_eq!(failure.message, "relay 'orders' is starting");
        reported_waits.push(failure.wait);
        assert_eq!(
            loopback.client.subscription_lifecycle(&name("live")),
            Some(SubscriptionLifecycle::Interrupted(subscription("live", 1)))
        );
    }
    let mut intervals = Vec::new();
    for pair in sent_at.windows(2) {
        intervals.push(pair[1].duration_since(pair[0]));
    }
    assert_eq!(
        intervals,
        [Duration::from_secs(1), Duration::from_secs(2)],
        "each refusal on one exchange doubles the wait before the next attempt"
    );
    assert_eq!(
        reported_waits,
        [
            RestorationWait::Retry {
                after: Duration::from_secs(1)
            },
            RestorationWait::Retry {
                after: Duration::from_secs(2)
            },
            RestorationWait::Retry {
                after: Duration::from_secs(4)
            },
        ],
        "each report names the declared retry before the next attempt"
    );

    let restore = loopback.next_request().await;
    loopback
        .answer(restore.request_id, opened_reply(subscription("live", 2)))
        .await;
    loopback
        .wait_for_lifecycle(
            "live",
            Some(SubscriptionLifecycle::Active(subscription("live", 2))),
        )
        .await;
}

#[nervix_primitives::test(start_paused = true)]
async fn a_refused_restoration_waits_from_the_configured_backoff_up_to_its_ceiling() {
    let options = ConnectOptions {
        restoration_backoff: Duration::from_millis(250),
        restoration_max_backoff: Duration::from_millis(400),
        ..ConnectOptions::default()
    };
    let mut loopback =
        Loopback::configured(Some(domain("tenant")), ServerDirectory::default(), options);
    loopback.open("live", 1).await;
    loopback.replace_exchange().await;
    let interrupted = loopback
        .client
        .next_subscription()
        .await
        .assured("the lost session reports the subscription's gap");
    assert!(matches!(interrupted, SubscriptionEvent::Interrupted(_)));

    let mut sent_at = Vec::new();
    let mut reported_waits = Vec::new();
    for _ in 0..3 {
        let restore = loopback.next_request().await;
        assert!(matches!(restore.request, ClientRequest::Subscribe(_)));
        sent_at.push(Instant::now());
        loopback
            .answer(
                restore.request_id,
                refused(
                    SubscriptionRefusal::Unavailable,
                    "relay 'orders' is starting",
                ),
            )
            .await;
        let reported = loopback
            .client
            .next_subscription()
            .await
            .assured("the refused restoration is reported");
        let SubscriptionEvent::RestorationFailed(failure) = reported else {
            panic!("a refused restoration is reported as such: {reported:?}");
        };
        reported_waits.push(failure.wait);
    }
    let mut intervals = Vec::new();
    for pair in sent_at.windows(2) {
        intervals.push(pair[1].duration_since(pair[0]));
    }
    assert_eq!(
        intervals,
        [Duration::from_millis(250), Duration::from_millis(400)],
        "the waits start at the configured backoff and stop at the configured ceiling"
    );
    assert_eq!(
        reported_waits,
        [
            RestorationWait::Retry {
                after: Duration::from_millis(250)
            },
            RestorationWait::Retry {
                after: Duration::from_millis(400)
            },
            RestorationWait::Retry {
                after: Duration::from_millis(400)
            },
        ],
        "each report names the configured wait before the next attempt"
    );

    let restore = loopback.next_request().await;
    loopback
        .answer(restore.request_id, opened_reply(subscription("live", 2)))
        .await;
    loopback
        .wait_for_lifecycle(
            "live",
            Some(SubscriptionLifecycle::Active(subscription("live", 2))),
        )
        .await;
}

#[nervix_primitives::test]
async fn a_restoration_expects_the_schema_its_replaced_generation_announced() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    loopback.open("live", 1).await;
    loopback.replace_exchange().await;
    let restore = loopback.next_request().await;
    let ClientRequest::Subscribe(subscribe) = restore.request else {
        panic!("a restoration opens the subscription with a subscribe request");
    };
    assert_eq!(subscribe.statement, "CREATE SUBSCRIPTION live TO orders;");
    assert_eq!(
        subscribe.expected_schema,
        Some(orders_schema()),
        "a restoration expects the schema of the generation it replaces"
    );
}

/// Opens `live` and loses its session, so that the next exchange restores it, and returns the
/// restoration's request after the caller read the interruption.
async fn interrupted_restoration(loopback: &mut Loopback) -> nervix_client_wire::ClientMessage {
    loopback.open("live", 1).await;
    loopback.replace_exchange().await;
    let interrupted = loopback
        .client
        .next_subscription()
        .await
        .assured("the lost session reports the subscription's gap");
    assert!(matches!(interrupted, SubscriptionEvent::Interrupted(_)));
    let restore = loopback.next_request().await;
    assert!(matches!(restore.request, ClientRequest::Subscribe(_)));
    restore
}

#[nervix_primitives::test(start_paused = true)]
async fn a_restoration_refused_because_its_relay_is_gone_ends_the_subscription_as_removed() {
    let cases = [
        (
            SubscriptionRefusal::RelayNotFound,
            "stream 'orders' does not exist in domain 'tenant'",
        ),
        (
            SubscriptionRefusal::DomainNotFound,
            "domain 'tenant' does not exist",
        ),
    ];
    for (refusal, message) in cases {
        let mut loopback = Loopback::new(Some(domain("tenant")));
        let restore = interrupted_restoration(&mut loopback).await;
        loopback
            .answer(restore.request_id, refused(refusal, message))
            .await;
        let reported = loopback
            .client
            .next_subscription()
            .await
            .assured("the refused restoration ends the subscription");
        let SubscriptionEvent::Ended(ended) = reported else {
            panic!("a restoration refused as {refusal:?} ends the subscription: {reported:?}");
        };
        assert_eq!(ended.subscription, subscription("live", 1));
        assert_eq!(ended.reason, SubscriptionEndReason::RelayRemoved);
        assert_eq!(ended.message, message);
        assert_eq!(
            loopback.client.subscription_lifecycle(&name("live")),
            Some(SubscriptionLifecycle::Ended(subscription("live", 1)))
        );

        nervix_primitives::time::sleep(Duration::from_secs(60)).await;
        assert!(
            loopback.requests.try_recv().is_err(),
            "a restoration refused as {refusal:?} is never sent again"
        );
        let deleted = loopback
            .client
            .unsubscribe("live")
            .await
            .assured("an ended subscription is deleted without the server");
        assert!(deleted.succeeded(), "{}", deleted.message);
        assert_eq!(
            deleted.message,
            "subscription 'live' deleted; the server had already ended it"
        );
        assert_eq!(loopback.client.subscription_lifecycle(&name("live")), None);
    }
}

#[nervix_primitives::test]
async fn a_restoration_refused_because_its_relay_changed_ends_the_subscription_as_changed() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    let restore = interrupted_restoration(&mut loopback).await;
    let message = "relay 'orders' in domain 'tenant' was redefined, so it no longer announces the \
                   schema session subscription 'live' expects";
    loopback
        .answer(
            restore.request_id,
            refused(SubscriptionRefusal::RelayChanged, message),
        )
        .await;
    let reported = loopback
        .client
        .next_subscription()
        .await
        .assured("the refused restoration ends the subscription");
    let SubscriptionEvent::Ended(ended) = reported else {
        panic!("a restoration refused as RelayChanged ends the subscription: {reported:?}");
    };
    assert_eq!(ended.subscription, subscription("live", 1));
    assert_eq!(ended.reason, SubscriptionEndReason::RelayChanged);
    assert_eq!(ended.message, message);

    loopback.open("live", 2).await;
    assert_eq!(
        loopback.client.subscription_lifecycle(&name("live")),
        Some(SubscriptionLifecycle::Active(subscription("live", 2))),
        "subscribing again under the name opens a new generation under the current schema"
    );
}

#[nervix_primitives::test]
async fn a_restoration_whose_exchange_ends_unanswered_is_sent_again_on_the_next_exchange() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    loopback.open("live", 1).await;
    loopback.replace_exchange().await;
    let unanswered = loopback.next_request().await;
    assert!(matches!(unanswered.request, ClientRequest::Subscribe(_)));

    loopback.replace_exchange().await;
    let restore = loopback.next_request().await;
    assert!(
        matches!(restore.request, ClientRequest::Subscribe(_)),
        "the next exchange opens the subscription again"
    );
    loopback
        .answer(restore.request_id, opened_reply(subscription("live", 2)))
        .await;
    loopback
        .wait_for_lifecycle(
            "live",
            Some(SubscriptionLifecycle::Active(subscription("live", 2))),
        )
        .await;
}

#[nervix_primitives::test(start_paused = true)]
async fn an_unanswered_subscription_restoration_wakes_the_waiting_reader() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    loopback.open("live", 1).await;
    loopback.replace_exchange().await;
    let interrupted = loopback
        .client
        .next_subscription()
        .await
        .assured("the lost session reports the subscription's gap");
    assert!(matches!(interrupted, SubscriptionEvent::Interrupted(_)));
    let restore = loopback.next_request().await;
    assert!(matches!(restore.request, ClientRequest::Subscribe(_)));

    let client = loopback.client.clone();
    let reading = nervix_primitives::task::spawn(async move { client.next_subscription().await });
    let deadline = loopback
        .client
        .inner
        .connector
        .request_timeout()
        .checked_add(DEADLINE)
        .assured("two test deadlines add within Duration's range");
    let read = nervix_primitives::time::timeout(deadline, reading)
        .await
        .assured("the unanswered reopening wakes the subscription reader")
        .assured("the subscription reader completes");
    let failure = read.expect_err("the client knows no server to open another session on");
    assert!(
        matches!(failure.current_context(), crate::ClientError::SessionClosed),
        "{failure:?}"
    );
    assert_eq!(
        loopback.client.subscription_lifecycle(&name("live")),
        Some(SubscriptionLifecycle::Interrupted(subscription("live", 1)))
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_restoration_rejected_for_too_many_requests_is_sent_again_once_one_is_answered() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    loopback.open("live", 1).await;
    loopback.replace_exchange().await;
    let interrupted = loopback
        .client
        .next_subscription()
        .await
        .assured("the lost session reports the subscription's gap");
    assert!(matches!(interrupted, SubscriptionEvent::Interrupted(_)));
    let restore = loopback.next_request().await;
    loopback
        .answer(
            restore.request_id,
            ReplyBody::Rejected(nervix_client_wire::RequestRejected {
                rejection: nervix_client_wire::RequestRejection::TooManyRequestsInFlight,
                field: None,
                message: "the session already has 64 requests in flight".to_string(),
            }),
        )
        .await;
    let reported = loopback
        .client
        .next_subscription()
        .await
        .assured("the rejected restoration is reported");
    let SubscriptionEvent::RestorationFailed(failure) = reported else {
        panic!("a rejected restoration is reported as a failed restoration: {reported:?}");
    };
    assert_eq!(
        failure.cause,
        SubscriptionRestorationCause::Rejected(
            nervix_client_wire::RequestRejection::TooManyRequestsInFlight
        )
    );
    assert_eq!(
        failure.message,
        "the session already has 64 requests in flight"
    );
    assert_eq!(failure.wait, RestorationWait::RequestAnswered);
    nervix_primitives::time::sleep(Duration::from_secs(3600)).await;
    assert!(
        loopback.requests.try_recv().is_err(),
        "a full set of requests in flight is not retried on a timer"
    );

    loopback.answer_another_request();
    let restore = loopback.next_request().await;
    assert!(matches!(restore.request, ClientRequest::Subscribe(_)));
    loopback
        .answer(restore.request_id, opened_reply(subscription("live", 2)))
        .await;
    loopback
        .wait_for_lifecycle(
            "live",
            Some(SubscriptionLifecycle::Active(subscription("live", 2))),
        )
        .await;
}

#[nervix_primitives::test]
async fn a_deletion_waiting_on_a_creation_completes_when_its_session_ends() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    let client = loopback.client.clone();
    let creating = nervix_primitives::task::spawn(async move {
        client
            .subscribe(&SubscriptionRequest::new("live", "orders"))
            .await
    });
    let unanswered = loopback.next_request().await;
    assert!(matches!(unanswered.request, ClientRequest::Subscribe(_)));
    let client = loopback.client.clone();
    let deleting = nervix_primitives::task::spawn(async move { client.unsubscribe("live").await });
    loopback
        .wait_for_lifecycle("live", Some(SubscriptionLifecycle::Closing))
        .await;
    let repeated = loopback
        .client
        .unsubscribe("live")
        .await
        .assured("a second deletion is refused locally");
    assert!(!repeated.succeeded());
    assert_eq!(
        repeated.message,
        "subscription 'live' is already being deleted"
    );

    loopback.end_exchange().await;
    let deleted = deleting
        .await
        .assured("the delete task completes")
        .assured("the subscription ended with its session");
    assert!(deleted.succeeded());
    assert_eq!(
        deleted.message,
        "subscription 'live' closed with its session"
    );
    assert_eq!(loopback.client.subscription_lifecycle(&name("live")), None);
    assert!(
        creating.await.assured("the create task completes").is_err(),
        "a client with no server to reconnect to reports the lost session"
    );
}

/// Reads the failed restoration the client reports next.
async fn reported_failure(loopback: &Loopback) -> crate::SubscriptionRestorationFailure {
    let reported = loopback
        .client
        .next_subscription()
        .await
        .assured("the refused restoration is reported");
    let SubscriptionEvent::RestorationFailed(failure) = reported else {
        panic!("a refused restoration is reported as such: {reported:?}");
    };
    failure
}

#[nervix_primitives::test(start_paused = true)]
async fn an_announced_refusal_is_sent_again_only_when_the_server_announces_it() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    let restore = interrupted_restoration(&mut loopback).await;
    loopback
        .answer(
            restore.request_id,
            refused_until(
                SubscriptionRefusal::Unavailable,
                RefusalRecovery::Announced,
                "relay 'orders' is not running",
            ),
        )
        .await;
    let failure = reported_failure(&loopback).await;
    assert_eq!(failure.cause, SubscriptionRestorationCause::Unavailable);
    assert_eq!(failure.wait, RestorationWait::Announcement);
    nervix_primitives::time::sleep(Duration::from_secs(3600)).await;
    assert!(
        loopback.requests.try_recv().is_err(),
        "an announced refusal is not sent again on a timer"
    );

    loopback.announce(RefusedOpenKind::Subscription, restore.request_id);
    let again = loopback.next_request().await;
    assert!(matches!(again.request, ClientRequest::Subscribe(_)));
    loopback
        .answer(again.request_id, opened_reply(subscription("live", 2)))
        .await;
    loopback
        .wait_for_lifecycle(
            "live",
            Some(SubscriptionLifecycle::Active(subscription("live", 2))),
        )
        .await;
    assert_eq!(loopback.refused_opens_waiting(), 0);
}

#[nervix_primitives::test(start_paused = true)]
async fn announcements_between_the_refusal_and_the_wait_cost_one_more_attempt() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    let restore = interrupted_restoration(&mut loopback).await;
    let waiter = loopback
        .pending
        .lock()
        .answer(restore.request_id)
        .assured("the restoration waits for its reply");
    // A burst of announcements of the refused open, all before the restoration reads its refusal.
    for _ in 0..3 {
        loopback.announce(RefusedOpenKind::Subscription, restore.request_id);
    }
    waiter
        .send(refused_until(
            SubscriptionRefusal::Unavailable,
            RefusalRecovery::Announced,
            "relay 'orders' is not running",
        ))
        .assured("the restoration waits for its reply");
    let again = loopback.next_request().await;
    assert!(matches!(again.request, ClientRequest::Subscribe(_)));
    nervix_primitives::time::sleep(Duration::from_secs(3600)).await;
    assert!(
        loopback.requests.try_recv().is_err(),
        "the burst sent the restoration again exactly once"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_restoration_refused_in_a_transaction_is_sent_again_when_the_transaction_ends() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    let restore = interrupted_restoration(&mut loopback).await;
    // The client learned of its session's transaction before the refusal arrived.
    let emitters = loopback.client.inner.events.emitters.clone();
    emitters.publish_transaction(Some(super::open_transaction("tx-1", 0)));
    loopback
        .answer(
            restore.request_id,
            refused(
                SubscriptionRefusal::InTransaction,
                "the session holds a transaction",
            ),
        )
        .await;
    let failure = reported_failure(&loopback).await;
    assert_eq!(failure.cause, SubscriptionRestorationCause::InTransaction);
    assert_eq!(failure.wait, RestorationWait::TransactionEnd);

    emitters.publish_transaction(Some(super::open_transaction("tx-1", 1)));
    nervix_primitives::time::sleep(Duration::from_secs(3600)).await;
    assert!(
        loopback.requests.try_recv().is_err(),
        "nothing is sent while the transaction stays active"
    );
    emitters.publish_transaction(None);
    let again = loopback.next_request().await;
    assert!(
        matches!(again.request, ClientRequest::Subscribe(_)),
        "the end of the transaction sends the restoration again"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_restoration_refused_in_a_transaction_the_session_no_longer_holds_is_sent_again_at_once()
{
    let mut loopback = Loopback::new(Some(domain("tenant")));
    let restore = interrupted_restoration(&mut loopback).await;
    loopback
        .answer(
            restore.request_id,
            refused(
                SubscriptionRefusal::InTransaction,
                "the session holds a transaction",
            ),
        )
        .await;
    assert_eq!(
        reported_failure(&loopback).await.wait,
        RestorationWait::TransactionEnd
    );
    let again = loopback.next_request().await;
    assert!(
        matches!(again.request, ClientRequest::Subscribe(_)),
        "no transaction is open, so the wait is already over"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_restoration_waiting_for_its_transaction_stops_when_its_exchange_ends() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    let restore = interrupted_restoration(&mut loopback).await;
    let emitters = loopback.client.inner.events.emitters.clone();
    emitters.publish_transaction(Some(super::open_transaction("tx-1", 0)));
    loopback
        .answer(
            restore.request_id,
            refused(
                SubscriptionRefusal::InTransaction,
                "the session holds a transaction",
            ),
        )
        .await;
    assert_eq!(
        reported_failure(&loopback).await.wait,
        RestorationWait::TransactionEnd
    );
    assert!(!loopback.restorations_stopped());
    loopback.end_exchange().await;
    loopback
        .eventually(
            "the restoration stops with its exchange while the transaction stays open",
            Loopback::restorations_stopped,
        )
        .await;
}

#[nervix_primitives::test(start_paused = true)]
async fn deleting_a_subscription_whose_restoration_waits_for_an_announcement_leaves_no_waiter() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    let restore = interrupted_restoration(&mut loopback).await;
    loopback
        .answer(
            restore.request_id,
            refused_until(
                SubscriptionRefusal::Unavailable,
                RefusalRecovery::Announced,
                "relay 'orders' is not running",
            ),
        )
        .await;
    assert_eq!(
        reported_failure(&loopback).await.wait,
        RestorationWait::Announcement
    );
    assert_eq!(loopback.refused_opens_waiting(), 1);

    let client = loopback.client.clone();
    let deleting = nervix_primitives::task::spawn(async move { client.unsubscribe("live").await });
    let deleted = loopback
        .serve_until(deleting)
        .await
        .assured("a subscription no session holds is deleted without the server");
    assert!(deleted.succeeded(), "{}", deleted.message);
    loopback
        .eventually(
            "the deleted subscription's restoration withdraws its waiter",
            |loopback| loopback.refused_opens_waiting() == 0,
        )
        .await;
    loopback.announce(RefusedOpenKind::Subscription, restore.request_id);
    nervix_primitives::time::sleep(Duration::from_secs(3600)).await;
    assert!(
        loopback.requests.try_recv().is_err(),
        "a deleted subscription is not opened again"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_declared_retry_ends_at_once_when_the_subscription_is_deleted() {
    let options = ConnectOptions {
        restoration_backoff: Duration::from_secs(3600),
        restoration_max_backoff: Duration::from_secs(3600),
        ..ConnectOptions::default()
    };
    let mut loopback =
        Loopback::configured(Some(domain("tenant")), ServerDirectory::default(), options);
    let restore = interrupted_restoration(&mut loopback).await;
    loopback
        .answer(
            restore.request_id,
            refused(
                SubscriptionRefusal::InvalidFilter,
                "the filter does not compile",
            ),
        )
        .await;
    assert_eq!(
        reported_failure(&loopback).await.wait,
        RestorationWait::Retry {
            after: Duration::from_secs(3600)
        }
    );
    assert!(!loopback.restorations_stopped());
    let client = loopback.client.clone();
    let deleting = nervix_primitives::task::spawn(async move { client.unsubscribe("live").await });
    let deleted = loopback
        .serve_until(deleting)
        .await
        .assured("a subscription no session holds is deleted without the server");
    assert!(deleted.succeeded(), "{}", deleted.message);
    loopback
        .eventually(
            "the deleted subscription's restoration stops long before its declared retry",
            Loopback::restorations_stopped,
        )
        .await;
    assert!(
        loopback.requests.try_recv().is_err(),
        "a deleted subscription's declared retry sends nothing"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_restoration_waiting_for_an_announcement_stops_when_its_exchange_ends() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    let restore = interrupted_restoration(&mut loopback).await;
    loopback
        .answer(
            restore.request_id,
            refused_until(
                SubscriptionRefusal::Unavailable,
                RefusalRecovery::Announced,
                "relay 'orders' is not running",
            ),
        )
        .await;
    assert_eq!(
        reported_failure(&loopback).await.wait,
        RestorationWait::Announcement
    );
    loopback.end_exchange().await;
    loopback
        .eventually(
            "the restoration stops with its exchange",
            Loopback::restorations_stopped,
        )
        .await;
    loopback.replace_exchange().await;
    let reopened = loopback.next_request().await;
    assert!(
        matches!(reopened.request, ClientRequest::Subscribe(_)),
        "the next exchange opens the subscription again"
    );
}
