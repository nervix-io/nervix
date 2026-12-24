//! A refused subscription restoration's wait for the server's announcement, racing the
//! announcement, a burst of announcements and the deletion of the subscription.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Whether the production subscription follower registers for the announcement of its
//!   open before it sends the open, so an announcement that arrives between the refusal and the
//!   wait still ends the wait; whether a burst of announcements costs exactly one more attempt; and
//!   whether a follower whose subscription is deleted while it waits ends and leaves no waiter.
//! - **Depends on.** The production follower, restoration channel, exchange request registry with
//!   its refused-open waiters, and the desired subscriptions.
//! - **Must not know.** Network scheduling, server judgement or reference-count ordering.

use std::num::NonZeroU64;

use nervix_client_wire::{
    ClientFrame, EncodedFrame, RefusedOpenAvailable, RequestId, RowSchema, SessionLimits,
    SubscribeOutcome, SubscriptionHandle, SubscriptionOpened, SubscriptionType,
};
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_models::{
    CreateSubscription, RelayName, SubscriptionDeliveryBehavior, SubscriptionName,
};
use nervix_primitives::{
    sync::{blocking::Mutex as SyncMutex, mpsc},
    task,
};
use nervix_recovery::Discarded as _;

use super::*;
use crate::{
    exchange::{PendingReplies, SESSION_LIMITS},
    subscriptions::SubscriptionContract,
};

fn name() -> SubscriptionName {
    SubscriptionName::parse("watch").assured("a literal subscription name")
}

fn contract() -> SubscriptionContract {
    SubscriptionContract {
        domain: DomainName::parse("tenant").assured("a literal domain name"),
        create: CreateSubscription {
            name: name(),
            relay: RelayName::parse("events").assured("a literal relay name"),
            delivery_behavior: SubscriptionDeliveryBehavior::Dropping,
            batch_sample_rate: None,
            where_clause: None,
        },
        subscription_type: SubscriptionType::Row,
    }
}

/// The reply that opened generation `generation` of the subscription.
fn opened(generation: NonZeroU64) -> SubscriptionOpened {
    SubscriptionOpened {
        subscription: SubscriptionHandle {
            name: name(),
            generation,
        },
        domain: DomainName::parse("tenant").assured("a literal domain name"),
        relay: RelayName::parse("events").assured("a literal relay name"),
        subscription_type: SubscriptionType::Row,
        schema: RowSchema {
            fields: Vec::new(),
            parametrization: None,
        },
    }
}

fn refused_until_announced() -> ReplyBody {
    ReplyBody::Subscribe(SubscribeOutcome {
        disposition: SubscribeDisposition::Refused {
            refusal: SubscriptionRefusal::Unavailable,
            recovery: RefusalRecovery::Announced,
        },
        message: "relay 'events' is not running".to_string(),
        diagnostics: Vec::new(),
    })
}

fn reopened() -> ReplyBody {
    ReplyBody::Subscribe(SubscribeOutcome {
        disposition: SubscribeDisposition::Opened(Box::new(opened(
            NonZeroU64::new(2).assured("two is non-zero"),
        ))),
        message: String::new(),
        diagnostics: Vec::new(),
    })
}

/// An interrupted subscription whose restoration a production follower sends on an exchange the
/// check serves by hand.
struct Restoring {
    desired: DesiredSubscriptions,
    generation: Arc<()>,
    pending: Arc<SyncMutex<PendingReplies>>,
    frames: mpsc::Receiver<EncodedFrame<ClientFrame>>,
    follower: task::JoinHandle<()>,
}

impl Restoring {
    /// Interrupts an opened subscription and starts its restoration on a new exchange: the
    /// follower sends the subscribe and follows it, as a reconnect's restoration does.
    fn start() -> Self {
        let desired = DesiredSubscriptions::new();
        let first = Arc::new(());
        let creation = desired
            .begin(contract(), first.clone())
            .verified("the registry starts empty");
        desired.created(&creation, Some(&opened(NonZeroU64::MIN)));
        desired.ended(&first);
        let generation = Arc::new(());
        let attempt = desired
            .restore(generation.clone())
            .pop()
            .verified("the interrupted subscription is restored");
        let pending = Arc::new(SyncMutex::new(PendingReplies::new()));
        let (frames, sent) = mpsc::channel(4);
        let channel = RestorationChannel {
            requests: Arc::new(ExchangeRequests {
                limits: SessionLimits::DEFAULT,
                frames,
                pending: pending.clone(),
                poison: crate::poison::Poison::default(),
            }),
            // Every timer under a year ends at once in a Shuttle check; the request's silence must
            // never be the event that ends a wait here.
            request_timeout: Duration::MAX,
            backoff: RestorationBackoff::of(ClientCapabilities::default()),
            transaction: watch::channel(None).0,
        };
        let follower = SubscriptionFollower {
            channel: channel.clone(),
            desired: desired.clone(),
            generation: generation.clone(),
        };
        let follower = task::spawn(async move {
            let sent = channel
                .send(ClientRequest::Subscribe(attempt.request()))
                .await;
            follower.run(attempt, sent).await;
        });
        Self {
            desired,
            generation,
            pending,
            frames: sent,
            follower,
        }
    }

    /// The next subscribe the follower sends, by its request identity.
    async fn next_subscribe(&mut self) -> RequestId {
        let frame = self
            .frames
            .recv()
            .await
            .assured("the follower keeps the exchange's sender while it runs");
        let frame = frame
            .verify(&SESSION_LIMITS)
            .assured("a request the client encoded verifies");
        let message = ClientMessage::decode(&frame).assured("a request the client encoded decodes");
        assert!(matches!(message.request, ClientRequest::Subscribe(_)));
        message.request_id
    }

    /// Answers `request` the way the reader does when its reply arrives.
    fn answer(&self, request: RequestId, body: ReplyBody) {
        let waiter = self.pending.lock().answer(request);
        if let Some(waiter) = waiter {
            waiter
                .send(body)
                .discarded("a follower that stopped waiting no longer reads its reply");
        }
    }

    /// Announces `request` the way the reader does when the server's announcement arrives.
    fn announce(pending: &SyncMutex<PendingReplies>, request: RequestId) {
        pending.lock().announce_refused_open(RefusedOpenAvailable {
            kind: RefusedOpenKind::Subscription,
            request_id: request,
        });
    }

    /// Waits for the follower to end, and checks that it left no waiter for an announcement.
    async fn ended(self) -> mpsc::Receiver<EncodedFrame<ClientFrame>> {
        self.follower
            .await
            .assured("the follower only follows its restoration");
        assert_eq!(
            self.pending.lock().refused_opens_waiting(),
            0,
            "an ended restoration leaves no waiter for an announcement"
        );
        self.frames
    }
}

/// The server refuses the restoration until it announces it, and announces it while the follower
/// reads the refusal: before the follower waits, as it waits, or after. The follower registered for
/// the announcement before it sent the subscribe, so the announcement always ends its wait, and the
/// subscribe it sends again opens the subscription.
#[test]
fn shuttle_an_announcement_racing_the_refusal_ends_the_restorations_wait() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let mut restoring = Restoring::start();
            let first = restoring.next_subscribe().await;
            let announcing = {
                let pending = restoring.pending.clone();
                task::spawn(async move { Restoring::announce(&pending, first) })
            };
            restoring.answer(first, refused_until_announced());
            announcing
                .await
                .assured("the announcing side only announces");
            let again = restoring.next_subscribe().await;
            assert_ne!(
                again, first,
                "the restoration is sent again under a new request"
            );
            restoring.answer(again, reopened());
            let mut frames = restoring.ended().await;
            assert!(
                frames.try_recv().is_err(),
                "an opened restoration sends nothing more"
            );
        });
    });
}

/// A burst of announcements of the refused open, racing the refusal, costs exactly one more
/// attempt: the registry hands the waiter one announcement and forgets it.
#[test]
fn shuttle_a_burst_of_announcements_costs_one_more_attempt() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let mut restoring = Restoring::start();
            let first = restoring.next_subscribe().await;
            let bursting = {
                let pending = restoring.pending.clone();
                task::spawn(async move {
                    for _ in 0..3 {
                        Restoring::announce(&pending, first);
                        task::yield_now().await;
                    }
                })
            };
            restoring.answer(first, refused_until_announced());
            let again = restoring.next_subscribe().await;
            bursting.await.assured("the bursting side only announces");
            restoring.answer(again, reopened());
            let mut frames = restoring.ended().await;
            assert!(
                frames.try_recv().is_err(),
                "the burst sent the restoration again exactly once"
            );
        });
    });
}

/// The caller deletes the subscription while its refused restoration reads the refusal or waits
/// for the announcement. The follower ends without sending the restoration again and leaves no
/// waiter behind, and an announcement after it ended reaches nobody.
#[test]
fn shuttle_deleting_a_subscription_whose_restoration_waits_leaves_no_waiter() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let mut restoring = Restoring::start();
            let first = restoring.next_subscribe().await;
            let deleting = {
                let desired = restoring.desired.clone();
                let generation = restoring.generation.clone();
                task::spawn(async move { desired.cancel(&name(), generation) })
            };
            restoring.answer(first, refused_until_announced());
            let cancellation = deleting.await.assured("the deleting side only deletes");
            let desired = restoring.desired.clone();
            let pending = restoring.pending.clone();
            let mut frames = restoring.ended().await;
            if let crate::subscriptions::Cancellation::Delete(attempt) = cancellation {
                assert!(
                    !desired.deletion_waits(&attempt),
                    "the restoration the deletion waited for is resolved"
                );
            }
            Restoring::announce(&pending, first);
            assert!(
                frames.try_recv().is_err(),
                "a deleted subscription's restoration is not sent again"
            );
        });
    });
}
