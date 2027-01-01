//! Relay boundary tests.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests for how a batch enters a relay on this node, who reads it, what its
//!   source learns, and what a hold, a stop or a drop makes of it.
//! - **Depends on.** The runtime relay boundary and its test fixtures.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use ahash::HashMap;
use arrow_array::Array;
use nervix_interconnect::{
    BranchDecisionKind, EntityGatePurpose, RelayPayload, RoutedRelayBatch, RoutedSessions,
    SessionHandOver,
};
use nervix_models::{
    AckMode, ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName, CreateRelay,
    CreateSchema, DomainName, ModelKind, ModelName, NodeRef, ParametrizerName, ParseAsType,
    RelayName, RelayParametrization, RemoteAckRegistration, ScheduledDomain, SchemaName, Timestamp,
};
use nervix_primitives::{
    sync::{Arc, StdArc},
    time::{Instant, timeout},
};
use nonzero_ext::nonzero;

use super::{
    relay_sending::{NotEntered, Reached},
    relay_unit::ReadersElsewhere,
    remote_dispatch::RemoteRelayDecodeError,
    test_fixtures::counted_branch,
    *,
};
use crate::{
    runtime_ack::{AckOutcome, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

#[path = "relay_boundary_tests/fixtures.rs"]
pub(super) mod fixtures;
use fixtures::{RelayUnderTest, routed_to};

/// A batch for a detached reader on a node this one cannot reach is reported with the whole chain
/// of causes, and refuses nothing to its producer.
#[nervix_primitives::test(start_paused = true)]
async fn runtime_report_chain_detached_relay_delivery_log() {
    use crate::runtime::report_observer::ReportLogObserver;

    let runtime = Runtime::default();
    let local = named("node-1");
    attach_loopback_cluster(&runtime, &local).await;
    let dispatcher = runtime
        .inner
        .remote_dispatcher
        .load_full()
        .assured("the loopback cluster installs its dispatcher");
    dispatcher
        .interconnect
        .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
        .await;
    let mut elsewhere = RemoteRuntimeConsumers::default();
    elsewhere.add(
        Some(&named("node-2")),
        &test_reader("audit"),
        AckMode::Detached,
        ReadUnits::Every,
    );
    let services = RelayBoundaryServices::new(
        RelayBoundaryFanout::unparametrized_with_capacity(NonZeroUsize::MIN),
        &elsewhere,
        Some(dispatcher),
        RelayPartitioning::Whole,
        Arc::new(crate::runtime_ack::AckRootTracker::default()),
    );
    services.replace_owner_routes(&RelayOwnerRoutes::single(local), RouteChange::Planned);
    let mut logs = ReportLogObserver::new();
    let observed = logs.observe_thread();
    runtime
        .ingest_stream_boundary_message(
            &domain("default"),
            &named("orders"),
            &services,
            &valued_batch(None, 1, AckSet::empty()),
        )
        .await
        .assured("a detached delivery reports its failure without refusing the producer's batch");
    services.fanout.settle_forwards().await;
    drop(observed);
    // A transport that is shutting down starts no exchange, so the delivery reports that it never
    // reached its receiver, with the send failure beneath, and asks that receiver nothing.
    assert_eq!(
        logs.next("failed to deliver a relay batch to the node that reads it")
            .fields["error"],
        "relay delivery 0 never reached node 'node-2': failed to send a remote payload to node \
         'node-2': transport is shutting down"
    );
}

/// A batch that a reader here has not taken keeps its relay from counting as drained.
#[nervix_primitives::test]
async fn a_batch_a_reader_has_not_taken_remains_visible_in_entity_drain_status() {
    let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
    let mut reader = relay.reader("reader", AckMode::Attached);
    relay.runtime.inner.relay_boundary_fanouts.insert(
        DomainNodeRef::node_in(relay.domain.clone(), ModelKind::Relay, relay.relay.clone()),
        relay.services.fanout.clone(),
    );
    relay
        .send(&quiesce_test_batch())
        .await
        .expect("the relay has room for the batch");
    let status = || {
        relay.runtime.entity_drain_status(
            &relay.domain,
            std::slice::from_ref(&relay.relay),
            &nervix_models::EntityGateTargets::Entities(Vec::new()),
            EntityGatePurpose::ModelAlteration,
        )
    };

    assert_eq!(status().buffered_relay_batches, 1);
    assert!(!status().is_drained());
    assert!(matches!(reader.try_recv(), RelayTryRecv::Batch(_)));
    assert_eq!(status().buffered_relay_batches, 0);
}

/// Batches reach a relay's owner on another node by a channel of their branch's part. It stays while
/// the owner stays, and another owner gets another channel.
#[test]
fn a_relay_that_gets_another_owner_ends_its_batches_way_to_the_former_one() {
    let services = test_relay_boundary_services();
    let owned_by = |node: &str| {
        services.replace_owner_routes(&RelayOwnerRoutes::single(named(node)), RouteChange::Planned);
    };
    let unit = services
        .unit(Unit::SINGLE)
        .expect("an unparametrized relay is one unit");
    let bound = services
        .bind_part(&None, None)
        .expect("an unparametrized relay has its part");
    owned_by("node-2");
    let former = bound.part().ingress(&unit.owner_route());

    owned_by("node-2");
    assert!(StdArc::ptr_eq(
        &former,
        &bound.part().ingress(&unit.owner_route())
    ));
    assert!(!former.cancellation().is_cancelled());

    owned_by("node-3");
    assert!(former.cancellation().is_cancelled());
    let next = bound.part().ingress(&unit.owner_route());
    assert!(!next.cancellation().is_cancelled());
    assert!(!StdArc::ptr_eq(&former, &next));
}

/// A relay that ends answers every batch as its end says, whether the batch is inside, its producer
/// waits for a place or it arrives afterwards. When the domain stops, each is refused, so that its
/// source sends it again. When the relay was dropped, each counts as done.
#[rstest::rstest]
#[case::stopped(false)]
#[case::dropped(true)]
#[nervix_primitives::test]
async fn a_relay_that_ends_answers_every_batch_alike(#[case] dropped: bool) {
    let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
    let _reader = relay.reader("reader", AckMode::Attached);
    let batches = [1, 2, 3].map(|value| {
        let (acks, completion) = AckSet::root();
        (valued_batch(None, value, acks.clone()), acks, completion)
    });
    let [inside, waiting, late] = batches;
    relay
        .send(&inside.0)
        .await
        .expect("the relay has room for one batch");
    inside.1.ack_success();
    let mut sending = std::pin::pin!(relay.send(&waiting.0));
    assert!(
        futures_util::poll!(sending.as_mut()).is_pending(),
        "a batch nobody has taken holds the relay's one place"
    );

    if dropped {
        relay.services.mark_dropped();
        relay.services.fanout.end_execution(RelayEnd::Dropped);
    } else {
        relay.services.fanout.end_execution(RelayEnd::Stopped);
    }

    for (sent, acks) in [
        (sending.await, waiting.1),
        (relay.send(&late.0).await, late.1),
    ] {
        match sent {
            Ok(()) => {
                assert!(dropped, "a stopped relay takes no batch");
                acks.ack_success();
            }
            Err(rejection) => {
                assert!(!dropped, "a dropped relay counts every batch as done");
                assert!(
                    matches!(
                        rejection.cause.current_context(),
                        RelayRefusal::ServiceLifetimeEnded
                    ),
                    "{:#}",
                    rejection.cause
                );
            }
        }
    }
    for completion in [inside.2, waiting.2, late.2] {
        let outcome = source_answer(completion).await;
        if dropped {
            assert_eq!(outcome, AckOutcome::Ack);
        } else {
            assert_eq!(
                outcome,
                AckOutcome::NoAck("relay service lifetime ended".to_string())
            );
        }
    }
}

/// The source of a batch learns that it is done when the reader that took it is, not when the relay
/// took it in.
#[nervix_primitives::test]
async fn a_source_hears_of_its_batch_once_the_attached_reader_completed_it() {
    let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
    let mut reader = relay.reader("reader", AckMode::Attached);
    let (acks, completion) = AckSet::root();
    relay
        .send(&valued_batch(None, 1, acks.clone()))
        .await
        .expect("the relay has room for the batch");
    acks.ack_success();
    let mut completion = std::pin::pin!(completion.wait());
    assert!(
        futures_util::poll!(completion.as_mut()).is_pending(),
        "a batch inside the relay is not done"
    );

    let taken = reader.recv().await.expect("the relay keeps its reader");
    assert!(
        futures_util::poll!(completion.as_mut()).is_pending(),
        "a batch its reader works on is not done"
    );
    taken.ack_success();
    assert_eq!(
        timeout(Duration::from_secs(5), completion)
            .await
            .expect("the reader's completion resolves the acknowledgement"),
        AckOutcome::Ack
    );
}

/// A swap closes a relay's gates and waits for every sender that passed them before. A producer
/// that waits for its turn is not one of them: it waits for a reader to free the relay's place, and
/// that reader may be what the swap replaces while the gates are closed. Once the gates open, every
/// batch enters in the order its producer arrived, and none is refused.
#[nervix_primitives::test]
async fn a_swap_fence_completes_while_producers_wait_for_their_turn() {
    let relay = Arc::new(RelayUnderTest::with_places(NonZeroUsize::MIN));
    let mut reader = relay.reader("reader", AckMode::Attached);
    let mut completions = Vec::new();
    let mut producers = Vec::new();
    for value in 1..=3 {
        let (acks, completion) = AckSet::root();
        completions.push(completion);
        let batch = valued_batch(None, value, acks.clone());
        let producing = relay.clone();
        producers.push(nervix_primitives::task::spawn(async move {
            let sent = producing.send(&batch).await;
            // The producer's own share of the batch, as a route resolves it after its dispatch.
            acks.ack_success();
            sent.is_ok()
        }));
        // Each producer has its place in the line before the next one arrives.
        let arrived = usize::try_from(value).expect("the test sends a few batches");
        timeout(Duration::from_secs(5), async {
            loop {
                let places = relay.places();
                if places.taken + places.waiting == arrived {
                    break;
                }
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .expect("the producer's batch enters or its producer waits");
    }
    assert_eq!((relay.places().taken, relay.places().waiting), (1, 2));

    let mut hold = relay.services.fanout.engage_hold(
        None,
        RelayHold::EntriesAndArrivals,
        Instant::now() + Duration::from_secs(5),
        "local scheduled node swap",
    );
    for lease in &mut hold {
        assert!(
            lease.wait_quiescent().await,
            "the swap waited for a producer that waits for a reader the swap may replace"
        );
    }
    let first = reader.recv().await.expect("the relay keeps its reader");
    assert_eq!(value_of(&first), 1);
    first.ack_success();
    assert!(
        matches!(reader.try_recv(), RelayTryRecv::Empty),
        "a producer whose turn it is waits at the closed gate"
    );
    drop(hold);

    for expected in 2..=3 {
        let next = timeout(Duration::from_secs(5), reader.recv())
            .await
            .expect("each batch reaches the reader once the gates open")
            .expect("the relay keeps its reader");
        assert_eq!(value_of(&next), expected);
        next.ack_success();
    }
    for producer in producers {
        assert!(
            producer.await.expect("the producer task joins"),
            "the hold refuses no batch"
        );
    }
    for completion in completions {
        assert_eq!(source_answer(completion).await, AckOutcome::Ack);
    }
}

/// A swap that replaces a relay's reader keeps every batch out of the relay. A producer's batch
/// waits for it, then reaches the reader the swap installed; it is never refused because the relay
/// was being changed.
#[nervix_primitives::test]
async fn a_batch_waits_for_a_swap_and_reaches_the_reader_it_installed() {
    let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
    let previous = relay.reader("previous", AckMode::Attached);
    let swap = relay.held(RelayHold::EntriesAndArrivals).await;
    let (acks, completion) = AckSet::root();
    let batch = valued_batch(None, 1, acks.clone());
    let mut sending = std::pin::pin!(relay.send(&batch));
    assert!(
        futures_util::poll!(sending.as_mut()).is_pending(),
        "a producer's batch waits while the swap holds the relay"
    );

    drop(previous);
    relay
        .services
        .fanout
        .withdraw_reader(&test_reader("previous"));
    let mut installed = relay.reader("installed", AckMode::Attached);
    drop(swap);

    timeout(Duration::from_secs(5), sending)
        .await
        .expect("the end of the swap lets the batch in")
        .expect("the relay takes the batch");
    acks.ack_success();
    installed
        .recv()
        .await
        .expect("the installed reader gets the batch")
        .ack_success();
    assert_eq!(source_answer(completion).await, AckOutcome::Ack);
}

/// A batch the relay took stays where it is while a swap replaces the task that reads it, because
/// the swap holds the reader's registration until the task's successor reads. The successor reads
/// the batch, and its source never learns of the swap.
#[nervix_primitives::test]
async fn a_batch_inside_the_relay_is_read_after_the_swap_that_replaced_its_readers_task() {
    let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
    let previous = relay.reader("consumer", AckMode::Attached);
    let (acks, completion) = AckSet::root();
    relay
        .send(&valued_batch(None, 1, acks.clone()))
        .await
        .expect("the relay takes the batch");
    acks.ack_success();

    let kept = relay.kept_readers();
    let swap = relay.held(RelayHold::EntriesAndArrivals).await;
    drop(previous);
    let mut successor = relay.reader("consumer", AckMode::Attached);
    assert_eq!(
        relay.places().taken,
        1,
        "the batch keeps its place through the swap"
    );
    drop(kept);
    drop(swap);

    let batch = successor
        .recv()
        .await
        .expect("the successor reads what the task before it left");
    assert_eq!(value_of(&batch), 1);
    batch.ack_success();
    assert_eq!(source_answer(completion).await, AckOutcome::Ack);
}

/// A swap keeps what a stopped reader left for the one that reads after it. When nobody comes, as
/// after a swap that failed and could not be undone, the end of the swap refuses what is left and
/// frees the relay for its senders.
#[nervix_primitives::test]
async fn what_a_stopped_reader_left_is_refused_when_nobody_reads_after_it() {
    let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
    let previous = relay.reader("consumer", AckMode::Attached);
    let (acks, completion) = AckSet::root();
    relay
        .send(&valued_batch(None, 1, acks.clone()))
        .await
        .expect("the relay takes the batch");
    acks.ack_success();

    let kept = relay.kept_readers();
    drop(previous);
    let mut completion = std::pin::pin!(completion.wait());
    assert!(
        futures_util::poll!(completion.as_mut()).is_pending(),
        "the batch waits for whoever reads next"
    );
    assert_eq!(relay.places().taken, 1);

    drop(kept);
    assert_eq!(
        timeout(Duration::from_secs(5), completion)
            .await
            .expect("nobody comes to read the batch any more"),
        AckOutcome::NoAck("the relay's reader ended before it took the batch".to_string())
    );
    assert_eq!(relay.places().taken, 0);
}

/// An attached reader that ended, although no change replaces it, holds back no sender. What it had
/// not taken is refused. So is every later batch, before any other reader gets it: its source sends
/// the records again, and a reader that had them already would see them twice.
#[nervix_primitives::test]
async fn an_attached_reader_that_ended_holds_back_no_sender_and_its_batches_are_refused() {
    let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
    let ending = relay.reader("ending", AckMode::Attached);
    let mut staying = relay.reader("staying", AckMode::Attached);
    let (inside, inside_completion) = AckSet::root();
    relay
        .send(&valued_batch(None, 1, inside.clone()))
        .await
        .expect("the relay has room for one batch");
    inside.ack_success();
    staying
        .recv()
        .await
        .expect("the relay keeps the reader that stays")
        .ack_success();
    let (waiting, waiting_completion) = AckSet::root();
    let next = valued_batch(None, 2, waiting);
    let mut sending = std::pin::pin!(relay.send(&next));
    assert!(
        futures_util::poll!(sending.as_mut()).is_pending(),
        "the reader that has not taken the first batch holds the relay's one place"
    );

    drop(ending);
    let rejection = timeout(Duration::from_secs(5), sending)
        .await
        .expect("a reader that ended holds back no sender")
        .expect_err("records that one of their readers would never complete are refused");
    assert!(
        matches!(rejection.cause.current_context(), RelayRefusal::ReaderEnded),
        "{:#}",
        rejection.cause
    );
    for completion in [inside_completion, waiting_completion] {
        assert_eq!(
            source_answer(completion).await,
            AckOutcome::NoAck("the relay's reader ended before it took the batch".to_string())
        );
    }
    assert!(
        matches!(staying.try_recv(), RelayTryRecv::Empty),
        "no reader gets a batch that is refused"
    );
    assert_eq!(relay.places().taken, 0);
}

/// Even when an attached runtime reader has ended and its batch is refused before any other
/// runtime consumer sees it, a session subscription on the relay still observes the batch without
/// holding a branch place.
#[nervix_primitives::test]
async fn a_session_subscription_still_observes_a_batch_after_an_attached_reader_ends() {
    let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
    drop(relay.reader("ending", AckMode::Attached));
    let mut staying = relay.reader("staying", AckMode::Attached);
    let mut subscription = relay.services.subscription_receiver();

    let (acks, completion) = AckSet::root();
    let batch = valued_batch(None, 7, acks);
    let rejection = relay
        .send(&batch)
        .await
        .expect_err("the dead attached reader refuses the batch");
    assert!(matches!(
        rejection.cause.current_context(),
        RelayRefusal::ReaderEnded
    ));
    assert_eq!(
        source_answer(completion).await,
        AckOutcome::NoAck(RelayRefusal::ReaderEnded.to_string())
    );
    assert!(
        matches!(staying.try_recv(), RelayTryRecv::Empty),
        "no other runtime consumer receives the refused batch"
    );
    let observed = timeout(Duration::from_secs(5), subscription.next())
        .await
        .expect("the session subscription receives the offered batch")
        .expect("the subscription stays open");
    let SubscribedBatch::Offered(observed) = observed else {
        panic!("a batch offered past a dead attached reader arrives as offered");
    };
    assert_eq!(
        observed.record_batch().num_rows(),
        1,
        "the session subscription still observes the batch"
    );
    assert_eq!(relay.places().taken, 0);
}

/// A detached reader that ended costs the other readers and the source nothing. The node reports
/// that it misses a batch.
#[nervix_primitives::test]
async fn a_detached_reader_that_ended_costs_the_others_nothing() {
    use crate::runtime::report_observer::ReportLogObserver;

    let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
    drop(relay.reader("audit", AckMode::Detached));
    let mut reader = relay.reader("reader", AckMode::Attached);
    let (acks, completion) = AckSet::root();
    let batch = valued_batch(None, 1, acks.clone());
    let mut logs = ReportLogObserver::new();

    logs.observe(relay.send(&batch))
        .await
        .expect("the relay takes the batch for the reader that is there");
    acks.ack_success();
    reader
        .recv()
        .await
        .expect("the relay keeps its reader")
        .ack_success();

    assert_eq!(source_answer(completion).await, AckOutcome::Ack);
    assert_eq!(relay.places().taken, 0);
    let report = logs.next("detached runtime consumer receiver is unavailable");
    assert_eq!(report.fields["relay"], "\"orders\"");
}

/// A domain that stops takes nothing more into its relays before any of its tasks ends. What a
/// relay took stays for its readers, which read it before they end. A producer that waits for its
/// turn is refused, and so is one that comes later, so that their sources send the batches again.
#[nervix_primitives::test]
async fn a_relay_that_takes_nothing_more_leaves_what_it_took_to_its_readers() {
    let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
    let mut reader = relay.reader("reader", AckMode::Attached);
    let (acks, completion) = AckSet::root();
    relay
        .send(&valued_batch(None, 1, acks.clone()))
        .await
        .expect("the relay has room for one batch");
    acks.ack_success();
    let waiting = valued_batch(None, 2, AckSet::empty());
    let mut sending = std::pin::pin!(relay.send(&waiting));
    assert!(
        futures_util::poll!(sending.as_mut()).is_pending(),
        "a batch nobody has taken holds the relay's one place"
    );

    relay.services.stop_taking();

    let late = valued_batch(None, 3, AckSet::empty());
    for sent in [sending.await, relay.send(&late).await] {
        let rejection = sent.expect_err("a relay that stops takes no batch");
        assert!(
            matches!(
                rejection.cause.current_context(),
                RelayRefusal::ServiceLifetimeEnded
            ),
            "{:#}",
            rejection.cause
        );
    }
    let taken = reader.recv().await.expect("the relay keeps its reader");
    assert_eq!(value_of(&taken), 1);
    taken.ack_success();
    assert_eq!(source_answer(completion).await, AckOutcome::Ack);
    assert!(matches!(reader.try_recv(), RelayTryRecv::Empty));
}

/// A hold that waits for the relay to empty keeps out only what enters the relay. A batch that its
/// owner on another node counts goes on to its reader here, or the hold would wait for a batch that
/// waits for the hold. A swap that replaces the reader keeps that batch out as well.
#[nervix_primitives::test]
async fn a_routed_batch_passes_a_hold_that_empties_the_relay_and_waits_for_a_swap() {
    let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
    let mut reader = relay.reader("consumer", AckMode::Detached);
    let named = [routed_to("consumer", AckMode::Detached)];

    let emptying = relay.held(RelayHold::Entries).await;
    let first = valued_batch(None, 1, AckSet::empty());
    assert_eq!(
        timeout(Duration::from_secs(5), relay.route(&first, &named))
            .await
            .expect("a routed batch does not wait for a hold that empties the relay"),
        Ok(Reached::All)
    );
    let taken = reader.recv().await.expect("the relay keeps its reader");
    assert_eq!(value_of(&taken), 1);
    drop(emptying);

    let swap = relay.held(RelayHold::EntriesAndArrivals).await;
    let second = valued_batch(None, 2, AckSet::empty());
    let mut routing = std::pin::pin!(relay.route(&second, &named));
    assert!(
        futures_util::poll!(routing.as_mut()).is_pending(),
        "a routed batch waits while a swap replaces the relay's readers"
    );
    assert_eq!(
        relay.services.fanout.outstanding_work_len(),
        0,
        "the node that routed the batch counts it while it waits"
    );
    drop(swap);
    assert_eq!(
        timeout(Duration::from_secs(5), routing)
            .await
            .expect("the end of the swap lets the batch in"),
        Ok(Reached::All)
    );
    let taken = reader.recv().await.expect("the relay keeps its reader");
    assert_eq!(value_of(&taken), 2);
}

#[nervix_primitives::test]
async fn relay_dispatch_detaches_subscription_delivery_from_ack_chain() {
    let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
    let mut subscription = relay.services.subscription_receiver();
    let mut reader = relay.reader("reader", AckMode::Attached);
    let (acks, completion) = AckSet::root();
    let sent = valued_batch(None, 42, acks.clone());

    relay.send(&sent).await.expect("the relay has room");

    let shown = subscription
        .recv()
        .await
        .expect("the subscription gets the batch");
    assert!(shown.acks.iter().all(AckSet::is_empty));
    acks.ack_success();
    reader
        .recv()
        .await
        .expect("the attached reader gets the batch")
        .ack_success();

    assert_eq!(source_answer(completion).await, AckOutcome::Ack);
    drop(shown);
}

#[nervix_primitives::test]
async fn relay_dispatch_detaches_detached_runtime_consumers_from_ack_chain() {
    let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
    let mut reader = relay.reader("reader", AckMode::Detached);
    let (acks, completion) = AckSet::root();
    let sent = valued_batch(None, 52, acks.clone());

    relay.send(&sent).await.expect("the relay has room");
    acks.ack_success();

    let taken = reader
        .recv()
        .await
        .expect("the detached reader gets the batch");
    assert!(taken.acks.iter().all(AckSet::is_empty));
    assert_eq!(source_answer(completion).await, AckOutcome::Ack);
}

#[nervix_primitives::test]
async fn a_batch_completes_once_every_attached_reader_completed_its_own() {
    let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
    let mut first = relay.reader("first", AckMode::Attached);
    let mut second = relay.reader("second", AckMode::Attached);
    let (acks, completion) = AckSet::root();
    let sent = valued_batch(None, 52, acks.clone());

    relay.send(&sent).await.expect("the relay has room");
    acks.ack_success();
    first
        .recv()
        .await
        .expect("the first reader gets the batch")
        .ack_success();
    let mut completion = std::pin::pin!(completion.wait());
    assert!(
        futures_util::poll!(completion.as_mut()).is_pending(),
        "the second reader has not taken the batch"
    );
    second
        .recv()
        .await
        .expect("the second reader gets the batch")
        .ack_success();
    assert_eq!(
        timeout(Duration::from_secs(5), completion)
            .await
            .expect("both readers completed the batch"),
        AckOutcome::Ack
    );
}

/// A producer bound to one branch hands its batches to that branch's part, which every reader of the
/// relay reads.
#[nervix_primitives::test]
async fn a_producer_of_one_branch_reaches_every_reader_of_the_relay() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let relay = named::<RelayName>("notifications");
    let key = u32_branch_key("user_id", 52);
    let _partition = runtime.install_test_branch_partition(
        &domain,
        &followed_parametrizer(),
        Unit::SINGLE,
        named("node-1"),
        [(key.clone().expect("a concrete key"), 1)],
    );
    let services = test_services_of(RelayBoundaryFanout::parametrized_with_capacity(
        &runtime,
        &domain,
        &followed_parametrizer(),
        &relay,
        NonZeroUsize::MIN,
    ));
    let mut first = services
        .fanout
        .register_reader(&test_reader("first"), AckMode::Attached);
    let mut second = services
        .fanout
        .register_reader(&test_reader("second"), AckMode::Attached);
    let mut producer = ConcreteRelayRuntime::new(ConcreteRelayRuntimeBuild {
        incarnation: Some(1),
        delivery_lifetime: CancellationToken::new(),
        runtime: runtime.clone(),
        domain,
        relay,
        services,
        key: key.clone(),
    });
    let (acks, completion) = AckSet::root();
    let batch = RelayRecordBatch::single(
        test_schema(&[("user_id", ParseAsType::U32)]),
        key.clone(),
        test_runtime_row([("user_id".to_string(), RuntimeValue::U32(52))]),
        acks.clone(),
    )
    .expect("batch should build");

    producer
        .dispatch_boundary(&batch, None)
        .await
        .expect("the branch's part has room");
    acks.ack_success();

    for reader in [&mut first, &mut second] {
        let taken = timeout(Duration::from_secs(5), reader.recv())
            .await
            .expect("each reader gets the batch")
            .expect("the relay keeps its readers");
        assert_eq!(taken.message_count(), 1);
        assert_eq!(taken.key, key);
        taken.ack_success();
    }
    assert_eq!(source_answer(completion).await, AckOutcome::Ack);
}

/// An unparametrized relay has one part, which belongs to no parametrizer's partition, whether the
/// runtime makes the relay for a test or builds it from a schedule.
#[nervix_primitives::test]
async fn an_unparametrized_relay_follows_no_parametrizer() {
    let runtime = Runtime::default();
    let fanout = runtime
        .relay_boundary_fanout_with_capacity(
            &domain("unscheduled"),
            &named("notifications"),
            STUPID_CHANNEL_CAPACITY_REMOVE_ME,
            unparametrized_subscription_definition(&[]),
        )
        .await;
    assert!(fanout.parametrizer().is_none());

    let (_, services) = scheduled_notifications(&runtime, &domain("default")).await;
    assert!(services.fanout.parametrizer().is_none());
}

/// Builds `domain` from a schedule whose one relay, `notifications`, carries one `user_id` and is
/// unparametrized, and gives the relay's schema and services.
async fn scheduled_notifications(
    runtime: &Runtime,
    domain: &DomainName,
) -> (Arc<CompiledSchema>, Arc<RelayBoundaryServices>) {
    runtime.sync_domains(&BTreeMap::from([(
        domain.clone(),
        unpaced_domain_state(domain.as_str()),
    )]));
    let schema = named::<SchemaName>("notification");
    let relay = named::<RelayName>("notifications");
    runtime
        .rebuild_domain_from_schedule(
            &ClusterNodeName::parse("node-1").expect("valid name"),
            domain,
            Some(ScheduledDomain::new(
                domain.clone(),
                vec![
                    scheduled_model(nervix_models::Model::Schema(CreateSchema {
                        labels: Default::default(),
                        name: schema.clone(),
                        fields: vec![nervix_models::SchemaField {
                            name: named("user_id"),
                            ty: ParseAsType::I64,
                            optional: false,
                            sensitive: false,
                        }],
                    })),
                    scheduled_model(nervix_models::Model::Relay(CreateRelay {
                        labels: Default::default(),
                        memory_request: None,
                        name: relay.clone(),
                        schema,
                        buffer: STUPID_CHANNEL_CAPACITY_REMOVE_ME,
                        parametrization: RelayParametrization::unparametrized(),
                        materialized_state: None,
                    })),
                ],
                Vec::new(),
            )),
            true,
        )
        .await
        .expect("unparametrized relay execution should build");
    let execution = runtime
        .inner
        .executions
        .get(domain)
        .expect("domain execution should exist");
    let schema = execution
        .relay_schemas
        .get(&relay)
        .expect("relay schema should exist")
        .clone();
    let services = execution
        .relay_services
        .get(&relay)
        .expect("relay services should exist")
        .clone();
    (schema, services)
}

/// A batch another node hands to the sessions here waits until they take it, and holds nothing of
/// the domain meanwhile.
#[nervix_primitives::test]
async fn inbound_subscription_wait_does_not_hold_domain_execution() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let (schema, services) = scheduled_notifications(&runtime, &domain).await;
    let mut subscription = services.subscription_receiver();
    let row = test_runtime_row([("user_id".to_string(), RuntimeValue::I64(42))]);
    let metadata = row.metadata().to_remote();
    let batch_ipc = RelayRecordBatch::single(schema, None, row, AckSet::empty())
        .expect("subscription batch should build")
        .batch
        .encode_arrow_ipc(runtime.executor())
        .await
        .expect("subscription batch should encode");

    let inbound_runtime = runtime.clone();
    let inbound_domain = domain.clone();
    let inbound = nervix_primitives::task::spawn(async move {
        inbound_runtime
            .receive_from_test(RelayPayload {
                ack_timing: nervix_models::RemoteAckTiming::default(),
                decoded_bytes: 0,
                delivery: RelayDelivery {
                    channel_incarnation: [1; 16],
                    sequence: 0,
                },
                route: RelayPayloadRoute::SubscriptionFanout(SessionHandOver::Awaited),
                domain: inbound_domain,
                relay: named("notifications"),
                unit: Unit::SINGLE,
                branch: None,
                key: nervix_models::RemoteBranchKey::Unparametrized,
                batch_ipc,
                metadata: vec![metadata],
                acks: vec![None],
                admission: None,
            })
            .await
    });
    timeout(Duration::from_secs(5), async {
        while subscription.pending_len() == 0 {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("the batch reaches the session's inbox");
    assert!(
        !inbound.is_finished(),
        "the delivery waits until the session takes the batch"
    );

    let execution_write = runtime.inner.executions.try_get_mut(&domain);
    assert!(
        execution_write.is_present(),
        "waiting inbound fanout must not retain the domain execution read guard"
    );
    drop(execution_write);

    subscription
        .recv()
        .await
        .expect("the subscription takes the batch");
    timeout(Duration::from_secs(5), inbound)
        .await
        .expect("the delivery ends once the session took the batch")
        .expect("inbound subscription task should join")
        .expect("inbound subscription payload should dispatch");
    assert!(matches!(subscription.try_recv(), RelayTryRecv::Empty));
}

#[test]
fn relay_record_batches_can_be_concatenated_without_losing_metadata() {
    let schema = test_schema(&[("user_id", ParseAsType::U32)]);
    let left = RelayRecordBatch::single(
        schema.clone(),
        u32_branch_key("user_id", 42),
        test_runtime_row([("user_id".to_string(), RuntimeValue::U32(42))])
            .with_ingested_at_watermarks(Timestamp::from_unix_nanos(100)),
        AckSet::empty(),
    )
    .expect("left batch should build");
    let right = RelayRecordBatch::single(
        schema,
        u32_branch_key("user_id", 42),
        test_runtime_row([("user_id".to_string(), RuntimeValue::U32(43))])
            .with_ingested_at_watermarks(Timestamp::from_unix_nanos(200)),
        AckSet::empty(),
    )
    .expect("right batch should build");

    let concatenated = RelayRecordBatch::concat(vec![left, right]).expect("batches should concat");

    assert_eq!(concatenated.batch.batch().num_rows(), 2);
    let messages = concatenated
        .try_into_messages()
        .expect("concatenated batch should decode");
    assert_eq!(messages.len(), 2);
    assert_eq!(
        messages[0].record.metadata().ingested_at_low_watermark(),
        Timestamp::from_unix_nanos(100)
    );
    assert_eq!(
        messages[1].record.metadata().ingested_at_low_watermark(),
        Timestamp::from_unix_nanos(200)
    );
}

#[test]
fn relay_fanout_shares_arrow_columns_and_exposes_row_views() {
    let schema = test_schema(&[("user_id", ParseAsType::U32)]);
    let batch = RelayRecordBatch::from_messages(
        schema,
        vec![
            RelayMessage {
                key: u32_branch_key("user_id", 42),
                record: test_runtime_row([("user_id".to_string(), RuntimeValue::U32(42))]),
                acks: AckSet::empty(),
            },
            RelayMessage {
                key: u32_branch_key("user_id", 42),
                record: test_runtime_row([("user_id".to_string(), RuntimeValue::U32(43))]),
                acks: AckSet::empty(),
            },
        ],
    )
    .expect("relay batch should build");
    let source_column = batch.batch.batch().column(0).clone();

    let fanout = batch.into_attached_fanout(3);

    assert_eq!(fanout.len(), 3);
    for output in &fanout {
        assert!(StdArc::ptr_eq(
            &source_column,
            output.batch.batch().column(0)
        ));
    }
    let row = fanout[0]
        .runtime_row(1)
        .expect("a node may address an Arrow row view");
    assert_eq!(row_value(&row, "user_id"), Some(RuntimeValue::U32(43)));
}

/// One relay owned by a runtime that joined a loopback cluster, and the registration an earlier
/// run of that node handed out, so a watcher of it ends as soon as it starts.
struct JoinedRelayOwner {
    runtime: Runtime,
    domain: DomainName,
    relay: RelayName,
    schema: Arc<CompiledSchema>,
    services: Arc<RelayBoundaryServices>,
    stale_registration: RemoteAckRegistration,
}

impl JoinedRelayOwner {
    async fn start() -> Self {
        let runtime = Runtime::default();
        let node = ClusterNodeName::parse("node-1").expect("valid node name");
        let incarnation = attach_loopback_cluster(&runtime, &node).await;
        let domain = DomainName::parse("default").expect("valid domain");
        let relay = RelayName::parse("notifications").expect("valid identifier");
        let schema = test_schema(&[("user_id", ParseAsType::U32)]);
        let dispatcher = runtime
            .inner
            .remote_dispatcher
            .load_full()
            .expect("the loopback cluster installs its dispatcher");
        let services = Arc::new(RelayBoundaryServices::new(
            RelayBoundaryFanout::unparametrized_with_capacity(NonZeroUsize::MIN),
            &RemoteRuntimeConsumers::default(),
            Some(dispatcher),
            RelayPartitioning::Whole,
            Arc::new(crate::runtime_ack::AckRootTracker::default()),
        ));
        services.replace_owner_routes(
            &RelayOwnerRoutes::single(node.clone()),
            RouteChange::Planned,
        );
        let earlier_run = incarnation
            .get()
            .checked_sub(1)
            .expect("a loopback cluster's incarnation is its start time in nanoseconds");
        let owner = Self {
            runtime,
            domain,
            relay,
            schema,
            services,
            stale_registration: RemoteAckRegistration {
                ack_id: 1,
                registrar: ClusterNodeIdentity::new(node, ClusterNodeIncarnation::new(earlier_run)),
            },
        };
        owner.run_relay();
        owner
    }

    /// Installs the execution that runs the relay here.
    fn run_relay(&self) {
        install_test_domain_execution(
            &self.runtime,
            &self.domain,
            Vec::new(),
            DomainRoutingSnapshot {
                relay_schemas: HashMap::from_iter([(self.relay.clone(), self.schema.clone())]),
                relay_services: HashMap::from_iter([(self.relay.clone(), self.services.clone())]),
                ..DomainRoutingSnapshot::default()
            },
        );
    }

    /// A delivery of one row on `key` whose acknowledgement a remote watch reports.
    async fn delivery(&self, key: &Option<BranchKey>) -> RelayPayload {
        let batch_ipc = self
            .schema
            .batch_from_test_rows([[("user_id".to_string(), RuntimeValue::U32(42))]])
            .expect("batch should build")
            .encode_arrow_ipc(self.runtime.executor())
            .await
            .expect("batch ipc should serialize");
        RelayPayload {
            ack_timing: nervix_models::RemoteAckTiming::default(),
            decoded_bytes: 0,
            delivery: RelayDelivery {
                channel_incarnation: [5; 16],
                sequence: 0,
            },
            route: RelayPayloadRoute::Ingress { installed_by: None },
            domain: self.domain.clone(),
            relay: self.relay.clone(),
            unit: Unit::SINGLE,
            branch: None,
            key: BranchKey::to_remote_key(key),
            batch_ipc,
            metadata: vec![
                test_runtime_row([("user_id".to_string(), RuntimeValue::U32(42))])
                    .metadata()
                    .to_remote(),
            ],
            acks: vec![Some(self.stale_registration.clone())],
            admission: None,
        }
    }

    /// A delivery of one row that names this node as the relay's owner, by the route revision
    /// `installed_by` installed at its sender.
    async fn ingress_following(&self, installed_by: Option<u64>) -> RelayPayload {
        let mut delivery = self.delivery(&u32_branch_key("user_id", 42)).await;
        delivery.route = RelayPayloadRoute::Ingress { installed_by };
        delivery
    }

    /// Publishes, as discovery does, a membership that lists `live` alone.
    fn publish_membership(&self, live: &[&str]) {
        let live = live
            .iter()
            .map(|name| named::<ClusterNodeName>(name))
            .collect::<std::collections::BTreeSet<_>>();
        self.runtime
            .inner
            .remote_dispatcher
            .load_full()
            .expect("the fixture has a transport")
            .interconnect
            .replace_live_nodes(&live);
    }

    /// Lets the relay follow the route to the live owner `node-2` that `revision` installed.
    fn follow_node_2_at(&self, revision: u64) {
        self.services.replace_owner_routes(
            &RelayOwnerRoutes::single(named("node-2")).at_revision(Some(revision)),
            RouteChange::Planned,
        );
        self.publish_membership(&["node-1", "node-2"]);
    }

    /// Asserts that an ingress delivery whose sender followed the route revision `followed`
    /// installed waits here, for the reason `held` gives, and enters the relay exactly once after
    /// this node installed `route`, which names this node.
    async fn assert_holds_ingress_until_installed(
        self,
        followed: Option<u64>,
        held: &str,
        route: RelayOwnerRoutes,
    ) {
        let delivery = self.ingress_following(followed).await;
        let mut fanned_out = self.services.subscription_receiver();
        let mut handling = std::pin::pin!(self.runtime.receive_from_test(delivery));
        assert!(
            timeout(Duration::from_millis(200), handling.as_mut())
                .await
                .is_err(),
            "{held}"
        );
        assert!(matches!(fanned_out.try_recv(), RelayTryRecv::Empty));

        self.services
            .replace_owner_routes(&route, RouteChange::Planned);

        timeout(Duration::from_secs(10), handling)
            .await
            .expect("ingress wakes after owner installation")
            .expect("the new owner admits the delivery");
        let delivered = timeout(Duration::from_secs(10), fanned_out.recv())
            .await
            .expect("the installed owner forwards the delivery")
            .expect("the subscription stays open");
        assert_eq!(delivered.key, u32_branch_key("user_id", 42));
        assert_eq!(delivered.batch.batch().num_rows(), 1);
        assert!(matches!(fanned_out.try_recv(), RelayTryRecv::Empty));
        self.runtime.shutdown().await;
    }

    /// Asserts that this node gives an ingress delivery whose sender followed the route revision
    /// `followed` installed back, long before the delivery's admission bound passes.
    async fn assert_gives_ingress_back(&self, followed: Option<u64>) {
        let delivery = self.ingress_following(followed).await;
        let refusal = timeout(
            Duration::from_secs(30),
            self.runtime.receive_from_test(delivery),
        )
        .await
        .unwrap_or_else(|elapsed| {
            panic!("a delivery that followed revision {followed:?} is given back: {elapsed}")
        })
        .expect_err("another node owns the relay");
        assert_given_back(&refusal);
    }

    fn total(&self) -> nervix_execution::DataSnapshot {
        self.runtime.executor().data_memory()
    }
}

/// Asserts that a delivery ended with `refusal` because another node owns the relay's unit by a newer
/// graph than its sender follows.
fn assert_given_back(refusal: &Report<RuntimeError>) {
    assert!(
        matches!(
            refusal.downcast_ref::<RelayRefusal>(),
            Some(RelayRefusal::OwnedElsewhere)
        ),
        "{refusal:#}"
    );
}

/// The forwarder can install a failover before its destination does. An ingress delivery
/// arriving in that gap waits for the destination to own the unit, then enters the relay once.
#[nervix_primitives::test]
async fn a_remote_ingress_waits_for_its_failover_owner_to_install() {
    let owner = JoinedRelayOwner::start().await;
    owner.services.replace_owner_routes(
        &RelayOwnerRoutes::single(named("node-2")),
        RouteChange::Planned,
    );
    owner.publish_membership(&["node-1"]);

    owner
        .assert_holds_ingress_until_installed(
            None,
            "ingress stays pending while the former owner has left and the new owner is installing",
            RelayOwnerRoutes::single(named("node-1")),
        )
        .await;
}

/// Every node installs a change on its own, and the owner a change replaces can still be live, as
/// one that runs no graph is. The forwarder can then follow the route that names this node while
/// this node still names that owner. The delivery says which revision installed its route, and
/// this node has not reached that one, so the delivery waits for this node to install it, then
/// enters the relay here once.
#[nervix_primitives::test]
async fn a_remote_ingress_waits_for_the_change_its_route_came_from() {
    let owner = JoinedRelayOwner::start().await;
    owner.follow_node_2_at(1);

    owner
        .assert_holds_ingress_until_installed(
            Some(2),
            "ingress stays pending while this node still names the live owner the change replaces",
            RelayOwnerRoutes::single(named("node-1")).at_revision(Some(2)),
        )
        .await;
}

/// While an execution of the relay begins, no route says yet whose the unit is. A delivery that
/// comes then waits for the first one, whichever revision its own route came from.
#[rstest::rstest]
#[case::along_a_route_without_a_revision(None)]
#[case::along_a_route_of_a_revision_this_node_reached(Some(2))]
#[nervix_primitives::test]
async fn a_remote_ingress_waits_for_the_first_route_of_an_execution(#[case] followed: Option<u64>) {
    let owner = JoinedRelayOwner::start().await;
    let unit = owner
        .services
        .unit(Unit::SINGLE)
        .expect("a whole relay is one unit");
    unit.end_owner_route();
    unit.begin_execution(ReadersElsewhere::default());
    owner.runtime.record_applied_runtime_revision(2, []);

    owner
        .assert_holds_ingress_until_installed(
            followed,
            "ingress stays pending while no route says whose the unit is",
            RelayOwnerRoutes::single(named("node-1")).at_revision(Some(3)),
        )
        .await;
}

/// The forwarder is the node behind once this node has reached the revision the delivery's route
/// came from and names another owner. This node then gives the delivery back at once: held here,
/// it could keep the forwarder from installing the change that ends it.
#[nervix_primitives::test]
async fn a_remote_ingress_that_followed_a_replaced_route_is_given_back_at_once() {
    let owner = JoinedRelayOwner::start().await;
    owner.follow_node_2_at(2);

    for followed in [None, Some(1), Some(2)] {
        owner.assert_gives_ingress_back(followed).await;
    }
    owner.runtime.shutdown().await;
}

/// A node that reaches two revisions in one step installs no route for them when the later one
/// undoes what the earlier one did to the relay. What the node has applied then shows that a
/// forwarder on the earlier one's route is the node behind, so the delivery is given back rather
/// than held until its admission bound passes.
#[nervix_primitives::test]
async fn a_remote_ingress_that_followed_a_change_since_undone_is_given_back() {
    let owner = JoinedRelayOwner::start().await;
    owner.follow_node_2_at(1);
    owner.runtime.record_applied_runtime_revision(3, []);

    owner.assert_gives_ingress_back(Some(2)).await;
    owner.runtime.shutdown().await;
}

/// The same for a delivery that came before this node took that step: it waits for the change its
/// route came from, and is given back as soon as this node went past that change without a route.
#[nervix_primitives::test]
async fn a_held_ingress_is_given_back_once_its_change_was_passed_over() {
    let owner = JoinedRelayOwner::start().await;
    owner.follow_node_2_at(1);
    let delivery = owner.ingress_following(Some(2)).await;
    let mut handling = std::pin::pin!(owner.runtime.receive_from_test(delivery));
    assert!(
        timeout(Duration::from_millis(200), handling.as_mut())
            .await
            .is_err(),
        "ingress stays pending while this node has yet to reach the change its route came from"
    );

    owner.runtime.record_applied_runtime_revision(3, []);

    let refusal = timeout(Duration::from_secs(10), handling)
        .await
        .expect("the applied revision ends the wait")
        .expect_err("another node owns the relay");
    assert_given_back(&refusal);
    owner.runtime.shutdown().await;
}

/// A change can divide a relay into more partitions, and a delivery for a new one can reach this
/// node before the change does. It waits for that change alone. When this node has applied it and
/// still has no such partition, the delivery fails naming the partition it was sent to.
#[nervix_primitives::test]
async fn a_remote_ingress_for_a_partition_unknown_here_waits_only_for_the_change_it_came_from() {
    let owner = JoinedRelayOwner::start().await;
    let mut delivery = owner.ingress_following(Some(2)).await;
    delivery.unit = Unit::partition(1);
    let mut handling = std::pin::pin!(owner.runtime.receive_from_test(delivery));
    assert!(
        timeout(Duration::from_millis(200), handling.as_mut())
            .await
            .is_err(),
        "ingress stays pending while the change that brings its partition may still come"
    );

    owner.runtime.record_applied_runtime_revision(2, []);

    let refusal = timeout(Duration::from_secs(10), handling)
        .await
        .expect("the delivery ends once this node applied the change its route came from")
        .expect_err("the installed graph has no such partition");
    assert!(
        matches!(
            refusal.downcast_ref::<RemoteRelayDecodeError>(),
            Some(RemoteRelayDecodeError::Unit { .. })
        ),
        "{refusal:#}"
    );
    owner.runtime.shutdown().await;
}

/// Another node can install a schedule, and send the first batch along it, before this one runs the
/// relay. The delivery waits for the installation here and then goes in.
#[nervix_primitives::test]
async fn a_delivery_that_comes_before_its_relay_runs_here_waits_for_it() {
    let owner = JoinedRelayOwner::start().await;
    let mut reader = owner
        .services
        .fanout
        .register_reader(&test_reader("reader"), AckMode::Attached);
    install_test_domain_execution(
        &owner.runtime,
        &owner.domain,
        Vec::new(),
        DomainRoutingSnapshot::default(),
    );
    let key = u32_branch_key("user_id", 42);
    let delivery = owner.delivery(&key).await;
    let mut handling = std::pin::pin!(owner.runtime.receive_from_test(delivery));
    assert!(
        timeout(Duration::from_millis(200), handling.as_mut())
            .await
            .is_err(),
        "the delivery waits while no execution here runs its relay"
    );

    owner.run_relay();
    timeout(Duration::from_secs(10), handling)
        .await
        .expect("the delivery finds the execution that runs its relay")
        .expect("the relay takes the delivery");
    let delivered = reader.recv().await.expect("the relay keeps its reader");
    assert_eq!(delivered.key, key);
    delivered.ack_success();
    owner.runtime.shutdown().await;
}

/// A delivery that waits for its turn here ends with the execution that runs the relay, as every
/// batch does that waits there. Held for the execution after that one, it would hold the node that
/// sent it, whose own stop waits for the answer: two nodes that take the domain down at once would
/// each wait for the other to run it again.
#[nervix_primitives::test]
async fn a_delivery_that_waits_for_its_turn_ends_with_the_relays_execution() {
    let owner = JoinedRelayOwner::start().await;
    let mut reader = owner
        .services
        .fanout
        .register_reader(&test_reader("reader"), AckMode::Attached);
    let key = u32_branch_key("user_id", 42);
    let first = owner.delivery(&key).await;
    owner
        .runtime
        .receive_from_test(first)
        .await
        .expect("the relay has room for one batch");
    let second = owner.delivery(&key).await;
    let mut waiting = std::pin::pin!(owner.runtime.receive_from_test(second));
    assert!(
        timeout(Duration::from_millis(200), waiting.as_mut())
            .await
            .is_err(),
        "the second delivery waits until the reader took the first"
    );

    owner.services.stop_taking();
    let refused = timeout(Duration::from_secs(10), waiting)
        .await
        .expect("the delivery waits for no other execution of the domain")
        .expect_err("a relay that stops takes no batch");
    assert!(
        matches!(
            refused.downcast_ref::<RelayRefusal>(),
            Some(RelayRefusal::ServiceLifetimeEnded)
        ),
        "the refusal says that the relay ended here: {refused:#}"
    );
    reader
        .recv()
        .await
        .expect("the reader still gets what the relay took")
        .ack_success();
    assert!(matches!(reader.try_recv(), RelayTryRecv::Empty));
    owner.runtime.shutdown().await;
}

/// A batch another node delivered to the relay's owner here is that node's until it is inside the
/// relay, and the relay's work here from then on until its readers took it. A hold keeps the batch
/// out, whichever hold it is, and counts nothing of it: the node that sent it does.
#[rstest::rstest]
#[case::a_coordinated_hold(RelayHold::Entries)]
#[case::a_local_swap(RelayHold::EntriesAndArrivals)]
#[nervix_primitives::test]
async fn an_owner_delivery_waits_at_a_hold_as_its_senders_and_counts_from_its_admission(
    #[case] hold: RelayHold,
) {
    let owner = JoinedRelayOwner::start().await;
    let mut reader = owner
        .services
        .fanout
        .register_reader(&test_reader("reader"), AckMode::Attached);
    let key = u32_branch_key("user_id", 41);
    let mut held = owner.services.fanout.engage_hold(
        None,
        hold,
        Instant::now() + Duration::from_secs(60),
        "a change holds the relay",
    );
    for lease in &mut held {
        assert!(lease.wait_quiescent().await);
    }
    let delivery = owner.delivery(&key).await;
    let mut handling = std::pin::pin!(owner.runtime.receive_from_test(delivery));
    assert!(
        timeout(Duration::from_millis(200), handling.as_mut())
            .await
            .is_err(),
        "a closed gate keeps the delivery out of the relay"
    );
    assert_eq!(
        owner.services.fanout.outstanding_work_len(),
        0,
        "the delivery is still its sender's while it waits"
    );

    drop(held);
    timeout(Duration::from_secs(10), handling)
        .await
        .expect("the delivery enters once the gate opens")
        .expect("the owner admits the delivery");
    assert_eq!(owner.services.fanout.outstanding_work_len(), 1);
    let delivered = reader.recv().await.expect("the relay keeps its reader");
    assert_eq!(delivered.key, key);
    delivered.ack_success();
    assert_eq!(owner.services.fanout.outstanding_work_len(), 0);

    owner.runtime.shutdown().await;
}

/// A granted delivery holds all the relay memory it needs, so it reaches its relay while other
/// deliveries hold everything else of the budget, and asks the budget for nothing more.
#[nervix_primitives::test]
async fn a_granted_delivery_reaches_its_relay_while_the_relay_memory_is_full() {
    let owner = JoinedRelayOwner::start().await;
    let key = u32_branch_key("user_id", 42);
    let delivery = owner.runtime.granted_delivery(owner.delivery(&key).await);
    // The relay's subscribers see every batch that enters it here, and hold no acknowledgement.
    let mut fanned_out = owner.services.subscription_receiver();
    let others = crate::runtime::fill_room_for(
        owner.runtime.executor(),
        nervix_execution::DataKind::Transfer,
    );
    let granted = owner.total().granted;

    timeout(
        Duration::from_secs(30),
        owner.runtime.receive_granted_from_test(delivery),
    )
    .await
    .expect("a granted delivery waits for no relay memory")
    .expect("the granted delivery reaches its relay");
    let delivered = timeout(Duration::from_secs(30), fanned_out.recv())
        .await
        .expect("the relay hands the delivered batch to its subscribers")
        .expect("the relay's subscription stays open while the relay runs");
    assert_eq!(
        delivered.key, key,
        "the batch reaches the subscribers on its own branch"
    );
    let memory = owner.total();
    assert_eq!(memory.refused, 0);
    assert_eq!(
        memory.granted, granted,
        "the delivery took nothing from the budget after its grant"
    );
    drop(others);
    owner.runtime.shutdown().await;
}

/// A relay `orders` with one I64 `value` that `services` serve on `runtime`, and a batch of it as
/// another node sends it.
struct ReachedRelay {
    runtime: Runtime,
    domain: DomainName,
    relay: RelayName,
    batch_ipc: nervix_execution::ChargedBytes,
}

impl ReachedRelay {
    async fn with(services: Arc<RelayBoundaryServices>) -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        let relay = named::<RelayName>("orders");
        let schema = test_schema(&[("value", ParseAsType::I64)]);
        install_test_domain_execution(
            &runtime,
            &domain,
            Vec::new(),
            DomainRoutingSnapshot {
                relay_schemas: HashMap::from_iter([(relay.clone(), schema)]),
                relay_services: HashMap::from_iter([(relay.clone(), services)]),
                ..DomainRoutingSnapshot::default()
            },
        );
        let batch_ipc = valued_batch(None, 7, AckSet::empty())
            .batch
            .encode_arrow_ipc(runtime.executor())
            .await
            .expect("the test batch encodes");
        Self {
            runtime,
            domain,
            relay,
            batch_ipc,
        }
    }

    /// The batch as another node sends it along `route`, with one row's metadata and no watched
    /// acknowledgement.
    fn payload(&self, route: RelayPayloadRoute) -> RelayPayload {
        RelayPayload {
            ack_timing: nervix_models::RemoteAckTiming::default(),
            decoded_bytes: 0,
            delivery: RelayDelivery {
                channel_incarnation: [3; 16],
                sequence: 0,
            },
            route,
            domain: self.domain.clone(),
            relay: self.relay.clone(),
            unit: Unit::SINGLE,
            branch: None,
            key: nervix_models::RemoteBranchKey::Unparametrized,
            batch_ipc: self.batch_ipc.clone(),
            metadata: vec![test_runtime_row([]).metadata().to_remote()],
            acks: vec![None],
            admission: None,
        }
    }
}

/// A route that names the attached reader `consumer`.
fn routed_to_consumer() -> RelayPayloadRoute {
    RelayPayloadRoute::Routed(Box::new(RoutedRelayBatch {
        first: RelayMessagePosition::new([1; 16], 0),
        readers: vec![routed_to("consumer", AckMode::Attached)],
        sessions: RoutedSessions::Served,
    }))
}

fn registration_of_node_1(ack_id: u64) -> RemoteAckRegistration {
    RemoteAckRegistration {
        ack_id,
        registrar: ClusterNodeIdentity::new(
            ClusterNodeName::parse("node-1").expect("the registrar name is valid"),
            ClusterNodeIncarnation::new(1),
        ),
    }
}

#[nervix_primitives::test]
async fn a_routed_attached_delivery_fails_on_a_node_that_no_longer_runs_its_consumer() {
    let reached = ReachedRelay::with(test_relay_boundary_services()).await;
    let mut payload = reached.payload(routed_to_consumer());
    payload.acks = vec![Some(registration_of_node_1(229))];

    let Err(error) = reached.runtime.receive_from_test(payload).await else {
        panic!(
            "an attached record routed to a node without an attached consumer of its relay must \
             not be acknowledged as delivered"
        );
    };
    assert!(
        matches!(
            error.current_context(),
            RuntimeError::DispatchRemoteRelay { .. }
        ),
        "the delivery must fail as a refused dispatch: {error:#}"
    );
    assert!(
        matches!(
            error.downcast_ref::<RelayRefusal>(),
            Some(RelayRefusal::NoAttachedConsumerOnNode)
        ),
        "the refusal says that the reader does not run here: {error:#}"
    );
}

/// A relay payload whose parts do not describe one batch of its relay is refused before any of its
/// rows reaches the relay, naming what the payload got wrong with the decoder's failure beneath.
#[nervix_primitives::test]
async fn a_remote_payload_that_does_not_decode_names_its_defect() {
    let reached = ReachedRelay::with(test_relay_boundary_services()).await;
    let mut unkeyed = reached.payload(routed_to_consumer());
    unkeyed.key = nervix_models::RemoteBranchKey::Direct(Vec::new().into());
    let mut without_metadata = reached.payload(routed_to_consumer());
    without_metadata.metadata = Vec::new();
    let mut with_two_acks = reached.payload(routed_to_consumer());
    with_two_acks.acks = vec![None, None];
    let cases = [
        (
            unkeyed,
            RemoteRelayDecodeError::BranchKey,
            "failed to decode the remote branch key: a branch key names at least one field",
        ),
        (
            without_metadata,
            RemoteRelayDecodeError::MetadataCount {
                metadata: 0,
                rows: 1,
            },
            "remote metadata count 0 does not match batch row count 1",
        ),
        (
            with_two_acks,
            RemoteRelayDecodeError::AckCount { acks: 2, rows: 1 },
            "remote ack count 2 does not match batch row count 1",
        ),
    ];
    for (payload, expected, reason) in cases {
        let Err(error) = reached.runtime.receive_from_test(payload).await else {
            panic!("a payload that does not decode must not be delivered");
        };
        assert!(
            matches!(
                error.current_context(),
                RuntimeError::DecodeRemoteRelay { .. }
            ),
            "the payload is refused as a decode failure: {error:#}"
        );
        assert_eq!(
            error.downcast_ref::<RemoteRelayDecodeError>(),
            Some(&expected)
        );
        assert_eq!(
            format!("{error:#}"),
            format!("failed to decode remote relay 'orders' in domain 'default': {reason}")
        );
    }
}

/// A batch for sessions carries no record acknowledgement, so one that registers some is refused
/// rather than delivered without them, and so is one whose rows do not match the metadata sent
/// beside them.
#[nervix_primitives::test]
async fn a_subscription_fanout_that_does_not_decode_is_refused() {
    let reached = ReachedRelay::with(test_relay_boundary_services()).await;
    let for_sessions = || {
        reached.payload(RelayPayloadRoute::SubscriptionFanout(
            SessionHandOver::Awaited,
        ))
    };
    let mut registered = for_sessions();
    registered.acks = vec![Some(registration_of_node_1(7))];
    let mut without_metadata = for_sessions();
    without_metadata.metadata = Vec::new();
    let cases = [
        (registered, RemoteRelayDecodeError::SubscriptionAcks),
        (
            without_metadata,
            RemoteRelayDecodeError::MetadataCount {
                metadata: 0,
                rows: 1,
            },
        ),
    ];
    for (payload, expected) in cases {
        let error = reached
            .runtime
            .receive_from_test(payload)
            .await
            .expect_err("a fan-out that does not decode is refused");
        assert!(
            matches!(
                error.current_context(),
                RuntimeError::DecodeRemoteRelay { .. }
            ),
            "the fan-out is refused as a decode failure: {error:#}"
        );
        assert_eq!(
            error.downcast_ref::<RemoteRelayDecodeError>(),
            Some(&expected)
        );
    }
}

/// A batch routed to a reader here waits for its place as every other batch does, and is the node's
/// that routed it until then. It counts as the relay's work here from the moment it is inside until
/// its reader took it.
#[nervix_primitives::test]
async fn a_routed_batch_counts_from_the_moment_it_has_its_place() {
    let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
    let mut reader = relay.reader("consumer", AckMode::Detached);
    let named = [routed_to("consumer", AckMode::Detached)];
    let batch = quiesce_test_batch();
    assert_eq!(relay.route(&batch, &named).await, Ok(Reached::All));
    assert_eq!(relay.services.fanout.outstanding_work_len(), 1);
    {
        let mut waiting = std::pin::pin!(relay.route(&batch, &named));
        assert!(futures_util::poll!(waiting.as_mut()).is_pending());
        assert_eq!(relay.places().waiting, 1);
        assert_eq!(
            relay.services.fanout.outstanding_work_len(),
            1,
            "a batch that waits for its place is not inside the relay"
        );
    }
    assert_eq!(
        relay.places().waiting,
        0,
        "a delivery that was taken back leaves the line"
    );

    assert!(matches!(reader.try_recv(), RelayTryRecv::Batch(_)));
    assert_eq!(relay.services.fanout.outstanding_work_len(), 0);
    assert_eq!(relay.places().taken, 0);
}

#[nervix_primitives::test]
async fn a_routed_attached_batch_completes_when_its_attached_consumer_does() {
    let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
    let mut consumer = relay.reader("consumer", AckMode::Attached);
    let (acks, completion) = AckSet::root();
    let batch = valued_batch(None, 7, acks.clone());

    assert_eq!(
        relay
            .route(&batch, &[routed_to("consumer", AckMode::Attached)])
            .await,
        Ok(Reached::All)
    );
    acks.ack_success();
    let mut completion = std::pin::pin!(completion.wait());
    assert!(
        futures_util::poll!(completion.as_mut()).is_pending(),
        "the routed batch stays unacknowledged until its consumer completes it"
    );
    consumer
        .recv()
        .await
        .expect("the attached consumer receives the routed batch")
        .ack_success();

    assert_eq!(
        timeout(Duration::from_secs(5), completion)
            .await
            .expect("the consumer's completion resolves the acknowledgement"),
        AckOutcome::Ack
    );
}

/// A batch routed to a reader that a drop destroyed here is taken, and that reader's share counts
/// as done. The exception ends when the reader registers again: once it leaves without a drop, a
/// batch routed to it finds nobody.
#[nervix_primitives::test]
async fn a_routed_batch_for_a_dropped_consumer_counts_its_share_as_done() {
    let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
    let named = [routed_to("consumer", AckMode::Attached)];
    let consumer = relay.reader("consumer", AckMode::Attached);
    relay
        .services
        .fanout
        .withdraw_dropped_reader(&test_reader("consumer"));
    drop(consumer);
    let (acks, completion) = AckSet::root();
    let batch = valued_batch(None, 7, acks.clone());

    assert_eq!(relay.route(&batch, &named).await, Ok(Reached::All));
    // The routed share is the one the delivery's handler resolves once the batch is taken.
    acks.ack_success();
    assert_eq!(source_answer(completion).await, AckOutcome::Ack);

    let consumer = relay.reader("consumer", AckMode::Attached);
    relay
        .services
        .fanout
        .withdraw_reader(&test_reader("consumer"));
    drop(consumer);
    assert_eq!(
        relay.route(&quiesce_test_batch(), &named).await,
        Err(NotEntered::NoReader)
    );
    assert_eq!(relay.places().taken, 0);
}

#[nervix_primitives::test]
async fn a_dropped_consumer_releases_the_share_of_a_batch_it_had_not_taken() {
    let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
    let _dropped = relay.reader("dropped", AckMode::Attached);
    let mut staying = relay.reader("staying", AckMode::Attached);
    let (acks, completion) = AckSet::root();
    let batch = valued_batch(None, 7, acks.clone());
    relay
        .send(&batch)
        .await
        .expect("the relay has room for the batch");
    acks.ack_success();

    relay
        .services
        .fanout
        .withdraw_dropped_reader(&test_reader("dropped"));
    let mut completion = std::pin::pin!(completion.wait());
    assert!(
        futures_util::poll!(completion.as_mut()).is_pending(),
        "the consumer that stays still holds its share"
    );
    staying
        .recv()
        .await
        .expect("the consumer that stays receives the batch")
        .ack_success();
    assert_eq!(
        timeout(Duration::from_secs(5), completion)
            .await
            .expect("the staying consumer's completion resolves the acknowledgement"),
        AckOutcome::Ack,
        "the dropped consumer's share counts as done, so the source hears acknowledged"
    );
}

/// The owner names each reader of a routed batch with how it answers. A detached reader needs no
/// attached one beside it, and one that is missing is nobody's loss. A missing attached reader is
/// reported, although the readers that are here got the batch.
#[nervix_primitives::test]
async fn a_routed_batch_misses_only_the_attached_readers_it_names() {
    let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
    let mut here = relay.reader("here", AckMode::Detached);
    let cases = [
        (vec![routed_to("here", AckMode::Detached)], Reached::All),
        (
            vec![
                routed_to("here", AckMode::Detached),
                routed_to("missing", AckMode::Detached),
            ],
            Reached::All,
        ),
        (
            vec![
                routed_to("here", AckMode::Detached),
                routed_to("missing", AckMode::Attached),
            ],
            Reached::SomeAreMissing,
        ),
    ];
    for (named, expected) in cases {
        assert_eq!(
            relay.route(&quiesce_test_batch(), &named).await,
            Ok(expected)
        );
        assert!(matches!(here.try_recv(), RelayTryRecv::Batch(_)));
    }
}

/// A reader that ended here is missing for the batches its owner on another node still names it
/// for, as one is that never ran here.
#[nervix_primitives::test]
async fn a_routed_batch_misses_a_reader_that_ended() {
    let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
    drop(relay.reader("ended", AckMode::Attached));
    let mut named = vec![routed_to("ended", AckMode::Attached)];
    assert_eq!(
        relay.route(&quiesce_test_batch(), &named).await,
        Err(NotEntered::NoReader)
    );

    let mut here = relay.reader("here", AckMode::Attached);
    named.push(routed_to("here", AckMode::Attached));
    assert_eq!(
        relay.route(&quiesce_test_batch(), &named).await,
        Ok(Reached::SomeAreMissing)
    );
    assert!(matches!(here.try_recv(), RelayTryRecv::Batch(_)));
    assert_eq!(relay.places().taken, 0);
}

/// A reader that joins while a producer waits for its turn gets the batch that enters afterwards
/// and nothing from before, whether it reads the whole relay or one partition of it.
#[rstest::rstest]
#[case::whole(RelayPartitioning::Whole, false)]
#[case::partition(
    RelayPartitioning::of_partitions(nervix_models::ResolvedParametrizerPartitions::Direct(nonzero!(2u16))),
    false
)]
#[case::partition_common(
    RelayPartitioning::of_partitions(nervix_models::ResolvedParametrizerPartitions::Direct(nonzero!(2u16))),
    true
)]
#[nervix_primitives::test]
async fn a_detached_consumer_joining_during_attached_backpressure_receives_the_batch(
    #[case] partitioning: RelayPartitioning,
    #[case] common: bool,
) {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let relay = named::<RelayName>("orders");
    let key = string_branch_key("tenant", "acme");
    let unit = partitioning
        .unit_of(&key)
        .expect("the key names a relay unit");
    let _partition = runtime.install_test_branch_partition(
        &domain,
        &followed_parametrizer(),
        unit,
        named("node-1"),
        [(key.clone().expect("a concrete key"), 1)],
    );
    let services = test_partitioned_services_of(
        RelayBoundaryFanout::parametrized_with_capacity(
            &runtime,
            &domain,
            &followed_parametrizer(),
            &relay,
            NonZeroUsize::MIN,
        ),
        partitioning,
    );
    let batch = RelayRecordBatch::single(
        test_schema(&[("value", ParseAsType::I64)]),
        key,
        test_runtime_row([("value".into(), RuntimeValue::I64(1))]),
        AckSet::empty(),
    )
    .expect("the fixture batch preserves its branch");
    let send = || runtime.ingest_stream_boundary_message(&domain, &relay, &services, &batch);
    let mut attached =
        services
            .fanout
            .register_unit_reader(&test_reader("attached"), AckMode::Attached, unit);
    send().await.expect("the first batch takes the only place");
    let mut pending = std::pin::pin!(send());
    assert!(futures_util::poll!(pending.as_mut()).is_pending());

    let mut detached = services.fanout.register_unit_reader(
        &test_reader("detached"),
        AckMode::Detached,
        if common { Unit::SINGLE } else { unit },
    );
    assert!(matches!(attached.try_recv(), RelayTryRecv::Batch(_)));
    pending.await.expect("the attached reader freed the place");

    assert!(matches!(attached.try_recv(), RelayTryRecv::Batch(_)));
    assert!(
        matches!(detached.try_recv(), RelayTryRecv::Batch(_)),
        "the batch that entered after the reader joined is for it too"
    );
    assert!(matches!(detached.try_recv(), RelayTryRecv::Empty));
}

/// The parametrizer whose partition the relays of these tests follow.
fn followed_parametrizer() -> ParametrizerName {
    named("by_tenant")
}

#[nervix_primitives::test]
async fn an_ended_producer_sends_nothing_into_its_relay() {
    let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
    let mut reader = relay.reader("reader", AckMode::Attached);
    let mut producer = ConcreteRelayRuntime::new(ConcreteRelayRuntimeBuild {
        incarnation: None,
        delivery_lifetime: CancellationToken::new(),
        runtime: relay.runtime.clone(),
        domain: relay.domain.clone(),
        relay: relay.relay.clone(),
        services: relay.services.clone(),
        key: None,
    });
    producer.retire();
    let (acks, completion) = AckSet::root();
    let Err(rejection) = producer
        .dispatch_boundary(&valued_batch(None, 1, acks), None)
        .await
    else {
        panic!("an ended producer must refuse the batch");
    };
    assert!(
        matches!(
            rejection.cause.current_context(),
            RelayRefusal::ProducerLifetimeEnded
        ),
        "{:#}",
        rejection.cause
    );
    assert_eq!(rejection.rows.acks.len(), 1);
    assert_eq!(
        source_answer(completion).await,
        AckOutcome::NoAck("relay producer lifetime ended".to_string())
    );
    assert!(matches!(reader.try_recv(), RelayTryRecv::Empty));
}

#[nervix_primitives::test]
async fn relay_state_shutdown_drains_every_ready_batch() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let relay = named::<RelayName>("materialized_orders");
    let schema = test_schema(&[("value", ParseAsType::I64)]);
    let mut assignment = runtime.replicated_materialized_stream_state(
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain.clone(),
            state: RuntimeState::MaterializedRelay {
                schema: SchemaFingerprint::from_digest([7; 32]),
            },
            kind: ModelKind::Relay,
            identifier: ModelName::from(&relay.clone()),
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        },
        schema.arrow_schema(),
        None,
        Vec::new(),
        None,
    );
    let state = assignment
        .originator
        .take()
        .expect("branch-local state should grant authoritative access");
    let read = state.read().clone();
    let broadcast = ReadersOnlyRelay::with_capacity(nonzero_capacity(2));
    let receiver = broadcast.new_reader();
    let task = runtime.spawn_relay_state_task(
        &domain,
        RelayStateTaskSpec {
            relay: relay.clone(),
            unit: Unit::SINGLE,
            partitioning: RelayPartitioning::Whole,
            state,
            parametrizer: None,
            receiver,
            transition: None,
            parked_capacity: 1,
        },
    );
    let acme = string_branch_key("tenant", "acme");
    let beta = string_branch_key("tenant", "beta");
    for (key, value) in [(acme.clone(), 1), (beta.clone(), 2)] {
        nervix_primitives::task::consume_budget().await;
        broadcast
            .publish(
                RelayRecordBatch::single(
                    schema.clone(),
                    key,
                    test_runtime_row([("value".to_string(), RuntimeValue::I64(value))])
                        .with_ingested_at_watermarks(Timestamp::from_unix_nanos(value)),
                    AckSet::empty(),
                )
                .expect("materialized batch should build"),
            )
            .await;
    }

    task.stop(crate::runtime::TaskStopWait::Finish {
        report_after: Duration::from_secs(1),
    })
    .await
    .expect("relay state task should drain before the shutdown deadline");

    assert!(read.record(&acme).is_some());
    assert!(read.record(&beta).is_some());
    assert_eq!(
        runtime
            .node_quiesce_counters(&domain, NodeRef::new(ModelKind::Relay, &relay))
            .outstanding_work(),
        0
    );
}

/// A relay holds as many batches as its capacity says. The next producer waits until a reader took
/// one, and the order stays.
#[nervix_primitives::test]
async fn a_relay_holds_as_many_batches_as_its_capacity() {
    let relay = RelayUnderTest::with_places(nonzero!(2usize));
    let mut reader = relay.reader("reader", AckMode::Attached);
    for value in 1..=2 {
        relay
            .send(&valued_batch(None, value, AckSet::empty()))
            .await
            .expect("the relay has room for two batches");
    }
    let third = valued_batch(None, 3, AckSet::empty());
    let mut sending = std::pin::pin!(relay.send(&third));
    assert!(
        futures_util::poll!(sending.as_mut()).is_pending(),
        "the third batch waits for a place"
    );

    let first = reader.recv().await.expect("the relay keeps its reader");
    sending.await.expect("the reader freed a place");
    assert_eq!(value_of(&first), 1);
    for expected in 2..=3 {
        let next = reader.recv().await.expect("the relay keeps its reader");
        assert_eq!(value_of(&next), expected);
    }
}

/// A relay that is declared again with another capacity stays the same relay: what is inside, its
/// readers and its waiting producers stay, and the first producer in line gets the place the larger
/// capacity adds.
#[nervix_primitives::test]
async fn a_relays_new_capacity_keeps_its_readers_and_what_they_have_not_taken() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named("orders");
    let fanout = runtime
        .relay_boundary_fanout_with_capacity(
            &domain,
            &relay,
            nonzero!(1usize),
            unparametrized_subscription_definition(&[]),
        )
        .await;
    let mut reader = fanout.register_reader(&test_reader("reader"), AckMode::Attached);
    let services = test_services_of(fanout.clone());
    let batches = [1, 2, 3].map(|value| valued_batch(None, value, AckSet::empty()));
    let send = |batch| runtime.ingest_stream_boundary_message(&domain, &relay, &services, batch);
    send(&batches[0]).await.expect("the relay has one place");
    let mut waiting = std::pin::pin!(send(&batches[1]));
    assert!(futures_util::poll!(waiting.as_mut()).is_pending());

    let resized = runtime
        .relay_boundary_fanout_with_capacity(
            &domain,
            &relay,
            nonzero!(3usize),
            unparametrized_subscription_definition(&[]),
        )
        .await;

    assert!(Arc::ptr_eq(fanout.shared(), resized.shared()));
    assert_eq!(resized.shared().capacity().get(), 3);
    waiting.await.expect("the larger capacity has a place free");
    send(&batches[2]).await.expect("the relay has three places");
    for expected in 1..=3 {
        let RelayTryRecv::Batch(taken) = reader.try_recv() else {
            panic!("batch {expected} waits for the reader");
        };
        assert_eq!(value_of(&taken), expected);
    }
}

#[test]
fn relay_batch_estimated_bytes_counts_arrow_payload_buffers() {
    let schema = test_schema(&[
        ("tenant", ParseAsType::String),
        ("user_id", ParseAsType::U32),
    ]);
    let batch = RelayRecordBatch::single(
        schema,
        None,
        test_runtime_row([
            (
                "tenant".to_string(),
                RuntimeValue::String("acme".to_string()),
            ),
            ("user_id".to_string(), RuntimeValue::U32(42)),
        ]),
        AckSet::empty(),
    )
    .expect("relay batch should build");
    let payload_bytes = batch
        .batch
        .batch()
        .columns()
        .iter()
        .map(|column| -> u64 {
            column
                .to_data()
                .get_slice_memory_size()
                .expect("test Arrow type should report its logical payload size")
                .arch_into()
        })
        .sum::<u64>();
    let allocated_bytes = batch
        .batch
        .batch()
        .columns()
        .iter()
        .map(|column| -> u64 { column.get_array_memory_size().arch_into() })
        .sum::<u64>();

    assert!(allocated_bytes > payload_bytes);
    assert_eq!(batch.estimated_bytes(), payload_bytes);
}

/// A decoded relay body is held to the payload its columns carry, not to the capacity Arrow
/// allocated while decoding them.
///
/// Every relay size limit is written in payload terms: `MAX BATCH SIZE`, the relay metrics and
/// the decoded bound a peer's body is measured against. The two numbers diverge widely for
/// string columns, so a guard that compared the allocated capacity against a payload limit
/// refused bodies the relay had itself produced, and the caller dropped the whole batch.
#[nervix_primitives::test]
async fn a_decoded_body_is_bounded_by_the_payload_it_carries() {
    use nervix_execution::{ExecutionConfig, OperationLimits};
    use ubyte::ByteUnit;

    let schema = test_schema(&[
        ("tenant", ParseAsType::String),
        ("user_id", ParseAsType::U32),
    ]);
    let batch = RelayRecordBatch::single(
        Arc::clone(&schema),
        None,
        test_runtime_row([
            (
                "tenant".to_string(),
                RuntimeValue::String("acme".to_string()),
            ),
            ("user_id".to_string(), RuntimeValue::U32(42)),
        ]),
        AckSet::empty(),
    )
    .expect("relay batch should build");

    let generous = Executor::default();
    let body = batch
        .batch
        .encode_arrow_ipc(&generous)
        .await
        .expect("the body should encode");
    let decoded = schema
        .decode_arrow_body(
            &generous,
            &mut crate::runtime_schema::granted_relay_body(&generous, body.to_vec()),
            generous.limits().relay_decoded_bytes.as_u64(),
        )
        .await
        .expect("the body should decode under the default limits");
    let payload = decoded.estimated_bytes();
    let allocated = decoded
        .batch()
        .columns()
        .iter()
        .map(|column| -> u64 { column.get_array_memory_size().arch_into() })
        .sum::<u64>();
    assert!(
        allocated > payload,
        "the batch must over-allocate for this bound to distinguish the two measures"
    );

    // A bound the payload fits and the allocation does not. Measured the old way this body
    // was refused; measured the way the relay sizes its own batches it is accepted.
    let midpoint = payload
        .checked_add(allocated.abs_diff(payload) / 2)
        .expect("two column sizes sum below the address space");
    let executor = Executor::new(ExecutionConfig {
        limits: OperationLimits {
            relay_decoded_bytes: ByteUnit::Byte(midpoint),
            ..OperationLimits::default()
        },
        ..ExecutionConfig::default()
    })
    .expect("a decoded bound below the default holds the default budgets");
    schema
        .decode_arrow_body(
            &executor,
            &mut crate::runtime_schema::granted_relay_body(&executor, body.to_vec()),
            executor.limits().relay_decoded_bytes.as_u64(),
        )
        .await
        .expect("a body whose payload fits the decoded bound decodes");
}

#[path = "relay_boundary_subscription_tests.rs"]
mod subscription_tests;

#[path = "relay_boundary_channel_tests.rs"]
mod channel_tests;

#[path = "relay_boundary_following_tests.rs"]
pub(super) mod following_tests;

#[path = "relay_branch_readers_tests.rs"]
pub(super) mod branch_readers_tests;
