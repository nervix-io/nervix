//! A stopping domain's questions and the report a node owes its stop, held on one node, explored
//! under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The registration, wake and cancellation invariants a stop's held drain steps, the
//!   report a node owes its stop's owner and a teardown's wait for the publishes on the wire are held
//!   to while the domain's work leaves its owners, and the invariant that a view which finds a row
//!   gone finds its acknowledgement.
//! - **Depends on.** The runtime's stop steps and teardown ledger, the emitter counts and statuses,
//!   the force-flush participant, the acknowledgement roots and the relay counts they read, the
//!   delivery of a row another node forwarded, and the model harness's Shuttle runner.
//! - **Must not know.** How the stop's owner carries the questions, or what the work is.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::domain_stop::{StopDrainStatus, StopReportAnswer, StopWaitKind};
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::{
    AckMode, DomainName, DomainNodeRef, DomainNodeUnitRef, EmitterName, ModelKind, ModelName,
    NodeRef, RelayName, StopCuts, Unit,
};
use nervix_primitives::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
    watch,
};

use super::{
    super::{
        RelayRuntimeFanIn, RowHolder, Runtime, emitter_buffer::EmitterHeldMessages,
        emitter_supervision::EmitterRetryKind, forwarded_row, quiesce_test_batch, receiving_relay,
    },
    StopTeardown,
};
use crate::{
    runtime_ack::{AckOutcome, AckProgress},
    runtime_drain_count::DrainCount,
};

const RANDOM_ITERATIONS: usize = 1_000;
const PCT_ITERATIONS: usize = 1_000;
const PCT_DEPTH: usize = 3;

const CHECK_TASK_JOINS: &str =
    "a check task that panics fails the execution before its join returns";

/// Publishes on the wire while the stop drains, each ending on its own.
const ON_THE_WIRE: usize = 3;
/// Messages the emitter holds for its next flush while the stop drains.
const BUFFERED: usize = 2;
/// Acknowledgements on their way to their source while the stop drains, each arriving on its own.
const ON_THEIR_WAY: usize = 3;

/// The stop the checks' teardowns serve.
const TEARDOWN: StopTeardown = StopTeardown {
    start_version: 4,
    enforced: false,
};

/// Explores `invariant` under Shuttle's random scheduler and then under its PCT scheduler.
fn explore<F>(invariant: F)
where
    F: Fn() + Clone + Send + Sync + 'static,
{
    check_random(invariant.clone(), RANDOM_ITERATIONS);
    check_pct(invariant, PCT_ITERATIONS, PCT_DEPTH);
}

fn domain() -> DomainName {
    DomainName::parse("stopping").assured("valid domain")
}

fn emitter_name(raw: &str) -> ModelName {
    ModelName::parse(raw).assured("valid emitter")
}

fn emitter_key(domain: &DomainName, emitter: &str) -> DomainNodeUnitRef {
    DomainNodeUnitRef::new(
        DomainNodeRef::node_in(domain.clone(), ModelKind::Emitter, emitter_name(emitter)),
        Unit::SINGLE,
    )
}

fn emitter_node(emitter: &str) -> NodeRef {
    NodeRef::new(ModelKind::Emitter, emitter_name(emitter))
}

/// The count of publishes the emitter `emitter` of `domain` has on the wire on `runtime`.
fn publishes_on_the_wire(runtime: &Runtime, domain: &DomainName, emitter: &str) -> Arc<DrainCount> {
    runtime
        .inner
        .emitter_confirmation_waits
        .entry(emitter_key(domain, emitter))
        .or_default()
        .clone()
}

/// Waits until the question announced a view in which its node holds no work in motion.
async fn wait_for_quiet_view(views: &mut watch::Receiver<Option<StopDrainStatus>>) {
    loop {
        nervix_primitives::task::consume_budget().await;
        if views
            .borrow_and_update()
            .as_ref()
            .is_some_and(|view| !view.moving())
        {
            return;
        }
        views
            .changed()
            .await
            .assured("the question keeps its announcing sender until it is withdrawn");
    }
}

/// A release question registers with the counts of the publishes on the wire before it reads them,
/// so it announces its node quiet once the last publish ends, wherever the ends fall between its
/// registration, its read and its wait.
#[test]
fn shuttle_a_stop_release_question_announces_its_node_quiet_once_its_last_publish_ends() {
    explore(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let domain = domain();
            let wire = publishes_on_the_wire(&runtime, &domain, "out");
            wire.add(ON_THE_WIRE);
            let (announced, mut views) = watch::channel(None);

            let asking = runtime.clone();
            let asked = domain.clone();
            let question = nervix_primitives::task::spawn(async move {
                match asking
                    .release_stopping_domain(&asked, |view| {
                        announced.send_replace(Some(view));
                    })
                    .await {}
            });
            let ending = nervix_primitives::task::spawn(async move {
                for _ in 0..ON_THE_WIRE {
                    wire.subtract(1);
                    nervix_primitives::task::yield_now().await;
                }
                wire
            });
            let wire = ending.await.assured(CHECK_TASK_JOINS);
            wait_for_quiet_view(&mut views).await;
            question.abort();
            drop(wire);
        });
    });
}

/// An acknowledgement on its way to its source holds its node in motion. A release question
/// registers with the count of confirmed roots before it reads it, so it announces its node quiet
/// once the last one arrived, wherever the arrivals fall between its registration, its read and its
/// wait.
#[test]
fn shuttle_a_stop_release_question_announces_its_node_quiet_once_its_last_acknowledgement_arrives()
{
    explore(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let domain = domain();
            let emitter = RowHolder::install(&runtime, &domain, emitter_node("out"));
            let mut on_their_way = Vec::with_capacity(ON_THEIR_WAY);
            for _ in 0..ON_THEIR_WAY {
                let (row, completion) = emitter.take_row();
                row.finish();
                on_their_way.push(completion);
            }
            let (announced, mut views) = watch::channel(None);

            let asking = runtime.clone();
            let asked = domain.clone();
            let question = nervix_primitives::task::spawn(async move {
                match asking
                    .release_stopping_domain(&asked, |view| {
                        announced.send_replace(Some(view));
                    })
                    .await {}
            });
            let arriving = nervix_primitives::task::spawn(async move {
                for completion in on_their_way {
                    drop(completion);
                    nervix_primitives::task::yield_now().await;
                }
            });
            arriving.await.assured(CHECK_TASK_JOINS);
            wait_for_quiet_view(&mut views).await;
            question.abort();
        });
    });
}

/// Whoever holds a row answers for it before it lets go of it, and a view reads the
/// acknowledgements after everything that holds rows. So no view finds a node at rest between the
/// two: once the row is gone the view shows its acknowledgement on its way, until the source
/// confirmed it.
#[test]
fn shuttle_a_stops_view_never_overlooks_an_acknowledgement_on_its_way() {
    explore(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let domain = domain();
            let emitter = RowHolder::install(&runtime, &domain, emitter_node("out"));
            let (row, mut completion) = emitter.take_row();
            let confirmed = Arc::new(AtomicBool::new(false));

            let finishing = nervix_primitives::task::spawn(async move { row.finish() });
            let confirms = confirmed.clone();
            let confirming = nervix_primitives::task::spawn(async move {
                assert_eq!(
                    completion.wait_for_progress().await,
                    AckProgress::Complete(AckOutcome::Ack)
                );
                nervix_primitives::task::yield_now().await;
                confirms.store(true, Ordering::SeqCst);
                drop(completion);
            });
            loop {
                nervix_primitives::task::consume_budget().await;
                if !runtime.observe_stopping_domain(&domain).moving() {
                    assert!(
                        confirmed.load(Ordering::SeqCst),
                        "a view found the node at rest while an acknowledgement was on its way"
                    );
                    break;
                }
                nervix_primitives::task::yield_now().await;
            }
            finishing.await.assured(CHECK_TASK_JOINS);
            confirming.await.assured(CHECK_TASK_JOINS);
        });
    });
}

/// A graph node counts a batch among its work before it takes the batch from its relay, and a view
/// reads the relays before the graph nodes. So the view finds the batch at one of the two, wherever
/// the node takes it against the view's reads.
#[test]
fn shuttle_a_stops_view_never_overlooks_a_batch_a_graph_node_takes_from_its_relay() {
    explore(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let domain = domain();
            let relay = RelayName::parse("received").assured("valid relay");
            let services = receiving_relay(&runtime, &domain, &relay);
            let counters = runtime.node_quiesce_counters(&domain, emitter_node("out"));
            let mut consumer = services
                .fanout
                .register_reader(&emitter_node("out"), AckMode::Attached);
            runtime
                .ingest_stream_boundary_message(&domain, &relay, &services, &quiesce_test_batch())
                .await
                .assured("the relay has a free place for its first batch");

            let taking = nervix_primitives::task::spawn(async move {
                std::future::poll_fn(|cx| consumer.poll_recv_with_quiesce(cx, Some(&counters)))
                    .await
            });
            assert!(
                runtime.observe_stopping_domain(&domain).moving(),
                "a view found the node at rest while a graph node took a batch from its relay"
            );
            let taken = taking.await.assured(CHECK_TASK_JOINS);
            assert!(taken.is_some(), "the graph node holds the batch it took");
        });
    });
}

/// The consumer of a relay takes one row as a graph node does, answers for it and lets go of it.
async fn consume_one_row(mut consumer: RelayRuntimeFanIn, runtime: Runtime, domain: DomainName) {
    let counters = runtime.node_quiesce_counters(&domain, emitter_node("out"));
    let taken = std::future::poll_fn(|cx| consumer.poll_recv_with_quiesce(cx, Some(&counters)));
    let (row, work) = taken
        .await
        .assured("the relay holds its consumers' queue open until the check ends");
    row.ack_success();
    drop(work);
}

/// The delivery of a row another node forwarded holds a share of the row's acknowledgement of its
/// own, and answers it before the relay's count of the row falls. So a view that finds the row gone
/// from this node counts its answer: nothing sets out after it. The delivery answers for the row
/// alone where no consumer takes it, and beside its consumer where one does.
#[test]
fn shuttle_a_view_finds_a_forwarded_row_gone_only_once_the_node_answered_it() {
    explore(|| {
        shuttle::future::block_on(async {
            for consumed in [false, true] {
                let runtime = Runtime::default();
                let domain = domain();
                let relay = RelayName::parse("received").assured("valid relay");
                let services = receiving_relay(&runtime, &domain, &relay);
                let reader = emitter_node("out");
                let payload = forwarded_row(&runtime, &domain, &relay, &reader).await;
                let consumer = services.fanout.register_reader(&reader, AckMode::Attached);
                let consuming = if consumed {
                    Some(nervix_primitives::task::spawn(consume_one_row(
                        consumer,
                        runtime.clone(),
                        domain.clone(),
                    )))
                } else {
                    services.fanout.withdraw_dropped_reader(&reader);
                    None
                };
                let taking = runtime.clone();
                let delivering = nervix_primitives::task::spawn(async move {
                    taking
                        .receive_from_test(payload)
                        .await
                        .assured("the relay runs here, and nobody waits for a dropped consumer");
                });

                // The motion counts the row's admission, so a quiet view with any has seen it.
                let gone = loop {
                    nervix_primitives::task::consume_budget().await;
                    let view = runtime.observe_stopping_domain(&domain);
                    if !view.moving() && view.motion != 0 {
                        break view;
                    }
                    nervix_primitives::task::yield_now().await;
                };
                delivering.await.assured(CHECK_TASK_JOINS);
                if let Some(consuming) = consuming {
                    consuming.await.assured(CHECK_TASK_JOINS);
                }
                assert_eq!(
                    runtime.observe_stopping_domain(&domain).motion,
                    gone.motion,
                    "a view found a forwarded row gone while the node had yet to answer it"
                );
            }
        });
    });
}

/// An emitter whose publish begins a retry turns the records it holds from work in motion into
/// held work without any count falling. The retry's beginning wakes a release question that
/// registered with the emitter's status before it read it, so the question announces its node
/// quiet, wherever the retry begins against its registration, its read and its wait.
#[test]
fn shuttle_a_stop_release_question_reads_again_when_an_emitter_begins_a_retry() {
    explore(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let domain = domain();
            // The emitter holds records for its next flush, none of them delivered yet.
            runtime.inner.emitter_buffers.insert(
                emitter_key(&domain, "out"),
                Arc::new(EmitterHeldMessages::counting(BUFFERED, BUFFERED)),
            );
            // The emitter task registers its status before it publishes.
            runtime.emitter_status(&emitter_key(&domain, "out"));
            let (announced, mut views) = watch::channel(None);

            let asking = runtime.clone();
            let asked = domain.clone();
            let question = nervix_primitives::task::spawn(async move {
                match asking
                    .release_stopping_domain(&asked, |view| {
                        announced.send_replace(Some(view));
                    })
                    .await {}
            });
            let failing = runtime.clone();
            let failed = domain.clone();
            let retrying = nervix_primitives::task::spawn(async move {
                nervix_primitives::task::yield_now().await;
                let emitter = EmitterName::parse("out").assured("valid emitter");
                failing.record_emitter_retry_with_backoff(
                    &failed,
                    &emitter,
                    "the destination refused the publish",
                    Duration::from_secs(1),
                    EmitterRetryKind::Infrastructure,
                );
            });
            retrying.await.assured(CHECK_TASK_JOINS);
            wait_for_quiet_view(&mut views).await;
            let held = views
                .borrow()
                .clone()
                .assured("the question announced the view it was waited for");
            assert!(
                held.entries
                    .iter()
                    .any(|entry| entry.kind == StopWaitKind::EmitterRetry),
                "the quiet view shows what the retry holds as held work"
            );
            question.abort();
        });
    });
}

/// A settling question answers once its node's participants complete the confirming generation,
/// wherever the completion falls between its registration, its read and its wait, and answers with
/// no obligation left.
#[test]
fn shuttle_a_stop_settle_question_answers_once_the_confirming_generation_completes() {
    explore(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let domain = domain();
            let emitter = NodeRef::new(ModelKind::Emitter, emitter_name("out"));
            let counters = runtime.node_quiesce_counters(&domain, emitter);
            let mut participant = runtime.force_flush_participant(&domain, counters);
            runtime.force_flush_domain(&domain);

            let asking = runtime.clone();
            let asked = domain.clone();
            let question = nervix_primitives::task::spawn(async move {
                asking.settle_stopping_domain(&asked, |_| {}).await
            });
            let completing = nervix_primitives::task::spawn(async move {
                nervix_primitives::task::yield_now().await;
                let completion = participant
                    .pending_completion()
                    .assured("the domain's flush coordinator stays open while the domain stops")
                    .assured("the confirming generation reached the participant");
                assert!(completion.complete());
                participant
            });
            let participant = completing.await.assured(CHECK_TASK_JOINS);
            let settled = question.await.assured(CHECK_TASK_JOINS);
            assert_eq!(
                settled.flush_obligations, 0,
                "the settling question answered before the confirming generation completed"
            );
            drop(participant);
        });
    });
}

/// The report a node owes its stop's owner waits for the node's teardown and answers once the
/// teardown ended, wherever the ledger's changes fall between its registration, its read and its
/// wait, and never with a teardown that has not ended.
#[test]
fn shuttle_a_held_stop_report_answers_once_the_teardown_ends() {
    explore(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let domain = domain();
            runtime.begin_stop_ledger(&domain, TEARDOWN);

            let asking = runtime.clone();
            let asked = domain.clone();
            let question = nervix_primitives::task::spawn(async move {
                asking
                    .stop_report_once_torn_down(&asked, TEARDOWN.start_version)
                    .await
            });
            let tearing = runtime.clone();
            let torn = domain.clone();
            let teardown = nervix_primitives::task::spawn(async move {
                tearing.record_stop_cuts(&torn, TEARDOWN);
                nervix_primitives::task::yield_now().await;
                tearing.complete_stop_ledger(&torn, TEARDOWN, &StopCuts::default());
            });
            teardown.await.assured(CHECK_TASK_JOINS);
            let answer = question.await.assured(CHECK_TASK_JOINS);
            assert_eq!(answer, StopReportAnswer::Reported(StopCuts::default()));
        });
    });
}

/// A completed stop's teardown waits until no emitter of the domain has a publish on the wire: the
/// wait registers with every emitter's count before it reads them, so the last publish ending
/// between its read and its wait still ends it, and it never ends while one is on the wire.
#[test]
fn shuttle_a_teardown_waits_for_every_publish_on_the_wire_to_end() {
    explore(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let domain = domain();
            let first = publishes_on_the_wire(&runtime, &domain, "first");
            let second = publishes_on_the_wire(&runtime, &domain, "second");
            first.add(1);
            second.add(ON_THE_WIRE - 1);

            let waiting = runtime.clone();
            let waited = domain.clone();
            let observed = [first.clone(), second.clone()];
            let teardown = nervix_primitives::task::spawn(async move {
                waiting.finish_publishes_on_the_wire(&waited).await;
                let left: usize = observed.iter().map(|count| count.read()).sum();
                assert_eq!(
                    left, 0,
                    "the teardown went on while a publish was on the wire"
                );
            });
            let ending = nervix_primitives::task::spawn(async move {
                second.subtract(ON_THE_WIRE - 1);
                nervix_primitives::task::yield_now().await;
                first.subtract(1);
                (first, second)
            });
            let counts = ending.await.assured(CHECK_TASK_JOINS);
            teardown.await.assured(CHECK_TASK_JOINS);
            drop(counts);
        });
    });
}

/// Dropping a held stop question, at any point of its wait, leaves no registration armed on the
/// counts it observed, so their publishers notify nobody afterwards.
#[test]
fn shuttle_a_cancelled_stop_question_leaves_no_registration() {
    explore(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let domain = domain();
            let wire = publishes_on_the_wire(&runtime, &domain, "out");
            wire.add(1);

            let asking = runtime.clone();
            let asked = domain.clone();
            let question = nervix_primitives::task::spawn(async move {
                match asking.release_stopping_domain(&asked, |_| {}).await {}
            });
            nervix_primitives::task::yield_now().await;
            question.abort();
            let withdrawn = question.await;
            assert!(
                withdrawn.is_err(),
                "a release question ends only when it is withdrawn"
            );
            assert!(
                !wire.is_observed(),
                "a cancelled question left the count of publishes on the wire armed"
            );
        });
    });
}

/// A retry coming due while a stop confirms and settles a node either sees the emitter rest mark
/// and starts no attempt, or starts before the mark and finishes before the emitter completes the
/// confirming flush generation—so if it delivers, the settling step sees the acknowledgement on
/// its way and never concludes that the node is at rest before the source hears of it.
#[test]
fn shuttle_a_retry_coming_due_during_stop_confirmation_is_either_rested_or_heard_by_its_source() {
    explore(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let domain = domain();
            crate::runtime::install_test_domain_status(
                &runtime,
                &domain,
                nervix_models::DomainStatus::Stopping,
            );
            let clock = runtime
                .domain_clock_lifecycle(&domain)
                .assured("the stopping domain owns its clock lifecycle")
                .bind()
                .assured("a stopping domain's clock can be bound");
            let emitter_ref = emitter_node("out");
            let counters = runtime.node_quiesce_counters(&domain, emitter_ref.clone());
            let mut participant = runtime.force_flush_participant(&domain, counters);
            let emitter = RowHolder::install(&runtime, &domain, emitter_ref);

            // The record is already held for retry (not in motion).
            let (taken, mut completion) = emitter.take_row();
            let held = taken.acknowledgement();
            taken.let_go();

            let delivered = Arc::new(AtomicBool::new(false));
            let confirmed = Arc::new(AtomicBool::new(false));
            let (stop_done_tx, mut stop_done_rx) = watch::channel(false);

            let confirms = confirmed.clone();
            let source = nervix_primitives::task::spawn(async move {
                loop {
                    nervix_primitives::task::consume_budget().await;
                    if let AckProgress::Complete(outcome) = completion.wait_for_progress().await {
                        assert_eq!(outcome, AckOutcome::Ack);
                        break;
                    }
                }
                nervix_primitives::task::yield_now().await;
                confirms.store(true, Ordering::SeqCst);
                drop(completion);
            });

            // Models the single-task emitter loop: it checks `clock.emitters_rest()` before
            // starting a retry, completes any in-flight publish before handling a confirming
            // force-flush generation, and starts no retry once rested.
            let emitter_clock = clock.clone();
            let emitter_delivered = delivered.clone();
            let emitter_task = nervix_primitives::task::spawn(async move {
                let mut tried = false;
                let mut retry_due = std::pin::pin!(nervix_primitives::task::yield_now());
                loop {
                    nervix_primitives::task::consume_budget().await;
                    if *stop_done_rx.borrow_and_update() {
                        break;
                    }
                    nervix_primitives::select! {
                        () = &mut retry_due, if !tried => {
                            tried = true;
                            if !emitter_clock.emitters_rest() {
                                // Yield between reading `emitters_rest` and taking the row up to
                                // model a retry already entering its Wake arm right as Confirm runs.
                                nervix_primitives::task::yield_now().await;
                                let row = emitter.take_up(held.clone());
                                nervix_primitives::task::yield_now().await;
                                emitter_delivered.store(true, Ordering::SeqCst);
                                row.finish();
                            }
                        }
                        flush = participant.changed() => {
                            if let Ok(flush) = flush {
                                flush.complete();
                            }
                        }
                        changed = stop_done_rx.changed() => {
                            if changed.is_err() || *stop_done_rx.borrow_and_update() {
                                break;
                            }
                        }
                    }
                }
                // Once confirmation rested the node, a retry waking during teardown must see rest.
                assert!(
                    emitter_clock.emitters_rest(),
                    "emitters must remain rested after confirmation settles"
                );
                participant
            });

            // Run confirm + settle rounds until the node rests cleanly.
            loop {
                nervix_primitives::task::consume_budget().await;
                let confirming = runtime.confirm_stopping_domain(&domain, 1);
                if confirming.moving() {
                    nervix_primitives::task::yield_now().await;
                    continue;
                }
                let settled = runtime.settle_stopping_domain(&domain, |_| {}).await;
                if !settled.moving() && confirming.motion == settled.motion {
                    break;
                }
                nervix_primitives::task::yield_now().await;
            }

            assert!(
                confirmed.load(Ordering::SeqCst) || !delivered.load(Ordering::SeqCst),
                "the stop settled while a retry delivered a record whose source had not heard"
            );
            assert!(
                clock.emitters_rest(),
                "a settled stop must leave emitters rested for teardown"
            );
            // End the source waiter before `emitter_task` drops the held `AckSet` of a rested retry.
            source.abort();
            match source.await {
                Ok(()) | Err(nervix_primitives::task::Cancelled) => {}
            }
            stop_done_tx.send_replace(true);
            let participant = emitter_task.await.assured(CHECK_TASK_JOINS);
            drop(participant);
        });
    });
}
