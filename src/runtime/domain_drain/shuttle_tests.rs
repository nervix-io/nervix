//! Domain drain questions held on one node, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The registration, wake, revision and cancellation invariants a held domain question
//!   is held to while the domain's work leaves its owners.
//! - **Depends on.** The runtime's domain drain owner, the generator activity and emitter counts it
//!   reads, the applied runtime revisions, and the model harness's Shuttle runner.
//! - **Must not know.** How a coordinator carries the question, or what the work is.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::{DomainName, DomainNodeRef, DomainNodeUnitRef, ModelKind, ModelName, Unit};
use nervix_primitives::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
    watch,
};

use super::{
    super::{DomainActivityGuard, Runtime, emitter_buffer::EmitterBufferedMessages},
    DomainAcknowledgements, DomainDrainStatus, DomainQuestion, FlushDemand,
};

const RANDOM_ITERATIONS: usize = 1_000;
const PCT_ITERATIONS: usize = 1_000;
const PCT_DEPTH: usize = 3;

const CHECK_TASK_JOINS: &str =
    "a check task that panics fails the execution before its join returns";

/// The runtime revision the question names: the one whose application paused the domain.
const PAUSING_REVISION: u64 = 7;
/// Messages the emitter holds while the domain drains, released one at a time.
const HELD_MESSAGES: usize = 3;

/// Explores `invariant` under Shuttle's random scheduler and then under its PCT scheduler.
fn explore<F>(invariant: F)
where
    F: Fn() + Clone + Send + Sync + 'static,
{
    check_random(invariant.clone(), RANDOM_ITERATIONS);
    check_pct(invariant, PCT_ITERATIONS, PCT_DEPTH);
}

fn domain() -> DomainName {
    DomainName::parse("paused").assured("valid domain")
}

fn emitter_key(domain: &DomainName) -> DomainNodeUnitRef {
    DomainNodeUnitRef::new(
        DomainNodeRef::node_in(
            domain.clone(),
            ModelKind::Emitter,
            ModelName::parse("out").assured("valid emitter"),
        ),
        Unit::SINGLE,
    )
}

/// The buffer of an emitter of `domain` on `runtime`, publishing into the counts its node reads.
fn emitter_buffer(runtime: &Runtime, domain: &DomainName) -> EmitterBufferedMessages {
    let held = runtime
        .inner
        .emitter_buffers
        .entry(emitter_key(domain))
        .or_default()
        .clone();
    EmitterBufferedMessages::new(held)
}

/// Waits until the question announced a reading in which its part of the domain drained.
async fn wait_for_drained_reading(readings: &mut watch::Receiver<Option<DomainDrainStatus>>) {
    loop {
        nervix_primitives::task::consume_budget().await;
        if readings
            .borrow_and_update()
            .as_ref()
            .is_some_and(DomainDrainStatus::is_drained)
        {
            return;
        }
        readings
            .changed()
            .await
            .assured("the question keeps its announcing sender until it is withdrawn");
    }
}

/// A question that registers with the emitter's held count, the generator activity and the
/// applied revisions before it reads them announces its part drained once the last of them
/// settles, wherever the releases fall between its registration, its read and its wait.
#[test]
fn shuttle_a_paused_domain_question_announces_its_part_drained_once_its_last_work_leaves() {
    explore(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let domain = domain();
            runtime.record_applied_runtime_revision(PAUSING_REVISION);
            let buffer = emitter_buffer(&runtime, &domain);
            buffer.hold_for_test(HELD_MESSAGES);
            let mut generator =
                DomainActivityGuard::new(runtime.generator_activity_tracker(&domain));
            generator.set_active(true);
            let (announced, mut readings) = watch::channel(None);

            let asking = runtime.clone();
            let asked = domain.clone();
            let question = nervix_primitives::task::spawn(async move {
                asking
                    .drain_paused_domain(&asked, PAUSING_REVISION, &[], |status| {
                        announced.send_replace(Some(status));
                    })
                    .await
            });
            let releasing = nervix_primitives::task::spawn(async move {
                for left in (0..HELD_MESSAGES).rev() {
                    buffer.hold_for_test(left);
                    nervix_primitives::task::yield_now().await;
                }
                generator.set_active(false);
                buffer
            });
            let buffer = releasing.await.assured(CHECK_TASK_JOINS);
            wait_for_drained_reading(&mut readings).await;
            question.abort();
            drop(buffer);
        });
    });
}

/// A question that names the revision that paused the domain announces no reading from an older
/// state, however drained that state reads, and announces its part drained once the node applies
/// the revision.
#[test]
fn shuttle_a_paused_domain_question_waits_for_the_pausing_revision() {
    explore(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let domain = domain();
            runtime.record_applied_runtime_revision(PAUSING_REVISION - 1);
            let applied = Arc::new(AtomicUsize::new(0));
            let (announced, mut readings) = watch::channel(None);

            let asking = runtime.clone();
            let asked = domain.clone();
            let observed = applied.clone();
            let question = nervix_primitives::task::spawn(async move {
                asking
                    .drain_paused_domain(&asked, PAUSING_REVISION, &[], |status| {
                        assert_eq!(
                            observed.load(Ordering::SeqCst),
                            1,
                            "the question announced a reading before the node applied the pausing \
                             revision"
                        );
                        announced.send_replace(Some(status));
                    })
                    .await
            });
            let applying = runtime.clone();
            let application = nervix_primitives::task::spawn(async move {
                nervix_primitives::task::yield_now().await;
                applied.store(1, Ordering::SeqCst);
                applying.record_applied_runtime_revision(PAUSING_REVISION);
            });
            application.await.assured(CHECK_TASK_JOINS);
            wait_for_drained_reading(&mut readings).await;
            question.abort();
        });
    });
}

/// Dropping a held question, at any point of its wait, leaves no registration armed on the counts
/// it observed, so their publishers notify nobody afterwards.
#[test]
fn shuttle_a_cancelled_paused_domain_question_leaves_no_registration() {
    explore(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let domain = domain();
            runtime.record_applied_runtime_revision(PAUSING_REVISION);
            let buffer = emitter_buffer(&runtime, &domain);
            buffer.hold_for_test(1);
            let tracker = runtime.generator_activity_tracker(&domain);

            let asking = runtime.clone();
            let asked = domain.clone();
            let question = nervix_primitives::task::spawn(async move {
                asking
                    .drain_paused_domain(&asked, PAUSING_REVISION, &[], |_| {})
                    .await
            });
            nervix_primitives::task::yield_now().await;
            question.abort();
            let withdrawn = question.await;
            assert!(
                withdrawn.is_err(),
                "a standing question ends only when it is withdrawn"
            );
            let held = runtime
                .inner
                .emitter_buffers
                .get(&emitter_key(&domain))
                .map(|held| held.value().clone())
                .assured("the emitter's counts stay registered on its node");
            assert!(
                !held.drain_count().is_observed(),
                "a cancelled question left the emitter's count armed"
            );
            assert!(
                !tracker.is_observed(),
                "a cancelled question left the generator activity armed"
            );
            drop(buffer);
        });
    });
}

/// Messages a burst releases at once, leaving one held.
const BURST: usize = 3;

/// A burst of releases costs a waiting question one more read, never one read for each release:
/// the question reads the state the burst left at most twice before the last release, once for the
/// burst and once more only when a release fell between its registration and its read, wherever the
/// releases fall against its registrations, reads and waits.
#[test]
fn shuttle_a_burst_of_releases_costs_one_more_read() {
    explore(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let domain = domain();
            let buffer = emitter_buffer(&runtime, &domain);
            buffer.hold_for_test(BURST + 1);
            // Reads that found the one message the burst leaves held.
            let (counted, mut reads_after_burst) = watch::channel(0_usize);

            let asking = runtime.clone();
            let asked = domain.clone();
            let question = nervix_primitives::task::spawn(async move {
                asking
                    .hold_domain_question(
                        DomainQuestion {
                            domain: &asked,
                            acknowledgements: DomainAcknowledgements::Every,
                            flush: FlushDemand::None,
                            read: |runtime: &Runtime| {
                                let status = runtime.domain_drain_status(&asked);
                                if status.buffered_emitter_messages == 1 {
                                    counted.send_modify(|reads| *reads += 1);
                                }
                                status
                            },
                            settled: DomainDrainStatus::is_drained,
                        },
                        |_| {},
                    )
                    .await
            });
            let releasing = nervix_primitives::task::spawn(async move {
                for left in (1..=BURST).rev() {
                    buffer.hold_for_test(left);
                }
                // The question registered before each of its reads, so a burst after its last
                // read wakes it to read what the burst left before the last message leaves.
                reads_after_burst
                    .wait_for(|reads| *reads >= 1)
                    .await
                    .assured("the question keeps the counting sender until it settles");
                buffer.hold_for_test(0);
                (buffer, reads_after_burst)
            });
            let (buffer, reads_after_burst) = releasing.await.assured(CHECK_TASK_JOINS);
            let status = question.await.assured(CHECK_TASK_JOINS);
            assert!(status.is_drained());
            let reads = *reads_after_burst.borrow();
            assert!(
                (1..=2).contains(&reads),
                "a burst of {BURST} releases cost {reads} reads of the state it left"
            );
            drop(buffer);
        });
    });
}
