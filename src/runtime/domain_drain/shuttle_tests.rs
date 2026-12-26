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

use std::collections::BTreeSet;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::PausedDrainStep;
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::{
    DomainName, DomainNodeRef, DomainNodeUnitRef, ModelKind, ModelName, NodeRef, Unit,
};
use nervix_primitives::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
    mpsc, watch,
};

use super::{
    super::{
        DomainActivityGuard, NodeQuiesceCounters, OutputBufferQuiesceGauge, Runtime,
        emitter_buffer::EmitterBufferedMessages, force_flush::DomainForceFlushParticipant,
    },
    DomainAcknowledgements, DomainDrainStatus, DomainQuestion, DrainReach, FlushDemand,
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
            runtime.record_applied_runtime_revision(PAUSING_REVISION, []);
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
                    .drain_paused_domain(
                        &asked,
                        PAUSING_REVISION,
                        PausedDrainStep::Release,
                        &[],
                        |status| {
                            announced.send_replace(Some(status));
                        },
                    )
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
            runtime.record_applied_runtime_revision(PAUSING_REVISION - 1, []);
            let applied = Arc::new(AtomicUsize::new(0));
            let (announced, mut readings) = watch::channel(None);

            let asking = runtime.clone();
            let asked = domain.clone();
            let observed = applied.clone();
            let question = nervix_primitives::task::spawn(async move {
                asking
                    .drain_paused_domain(
                        &asked,
                        PAUSING_REVISION,
                        PausedDrainStep::Release,
                        &[],
                        |status| {
                            assert_eq!(
                                observed.load(Ordering::SeqCst),
                                1,
                                "the question announced a reading before the node applied the \
                                 pausing revision"
                            );
                            announced.send_replace(Some(status));
                        },
                    )
                    .await
            });
            let applying = runtime.clone();
            let application = nervix_primitives::task::spawn(async move {
                nervix_primitives::task::yield_now().await;
                applied.store(1, Ordering::SeqCst);
                applying.record_applied_runtime_revision(PAUSING_REVISION, []);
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
            runtime.record_applied_runtime_revision(PAUSING_REVISION, []);
            let buffer = emitter_buffer(&runtime, &domain);
            buffer.hold_for_test(1);
            let tracker = runtime.generator_activity_tracker(&domain);

            let asking = runtime.clone();
            let asked = domain.clone();
            let question = nervix_primitives::task::spawn(async move {
                asking
                    .drain_paused_domain(
                        &asked,
                        PAUSING_REVISION,
                        PausedDrainStep::Release,
                        &[],
                        |_| {},
                    )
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
                            reach: DrainReach::Domain,
                            acknowledgements: Some(DomainAcknowledgements::Every),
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

/// Rows that reach the collecting junction one at a time.
const ARRIVING_ROWS: usize = 3;

fn junction(name: &str) -> NodeRef {
    NodeRef::new(
        ModelKind::Junction,
        ModelName::parse(name).assured("valid junction"),
    )
}

/// A junction that would hold every row it takes in for its whole collect time, so only a force
/// flush makes it deliver one.
struct CollectingJunction {
    flushes: DomainForceFlushParticipant,
    collected: OutputBufferQuiesceGauge,
    rows: usize,
}

impl CollectingJunction {
    fn on(runtime: &Runtime, domain: &DomainName, counters: &Arc<NodeQuiesceCounters>) -> Self {
        Self {
            flushes: runtime.force_flush_participant(domain, counters.clone()),
            collected: OutputBufferQuiesceGauge::new(counters.clone()),
            rows: 0,
        }
    }

    /// Takes rows in and delivers what it collected on each flush, until it delivered `rows`.
    async fn deliver(mut self, mut arrivals: mpsc::Receiver<()>, rows: usize) {
        let mut delivered = 0_usize;
        while delivered < rows {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                Some(()) = arrivals.recv() => {
                    self.collected.add_batch();
                    self.rows += 1;
                }
                flush = self.flushes.changed() => {
                    let flush = flush.assured("the coordinator stays open while the check runs");
                    self.collected.remove_batches(self.rows);
                    delivered += self.rows;
                    self.rows = 0;
                    flush.complete();
                }
            }
        }
    }
}

/// A question that names a collecting junction has it deliver every row that reaches it, wherever
/// the arrival falls against the junction's flush and the question's registration, reads and waits.
/// Another graph node the question names never finishes its flush, as an emitter retrying a
/// destination that is down does not, and holds up none of them.
#[test]
fn shuttle_a_delivery_question_delivers_every_row_that_arrives_around_its_flushes() {
    explore(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let domain = domain();
            let collecting = junction("collecting");
            let counters = runtime.node_quiesce_counters(&domain, collecting.clone());
            let stuck = junction("unavailable");
            let mut unavailable = runtime.force_flush_participant(
                &domain,
                runtime.node_quiesce_counters(&domain, stuck.clone()),
            );
            runtime.force_flush_domain(&domain);
            let never_finished = unavailable
                .pending_completion()
                .assured("the domain's flush coordinator stays open while the check runs")
                .assured("the domain's generation asks every participant");
            let junction = CollectingJunction::on(&runtime, &domain, &counters);

            let asking = runtime.clone();
            let asked = domain.clone();
            let question = nervix_primitives::task::spawn(async move {
                let graph_nodes = BTreeSet::from([collecting, stuck]);
                asking.deliver_rows_of(&asked, &graph_nodes).await
            });
            let (arriving, arrivals) = mpsc::channel(1);
            let sending = nervix_primitives::task::spawn(async move {
                for _ in 0..ARRIVING_ROWS {
                    nervix_primitives::task::consume_budget().await;
                    arriving
                        .send(())
                        .await
                        .assured("the junction takes rows in until it delivered every one");
                }
            });

            // A row no flush is asked for would rest in the junction, and this join would never
            // return.
            junction.deliver(arrivals, ARRIVING_ROWS).await;
            sending.await.assured(CHECK_TASK_JOINS);
            question.abort();
            drop(never_finished);
        });
    });
}

/// Dropping a question that names graph nodes, at any point of its wait, leaves no registration
/// armed on their work counts, so a row costs its junction nothing more afterwards.
#[test]
fn shuttle_a_cancelled_delivery_question_leaves_no_registration() {
    explore(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let domain = domain();
            let collecting = junction("collecting");
            let counters = runtime.node_quiesce_counters(&domain, collecting.clone());
            let mut junction = CollectingJunction::on(&runtime, &domain, &counters);

            let asking = runtime.clone();
            let asked = domain.clone();
            let question = nervix_primitives::task::spawn(async move {
                let graph_nodes = BTreeSet::from([collecting]);
                asking.deliver_rows_of(&asked, &graph_nodes).await
            });
            junction.collected.add_batch();
            nervix_primitives::task::yield_now().await;
            question.abort();
            let withdrawn = question.await;
            assert!(
                withdrawn.is_err(),
                "a standing question ends only when it is withdrawn"
            );
            assert!(
                !counters.admitted_count().is_observed(),
                "a cancelled question left the junction's work count armed"
            );
        });
    });
}
