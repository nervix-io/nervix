//! A saving node's waits, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The registration and wake invariants a node's save is held to while it waits for the
//!   work of every domain it runs to leave its owners, its ingestors' transport confirmations
//!   included.
//! - **Depends on.** The runtime's save, the emitter counts and acknowledgement trackers it reads,
//!   and the model harness's Shuttle runner.
//! - **Must not know.** What the work is, or how the node stops after its save.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::{
    DomainName, DomainNodeRef, DomainNodeUnitRef, IngestorName, ModelKind, ModelName, Unit,
};

use super::super::{Runtime, emitter_buffer::EmitterBufferedMessages};

const RANDOM_ITERATIONS: usize = 1_000;
const PCT_ITERATIONS: usize = 1_000;
const PCT_DEPTH: usize = 3;

const CHECK_TASK_JOINS: &str =
    "a check task that panics fails the execution before its join returns";

/// Positions an ingestor's transport still confirms when the save's work rests.
const CONFIRMING: usize = 2;

/// Explores `invariant` under Shuttle's random scheduler and then under its PCT scheduler.
fn explore<F>(invariant: F)
where
    F: Fn() + Clone + Send + Sync + 'static,
{
    check_random(invariant.clone(), RANDOM_ITERATIONS);
    check_pct(invariant, PCT_ITERATIONS, PCT_DEPTH);
}

fn domain(raw: &str) -> DomainName {
    DomainName::parse(raw).assured("valid domain")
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

/// The messages the emitter of `domain` holds on `runtime`.
fn held(runtime: &Runtime, domain: &DomainName) -> usize {
    match runtime.inner.emitter_buffers.get(&emitter_key(domain)) {
        Some(messages) => messages.value().held(),
        None => 0,
    }
}

/// A save registers with the owners of every domain it saves before each look at them, so work
/// leaving any of them wakes its next look, and it ends once every domain rests, wherever the
/// releases fall between its registrations, its looks and its waits.
#[test]
fn shuttle_a_saving_node_looks_again_when_work_leaves_any_of_its_domains() {
    explore(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let first = domain("first");
            let second = domain("second");
            let first_buffer = emitter_buffer(&runtime, &first);
            let second_buffer = emitter_buffer(&runtime, &second);
            first_buffer.hold_for_test(1);
            second_buffer.hold_for_test(1);

            let saving = runtime.clone();
            let saved = [first.clone(), second.clone()];
            let save = nervix_primitives::task::spawn(async move {
                saving
                    .read_domains_until(
                        |_runtime| saved.to_vec(),
                        |runtime, domains, _run| {
                            let rested = domains.iter().all(|domain| held(runtime, domain) == 0);
                            rested.then_some(())
                        },
                    )
                    .await;
                for domain in &saved {
                    assert_eq!(
                        held(&saving, domain),
                        0,
                        "the save ended while a domain still held work"
                    );
                }
            });
            let releasing = nervix_primitives::task::spawn(async move {
                second_buffer.hold_for_test(0);
                nervix_primitives::task::yield_now().await;
                first_buffer.hold_for_test(0);
                (first_buffer, second_buffer)
            });
            let buffers = releasing.await.assured(CHECK_TASK_JOINS);
            save.await.assured(CHECK_TASK_JOINS);
            drop(buffers);
        });
    });
}

/// A save waits until its ingestors' transports confirmed every position their graphs
/// acknowledged: it registers with the tracker's count of confirmations before each look, so the
/// last confirmation ending between a look and the wait after it still wakes the next look, and no
/// look finds the domain at rest while one is outstanding.
#[test]
fn shuttle_a_save_waits_for_every_transport_confirmation_to_end() {
    explore(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let domain = domain("saved");
            let trackers = runtime.ingestor_ack_root_trackers(
                &domain,
                &IngestorName::parse("source").assured("valid ingestor"),
                Unit::SINGLE,
            );
            let mut completions = Vec::with_capacity(CONFIRMING);
            for _ in 0..CONFIRMING {
                let (root, completion) = trackers.confirmed_root();
                root.ack_success();
                completions.push(completion);
            }

            let saving = runtime.clone();
            let saved = domain.clone();
            let save = nervix_primitives::task::spawn(async move {
                saving
                    .read_domains_until(
                        |_runtime| vec![saved.clone()],
                        |runtime, domains, _run| {
                            let rested = domains
                                .iter()
                                .all(|domain| !runtime.observe_stopping_domain(domain).moving());
                            rested.then_some(())
                        },
                    )
                    .await;
                let confirming = saving
                    .inner
                    .in_flight_by_domain
                    .get(&saved)
                    .map(|tracker| tracker.value().confirmations().confirming)
                    .assured("the domain's tracker stays registered on its node");
                assert_eq!(
                    confirming, 0,
                    "the save ended while a transport still confirmed a position"
                );
            });
            let confirming = nervix_primitives::task::spawn(async move {
                for completion in completions {
                    drop(completion);
                    nervix_primitives::task::yield_now().await;
                }
            });
            confirming.await.assured(CHECK_TASK_JOINS);
            save.await.assured(CHECK_TASK_JOINS);
        });
    });
}
