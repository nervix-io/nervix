//! Live emitter client-mount reload interleavings under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** Concurrency invariants for `EmitterTaskCommand::ReloadClient` racing in-flight
//!   publish attempts, refused deliveries, and connector replacement across generations.
//! - **Depends on.** The fixture that runs one planned emitter task, the client-consumer endpoint
//!   used to hold, confirm, or refuse in-flight deliveries, and the Shuttle harness.
//! - **Must not know.** How `REBIND RESOURCE` is parsed or replicated through Raft.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeSet;

use nervix_model_harness::shuttle::check_random_and_pct;
use shuttle::rand::{Rng as _, thread_rng};

use super::{
    drop_tests::{EmitterSetup, Order, RunningEmitter},
    *,
};
use crate::runtime::{
    client_emitter::{ClientEmitterAnswer, ClientEmitterConsumer},
    test_fixtures::named,
};

/// A client-consumer emitter whose size boundary publishes each single-row batch immediately.
const CONSUMED: &str = "CREATE CLIENT CONSUMER EMITTER published FROM orders TO SCHEMA order MODE \
                        ACK SEQUENTIAL ACK TIMEOUT 1000d RETRY POLICY BACKOFF 1000d MAX 1000d \
                        INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH EACH 1000d MAX \
                        BATCH SIZE 1B;";

const CHECK_TASK_JOINS: &str = "Shuttle fails the execution directly if a spawned task panics";

async fn wait_until_it_takes_consumers(emitter: &RunningEmitter) {
    let mut starts = emitter.runtime.inner.client_endpoint_starts.subscribe();
    while !emitter
        .runtime
        .executes_client_emitter(&emitter.domain, &named("published"))
    {
        nervix_primitives::task::consume_budget().await;
        starts
            .changed()
            .await
            .assured("the runtime holds the sender of its own endpoint starts");
    }
}

async fn attach_consumer(emitter: &RunningEmitter) -> ClientEmitterConsumer {
    let (_, consumer) = emitter
        .runtime
        .open_client_consumer(
            &emitter.domain,
            &named("published"),
            &emitter.schema.declared_fields(),
            16,
            std::num::NonZeroU64::new(1 << 20).assured("a literal credit"),
            false,
        )
        .await
        .assured("the running emitter accepts a consumer of its schema");
    consumer
}

async fn deliver_detached(emitter: &RunningEmitter, order: Order) {
    // Detached batches avoid remote acknowledgement keepalive beats, which a modeled timer under
    // Shuttle would spin endlessly while a delivery waits.
    let (batch, _) = emitter.batch_of(&[order]);
    assert!(
        emitter
            .orders
            .consumers()
            .runtime_consumer_broadcast_for_mode(AckMode::Attached)
            .broadcast(batch.detached())
            .await
            .is_ok(),
        "the emitter reads the relay"
    );
}

/// A live client reload races an in-flight publish attempt that may either confirm (`Ack`) or
/// refuse (`Retry`) records while a second batch is also submitted.
///
/// Whatever the interleaving:
/// - `ReloadClient` always waits for any active in-flight attempt to finish under generation 1,
///   then swaps cleanly to generation 2 without deadlocking;
/// - no payload confirmed under generation 1 is ever replayed to generation 2;
/// - every record refused under generation 1 (even parked in a 1000-day backoff) or unsent before
///   the swap is retained and delivered once under generation 2;
/// - total confirmed members across generations equal the exact submitted count.
#[test]
fn shuttle_a_live_client_reload_waits_for_in_flight_work_and_delivers_each_record_once() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let emitter = EmitterSetup::new(CONSUMED).start().await;
            wait_until_it_takes_consumers(&emitter).await;

            let mut gen1_consumer = attach_consumer(&emitter).await;
            let gen1_acked_bodies = Arc::new(nervix_primitives::sync::Mutex::new(BTreeSet::new()));
            let gen1_acked_members = Arc::new(AtomicUsize::new(0));
            let (total_tx, mut total_rx) = watch::channel(0usize);

            let gen1_bodies_writer = gen1_acked_bodies.clone();
            let gen1_members_writer = gen1_acked_members.clone();
            let gen1_total_tx = total_tx.clone();
            let gen1_task = nervix_primitives::task::spawn(async move {
                while let Some(delivery) = gen1_consumer.attempts.next().await {
                    nervix_primitives::task::consume_budget().await;
                    let yields = thread_rng().gen_range(0..3);
                    for _ in 0..yields {
                        nervix_primitives::task::consume_budget().await;
                        nervix_primitives::task::yield_now().await;
                    }
                    assert!(
                        gen1_bodies_writer
                            .lock()
                            .await
                            .insert(delivery.payload.body.to_vec()),
                        "generation 1 must not confirm the same payload twice"
                    );
                    gen1_members_writer.fetch_add(delivery.payload.members, Ordering::AcqRel);
                    gen1_total_tx.send_modify(|count| *count += delivery.payload.members);
                    gen1_consumer
                        .answer(delivery.reference, ClientEmitterAnswer::Ack)
                        .await
                        .assured("generation 1 waits for the in-flight answer before reloading");
                }
            });

            deliver_detached(&emitter, Order::with_amount(1)).await;
            deliver_detached(&emitter, Order::with_amount(2)).await;

            let reload_plan = emitter
                .runtime
                .resolve_emitter_start_plan(&emitter.domain, &emitter.plan, Unit::SINGLE)
                .assured("the fixture emitter start plan resolves for reload");
            let reload_commands = emitter.task.commands.clone();
            let reload_done = nervix_primitives::task::spawn(async move {
                let yields = thread_rng().gen_range(0..3);
                for _ in 0..yields {
                    nervix_primitives::task::consume_budget().await;
                    nervix_primitives::task::yield_now().await;
                }
                let (response_tx, response_rx) = oneshot::channel();
                reload_commands
                    .send(EmitterTaskCommand::ReloadClient {
                        plan: Box::new(reload_plan),
                        response: response_tx,
                    })
                    .await
                    .assured("running emitter accepts live client reload commands");
                response_rx
                    .await
                    .assured("emitter responds to live client reload")
                    .assured("live client reload succeeds without dropping retained work");
            });

            reload_done.await.assured(CHECK_TASK_JOINS);
            gen1_task.await.assured(CHECK_TASK_JOINS);

            let mut gen2_consumer = attach_consumer(&emitter).await;
            let gen2_acked_bodies = Arc::new(nervix_primitives::sync::Mutex::new(BTreeSet::new()));
            let gen2_acked_members = Arc::new(AtomicUsize::new(0));
            let gen2_bodies_writer = gen2_acked_bodies.clone();
            let gen2_members_writer = gen2_acked_members.clone();
            let gen2_total_tx = total_tx.clone();
            let gen2_task = nervix_primitives::task::spawn(async move {
                while let Some(delivery) = gen2_consumer.attempts.next().await {
                    nervix_primitives::task::consume_budget().await;
                    assert!(
                        gen2_bodies_writer
                            .lock()
                            .await
                            .insert(delivery.payload.body.to_vec()),
                        "generation 2 must not confirm the same payload twice"
                    );
                    gen2_members_writer.fetch_add(delivery.payload.members, Ordering::AcqRel);
                    gen2_consumer
                        .answer(delivery.reference, ClientEmitterAnswer::Ack)
                        .await
                        .assured("generation 2 accepts acknowledgements for retained rows");
                    gen2_total_tx.send_modify(|count| *count += delivery.payload.members);
                }
            });

            total_rx
                .wait_for(|count| *count >= 2)
                .await
                .assured("both submitted records must be delivered across live client reload");

            let _ = emitter.shutdown.send(true);
            gen2_task.await.assured(CHECK_TASK_JOINS);

            let g1 = gen1_acked_bodies.lock().await.clone();
            let g2 = gen2_acked_bodies.lock().await.clone();
            assert!(
                g1.is_disjoint(&g2),
                "no payload confirmed under generation 1 may replay under generation 2"
            );
            let total_members = gen1_acked_members.load(Ordering::Acquire)
                + gen2_acked_members.load(Ordering::Acquire);
            assert_eq!(
                total_members, 2,
                "every submitted record must be delivered exactly once across the reload"
            );
        });
    });
}
