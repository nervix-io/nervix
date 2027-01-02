//! The wait until the processors a swap ends are empty, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariants that the swap takes a processor for empty only once the processor has
//!   taken in every batch its input relay had queued for it and is done with each, and once every
//!   guest was asked to flush after its last batch or has ended.
//! - **Depends on.** The production wait, the queue of a relay's reader, the domain's force-flush
//!   coordinator and the model harness's Shuttle runner.
//! - **Must not know.** What a processor makes of a batch, or why the swap ends it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_models::AckMode;
use nervix_primitives::{
    sync::{StdArc, mpsc},
    unmodeled::sync::atomic::{AtomicBool, AtomicUsize, Ordering},
};
use nonzero_ext::nonzero;

use super::*;
use crate::runtime::{
    entity_gate::BranchQuiesceDepths,
    test_fixtures::{install_test_domain_execution, quiesce_test_batch, test_junction},
};

/// The batch that waits in the processor's queue, and the one that follows it as that place is
/// free.
const BATCHES: usize = 2;

const CHECK_TASK_JOINS: &str =
    "a check task that panics fails the execution before its join returns";

/// The junction `ends` finishes its batches while the swap waits for it. The queue counts a batch
/// until the junction counts it as work, and whatever leaves either wakes the swap, so the swap
/// neither ends the wait early nor waits for good.
fn a_processor_is_empty_only_once_it_is_done_with_what_was_queued() {
    shuttle::future::block_on(async {
        let runtime = Runtime::default();
        let domain = domain("default");
        let incoming = named::<RelayName>("incoming");
        let mut nodes = test_event_relays(&["incoming", "result"]);
        nodes.push(test_junction("ends", "incoming", "result"));
        install_test_domain_execution(&runtime, &domain, nodes, DomainRoutingSnapshot::default());
        let fanout = RelayBoundaryFanout::unparametrized_with_capacity(nonzero!(1_usize));
        runtime.inner.relay_boundary_fanouts.insert(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, incoming.clone()),
            fanout.clone(),
        );
        let owner = NodeUnitRef::new(
            NodeRef::new(ModelKind::Junction, named::<ModelName>("ends")),
            Unit::SINGLE,
        );
        let mut input = fanout.register_reader(&owner.node, AckMode::Attached);
        let services = test_services_of(fanout);
        let counters = runtime.unit_quiesce_counters(&domain, owner.clone());
        let registered = NodeQuiesceInputs::register(
            counters.clone(),
            vec![(incoming.clone(), input.backlog())],
        );
        runtime
            .ingest_stream_boundary_message(&domain, &incoming, &services, &quiesce_test_batch())
            .await
            .assured("the queue has room for one batch");

        let done = StdArc::new(AtomicUsize::new(0));
        let finished = done.clone();
        let work = counters.clone();
        let serving = nervix_primitives::task::spawn(async move {
            for _ in 0..BATCHES {
                let received =
                    std::future::poll_fn(|cx| input.poll_recv_with_quiesce(cx, Some(&work))).await;
                let (_batch, in_hand) = received.assured("the relay hands on two batches");
                // This records the batch without contributing a modeled ordering or wakeup.
                finished.fetch_add(1, Ordering::SeqCst);
                drop(in_hand);
            }
            (registered, input)
        });
        // The second batch is in the queue before the swap begins to wait, as one is that left the
        // relay before the swap held it.
        runtime
            .ingest_stream_boundary_message(&domain, &incoming, &services, &quiesce_test_batch())
            .await
            .assured("the queue has room once the first batch is taken");

        let (tenure, _told) = watch::channel(UnitTenure::Stays);
        let leaving = LeavingUnits {
            units: vec![LeavingUnit {
                owner,
                counters,
                tenure,
                keeps_waiting_input: false,
                _told: None,
            }],
        };
        let emptied = runtime
            .flush_until_empty(&domain, &leaving, &[])
            .await
            .assured("no relay further down keeps the junction from emptying");
        assert_eq!(emptied, Emptying::Emptied);
        assert_eq!(
            done.load(Ordering::SeqCst),
            BATCHES,
            "the swap took the junction for empty while a batch was on its way through it"
        );
        drop(serving.await.assured(CHECK_TASK_JOINS));
    });
}

/// How a branch lets go of the row its guest keeps.
#[derive(Debug, Clone, Copy)]
enum LettingGo {
    /// The guest releases the row as the branch answers a flush.
    AsItFlushes,
    /// The branch ends, as when its partition removes it. It leaves the domain's flushes before its
    /// count of unflushed guests falls, so only that count tells the swap.
    AsItEnds,
}

fn guest_that_keeps_a_row() -> BranchQuiesceDepths {
    BranchQuiesceDepths {
        unflushed_guest: true,
        ..BranchQuiesceDepths::default()
    }
}

/// The branch of a WASM processor. It takes part in the domain's flushes from its first poll on,
/// takes its one batch before it answers a flush, and says in `released` when its guest let go of
/// the row in it.
async fn run_guest_branch(
    runtime: Runtime,
    domain: DomainName,
    counters: Arc<NodeQuiesceCounters>,
    letting_go: LettingGo,
    mut input: mpsc::Receiver<NodeQuiesceWorkGuard>,
    released: StdArc<AtomicBool>,
) {
    let mut participant = runtime.force_flush_participant(&domain, counters.clone());
    let mut gauges = BranchQuiesceGauges::new(counters);
    let mut keeps_a_row = false;
    loop {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::select! {
            biased;
            Some(batch) = input.recv() => {
                gauges.publish(guest_that_keeps_a_row());
                keeps_a_row = true;
                drop(batch);
                if let LettingGo::AsItEnds = letting_go {
                    nervix_primitives::task::yield_now().await;
                    drop(participant);
                    nervix_primitives::task::yield_now().await;
                    // This records the end without contributing a modeled ordering or wakeup.
                    released.store(true, Ordering::SeqCst);
                    return;
                }
            }
            flush = participant.changed() => {
                let flush = flush.assured("the domain flushes for as long as the check runs");
                if keeps_a_row {
                    released.store(true, Ordering::SeqCst);
                }
                gauges.publish(BranchQuiesceDepths::default());
                assert!(flush.complete());
                if keeps_a_row {
                    return;
                }
            }
        }
    }
}

/// The unit took the batch from its relay before the swap held that relay, and its supervisor hands
/// it to the branch at any moment after that, also to one that has yet to start. The flush the swap
/// asks for as it begins can come before the batch does.
fn a_processor_is_empty_only_once_its_guest_let_go_of_its_last_batch(letting_go: LettingGo) {
    shuttle::future::block_on(async {
        let runtime = Runtime::default();
        let domain = domain("default");
        let owner = NodeUnitRef::new(
            NodeRef::new(ModelKind::WasmProcessor, named::<ModelName>("ends")),
            Unit::SINGLE,
        );
        let counters = runtime.unit_quiesce_counters(&domain, owner.clone());
        let batch = NodeQuiesceWorkGuard::begin(counters.clone()).for_taken_in_batch();

        let released = StdArc::new(AtomicBool::new(false));
        let (hand_over, input) = mpsc::channel(1);
        let branch = nervix_primitives::task::spawn(run_guest_branch(
            runtime.clone(),
            domain.clone(),
            counters.clone(),
            letting_go,
            input,
            released.clone(),
        ));
        let supervisor = nervix_primitives::task::spawn(async move {
            hand_over
                .send(batch)
                .await
                .assured("the branch takes its input until it has the batch");
        });

        let (tenure, _told) = watch::channel(UnitTenure::Stays);
        let leaving = LeavingUnits {
            units: vec![LeavingUnit {
                owner,
                counters,
                tenure,
                keeps_waiting_input: false,
                _told: None,
            }],
        };
        let emptied = runtime
            .flush_until_empty(&domain, &leaving, &[])
            .await
            .assured("no relay further down keeps the processor from emptying");
        assert_eq!(emptied, Emptying::Emptied);
        assert!(
            released.load(Ordering::SeqCst),
            "the swap took the processor for empty while its guest still kept a row"
        );
        supervisor.await.assured(CHECK_TASK_JOINS);
        branch.await.assured(CHECK_TASK_JOINS);
    });
}

#[test]
fn shuttle_a_processor_is_empty_only_once_it_is_done_with_what_was_queued() {
    check_random_and_pct(a_processor_is_empty_only_once_it_is_done_with_what_was_queued);
}

/// A local replacement keeps a batch once it returns from an ending branch to the unit's queue.
/// The pre-handoff drain must see it while the branch still has it, and wake when ownership
/// changes even though the number of unread batches stays the same.
#[test]
fn shuttle_a_swap_can_keep_unread_input_once_the_branch_gives_it_back() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let domain = domain("default");
            let incoming = named::<RelayName>("incoming");
            let mut nodes = test_event_relays(&["incoming", "result"]);
            nodes.push(test_junction("ends", "incoming", "result"));
            install_test_domain_execution(
                &runtime,
                &domain,
                nodes,
                DomainRoutingSnapshot::default(),
            );
            let fanout = RelayBoundaryFanout::unparametrized_with_capacity(nonzero!(1_usize));
            runtime.inner.relay_boundary_fanouts.insert(
                DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, incoming.clone()),
                fanout.clone(),
            );
            let owner = NodeUnitRef::new(
                NodeRef::new(ModelKind::Junction, named::<ModelName>("ends")),
                Unit::SINGLE,
            );
            let input = fanout.register_branch_readers(&owner.node, AckMode::Attached, owner.unit);
            let branch = input.attach(input.part_of(&None, 1).assured("the relay has one part"));
            let counters = runtime.unit_quiesce_counters(&domain, owner.clone());
            let registered = NodeQuiesceInputs::register(
                counters.clone(),
                vec![(incoming.clone(), input.backlog())],
            );
            runtime
                .ingest_stream_boundary_message(
                    &domain,
                    &incoming,
                    &test_services_of(fanout),
                    &quiesce_test_batch(),
                )
                .await
                .assured("the relay has room for one batch");

            let work = counters.clone();
            let returning = nervix_primitives::task::spawn(async move {
                registered.retain_waiting_input(true);
                assert_eq!(
                    work.queued_for_handoff(),
                    1,
                    "the branch still has the batch"
                );
                drop(branch);
                (registered, input)
            });
            let (tenure, _told) = watch::channel(UnitTenure::LeavesWaitingInput);
            let leaving = LeavingUnits {
                units: vec![LeavingUnit {
                    owner,
                    counters: counters.clone(),
                    tenure,
                    keeps_waiting_input: true,
                    _told: None,
                }],
            };
            let emptied = runtime
                .flush_until_empty(&domain, &leaving, &[])
                .await
                .assured("nothing else keeps the unit from emptying");
            assert_eq!(emptied, Emptying::Emptied);
            let (registered, input) = returning.await.assured(CHECK_TASK_JOINS);
            assert_eq!(
                counters.queued(),
                1,
                "the replacement still has the batch to read"
            );
            drop(registered);
            let mut successor =
                input.attach(input.part_of(&None, 1).assured("the same part stays"));
            let RelayTryRecv::Batch((batch, _)) = successor.try_recv_with_quiesce(None) else {
                panic!("the successor takes the returned batch");
            };
            batch.ack_success();
            assert!(matches!(
                successor.try_recv_with_quiesce(None),
                RelayTryRecv::Empty
            ));
        });
    });
}

#[test]
fn shuttle_a_processor_is_empty_only_once_its_guest_flushed_after_its_last_batch() {
    check_random_and_pct(|| {
        a_processor_is_empty_only_once_its_guest_let_go_of_its_last_batch(LettingGo::AsItFlushes);
    });
}

#[test]
fn shuttle_a_processor_is_empty_once_the_branch_whose_guest_it_waits_for_has_ended() {
    check_random_and_pct(|| {
        a_processor_is_empty_only_once_its_guest_let_go_of_its_last_batch(LettingGo::AsItEnds);
    });
}
