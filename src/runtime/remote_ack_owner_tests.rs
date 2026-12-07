//! Remote correlation lifetime and exact-generation properties over production owners.
//!
//! Layer: test harness.
//! - **Owns.** Bounded admission, independent record outcomes and stale-generation assertions.
//! - **Depends on.** Remote correlation owners and current acknowledgement trees.
//! - **Must not know.** Serialized live ACKs, connectors or persistent state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use futures_util::FutureExt as _;

use super::*;

/// The process epoch of the receiver run that admits the fixtures' records.
const RECEIVER_RUN: u64 = 11;

fn receiver() -> ClusterNodeName {
    ClusterNodeName::parse("node-2").assured("the fixture node is valid")
}

fn storage_deadline() -> Instant {
    Instant::now()
        .checked_add(REMOTE_RELAY_TOTAL_TIMEOUT)
        .assured("the fixed relay admission bound fits the monotonic clock")
}

/// Records the relay budget has no room for wait for it instead of being refused, claim no
/// position while they wait, and are stored once the memory that filled the budget returns.
#[nervix_primitives::test(start_paused = true)]
async fn records_wait_for_room_and_are_stored_once_it_returns() {
    let recheck_interval = Duration::from_millis(17);
    let recheck =
        Setting::resolve(Some(recheck_interval), &()).assured("the test cadence validates");
    let owners = RemoteDispatchRegistry::new(Executor::default(), 1, recheck);
    let capacity = owners.executor.snapshot().relay_memory.capacity_bytes;
    let occupied = owners
        .executor
        .try_reserve(MemoryClass::Relay, capacity)
        .assured("the fixture reserves exactly its relay budget");
    let (acks, completion) = AckSet::root();
    let storage = owners.store_acks(
        receiver(),
        vec![acks, AckSet::empty()],
        storage_deadline(),
        RemoteAckTiming::default(),
        std::future::pending(),
    );
    let mut later = RemoteAckTiming::default();
    later.remote_relay_total_timeout *= 2;
    later.remote_ack_alive_interval *= 2;
    later.validate().assured("the later revision is coherent");
    owners.install_timing(later);
    let mut storage = std::pin::pin!(storage);

    assert!(storage.as_mut().now_or_never().is_none());
    nervix_primitives::time::advance(REMOTE_RELAY_TOTAL_TIMEOUT / 2).await;
    assert!(
        storage.as_mut().now_or_never().is_none(),
        "records the budget has no room for wait"
    );
    assert_eq!(owners.executor.snapshot().relay_memory.refused, 0);
    assert_eq!(
        owners.next_delivery.load(Ordering::Relaxed),
        0,
        "a delivery waiting for record storage claims no position"
    );

    drop(occupied);
    let before_recheck = Duration::from_millis(16);
    nervix_primitives::time::advance(before_recheck).await;
    assert!(
        storage.as_mut().now_or_never().is_none(),
        "storage checks again at the configured cadence"
    );
    nervix_primitives::time::advance(recheck_interval - before_recheck).await;
    let Some(Ok(RecordStorage::Stored {
        registrations: ids,
        timing,
    })) = storage.as_mut().now_or_never()
    else {
        panic!("the records are stored at the first recheck after room returns");
    };
    assert_eq!(
        timing,
        RemoteAckTiming::default(),
        "storage keeps the caller's complete captured revision even before its first poll"
    );
    assert_eq!(ids.len(), 2);
    assert!(
        ids[1].is_none(),
        "a row without an acknowledgement stores nothing"
    );
    let id = ids[0].assured("the first row carries an acknowledgement");
    assert!(owners.holds_ack(id));
    assert!(owners.executor.snapshot().relay_memory.reserved_bytes > 0);
    assert!(owners.resolve_ack(id, AckOutcome::Ack));
    assert_eq!(completion.wait().await, AckOutcome::Ack);
    assert_eq!(owners.executor.snapshot().relay_memory.reserved_bytes, 0);
    assert_eq!(owners.executor.snapshot().relay_memory.refused, 0);
}

/// Records still without room when their delivery's bound passes are refused, with the budget's
/// typed refusal beneath `CorrelationMemory`, and claim no position.
#[nervix_primitives::test(start_paused = true)]
async fn records_still_without_room_at_their_bound_are_refused_with_the_budget_cause() {
    let owners = RemoteDispatchRegistry::with_capacity(1);
    let capacity = owners.executor.snapshot().relay_memory.capacity_bytes;
    let occupied = owners
        .executor
        .try_reserve(MemoryClass::Relay, capacity)
        .assured("the fixture reserves exactly its relay budget");
    let (acks, completion) = AckSet::root();
    let storage = owners.store_acks(
        receiver(),
        vec![acks],
        storage_deadline(),
        RemoteAckTiming::default(),
        std::future::pending(),
    );
    let mut storage = std::pin::pin!(storage);

    assert!(storage.as_mut().now_or_never().is_none());
    nervix_primitives::time::advance(REMOTE_RELAY_TOTAL_TIMEOUT).await;
    let Some(Err(refusal)) = storage.as_mut().now_or_never() else {
        panic!("records still without room at their bound are refused");
    };
    assert_eq!(
        *refusal.current_context(),
        RemoteDispatchError::CorrelationMemory
    );
    assert!(matches!(
        refusal.downcast_ref::<nervix_execution::AdmissionError>(),
        Some(nervix_execution::AdmissionError::BudgetExhausted { .. })
    ));
    assert_eq!(owners.next_delivery.load(Ordering::Relaxed), 0);
    drop(occupied);
    drop(completion);
    assert_eq!(owners.executor.snapshot().relay_memory.reserved_bytes, 0);
}

/// A delivery whose channel ends while its records wait for room stores nothing, leaves nothing
/// charged and gets back, undecided, the shares it handed over.
#[nervix_primitives::test(start_paused = true)]
async fn a_storage_wait_ends_without_a_charge_when_its_delivery_is_cancelled() {
    let owners = RemoteDispatchRegistry::with_capacity(1);
    let capacity = owners.executor.snapshot().relay_memory.capacity_bytes;
    let occupied = owners
        .executor
        .try_reserve(MemoryClass::Relay, capacity)
        .assured("the fixture reserves exactly its relay budget");
    let (cancel, cancelled) = oneshot::channel::<()>();
    let (acks, completion) = AckSet::root();
    let storage = owners.store_acks(
        receiver(),
        vec![acks],
        storage_deadline(),
        RemoteAckTiming::default(),
        async {
            cancelled
                .await
                .discarded("a dropped sender cancels the delivery as surely as a sent value");
        },
    );
    let mut storage = std::pin::pin!(storage);

    assert!(storage.as_mut().now_or_never().is_none());
    drop(cancel);
    let Some(Ok(RecordStorage::Cancelled { acks: unstored })) = storage.as_mut().now_or_never()
    else {
        panic!("a cancelled delivery ends its storage wait at once");
    };
    assert_eq!(owners.next_delivery.load(Ordering::Relaxed), 0);
    drop(occupied);
    assert_eq!(owners.executor.snapshot().relay_memory.reserved_bytes, 0);
    assert_eq!(owners.executor.snapshot().relay_memory.refused, 0);
    assert_eq!(
        unstored.len(),
        1,
        "the storage hands back the share it was given"
    );
    for acks in unstored {
        acks.no_ack("the delivery decides the share it handed over");
    }
    assert_eq!(
        completion.wait().await,
        AckOutcome::NoAck("the delivery decides the share it handed over".to_string()),
        "the cancelled storage left the share undecided"
    );
}

/// A delivery whose rows carry no acknowledgement has no records to store, so it neither waits
/// nor charges anything, even while the relay budget is full.
#[nervix_primitives::test]
async fn a_delivery_without_acknowledgements_stores_nothing() {
    let owners = RemoteDispatchRegistry::with_capacity(1);
    let capacity = owners.executor.snapshot().relay_memory.capacity_bytes;
    let occupied = owners
        .executor
        .try_reserve(MemoryClass::Relay, capacity)
        .assured("the fixture reserves exactly its relay budget");
    let storage = owners
        .store_acks(
            receiver(),
            vec![AckSet::empty(); 3],
            storage_deadline(),
            RemoteAckTiming::default(),
            std::future::pending(),
        )
        .await;
    let Ok(RecordStorage::Stored {
        registrations: ids, ..
    }) = storage
    else {
        panic!("rows without acknowledgements store nothing: {storage:?}");
    };
    assert_eq!(ids, vec![None; 3]);
    assert_eq!(owners.next_delivery.load(Ordering::Relaxed), 0);
    drop(occupied);
    assert_eq!(owners.executor.snapshot().relay_memory.reserved_bytes, 0);
}

#[test]
#[ignore = "native delivery cost probe run by bench-remote-owners"]
fn remote_ack_owner_cost() {
    use nervix_primitives::time::Instant;
    use sorted_vec::SortedVec;

    let settings = nervix_models::DataPlaneSettings::default();
    let owners = RemoteDispatchRegistry::new(
        Executor::default(),
        settings.delivery_capacity().arch_into(),
        settings.relay_memory_recheck,
    );
    for rows in [1, 64] {
        for sample in 0..5 {
            let mut timings = Vec::with_capacity(1_000);
            let mut peak_bytes = 0;
            let start = Instant::now();
            for _ in 0..1_000 {
                let delivery_start = Instant::now();
                let (acks, completions): (Vec<_>, Vec<_>) =
                    (0..rows).map(|_| AckSet::root()).unzip();
                let registrations = owners
                    .register_acks(receiver(), acks)
                    .assured("completed deliveries return their routing positions");
                peak_bytes = peak_bytes.max(owners.executor.snapshot().relay_memory.reserved_bytes);
                for id in registrations.into_iter().flatten() {
                    owners.admit_ack(id, RECEIVER_RUN);
                    assert!(owners.report_ack(id));
                    assert!(owners.progress_ack(id, 1, true));
                    assert!(owners.progress_ack(id, 2, false));
                    assert!(owners.resolve_ack(id, AckOutcome::Ack));
                }
                for completion in completions {
                    assert_eq!(completion.wait().now_or_never(), Some(AckOutcome::Ack));
                }
                assert_eq!(owners.executor.snapshot().relay_memory.reserved_bytes, 0);
                timings.push(delivery_start.elapsed().as_nanos());
            }
            let elapsed = start.elapsed();
            let timings = SortedVec::from_unsorted(timings);
            println!(
                "remote-ack-owner rows={rows} sample={sample} deliveries={} ns_per_ack={} \
                 p50_delivery_ns={} p95_delivery_ns={} p99_delivery_ns={} peak_relay_bytes={} \
                 retained_relay_bytes=0",
                timings.len(),
                elapsed.as_nanos()
                    / u128::try_from(rows * timings.len()).assured("bounded sample size"),
                timings[timings.len() / 2],
                timings[timings.len() * 95 / 100],
                timings[timings.len() * 99 / 100],
                peak_bytes,
            );
        }
    }
    let membership = TestMembership::default();
    let start = Instant::now();
    for _ in 0..100 {
        assert!(owners.sweep_pending_acks_once(&membership).is_empty());
    }
    println!(
        "remote-ack-owner positions={} swept_positions={} empty_sweep_ns={}",
        owners.slots.len(),
        owners.swept_positions().count(),
        start.elapsed().as_nanos() / 100
    );
}

#[test]
fn a_sweep_visits_only_the_positions_a_side_has_claimed() {
    let owners = RemoteDispatchRegistry::with_capacity(4);
    let swept = |owners: &RemoteDispatchRegistry| owners.swept_positions().collect::<Vec<_>>();
    assert_eq!(
        swept(&owners),
        Vec::<usize>::new(),
        "an owner that registered nothing sweeps no position"
    );

    let (first_acks, first_completion) = AckSet::root();
    let first = owners
        .register_ack(receiver(), first_acks)
        .assured("the fixture has free delivery positions");
    let (second_acks, second_completion) = AckSet::root();
    let second = owners
        .register_ack(receiver(), second_acks)
        .assured("the fixture has free delivery positions");
    let (admission, _updates) = owners
        .register_admission()
        .assured("the fixture has free admission positions");
    // Four delivery positions come first, so the first admission position is the fifth.
    assert_eq!(swept(&owners), vec![0, 1, 4]);

    // A retired position is reused before a fresh one is claimed, so reuse does not grow the scan.
    assert!(owners.resolve_ack(first, AckOutcome::Ack));
    assert_eq!(
        first_completion.wait().now_or_never(),
        Some(AckOutcome::Ack)
    );
    let (third_acks, third_completion) = AckSet::root();
    let third = owners
        .register_ack(receiver(), third_acks)
        .assured("the retired delivery returned its position");
    assert_eq!(owners.position(third), owners.position(first));
    assert_eq!(swept(&owners), vec![0, 1, 4]);

    // Every claimed position is still swept: a record whose receiver run lives is never given up,
    // however often it is swept, and the end of that run fails both pending deliveries.
    owners.admit_ack(second, RECEIVER_RUN);
    owners.admit_ack(third, RECEIVER_RUN);
    let membership = TestMembership::default();
    for _ in 0..ADMISSION_SWEEPS {
        assert!(owners.sweep_pending_acks_once(&membership).is_empty());
    }
    membership.replace_run(&receiver(), RECEIVER_RUN);
    assert_eq!(
        owners.sweep_pending_acks_once(&membership).get(&receiver()),
        Some(&2)
    );
    assert!(matches!(
        second_completion.wait().now_or_never(),
        Some(AckOutcome::NoAck(_))
    ));
    assert!(matches!(
        third_completion.wait().now_or_never(),
        Some(AckOutcome::NoAck(_))
    ));
    assert!(owners.holds_ack(admission));
}

#[test]
fn a_wide_delivery_uses_row_positions_and_refusal_returns_its_memory() {
    let owners = RemoteDispatchRegistry::with_capacity(1);
    let capacity = owners.executor.snapshot().relay_memory.capacity_bytes;
    let occupied = owners
        .executor
        .try_reserve(MemoryClass::Relay, capacity)
        .assured("the fixture reserves exactly its relay budget");
    let (first, completion) = AckSet::root();
    let refused = owners
        .register_acks(receiver(), vec![first.clone()])
        .expect_err("charged record state cannot exceed the relay budget");
    assert_eq!(
        *refused.current_context(),
        RemoteDispatchError::CorrelationMemory
    );
    assert_eq!(
        owners.next_delivery.load(Ordering::Relaxed),
        0,
        "a memory refusal cannot claim a delivery position"
    );
    drop(occupied);

    let (last, last_completion) = AckSet::root();
    let mut rows = vec![AckSet::empty(); 9000];
    rows[0] = first;
    rows[8999] = last;
    let ids = owners
        .register_acks(receiver(), rows)
        .assured("one delivery can carry more rows than there are delivery positions");
    let first = ids[0].assured("the first row has an acknowledgement");
    let last = ids[8999].assured("the final row has an acknowledgement");
    assert_eq!(last.checked_sub(first), Some(8999));
    assert!(!owners.report_ack(first + 1));
    assert!(!owners.resolve_ack(first + 9000, AckOutcome::Ack));
    let (refused, refused_completion) = AckSet::root();
    assert!(owners.register_ack(receiver(), refused).is_err());
    drop(refused_completion);
    assert!(owners.resolve_ack(last, AckOutcome::Ack));
    assert!(owners.executor.snapshot().relay_memory.reserved_bytes > 0);
    assert!(owners.resolve_ack(first, AckOutcome::Ack));
    assert_eq!(completion.wait().now_or_never(), Some(AckOutcome::Ack));
    assert_eq!(last_completion.wait().now_or_never(), Some(AckOutcome::Ack));
    assert_eq!(owners.executor.snapshot().relay_memory.reserved_bytes, 0);
    assert_eq!(owners.deliveries.len(), 1);
    assert_eq!(
        owners
            .register_acks(receiver(), vec![AckSet::empty(), AckSet::empty()])
            .assured("detached rows allocate no owner"),
        vec![None, None]
    );
}

#[test]
fn a_registration_kind_and_ordered_progress_are_validated_by_the_exact_owner() {
    let owners = RemoteDispatchRegistry::with_capacity(1);
    let (admission, updates) = owners
        .register_admission()
        .assured("the fixture has admission room");
    assert!(!owners.progress_ack(admission + 1, 1, true));
    assert!(!owners.resolve_ack(admission + 1, AckOutcome::Ack));
    assert!(owners.progress_ack(admission, 1, true));
    assert!(matches!(*updates.borrow(), RelayAdmissionUpdate::Alive));
    assert!(owners.resolve_ack(admission, AckOutcome::NoAck("refused".to_string())));
    assert!(
        matches!(&*updates.borrow(), RelayAdmissionUpdate::Rejected(reason) if reason == "refused")
    );
    assert!(!owners.report_ack(admission));

    let tracker = Arc::new(crate::runtime_ack::AckRootTracker::default());
    let (acks, completion) = AckSet::tracked_root(tracker.clone());
    let id = owners
        .register_ack(receiver(), acks)
        .assured("the fixture delivery fits");
    assert!(owners.progress_ack(id, 2, true));
    assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);
    assert!(owners.progress_ack(id, 1, false));
    assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);
    assert!(owners.progress_ack(id, 3, false));
    assert_eq!(tracker.outstanding_for_ownership_handoff(), 1);
    owners.admit_ack(id, RECEIVER_RUN);
    assert!(owners.resolve_ack(id, AckOutcome::Ack));
    assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);
    assert_eq!(completion.wait().now_or_never(), Some(AckOutcome::Ack));
}

/// A receiver that releases a parked share and acknowledges it at once reports the outcome without
/// first reporting that the share left its wait. The registrar resolves its share of the root as
/// an active one, while the root's other record, still parked, keeps it pending and out of an
/// ownership handoff's wait.
#[test]
fn an_outcome_that_overtakes_the_unparked_report_resolves_an_active_share() {
    let owners = RemoteDispatchRegistry::with_capacity(1);
    let tracker = Arc::new(crate::runtime_ack::AckRootTracker::default());
    let (root, completion) = AckSet::tracked_root(tracker.clone());
    let mut records = Vec::new();
    root.split_into(2, &mut records);
    let ids = owners
        .register_acks(receiver(), records)
        .assured("the fixture delivery fits");
    let first = ids[0].assured("the first row carries a record acknowledgement");
    let second = ids[1].assured("the second row carries a record acknowledgement");
    owners.admit_ack(first, RECEIVER_RUN);
    owners.admit_ack(second, RECEIVER_RUN);
    assert!(owners.progress_ack(first, 1, true));
    assert!(owners.progress_ack(second, 1, true));
    assert_eq!(
        tracker.outstanding_for_ownership_handoff(),
        0,
        "an ownership handoff waits for no parked share"
    );
    let mut outcome = std::pin::pin!(completion.wait());

    assert!(owners.resolve_ack(first, AckOutcome::Ack));
    assert_eq!(
        tracker.outstanding_for_ownership_handoff(),
        0,
        "the record still parked keeps the root out of a handoff's wait"
    );
    assert_eq!(outcome.as_mut().now_or_never(), None);

    assert!(owners.resolve_ack(second, AckOutcome::Ack));
    assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);
    assert_eq!(outcome.as_mut().now_or_never(), Some(AckOutcome::Ack));
}

#[test]
fn record_outcomes_are_independent_and_the_delivery_releases_its_memory_last() {
    let owners = RemoteDispatchRegistry::with_capacity(1);
    let (first, first_completion) = AckSet::root();
    let (second, second_completion) = AckSet::root();
    let ids = owners
        .register_acks(receiver(), vec![first, AckSet::empty(), second])
        .assured("the fixture delivery fits");
    let first = ids[0].assured("the first row carries a record acknowledgement");
    let second = ids[2].assured("the third row carries a record acknowledgement");
    assert_eq!(ids[1], None);
    assert!(owners.executor.snapshot().relay_memory.reserved_bytes > 0);
    let (admission, updates) = owners
        .register_admission()
        .assured("record capacity leaves independent admission room");
    assert!(owners.resolve_ack(first, AckOutcome::Ack));
    assert_eq!(
        first_completion.wait().now_or_never(),
        Some(AckOutcome::Ack)
    );
    let mut second_wait = std::pin::pin!(second_completion.wait());
    assert!(second_wait.as_mut().now_or_never().is_none());
    assert!(!owners.resolve_ack(first, AckOutcome::NoAck("duplicate".to_string())));
    assert!(owners.holds_ack(second));
    assert!(owners.resolve_ack(second, AckOutcome::NoAck("emitter refused".to_string())));
    assert_eq!(
        second_wait.as_mut().now_or_never(),
        Some(AckOutcome::NoAck("emitter refused".to_string()))
    );
    assert_eq!(owners.executor.snapshot().relay_memory.reserved_bytes, 0);
    assert!(owners.resolve_ack(admission, AckOutcome::Ack));
    assert!(matches!(*updates.borrow(), RelayAdmissionUpdate::Admitted));
}

#[test]
fn ended_admissions_and_unadmitted_deliveries_return_their_capacity() {
    let owners = RemoteDispatchRegistry::with_capacity(1);
    let (admission, updates) = owners
        .register_admission()
        .assured("the fixture has admission room");
    drop(updates);
    assert!(owners.report_ack(admission));
    assert!(!owners.holds_ack(admission));
    let (_current, updates) = owners
        .register_admission()
        .assured("the departed waiter returned its position");
    let (acks, completion) = AckSet::root();
    let id = owners
        .register_ack(receiver(), acks)
        .assured("the fixture has delivery room");
    let membership = TestMembership::default();
    for _ in 0..ADMISSION_SWEEPS {
        assert!(owners.sweep_pending_acks_once(&membership).is_empty());
    }
    assert_eq!(
        owners.sweep_pending_acks_once(&membership).get(&receiver()),
        Some(&1)
    );
    assert!(
        matches!(completion.wait().now_or_never(), Some(AckOutcome::NoAck(reason)) if reason.contains("did not admit"))
    );
    assert!(!owners.holds_ack(id));
    owners.shutdown();
    assert!(matches!(
        *updates.borrow(),
        RelayAdmissionUpdate::Rejected(_)
    ));
    assert!(owners.register_admission().is_err());
    assert_eq!(owners.executor.snapshot().relay_memory.reserved_bytes, 0);
}

#[test]
fn shutdown_resolves_live_records_and_exhaustion_seals_a_generation() {
    let owners = RemoteDispatchRegistry::with_capacity(1);
    let (acks, completion) = AckSet::root();
    owners
        .register_ack(receiver(), acks)
        .assured("the fixture has delivery room");
    owners.shutdown();
    assert_eq!(
        completion.wait().now_or_never(),
        Some(AckOutcome::NoAck(
            "remote correlation owner ended".to_string()
        ))
    );
    let exhausted = RemoteDispatchRegistry::with_capacity(1);
    *exhausted.slots[0].lock() = CorrelationSlot::Open {
        generation: u64::MAX,
        correlation: None,
    };
    let (acks, completion) = AckSet::root();
    let error = exhausted
        .register_ack(receiver(), acks)
        .expect_err("exhausted identities are refused");
    assert_eq!(
        *error.current_context(),
        RemoteDispatchError::CorrelationIdentityExhausted
    );
    assert!(matches!(
        *exhausted.slots[0].lock(),
        CorrelationSlot::Closed
    ));
    drop(completion);
}

#[test]
fn bolero_remote_correlations_preserve_capacity_and_exact_generation_outcomes() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(properties::CASE_BYTES)
        .for_each(|bytes: &[u8]| properties::CorrelationCase::run(bytes));
}
