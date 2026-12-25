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

/// A delivery that finds every position of its lane taken waits for one that comes back. The
/// records that take every position of theirs hold up no admission.
#[nervix_primitives::test]
async fn a_delivery_that_finds_no_position_free_waits_for_one_that_comes_back() {
    let owners = RemoteDispatchRegistry::new(1);
    let (acks, completion) = AckSet::root();
    let answered = owners
        .register_ack(receiver(), acks)
        .assured("the fixture has a free position");
    let mut records = std::pin::pin!(owners.reserve_records());
    assert!(records.as_mut().now_or_never().is_none());
    let admission = owners
        .reserve_admission()
        .now_or_never()
        .assured("an admission takes a position of its own lane")
        .assured("the registry goes on");
    let mut next_admission = std::pin::pin!(owners.reserve_admission());
    assert!(next_admission.as_mut().now_or_never().is_none());

    assert!(owners.resolve_ack(answered, AckOutcome::Ack));
    assert_eq!(completion.wait().now_or_never(), Some(AckOutcome::Ack));
    let records = records
        .now_or_never()
        .assured("the answered delivery gave its position back")
        .assured("the registry goes on");
    assert_eq!(owners.position(records.id()), owners.position(answered));
    assert_ne!(
        records.id(),
        answered,
        "a position never uses an identity twice"
    );

    // A delivery that stops before it stored anything gives its position back too.
    let unused = admission.id();
    drop(admission);
    let next_admission = next_admission
        .now_or_never()
        .assured("the unused position came back")
        .assured("the registry goes on");
    assert_eq!(
        owners.position(next_admission.id()),
        owners.position(unused)
    );
    assert_ne!(next_admission.id(), unused);
}

/// The end of the registry ends every wait for a position, and nothing is stored any more in a
/// position that a delivery took before.
#[nervix_primitives::test]
async fn the_end_of_the_registry_ends_the_deliveries_that_wait_for_a_position() {
    let owners = RemoteDispatchRegistry::new(1);
    let _records = owners
        .reserve_records()
        .await
        .assured("the fixture has a free position");
    let admission = owners
        .reserve_admission()
        .await
        .assured("the fixture has a free position");
    let mut next_records = std::pin::pin!(owners.reserve_records());
    assert!(next_records.as_mut().now_or_never().is_none());
    let mut next_admission = std::pin::pin!(owners.reserve_admission());
    assert!(next_admission.as_mut().now_or_never().is_none());

    owners.shutdown();
    for ended in [next_records.now_or_never(), next_admission.now_or_never()] {
        let Some(Err(error)) = ended else {
            panic!("the end of the registry ends a wait for a position");
        };
        assert_eq!(
            *error.current_context(),
            RemoteDispatchError::CorrelationOwnerEnded
        );
    }
    let Err(error) = admission.store_admission() else {
        panic!("a registry that ended takes no admission in");
    };
    assert_eq!(
        *error.current_context(),
        RemoteDispatchError::CorrelationOwnerEnded
    );
}

/// A position that has used up its identities is withdrawn, and the delivery that took it goes on
/// with the next one.
#[nervix_primitives::test]
async fn a_delivery_that_takes_a_used_up_position_goes_on_with_the_next_one() {
    let owners = RemoteDispatchRegistry::new(2);
    *owners.slots[0].lock() = CorrelationSlot::Open {
        generation: u64::MAX,
        correlation: None,
    };
    let reserved = owners
        .reserve_records()
        .await
        .assured("the other position has identities left");
    assert_eq!(owners.position(reserved.id()), 1);
    assert!(matches!(*owners.slots[0].lock(), CorrelationSlot::Closed));
}

#[test]
#[ignore = "native delivery cost probe run by bench-remote-owners"]
fn remote_ack_owner_cost() {
    use nervix_primitives::time::Instant;
    use sorted_vec::SortedVec;

    let settings = nervix_models::DataPlaneSettings::default();
    let owners = RemoteDispatchRegistry::new(settings.delivery_capacity().arch_into());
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
    let owners = RemoteDispatchRegistry::new(4);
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
fn a_wide_delivery_uses_row_positions_and_returns_its_memory() {
    let owners = RemoteDispatchRegistry::new(1);
    let (first, completion) = AckSet::root();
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
    assert_eq!(
        owners.deliveries.standing().free,
        0,
        "one delivery has the only position, however many rows it carries"
    );
    assert!(owners.resolve_ack(last, AckOutcome::Ack));
    assert!(owners.executor.snapshot().relay_memory.reserved_bytes > 0);
    assert!(owners.resolve_ack(first, AckOutcome::Ack));
    assert_eq!(completion.wait().now_or_never(), Some(AckOutcome::Ack));
    assert_eq!(last_completion.wait().now_or_never(), Some(AckOutcome::Ack));
    assert_eq!(owners.executor.snapshot().relay_memory.reserved_bytes, 0);
    assert_eq!(owners.deliveries.standing().free, 1);
    assert_eq!(
        owners
            .register_acks(receiver(), vec![AckSet::empty(), AckSet::empty()])
            .assured("detached rows allocate no owner"),
        vec![None, None]
    );
}

#[test]
fn a_registration_kind_and_ordered_progress_are_validated_by_the_exact_owner() {
    let owners = RemoteDispatchRegistry::new(1);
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
    let owners = RemoteDispatchRegistry::new(1);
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
    let owners = RemoteDispatchRegistry::new(1);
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

/// A part of a batch has as many rows as have their records in the room it may take for them.
#[test]
fn a_room_holds_the_records_of_exactly_the_rows_counted_for_it() {
    for rows in [1, 2, 3, 1_000] {
        let shares = (0..rows).map(|_| AckSet::root().0).collect::<Vec<_>>();
        let room = RemoteDispatchRegistry::record_storage_bytes(&receiver(), &shares)
            .assured("one delivery numbers these rows")
            .assured("every row waits for its answer");
        let counted = |room| RemoteDispatchRegistry::rows_recorded_within(&receiver(), room);
        assert_eq!(counted(room), rows);
        assert_eq!(
            counted(room.checked_sub(1).assured("records take some room")),
            rows - 1
        );
    }
    assert_eq!(
        RemoteDispatchRegistry::rows_recorded_within(&receiver(), 0),
        0
    );
    assert_eq!(
        u64::try_from(RemoteDispatchRegistry::rows_recorded_within(
            &receiver(),
            u64::MAX
        ))
        .assured("a row count fits in u64"),
        ROW_POSITIONS,
        "one position numbers no more rows"
    );
}

/// A delivery that waits for its records learns their return from whatever ends the last of them:
/// its receiver's answer, the end of that receiver's run or the end of the registry.
#[test]
fn records_return_with_the_last_of_them_however_it_ends() {
    let membership = TestMembership::default();
    membership.replace_run(&receiver(), RECEIVER_RUN);
    let answer = |owners: &RemoteDispatchRegistry, last: u64| {
        assert!(owners.resolve_ack(last, AckOutcome::Ack));
    };
    let sweep = |owners: &RemoteDispatchRegistry, _last: u64| {
        owners.sweep_pending_acks_once(&membership);
    };
    let shutdown = |owners: &RemoteDispatchRegistry, _last: u64| owners.shutdown();
    let ends: [&dyn Fn(&RemoteDispatchRegistry, u64); 3] = [&answer, &sweep, &shutdown];
    for end in ends {
        let owners = RemoteDispatchRegistry::new(1);
        let shares = (0..3).map(|_| AckSet::root().0).collect::<Vec<_>>();
        let ids = owners
            .register_acks(receiver(), shares)
            .assured("the fixture has a free position")
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        for id in &ids {
            owners.admit_ack(*id, RECEIVER_RUN);
        }
        let mut returned = std::pin::pin!(
            owners
                .records_return(ids[1])
                .assured("the records of three rows are stored")
                .returned()
        );
        assert!(owners.resolve_ack(ids[0], AckOutcome::Ack));
        assert!(owners.resolve_ack(ids[1], AckOutcome::Ack));
        assert!(returned.as_mut().now_or_never().is_none());

        end(&owners, ids[2]);
        assert!(returned.now_or_never().is_some());
        assert_eq!(owners.executor.snapshot().relay_memory.reserved_bytes, 0);
        assert!(owners.records_return(ids[2]).is_none());
    }
}

#[test]
fn ended_admissions_and_unadmitted_deliveries_return_their_capacity() {
    let owners = RemoteDispatchRegistry::new(1);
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
    let owners = RemoteDispatchRegistry::new(1);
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
    let exhausted = RemoteDispatchRegistry::new(1);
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
