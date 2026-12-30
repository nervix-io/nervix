//! The node's limit on what its graphs hold, through the executor that admits every reservation:
//! what each kind may take, the order freed memory is served in, and the extras' use.

use std::{future::Future, num::NonZeroUsize, pin::Pin, task::Poll};

use nervix_models::HeldMemoryHolder;
use ubyte::ByteUnit;

use crate::{
    AdmissionError, CapacityWaits, Charge, ChargedBytes, CpuPermitCounts, DataExtra, DataKind,
    DataLimits, ExecutionConfig, Executor, HeldAccount, HeldMemory, MemoryBudgets, MemoryClass,
    OperationLimits, Reservation, Shortfall,
};

const DATA: u64 = 64 * 1024;
const EXTRA: u64 = 8 * 1024;

fn limits() -> DataLimits {
    DataLimits {
        data: ByteUnit::Byte(DATA),
        completion_extra: ByteUnit::Byte(EXTRA),
        transfer_extra: ByteUnit::Byte(EXTRA),
        emitting_extra: ByteUnit::Byte(EXTRA),
        quiesce_extra: ByteUnit::Byte(EXTRA),
    }
}

/// An executor whose Data is small enough to fill in a test, with relay operations small enough
/// for a pair of them to fit it.
fn executor() -> Executor {
    executor_with(limits())
}

/// An executor with `data` for its limits, and relay operations small enough for a pair of them
/// to fit them.
fn executor_with(data: DataLimits) -> Executor {
    Executor::new(ExecutionConfig {
        permits: CpuPermitCounts {
            data_path: NonZeroUsize::MIN,
            password: NonZeroUsize::MIN,
            control: NonZeroUsize::MIN,
        },
        connector_blocking_permits: Some(NonZeroUsize::MIN),
        budgets: MemoryBudgets::default(),
        data,
        limits: OperationLimits {
            relay_encoded_bytes: ByteUnit::Kibibyte(1),
            relay_decoded_bytes: ByteUnit::Kibibyte(1),
            relay_scratch_bytes: ByteUnit::Kibibyte(1),
            ..OperationLimits::default()
        },
    })
    .expect("Data holds a pair of the small relay operations")
}

/// Poll `future` once, and say whether it finished.
async fn poll_once<F: Future>(mut future: Pin<&mut F>) -> Poll<F::Output> {
    std::future::poll_fn(|context| Poll::Ready(future.as_mut().poll(context))).await
}

/// Poll a reservation once and require it to wait.
async fn assert_waits<F>(future: Pin<&mut F>, what: &str)
where
    F: Future<Output = Result<Reservation, error_stack::Report<AdmissionError>>>,
{
    if poll_once(future).await.is_ready() {
        panic!("{what} must wait for room");
    }
}

/// Poll a reservation once and require it to be granted.
async fn assert_granted<F>(future: Pin<&mut F>, what: &str) -> Reservation
where
    F: Future<Output = Result<Reservation, error_stack::Report<AdmissionError>>>,
{
    match poll_once(future).await {
        Poll::Ready(granted) => granted.unwrap_or_else(|error| panic!("{what}: {error:#}")),
        Poll::Pending => panic!("{what} must be granted now"),
    }
}

fn try_take(executor: &Executor, kind: DataKind, bytes: u64) -> Reservation {
    executor
        .try_reserve(kind, bytes)
        .unwrap_or_else(|error| panic!("{kind:?} of {bytes} bytes must fit now: {error:#}"))
}

fn assert_refused_for_room(executor: &Executor, kind: DataKind, bytes: u64) {
    let refusal = executor
        .try_reserve(kind, bytes)
        .expect_err("the request must find no room now");
    assert!(
        matches!(
            refusal.current_context(),
            AdmissionError::BudgetExhausted { .. }
        ),
        "a request that fits later is refused for room, not as too large: {refusal:#}"
    );
}

#[nervix_primitives::test]
async fn a_source_reads_within_data_and_waits_at_it() {
    let executor = executor();
    let first = executor
        .reserve(DataKind::Source, DATA - 100)
        .await
        .expect("an empty node has room for a read within Data");
    let mut second = std::pin::pin!(executor.reserve(DataKind::Source, 200));
    assert_waits(second.as_mut(), "a read past Data").await;
    assert_eq!(executor.data_memory().waiting_of(DataKind::Source), 1);

    drop(first);
    let second = second
        .await
        .expect("the freed room serves the waiting read");
    let snapshot = executor.data_memory();
    assert_eq!(snapshot.total_bytes, 200);
    assert_eq!(snapshot.waiting_of(DataKind::Source), 0);
    assert_eq!(snapshot.waits_of(DataKind::Source), 1);
    drop(second);
    assert_eq!(executor.data_memory().total_bytes, 0);
}

#[nervix_primitives::test]
async fn accepted_work_goes_past_data_within_its_own_extra_and_the_extras_do_not_compete() {
    let executor = executor();
    let _data = try_take(&executor, DataKind::Source, DATA);
    let completion = try_take(&executor, DataKind::Completion, EXTRA);
    assert_eq!(
        executor.data_memory().extra_used(DataExtra::Completion),
        EXTRA
    );
    assert_refused_for_room(&executor, DataKind::Completion, 1);

    let transfer = try_take(&executor, DataKind::Transfer, EXTRA);
    let emitting = try_take(&executor, DataKind::Emitting, EXTRA);
    let quiesce = try_take(&executor, DataKind::Quiesce, EXTRA);
    let snapshot = executor.data_memory();
    assert_eq!(snapshot.total_bytes, DATA + 4 * EXTRA);
    for extra in DataExtra::ALL {
        assert_eq!(snapshot.extra_used(extra), EXTRA, "{extra:?} is full");
    }
    assert_refused_for_room(&executor, DataKind::Arriving, 1);
    assert_refused_for_room(&executor, DataKind::Source, 1);
    drop((completion, transfer, emitting, quiesce));
    let snapshot = executor.data_memory();
    assert_eq!(snapshot.total_bytes, DATA);
    for extra in DataExtra::ALL {
        assert_eq!(snapshot.extra_used(extra), 0, "{extra:?} is returned");
    }
}

const MIB: u64 = 1024 * 1024;

/// Data of 100 MiB, a Quiesce Extra of 10 MiB and a Transfer Extra of 20 MiB.
fn walkthrough_limits() -> DataLimits {
    DataLimits {
        data: ByteUnit::Mebibyte(100),
        completion_extra: ByteUnit::Mebibyte(10),
        transfer_extra: ByteUnit::Mebibyte(20),
        emitting_extra: ByteUnit::Mebibyte(10),
        quiesce_extra: ByteUnit::Mebibyte(10),
    }
}

/// One total, and extras that let some kinds of request past Data: each reservation keeps how many
/// of its bytes its extra let it take past Data, and gives exactly those back to that extra when
/// it ends.
#[nervix_primitives::test]
async fn each_reservation_gives_back_what_its_extra_let_it_take() {
    let executor = executor_with(walkthrough_limits());
    let _held = try_take(&executor, DataKind::Source, 95 * MIB);
    // A request without an extra would pass Data, so it waits.
    assert_refused_for_room(&executor, DataKind::Source, 8 * MIB);

    let quiesce = try_take(&executor, DataKind::Quiesce, 8 * MIB);
    let snapshot = executor.data_memory();
    assert_eq!(snapshot.total_bytes, 103 * MIB);
    assert_eq!(snapshot.extra_used(DataExtra::Quiesce), 3 * MIB);

    let transfer = try_take(&executor, DataKind::Transfer, 15 * MIB);
    let snapshot = executor.data_memory();
    assert_eq!(snapshot.total_bytes, 118 * MIB);
    assert_eq!(snapshot.extra_used(DataExtra::Quiesce), 3 * MIB);
    assert_eq!(snapshot.extra_used(DataExtra::Transfer), 15 * MIB);

    drop(transfer);
    let snapshot = executor.data_memory();
    assert_eq!(snapshot.total_bytes, 103 * MIB);
    assert_eq!(snapshot.extra_used(DataExtra::Transfer), 0);
    assert_eq!(snapshot.extra_used(DataExtra::Quiesce), 3 * MIB);

    drop(quiesce);
    let snapshot = executor.data_memory();
    assert_eq!(snapshot.total_bytes, 95 * MIB);
    assert_eq!(snapshot.extra_used(DataExtra::Quiesce), 0);
}

/// The same walkthrough continued. While the quiesce keeps the 8 MiB it took, 3 MiB of them past
/// Data, the drain behind its gate lets go of 10 MiB the node held within Data: the total falls to
/// 93 MiB, so nothing is past Data, and the Quiesce Extra stands for nothing. The quiesce then saves
/// what it holds: 17 MiB take the total to 110 MiB, Data and the whole Quiesce Extra, and are granted
/// at once. Were the extra's use kept at the 3 MiB the quiesce's first reservation took, the save
/// could take only 7 MiB past Data and would wait for that reservation, which the quiesce keeps
/// until it ends.
#[nervix_primitives::test]
async fn a_quiesce_gets_the_room_its_own_drain_freed() {
    let executor = executor_with(walkthrough_limits());
    let held = try_take(&executor, DataKind::Source, 95 * MIB);
    let input = try_take(&executor, DataKind::Quiesce, 8 * MIB);
    let transfer = try_take(&executor, DataKind::Transfer, 15 * MIB);
    drop(transfer);
    assert_eq!(
        executor.data_memory().extra_used(DataExtra::Quiesce),
        3 * MIB
    );

    let (held, drained) = held.split(85 * MIB).expect("the held batches split");
    drop(drained);
    let snapshot = executor.data_memory();
    assert_eq!(snapshot.total_bytes, 93 * MIB);
    assert_eq!(
        snapshot.extra_used(DataExtra::Quiesce),
        0,
        "nothing is past Data any more"
    );

    let save = try_take(&executor, DataKind::Quiesce, 17 * MIB);
    let snapshot = executor.data_memory();
    assert_eq!(snapshot.total_bytes, 110 * MIB);
    assert_eq!(snapshot.extra_used(DataExtra::Quiesce), 10 * MIB);

    drop(save);
    drop(input);
    let snapshot = executor.data_memory();
    assert_eq!(snapshot.total_bytes, 85 * MIB);
    assert_eq!(snapshot.extra_used(DataExtra::Quiesce), 0);
    drop(held);
}

#[nervix_primitives::test]
async fn a_waiting_request_whose_extra_is_full_does_not_hold_back_another_kind() {
    let executor = executor();
    let _data = try_take(&executor, DataKind::Source, DATA);
    let _transfer = try_take(&executor, DataKind::Transfer, EXTRA);
    let mut transfer = std::pin::pin!(executor.reserve(DataKind::Transfer, 100));
    assert_waits(transfer.as_mut(), "a transfer whose extra is full").await;
    let mut completion = std::pin::pin!(executor.reserve(DataKind::Completion, 100));
    let completion = assert_granted(completion.as_mut(), "a completion with room").await;
    assert_eq!(completion.bytes(), 100);
    assert_eq!(executor.data_memory().waiting_of(DataKind::Transfer), 1);
}

#[nervix_primitives::test]
async fn a_request_larger_than_its_kind_may_ever_hold_is_refused_at_once() {
    let executor = executor();
    let source = executor
        .reserve(DataKind::Source, DATA + 1)
        .await
        .expect_err("a read larger than Data could never fit");
    assert_eq!(
        *source.current_context(),
        AdmissionError::ExceedsBudget {
            class: "data (source)",
            requested: DATA + 1,
            capacity: DATA,
        }
    );
    let completion = executor
        .reserve(DataKind::Completion, DATA + EXTRA + 1)
        .await
        .expect_err("accepted work larger than Data and its extra could never fit");
    assert_eq!(
        *completion.current_context(),
        AdmissionError::ExceedsBudget {
            class: "data (completion)",
            requested: DATA + EXTRA + 1,
            capacity: DATA + EXTRA,
        }
    );
    let snapshot = executor.data_memory();
    assert_eq!(snapshot.refused, 2);
    assert_eq!(snapshot.total_bytes, 0);
}

#[nervix_primitives::test]
async fn freed_memory_goes_to_accepted_work_then_arriving_batches_then_sources() {
    let executor = executor();
    let data = try_take(&executor, DataKind::Source, DATA);
    let (rest, first) = data.split(DATA - 100).expect("the read splits");
    let (rest, second) = rest.split(DATA - 200).expect("the read splits");
    let full = try_take(&executor, DataKind::Completion, EXTRA);

    let mut source = std::pin::pin!(executor.reserve(DataKind::Source, 100));
    assert_waits(source.as_mut(), "a read past Data").await;
    let mut arriving = std::pin::pin!(executor.reserve(DataKind::Arriving, 100));
    assert_waits(arriving.as_mut(), "a batch arriving past Data").await;
    let mut completion = std::pin::pin!(executor.reserve(DataKind::Completion, 100));
    assert_waits(completion.as_mut(), "accepted work whose extra is full").await;

    // The completion that ends returns its own extra's room, which only accepted work may use.
    drop(full);
    let completion = assert_granted(completion.as_mut(), "accepted work asked last").await;
    assert_waits(
        arriving.as_mut(),
        "a batch arriving while the total is at Data",
    )
    .await;
    assert_waits(source.as_mut(), "a read while the total is at Data").await;

    drop(completion);
    drop(first);
    let arriving = assert_granted(arriving.as_mut(), "the arriving batch, before the read").await;
    assert_waits(source.as_mut(), "a read behind the arriving batch").await;

    drop(second);
    let source = assert_granted(source.as_mut(), "the read, served last").await;
    drop((rest, arriving, source));
    assert_eq!(executor.data_memory().total_bytes, 0);
}

#[nervix_primitives::test]
async fn while_accepted_work_waits_nothing_without_an_extra_is_served() {
    let executor = executor();
    let data = try_take(&executor, DataKind::Source, DATA - 100);
    let mut completion = std::pin::pin!(executor.reserve(DataKind::Completion, EXTRA + 200));
    assert_waits(
        completion.as_mut(),
        "accepted work larger than the room left",
    )
    .await;
    let mut arriving = std::pin::pin!(executor.reserve(DataKind::Arriving, 50));
    assert_waits(
        arriving.as_mut(),
        "a batch arriving behind waiting accepted work",
    )
    .await;
    assert_refused_for_room(&executor, DataKind::Source, 1);

    drop(data);
    let completion = assert_granted(completion.as_mut(), "the waiting accepted work").await;
    let arriving = assert_granted(arriving.as_mut(), "the arriving batch behind it").await;
    drop((completion, arriving));
}

#[nervix_primitives::test]
async fn ending_a_reservation_returns_its_own_extra_whatever_was_taken_first() {
    let executor = executor();
    let _data = try_take(&executor, DataKind::Source, DATA);
    let completion = try_take(&executor, DataKind::Completion, EXTRA);
    let emitting = try_take(&executor, DataKind::Emitting, EXTRA);
    drop(emitting);
    let snapshot = executor.data_memory();
    assert_eq!(snapshot.extra_used(DataExtra::Emitting), 0);
    assert_eq!(snapshot.extra_used(DataExtra::Completion), EXTRA);
    let again = try_take(&executor, DataKind::Emitting, EXTRA);
    drop((completion, again));
    assert_eq!(executor.data_memory().total_bytes, DATA);
}

#[nervix_primitives::test]
async fn when_the_total_falls_the_extra_taken_first_shrinks_first() {
    let executor = executor();
    let data = try_take(&executor, DataKind::Source, DATA);
    let (rest, part) = data.split(DATA - 4096).expect("the read splits");
    let completion = try_take(&executor, DataKind::Completion, 4096);
    let transfer = try_take(&executor, DataKind::Transfer, 4096);

    // A read within Data ends: the part of the total above Data falls by its size, and the extra
    // taken first gives it up.
    drop(part);
    let snapshot = executor.data_memory();
    assert_eq!(snapshot.extra_used(DataExtra::Completion), 0);
    assert_eq!(snapshot.extra_used(DataExtra::Transfer), 4096);
    let more = try_take(&executor, DataKind::Completion, EXTRA);
    assert_refused_for_room(&executor, DataKind::Transfer, 4097);

    // The first completion's part above Data was given up when the total fell, so ending it leaves
    // the use of the completion that took the extra's room since.
    drop(completion);
    assert_eq!(
        executor.data_memory().extra_used(DataExtra::Completion),
        EXTRA
    );
    drop((rest, more, transfer));
    let snapshot = executor.data_memory();
    assert_eq!(snapshot.total_bytes, 0);
    for extra in DataExtra::ALL {
        assert_eq!(snapshot.extra_used(extra), 0, "{extra:?} is returned");
    }
}

#[nervix_primitives::test]
async fn bytes_that_join_the_total_without_a_grant_hold_back_sources_but_no_extra() {
    let executor = executor();
    let held = executor
        .held_memory()
        .line(HeldMemoryHolder::Buffers)
        .hold(DATA);
    assert_refused_for_room(&executor, DataKind::Source, 1);
    assert_refused_for_room(&executor, DataKind::Arriving, 1);
    let completion = try_take(&executor, DataKind::Completion, EXTRA);
    assert_eq!(
        executor.data_memory().extra_used(DataExtra::Completion),
        EXTRA
    );
    drop(completion);
    drop(held);
    assert_eq!(executor.data_memory().total_bytes, 0);
}

#[nervix_primitives::test]
async fn a_quiesce_lets_the_work_it_holds_into_the_quiesce_extra() {
    let executor = executor();
    let scope = executor.quiesce_scope();
    let scoped = executor.within_quiesce_scope(&scope);
    let _data = try_take(&executor, DataKind::Source, DATA);
    let _full = try_take(&executor, DataKind::Completion, EXTRA);

    let mut held = std::pin::pin!(scoped.reserve(DataKind::Completion, 100));
    assert_waits(held.as_mut(), "accepted work no quiesce holds yet").await;
    let engagement = scope.engage();
    let held = assert_granted(held.as_mut(), "work the engaged quiesce holds").await;
    assert_eq!(executor.data_memory().extra_used(DataExtra::Quiesce), 100);
    assert_refused_for_room(&executor, DataKind::Completion, 100);

    drop(engagement);
    assert!(!scope.is_engaged());
    assert_refused_for_room(&scoped, DataKind::Completion, 100);
    drop(held);
    assert_eq!(executor.data_memory().extra_used(DataExtra::Quiesce), 0);
}

/// What a unit does beside the work its quiesce holds waits for its turn as the node's own work
/// does, and still counts for the unit.
#[nervix_primitives::test]
async fn work_beside_a_quiesce_stays_out_of_the_quiesce_extra() {
    let executor = executor();
    let part = executor.held_memory().open_account();
    let scope = executor.counting_for(&part).quiesce_scope();
    let unit = executor.within_quiesce_scope(&scope);
    let beside = unit.outside_quiesce();
    let _data = try_take(&executor, DataKind::Source, DATA);
    let full = try_take(&executor, DataKind::Completion, EXTRA);
    let _engagement = scope.engage();

    let of_quiesce = try_take(&unit, DataKind::Completion, 100);
    assert_eq!(account(&part).own_bytes, 100);
    let mut waiting = std::pin::pin!(beside.reserve(DataKind::Completion, 200));
    assert_waits(waiting.as_mut(), "work the engaged quiesce does not hold").await;
    drop(full);
    let of_node = assert_granted(waiting.as_mut(), "the same work once the node has room").await;
    assert_eq!(account(&part).own_bytes, 300, "both count for the unit");
    assert_eq!(executor.data_memory().extra_used(DataExtra::Quiesce), 100);
    drop((of_quiesce, of_node));
    assert_eq!(account(&part).own_bytes, 0);
}

#[nervix_primitives::test]
async fn a_dropped_waiting_request_lets_the_ones_behind_it_go() {
    let executor = executor();
    let _data = try_take(&executor, DataKind::Source, DATA - 100);
    let mut second = {
        let mut first = std::pin::pin!(executor.reserve(DataKind::Source, 200));
        assert_waits(first.as_mut(), "a read past Data").await;
        let mut second = Box::pin(executor.reserve(DataKind::Source, 100));
        assert_waits(second.as_mut(), "a read behind a waiting read").await;
        second
    };
    let second = assert_granted(second.as_mut(), "the read behind a withdrawn one").await;
    assert_eq!(executor.data_memory().total_bytes, DATA);
    drop(second);
}

#[nervix_primitives::test]
async fn an_optional_charge_never_overtakes_a_waiting_request() {
    let executor = executor();
    let data = try_take(&executor, DataKind::Source, DATA - 100);
    let mut waiting = std::pin::pin!(executor.reserve(DataKind::Source, 200));
    assert_waits(waiting.as_mut(), "a read past Data").await;
    assert_refused_for_room(&executor, DataKind::Source, 50);
    drop(data);
    let waiting = assert_granted(waiting.as_mut(), "the waiting read").await;
    drop(waiting);
}

#[nervix_primitives::test]
async fn a_charge_against_the_total_grows_within_its_kind_and_reports_its_shortfall() {
    let executor = executor();
    let mut charge = try_take(&executor, DataKind::Completion, 1000);
    charge
        .try_grow_to(2000)
        .expect("an empty node has room for the growth");
    assert_eq!(executor.data_memory().total_bytes, 2000);
    let _data = try_take(&executor, DataKind::Source, DATA - 2000);
    let refusal = charge
        .grow_to(2000 + EXTRA + 1)
        .expect_err("the extra has no room for the whole growth");
    assert_eq!(
        Shortfall::beneath(&refusal),
        Some(Shortfall {
            charge: Charge::Data(DataKind::Completion),
            needed: 2000 + EXTRA + 1,
        })
    );
    assert_eq!(charge.bytes(), 2000, "a refused growth takes nothing");
    charge
        .grow_to(2000 + EXTRA)
        .expect("the growth fits the extra");
    assert_eq!(
        executor.data_memory().extra_used(DataExtra::Completion),
        EXTRA
    );
    let too_large = charge
        .grow_to(DATA + EXTRA + 1)
        .expect_err("growth past what the kind may ever hold is refused");
    assert!(matches!(
        too_large.current_context(),
        AdmissionError::ExceedsBudget { .. }
    ));
    drop(charge);
    assert_eq!(executor.data_memory().total_bytes, DATA - 2000);
}

#[nervix_primitives::test]
async fn split_and_merged_charges_keep_their_part_above_data() {
    let executor = executor();
    let _data = try_take(&executor, DataKind::Source, DATA);
    let completion = try_take(&executor, DataKind::Completion, 4096);
    let (first, second) = completion.split(1024).expect("the charge splits");
    assert_eq!(
        executor.data_memory().extra_used(DataExtra::Completion),
        4096
    );
    drop(first);
    assert_eq!(
        executor.data_memory().extra_used(DataExtra::Completion),
        3072
    );
    let other = try_take(&executor, DataKind::Completion, 1024);
    let merged = second.merge(other).expect("charges of one kind merge");
    assert_eq!(merged.bytes(), 4096);
    let transfer = try_take(&executor, DataKind::Transfer, 1);
    let refused = merged
        .merge(transfer)
        .expect_err("charges of different kinds never merge");
    assert!(matches!(
        refused.current_context(),
        AdmissionError::DifferentBudget { .. }
    ));
    let snapshot = executor.data_memory();
    assert_eq!(snapshot.total_bytes, DATA);
    assert_eq!(snapshot.extra_used(DataExtra::Completion), 0);
    assert_eq!(snapshot.extra_used(DataExtra::Transfer), 0);
}

#[nervix_primitives::test]
async fn a_charge_against_the_total_shows_in_a_line_without_counting_twice() {
    let executor = executor();
    let line = executor.held_memory().line(HeldMemoryHolder::Deliveries);
    let mut charge = try_take(&executor, DataKind::Arriving, 1000).held_as(&line);
    let report = executor.held_memory().report();
    assert_eq!(report.total_bytes, 1000);
    assert_eq!(report.bytes_of(HeldMemoryHolder::Deliveries), Some(1000));
    charge.try_grow_to(1500).expect("an empty node has room");
    let report = executor.held_memory().report();
    assert_eq!(report.total_bytes, 1500);
    assert_eq!(report.bytes_of(HeldMemoryHolder::Deliveries), Some(1500));
    drop(charge);
    let report = executor.held_memory().report();
    assert_eq!(report.total_bytes, 0);
    assert_eq!(report.bytes_of(HeldMemoryHolder::Deliveries), Some(0));
}

/// What the account of `memory` counts.
fn account(memory: &HeldMemory) -> HeldAccount {
    memory.account().expect("the test handle has an account")
}

#[nervix_primitives::test]
async fn a_charge_counts_as_what_its_part_of_the_node_alone_holds() {
    let executor = executor();
    let part = executor.held_memory().open_account();
    let counting = executor.counting_for(&part);
    let line = counting.held_memory().line(HeldMemoryHolder::Deliveries);
    let mut charge = try_take(&counting, DataKind::Arriving, 1000).held_as(&line);
    let own = |own_bytes| HeldAccount {
        own_bytes,
        shared_bytes: 0,
        claimed_bytes: 0,
    };
    assert_eq!(account(&part), own(1000));
    charge.try_grow_to(1500).expect("an empty node has room");
    assert_eq!(account(&part), own(1500));
    charge.shrink_to(1200);
    assert_eq!(account(&part), own(1200));
    let split = charge.split_off(200).expect("the charge holds more");
    assert_eq!(account(&part), own(1200), "a split counts nothing twice");
    drop(split);
    assert_eq!(account(&part), own(1000));
    // What the node's own work takes counts for no part.
    let of_node = try_take(&executor, DataKind::Arriving, 300);
    assert_eq!(account(&part), own(1000));
    assert_eq!(executor.data_memory().total_bytes, 1300);
    let merged = charge.merge(of_node).expect("charges of one kind merge");
    assert_eq!(
        account(&part),
        own(1300),
        "the charge that goes on keeps all"
    );
    assert_eq!(executor.data_memory().total_bytes, 1300);
    let given_away = merged.counted_for(&executor);
    assert_eq!(account(&part), own(0));
    assert_eq!(executor.data_memory().total_bytes, 1300);
    let taken_back = given_away.counted_for(&counting);
    assert_eq!(account(&part), own(1300));
    drop(taken_back);
    assert_eq!(account(&part), own(0));
    assert_eq!(executor.data_memory().total_bytes, 0);
}

/// A delivery's body belongs to the relay it arrived for once that relay is known. Once two holders
/// share the allocation it stays where the first of them took it, and it is counted once either way.
#[nervix_primitives::test]
async fn a_body_moves_to_another_part_only_while_one_holder_has_it() {
    let executor = executor();
    let part = executor.held_memory().open_account();
    let counting = executor.counting_for(&part);
    let arrived = try_take(&executor, DataKind::Arriving, 100);
    let body = ChargedBytes::from_owned(vec![7; 100], arrived);
    assert_eq!(account(&part).own_bytes, 0);
    let body = body.counted_for(&counting);
    assert_eq!(account(&part).own_bytes, 100);
    let window = body.slice(10, 20).expect("the window is inside the body");
    let body = body.counted_for(&executor);
    assert_eq!(account(&part).own_bytes, 100, "the window still holds it");
    assert_eq!(executor.data_memory().total_bytes, 100);
    drop(body);
    let window = window.counted_for(&executor);
    assert_eq!(account(&part).own_bytes, 0);
    assert_eq!(executor.data_memory().total_bytes, 100);
    drop(window);
    assert_eq!(executor.data_memory().total_bytes, 0);
}

#[nervix_primitives::test]
async fn a_charge_of_a_class_shows_for_the_part_whose_line_it_shows_in() {
    let executor = executor();
    let part = executor.held_memory().open_account();
    let charge = executor
        .try_reserve(MemoryClass::Commands, 512)
        .expect("the class has room")
        .held_as(&part.line(HeldMemoryHolder::Ingest));
    assert_eq!(account(&part).own_bytes, 512);
    assert_eq!(executor.data_memory().total_bytes, 512);
    drop(charge);
    assert_eq!(account(&part).own_bytes, 0);
}

#[nervix_primitives::test]
async fn the_work_of_a_quiesce_scope_counts_where_the_scope_was_made() {
    let executor = executor();
    let part = executor.held_memory().open_account();
    let scope = executor.counting_for(&part).quiesce_scope();
    let unit = executor.within_quiesce_scope(&scope);
    let work = try_take(&unit, DataKind::Completion, 700);
    assert_eq!(account(&part).own_bytes, 700);
    let held = unit
        .held_memory()
        .line(HeldMemoryHolder::Buffers)
        .hold_shared(30);
    assert_eq!(account(&part).shared_bytes, 30);
    drop((work, held));
    // Another node's account is no part of this one, so the handle goes on as it was.
    let elsewhere = HeldMemory::new().open_account();
    let still_here = unit.counting_for(&elsewhere);
    let work = try_take(&still_here, DataKind::Completion, 5);
    assert_eq!(account(&part).own_bytes, 5);
    assert_eq!(account(&elsewhere).own_bytes, 0);
    drop(work);
}

#[nervix_primitives::test]
async fn a_wait_for_room_tells_the_owner_watching_it() {
    let executor = executor();
    let waits = CapacityWaits::new();
    let watched = executor.reporting_waits_to(&waits);
    let data = try_take(&executor, DataKind::Source, DATA);
    let mut waiting = std::pin::pin!(watched.reserve(DataKind::Source, 100));
    assert_waits(waiting.as_mut(), "a read past Data").await;
    assert!(waits.is_waiting());
    drop(data);
    let granted = waiting.await.expect("the freed room serves the read");
    assert!(!waits.is_waiting());
    drop(granted);
}

#[nervix_primitives::test]
async fn splitting_and_reusing_a_transfer_allowance_keeps_its_backing_until_the_last_piece() {
    let executor = executor();
    let data = try_take(&executor, DataKind::Source, DATA);
    let share = try_take(&executor, DataKind::Transfer, 100);
    let operation = executor.allowance_of(share);
    let charged = operation
        .reserve(DataKind::Transfer, 60)
        .await
        .expect("fits the share");
    let (first, second) = charged.split(10).expect("the charge holds both parts");
    let mut joined = first
        .merge(second)
        .expect("both parts came from the same share");
    joined
        .grow_to(100)
        .expect("the rest of the share is available");
    drop(operation);
    assert_eq!(executor.data_memory().total_bytes, DATA + 100);
    drop(joined);
    assert_eq!(executor.data_memory().total_bytes, DATA);
    drop(data);
}

#[nervix_primitives::test]
async fn a_waiting_receive_window_leaves_room_to_send_a_response_on_a_full_node() {
    let executor = executor();
    let _data = try_take(&executor, DataKind::Source, DATA);
    let finishing = try_take(&executor, DataKind::Completion, EXTRA);
    let mut other = std::pin::pin!(executor.reserve(DataKind::Completion, 1));
    assert_waits(other.as_mut(), "Completion Extra is full").await;
    let send_bytes = EXTRA / 4;
    let window_bytes = EXTRA / 2;
    let mut opening = std::pin::pin!(executor.reserve_transfer_receive(window_bytes, send_bytes));
    let live = assert_granted(
        opening.as_mut(),
        "the first window opens while completion waits",
    )
    .await;
    let mut waiting = std::pin::pin!(executor.reserve_transfer_receive(window_bytes, send_bytes));
    assert_waits(
        waiting.as_mut(),
        "a second window would leave no room for a send",
    )
    .await;
    let send = executor
        .reserve(DataKind::Transfer, send_bytes)
        .await
        .expect("a pending window gives way to sending a response");
    drop(send);
    assert_waits(waiting.as_mut(), "the first window is still open").await;
    drop(live);
    let admitted = assert_granted(waiting.as_mut(), "closing the live window makes room").await;
    assert_eq!(admitted.bytes(), window_bytes);
    assert_eq!(
        executor.data_memory().total_bytes,
        DATA + EXTRA + window_bytes
    );
    assert_waits(other.as_mut(), "the receive is independent of completion").await;
    drop(finishing);
    drop(assert_granted(other.as_mut(), "the released completion room is granted").await);
}
