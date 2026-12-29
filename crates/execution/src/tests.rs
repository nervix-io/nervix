use std::{
    io::Write as _,
    num::{NonZeroU32, NonZeroUsize},
};

use meticulous::OptionExt as _;
use ubyte::ByteUnit;

use crate::{
    ADMISSION_TOKEN_BYTES, AdmissionError, BudgetedBuffer, BufferGrowthError, BufferLimitExceeded,
    COOPERATIVE_UNIT_BYTES, Charge, CpuPermitCounts, CpuSemaphore, DataKind, DataLimits,
    ExecutionConfig, ExecutionConfigError, Executor, MemoryBudgets, MemoryClass, OperationLimits,
};

#[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
mod blocking_clock;
mod held_charges;

fn one() -> NonZeroUsize {
    NonZeroUsize::MIN
}

fn small_config() -> ExecutionConfig {
    ExecutionConfig {
        permits: CpuPermitCounts {
            data_path: one(),
            password: one(),
            control: one(),
        },
        connector_blocking_permits: Some(one()),
        budgets: MemoryBudgets::default(),
        data: ExecutionConfig::default().data,
        limits: OperationLimits::default(),
    }
}

fn small_executor() -> Executor {
    Executor::new(small_config()).expect("the default budgets hold the default operation limits")
}

#[nervix_primitives::test]
async fn default_limits_validate_together() {
    let executor = Executor::new(ExecutionConfig::default()).expect("defaults are consistent");
    let snapshot = executor.snapshot();
    assert_eq!(
        snapshot.data.limits,
        DataLimits {
            data: ByteUnit::Mebibyte(256),
            completion_extra: ByteUnit::Mebibyte(16),
            transfer_extra: ByteUnit::Mebibyte(16),
            emitting_extra: ByteUnit::Mebibyte(16),
            quiesce_extra: ByteUnit::Mebibyte(16),
        },
        "a standalone executor's graphs may hold 320 MiB, Data four fifths of it"
    );
    assert_eq!(snapshot.control.permits, 1);
    assert_eq!(executor.connector_blocking().available, 256);
}

#[test]
fn data_and_its_extras_are_validated_before_the_executor_is_built() {
    let defaults = ExecutionConfig::default();
    let below_relay_pair = Executor::new(ExecutionConfig {
        data: DataLimits {
            data: ByteUnit::Mebibyte(96),
            ..defaults.data
        },
        ..defaults
    })
    .expect_err("Data that cannot hold two maximum relay operations is refused");
    assert_eq!(
        *below_relay_pair.current_context(),
        ExecutionConfigError::DataBelowOperation {
            data: ByteUnit::Mebibyte(96).as_u64(),
            required: ByteUnit::Mebibyte(160).as_u64(),
        }
    );
    let empty_extra = Executor::new(ExecutionConfig {
        data: DataLimits {
            emitting_extra: ByteUnit::Byte(0),
            ..defaults.data
        },
        ..defaults
    })
    .expect_err("an extra that admits nothing is refused");
    assert_eq!(
        *empty_extra.current_context(),
        ExecutionConfigError::EmptyExtra { extra: "emitting" }
    );
    let unaddressable = Executor::new(ExecutionConfig {
        data: DataLimits {
            quiesce_extra: ByteUnit::Byte(u64::MAX),
            ..defaults.data
        },
        ..defaults
    })
    .expect_err("Data and extras beyond a byte count are refused");
    assert_eq!(
        *unaddressable.current_context(),
        ExecutionConfigError::UnaddressableData
    );
}

#[nervix_primitives::test]
async fn active_reads_retained_reads_and_work_in_motion_have_independent_capacity() {
    let executor = small_executor();
    let capacity = executor.memory(MemoryClass::StateRead).capacity_bytes;
    let active = executor
        .try_reserve(MemoryClass::StateRead, capacity)
        .expect("active source views can fill their own pool");
    assert_eq!(
        executor.memory(MemoryClass::StateReadCache).capacity_bytes,
        capacity
    );
    let cached = executor
        .try_reserve(MemoryClass::StateReadCache, capacity)
        .expect("the cache can fill its own pool");
    let exhausted = executor
        .try_reserve(MemoryClass::StateReadCache, 1)
        .expect_err("optional retention refuses a full pool without waiting");
    assert!(matches!(
        exhausted.current_context(),
        AdmissionError::BudgetExhausted { .. }
    ));
    let data = executor.data_limits().data.as_u64();
    let live = executor
        .try_reserve(DataKind::Arriving, data)
        .expect("full read classes leave all of Data to work in motion");
    drop(cached);
    assert_eq!(
        executor.memory(MemoryClass::StateReadCache).reserved_bytes,
        0
    );
    assert_eq!(executor.data_memory().total_bytes, data);
    drop(active);
    assert_eq!(executor.memory(MemoryClass::StateRead).reserved_bytes, 0);
    drop(live);
    assert_eq!(executor.data_memory().total_bytes, 0);
}

#[test]
fn charged_bytes_keep_their_own_size_and_the_room_their_only_holder_keeps() {
    let executor = Executor::default();
    let operation = executor
        .try_reserve(DataKind::Arriving, 10_000)
        .expect("an empty node takes a small operation");
    let mut body = crate::ChargedBytes::from_owned(vec![7; 100], operation);
    let shared = body.clone();

    body.keep_charge_for(250);
    assert_eq!(
        executor.data_memory().total_bytes,
        10_000,
        "an allocation another handle shares keeps its whole charge"
    );

    drop(shared);
    body.keep_charge_for(250);
    assert_eq!(executor.data_memory().total_bytes, 350);
    assert_eq!(&*body, &[7; 100][..]);

    body.keep_charge_for(u64::MAX);
    body.keep_charge_for(1000);
    assert_eq!(
        executor.data_memory().total_bytes,
        350,
        "keeping more room than the charge holds returns nothing and takes nothing"
    );
    drop(body);
    assert_eq!(executor.data_memory().total_bytes, 0);
}

/// Bytes that arrived under a charge for more than themselves lend the rest to work on them. The
/// total counts the lent part once, and has to hold nothing more for it, so a full budget cannot
/// hold the work back.
#[test]
fn charged_bytes_lend_the_room_beyond_their_own_size_while_their_class_is_full() {
    let executor = Executor::default();
    let total = || executor.data_memory().total_bytes;
    let ceiling = executor
        .data_limits()
        .ceiling(DataKind::Arriving)
        .expect("default Data limits fit u64");
    let operation = executor
        .try_reserve(DataKind::Arriving, 1000)
        .expect("an empty Data budget takes a small operation");
    let mut body = crate::ChargedBytes::from_owned(vec![7; 100], operation);
    let others = executor
        .try_reserve(DataKind::Arriving, ceiling - total())
        .expect("other work takes all the room the operation left");

    let lent = body
        .lend(900)
        .expect("a body lends all the room its own charge holds");
    assert_eq!(lent.bytes(), 900);
    assert_eq!(total(), ceiling);
    let refusal = body
        .lend(1)
        .expect_err("the charge for the bytes themselves is never lent");
    assert_eq!(
        refusal.current_context(),
        &AdmissionError::ExceedsBudget {
            class: Charge::Data(DataKind::Arriving).as_str(),
            requested: 1,
            capacity: 0,
        }
    );

    body.take_back(lent)
        .expect("the lent part joins the charge it came from");
    assert_eq!(total(), ceiling);
    assert_eq!(&*body, &[7; 100][..]);
    body.keep_charge_for(250);
    assert_eq!(
        ceiling - total(),
        650,
        "the body keeps its bytes and the room asked for, the lent part included"
    );

    drop(others);
    drop(body);
    assert_eq!(total(), 0);
}

#[test]
fn charged_bytes_another_handle_shares_lend_nothing_and_take_nothing_back() {
    let executor = Executor::default();
    let total = || executor.data_memory().total_bytes;
    let operation = executor
        .try_reserve(DataKind::Arriving, 1000)
        .expect("an empty Data budget takes a small operation");
    let mut body = crate::ChargedBytes::from_owned(vec![7; 100], operation);

    let shared = body.clone();
    let refusal = body
        .lend(1)
        .expect_err("another handle may still need the room");
    assert!(matches!(
        refusal.current_context(),
        AdmissionError::ExceedsBudget {
            requested: 1,
            capacity: 0,
            ..
        }
    ));
    assert_eq!(total(), 1000);
    drop(shared);

    let lent = body
        .lend(400)
        .expect("the only handle lends its room again");
    let shared = body.clone();
    let refusal = body
        .take_back(lent)
        .expect_err("a charge another handle shares does not change");
    assert!(matches!(
        refusal.current_context(),
        AdmissionError::ExceedsBudget {
            requested: 400,
            capacity: 0,
            ..
        }
    ));
    assert_eq!(
        total(),
        600,
        "a part that cannot join its charge returns to the total"
    );
    drop(shared);

    let foreign = executor
        .try_reserve(MemoryClass::Bulk, 10)
        .expect("an empty bulk budget takes a small charge");
    let refusal = body
        .take_back(foreign)
        .expect_err("a charge of another budget never joins");
    assert!(matches!(
        refusal.current_context(),
        AdmissionError::DifferentBudget { .. }
    ));
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
    assert_eq!(total(), 600);
}

/// Bytes whose charge has an owner give all of it back to the owner, the room beyond the bytes
/// included, once their last handle drops, wherever it drops, and never to the total meanwhile. An
/// owner that stopped waiting leaves the charge to the total, and such bytes are never taken apart.
#[test]
fn charged_bytes_with_an_owner_give_their_whole_charge_back_to_it_once_the_last_handle_drops() {
    use futures_util::FutureExt as _;

    let executor = Executor::default();
    let reserved = || executor.data_memory().total_bytes;
    let charge = executor
        .try_reserve(DataKind::Transfer, 1_000)
        .expect("an empty Data budget takes a small room");
    let (body, returning) = crate::ChargedBytes::from_owned_returning(vec![7; 100], charge);
    let sent = body.slice(0, 50).expect("the window lies inside the body");
    let body = body
        .try_into_parts()
        .expect_err("bytes whose charge has an owner are never taken apart");
    drop(body);
    let mut returned = std::pin::pin!(returning.returned());
    assert!(
        returned.as_mut().now_or_never().is_none(),
        "a handle another holder keeps holds the charge"
    );
    assert_eq!(reserved(), 1_000, "the total keeps counting the held bytes");

    drop(sent);
    let room = returned
        .now_or_never()
        .expect("the last handle's drop hands the charge back at once");
    assert_eq!(
        room.bytes(),
        1_000,
        "the room beyond the bytes comes back too"
    );
    assert_eq!(reserved(), 1_000, "the owner holds the room, not the total");
    drop(room);
    assert_eq!(reserved(), 0);

    let charge = executor
        .try_reserve(DataKind::Transfer, 100)
        .expect("an empty Data budget takes a small body");
    let (body, returning) = crate::ChargedBytes::from_owned_returning(vec![7; 100], charge);
    drop(returning);
    assert_eq!(reserved(), 100, "the bytes still hold their charge");
    drop(body);
    assert_eq!(
        reserved(),
        0,
        "an owner that stopped waiting leaves the charge to the total"
    );
}

#[test]
fn charged_bytes_hand_back_their_allocation_and_charge_only_to_their_only_whole_holder() {
    let executor = Executor::default();
    let charge = executor
        .try_reserve(DataKind::Transfer, 100)
        .expect("an empty Data budget takes a small body");
    let body = crate::ChargedBytes::from_owned(vec![7; 100], charge);

    let shared = body.clone();
    let body = body
        .try_into_parts()
        .expect_err("an allocation another handle shares stays shared");
    assert!(body.shares_allocation_with(&shared));
    drop(shared);

    let part = body.slice(10, 20).expect("the window lies inside the body");
    let part = part
        .try_into_parts()
        .expect_err("a window onto part of an allocation does not own it");
    assert_eq!(&*part, &[7; 10][..]);
    drop(part);

    let (bytes, charge) = body
        .try_into_parts()
        .expect("the only handle spanning its whole allocation owns it");
    assert_eq!(bytes, vec![7; 100]);
    assert_eq!(charge.bytes(), 100);
    assert_eq!(
        executor.data_memory().total_bytes,
        100,
        "the charge leaves with the allocation"
    );
    drop(bytes);
    drop(charge);
    assert_eq!(executor.data_memory().total_bytes, 0);
}

#[test]
fn connector_permits_and_blocking_threads_are_resolved_together() {
    use nervix_models::{NodeCapabilities, SettingClass as _, SettingDefinition};

    let resolve = |cpus| {
        let cpus = std::num::NonZeroU64::new(cpus);
        let overrides = crate::ExecutionOverrides::default();
        crate::PermitSettings::resolve(&overrides, cpus)
            .expect("the CPU count fits")
            .counts()
    };
    let low_cpu = resolve(8);
    let high_cpu = resolve(300);
    // Three hundred CPUs give three hundred data-path permits, one password permit, one control
    // permit and the consensus lane: 303 protected threads, beside two ordinary I/O slots.
    for (semaphores, explicit, threads, permits) in [
        (low_cpu, None, 512, 256),
        (low_cpu, NonZeroUsize::new(400), 800, 400),
        (low_cpu, Some(one()), 512, 1),
        (high_cpu, None, 610, 305),
    ] {
        let capacity = crate::BlockingCapacity::resolve(semaphores, explicit)
            .expect("the node derives one coherent blocking profile");
        assert_eq!(capacity.threads().get(), threads);
        assert_eq!(capacity.connector_permits().value().get(), permits);
        assert!(capacity.shared_threads().get() - permits >= 2);
        assert_eq!(
            capacity.protected_threads().get(),
            semaphores.total().expect("these permit counts fit") + 1,
        );
    }
    assert_eq!(
        <crate::ConnectorBlockingPermits as SettingDefinition>::Class::NAME,
        NodeCapabilities::NAME,
    );
    let error = crate::BlockingCapacity::resolve(low_cpu, Some(NonZeroUsize::MAX))
        .expect_err("a connector permit count must fit the primitive");
    assert_eq!(
        error.current_context(),
        &ExecutionConfigError::ConnectorPermitsTooLarge {
            permits: usize::MAX,
            maximum: nervix_primitives::sync::Semaphore::MAX_PERMITS,
        },
    );
}

#[nervix_primitives::test]
async fn retained_restore_metadata_is_admitted_independently_of_bulk_buffers() {
    use meticulous::ResultExt as _;

    let executor = small_executor();
    let snapshot = executor.snapshot();
    assert_eq!(
        snapshot.bulk_memory.capacity_bytes,
        ByteUnit::Mebibyte(32).as_u64()
    );
    assert_eq!(
        snapshot.restore_metadata_memory.capacity_bytes,
        ByteUnit::Gibibyte(2).as_u64()
    );
    let bulk = executor
        .try_reserve(MemoryClass::Bulk, snapshot.bulk_memory.capacity_bytes)
        .assured("the complete bulk class is available");
    let metadata = executor
        .try_reserve(
            MemoryClass::RestoreMetadata,
            snapshot.restore_metadata_memory.capacity_bytes,
        )
        .assured("retained metadata has independent admission");
    let error = executor
        .try_reserve(MemoryClass::RestoreMetadata, 1)
        .err()
        .assured("the occupied metadata class refuses more memory");
    assert_eq!(
        *error.current_context(),
        AdmissionError::BudgetExhausted {
            class: "restore_metadata",
            requested: 1
        }
    );
    assert_eq!(MemoryClass::RestoreMetadata.as_str(), "restore_metadata");
    drop(metadata);
    assert_eq!(
        executor.snapshot().restore_metadata_memory.reserved_bytes,
        0
    );
    assert_eq!(
        executor.snapshot().bulk_memory.reserved_bytes,
        snapshot.bulk_memory.capacity_bytes
    );
    let oversized = executor
        .reserve(
            MemoryClass::RestoreMetadata,
            snapshot.restore_metadata_memory.capacity_bytes + 1,
        )
        .await
        .err()
        .assured("an oversized preparation is refused immediately");
    assert_eq!(
        *oversized.current_context(),
        AdmissionError::ExceedsBudget {
            class: "restore_metadata",
            requested: snapshot.restore_metadata_memory.capacity_bytes + 1,
            capacity: snapshot.restore_metadata_memory.capacity_bytes,
        }
    );
    drop(bulk);
}

/// An open bulk stream holds its receive window while its reader's chunks are charged to bulk
/// buffers. With every window of the node held, a chunk still finds room, and with every bulk
/// buffer held, a waiting stream still gets the window another stream returns.
#[nervix_primitives::test]
async fn bulk_receive_windows_are_admitted_independently_of_bulk_buffers() {
    use meticulous::ResultExt as _;

    let executor = small_executor();
    let snapshot = executor.snapshot();
    assert_eq!(
        snapshot.bulk_window_memory.capacity_bytes,
        ByteUnit::Mebibyte(16).as_u64()
    );
    assert_eq!(MemoryClass::BulkWindow.as_str(), "bulk_window");
    let windows = executor
        .try_reserve(
            MemoryClass::BulkWindow,
            snapshot.bulk_window_memory.capacity_bytes,
        )
        .assured("every window of the class is available");
    let chunk = executor
        .try_reserve(MemoryClass::Bulk, snapshot.bulk_memory.capacity_bytes)
        .assured("bulk buffers have independent admission");
    let error = executor
        .try_reserve(MemoryClass::BulkWindow, 1)
        .err()
        .assured("the occupied window class refuses another window");
    assert_eq!(
        *error.current_context(),
        AdmissionError::BudgetExhausted {
            class: "bulk_window",
            requested: 1
        }
    );
    drop(windows);
    assert_eq!(executor.snapshot().bulk_window_memory.reserved_bytes, 0);
    assert_eq!(
        executor.snapshot().bulk_memory.reserved_bytes,
        snapshot.bulk_memory.capacity_bytes
    );
    let window = executor
        .reserve(MemoryClass::BulkWindow, ByteUnit::Mebibyte(1).as_u64())
        .await
        .assured("a returned window admits the next stream although bulk buffers are full");
    drop(window);
    drop(chunk);
}

#[nervix_primitives::test]
async fn an_empty_bulk_window_budget_fails_to_start() {
    let error = Executor::new(ExecutionConfig {
        budgets: MemoryBudgets {
            bulk_window: ByteUnit::Byte(0),
            ..MemoryBudgets::default()
        },
        ..ExecutionConfig::default()
    })
    .expect_err("a budget that backs no bulk stream's window is rejected");
    assert_eq!(
        *error.current_context(),
        ExecutionConfigError::EmptyBudget {
            class: "bulk_window"
        }
    );
}

/// Every consensus vote and metadata read or write reserves four management events, 272 KiB with
/// the default limits. A management budget that holds one event but not that working set would let
/// the node open its stores and then fail every one of those operations, so the executor refuses
/// it first.
#[nervix_primitives::test]
async fn a_management_budget_below_one_consensus_vote_fails_to_start() {
    let error = Executor::new(ExecutionConfig {
        budgets: MemoryBudgets {
            management: ByteUnit::Kibibyte(128),
            ..MemoryBudgets::default()
        },
        ..ExecutionConfig::default()
    })
    .expect_err("a management budget below one consensus vote is rejected");
    assert_eq!(
        *error.current_context(),
        ExecutionConfigError::BudgetBelowOperation {
            class: "management",
            operation: "consensus vote or metadata write",
            budget: ByteUnit::Kibibyte(128).as_u64(),
            required: ByteUnit::Kibibyte(272).as_u64(),
        }
    );
}

/// A management budget of exactly one consensus vote's working set is the smallest one accepted,
/// and its whole class holds that working set.
#[nervix_primitives::test]
async fn a_management_budget_of_one_consensus_vote_starts_and_holds_it() {
    let limits = OperationLimits::default();
    let working_set = limits
        .management_storage_working_bytes()
        .expect("the default management event times the storage multiplier fits a u64");
    assert_eq!(working_set, ByteUnit::Kibibyte(272).as_u64());
    let executor = Executor::new(ExecutionConfig {
        budgets: MemoryBudgets {
            management: ByteUnit::Byte(working_set),
            ..MemoryBudgets::default()
        },
        limits,
        ..ExecutionConfig::default()
    })
    .expect("a management budget of one consensus vote is accepted");
    let reservation = executor
        .try_reserve(MemoryClass::Management, working_set)
        .expect("the whole management class holds one consensus vote");
    assert_eq!(
        executor.snapshot().management_memory.reserved_bytes,
        working_set
    );
    drop(reservation);
    assert_eq!(executor.snapshot().management_memory.reserved_bytes, 0);
}

/// A management event so large that its storage working set has no byte count is a contradiction
/// the executor reports, not a reservation it wraps around.
#[nervix_primitives::test]
async fn a_management_storage_working_set_beyond_a_byte_count_fails_to_start() {
    let error = Executor::new(ExecutionConfig {
        limits: OperationLimits {
            management_event_bytes: ByteUnit::Byte(u64::MAX),
            ..OperationLimits::default()
        },
        ..ExecutionConfig::default()
    })
    .expect_err("an unaddressable management working set is rejected");
    assert_eq!(
        *error.current_context(),
        ExecutionConfigError::UnaddressableManagementStorage
    );
    assert_eq!(
        error.current_context().to_string(),
        "the configured management storage limits do not add up to an addressable size"
    );
}

#[nervix_primitives::test]
async fn a_credentials_budget_below_one_password_hash_fails_to_start() {
    let error = Executor::new(ExecutionConfig {
        budgets: MemoryBudgets {
            credentials: ByteUnit::Byte(63),
            ..MemoryBudgets::default()
        },
        ..ExecutionConfig::default()
    })
    .expect_err("a credentials budget below one password hash is rejected");
    assert_eq!(
        *error.current_context(),
        ExecutionConfigError::BudgetBelowOperation {
            class: "credentials",
            operation: "password hash",
            budget: ByteUnit::Byte(63).as_u64(),
            required: ByteUnit::Byte(64).as_u64(),
        }
    );
}

/// A follower charges every decoded replication batch until its Raft core answers it, and the
/// durable append of those entries takes one command state storage working set from the same class.
/// A budget that cannot hold the whole resident window beside that working set would let a full
/// window leave no room for the append that releases it, so the node refuses to start instead of
/// deadlocking on its first catch-up.
#[nervix_primitives::test]
async fn a_commands_budget_below_the_resident_replication_window_fails_to_start() {
    let error = Executor::new(ExecutionConfig {
        budgets: MemoryBudgets {
            commands: ByteUnit::Mebibyte(16),
            ..MemoryBudgets::default()
        },
        limits: OperationLimits {
            resident_replication_batches: NonZeroU32::new(8).assured("eight is nonzero"),
            ..OperationLimits::default()
        },
        ..ExecutionConfig::default()
    })
    .expect_err("a commands budget below the resident replication window is rejected");
    assert_eq!(
        *error.current_context(),
        ExecutionConfigError::BudgetBelowOperation {
            class: "commands",
            operation: "resident replication batches beside one command state storage working set",
            budget: ByteUnit::Mebibyte(16).as_u64(),
            required: ByteUnit::Mebibyte(32).as_u64(),
        }
    );
}

#[nervix_primitives::test]
async fn a_commands_budget_below_one_normalized_state_write_fails_to_start() {
    let error = Executor::new(ExecutionConfig {
        budgets: MemoryBudgets {
            commands: ByteUnit::Mebibyte(15),
            ..MemoryBudgets::default()
        },
        ..ExecutionConfig::default()
    })
    .expect_err("a commands budget below one normalized state write is rejected");
    assert_eq!(
        *error.current_context(),
        ExecutionConfigError::BudgetBelowOperation {
            class: "commands",
            operation: "resident replication batches beside one command state storage working set",
            budget: ByteUnit::Mebibyte(15).as_u64(),
            required: ByteUnit::Mebibyte(24).as_u64(),
        }
    );
}

/// A commands budget that holds a follower's full resident window, or one command state storage
/// working set, but not both, lets a follower whose window is full wait for room only its own
/// window releases, so the node refuses to start.
#[nervix_primitives::test]
async fn a_commands_budget_holding_the_window_or_one_state_write_but_not_both_fails_to_start() {
    let error = Executor::new(ExecutionConfig {
        budgets: MemoryBudgets {
            commands: ByteUnit::Mebibyte(20),
            ..MemoryBudgets::default()
        },
        ..ExecutionConfig::default()
    })
    .expect_err("a commands budget below the window beside one state write is rejected");
    assert_eq!(
        *error.current_context(),
        ExecutionConfigError::BudgetBelowOperation {
            class: "commands",
            operation: "resident replication batches beside one command state storage working set",
            budget: ByteUnit::Mebibyte(20).as_u64(),
            required: ByteUnit::Mebibyte(24).as_u64(),
        }
    );
}

#[nervix_primitives::test]
async fn a_reservation_holds_its_class_until_it_is_dropped() {
    let executor = small_executor();
    let capacity = executor.snapshot().bulk_memory.capacity_bytes;
    let reservation = executor
        .try_reserve(MemoryClass::Bulk, capacity)
        .expect("the whole class is available");
    assert_eq!(executor.snapshot().bulk_memory.reserved_bytes, capacity);
    assert_eq!(
        *executor
            .try_reserve(MemoryClass::Bulk, 1)
            .expect_err("a full class refuses another byte")
            .current_context(),
        AdmissionError::BudgetExhausted {
            class: "bulk",
            requested: 1,
        }
    );
    drop(reservation);
    assert_eq!(executor.snapshot().bulk_memory.reserved_bytes, 0);
}

#[nervix_primitives::test]
async fn an_operation_larger_than_its_class_is_refused_rather_than_queued() {
    let executor = small_executor();
    let capacity = executor.snapshot().management_memory.capacity_bytes;
    let error = executor
        .reserve(MemoryClass::Management, capacity + 1)
        .await
        .expect_err("an operation the class can never hold is refused");
    assert_eq!(
        *error.current_context(),
        AdmissionError::ExceedsBudget {
            class: "management",
            requested: capacity + 1,
            capacity,
        }
    );
}

/// A job that writes `input` into a budgeted buffer under its charge, and reports the charge it
/// needs when its class has no room for the growth, as every growing writer does.
// Its users are the growing job's ordinary check and its Shuttle check; a Turmoil build without
// Shuttle compiles neither.
#[cfg(any(not(feature = "turmoil"), feature = "shuttle"))]
fn write_growing(
    input: Vec<u8>,
    charge: crate::Reservation,
) -> crate::Attempt<crate::ChargedBytes, Vec<u8>> {
    let mut buffer = BudgetedBuffer::with_limit(charge, 1024 * 1024);
    if buffer.write_all(&input).is_ok() {
        return crate::Attempt::Finished(crate::ChargedBytes::from_buffer(buffer));
    }
    let needed = buffer
        .shortfall()
        .expect("the only refusal this writer meets is a class without room");
    crate::Attempt::Short { input, needed }
}

/// A growing job whose class has no room for its growth gives back everything it holds before it
/// waits for the charge it needs: a charge queued behind its attempt is granted the room the
/// attempt held, and the job runs again under its larger charge once room frees.
// The first attempt parks its worker's thread on a blocking channel until a charge is queued
// behind it. Turmoil's simulated CPU strategy runs every job on the one simulated host thread,
// which that park would stop, so this check runs in the ordinary build only.
#[cfg(not(feature = "turmoil"))]
#[nervix_primitives::test]
async fn a_growing_job_that_ran_short_gives_back_its_charge_waits_and_runs_again() {
    use nervix_primitives::sync::{
        StdArc,
        atomic::{AtomicUsize, Ordering},
    };

    let executor = small_executor();
    let capacity = executor.memory(MemoryClass::Bulk).capacity_bytes;
    let first_charge = 4096;
    let held = executor
        .try_reserve(
            MemoryClass::Bulk,
            capacity
                .checked_sub(first_charge)
                .expect("the bulk class is larger than one first charge"),
        )
        .expect("the empty bulk class holds all but one first charge");
    let attempts = StdArc::new(AtomicUsize::new(0));
    let counted = StdArc::clone(&attempts);
    let (started, attempt_started) = nervix_primitives::sync::oneshot::channel();
    let (proceed, attempt_proceeds) = nervix_primitives::sync::blocking::mpsc::channel::<()>();
    let mut gate = Some((started, attempt_proceeds));
    let growing = executor.clone();
    let task = nervix_primitives::task::spawn(async move {
        growing
            .run_growing(
                crate::CpuForm::Behind(CpuSemaphore::Control),
                MemoryClass::Bulk,
                first_charge,
                vec![7_u8; 64 * 1024],
                move |input, charge, _cancellation| {
                    counted.fetch_add(1, Ordering::AcqRel);
                    // The first attempt holds its charge until a charge is queued behind it.
                    if let Some((started, proceeds)) = gate.take() {
                        started
                            .send(())
                            .expect("the test waits for the first attempt");
                        proceeds
                            .recv()
                            .expect("the test lets the first attempt go on");
                    }
                    write_growing(input, charge)
                },
            )
            .await
    });
    attempt_started
        .await
        .expect("the first attempt runs under the one free charge");
    let mut waiting = Box::pin(executor.reserve(MemoryClass::Bulk, first_charge));
    let first_poll = std::future::poll_fn(|context| {
        std::task::Poll::Ready(std::future::Future::poll(waiting.as_mut(), context))
    })
    .await;
    assert!(
        first_poll.is_pending(),
        "the class has no room while the attempt holds its charge"
    );
    proceed
        .send(())
        .expect("the first attempt waits for the test");
    let granted = nervix_primitives::time::timeout(std::time::Duration::from_secs(60), waiting)
        .await
        .expect("a job that ran short gives back its charge rather than waiting while it holds it")
        .expect("the waiter's charge is no larger than the class");
    assert!(
        !task.is_finished(),
        "a job that ran short waits for its larger charge instead of failing"
    );
    assert_eq!(attempts.load(Ordering::Acquire), 1);
    drop(held);
    drop(granted);
    let written = task
        .await
        .expect("the growing job's task is joined")
        .expect("the job runs again once its class has room");
    assert_eq!(&*written, vec![7_u8; 64 * 1024].as_slice());
    assert_eq!(attempts.load(Ordering::Acquire), 2);
    drop(written);
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
}

/// A growing job sized by its charge runs inline only while it stays an inline job: one whose
/// output outgrows that bound while it runs is short, and runs again behind its semaphore under the
/// larger charge, while one whose output stays small never takes a permit.
#[cfg(not(feature = "turmoil"))]
#[nervix_primitives::test]
async fn a_growing_job_that_outgrows_an_inline_job_runs_again_behind_its_semaphore() {
    let executor = small_executor();
    let small = executor
        .run_growing(
            crate::CpuForm::BySize(CpuSemaphore::DataPath),
            DataKind::Completion,
            4096,
            vec![7_u8; 1024],
            |input, charge, _cancellation| write_growing(input, charge),
        )
        .await
        .expect("a small output is written inline");
    assert_eq!(small.len(), 1024);
    assert_eq!(
        executor
            .snapshot()
            .semaphore(CpuSemaphore::DataPath)
            .admitted,
        0,
        "an output that stays an inline job takes no permit"
    );
    drop(small);
    let output_bytes = usize::try_from(crate::INLINE_JOB_BYTES * 4).expect("the size fits usize");
    let large = executor
        .run_growing(
            crate::CpuForm::BySize(CpuSemaphore::DataPath),
            DataKind::Completion,
            4096,
            vec![7_u8; output_bytes],
            |input, charge, _cancellation| write_growing(input, charge),
        )
        .await
        .expect("a large output is written behind the semaphore");
    assert_eq!(large.len(), output_bytes);
    let data_path = executor.snapshot().semaphore(CpuSemaphore::DataPath);
    assert_eq!(
        (data_path.admitted, data_path.completed),
        (1, 1),
        "the attempt that outgrew an inline job ran again behind the data-path semaphore"
    );
    drop(large);
    assert_eq!(executor.snapshot().data.total_bytes, 0);
}

/// A job whose need is larger than its whole class fails rather than waiting for room that could
/// never exist.
#[nervix_primitives::test]
async fn a_growing_job_that_needs_more_than_its_class_fails() {
    let executor = small_executor();
    let capacity = executor.memory(MemoryClass::Bulk).capacity_bytes;
    let failure = executor
        .run_growing(
            crate::CpuForm::Behind(CpuSemaphore::Control),
            MemoryClass::Bulk,
            4096,
            (),
            move |(), _charge, _cancellation| crate::Attempt::<(), ()>::Short {
                input: (),
                needed: capacity + 1,
            },
        )
        .await
        .expect_err("a need beyond the class cannot be granted");
    assert!(matches!(
        failure.current_context(),
        crate::ExecutionFailure::Admission
    ));
    assert!(matches!(
        failure.downcast_ref::<AdmissionError>(),
        Some(AdmissionError::ExceedsBudget { .. })
    ));
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
}

/// An operation waits once for its allowance, while it holds nothing, and draws every charge of
/// the class from it without waiting: a charge the allowance has no room for fails at once with
/// the share the whole operation needs.
#[nervix_primitives::test]
async fn an_allowance_draws_without_waiting_and_reports_the_operation_s_whole_need() {
    let executor = small_executor();
    let allowance = executor
        .reserve_allowance(MemoryClass::Bulk, 8192)
        .await
        .expect("the empty bulk class grants the share");
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 8192);
    let first = allowance
        .reserve(MemoryClass::Bulk, 4096)
        .await
        .expect("the share has room for the first charge");
    let second = allowance
        .try_reserve(MemoryClass::Bulk, 4096)
        .expect("the share has room for the second charge");
    let refused = {
        let mut refusing = std::pin::pin!(allowance.reserve(MemoryClass::Bulk, 1));
        let polled = std::future::poll_fn(|context| {
            std::task::Poll::Ready(std::future::Future::poll(refusing.as_mut(), context))
        })
        .await;
        let std::task::Poll::Ready(result) = polled else {
            panic!("a charge within an allowance never waits");
        };
        result.expect_err("the full share has no room for another byte")
    };
    assert_eq!(crate::Shortfall::of(&refused), Some(8193));
    assert_eq!(
        executor.memory(MemoryClass::Bulk).reserved_bytes,
        8192,
        "draws come out of the share, not out of the class"
    );
    // Other classes, and the node's total, are the executor's own.
    let other = allowance
        .reserve(DataKind::Completion, 4096)
        .await
        .expect("the node's total has room");
    assert_eq!(executor.data_memory().total_bytes, 4096);
    drop(other);
    drop(first);
    drop(second);
    drop(allowance);
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
}

/// An operation that ran short of its share runs again within the share it needed, even when it
/// reported the shortfall as an answer of its own rather than as a failure.
#[nervix_primitives::test]
async fn an_operation_short_of_its_share_runs_again_within_the_share_it_needed() {
    let executor = small_executor();
    let mut attempts = Vec::new();
    let answer = executor
        .within_allowance(MemoryClass::Bulk, 4096, |bulk| {
            attempts.push(bulk.memory(MemoryClass::Bulk).reserved_bytes);
            async move {
                // The operation turns a charge its share has no room for into a degraded answer.
                let degraded = bulk.reserve(MemoryClass::Bulk, 16_384).await.is_err();
                Ok::<_, error_stack::Report<AdmissionError>>(!degraded)
            }
        })
        .await
        .expect("the class holds the larger share")
        .expect("the operation never fails");
    assert!(
        answer,
        "the attempt within the share it needed answers in full"
    );
    assert_eq!(
        attempts,
        vec![4096, 16_384],
        "the operation runs again within the share it was found to need"
    );
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
}

/// An operation that grows one step at a time runs again only a few times: each share it runs
/// again within at least doubles, rather than covering only the step where it ran short, which
/// would end the next attempt one step later and run the operation once per step.
#[nervix_primitives::test]
async fn an_operation_growing_step_by_step_runs_again_a_logarithmic_number_of_times() {
    const STEP: u64 = 1024;
    const STEPS: u64 = 64;
    let executor = small_executor();
    let mut attempts = 0_u32;
    let drawn = executor
        .within_allowance(MemoryClass::Bulk, STEP, |bulk| {
            attempts += 1;
            async move {
                let mut charges = Vec::new();
                for _ in 0..STEPS {
                    charges.push(bulk.reserve(MemoryClass::Bulk, STEP).await?);
                }
                Ok::<_, error_stack::Report<AdmissionError>>(charges.len())
            }
        })
        .await
        .expect("the class holds the whole operation")
        .expect("the operation finishes within the share it needs");
    assert_eq!(u64::try_from(drawn).expect("a step count fits u64"), STEPS);
    // Shares of 1, 2, 4, 8, 16, 32 and 64 steps.
    assert_eq!(
        attempts, 7,
        "the share doubles from one attempt to the next"
    );
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
}

/// A charge of no bytes takes nothing of its class, however full the class is, and grows, splits and
/// joins like any other.
#[nervix_primitives::test]
async fn a_charge_of_no_bytes_takes_nothing_and_grows_splits_and_joins_like_any_other() {
    let executor = small_executor();
    let reserved = || executor.memory(MemoryClass::Bulk).reserved_bytes;
    let capacity = executor.memory(MemoryClass::Bulk).capacity_bytes;
    let whole = executor
        .reserve(MemoryClass::Bulk, capacity)
        .await
        .expect("an idle class grants its whole capacity");
    let nothing = executor.charge_nothing(MemoryClass::Bulk);
    let required = executor
        .reserve(MemoryClass::Bulk, 0)
        .await
        .expect("a full class grants no bytes at once");
    let optional = executor
        .try_reserve(MemoryClass::Bulk, 0)
        .expect("a full class grants no bytes at once");
    assert_eq!(reserved(), capacity);
    drop(whole);
    assert_eq!(
        reserved(),
        0,
        "the charges of no bytes hold none of the class"
    );

    let (first, second) = nothing
        .split(0)
        .expect("a charge of no bytes splits into two");
    let mut joined = first
        .merge(second)
        .expect("both parts come from one budget")
        .merge(required)
        .expect("both charges come from one budget")
        .merge(optional)
        .expect("both charges come from one budget");
    assert_eq!(joined.bytes(), 0);
    joined
        .grow_to(4096)
        .expect("an idle class has room for the growth");
    assert_eq!(reserved(), 4096);
    let joined = executor
        .charge_nothing(MemoryClass::Bulk)
        .merge(joined)
        .expect("both charges come from one budget");
    let (none, all) = joined.split(0).expect("no bytes are part of any charge");
    drop(none);
    assert_eq!(all.bytes(), 4096);
    assert_eq!(reserved(), 4096);
    drop(all);
    assert_eq!(reserved(), 0);
}

/// An allowance within an allowance of its class is a part of the outer one's share. A charge that
/// share has no room for, taken or grown within the inner allowance, is the outer operation's
/// shortfall, so the outer operation runs again within the share it needed. It is never mistaken for
/// a charge larger than the class.
#[nervix_primitives::test]
async fn an_operation_runs_again_within_the_share_an_allowance_within_its_own_needs() {
    const FIRST: u64 = 4096;
    const GROWN: u64 = 8192;
    let executor = small_executor();
    let mut shares = Vec::new();
    executor
        .within_allowance(MemoryClass::Bulk, 0, |outer| {
            shares.push(outer.memory(MemoryClass::Bulk).reserved_bytes);
            async move {
                outer
                    .within_allowance(MemoryClass::Bulk, 0, |inner| async move {
                        let mut charge = inner.reserve(MemoryClass::Bulk, FIRST).await?;
                        charge.grow_to(GROWN)
                    })
                    .await?
            }
        })
        .await
        .expect("the class holds the share the inner allowance needs")
        .expect("the operation finishes within the share it needs");
    assert_eq!(
        shares,
        vec![0, FIRST, GROWN],
        "the outer operation runs again within the share its inner allowance needed"
    );
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
}

/// A charge within an allowance that is itself within one is refused at once when the whole class
/// could never hold it.
#[nervix_primitives::test]
async fn a_charge_larger_than_its_class_is_refused_within_an_allowance_within_an_allowance() {
    let executor = small_executor();
    let beyond = executor
        .memory(MemoryClass::Bulk)
        .capacity_bytes
        .checked_add(1)
        .expect("a class's capacity fits u32");
    let mut attempts = 0_u32;
    let refused = executor
        .within_allowance(MemoryClass::Bulk, 0, |outer| {
            attempts += 1;
            async move {
                outer
                    .within_allowance(MemoryClass::Bulk, 0, |inner| async move {
                        inner.reserve(MemoryClass::Bulk, beyond).await.map(drop)
                    })
                    .await?
            }
        })
        .await
        .expect("the outer share is granted")
        .expect_err("no class grants more than its capacity");
    assert!(matches!(
        refused.current_context(),
        AdmissionError::ExceedsBudget { .. }
    ));
    assert_eq!(
        attempts, 1,
        "a charge no share could hold runs nothing again"
    );
}

/// An operation that took its share together with another charge of the class draws from the share
/// alone, and both go back to the class.
#[nervix_primitives::test]
async fn an_allowance_of_a_part_of_one_charge_draws_from_that_part_alone() {
    let executor = small_executor();
    let held = executor
        .reserve(MemoryClass::Bulk, 12_288)
        .await
        .expect("the empty bulk class grants the charge");
    let (kept, share) = held.split(4096).expect("the charge holds both parts");
    let allowance = executor
        .allowance_of(share)
        .expect("a share of a memory class is an allowance");
    let drawn = allowance
        .reserve(MemoryClass::Bulk, 8192)
        .await
        .expect("the share has room");
    let refused = allowance
        .reserve(MemoryClass::Bulk, 1)
        .await
        .expect_err("the share has no room for another byte");
    assert_eq!(crate::Shortfall::of(&refused), Some(8193));
    assert_eq!(allowance.allowance_shortfall(MemoryClass::Bulk), Some(8193));
    assert_eq!(
        executor.next_share(MemoryClass::Bulk, 8192, 8193),
        16_384,
        "the operation runs again within at least twice what it had"
    );
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 12_288);
    drop(drawn);
    drop(allowance);
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 4096);
    drop(kept);
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
}

/// A charge drawn from an allowance keeps the allowance's share of the class held for as long as
/// it lives, and growing it past the share reports the share the operation needs.
#[nervix_primitives::test]
async fn a_charge_drawn_from_an_allowance_keeps_its_share_and_reports_growth_beyond_it() {
    let executor = small_executor();
    let allowance = executor
        .reserve_allowance(MemoryClass::Bulk, 8192)
        .await
        .expect("the empty bulk class grants the share");
    let mut drawn = allowance
        .reserve(MemoryClass::Bulk, 4096)
        .await
        .expect("the share has room");
    drop(allowance);
    assert_eq!(
        executor.memory(MemoryClass::Bulk).reserved_bytes,
        8192,
        "the share stays held while a charge drawn from it lives"
    );
    drawn
        .grow_to(8192)
        .expect("the share has room to grow the charge to its whole size");
    let refused = drawn
        .grow_to(12_288)
        .expect_err("the share has no room to grow further");
    assert_eq!(crate::Shortfall::of(&refused), Some(12_288));
    drop(drawn);
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
}

/// An optional extra an operation goes without, a growth its share has no room for now, never
/// makes the operation run again: its own answer without the extra stands.
#[nervix_primitives::test]
async fn an_optional_growth_its_share_has_no_room_for_never_runs_the_operation_again() {
    let executor = small_executor();
    let mut attempts = 0_u32;
    let went_without = executor
        .within_allowance(MemoryClass::Bulk, 8192, |bulk| {
            attempts += 1;
            async move {
                let mut charge = bulk.reserve(MemoryClass::Bulk, 4096).await?;
                charge
                    .try_grow_to(8192)
                    .expect("the share has room for the first extra");
                let refused = charge.try_grow_to(12_288).is_err();
                Ok::<_, error_stack::Report<AdmissionError>>(refused)
            }
        })
        .await
        .expect("the class grants the share")
        .expect("the operation answers");
    assert!(went_without, "the share has no room for the second extra");
    assert_eq!(
        attempts, 1,
        "an optional growth the share has no room for runs nothing again"
    );
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
}

/// A charge in a class without room for it outside any allowance still waits, and a growth
/// refusal there reports the charge's own target.
#[nervix_primitives::test]
async fn growth_outside_an_allowance_reports_its_own_target() {
    let executor = small_executor();
    let capacity = executor.memory(MemoryClass::Bulk).capacity_bytes;
    let _held = executor
        .try_reserve(MemoryClass::Bulk, capacity - 4096)
        .expect("the empty class holds all but one charge");
    let mut charge = executor
        .try_reserve(MemoryClass::Bulk, 4096)
        .expect("the class has room for one charge");
    let refused = charge
        .grow_to(8192)
        .expect_err("the full class has no room to grow");
    assert_eq!(crate::Shortfall::of(&refused), Some(8192));
}

/// An operation counted under a larger charge than it needs counts its own bytes once, keeps the
/// room it started with until it ends, and gives the rest back when it narrows.
#[nervix_primitives::test]
async fn a_growing_charge_counts_its_own_bytes_and_keeps_its_starting_room() {
    let executor = small_executor();
    let start = executor
        .reserve(MemoryClass::Bulk, 8192)
        .await
        .expect("the empty class grants the starting charge");
    let mut charge = crate::GrowingCharge::new(start);
    charge.grow_by(4096).expect("the starting charge covers it");
    charge.grow_by(4096).expect("the starting charge covers it");
    assert_eq!(charge.required(), 8192);
    assert_eq!(
        executor.memory(MemoryClass::Bulk).reserved_bytes,
        8192,
        "bytes the starting charge covers are not charged again"
    );
    charge.release(6144);
    assert_eq!(charge.required(), 2048);
    assert_eq!(
        executor.memory(MemoryClass::Bulk).reserved_bytes,
        8192,
        "the charge keeps the room it started with until it ends"
    );
    charge.grow_by(8192).expect("the class has room to grow");
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 10_240);
    let narrowed = charge.into_reservation();
    assert_eq!(narrowed.bytes(), 10_240);
    drop(narrowed);
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
}

/// Busy workers are backpressure: a consensus job that finds its ordered lane busy waits for
/// it, however many jobs already wait, and runs once it frees, whatever the job does.
#[nervix_primitives::test]
async fn a_consensus_job_waits_for_its_lane_and_runs_once_it_frees() {
    let executor = small_executor();
    let lane = executor.ordered_consensus_io();
    let held = lane.hold_worker();
    let first_charge = executor
        .try_reserve(MemoryClass::Bulk, ADMISSION_TOKEN_BYTES)
        .expect("the bulk class has room for the first waiting job");
    let first_submitter = lane.clone();
    let first = nervix_primitives::task::spawn(async move {
        first_submitter.run(first_charge, |_charge, _| ()).await
    });
    while lane.snapshot().waiting < 1 {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::task::yield_now().await;
    }

    let second_charge = executor
        .try_reserve(MemoryClass::Bulk, ADMISSION_TOKEN_BYTES)
        .expect("the bulk class has room for the second waiting job");
    let mut second = Box::pin(lane.run(second_charge, |_charge, _| "waited"));
    let first_poll = std::future::poll_fn(|context| {
        std::task::Poll::Ready(std::future::Future::poll(second.as_mut(), context))
    })
    .await;
    assert!(
        first_poll.is_pending(),
        "a job behind a waiting job waits too instead of being refused"
    );
    assert_eq!(
        lane.snapshot().waiting,
        2,
        "every job that found the worker busy counts as waiting"
    );
    drop(held);

    first
        .await
        .expect("the first waiting job is joined")
        .expect("the first waiting job runs once the worker frees");
    let waited = second
        .await
        .expect("the second waiting job runs once the worker takes it");
    assert_eq!(waited, "waited");
    let snapshot = lane.snapshot();
    assert_eq!(
        snapshot.waiting, 0,
        "a job a worker took no longer counts as waiting"
    );
    assert_eq!(snapshot.completed, 2, "each queued job completed once");
    assert_eq!(snapshot.running, 0);
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
}

/// Every job a CPU semaphore admits appears in the snapshot for its own semaphore, and gives its
/// permit back by the time its caller hears the outcome.
#[nervix_primitives::test]
async fn a_snapshot_reads_each_cpu_semaphore_by_its_name() {
    let executor = small_executor();
    for semaphore in [
        CpuSemaphore::DataPath,
        CpuSemaphore::Password,
        CpuSemaphore::Control,
    ] {
        nervix_primitives::task::consume_budget().await;
        let charge = executor.charge_nothing(MemoryClass::Bulk);
        let observed = executor.clone();
        let running_inside = executor
            .run_behind(semaphore, charge, move |_, _| {
                observed.snapshot().semaphore(semaphore).running
            })
            .await
            .expect("the semaphore has a free permit");
        assert_eq!(running_inside, 1, "the job holds its permit while it runs");
        let state = executor.snapshot().semaphore(semaphore);
        assert_eq!((state.admitted, state.completed), (1, 1));
        assert_eq!((state.running, state.waiting), (0, 0));
    }
}

/// An inline job runs on the calling task and takes no permit; a job sized by its input runs inline
/// at the inline bound and behind its semaphore above it.
#[nervix_primitives::test]
async fn a_job_runs_inline_or_behind_its_semaphore_as_its_form_says() {
    let executor = small_executor();
    let caller = nervix_primitives::thread::current().id();
    let charge = executor.charge_nothing(MemoryClass::Bulk);
    let ran_on = executor
        .run(crate::CpuForm::Inline, charge, |_, _| {
            nervix_primitives::thread::current().id()
        })
        .await
        .expect("an inline job always runs");
    assert_eq!(
        ran_on, caller,
        "an inline job runs on the calling task's thread"
    );
    let charge = executor
        .try_reserve(DataKind::Completion, crate::INLINE_JOB_BYTES)
        .expect("the inline bound fits Data");
    executor
        .run(
            crate::CpuForm::BySize(CpuSemaphore::DataPath),
            charge,
            |_, _| (),
        )
        .await
        .expect("a job at the inline bound runs");
    assert_eq!(
        executor
            .snapshot()
            .semaphore(CpuSemaphore::DataPath)
            .admitted,
        0,
        "a job at the inline bound takes no permit"
    );
    let charge = executor
        .try_reserve(DataKind::Completion, crate::INLINE_JOB_BYTES + 1)
        .expect("one byte beyond the inline bound fits Data");
    let observed = executor.clone();
    let running_inside = executor
        .run(
            crate::CpuForm::BySize(CpuSemaphore::DataPath),
            charge,
            move |_, _| {
                observed
                    .snapshot()
                    .semaphore(CpuSemaphore::DataPath)
                    .running
            },
        )
        .await
        .expect("the data path has a free permit");
    assert_eq!(
        running_inside, 1,
        "a job above the inline bound holds a permit"
    );
    let charge = executor.charge_nothing(MemoryClass::Bulk);
    executor
        .run(
            crate::CpuForm::Behind(CpuSemaphore::Control),
            charge,
            |_, _| (),
        )
        .await
        .expect("the control semaphore has a free permit");
    let control = executor.snapshot().semaphore(CpuSemaphore::Control);
    assert_eq!((control.admitted, control.completed), (1, 1));
}

/// A cooperative loop lets the other tasks of its worker run once it has gone through a unit of
/// items or of their bytes, whichever comes first.
#[nervix_primitives::test]
async fn a_cooperative_loop_yields_after_a_unit_of_items_or_of_bytes() {
    let half = crate::COOPERATIVE_UNIT_BYTES / 2;
    for (bytes, items) in [
        (0, crate::COOPERATIVE_UNIT_ITEMS),
        (1, crate::COOPERATIVE_UNIT_ITEMS),
        (half, 2),
        (half + 1, 2),
        (crate::COOPERATIVE_UNIT_BYTES, 1),
        (u64::MAX, 1),
    ] {
        let mut units = crate::CooperativeUnits::new();
        for round in 0..3 {
            for item in 1..=items {
                let mut step = std::pin::pin!(units.item_of_bytes(bytes));
                let yielded = futures_util::poll!(step.as_mut()).is_pending();
                let what = format!("item {item} of round {round} with {bytes} bytes");
                assert_eq!(yielded, item == items, "{what}");
                if yielded {
                    assert!(step.await, "{what} ends a unit and says so");
                }
            }
        }
    }
}

/// A job whose time follows the items it visits runs inline for as many as one cooperative unit
/// holds, and behind its semaphore for one more.
#[test]
fn a_job_of_items_runs_inline_for_one_cooperative_unit() {
    let form = |items| crate::CpuForm::for_items(items, CpuSemaphore::Control);
    for items in [0, 1, crate::COOPERATIVE_UNIT_ITEMS] {
        assert_eq!(form(items), crate::CpuForm::Inline, "{items} items");
    }
    for items in [crate::COOPERATIVE_UNIT_ITEMS + 1, usize::MAX] {
        assert_eq!(
            form(items),
            crate::CpuForm::Behind(CpuSemaphore::Control),
            "{items} items"
        );
    }
}

#[cfg(not(feature = "turmoil"))]
async fn connector_blocking_isolation() {
    let executor = small_executor();
    let (started, has_started) = nervix_primitives::sync::oneshot::channel();
    let (release, released) = nervix_primitives::sync::oneshot::channel();
    let charge = executor
        .try_reserve(MemoryClass::Commands, 1)
        .expect("the connector job can reserve its envelope");
    let occupied = executor.clone();
    let running = nervix_primitives::task::spawn(async move {
        occupied
            .connector_blocking_permit()
            .await
            .run(charge, move |_, _| {
                started.send(()).expect("the test awaits worker admission");
                released
                    .blocking_recv()
                    .expect("the test releases the worker");
            })
            .await
            .expect("the admitted connector job completes");
    });
    has_started
        .await
        .expect("the connector reports its admission");
    file_and_consensus_make_progress_with_the_connector_held(&executor).await;
    release
        .send(())
        .expect("the connector remains held until both jobs finish");
    running.await.expect("the connector supervisor is joined");
    assert_eq!(executor.connector_blocking().available, 1);
    assert_eq!(executor.memory(MemoryClass::Commands).reserved_bytes, 0);
}

#[cfg(not(feature = "turmoil"))]
#[nervix_primitives::test]
async fn a_blocked_connector_leaves_file_io_and_consensus_available() {
    connector_blocking_isolation().await;
}

async fn file_and_consensus_make_progress_with_the_connector_held(executor: &Executor) {
    use meticulous::ResultExt as _;

    assert_eq!(executor.connector_blocking().available, 0);
    executor
        .run_blocking(executor.charge_nothing(MemoryClass::Commands), |_, _| ())
        .await
        .assured("the held connector leaves room for an ordinary file operation");
    executor
        .ordered_consensus_io()
        .run(executor.charge_nothing(MemoryClass::Commands), |_, _| ())
        .await
        .assured("the held connector leaves the consensus lane available");
    assert_eq!(executor.connector_blocking().available, 0);
}

#[cfg(feature = "turmoil")]
mod simulation_checks {
    use super::*;

    #[nervix_primitives::test]
    async fn a_held_connector_permit_leaves_file_io_and_consensus_available() {
        let executor = small_executor();
        let permit = executor.connector_blocking_permit().await;
        file_and_consensus_make_progress_with_the_connector_held(&executor).await;
        drop(permit);
        assert_eq!(executor.connector_blocking().available, 1);
        assert_eq!(executor.memory(MemoryClass::Commands).reserved_bytes, 0);
    }
}

/// A driver's panic is never the outcome of its connector call. A process's panic endpoint ends it
/// first; where none is installed, as in this test, the caller's join re-raises the panic with its
/// payload, and the test catches it.
#[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
#[nervix_primitives::test]
async fn a_panicking_connector_call_re_raises_in_its_caller() {
    use futures_util::FutureExt as _;

    let executor = small_executor();
    let charge = executor
        .reserve(MemoryClass::Commands, 64)
        .await
        .expect("the test job fits its budget");
    let permit = executor.connector_blocking_permit().await;
    let outcome = std::panic::AssertUnwindSafe(permit.run::<()>(charge, |_, _| {
        std::panic::panic_any("the test simulates a driver panic")
    }))
    .catch_unwind()
    .await;
    let Err(payload) = outcome else {
        panic!("a driver's panic never becomes the call's outcome");
    };
    assert_eq!(
        payload.downcast_ref::<&str>(),
        Some(&"the test simulates a driver panic")
    );
}

#[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
#[test]
fn full_shared_blocking_threads_leave_cpu_and_consensus_available() {
    use std::time::Duration;

    use nervix_primitives::{runtime::Builder, sync::oneshot, task, time::timeout};

    let runtime = Builder::new_current_thread()
        .max_blocking_threads(3)
        .enable_all()
        .build()
        .expect("the fixture has three shared blocking threads");
    runtime.block_on(async {
        let config = small_config();
        let settings = crate::RuntimeThreadSettings::resolve(
            Default::default(),
            None,
            config.permits,
            config.connector_blocking_permits,
            None,
        )
        .expect("the fixture's capacity is valid");
        let blocking = settings
            .start_protected_blocking()
            .expect("the fixture's protected runtime starts");
        let executor = Executor::with_blocking_runtime(config, blocking)
            .expect("the fixture uses the node's protected dispatch");
        let mut jobs = Vec::new();
        let mut releases = Vec::new();
        for connector in [true, false, false] {
            task::consume_budget().await;
            let (entered, started) = oneshot::channel();
            let (release, released) = oneshot::channel::<()>();
            let executor = executor.clone();
            jobs.push(task::spawn(async move {
                let charge = executor.charge_nothing(MemoryClass::Management);
                let hold = move |_, _: &crate::Cancellation| {
                    entered.send(()).expect("the fixture observes this job");
                    let _ = released.blocking_recv();
                };
                if connector {
                    executor
                        .connector_blocking_permit()
                        .await
                        .run(charge, hold)
                        .await
                } else {
                    executor.run_blocking(charge, hold).await
                }
            }));
            releases.push(release);
            timeout(Duration::from_secs(10), started)
                .await
                .expect("all three I/O operations run concurrently")
                .expect("the job signals its start");
        }

        assert_eq!(executor.connector_blocking().available, 0);
        let lane = executor.ordered_consensus_io();
        let cpu = executor.run_behind(
            CpuSemaphore::Control,
            executor.charge_nothing(MemoryClass::Management),
            |_, _| "control",
        );
        let append = lane.run(executor.charge_nothing(MemoryClass::Commands), |_, _| {
            "write"
        });
        let result = timeout(Duration::from_secs(10), async { (cpu.await, append.await) }).await;
        drop(releases);
        for job in jobs {
            job.await
                .expect("the fixture's job is joined")
                .expect("the I/O operation completes");
        }
        let (cpu, append) = result.expect("CPU and consensus do not wait behind shared I/O");
        assert_eq!(cpu.expect("the control job runs"), "control");
        assert_eq!(append.expect("the ordered write runs"), "write");
        assert_eq!(executor.connector_blocking().available, 1);
    });
}

#[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
#[test]
fn work_that_takes_only_a_free_thread_never_queues_behind_a_full_pool() {
    use std::time::Duration;

    use nervix_primitives::{runtime::Builder, sync::oneshot, task, time::timeout};

    let runtime = Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .expect("the fixture runs its jobs one at a time");
    runtime.block_on(async {
        let executor = Executor::default();
        let read_if_free = || {
            timeout(
                Duration::from_secs(10),
                executor.run_blocking_if_free(
                    executor.charge_nothing(MemoryClass::Management),
                    |_, _| "read",
                ),
            )
        };
        assert_eq!(
            read_if_free()
                .await
                .expect("a free thread takes the job at once")
                .expect("the pool is open"),
            Some("read")
        );

        let (release, released) = oneshot::channel::<()>();
        let mut held = Some(released);
        let mut jobs = Vec::new();
        for _ in 0..executor.blocking_capacity().shared_threads().get() {
            task::consume_budget().await;
            let held = held.take();
            let executor = executor.clone();
            jobs.push(task::spawn(async move {
                let charge = executor.charge_nothing(MemoryClass::Management);
                executor
                    .run_blocking(charge, move |_, _| {
                        if let Some(held) = held {
                            held.blocking_recv()
                                .expect("the fixture releases the job that holds the thread");
                        }
                    })
                    .await
            }));
        }
        let handed_over = u64::try_from(jobs.len())
            .expect("a pool's threads fit a count")
            .checked_add(1)
            .expect("one read beside a pool's threads");
        while executor.ordinary_blocking().submitted < handed_over {
            task::yield_now().await;
        }
        assert_eq!(
            read_if_free()
                .await
                .expect("a full pool is answered without waiting for a thread")
                .expect("the pool is open"),
            None
        );

        let withdrawn = jobs.pop().expect("the pool has several threads");
        withdrawn.abort();
        withdrawn
            .await
            .expect_err("a queued job leaves with the caller that stopped waiting");
        release
            .send(())
            .expect("the first job still holds the thread");
        for job in jobs {
            job.await
                .expect("the fixture's job is joined")
                .expect("the job completes");
        }
        assert_eq!(
            read_if_free()
                .await
                .expect("a pool that finished its jobs has a free thread")
                .expect("the pool is open"),
            Some("read")
        );
    });
}

#[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
#[test]
fn embedded_node_io_uses_its_capacity_when_the_host_runtime_is_full() {
    use std::time::Duration;

    use nervix_primitives::{runtime::Builder, sync::oneshot, task, time::timeout};

    let host = Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .expect("the host runtime has one blocking thread");
    let config = ExecutionConfig {
        connector_blocking_permits: Some(one()),
        ..ExecutionConfig::default()
    };
    let profile = crate::RuntimeThreadSettings::resolve(
        crate::RuntimeThreadOverrides::default(),
        None,
        config.permits,
        config.connector_blocking_permits,
        None,
    )
    .expect("the node's settings are valid");
    let blocking = profile
        .start_embedded_blocking()
        .expect("the node's own I/O pool opens");
    host.block_on(async {
        let node = Executor::with_blocking_runtime(config, blocking.clone())
            .expect("node executor starts");
        let ambient = Executor::default();
        let (entered, started) = oneshot::channel();
        let (release, released) = oneshot::channel::<()>();
        let occupying = task::spawn(async move {
            ambient
                .run_blocking(
                    ambient.charge_nothing(MemoryClass::Commands),
                    move |_, _| {
                        entered
                            .send(())
                            .expect("the host job signals when it starts");
                        released.blocking_recv()
                    },
                )
                .await
                .expect("the host job completes")
        });
        timeout(Duration::from_secs(10), started)
            .await
            .expect("the host thread starts")
            .expect("the signal arrives");
        let result = timeout(Duration::from_secs(10), async {
            let connector = node.connector_blocking_permit().await;
            connector
                .run(node.charge_nothing(MemoryClass::Commands), |_, _| {
                    "connector"
                })
                .await
                .expect("the connector uses the node's own pool");
            node.run_blocking(node.charge_nothing(MemoryClass::Commands), |_, _| "files")
                .await
                .expect("file work uses the node's own pool")
        })
        .await;
        release.send(()).expect("the host job is still held");
        occupying
            .await
            .expect("the fixture joins its host job")
            .expect("the host job was released");
        assert_eq!(
            result.expect("node I/O completes while the host pool is full"),
            "files"
        );
    });
    blocking.shutdown();
}

#[cfg(feature = "shuttle")]
mod shuttle_checks {
    use std::{future::Future, task::Poll};

    use meticulous::ResultExt as _;
    use nervix_model_harness::shuttle::check_random_and_pct;
    use nervix_primitives::sync::StdArc;

    use super::*;

    #[test]
    fn shuttle_connector_admission_is_fifo_and_withdraws_a_cancelled_waiter() {
        check_random_and_pct(|| {
            shuttle::future::block_on(async {
                let executor = small_executor();
                let held = executor.connector_blocking_permit().await;
                let mut first = Box::pin(executor.connector_blocking_permit());
                let mut cancelled = Box::pin(executor.connector_blocking_permit());
                let mut last = Box::pin(executor.connector_blocking_permit());
                for waiting in [&mut first, &mut cancelled, &mut last] {
                    assert!(
                        std::future::poll_fn(|cx| {
                            Poll::Ready(waiting.as_mut().poll(cx).is_pending())
                        })
                        .await
                    );
                }
                assert_eq!(executor.connector_blocking().waiting, 3);
                drop(cancelled);
                assert_eq!(executor.connector_blocking().waiting, 2);
                let release = nervix_primitives::task::spawn(async move { drop(held) });
                let first = first.await;
                assert!(
                    std::future::poll_fn(|cx| { Poll::Ready(last.as_mut().poll(cx).is_pending()) })
                        .await
                );
                drop(first);
                drop(last.await);
                release
                    .await
                    .expect("the participant gives the permit back");

                // Race the first poll of a fresh waiter with the release on another participant.
                let held = executor.connector_blocking_permit().await;
                let release = nervix_primitives::task::spawn(async move { drop(held) });
                drop(executor.connector_blocking_permit().await);
                release
                    .await
                    .expect("the participant gives the permit back");
                let state = executor.connector_blocking();
                assert_eq!(state.waiting, 0);
                assert_eq!(state.available, 1);
            })
        });
    }

    struct ReservationProbe {
        started: nervix_primitives::sync::oneshot::Receiver<()>,
        release: nervix_primitives::sync::oneshot::Sender<()>,
        task: nervix_primitives::task::JoinHandle<()>,
    }

    fn assert_live_reservations_fit(executor: &Executor) {
        let snapshot = executor.snapshot();
        for (class, budget) in [
            ("management", snapshot.management_memory),
            ("commands", snapshot.commands_memory),
            ("state_read", snapshot.state_read_memory),
            ("state_read_cache", snapshot.state_read_cache_memory),
            ("bulk", snapshot.bulk_memory),
            ("bulk_window", snapshot.bulk_window_memory),
            ("restore_metadata", snapshot.restore_metadata_memory),
            ("credentials", snapshot.credentials_memory),
        ] {
            assert!(
                budget.reserved_bytes <= budget.capacity_bytes,
                "{class} has {} live reservation bytes but capacity is {}",
                budget.reserved_bytes,
                budget.capacity_bytes
            );
        }
        let ceiling = snapshot
            .data
            .limits
            .total()
            .assured("validated limits add up to a byte count");
        assert!(
            snapshot.data.total_bytes <= ceiling.as_u64(),
            "the node's total holds {} bytes past Data and every extra, {ceiling}",
            snapshot.data.total_bytes
        );
    }

    fn assert_every_permit_returned(executor: &Executor) {
        let snapshot = executor.snapshot();
        for (semaphore, permits) in snapshot.semaphores() {
            let semaphore = semaphore.as_str();
            assert_eq!(permits.running, 0, "{semaphore} must get every permit back");
            assert_eq!(
                permits.waiting, 0,
                "{semaphore} must count no job as waiting once each took a permit or gave up"
            );
        }
        let lane = executor.ordered_consensus_io().snapshot();
        assert_eq!(lane.running, 0, "the consensus lane must return its worker");
        assert_eq!(
            lane.waiting, 0,
            "the consensus lane must count no job as waiting once its worker took each one"
        );
        for (class, budget) in [
            ("management", snapshot.management_memory),
            ("commands", snapshot.commands_memory),
            ("state_read", snapshot.state_read_memory),
            ("state_read_cache", snapshot.state_read_cache_memory),
            ("bulk", snapshot.bulk_memory),
            ("bulk_window", snapshot.bulk_window_memory),
            ("restore_metadata", snapshot.restore_metadata_memory),
            ("credentials", snapshot.credentials_memory),
        ] {
            assert_eq!(
                budget.reserved_bytes, 0,
                "{class} must return every memory permit"
            );
        }
        assert_eq!(
            snapshot.data.total_bytes, 0,
            "the node's total must get every grant back"
        );
    }

    async fn announce_after_first_pending<F>(
        future: F,
        pending: nervix_primitives::sync::oneshot::Sender<()>,
    ) -> F::Output
    where
        F: Future,
    {
        let mut future = std::pin::pin!(future);
        std::future::poll_fn(|context| match future.as_mut().poll(context) {
            Poll::Ready(_) => {
                panic!("the worker was expected to remain occupied while this job waited")
            }
            Poll::Pending => Poll::Ready(()),
        })
        .await;
        pending
            .send(())
            .assured("the test waits for the exact admission point before it can finish");
        future.await
    }

    fn saturated_class_invariant() {
        shuttle::future::block_on(async {
            let executor = small_executor();
            let data = executor.data_limits().data.as_u64();
            let full = executor
                .try_reserve(DataKind::Source, data)
                .assured("the untouched node's total starts with all of Data free");
            assert_live_reservations_fit(&executor);

            let mut probes = Vec::new();
            for class in [
                MemoryClass::Management,
                MemoryClass::Commands,
                MemoryClass::StateRead,
                MemoryClass::StateReadCache,
                MemoryClass::Bulk,
            ] {
                let (started, has_started) = nervix_primitives::sync::oneshot::channel();
                let (release, released) = nervix_primitives::sync::oneshot::channel();
                let probe_executor = executor.clone();
                let task = nervix_primitives::task::spawn(async move {
                    let reservation = probe_executor
                        .try_reserve(class, 1024)
                        .assured("a full Data cannot consume a class's permits");
                    assert_live_reservations_fit(&probe_executor);
                    started
                        .send(())
                        .assured("the test holds the receiver until every class is charged");
                    released
                        .await
                        .assured("the test releases every held class before it exits");
                    drop(reservation);
                });
                probes.push(ReservationProbe {
                    started: has_started,
                    release,
                    task,
                });
            }

            for probe in &mut probes {
                nervix_primitives::task::consume_budget().await;
                (&mut probe.started)
                    .await
                    .assured("each independent memory class reports its live reservation");
                assert_live_reservations_fit(&executor);
            }

            let snapshot = executor.snapshot();
            assert_eq!(snapshot.data.total_bytes, data);
            assert_eq!(snapshot.management_memory.reserved_bytes, 1024);
            assert_eq!(snapshot.commands_memory.reserved_bytes, 1024);
            assert_eq!(snapshot.state_read_memory.reserved_bytes, 1024);
            assert_eq!(snapshot.state_read_cache_memory.reserved_bytes, 1024);
            assert_eq!(snapshot.bulk_memory.reserved_bytes, 1024);

            let Err(error) = executor.try_reserve(DataKind::Source, 1) else {
                panic!("a full Data must refuse another byte of new work");
            };
            assert_eq!(
                *error.current_context(),
                AdmissionError::BudgetExhausted {
                    class: "data (source)",
                    requested: 1,
                }
            );
            assert_live_reservations_fit(&executor);

            for probe in probes {
                nervix_primitives::task::consume_budget().await;
                probe
                    .release
                    .send(())
                    .assured("the reservation task remains blocked on its release signal");
                probe
                    .task
                    .await
                    .assured("an independent reservation task does not panic");
                assert_live_reservations_fit(&executor);
            }
            drop(full);
            assert_every_permit_returned(&executor);
        });
    }

    #[test]
    fn shuttle_saturated_class_keeps_live_reservations_within_each_class_capacity() {
        check_random_and_pct(saturated_class_invariant);
    }

    #[test]
    fn shuttle_occupied_connector_leaves_ordinary_blocking_and_consensus_execution_untouched() {
        check_random_and_pct(|| {
            shuttle::future::block_on(super::connector_blocking_isolation());
        });
    }

    fn growing_job_holds_nothing_while_waiting_invariant() {
        shuttle::future::block_on(async {
            let executor = small_executor();
            let capacity = executor.memory(MemoryClass::Bulk).capacity_bytes;
            let first_charge = 4096;
            // The holder leaves exactly one first charge free, and lets go only once the waiter
            // below has its charge.
            let holder = executor
                .try_reserve(
                    MemoryClass::Bulk,
                    capacity
                        .checked_sub(first_charge)
                        .assured("the bulk class is larger than one first charge"),
                )
                .assured("the empty bulk class holds all but one first charge");
            let (started, attempt_started) = nervix_primitives::sync::oneshot::channel();
            let (proceed, attempt_proceeds) =
                nervix_primitives::sync::blocking::mpsc::channel::<()>();
            let mut gate = Some((started, attempt_proceeds));
            let growing = executor.clone();
            let job = nervix_primitives::task::spawn(async move {
                growing
                    .run_growing(
                        crate::CpuForm::Behind(CpuSemaphore::Control),
                        MemoryClass::Bulk,
                        first_charge,
                        vec![7_u8; 64 * 1024],
                        move |input, charge, _cancellation| {
                            // The first attempt holds its charge until a charge is queued behind
                            // it.
                            if let Some((started, proceeds)) = gate.take() {
                                started.send(()).assured(
                                    "the test waits for the first attempt while it holds its \
                                     charge",
                                );
                                proceeds
                                    .recv()
                                    .assured("the test lets the first attempt go on");
                            }
                            write_growing(input, charge)
                        },
                    )
                    .await
            });
            attempt_started
                .await
                .assured("the first attempt runs under the one free charge");
            // This waiter queues for the very charge the first attempt holds. A job that waited for
            // its growth while holding that charge would leave the waiter, and so the holder and the
            // job itself, waiting forever.
            let mut waiting = std::pin::pin!(executor.reserve(MemoryClass::Bulk, first_charge));
            let first_poll =
                std::future::poll_fn(|context| Poll::Ready(waiting.as_mut().poll(context))).await;
            assert!(
                first_poll.is_pending(),
                "the class has no room while the attempt holds its charge"
            );
            proceed
                .send(())
                .assured("the first attempt waits for the test");
            let granted = waiting
                .await
                .assured("the waiter is granted the charge the short attempt gave back");
            assert_live_reservations_fit(&executor);
            drop(holder);
            drop(granted);
            let written = job
                .await
                .assured("the growing job is joined")
                .assured("the growing job runs again once its class has room");
            assert_eq!(written.len(), 64 * 1024);
            drop(written);
            assert_every_permit_returned(&executor);
        });
    }

    #[test]
    fn shuttle_a_growing_job_that_ran_short_waits_for_its_charge_holding_nothing() {
        check_random_and_pct(growing_job_holds_nothing_while_waiting_invariant);
    }

    fn consensus_admission_order_invariant() {
        shuttle::future::block_on(async {
            let executor = small_executor();
            let lane = executor.ordered_consensus_io();
            let order = StdArc::new(nervix_primitives::sync::blocking::Mutex::new(Vec::new()));
            let (release, released) = nervix_primitives::sync::oneshot::channel::<()>();
            let mut held = Some(released);
            let mut submissions = Vec::new();

            for index in 0..8_usize {
                nervix_primitives::task::consume_budget().await;
                let reservation = executor
                    .try_reserve(MemoryClass::Commands, 1024)
                    .assured("the commands class has room for every ordered job");
                let submitted = lane.clone();
                let job_order = StdArc::clone(&order);
                let gate = held.take();
                let (admitted, is_admitted) = nervix_primitives::sync::oneshot::channel();
                submissions.push(nervix_primitives::task::spawn(async move {
                    announce_after_first_pending(
                        submitted.run(reservation, move |_charge, _| {
                            if let Some(gate) = gate {
                                gate.blocking_recv()
                                    .assured("the test releases the first admitted job");
                            }
                            job_order.lock().push(index);
                        }),
                        admitted,
                    )
                    .await
                }));
                is_admitted
                    .await
                    .assured("each job reports after entering consensus admission");

                let submitted_so_far = index
                    .checked_add(1)
                    .assured("the test submits a fixed eight jobs");
                let snapshot = lane.snapshot();
                assert_eq!(
                    snapshot.admitted,
                    u64::try_from(submitted_so_far).assured("eight jobs fit in u64")
                );
                assert_eq!(snapshot.waiting, index);
                assert_live_reservations_fit(&executor);
            }

            let waiting_snapshot = lane.snapshot();
            assert_eq!(waiting_snapshot.running, 1);
            assert_eq!(waiting_snapshot.waiting, 7);
            release
                .send(())
                .assured("the first consensus job remains held while its followers wait");

            for submission in submissions {
                nervix_primitives::task::consume_budget().await;
                submission
                    .await
                    .assured("every consensus submission is joined")
                    .assured("every admitted consensus job runs");
            }

            assert_eq!(*order.lock(), (0..8_usize).collect::<Vec<_>>());
            assert_every_permit_returned(&executor);
        });
    }

    #[test]
    fn shuttle_consensus_storage_preserves_admission_order_and_returns_every_permit() {
        check_random_and_pct(consensus_admission_order_invariant);
    }

    #[test]
    fn shuttle_submission_racing_worker_exit_never_strands_an_admitted_job() {
        check_random_and_pct(|| {
            shuttle::future::block_on(async {
                let executor = small_executor();
                let lane = executor.ordered_consensus_io();
                let mut submissions = Vec::new();
                for value in 0..3 {
                    nervix_primitives::task::consume_budget().await;
                    let submitted = lane.clone();
                    let charge = executor
                        .try_reserve(MemoryClass::Management, 1)
                        .assured("three bytes fit in the management budget");
                    submissions.push(nervix_primitives::task::spawn(async move {
                        submitted.run(charge, move |_, _| value).await
                    }));
                }
                for (value, submission) in submissions.into_iter().enumerate() {
                    nervix_primitives::task::consume_budget().await;
                    assert_eq!(
                        submission
                            .await
                            .assured("the submitter completes")
                            .assured("an admitted job is never stranded"),
                        value
                    );
                }
                assert_eq!(lane.snapshot().completed, 3);
                assert_every_permit_returned(&executor);
            });
        });
    }
}

#[nervix_primitives::test]
async fn an_incremental_writer_fails_at_its_budget_boundary() {
    let executor = small_executor();
    let capacity = executor.snapshot().bulk_memory.capacity_bytes;
    let reservation = executor
        .try_reserve(MemoryClass::Bulk, 64 * 1024)
        .expect("the bulk class is empty");
    let mut buffer = BudgetedBuffer::new(reservation);
    let chunk = vec![7_u8; 64 * 1024];
    let mut written = 0_u64;
    let error = loop {
        match buffer.write_all(&chunk) {
            Ok(()) => {
                written += 64 * 1024;
                assert!(
                    written <= capacity,
                    "the writer grew past the whole bulk class"
                );
            }
            Err(error) => break error,
        }
    };
    assert_eq!(
        u64::try_from(buffer.len()).expect("the written length fits"),
        written
    );
    assert!(
        written < capacity + 64 * 1024,
        "the writer stopped at its budget"
    );
    assert!(
        error
            .to_string()
            .contains(&executor.limits().relay_encoded_bytes.as_u64().to_string())
            || error.to_string().contains(&capacity.to_string()),
        "the failure names the boundary the writer stopped at: {error}"
    );
}

#[nervix_primitives::test]
async fn a_budgeted_buffer_returns_its_bytes_with_the_charge_that_backs_them() {
    let executor = small_executor();
    let reservation = executor
        .try_reserve(MemoryClass::Commands, 4096)
        .expect("the commands class is empty");
    let mut buffer = BudgetedBuffer::new(reservation);
    buffer.write_all(b"nervix").expect("a small write fits");
    let (bytes, reservation) = buffer.into_parts();
    assert_eq!(bytes, b"nervix");
    assert_eq!(
        executor.snapshot().commands_memory.reserved_bytes,
        6,
        "taking the buffer apart narrows the charge to what it holds"
    );
    assert_eq!(
        bytes.capacity(),
        bytes.len(),
        "and narrows the allocation with it, so the charge still measures the memory"
    );
    drop(reservation);
    assert_eq!(executor.snapshot().commands_memory.reserved_bytes, 0);
}

#[nervix_primitives::test]
async fn an_operation_limit_stops_a_writer_before_its_class_does() {
    let executor = small_executor();
    let reservation = executor
        .try_reserve(DataKind::Completion, 64 * 1024)
        .expect("the node's total is empty");
    let mut buffer = crate::BudgetedBuffer::with_limit(reservation, 100 * 1024);
    let chunk = vec![3_u8; 64 * 1024];
    buffer.write_all(&chunk).expect("the first chunk fits");
    assert_eq!(
        buffer.limit_exceeded(),
        None,
        "a writer within its limit has nothing to report"
    );
    let error = buffer
        .write_all(&chunk)
        .expect_err("the second chunk crosses the operation limit");
    assert_eq!(
        buffer.len(),
        64 * 1024,
        "the writer kept only what it wrote"
    );
    assert!(
        error.to_string().contains("102400"),
        "the failure names the operation limit: {error}"
    );
    assert_eq!(
        buffer.limit_exceeded(),
        Some(BufferLimitExceeded {
            limit: 100 * 1024,
            required: 128 * 1024,
        }),
        "a serializer that drops its writer's error leaves the cause on the buffer"
    );
    assert_eq!(
        buffer.shortfall(),
        None,
        "no larger charge would let the write through"
    );
    assert!(
        executor.snapshot().data.total_bytes < 100 * 1024,
        "the writer never charged past the operation limit"
    );
}

/// A reader that must answer that its class is full, rather than wait for room, tells a class
/// without free room from a buffer at its operation's limit, and keeps nothing it was refused.
#[nervix_primitives::test]
async fn a_typed_append_tells_a_full_class_from_an_operation_limit() {
    let executor = small_executor();
    let reservation = executor
        .try_reserve(DataKind::Completion, 4096)
        .expect("the node's total is empty");
    let mut buffer = BudgetedBuffer::with_limit(reservation, 100 * 1024);
    buffer
        .try_extend_from_slice(&[5_u8; 4096])
        .expect("the first chunk fits its charge");
    let limits = executor.data_limits();
    let room = limits
        .data
        .as_u64()
        .checked_add(limits.completion_extra.as_u64())
        .and_then(|ceiling| ceiling.checked_sub(executor.data_memory().total_bytes))
        .expect("the total holds less than Data and the completion extra");
    let occupied = executor
        .try_reserve(DataKind::Completion, room)
        .expect("the rest of Data and the completion extra is free");

    let refusal = buffer
        .try_extend_from_slice(&[5_u8; 4096])
        .expect_err("a full class backs no growth");
    assert_eq!(refusal.current_context(), &BufferGrowthError::NotCharged);
    assert!(
        matches!(
            refusal.downcast_ref::<AdmissionError>(),
            Some(AdmissionError::BudgetExhausted { .. })
        ),
        "the class's own refusal is the cause: {refusal:?}"
    );
    assert_eq!(buffer.len(), 4096, "a refused append keeps nothing");
    let error = buffer
        .write_all(&[5_u8; 4096])
        .expect_err("a full class backs no growth through io::Write either");
    assert!(
        error.to_string().contains("has no room for another"),
        "an io::Write writer reports the class's own refusal: {error}"
    );
    assert_eq!(buffer.len(), 4096, "a refused write keeps nothing");
    assert_eq!(
        buffer.limit_exceeded(),
        None,
        "a full class is not the operation's limit"
    );

    drop(occupied);
    buffer
        .try_extend_from_slice(&[5_u8; 4096])
        .expect("the class backs the growth once it has room");
    let refusal = buffer
        .try_extend_from_slice(&[5_u8; 100 * 1024])
        .expect_err("the operation limit stops the buffer");
    assert_eq!(
        refusal.current_context(),
        &BufferGrowthError::LimitExceeded(BufferLimitExceeded {
            limit: 100 * 1024,
            required: 108 * 1024,
        })
    );
    assert_eq!(buffer.len(), 8192, "a refused append keeps nothing");
}

/// A long value is copied one cooperative unit at a time. The copy hands the worker back after each
/// unit, so the other tasks of that worker run before the next one. A unit beyond the operation's
/// limit ends the copy, and the units before it stay.
#[nervix_primitives::test]
async fn a_long_value_is_copied_in_units_and_the_worker_is_free_between_them() {
    let executor = small_executor();
    let unit = usize::try_from(COOPERATIVE_UNIT_BYTES).expect("one unit is addressable");
    let length = unit * 2 + 1;
    let mut value = Vec::with_capacity(length);
    for place in 0..length {
        value.push(u8::try_from(place % 251).expect("a remainder of 251 fits a byte"));
    }
    let reservation = executor
        .try_reserve(DataKind::Completion, 4096)
        .expect("the node's total is empty");
    let limit = COOPERATIVE_UNIT_BYTES * 4;
    let mut buffer = BudgetedBuffer::with_limit(reservation, limit);

    let mut turns = 0;
    {
        let mut copying = std::pin::pin!(buffer.extend_in_units(&value));
        std::future::poll_fn(|context| {
            turns += 1;
            copying.as_mut().poll(context)
        })
        .await
        .expect("the node's total backs the whole value");
    }
    assert_eq!(
        turns, 4,
        "three units, and a free worker after each of them"
    );
    assert_eq!(buffer.len(), length);

    let refusal = buffer
        .extend_in_units(&value)
        .await
        .expect_err("the second unit of another copy crosses the operation limit");
    let required = COOPERATIVE_UNIT_BYTES * 4 + 1;
    assert_eq!(
        refusal.current_context(),
        &BufferGrowthError::LimitExceeded(BufferLimitExceeded { limit, required })
    );
    let (bytes, _charge) = buffer.into_parts();
    assert_eq!(bytes, [&value[..], &value[..unit]].concat());
}

/// A writer that reserves room to grow into must not keep that room once it is done. A frame the
/// size of a heartbeat holds its own bytes, not the granule its writer started with.
#[nervix_primitives::test]
async fn freezing_a_buffer_returns_the_room_the_writer_did_not_use() {
    let executor = small_executor();
    let reservation = executor
        .try_reserve(MemoryClass::Management, 4096)
        .expect("the management class is empty");
    let mut buffer = BudgetedBuffer::with_limit(reservation, 64 * 1024);
    buffer
        .write_all(&[7_u8; 5])
        .expect("a heartbeat-sized write fits");
    assert_eq!(executor.snapshot().management_memory.reserved_bytes, 4096);

    let frozen = crate::ChargedBytes::from_buffer(buffer);

    assert_eq!(frozen.len(), 5);
    assert_eq!(
        executor.snapshot().management_memory.reserved_bytes,
        5,
        "the charge narrows to the bytes the writer actually produced"
    );
    drop(frozen);
    assert_eq!(executor.snapshot().management_memory.reserved_bytes, 0);
}

/// Shrinking is what keeps a class usable under churn: a thousand small frames must not exhaust a
/// budget sized for the operations it actually has to hold.
#[nervix_primitives::test]
async fn many_small_frames_do_not_exhaust_the_class_that_backs_them() {
    let executor = small_executor();
    let capacity = executor.snapshot().management_memory.capacity_bytes;
    let mut frozen = Vec::new();
    for _ in 0..2048 {
        let reservation = executor
            .try_reserve(MemoryClass::Management, 4096)
            .expect("a small frame is always admitted while the class holds its own size");
        let mut buffer = BudgetedBuffer::with_limit(reservation, 64 * 1024);
        buffer.write_all(&[1_u8; 50]).expect("a small write fits");
        frozen.push(crate::ChargedBytes::from_buffer(buffer));
    }
    let reserved = executor.snapshot().management_memory.reserved_bytes;
    assert_eq!(reserved, 2048 * 50);
    assert!(
        reserved < capacity / 4,
        "two thousand small frames leave the class with room for the work that must not be blocked"
    );
    executor
        .try_reserve(MemoryClass::Management, 4096)
        .expect("a connection handshake still gets its reservation");
}

#[nervix_primitives::test]
async fn bulk_read_batches_leave_admission_for_two_live_buffers() {
    let tuned = ExecutionConfig {
        budgets: MemoryBudgets {
            bulk: ByteUnit::Mebibyte(8),
            ..MemoryBudgets::default()
        },
        limits: OperationLimits {
            bulk_chunk_bytes: ByteUnit::Mebibyte(4),
            snapshot_section_bytes: ByteUnit::Mebibyte(1),
            ..OperationLimits::default()
        },
        ..ExecutionConfig::default()
    };
    let mut odd = tuned;
    odd.budgets.bulk = ByteUnit::Byte(ByteUnit::Mebibyte(8).as_u64() - 1);
    for (config, expected) in [
        (ExecutionConfig::default(), ByteUnit::Mebibyte(1).as_u64()),
        (tuned, ByteUnit::Mebibyte(4).as_u64()),
        (odd, ByteUnit::Mebibyte(4).as_u64() - 1),
    ] {
        let executor = Executor::new(config).expect("the complete tuned configuration is valid");
        let bytes = executor.bulk_read_batch_bytes(NonZeroU32::new(16).expect("positive quanta"));
        assert_eq!(bytes, expected);
        let first = executor
            .try_reserve(MemoryClass::Bulk, bytes)
            .expect("the first actual read buffer fits");
        let second = executor
            .try_reserve(MemoryClass::Bulk, bytes)
            .expect("the next read can coexist with the preceding transport buffer");
        assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 2 * bytes);
        drop((first, second));
        assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
    }
}
