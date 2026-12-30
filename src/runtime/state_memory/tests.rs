//! Allocation and owner-lifetime tests for state memory on a single server.

use std::{num::NonZeroU64, time::Duration};

use arrow_array::{ArrayRef, RecordBatch, UInt8Array};
use meticulous::ResultExt as _;
use nervix_models::{DomainName, ModelKind, ModelName, SchemaFingerprint, Timestamp, Unit};
use nervix_primitives::{publication::ArcSwapOption, sync::Arc};

use super::*;
use crate::{
    runtime::{
        BranchKey, CorrelationKeyValue, CorrelatorBranchState, CorrelatorPendingMessage,
        CorrelatorSide, HeldRowsView, RelayMessage, ReorderKeyPart, ReplicatedWindowProcessorState,
        Runtime, RuntimeState, RuntimeStatePlacement, WindowAccumulatorPlan, WindowAdmission,
        WindowArgumentColumns, WindowCopy, WindowProcessorState, window_state::WindowSavePace,
    },
    runtime_ack::AckSet,
    runtime_schema::{HeldArrowPool, RuntimeRecordMetadata, RuntimeRow, RuntimeValue},
};

const INPUT_BYTES: usize = 8 * 1024 * 1024;

fn name(raw: &str) -> ModelName {
    ModelName::parse(raw).assured("a fixture name is valid")
}

fn branch(raw: &str) -> Option<BranchKey> {
    let field = nervix_models::FieldName::parse("tenant").assured("a fixture field is valid");
    Some(
        BranchKey::from_fields([(field, RuntimeValue::String(raw.to_owned()))])
            .assured("the fixture branch is valid"),
    )
}

fn at(nanos: i64) -> Timestamp {
    Timestamp::from_unix_nanos(nanos)
}

fn row(batch: &Arc<RuntimeRecordBatch>, index: usize) -> RuntimeRow {
    RuntimeRow::new(
        batch.clone(),
        index,
        RuntimeRecordMetadata::from_ingested_at_watermarks(at(0), at(0)),
    )
    .assured("the fixture row belongs to the batch")
}

fn input(executor: &Executor) -> Arc<RuntimeRecordBatch> {
    let column: ArrayRef = StdArc::new(UInt8Array::from(vec![3; INPUT_BYTES]));
    let input =
        RecordBatch::try_from_iter([("value", column)]).assured("the fixture has one column");
    let carrier = RuntimeRecordBatch::from_record_batch(input.schema(), input)
        .assured("the fixture uses the input schema");
    carrier.claim(&HeldArrowPool::of(executor));
    Arc::new(carrier)
}

fn publish_window(owner: &ReplicatedWindowProcessorState, state: &WindowProcessorState) {
    owner
        .replace_state(state, WindowCopy::Final, WindowSavePace::Interval)
        .assured("a bounded fixture window publishes");
}

fn observe_waiting(
    publication: &ArcSwapOption<HeldRowsView>,
    correlator: &mut CorrelatorBranchState,
) {
    publication.store(Some(StdArc::new(HeldRowsView::correlator(
        correlator,
        None,
        Duration::from_nanos(1),
    ))));
}

/// Interleaved branches and different row views all pin the same 8 MiB Arrow allocation. A
/// private allocation contributes extra bytes, so subtract the private guards when checking
/// the physical backing.
fn assert_sample(
    runtime: &Runtime,
    window: &DomainNodeRef,
    correlator: &DomainNodeRef,
    window_bytes: u64,
    correlator_bytes: u64,
    physical_backing: u64,
) {
    let memory = runtime.executor().held_memory();
    let private = memory
        .report()
        .bytes_of(HeldMemoryHolder::State)
        .assured("the report contains the state holder");
    let state = runtime.inner.state_memory.read();
    let total = state.report(memory);
    let graphs = state.into_graph_nodes();
    assert_eq!(graphs[window].shared_input_bytes, window_bytes);
    assert_eq!(graphs[correlator].shared_input_bytes, correlator_bytes);
    assert_eq!(total.total_bytes, private + physical_backing);
    assert_eq!(
        total.bytes_of(HeldMemoryHolder::State),
        Some(private + physical_backing)
    );
}

#[test]
fn resident_state_counts_a_shared_backing_until_its_last_owner_or_snapshot_releases_it() {
    for keep_snapshot in [false, true] {
        let runtime = Runtime::new();
        let domain = DomainName::parse("measure").assured("a fixture domain is valid");
        let window_node =
            DomainNodeRef::node_in(domain.clone(), ModelKind::WindowProcessor, name("recent"));
        let correlator_node =
            DomainNodeRef::node_in(domain.clone(), ModelKind::Correlator, name("paired"));
        // What a window counts against a limit is shown only where its statement sets one.
        let limit = NonZeroU64::new(1 << 40).assured("a fixture limit is above zero");
        let plan = WindowAccumulatorPlan::new([], None, Some(limit));
        let state_line = line(runtime.executor());
        let mut windows = ["east", "west"].map(|tenant| {
            let key = branch(tenant);
            let owner = ReplicatedWindowProcessorState::counted(
                RuntimeStatePlacement {
                    checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
                    domain: domain.clone(),
                    state: RuntimeState::WindowProcessor {
                        schema: SchemaFingerprint::from_digest([3; 32]),
                    },
                    kind: window_node.kind(),
                    identifier: window_node.identifier().clone(),
                    unit: Unit::SINGLE,
                    branch_key: key.clone(),
                },
                None,
                &runtime,
            );
            (
                key,
                owner,
                WindowProcessorState::new(&plan, 1).account(Some(&state_line)),
            )
        });
        let publisher = StdArc::new(ArcSwapOption::empty());
        let read = publisher.clone();
        let _correlator = runtime
            .unit_state_observations(DomainNodeUnitRef::single(correlator_node.clone()))
            .observe(StateReading::Waiting, move |memory| {
                let view: Option<StdArc<HeldRowsView>> = read.load_full();
                if let Some(view) = view {
                    view.measure_memory(memory);
                }
            });
        let carrier = input(runtime.executor());
        let arguments = Arc::new(
            WindowArgumentColumns::new(&plan, Vec::new(), INPUT_BYTES)
                .assured("the window has no planned arguments"),
        );
        let mut waiting = CorrelatorBranchState::default();
        for (index, (key, owner, state)) in windows.iter_mut().enumerate() {
            state.admit(
                &arguments,
                vec![WindowAdmission {
                    message: RelayMessage {
                        key: key.clone(),
                        record: row(&carrier, index),
                        acks: AckSet::empty(),
                    },
                    row: index,
                }],
            );
            publish_window(owner, state);
            let side = if index == 0 {
                CorrelatorSide::Left
            } else {
                CorrelatorSide::Right
            };
            waiting.wait_on(
                side,
                CorrelationKeyValue::new(vec![ReorderKeyPart::UInt64(
                    u64::try_from(index).assured("a fixture index fits u64"),
                )]),
                CorrelatorPendingMessage::arriving(
                    at(0),
                    RelayMessage {
                        key: key.clone(),
                        record: row(&carrier, index + 2),
                        acks: AckSet::empty(),
                    },
                    waiting.side_inputs(ahash::HashMap::default()),
                ),
            );
        }
        drop(carrier);
        observe_waiting(&publisher, &mut waiting);
        let bytes: u64 = INPUT_BYTES.arch_into();
        assert_sample(
            &runtime,
            &window_node,
            &correlator_node,
            bytes,
            bytes,
            bytes,
        );
        let window_unit = NodeUnitRef::new(window_node.node.clone(), Unit::SINGLE);
        let window_state = || {
            let state = runtime.inner.state_memory.read();
            *state
                .of_domain(&domain)
                .and_then(|units| units.get(&window_unit))
                .assured("the windows are registered")
        };
        assert_eq!(window_state().columns().shared_input_bytes, bytes);
        let copies = window_state().copies();
        assert_eq!(copies.copies, 2, "each branch keeps a window of its own");
        assert!(copies.fullest_bytes >= bytes, "{copies:?}");
        assert!(
            copies.bytes >= 2 * bytes,
            "each window holds the whole input: {copies:?}"
        );
        let snapshot = keep_snapshot.then(|| windows[0].1.generations.load());

        // Clear the window first. The correlator still shows the full backing after both branches
        // of the window release it, even when the buffer has no other live owner.
        for (_, owner, state) in &mut windows {
            drop(state.retract_oldest(1, at(1)));
            publish_window(owner, state);
        }
        assert_sample(&runtime, &window_node, &correlator_node, 0, bytes, bytes);
        // What a save still reads counts for the window that made the copy, beside its state.
        let retained = if keep_snapshot { bytes } else { 0 };
        assert_eq!(window_state().columns().shared_input_bytes, retained);
        assert!(window_state().copies().fullest_bytes < bytes);

        drop(waiting.take_timed_out(Duration::from_nanos(1), at(1)));
        observe_waiting(&publisher, &mut waiting);
        assert_sample(&runtime, &window_node, &correlator_node, 0, 0, retained);
        drop(snapshot);
        assert_sample(&runtime, &window_node, &correlator_node, 0, 0, 0);
        drop(windows);
        assert_eq!(runtime.held_memory_report().total_bytes, 0);
    }
}

/// Two partitions of a graph node on one server can keep rows of the same batch. A save of one of
/// them can hold rows the partition still keeps beside rows it let go.
#[test]
fn an_allocation_counts_once_for_each_unit_for_its_graph_node_and_for_the_server() {
    let runtime = Runtime::new();
    let domain = DomainName::parse("measure").assured("a fixture domain is valid");
    let window = DomainNodeRef::node_in(domain.clone(), ModelKind::WindowProcessor, name("recent"));
    let relay = DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, name("incoming"));
    let [together, let_go] = [(); 2].map(|()| input(runtime.executor()));
    let observed = |node: &DomainNodeRef, unit, reading, private_bytes, batches: &[&Arc<_>]| {
        let batches: Vec<_> = batches.iter().copied().cloned().collect();
        runtime
            .unit_state_observations(DomainNodeUnitRef::new(node.clone(), unit))
            .observe(reading, move |memory: &mut StateMemoryMeasure| {
                memory.add_private(private_bytes);
                for batch in &batches {
                    memory.include_input(batch);
                }
            })
    };
    let partitions = [0, 1].map(Unit::partition);
    let _observed = [
        observed(&window, partitions[0], StateReading::Kept, 5, &[&together]),
        observed(&window, partitions[1], StateReading::Kept, 7, &[&together]),
        observed(
            &window,
            partitions[1],
            StateReading::Captured,
            0,
            &[&together, &let_go],
        ),
        observed(&relay, Unit::SINGLE, StateReading::Kept, 0, &[&together]),
    ];

    let bytes: u64 = INPUT_BYTES.arch_into();
    let state = runtime.inner.state_memory.read();
    let units = state.of_domain(&domain).assured("the units are registered");
    let shown = |node: &DomainNodeRef, unit| {
        units[&NodeUnitRef::new(node.node.clone(), unit)]
            .columns()
            .shared_input_bytes
    };
    assert_eq!(shown(&window, partitions[0]), bytes);
    assert_eq!(shown(&window, partitions[1]), 2 * bytes);
    assert_eq!(shown(&relay, Unit::SINGLE), bytes);
    let held = state.report(runtime.executor().held_memory());
    assert_eq!(held.bytes_of(HeldMemoryHolder::State), Some(2 * bytes));
    let kept = |private_bytes| ResidentStateMemory {
        private_bytes,
        shared_input_bytes: bytes,
    };
    assert_eq!(
        state.into_graph_nodes(),
        BTreeMap::from([(window, kept(5 + 7)), (relay, kept(0))])
    );
}

/// A save can outlast the state it copied, by when the graph node may be gone.
#[test]
fn a_copy_alone_is_held_without_showing_state_of_its_graph_node() {
    let runtime = Runtime::new();
    let domain = DomainName::parse("measure").assured("a fixture domain is valid");
    let window = DomainNodeRef::node_in(domain.clone(), ModelKind::WindowProcessor, name("recent"));
    let unit = NodeUnitRef::new(window.node.clone(), Unit::SINGLE);
    let observations = runtime.unit_state_observations(DomainNodeUnitRef::single(window.clone()));
    let carrier = input(runtime.executor());
    let [kept, copied] = [carrier.clone(), carrier];
    let state = observations.observe(StateReading::Kept, move |memory| {
        memory.include_input(&kept)
    });
    let copy = observations.observe(StateReading::Captured, move |memory| {
        memory.include_input(&copied)
    });
    let bytes: u64 = INPUT_BYTES.arch_into();
    let backing = ResidentStateMemory {
        private_bytes: 0,
        shared_input_bytes: bytes,
    };

    let both = runtime.inner.state_memory.read();
    assert_eq!(
        both.into_graph_nodes(),
        BTreeMap::from([(window.clone(), backing)])
    );
    drop(state);
    let copy_alone = runtime.inner.state_memory.read();
    let units = copy_alone
        .of_domain(&domain)
        .assured("the copy is registered");
    assert!(units[&unit].keeps_columns());
    assert_eq!(units[&unit].columns(), backing);
    assert_eq!(units[&unit].copies(), StateCopies::default());
    assert_eq!(copy_alone.into_graph_nodes(), BTreeMap::new());
    drop(copy);
    assert!(
        runtime
            .inner
            .state_memory
            .read()
            .of_domain(&domain)
            .is_none()
    );
}

#[test]
fn correlator_side_inputs_stay_charged_once_while_rows_from_the_batch_wait() {
    let runtime = Runtime::new();
    let executor = runtime.executor();
    let line = line(executor);
    let mut waiting = CorrelatorBranchState::counted(&line);
    let values =
        ahash::HashMap::from_iter([("profile".to_owned(), RuntimeValue::String("x".repeat(4096)))]);
    let inputs = waiting.side_inputs(values);
    let side_input_bytes = runtime.held_memory_report().total_bytes;
    assert!(side_input_bytes >= 4096);
    let carrier = input(executor);
    let pending = |index, timestamp| {
        CorrelatorPendingMessage::arriving(
            timestamp,
            RelayMessage {
                key: None,
                record: row(&carrier, index),
                acks: AckSet::empty(),
            },
            inputs.clone(),
        )
    };
    let key = || CorrelationKeyValue::new(vec![ReorderKeyPart::Utf8("order".to_owned())]);
    waiting.wait_on(CorrelatorSide::Left, key(), pending(0, at(0)));
    let one = waiting.retained_side_input_bytes();
    waiting.wait_on(CorrelatorSide::Left, key(), pending(1, at(1)));
    let two = waiting.retained_side_input_bytes();
    assert_eq!(one, side_input_bytes);
    assert_eq!(two, side_input_bytes);
    drop(inputs);

    drop(waiting.take_timed_out(Duration::from_nanos(2), at(2)));
    assert_eq!(waiting.retained_side_input_bytes(), side_input_bytes);
    drop(waiting.take_timed_out(Duration::from_nanos(2), at(3)));
    assert_eq!(waiting.retained_side_input_bytes(), 0);
    let backing: u64 = INPUT_BYTES.arch_into();
    assert!(runtime.held_memory_report().total_bytes < backing + side_input_bytes);
    drop(waiting);
    drop(carrier);
    assert_eq!(runtime.held_memory_report().total_bytes, 0);
}

#[test]
fn deduplicator_key_and_index_memory_follows_both_branches_and_held_publications() {
    use crate::runtime::{DeduplicatorKey, ReorderKeyPart, ReplicatedDeduplicatorState};

    let runtime = Runtime::new();
    let domain = DomainName::parse("measure").assured("a fixture domain is valid");
    let node = DomainNodeRef::node_in(domain.clone(), ModelKind::Deduplicator, name("seen"));
    let mut branches = ["east", "west"].map(|tenant| {
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain.clone(),
            state: RuntimeState::Deduplicator {
                schema: SchemaFingerprint::from_digest([2; 32]),
            },
            kind: node.kind(),
            identifier: node.identifier().clone(),
            unit: Unit::SINGLE,
            branch_key: branch(tenant),
        };
        let state = Arc::new(
            ReplicatedDeduplicatorState::counted(placement, None, &runtime)
                .assured("the fixture starts with an empty keyspace"),
        );
        let keys = ReplicatedDeduplicatorState::keyspace(&state, 1);
        (state, keys)
    });
    let horizon = Duration::from_nanos(10);
    let resident = || runtime.inner.state_memory.read().into_graph_nodes()[&node].private_bytes;
    let total = || runtime.held_memory_report().total_bytes;
    for turn in 0..2 {
        for (_, keys) in &mut branches {
            let text = format!("{turn}-{}", "x".repeat(1024));
            assert!(keys.reserve_new_key(
                DeduplicatorKey::new(vec![ReorderKeyPart::Utf8(text)]),
                at(turn),
                horizon
            ));
            keys.publish();
        }
        assert!(
            resident()
                >= 2 * u64::try_from(turn + 1).expect("the fixture turn is nonnegative") * 1024
        );
    }
    let before = resident();
    let snapshot = branches[0].0.generations.load();
    for (_, keys) in &mut branches {
        assert!(keys.reserve_new_key(
            DeduplicatorKey::new(vec![ReorderKeyPart::Int64(1)]),
            at(20),
            horizon
        ));
        keys.publish();
    }
    assert!(resident() < before, "expiry releases the live keys");
    let with_snapshot = total();
    drop(snapshot);
    assert!(
        total() < with_snapshot,
        "the copied keys live until the old publication leaves"
    );
    drop(branches);
    assert_eq!(total(), 0);
}

#[test]
fn projected_arguments_keep_the_input_backing_and_computed_arguments_own_their_buffer() {
    let executor = Executor::default();
    let input = input(&executor);
    let projected = input.batch().column(0).slice(0, 1);
    let computed: ArrayRef = StdArc::new(UInt8Array::from(vec![7_u8]));
    let arguments = RecordBatch::try_from_iter([("projected", projected), ("computed", computed)])
        .assured("the arguments each have one row");
    let arguments = RuntimeRecordBatch::from_record_batch(arguments.schema(), arguments)
        .assured("the runtime arguments have their declared schema");

    let mut shared = ArrowBackings::default();
    let mut evaluated = ArrowBackings::default();
    shared.include_batch(input.batch());
    evaluated.include_batch(arguments.batch());
    evaluated.claim_outside(&shared, &HeldArrowPool::of(&executor));
    let mut columns = StateColumns::default();
    columns.include_input(&input);
    columns.include_argument_batch(&arguments);
    let mut measured = StateMemoryMeasure::default();
    measured.include_measured(Arc::new(columns));
    let shared = slots::<u8>(INPUT_BYTES);
    assert_eq!(
        measured.report(),
        ResidentStateMemory {
            private_bytes: 1,
            shared_input_bytes: shared,
        }
    );
    assert_eq!(executor.held_memory().report().total_bytes, shared + 1);
}
