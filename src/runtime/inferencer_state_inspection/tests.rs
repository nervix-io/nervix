//! Layer: test harness.
//! Owns: complete state-record page values, current typed schemas, paging and byte-refusal
//! oracles.
//! Depends on: the production native restore and page owners under ordinary bulk admission.
//! Must not know: graph scheduling, session rendering or a copied inspection algorithm.

use std::{borrow::Cow, num::NonZeroU32};

use arrow_array::{Array as _, FixedSizeListArray, Float32Array, StringArray};
use nervix_execution::{ADMISSION_TOKEN_BYTES, Executor};
use nervix_models::{
    InferencerStateInitial, InferencerTensorDimension, InferencerTensorElementType,
    InferencerTensorRepresentation, InferencerTensorSchema, SchemaField,
};

use super::*;
use crate::{
    inferencer_state_snapshot::{BranchSnapshot, Snapshot, TensorSnapshot},
    runtime::{PersistedRuntimeStateEntry, RuntimeState, RuntimeStatePlacement, named},
    runtime_schema::RuntimeValue,
};

fn plan(entries: usize) -> InferencerStatePlan {
    let mut bindings = Vec::new();
    for index in 0..entries {
        bindings.push(InferencerStatePortPlan {
            field: nervix_models::FieldName::parse(&format!("field_{index}"))
                .assured("a fixture field name"),
            sensitive: false,
            input: format!("input_{index}"),
            output: format!("output_{index}"),
            elements: 2,
            schema: InferencerTensorSchema {
                representation: InferencerTensorRepresentation::Dense,
                element_type: InferencerTensorElementType::F32,
                dimensions: vec![InferencerTensorDimension::Fixed(
                    NonZeroU32::new(2).assured("fixture axis is positive"),
                )],
            },
            initial: InferencerStateInitial::Zeros,
        });
    }
    InferencerStatePlan {
        bindings,
        bytes_per_branch: u64::try_from(entries)
            .assured("fixture count fits u64")
            .checked_mul(8)
            .assured("fixture states are small"),
    }
}

async fn branch(
    executor: &Executor,
    plan: &InferencerStatePlan,
    tenant: &str,
    bits: [u32; 2],
) -> RetainedBranch {
    let key = BranchKey::from_fields([(named("tenant"), RuntimeValue::String(tenant.to_owned()))])
        .assured("one current branch field");
    let snapshot_bytes = plan.snapshot_bytes().assured("bounded fixture footprint");
    let memory = executor
        .try_reserve(
            MemoryClass::Bulk,
            snapshot_bytes
                .checked_mul(4)
                .assured("small fixture charge"),
        )
        .assured("fixture admission");
    let entries = plan.bindings.len();
    let (snapshot, memory) = executor
        .run(
            nervix_execution::CpuForm::Inline,
            memory,
            move |memory, cancellation| {
                let mut tensors = Vec::new();
                for _ in 0..entries {
                    tensors.push(TensorSnapshot {
                        shape: vec![2],
                        values: Cow::Owned(bits.map(f32::from_bits).to_vec()),
                    });
                }
                let payload = Snapshot {
                    revision: 42,
                    branch: Some(BranchSnapshot {
                        incarnation: 17,
                        tensors,
                    }),
                }
                .encode(snapshot_bytes, cancellation)
                .assured("current fixture encodes");
                (
                    PersistedRuntimeStateEntry {
                        lineage: nervix_models::CheckpointLineage::new(0),
                        lsm: 42,
                        payload,
                    },
                    memory,
                )
            },
        )
        .await
        .assured("bounded fixture encoding");
    let state = ReplicatedInferencerState::new(
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: named("inference"),
            kind: ModelKind::Inferencer,
            identifier: named("running"),
            unit: Unit::SINGLE,
            branch_key: Some(key.clone()),
            state: RuntimeState::Inferencer {
                schema: nervix_models::SchemaFingerprint::from_digest([3; 32]),
                model: nervix_models::InferencerModelFingerprint::from_digest([5; 32]),
            },
        },
        Some((snapshot, memory)),
        plan,
        executor,
    )
    .await
    .assured("the production owner restores current native tensors");
    retained(key, &state)
}

/// The fixture `state` of branch `key` as a page retains it: confirmed by both of its replicas.
fn retained(key: BranchKey, state: &ReplicatedInferencerState) -> RetainedBranch {
    let generation = state.generations.load();
    RetainedBranch {
        branch: CapturedBranch {
            key: Some(key),
            registration: [7; 16],
            revision: generation.revision,
            persisted: 42,
            confirmed: 2,
            replicas: 2,
        },
        generation,
    }
}

async fn read(
    executor: &Executor,
    branches: &[RetainedBranch],
    plan: &InferencerStatePlan,
    after: Option<(Option<BranchKeyFingerprint>, u64)>,
    rows: usize,
    bytes: u64,
) -> ReadResult<ProcessorStatePage> {
    read_for(
        executor,
        branches,
        plan,
        after,
        rows,
        bytes,
        crate::runtime::PageReply::Local,
    )
    .await
}

/// One page, as [`read`] reads it, for the reader `reply` names. Its second pass retains the
/// fixtures' publications of the branches it returns tensors from.
async fn read_for(
    executor: &Executor,
    branches: &[RetainedBranch],
    plan: &InferencerStatePlan,
    after: Option<(Option<BranchKeyFingerprint>, u64)>,
    rows: usize,
    bytes: u64,
    reply: crate::runtime::PageReply,
) -> ReadResult<ProcessorStatePage> {
    let fixtures = branches.to_vec();
    let plan = plan.clone();
    let memory = executor
        .try_reserve(MemoryClass::Bulk, ADMISSION_TOKEN_BYTES)
        .assured("fixture admission");
    executor
        .run(
            nervix_execution::CpuForm::Inline,
            memory,
            move |memory, cancellation| {
                let mut captured = Vec::new();
                for fixture in &fixtures {
                    captured.push(fixture.branch.clone());
                }
                // The page asks for its branches in the fixtures' canonical order, so one forward
                // pass over them serves every request.
                let mut publications = fixtures.iter();
                let retain = |branch: &CapturedBranch| -> ReadResult<Option<RetainedBranch>> {
                    let key = branch.key.as_ref().map(BranchKey::fingerprint);
                    for fixture in publications.by_ref() {
                        if fixture.branch.key.as_ref().map(BranchKey::fingerprint) == key {
                            return Ok(Some(fixture.clone()));
                        }
                    }
                    Ok(None)
                };
                page::build(
                    page::CapturedBranches {
                        branches: captured,
                        catalog: nervix_models::StateInspectionKeyCatalog::Unrequested,
                    },
                    retain,
                    &plan,
                    after,
                    ProcessorStatePageBounds { rows, bytes, reply },
                    memory,
                    cancellation,
                )
            },
        )
        .await
        .assured("bounded production page completes")
}

/// The schema fields of `plan`'s state: each field a pair of F32 values.
fn state_fields(plan: &InferencerStatePlan) -> Vec<SchemaField> {
    plan.bindings
        .iter()
        .map(|binding| SchemaField {
            name: binding.field.clone(),
            ty: binding.schema.message_type(),
            optional: false,
            sensitive: binding.sensitive,
        })
        .collect()
}

#[nervix_primitives::test]
async fn a_state_section_preserves_every_field_and_float_bit_beside_its_header() {
    let executor = Executor::default();
    let plan = plan(6);
    let first_bits = [0x8000_0000, 0x7fc1_2345];
    let second_bits = [0x7f80_0000, 0xff80_0000];
    let branches = vec![
        branch(&executor, &plan, "alpha", first_bits).await,
        branch(&executor, &plan, "beta", second_bits).await,
    ];
    let retained = branches[0].generation.clone();
    let page = read(&executor, &branches, &plan, None, 2, 1_048_576)
        .await
        .assured("the bounded page fits");
    assert_eq!(
        page.counts,
        StateInspectionCounts {
            branches: 2,
            rows: 2,
            bytes: 96,
            resident_memory: Some(nervix_models::ResidentStateMemory {
                private_bytes: 96,
                shared_input_bytes: 0,
            }),
        }
    );
    assert_eq!(
        page.sections
            .iter()
            .map(|section| section.section)
            .collect::<Vec<_>>(),
        [ProcessorStateSection::Header, ProcessorStateSection::State]
    );
    assert!(!page.more);
    assert_eq!(page.offset, 2);
    let header = &page.sections[0];
    assert_eq!(header.rows, 2);
    let stages = header.payload[7]
        .as_any()
        .downcast_ref::<StringArray>()
        .assured("declared string stage");
    assert_eq!(stages.value(0), "REPLICA_CONFIRMED");
    let state = &page.sections[1];
    let fields = ProcessorStateSection::State.inferencer_fields(&state_fields(&plan), false);
    let schema = SchemaField::arrow_schema(&fields);
    assert_eq!(schema.fields().len(), 6);
    assert_eq!(state.payload.len(), 6);
    for (field, column) in schema.fields().iter().zip(&state.payload) {
        assert_eq!(field.data_type(), column.data_type());
        let pairs = column
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .assured("a pair field is a fixed-size list");
        for (row, bits) in [first_bits, second_bits].iter().enumerate() {
            let value = pairs.value(row);
            let floats = value
                .as_any()
                .downcast_ref::<Float32Array>()
                .assured("exact F32 list elements");
            assert_eq!(
                floats
                    .values()
                    .iter()
                    .map(|value| value.to_bits())
                    .collect::<Vec<_>>(),
                bits.as_slice()
            );
        }
    }
    assert!(StdArc::ptr_eq(&retained, &branches[0].generation));
    assert_eq!(retained.revision, 42);
}

#[nervix_primitives::test]
async fn state_rows_page_one_branch_at_a_time_and_refuse_a_foreign_branch_position() {
    let executor = Executor::default();
    let plan = plan(2);
    let branches = vec![
        branch(&executor, &plan, "alpha", [0, 1]).await,
        branch(&executor, &plan, "beta", [2, 3]).await,
    ];
    let mut after = None;
    let mut fingerprints = BTreeSet::new();
    for expected_offset in 1..=2 {
        nervix_primitives::task::consume_budget().await;
        let page = read(&executor, &branches, &plan, after, 1, 1_048_576)
            .await
            .assured("a record and its header fit");
        assert_eq!(
            page.counts,
            StateInspectionCounts {
                branches: 2,
                rows: 2,
                bytes: 32,
                resident_memory: Some(nervix_models::ResidentStateMemory {
                    private_bytes: 32,
                    shared_input_bytes: 0,
                }),
            }
        );
        assert_eq!(page.offset, expected_offset);
        assert_eq!(page.more, expected_offset < 2);
        assert_eq!(
            page.runs
                .iter()
                .filter(|run| !run.section.is_metadata())
                .map(|run| run.rows)
                .sum::<usize>(),
            1
        );
        assert_eq!(
            page.runs
                .iter()
                .filter(|run| run.section.is_metadata())
                .map(|run| run.rows)
                .sum::<usize>(),
            1
        );
        // Both fields of the one returned branch arrive together in its one row.
        let state = &page.sections[1];
        assert_eq!(state.payload.len(), 2);
        for column in &state.payload {
            assert_eq!(column.len(), 1);
        }
        fingerprints.insert(page.fingerprint);
        after = Some((page.last_branch, page.offset));
    }
    assert_eq!(
        fingerprints.len(),
        1,
        "paging does not change the immutable cut"
    );
    let denied = read(
        &executor,
        &branches,
        &plan,
        Some((Some(BranchKeyFingerprint::new([99; 32])), 1)),
        1,
        1_048_576,
    )
    .await
    .err()
    .assured("a foreign position is refused");
    assert!(matches!(
        denied.current_context(),
        ProcessorStatePageError::Position
    ));
    let page = read(&executor, &branches, &plan, None, 1, 1)
        .await
        .assured("counting needs no record copy");
    assert_eq!(page.counts.rows, 2);
    assert_eq!(page.offset, 0);
    assert!(page.more);
    assert!(page.runs.is_empty());
}

/// The values of every wide fixture tensor: 256 KiB of F32.
const WIDE_ELEMENTS: usize = 64 * 1024;

/// The eight output records alone take 2 MiB. The page also holds one native publication and
/// the metadata for its selected rows.
const WIDE_PAGE_ROOM: u64 = 2 * 1024 * 1024;

/// The bulk memory a wide fixture page may take when its owner presents all eight rows in one page
/// while their bodies as well do not fit.
const WIDE_WHOLE_PAGE_ROOM: u64 = 4 * 1024 * 1024;

/// The byte bound a session transfer gives every page, as a page read at the default limit has.
const TRANSFER_BOUND: u64 = 64 * 1024 * 1024;

/// A plan of one state field whose tensor holds `elements` values.
fn wide_plan(elements: usize) -> InferencerStatePlan {
    let axis = u32::try_from(elements).assured("a fixture axis fits u32");
    InferencerStatePlan {
        bindings: vec![InferencerStatePortPlan {
            field: nervix_models::FieldName::parse("total").assured("a fixture field name"),
            sensitive: false,
            input: "state_in".to_owned(),
            output: "state_out".to_owned(),
            elements,
            schema: InferencerTensorSchema {
                representation: InferencerTensorRepresentation::Dense,
                element_type: InferencerTensorElementType::F32,
                dimensions: vec![InferencerTensorDimension::Fixed(
                    NonZeroU32::new(axis).assured("fixture axis is positive"),
                )],
            },
            initial: InferencerStateInitial::Zeros,
        }],
        bytes_per_branch: u64::try_from(elements)
            .assured("a fixture count fits u64")
            .checked_mul(4)
            .assured("fixture states are bounded"),
    }
}

/// A restored branch of `tenant` whose one wide tensor holds `fill` in every value.
async fn wide_branch(
    executor: &Executor,
    plan: &InferencerStatePlan,
    tenant: &str,
    fill: f32,
) -> RetainedBranch {
    let key = BranchKey::from_fields([(named("tenant"), RuntimeValue::String(tenant.to_owned()))])
        .assured("one current branch field");
    let snapshot_bytes = plan.snapshot_bytes().assured("bounded fixture footprint");
    let memory = executor
        .try_reserve(
            MemoryClass::Bulk,
            snapshot_bytes
                .checked_mul(4)
                .assured("a bounded fixture charge"),
        )
        .assured("fixture admission");
    let elements = plan.bindings[0].elements;
    let axis = u64::try_from(elements).assured("a fixture axis fits u64");
    let (snapshot, memory) = executor
        .run(
            nervix_execution::CpuForm::Inline,
            memory,
            move |memory, cancellation| {
                let payload = Snapshot {
                    revision: 42,
                    branch: Some(BranchSnapshot {
                        incarnation: 17,
                        tensors: vec![TensorSnapshot {
                            shape: vec![axis],
                            values: Cow::Owned(vec![fill; elements]),
                        }],
                    }),
                }
                .encode(snapshot_bytes, cancellation)
                .assured("current fixture encodes");
                (
                    PersistedRuntimeStateEntry {
                        lineage: nervix_models::CheckpointLineage::new(0),
                        lsm: 42,
                        payload,
                    },
                    memory,
                )
            },
        )
        .await
        .assured("bounded fixture encoding");
    let state = ReplicatedInferencerState::new(
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: named("inference"),
            kind: ModelKind::Inferencer,
            identifier: named("running"),
            unit: Unit::SINGLE,
            branch_key: Some(key.clone()),
            state: RuntimeState::Inferencer {
                schema: nervix_models::SchemaFingerprint::from_digest([3; 32]),
                model: nervix_models::InferencerModelFingerprint::from_digest([5; 32]),
            },
        },
        Some((snapshot, memory)),
        plan,
        executor,
    )
    .await
    .assured("the production owner restores current native tensors");
    retained(key, &state)
}

/// Eight wide branches in the canonical order a capture sorts them in, each with its fill.
async fn wide_branches(
    executor: &Executor,
    plan: &InferencerStatePlan,
) -> Vec<(RetainedBranch, f32)> {
    let mut branches = Vec::new();
    for index in 0_u8..8 {
        let fill = f32::from(index);
        let branch = wide_branch(executor, plan, &format!("tenant-{index}"), fill).await;
        branches.push((branch, fill));
    }
    branches.sort_by(|(left, _), (right, _)| {
        BranchKey::canonical_order(&left.branch.key, &right.branch.key)
    });
    branches
}

/// Holds every byte of the executor's free bulk memory but `room`, as an owner whose other work
/// holds the rest.
fn hold_all_but(executor: &Executor, room: u64) -> Reservation {
    let memory = executor.snapshot().bulk_memory;
    let free = memory
        .capacity_bytes
        .checked_sub(memory.reserved_bytes)
        .assured("a pool reserves no more than it holds");
    executor
        .try_reserve(
            MemoryClass::Bulk,
            free.checked_sub(room)
                .assured("the fixture leaves the pool more than its room"),
        )
        .assured("the free pool admits the hold")
}

/// The fill of every tensor row a wide page returned, in page order.
fn returned_fills(page: &ProcessorStatePage) -> Vec<f32> {
    let Some(section) = page.sections.get(1) else {
        panic!("a wide page carries its header and its state section");
    };
    let values = section.payload[0]
        .as_any()
        .downcast_ref::<FixedSizeListArray>()
        .assured("the wide field is a fixed-size list");
    let mut fills = Vec::new();
    for row in 0..values.len() {
        let value = values.value(row);
        let floats = value
            .as_any()
            .downcast_ref::<Float32Array>()
            .assured("exact F32 list elements");
        fills.push(floats.value(0));
    }
    fills
}

/// An inferencer page whose tensor rows the bulk class cannot hold whole ends before the row it
/// can no longer hold, with complete counts and a continuation, and the pages that follow return
/// every other row once, in order. The read is never refused while a row can be returned.
#[nervix_primitives::test]
async fn an_inferencer_page_beyond_the_bulk_class_ends_where_it_runs_out_and_the_rest_follow() {
    let executor = Executor::default();
    let plan = wide_plan(WIDE_ELEMENTS);
    let fixtures = wide_branches(&executor, &plan).await;
    let mut branches = Vec::new();
    let mut expected = Vec::new();
    for (branch, fill) in &fixtures {
        branches.push(branch.clone());
        expected.push(*fill);
    }
    let held = hold_all_but(&executor, WIDE_PAGE_ROOM);
    let mut after = None;
    let mut fills = Vec::new();
    let mut pages = 0_usize;
    loop {
        nervix_primitives::task::consume_budget().await;
        let page = read(&executor, &branches, &plan, after, 1024, TRANSFER_BOUND)
            .await
            .assured("a page the bulk class cannot hold whole ends early instead of being refused");
        assert_eq!(
            page.counts.rows, 8,
            "every page reports the complete counts"
        );
        let returned = returned_fills(&page);
        assert!(!returned.is_empty(), "every page returns at least one row");
        fills.extend(returned);
        pages += 1;
        if !page.more {
            break;
        }
        after = Some((page.last_branch, page.offset));
    }
    assert!(pages > 1, "the room left holds no page of every row");
    assert_eq!(
        fills, expected,
        "the pages return every tensor once, in order"
    );
    drop(held);
}

/// An inferencer page another node reads sets aside, as it admits its rows, the bound on its
/// descriptor, the framing of its header and tensor bodies and every returned row's body, so it
/// ends before the page its owner presents under the same bulk memory.
#[nervix_primitives::test]
async fn an_inferencer_page_another_node_reads_sets_aside_its_reply_and_ends_sooner() {
    let executor = Executor::default();
    let plan = wide_plan(WIDE_ELEMENTS);
    let fixtures = wide_branches(&executor, &plan).await;
    let mut branches = Vec::new();
    for (branch, _) in &fixtures {
        branches.push(branch.clone());
    }
    let held = hold_all_but(&executor, WIDE_WHOLE_PAGE_ROOM);
    let local = read(&executor, &branches, &plan, None, 1024, TRANSFER_BOUND)
        .await
        .assured("the owner presents a first page");
    let local_rows = returned_fills(&local).len();
    assert_eq!(local_rows, 8, "the owner presents every tensor in one page");
    drop(local);
    let reply = crate::runtime::PageReply::remote(&executor, u32::MAX);
    let crate::runtime::PageReply::Remote {
        descriptor,
        framing,
        ..
    } = reply
    else {
        panic!("a reply to another node sets memory aside");
    };
    let mut remote = read_for(
        &executor,
        &branches,
        &plan,
        None,
        1024,
        TRANSFER_BOUND,
        reply,
    )
    .await
    .assured("the owner answers another node with a first page");
    let remote_rows = returned_fills(&remote).len();
    assert!(remote_rows > 0, "the first page returns at least one row");
    assert!(
        remote_rows < local_rows,
        "a page another node reads ends sooner ({remote_rows} rows) than one its owner presents \
         ({local_rows} rows)"
    );
    let values = u64::try_from(WIDE_ELEMENTS * std::mem::size_of::<f32>())
        .assured("a fixture tensor fits u64");
    let returned = u64::try_from(remote_rows).assured("a bounded row count fits u64");
    let memory = remote
        .memory
        .as_mut()
        .assured("a page keeps its memory with its rows");
    let set_aside = memory
        .take_reply()
        .assured("a page another node reads sets its reply aside");
    assert_eq!(
        set_aside.descriptor.bytes(),
        descriptor,
        "the page sets aside the bound on one descriptor"
    );
    assert!(
        set_aside.bodies.bytes() >= 2 * framing + returned * values,
        "the page sets aside its header and tensor bodies' framing and every returned tensor"
    );
    assert_eq!(set_aside.framing, framing);
    drop(remote);
    let reply = crate::runtime::PageReply::remote(&executor, 0);
    let first = read_for(
        &executor,
        &branches,
        &plan,
        None,
        1024,
        TRANSFER_BOUND,
        reply,
    )
    .await
    .assured("the owner offers the first row even when the reader has to wait for memory");
    assert_eq!(returned_fills(&first).len(), 1);
    assert!(first.more);
    assert_eq!(first.counts.rows, 8);
    drop(first);
    drop(held);
}

/// A restored branch of `tenant` whose record holds `record`, one value list per field of `plan`.
async fn record_branch(
    executor: &Executor,
    plan: &InferencerStatePlan,
    tenant: &str,
    record: &[Vec<f32>],
) -> RetainedBranch {
    let key = BranchKey::from_fields([(named("tenant"), RuntimeValue::String(tenant.to_owned()))])
        .assured("one current branch field");
    let snapshot_bytes = plan.snapshot_bytes().assured("bounded fixture footprint");
    let memory = executor
        .try_reserve(
            MemoryClass::Bulk,
            snapshot_bytes
                .checked_mul(4)
                .assured("small fixture charge"),
        )
        .assured("fixture admission");
    let mut tensors = Vec::with_capacity(plan.bindings.len());
    for (binding, values) in plan.bindings.iter().zip(record) {
        let shape = binding
            .schema
            .dimensions
            .iter()
            .map(|dimension| match dimension {
                InferencerTensorDimension::Fixed(size) => u64::from(size.get()),
                InferencerTensorDimension::Dynamic | InferencerTensorDimension::Batch => {
                    unreachable!("a state field has fixed axes")
                }
            })
            .collect();
        tensors.push((shape, values.clone()));
    }
    let (snapshot, memory) = executor
        .run(
            nervix_execution::CpuForm::Inline,
            memory,
            move |memory, cancellation| {
                let tensors = tensors
                    .into_iter()
                    .map(|(shape, values)| TensorSnapshot {
                        shape,
                        values: Cow::Owned(values),
                    })
                    .collect();
                let payload = Snapshot {
                    revision: 42,
                    branch: Some(BranchSnapshot {
                        incarnation: 17,
                        tensors,
                    }),
                }
                .encode(snapshot_bytes, cancellation)
                .assured("current fixture encodes");
                (
                    PersistedRuntimeStateEntry {
                        lineage: nervix_models::CheckpointLineage::new(0),
                        lsm: 42,
                        payload,
                    },
                    memory,
                )
            },
        )
        .await
        .assured("bounded fixture encoding");
    let state = ReplicatedInferencerState::new(
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: named("inference"),
            kind: ModelKind::Inferencer,
            identifier: named("running"),
            unit: Unit::SINGLE,
            branch_key: Some(key.clone()),
            state: RuntimeState::Inferencer {
                schema: nervix_models::SchemaFingerprint::from_digest([3; 32]),
                model: nervix_models::InferencerModelFingerprint::from_digest([5; 32]),
            },
        },
        Some((snapshot, memory)),
        plan,
        executor,
    )
    .await
    .assured("the production owner restores current native tensors");
    retained(key, &state)
}

/// The `F32` values under every fixed-size list level of `column`, in row-major order.
fn leaf_values(column: &dyn arrow_array::Array) -> Float32Array {
    match column.as_any().downcast_ref::<FixedSizeListArray>() {
        Some(list) => leaf_values(list.values().as_ref()),
        None => column
            .as_any()
            .downcast_ref::<Float32Array>()
            .assured("a state field's values are F32")
            .clone(),
    }
}

/// Generated state plans of one to three fields, each a scalar or a fixed-size array of rank one
/// or two with axes of one to three values, and one or two branches whose records hold generated
/// float bits: the production page returns one `state` row per branch beside its header, with
/// every field as its declared Arrow type and every bit in place.
#[test]
fn bolero_state_sections_keep_every_field_type_and_float_bit() {
    let runtime = nervix_primitives::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .assured("the property runtime opens");
    bolero::check!()
        .with_iterations(64)
        .with_max_len(1024)
        .for_each(|bytes: &[u8]| {
            let mut entropy = nervix_arbitrary::Entropy::new(bytes);
            let fields = 1 + usize::from(entropy.byte() % 3);
            let mut bindings = Vec::with_capacity(fields);
            let mut bytes_per_branch = 0_u64;
            for index in 0..fields {
                let rank = usize::from(entropy.byte() % 3);
                let dimensions = (0..rank)
                    .map(|_| {
                        InferencerTensorDimension::Fixed(
                            NonZeroU32::new(1 + u32::from(entropy.byte() % 3))
                                .assured("a generated axis is positive"),
                        )
                    })
                    .collect();
                let schema = InferencerTensorSchema {
                    representation: InferencerTensorRepresentation::Dense,
                    element_type: InferencerTensorElementType::F32,
                    dimensions,
                };
                let elements = schema
                    .fixed_element_count()
                    .assured("generated axes are small");
                let field_bytes = elements
                    .checked_mul(size_of::<f32>())
                    .assured("generated axes are small");
                bytes_per_branch = bytes_per_branch
                    .checked_add(u64::try_from(field_bytes).assured("a small record fits u64"))
                    .assured("a small record fits u64");
                bindings.push(InferencerStatePortPlan {
                    field: nervix_models::FieldName::parse(&format!("field_{index}"))
                        .assured("a generated field name"),
                    sensitive: false,
                    input: format!("input_{index}"),
                    output: format!("output_{index}"),
                    schema,
                    elements,
                    initial: InferencerStateInitial::Zeros,
                });
            }
            let plan = InferencerStatePlan {
                bindings,
                bytes_per_branch,
            };
            let branches = 1 + usize::from(entropy.byte() % 2);
            let records = (0..branches)
                .map(|_| {
                    plan.bindings
                        .iter()
                        .map(|binding| {
                            (0..binding.elements)
                                .map(|_| {
                                    f32::from_bits(u32::from_le_bytes([
                                        entropy.byte(),
                                        entropy.byte(),
                                        entropy.byte(),
                                        entropy.byte(),
                                    ]))
                                })
                                .collect::<Vec<_>>()
                        })
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>();
            runtime.block_on(async {
                let executor = Executor::default();
                let mut retained = Vec::with_capacity(branches);
                for (index, record) in records.iter().enumerate() {
                    retained.push(
                        record_branch(&executor, &plan, &format!("tenant_{index}"), record).await,
                    );
                }
                let page = read(&executor, &retained, &plan, None, branches, 1_048_576)
                    .await
                    .assured("a small page fits its bounds");
                let rows = u64::try_from(branches).assured("a small branch count fits u64");
                assert_eq!(page.counts.rows, rows);
                assert_eq!(page.offset, rows);
                assert!(!page.more);
                assert_eq!(
                    page.sections
                        .iter()
                        .map(|section| section.section)
                        .collect::<Vec<_>>(),
                    [ProcessorStateSection::Header, ProcessorStateSection::State]
                );
                let state = &page.sections[1];
                assert_eq!(state.payload.len(), fields);
                for (field, (binding, column)) in
                    plan.bindings.iter().zip(&state.payload).enumerate()
                {
                    assert_eq!(
                        column.data_type(),
                        &binding.schema.message_type().arrow_data_type()
                    );
                    assert_eq!(column.len(), branches);
                    assert_eq!(column.null_count(), 0);
                    let leaves = leaf_values(column.as_ref());
                    let expected = records
                        .iter()
                        .flat_map(|record| record[field].iter().map(|value| value.to_bits()))
                        .collect::<Vec<_>>();
                    assert_eq!(
                        leaves
                            .values()
                            .iter()
                            .map(|value| value.to_bits())
                            .collect::<Vec<_>>(),
                        expected
                    );
                }
            });
        });
}

/// The publication of `branch` among `publications`, which a page asks for in their canonical
/// order, so one forward pass serves every request.
fn next_publication<'a>(
    publications: &mut impl Iterator<Item = &'a RetainedBranch>,
    branch: &CapturedBranch,
) -> Option<RetainedBranch> {
    let key = branch.key.as_ref().map(BranchKey::fingerprint);
    for fixture in publications.by_ref() {
        if fixture.branch.key.as_ref().map(BranchKey::fingerprint) == key {
            return Some(fixture.clone());
        }
    }
    None
}

/// Reads `table` of the fixtures' unit through the production single-table owner, or through its
/// filtered owner when a `condition` is given.
async fn read_table(
    executor: &Executor,
    branches: &[RetainedBranch],
    plan: &InferencerStatePlan,
    table: ProcessorStateSection,
    condition: Option<&ProcessorStateTableFilter>,
) -> ReadResult<ProcessorStatePage> {
    let memory = executor
        .try_reserve(MemoryClass::Bulk, ADMISSION_TOKEN_BYTES)
        .assured("fixture admission");
    let bounds = ProcessorStatePageBounds {
        rows: 8,
        bytes: 1_048_576,
        reply: crate::runtime::PageReply::Local,
    };
    if let Some(condition) = condition {
        let mut captured = Vec::new();
        for fixture in branches {
            captured.push(fixture.branch.clone());
        }
        let mut publications = branches.iter();
        let retain = |branch: &CapturedBranch| -> ReadResult<Option<RetainedBranch>> {
            Ok(next_publication(&mut publications, branch))
        };
        let request = page::InferencerTableRequest {
            captured: page::CapturedBranches {
                branches: captured,
                catalog: nervix_models::StateInspectionKeyCatalog::Unrequested,
            },
            plan,
            table,
            after: None,
            bounds,
            memory,
        };
        return page::build_filtered_table(executor, request, retain, condition).await;
    }
    let fixtures = branches.to_vec();
    let plan = plan.clone();
    executor
        .run(
            nervix_execution::CpuForm::Inline,
            memory,
            move |memory, cancellation| {
                let mut captured = Vec::new();
                for fixture in &fixtures {
                    captured.push(fixture.branch.clone());
                }
                let mut publications = fixtures.iter();
                let retain = |branch: &CapturedBranch| -> ReadResult<Option<RetainedBranch>> {
                    Ok(next_publication(&mut publications, branch))
                };
                let request = page::InferencerTableRequest {
                    captured: page::CapturedBranches {
                        branches: captured,
                        catalog: nervix_models::StateInspectionKeyCatalog::Unrequested,
                    },
                    plan: &plan,
                    table,
                    after: None,
                    bounds,
                    memory,
                };
                page::build_table(request, retain, cancellation)
            },
        )
        .await
        .assured("bounded production page completes")
}

/// Every row of `column`, a fixed-size list of `F32`, as the bits of its values.
fn rows_bits(column: &arrow_array::ArrayRef) -> Vec<Vec<u32>> {
    let lists = column
        .as_any()
        .downcast_ref::<FixedSizeListArray>()
        .assured("a pair field is a fixed-size list");
    let mut rows = Vec::with_capacity(lists.len());
    for row in 0..lists.len() {
        let value = lists.value(row);
        let floats = value
            .as_any()
            .downcast_ref::<Float32Array>()
            .assured("exact F32 list elements");
        rows.push(
            floats
                .values()
                .iter()
                .map(|value| value.to_bits())
                .collect(),
        );
    }
    rows
}

#[nervix_primitives::test]
async fn a_state_table_returns_each_branch_record_as_typed_field_columns() {
    let executor = Executor::default();
    let plan = plan(2);
    let first_bits = [1.5_f32.to_bits(), (-0.0_f32).to_bits()];
    let second_bits = [0x7fc1_2345, 0x7f80_0000];
    let branches = vec![
        branch(&executor, &plan, "alpha", first_bits).await,
        branch(&executor, &plan, "beta", second_bits).await,
    ];
    let page = read_table(
        &executor,
        &branches,
        &plan,
        ProcessorStateSection::State,
        None,
    )
    .await
    .assured("the bounded state table fits");
    assert_eq!(page.offset, 2);
    assert!(!page.more);
    assert_eq!(page.runs.iter().map(|run| run.rows).sum::<usize>(), 2);
    let [state] = page.sections.as_slice() else {
        panic!("a table read returns one section");
    };
    assert_eq!(state.section, ProcessorStateSection::State);
    let fields = ProcessorStateSection::State.inferencer_fields(&state_fields(&plan), false);
    let schema = SchemaField::arrow_schema(&fields);
    assert_eq!(state.payload.len(), 2);
    for (field, column) in schema.fields().iter().zip(&state.payload) {
        assert_eq!(field.data_type(), column.data_type());
        assert_eq!(
            rows_bits(column),
            [first_bits.to_vec(), second_bits.to_vec()]
        );
    }
}

#[nervix_primitives::test]
async fn a_state_condition_returns_the_records_it_read() {
    use nervix_models::{
        BinaryOperator, BuiltinFunctionName, Expression, FieldName, FieldReference, FieldScope,
        Float64Literal, Literal, ParseAsType, Timestamp,
    };

    let executor = Executor::default();
    let plan = plan(2);
    let alpha = [1.0_f32.to_bits(), 2.0_f32.to_bits()];
    let beta = [10.0_f32.to_bits(), 20.0_f32.to_bits()];
    let branches = vec![
        branch(&executor, &plan, "alpha", alpha).await,
        branch(&executor, &plan, "beta", beta).await,
    ];
    let fields = ProcessorStateSection::State.inferencer_fields(&state_fields(&plan), false);
    let tenant = SchemaField {
        name: FieldName::parse("tenant").assured("a fixture branch field"),
        ty: ParseAsType::String,
        optional: false,
        sensitive: false,
    };
    // max(state.field_1) = 20.0 reads one field of each record.
    let condition = Expression::Binary {
        operator: BinaryOperator::Equal,
        left: Box::new(Expression::Call {
            function: BuiltinFunctionName::parse("max").assured("a builtin name"),
            arguments: vec![Expression::Field(FieldReference::scoped(
                FieldScope::State,
                FieldName::parse("field_1").assured("a fixture state field"),
            ))],
            result_type: None,
        }),
        right: Box::new(Expression::Literal(Literal::F64(Float64Literal::new(20.0)))),
    };
    let filter = ProcessorStateTableFilter {
        filter: crate::runtime::state_table_filter::CompiledStateTableFilter::compile(
            &condition,
            crate::runtime::state_table_filter::StateTableScopes {
                parametrized: true,
                branch: &[tenant],
                state: &fields,
                ordering_key: &[],
            },
            None,
        )
        .assured("the condition compiles against the state table"),
        partition: 0,
        now: Timestamp::from_unix_nanos(1),
    };
    let page = read_table(
        &executor,
        &branches,
        &plan,
        ProcessorStateSection::State,
        Some(&filter),
    )
    .await
    .assured("the filtered state table fits");
    assert_eq!(page.examined_offsets, [1]);
    assert_eq!(page.offset, 2);
    assert!(!page.more);
    assert_eq!(page.runs.iter().map(|run| run.rows).sum::<usize>(), 1);
    let [state] = page.sections.as_slice() else {
        panic!("a table read returns one section");
    };
    assert_eq!(state.section, ProcessorStateSection::State);
    for column in &state.payload {
        assert_eq!(rows_bits(column), [beta.to_vec()]);
    }
}
