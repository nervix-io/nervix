//! Owner tests of the sealed container's charge rules: every derived charge holds what the step it
//! charges allocates, measured on this thread, for every kind of key and column a relay's records
//! carry. Each step's allocations are counted in full, which is never less than the most the step
//! holds at once.

use arrow_array::{
    ArrayRef, BooleanArray, FixedSizeListArray, Int32Array, Int64Array, ListArray, RecordBatch,
    StringArray,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{BudgetedBuffer, ExecutionConfig};
use nervix_models::{
    DurationValue, ExternalPartition, FieldName, InheritedPartitionOrigin, PartitionEpochNumber,
    Unit,
};
use nervix_primitives::sync::{Arc, StdArc};
use ordered_float::OrderedFloat;

use super::{
    super::{
        SealedRecordIdentities, SealedRecordIdentity, archive_identities, decode_aligned_rkyv_once,
    },
    *,
};
use crate::runtime_schema::{
    RuntimeRecordMetadata, RuntimeRow, RuntimeValue, batch_payload_bytes, test_runtime_row,
    write_ipc_stream,
};

fn name(text: &str) -> FieldName {
    FieldName::try_from(text.to_string()).assured("a test field name satisfies the field grammar")
}

fn key(fields: Vec<(&str, RuntimeValue)>) -> Option<BranchKey> {
    let fields = fields
        .into_iter()
        .map(|(field, value)| (name(field), value))
        .collect::<Vec<_>>();
    Some(BranchKey::from_fields(fields).assured("a test key is well formed"))
}

fn inherited(tenant: String, index: usize) -> Option<BranchKey> {
    let origin = InheritedPartitionOrigin {
        partition: ExternalPartition::new(u32::try_from(index % 7).assured("a small partition")),
        epoch: PartitionEpochNumber::FIRST,
        unit: Unit::SINGLE,
    };
    Some(
        BranchKey::from_inherited_fields([(name("tenant"), RuntimeValue::String(tenant))], origin)
            .assured("a test inherited key is well formed"),
    )
}

fn datetime() -> RuntimeValue {
    RuntimeValue::Datetime(
        chrono::DateTime::parse_from_rfc3339("2026-11-26T12:34:56.123456789+05:30")
            .assured("the test datetime parses"),
    )
}

/// The keys of the groups a relay's records carry: the unparametrized record; short and long texts,
/// escaped ones among them; every scalar kind; lists; more fields than one B-tree leaf holds;
/// inherited keys; and many records of small keys.
fn key_groups() -> Vec<Vec<Option<BranchKey>>> {
    vec![
        vec![None],
        vec![key(vec![(
            "tenant",
            RuntimeValue::String("north".to_string()),
        )])],
        (0..200)
            .map(|index| {
                key(vec![(
                    "tenant",
                    RuntimeValue::String(format!("tenant-{index}")),
                )])
            })
            .collect(),
        vec![key(vec![(
            "text",
            RuntimeValue::String("\u{1}\"\\\n".repeat(64)),
        )])],
        vec![key(vec![
            ("a", RuntimeValue::I64(i64::MIN)),
            ("b", RuntimeValue::U8(3)),
            ("c", RuntimeValue::Bool(false)),
            ("d", RuntimeValue::F64(OrderedFloat(-1.0e-300))),
            ("e", datetime()),
            (
                "f",
                RuntimeValue::Duration(DurationValue::from_nanoseconds(i64::MIN)),
            ),
            ("g", RuntimeValue::String("x".repeat(40))),
            ("h", RuntimeValue::String(String::new())),
        ])],
        vec![key(vec![(
            "list",
            RuntimeValue::Vec(vec![
                RuntimeValue::String("a".to_string()),
                RuntimeValue::String("\u{2}".repeat(30)),
                datetime(),
            ]),
        )])],
        vec![key((0..30)
            .map(|index| {
                (
                    [
                        "f00", "f01", "f02", "f03", "f04", "f05", "f06", "f07", "f08", "f09",
                        "f10", "f11", "f12", "f13", "f14", "f15", "f16", "f17", "f18", "f19",
                        "f20", "f21", "f22", "f23", "f24", "f25", "f26", "f27", "f28", "f29",
                    ][index],
                    RuntimeValue::I64(i64::try_from(index).assured("a small index")),
                )
            })
            .collect())],
        (0..20)
            .map(|index| inherited(format!("tenant-{index}"), index))
            .collect(),
    ]
}

/// The identities a group of records of `keys` seals: what [`super::super::MaterializedGeneration`]
/// builds for them.
fn identities_of(keys: &[Option<BranchKey>]) -> SealedRecordIdentities {
    let mut identities = Vec::with_capacity(keys.len());
    for key in keys {
        identities.push(SealedRecordIdentity {
            branch: BranchKey::to_remote_key(key),
            watermarks: RuntimeRecordMetadata::test().to_remote(),
        });
    }
    SealedRecordIdentities { identities }
}

fn tally_of(keys: &[Option<BranchKey>]) -> IdentityTally {
    let mut tally = IdentityTally::default();
    for key in keys {
        tally.add(key).assured("a test key is counted");
    }
    tally
}

fn allocated(stats: alloc_count::AllocStats) -> u64 {
    u64::try_from(stats.bytes_allocated + stats.bytes_reallocated)
        .assured("a test step's allocations fit u64")
}

/// Sealing a group's identities holds at most what its seal charges: the remote identities with
/// their keys' heap, the serializer's arena and the section, which stays within its bound.
#[test]
fn sealing_identities_allocates_at_most_what_their_seal_charges() {
    let executor = Executor::new(ExecutionConfig::default()).assured("default bounds are valid");
    for keys in key_groups() {
        let seal = tally_of(&keys)
            .seal()
            .assured("a test group's seal is counted");
        let section = executor
            .try_reserve(MemoryClass::Bulk, seal.section)
            .assured("an idle pool admits a test section");
        let (stats, archived) = alloc_count::alloc_count!({
            archive_identities(
                identities_of(&keys),
                seal.arena,
                BudgetedBuffer::with_limit(section, u64::MAX),
            )
        });
        let archived = archived.assured("a test group's identities archive");
        let written = u64::try_from(archived.len()).assured("a section's length fits u64");
        assert!(
            written <= seal.section,
            "{} records archive to {written} bytes, past their bound of {}",
            keys.len(),
            seal.section
        );
        let held = seal.working + seal.section;
        assert!(
            allocated(stats) <= held,
            "sealing {} records allocates {} bytes, past the {held} its seal charges",
            keys.len(),
            allocated(stats)
        );
    }
}

/// Opening a group's identity section holds at most what its opening charges: decoding it takes
/// at most its decode scratch, and the keys it converts into keep at most what their exact charge
/// counts, which stays within the bound a reader admits from the section's length alone.
#[test]
fn opening_identities_allocates_at_most_what_their_opening_charges() {
    let executor = Executor::new(ExecutionConfig::default()).assured("default bounds are valid");
    for keys in key_groups() {
        let seal = tally_of(&keys)
            .seal()
            .assured("a test group's seal is counted");
        let section = executor
            .try_reserve(MemoryClass::Bulk, seal.section)
            .assured("an idle pool admits a test section");
        let archived = archive_identities(
            identities_of(&keys),
            seal.arena,
            BudgetedBuffer::with_limit(section, u64::MAX),
        )
        .assured("a test group's identities archive");
        let (bytes, _section) = archived.into_parts();
        let length = u64::try_from(bytes.len()).assured("a section's length fits u64");
        let (stats, decoded) = alloc_count::alloc_count!({
            decode_aligned_rkyv_once::<SealedRecordIdentities>(&bytes)
        });
        let decoded = decoded.assured("a test group's identities decode");
        let scratch = identity_decode_scratch(length).assured("a test section's scratch fits");
        assert!(
            allocated(stats) <= scratch,
            "decoding a {length}-byte identity section allocates {} bytes, past its scratch of \
             {scratch}",
            allocated(stats)
        );
        let kept = identity_kept_bytes(&decoded).assured("a test group's keys are counted");
        let bound = identity_kept_bound(length).assured("a test section's bound fits");
        assert!(
            kept <= bound,
            "the keys of a {length}-byte identity section keep {kept} bytes, past the {bound} its \
             reader admits"
        );
        let mut converted = Vec::with_capacity(keys.len());
        for identity in decoded.identities {
            let key = BranchKey::from_remote_key(identity.branch).assured("a test key converts");
            converted.push(key);
        }
        let mut retained = 0_u64;
        for key in converted.iter().flatten() {
            retained += key
                .retained_bytes()
                .assured("a test key's bytes are counted");
        }
        assert!(
            retained <= kept,
            "the keys of a {length}-byte identity section hold {retained} bytes, past the {kept} \
             they are charged"
        );
        assert_eq!(converted, keys, "every key converts back to itself");
    }
}

/// A branch key's representation, as [`BranchKey::retained_bytes`] counts it, is what building
/// the key allocates and keeps.
#[test]
fn a_branch_key_holds_what_its_representation_counts() {
    for keys in key_groups() {
        for key in keys.into_iter().flatten() {
            let remote = BranchKey::to_remote_key(&Some(key.clone()));
            let bound = BranchKey::conversion_bound(&remote).assured("a test key is counted");
            let (stats, converted) =
                alloc_count::alloc_count!({ BranchKey::from_remote_key(remote.clone()) });
            let converted = converted
                .assured("a test key converts")
                .assured("a branched key converts to a key");
            let retained = converted
                .retained_bytes()
                .assured("a test key's bytes are counted");
            assert!(
                retained <= bound.kept,
                "a converted key holds {retained} bytes, past the {} its conversion keeps",
                bound.kept
            );
            assert!(
                allocated(stats) <= bound.kept + bound.transient,
                "converting a key allocates {} bytes, past the {} and {} its conversion takes",
                allocated(stats),
                bound.kept,
                bound.transient
            );
            drop(remote);
        }
    }
}

/// A row whose fields may be null, whose texts are long, and whose lists nest: what a relay's
/// columns may hold beside the plain values [`test_runtime_row`] builds.
fn nested_batch(rows: usize) -> StdArc<RuntimeRecordBatch> {
    let item = StdArc::new(Field::new("item", DataType::Utf8, true));
    let element = StdArc::new(Field::new("item", DataType::Int32, false));
    let schema = StdArc::new(arrow_schema::Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("flag", DataType::Boolean, false),
        Field::new("text", DataType::Utf8, true),
        Field::new("tags", DataType::List(StdArc::clone(&item)), true),
        Field::new(
            "point",
            DataType::FixedSizeList(StdArc::clone(&element), 3),
            false,
        ),
    ]));
    let ids = (0..rows)
        .map(|row| (row % 3 != 0).then(|| i64::try_from(row).assured("a small row")))
        .collect::<Int64Array>();
    let flags = (0..rows)
        .map(|row| Some(row % 2 == 0))
        .collect::<BooleanArray>();
    let texts = (0..rows)
        .map(|row| (row % 4 != 1).then(|| "t".repeat(row % 50)))
        .collect::<StringArray>();
    let mut lengths = Vec::with_capacity(rows);
    let mut values = Vec::new();
    for row in 0..rows {
        lengths.push(row % 4);
        for index in 0..row % 4 {
            values.push((index % 2 == 0).then(|| format!("tag-{row}-{index}")));
        }
    }
    let tags = ListArray::new(
        item,
        OffsetBuffer::from_lengths(lengths),
        StdArc::new(values.into_iter().collect::<StringArray>()) as ArrayRef,
        None,
    );
    let points = FixedSizeListArray::new(
        element,
        3,
        StdArc::new(
            (0..rows * 3)
                .map(|value| i32::try_from(value).assured("a small value"))
                .collect::<Int32Array>(),
        ) as ArrayRef,
        None,
    );
    let batch = RecordBatch::try_new(
        StdArc::clone(&schema),
        vec![
            StdArc::new(ids) as ArrayRef,
            StdArc::new(flags) as ArrayRef,
            StdArc::new(texts) as ArrayRef,
            StdArc::new(tags) as ArrayRef,
            StdArc::new(points) as ArrayRef,
        ],
    )
    .assured("the nested test batch is well formed");
    StdArc::new(
        RuntimeRecordBatch::from_record_batch(schema, batch)
            .assured("the nested test batch is a runtime batch"),
    )
}

/// The groups of rows a relay's records hold: rows that each arrived in a batch of their own,
/// rows of one batch taken in order and out of order, and nested and nullable columns.
fn row_groups() -> Vec<Vec<RuntimeRow>> {
    let own_batches = (0..300)
        .map(|index| {
            test_runtime_row([
                (
                    "tenant".to_string(),
                    RuntimeValue::String(format!("tenant-{index}")),
                ),
                (
                    "value".to_string(),
                    RuntimeValue::I64(i64::try_from(index).assured("a small index")),
                ),
                ("flag".to_string(), RuntimeValue::Bool(index % 2 == 0)),
            ])
        })
        .collect::<Vec<_>>();
    let nested = nested_batch(200);
    let shared = Arc::new((*nested).clone());
    let in_order = (0..200)
        .map(|row| {
            RuntimeRow::new(Arc::clone(&shared), row, RuntimeRecordMetadata::test())
                .assured("a row of the shared batch")
        })
        .collect::<Vec<_>>();
    let scattered = (0..200)
        .rev()
        .step_by(3)
        .map(|row| {
            RuntimeRow::new(Arc::clone(&shared), row, RuntimeRecordMetadata::test())
                .assured("a row of the shared batch")
        })
        .collect::<Vec<_>>();
    let nested_own = (0..100)
        .map(|row| {
            nested
                .runtime_row(row, RuntimeRecordMetadata::test())
                .assured("a row of its own batch")
        })
        .collect::<Vec<_>>();
    vec![own_batches, in_order, scattered, nested_own]
}

fn layout_of(rows: &[RuntimeRow]) -> RowsLayout {
    let schema = rows[0].arrow_schema();
    let mut layout = RowsLayout::new(&schema).assured("a test schema has a layout");
    for row in rows {
        layout.add(row).assured("a row of the schema is counted");
    }
    layout
}

/// Sealing a group's columns holds at most what its seal charges: the projection of its rows into
/// exactly sized arrays and Arrow's IPC writer together allocate at most the projection's, the
/// writer's and the section's charges, and the section stays within its bound.
#[test]
fn sealing_columns_allocates_at_most_what_their_seal_charges() {
    let executor = Executor::new(ExecutionConfig::default()).assured("default bounds are valid");
    for rows in row_groups() {
        let schema = rows[0].arrow_schema();
        let layout = layout_of(&rows);
        let framing = empty_section_length(&schema).assured("an empty test section encodes");
        let charge = column_encoding(&layout, framing).assured("a test group's charge fits");
        let section = executor
            .try_reserve(MemoryClass::Bulk, charge.encoded)
            .assured("an idle pool admits a test section");
        let (stats, written) = alloc_count::alloc_count!({
            let projected = RuntimeRecordBatch::from_rows_in_layout(
                StdArc::clone(&schema),
                rows.iter(),
                &layout,
            )
            .assured("rows of one schema gather");
            let mut buffer = BudgetedBuffer::with_limit(section, u64::MAX);
            write_ipc_stream(&mut buffer, projected.batch()).assured("a test section writes");
            drop(projected);
            buffer
        });
        let length = u64::try_from(written.len()).assured("a section's length fits u64");
        assert!(
            length <= charge.encoded,
            "{} rows encode to {length} bytes, past their bound of {}",
            rows.len(),
            charge.encoded
        );
        let held = charge.projection + charge.writer + charge.encoded;
        assert!(
            allocated(stats) <= held,
            "sealing {} rows allocates {} bytes, past the {held} their seal charges",
            rows.len(),
            allocated(stats)
        );
    }
}

/// A page's rows, counted by their one-row slices as a page counts them, take at most what the
/// layout's bound for that many bytes names, which caps the share a page another node reads starts
/// from.
#[test]
fn a_page_bound_holds_every_layout_its_bytes_allow() {
    for rows in row_groups() {
        let schema = rows[0].arrow_schema();
        let layout = layout_of(&rows);
        let mut bytes = 0_u64;
        for row in &rows {
            bytes += batch_payload_bytes(&row.batch().batch().slice(row.row_index(), 1));
        }
        let count = u64::try_from(rows.len()).assured("a test group's rows fit u64");
        let bound = RowsLayout::bound(&schema, count, bytes).assured("a test page is bounded");
        let projected = layout
            .projected_buffers()
            .assured("a test layout is counted");
        let body = layout.body_bytes().assured("a test layout is counted");
        let gather = layout.gather_working().assured("a test layout is counted");
        assert!(
            projected <= bound.projected,
            "{projected} > {}",
            bound.projected
        );
        assert!(body <= bound.body, "{body} > {}", bound.body);
        assert!(gather <= bound.gather, "{gather} > {}", bound.gather);
    }
}

/// A container header archives to exactly the bytes its charge names.
#[nervix_primitives::test]
async fn a_container_header_takes_exactly_its_archive() {
    let executor = Executor::new(ExecutionConfig::default()).assured("default bounds are valid");
    let charge = executor
        .try_reserve(MemoryClass::Bulk, header_bytes())
        .assured("an idle pool admits a header");
    let header = super::super::encode_header_within(
        &executor,
        SealedSnapshotHeader {
            revision: u64::MAX,
            fence: u64::MAX,
            branch_generation: u64::MAX,
            records: u64::MAX,
            groups: u32::MAX,
        },
        charge,
    )
    .await
    .assured("a header encodes");
    let length = u64::try_from(header.len()).assured("a header's length fits u64");
    assert_eq!(length, header_bytes());
}
