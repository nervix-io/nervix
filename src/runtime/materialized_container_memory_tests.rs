//! Owner tests of the sealed container's charge rules: every derived charge holds the most the step
//! it charges holds at once, measured on this thread by the test allocator's high-water mark, for
//! every kind of key and column a relay's records carry.

use arrow_array::{
    ArrayRef, BooleanArray, FixedSizeListArray, Int32Array, Int64Array, ListArray, RecordBatch,
    StringArray,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field};
use meticulous::ResultExt as _;
use nervix_execution::{BudgetedBuffer, ExecutionConfig, MemoryClass};
use nervix_models::{
    DecimalDigits, DecimalValue, DurationValue, ExternalPartition, FieldName,
    InheritedPartitionOrigin, PartitionEpochNumber, Unit,
};
use nervix_primitives::sync::{Arc, StdArc};
use ordered_float::OrderedFloat;

use super::{
    super::{
        RestoredMaterializedSnapshot, SealedRecordIdentities, SealedRecordIdentity,
        archive_identities, decode_aligned_rkyv_once,
    },
    *,
};
use crate::{
    runtime_schema::{
        RuntimeRecordMetadata, RuntimeRow, RuntimeSchemaError, RuntimeValue, test_runtime_row,
        write_ipc_stream,
    },
    test_allocator::peak_of,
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

/// The longest decimal of 76 digits, whose text and canonical key bytes are the longest a scalar
/// other than a text has.
fn widest_decimal() -> RuntimeValue {
    let digits = DecimalDigits::new(76, 38).assured("76 digits are within the bounds");
    let text = format!("-{}.{}", "9".repeat(38), "9".repeat(38));
    let value = DecimalValue::read(&text, digits).assured("the text has exactly 76 digits");
    RuntimeValue::Decimal(Box::new(value))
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
            ("i", widest_decimal()),
        ])],
        vec![key(vec![(
            "list",
            RuntimeValue::Vec(vec![
                RuntimeValue::String("a".to_string()),
                RuntimeValue::String("\u{2}".repeat(30)),
                datetime(),
                widest_decimal(),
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
            standing: Default::default(),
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

/// Sealing a group's identities holds at most what its seal charges: the remote identities with
/// their keys' heap, the serializer's arena and the section, which stays within its bound.
#[test]
fn sealing_identities_holds_at_most_what_their_seal_charges() {
    let executor = Executor::new(ExecutionConfig::default()).assured("default bounds are valid");
    for keys in key_groups() {
        let seal = tally_of(&keys)
            .seal()
            .assured("a test group's seal is counted");
        let section = executor
            .try_reserve(nervix_execution::DataKind::Quiesce, seal.section)
            .assured("an idle pool admits a test section");
        let (peak, archived) = peak_of(|| {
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
            peak <= held,
            "sealing {} records holds {} bytes at once, past the {held} its seal charges",
            keys.len(),
            peak
        );
    }
}

/// Opening a group's identity section holds at most what its opening charges, including the
/// temporary memory used while turning a remote identity into a branch key.
#[test]
fn opening_identities_holds_at_most_what_their_opening_charges() {
    let executor = Executor::new(ExecutionConfig::default()).assured("default bounds are valid");
    for keys in key_groups() {
        let seal = tally_of(&keys)
            .seal()
            .assured("a test group's seal is counted");
        let section = executor
            .try_reserve(nervix_execution::DataKind::Quiesce, seal.section)
            .assured("an idle pool admits a test section");
        let archived = archive_identities(
            identities_of(&keys),
            seal.arena,
            BudgetedBuffer::with_limit(section, u64::MAX),
        )
        .assured("a test group's identities archive");
        let (bytes, _section) = archived.into_parts();
        let length = u64::try_from(bytes.len()).assured("a section's length fits u64");
        let transient = keys
            .iter()
            .map(|key| {
                BranchKey::conversion_bound(&BranchKey::to_remote_key(key))
                    .assured("a test key's conversion is counted")
                    .transient
            })
            .max()
            .assured("a test group has a key");
        let (peak, (converted, kept)) = peak_of(|| {
            let decoded = decode_aligned_rkyv_once::<SealedRecordIdentities>(&bytes)
                .assured("a test group's identities decode");
            let kept = identity_kept_bytes(&decoded).assured("a test group's keys are counted");
            let converted = RestoredMaterializedSnapshot::convert_identities(decoded, kept)
                .assured("a test group's identities convert");
            (converted, kept)
        });
        let scratch = identity_open_scratch(length).assured("a test opening's scratch fits");
        let decode =
            identity_decode_scratch(length).assured("a test section's decode scratch fits");
        assert!(
            scratch >= decode + transient,
            "opening a {length}-byte identity section charges {scratch} scratch bytes, but \
             decoding needs {decode} and one key's conversion needs {transient}"
        );
        let views = MaterializedRecordLayout::of(
            u64::try_from(keys.len()).assured("a test group fits"),
            1,
            RestoredRows::Window,
            executor.data_limits().data.as_u64(),
        )
        .assured("a test group's views are counted")
        .metadata_bytes;
        assert!(
            peak <= scratch + kept + views,
            "decoding and converting a {length}-byte identity section holds {peak} bytes at once, \
             past its scratch {scratch}, kept keys {kept}, and views {views}"
        );
        let bound = identity_kept_bound(length).assured("a test section's bound fits");
        assert!(
            kept <= bound,
            "the keys of a {length}-byte identity section keep {kept} bytes, past the {bound} its \
             reader admits"
        );
        let mut retained = 0_u64;
        let mut restored = Vec::with_capacity(converted.len());
        for identity in converted {
            if let Some(key) = &identity.branch {
                retained += key
                    .retained_bytes()
                    .assured("a test key's bytes are counted");
            }
            restored.push(identity.branch);
        }
        assert!(
            retained <= kept,
            "the keys of a {length}-byte identity section hold {retained} bytes, past the {kept} \
             they are charged"
        );
        assert_eq!(restored, keys, "every key converts back to itself");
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
            // The decoded remote key exists before conversion and belongs to the identity
            // section's decode scratch. Measure only the conversion, not a cloned test input.
            let (peak, converted) = peak_of(|| BranchKey::from_remote_key(remote));
            let converted = converted
                .assured("a test key converts")
                .assured("a branch key converts back to a branch key");
            let retained = converted
                .retained_bytes()
                .assured("a test key's bytes are counted");
            assert!(
                retained <= bound.kept,
                "a converted key holds {retained} bytes, past the {} its conversion keeps",
                bound.kept
            );
            assert!(
                peak <= bound.kept + bound.transient,
                "converting a key holds {} bytes at once, past the {} and {} its conversion takes",
                peak,
                bound.kept,
                bound.transient
            );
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
    let tag_values: ArrayRef = StdArc::new(values.into_iter().collect::<StringArray>());
    let tags = ListArray::new(item, OffsetBuffer::from_lengths(lengths), tag_values, None);
    let coordinates: ArrayRef = StdArc::new(
        (0..rows * 3)
            .map(|value| i32::try_from(value).assured("a small value"))
            .collect::<Int32Array>(),
    );
    let points = FixedSizeListArray::new(element, 3, coordinates, None);
    let columns: Vec<ArrayRef> = vec![
        StdArc::new(ids),
        StdArc::new(flags),
        StdArc::new(texts),
        StdArc::new(tags),
        StdArc::new(points),
    ];
    let batch = RecordBatch::try_new(StdArc::clone(&schema), columns)
        .assured("the nested test batch is well formed");
    StdArc::new(
        RuntimeRecordBatch::from_record_batch(schema, batch)
            .assured("the nested test batch is a runtime batch"),
    )
}

/// The groups of rows a relay's records hold: rows that each arrived in a batch of their own,
/// rows of one batch taken in order and out of order, and nested and nullable columns.
fn row_groups() -> Vec<Vec<RuntimeRow>> {
    let own_batches = (0..300_i64)
        .map(|index| {
            test_runtime_row([
                (
                    "tenant".to_string(),
                    RuntimeValue::String(format!("tenant-{index}")),
                ),
                ("value".to_string(), RuntimeValue::I64(index)),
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

/// A layout of some columns, in an order of its own, counts what a batch of these columns alone
/// does, so whoever gathers a few columns of wide rows knows what that takes.
#[test]
fn a_layout_of_some_columns_counts_what_a_batch_of_them_alone_does() {
    for rows in row_groups() {
        let schema = rows[0].arrow_schema();
        let sources = (0..schema.fields().len())
            .rev()
            .step_by(2)
            .collect::<Vec<_>>();
        let some = schema
            .project(&sources)
            .assured("the sources are columns of the schema");
        let mut layout = RowsLayout::new(&some).assured("a test schema has a layout");
        let mut alone = Vec::new();
        for row in &rows {
            layout
                .add_columns(row, &sources)
                .assured("a row of the schema is counted");
            let columns = row
                .batch()
                .batch()
                .project(&sources)
                .assured("the sources are columns of the row's batch");
            let columns = RuntimeRecordBatch::from_record_batch(columns.schema(), columns)
                .assured("a batch has the schema it names");
            alone.push(
                RuntimeRow::new(Arc::new(columns), row.row_index(), row.metadata().clone())
                    .assured("a projection keeps every row"),
            );
        }
        let alone = layout_of(&alone);
        assert_eq!(layout.projected_buffers(), alone.projected_buffers());
        assert_eq!(layout.body_bytes(), alone.body_bytes());
        assert_eq!(layout.gather_working(), alone.gather_working());
    }
}

/// A layout refuses a row it was not made for: one that is to give another number of columns than
/// it has, or a column the row's batch lacks.
#[test]
fn a_layout_refuses_columns_it_or_the_row_does_not_have() {
    let row = test_runtime_row([
        ("quota".to_string(), RuntimeValue::I64(1)),
        ("note".to_string(), RuntimeValue::String("n".to_string())),
    ]);
    let mut layout = RowsLayout::new(&row.arrow_schema()).assured("a test schema has a layout");
    let mut refusal = |sources: &[usize]| {
        layout
            .add_columns(&row, sources)
            .expect_err("the layout has two columns, and so has the row")
            .current_context()
            .to_string()
    };

    assert_eq!(
        refusal(&[0]),
        RuntimeSchemaError::ColumnCountMismatch {
            expected: 2,
            found: 1
        }
        .to_string()
    );
    assert_eq!(
        refusal(&[0, 2]),
        RuntimeSchemaError::ColumnOutOfBounds {
            column: 2,
            columns: 2
        }
        .to_string()
    );
}

/// Sealing a group's columns holds at most what its seal charges: the projection of its rows into
/// exactly sized arrays and Arrow's IPC writer together allocate at most the projection's, the
/// writer's and the section's charges, and the section stays within its bound.
#[test]
fn sealing_columns_holds_at_most_what_their_seal_charges() {
    let executor = Executor::new(ExecutionConfig::default()).assured("default bounds are valid");
    for rows in row_groups() {
        let schema = rows[0].arrow_schema();
        let layout = layout_of(&rows);
        let framing = empty_section_length(&schema).assured("an empty test section encodes");
        let charge = column_encoding(&layout, framing).assured("a test group's charge fits");
        let section = executor
            .try_reserve(nervix_execution::DataKind::Quiesce, charge.encoded)
            .assured("an idle pool admits a test section");
        let (peak, written) = peak_of(|| {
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
            peak <= held,
            "sealing {} rows holds {} bytes at once, past the {held} their seal charges",
            rows.len(),
            peak
        );
    }
}

/// Sealing a group of one small record charges what that record takes. Its identity section is a few
/// dozen bytes and its columns a few hundred, so both seals together stay far below the bound of one
/// identity record rather than charging that bound for the job that seals the record's identity.
#[test]
fn a_one_record_group_is_sealed_within_less_than_one_identity_record_bound() {
    let executor = Executor::new(ExecutionConfig::default()).assured("default bounds are valid");
    let keys = vec![key(vec![(
        "tenant",
        RuntimeValue::String("north".to_string()),
    )])];
    let rows = vec![test_runtime_row([(
        "index".to_string(),
        RuntimeValue::I64(1),
    )])];
    let identities = tally_of(&keys)
        .seal()
        .assured("a one-record group's seal is counted");
    let framing =
        empty_section_length(&rows[0].arrow_schema()).assured("an empty test section encodes");
    let columns =
        column_encoding(&layout_of(&rows), framing).assured("a one-record group's charge fits");
    let charged = identities.working
        + identities.section
        + columns.projection
        + columns.writer
        + columns.encoded;
    let record_bound = executor.limits().snapshot_record_bytes.as_u64();
    assert!(
        charged < record_bound,
        "sealing one small record charges {charged} bytes, past one identity record bound of \
         {record_bound}"
    );
}

/// A container header archives to exactly the bytes its charge names.
#[nervix_primitives::test]
async fn a_container_header_takes_exactly_its_archive() {
    let executor = Executor::new(ExecutionConfig::default()).assured("default bounds are valid");
    let charge = executor
        .try_reserve(nervix_execution::DataKind::Quiesce, header_bytes())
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
