//! Held rows for the tests of a stored reorderer copy, and the comparison of what a copy restores
//! with what was held.
//!
//! Layer: harness.
//! - **Owns.** Order keys over every key type, generated and numbered held rows, and the complete
//!   comparison of two generations.
//! - **Depends on.** Held batches, typed key values, runtime rows and the bounded generators.
//! - **Must not know.** Graph placement, or when a branch publishes a copy.

use std::num::{NonZeroU32, NonZeroUsize};

use arrow_schema::DataType;
use meticulous::ResultExt as _;
use nervix_arbitrary::{Arbitrary, Entropy};
use nervix_models::DecimalType;
use ordered_float::OrderedFloat;
use ubyte::ByteUnit;

use super::*;
use crate::{
    runtime::{
        HeldRowsJournal, OptionalTestField, ReorderKeyPart, ReordererOrdering, ReordererRowOrder,
        SnapshotStagingLimits, named, record_metadata::RecordMetadataColumns, test_key_plan,
        test_optional_schema,
    },
    runtime_schema::{RuntimeRecordMetadata, RuntimeValue},
};

/// One reorderer's input rows and order key.
pub(in crate::runtime) struct HeldRowsFixture {
    pub(in crate::runtime) schemas: Arc<HeldRowSchemas>,
}

/// One held row: its values, and the place it is held at.
pub(in crate::runtime) struct HeldRow {
    note: Option<String>,
    samples: Vec<i64>,
    metadata: RuntimeRecordMetadata,
    order: ReordererRowOrder,
}

/// One batch a branch took in at once.
pub(in crate::runtime) struct HeldBatch {
    pub(in crate::runtime) received_at: Timestamp,
    pub(in crate::runtime) rows: Vec<HeldRow>,
}

impl HeldRowsFixture {
    /// The most batches, and rows of one batch, a generated branch holds.
    const MAX_BATCHES: usize = 6;
    const MAX_BATCH_ROWS: NonZeroUsize = match NonZeroUsize::new(12) {
        Some(rows) => rows,
        None => panic!("a literal above zero"),
    };

    /// Rows ordered by one field of every scalar key type.
    pub(super) fn scalar() -> Self {
        Self::ordered_by(&[
            ("tiny", ParseAsType::I8),
            ("small", ParseAsType::U16),
            ("sequence", ParseAsType::U64),
            ("offset", ParseAsType::I64),
            ("ratio", ParseAsType::F32),
            ("score", ParseAsType::F64),
            ("urgent", ParseAsType::Bool),
            ("region", ParseAsType::String),
            ("token", ParseAsType::Bytes),
            ("at", ParseAsType::Datetime),
            ("took", ParseAsType::Duration),
            ("price", Self::decimal(10, 2)),
            ("volume", Self::decimal(40, 4)),
        ])
    }

    /// A `DECIMAL` of at most 38 digits is held in a narrower column than one of more.
    fn decimal(precision: u64, scale: u64) -> ParseAsType {
        let decimal =
            DecimalType::new(precision, scale).assured("a fixture names digits a decimal can have");
        ParseAsType::Decimal(decimal)
    }

    /// Rows ordered by lists, fixed arrays, lists of them and a list of decimals.
    pub(super) fn nested() -> Self {
        let pair_of = |element| ParseAsType::Array {
            element: Box::new(element),
            len: NonZeroU32::new(2).assured("two is above zero"),
        };
        let list_of = |element| ParseAsType::Vec {
            element: Box::new(element),
        };
        Self::ordered_by(&[
            ("path", list_of(ParseAsType::I64)),
            ("window", pair_of(ParseAsType::F32)),
            ("names", list_of(pair_of(ParseAsType::String))),
            ("grid", pair_of(pair_of(ParseAsType::Datetime))),
            ("amounts", list_of(Self::decimal(10, 2))),
        ])
    }

    /// Rows ordered by one number.
    pub(in crate::runtime) fn sequence() -> Self {
        Self::ordered_by(&[("sequence", ParseAsType::U64)])
    }

    fn ordered_by(key: &[(&'static str, ParseAsType)]) -> Self {
        let mut fields = Vec::with_capacity(key.len());
        for (name, ty) in key {
            fields.push(OptionalTestField {
                name,
                ty: ty.clone(),
                optional: true,
            });
        }
        let input = test_optional_schema(&[
            OptionalTestField {
                name: "note",
                ty: ParseAsType::String,
                optional: true,
            },
            OptionalTestField {
                name: "samples",
                ty: ParseAsType::Vec {
                    element: Box::new(ParseAsType::I64),
                },
                optional: false,
            },
        ]);
        let order_by = test_key_plan("INHERIT ALL", &fields);
        Self {
            schemas: Arc::new(HeldRowSchemas::new(input, &order_by)),
        }
    }

    /// A row whose note is `note_bytes` long, ordered by `sequence` and taken in as the
    /// `arrival`th row of its branch.
    pub(in crate::runtime) fn numbered_row(
        sequence: u64,
        arrival: u64,
        note_bytes: usize,
    ) -> HeldRow {
        let instant = i64::try_from(arrival).assured("a test numbers few rows");
        HeldRow {
            note: Some("n".repeat(note_bytes)),
            samples: vec![instant],
            metadata: RuntimeRecordMetadata::from_ingested_at_watermarks(
                Timestamp::from_unix_nanos(instant),
                Timestamp::from_unix_nanos(instant),
            ),
            order: ReordererRowOrder {
                key: vec![ReorderKeyPart::UInt64(sequence)],
                arrival_sequence: arrival,
            },
        }
    }

    /// What a branch of `incarnation` that took `batches` in holds for `routes`.
    pub(in crate::runtime) fn generation(
        &self,
        incarnation: u64,
        next_arrival_sequence: u64,
        batches: Vec<HeldBatch>,
        routes: Vec<HeldRoute>,
    ) -> ReordererGeneration {
        let mut journal = HeldRowsJournal::default();
        for batch in batches {
            let mut rows = Vec::with_capacity(batch.rows.len());
            let mut metadata = Vec::with_capacity(batch.rows.len());
            let mut order = Vec::with_capacity(batch.rows.len());
            for row in batch.rows {
                let mut values = vec![(
                    "samples".to_string(),
                    RuntimeValue::Vec(row.samples.into_iter().map(RuntimeValue::I64).collect()),
                )];
                if let Some(note) = row.note {
                    values.push(("note".to_string(), RuntimeValue::String(note)));
                }
                rows.push(values);
                metadata.push(row.metadata);
                order.push(row.order);
            }
            let rows = self
                .schemas
                .input()
                .batch_from_test_rows(rows)
                .assured("the rows follow the fixture's input schema");
            journal.hold(HeldReordererBatch {
                received_at: batch.received_at,
                row_order: Arc::new(ReordererOrdering::new(order, None)),
                batch: Arc::new(rows),
                metadata: RecordMetadataColumns::from_rows(metadata),
            });
        }
        ReordererGeneration {
            incarnation,
            next_arrival_sequence,
            batches: journal.snapshot(),
            routes,
            schemas: Arc::clone(&self.schemas),
        }
    }

    /// Batches of rows in the order a branch could have taken them, and routes that each hold the
    /// end of them, one of them all.
    pub(super) fn generated(&self, arbitrary: &mut Arbitrary<'_>) -> ReordererGeneration {
        let incarnation = arbitrary.entropy().any_u64();
        // Rows a route released earlier leave a gap, so the first arrival is any, and the last
        // stays below the end of the sequence.
        let mut next_arrival =
            arbitrary
                .entropy()
                .pick([0, 1, u64::from(u32::MAX), u64::MAX - 1024]);
        let batch_count = arbitrary.entropy().count(Self::MAX_BATCHES);
        let mut batches = Vec::with_capacity(batch_count);
        let mut batch_rows = Vec::with_capacity(batch_count);
        let mut received_at = arbitrary.timestamp();
        for _ in 0..batch_count {
            if arbitrary.entropy().flag() {
                received_at = arbitrary.timestamp();
            }
            let row_count = arbitrary.entropy().positive_count(Self::MAX_BATCH_ROWS);
            let mut rows = Vec::with_capacity(row_count);
            for _ in 0..row_count {
                let skipped = arbitrary.entropy().up_to(2);
                let arrival = next_arrival
                    .checked_add(skipped)
                    .assured("a generated branch takes fewer than 1024 arrivals");
                next_arrival = arrival
                    .checked_add(1)
                    .assured("a generated branch takes fewer than 1024 arrivals");
                rows.push(self.generated_row(arbitrary, arrival));
            }
            batch_rows.push(row_count);
            batches.push(HeldBatch { received_at, rows });
        }
        let routes = Self::generated_routes(arbitrary, &batch_rows);
        self.generation(incarnation, next_arrival, batches, routes)
    }

    fn generated_row(&self, arbitrary: &mut Arbitrary<'_>, arrival: u64) -> HeldRow {
        let mut key = Vec::with_capacity(self.schemas.key_fields().len());
        for field in self.schemas.key_fields() {
            if arbitrary.entropy().flag() {
                key.push(generated_key_value(arbitrary, field.data_type()));
            } else {
                key.push(ReorderKeyPart::Null);
            }
        }
        // A long note fills a narrow section with a few rows, whatever their order takes.
        let note = match arbitrary.entropy().byte() % 4 {
            0 => None,
            1 => Some(String::new()),
            2 => Some("é".repeat(1024)),
            _ => Some("late".to_string()),
        };
        let mut samples = Vec::new();
        for _ in 0..arbitrary.entropy().count(3) {
            samples.push(arbitrary.entropy().any_i64());
        }
        HeldRow {
            note,
            samples,
            metadata: RuntimeRecordMetadata::from_ingested_at_watermarks(
                arbitrary.timestamp(),
                arbitrary.timestamp(),
            ),
            order: ReordererRowOrder {
                key,
                arrival_sequence: arrival,
            },
        }
    }

    /// Up to three routes over batches of `batch_rows` rows. Two of them can send to one relay.
    fn generated_routes(arbitrary: &mut Arbitrary<'_>, batch_rows: &[usize]) -> Vec<HeldRoute> {
        let mut route_count = arbitrary.entropy().count(3);
        if !batch_rows.is_empty() {
            route_count = route_count.max(1);
        }
        let fullest = arbitrary.entropy().count(2) % route_count.max(1);
        let mut routes = Vec::with_capacity(route_count);
        for index in 0..route_count {
            let batches = if index == fullest {
                batch_rows.len()
            } else {
                arbitrary.entropy().count(batch_rows.len())
            };
            let first = batch_rows
                .len()
                .checked_sub(batches)
                .assured("a route holds at most every batch");
            let rows: usize = batch_rows[first..].iter().sum();
            let flush_at = if arbitrary.entropy().flag() {
                Some(arbitrary.timestamp())
            } else {
                None
            };
            routes.push(HeldRoute {
                relay: named(arbitrary.entropy().pick(["late", "audit"])),
                batches,
                rows: rows.arch_into(),
                flush_at,
            });
        }
        routes
    }
}

/// A value of `data_type`, on the edges of its range as often as inside it. A list's elements are
/// required, as every key type declares them.
fn generated_key_value(arbitrary: &mut Arbitrary<'_>, data_type: &DataType) -> ReorderKeyPart {
    let entropy = arbitrary.entropy();
    match data_type {
        DataType::Int8 => {
            let bits = entropy.boundary_biased(0..=u64::from(u8::MAX));
            let bits = u8::try_from(bits).assured("the value is at most u8::MAX");
            ReorderKeyPart::Int64(i64::from(bits.cast_signed()))
        }
        DataType::UInt16 => ReorderKeyPart::UInt64(entropy.boundary_biased(0..=u16::MAX.into())),
        DataType::UInt64 => ReorderKeyPart::UInt64(entropy.any_u64()),
        DataType::Int64 => ReorderKeyPart::Int64(entropy.any_i64()),
        DataType::Float32 => {
            let bits = entropy.boundary_biased(0..=u64::from(u32::MAX));
            let bits = u32::try_from(bits).assured("the value is at most u32::MAX");
            ReorderKeyPart::Float32(OrderedFloat(f32::from_bits(bits)))
        }
        DataType::Float64 => {
            ReorderKeyPart::Float64(OrderedFloat(f64::from_bits(entropy.any_u64())))
        }
        DataType::Boolean => ReorderKeyPart::Boolean(entropy.flag()),
        DataType::Utf8 => ReorderKeyPart::Utf8(
            entropy
                .pick(["", "east", "é", "a longer region"])
                .to_string(),
        ),
        DataType::Binary => {
            let mut bytes = Vec::new();
            for _ in 0..entropy.count(9) {
                bytes.push(entropy.byte());
            }
            ReorderKeyPart::Bytes(bytes)
        }
        DataType::Timestamp(..) => ReorderKeyPart::Datetime(entropy.any_i64()),
        DataType::Duration(_) => ReorderKeyPart::Duration(entropy.any_i64()),
        DataType::Decimal128(..) | DataType::Decimal256(..) => {
            let decimal = DecimalType::of_arrow(data_type)
                .verified("this arm takes only the columns of decimals");
            ReorderKeyPart::Decimal(Box::new(arbitrary.decimal_value(decimal).unscaled()))
        }
        DataType::List(element) => {
            let length = entropy.count(3);
            let mut values = Vec::with_capacity(length);
            for _ in 0..length {
                values.push(generated_key_value(arbitrary, element.data_type()));
            }
            ReorderKeyPart::List(values)
        }
        DataType::FixedSizeList(element, length) => {
            let mut values = Vec::new();
            for _ in 0..*length {
                values.push(generated_key_value(arbitrary, element.data_type()));
            }
            ReorderKeyPart::List(values)
        }
        other => panic!("the fixture declares no order key of {other}"),
    }
}

/// Snapshot limits narrow enough that a generated copy fills several sections, or wide enough that
/// one holds it. The framing of the scalar order's columns alone needs a few KiB before any row.
pub(super) fn generated_executor(entropy: &mut Entropy<'_>) -> Executor {
    let section = entropy.pick([12_288, 16_384, 65_536, 8 * 1024 * 1024]);
    let record = entropy.pick([1024, 32_768]);
    executor_with(section, record)
}

pub(super) fn executor_with(section_bytes: u64, record_bytes: u64) -> Executor {
    Executor::new(nervix_execution::ExecutionConfig {
        limits: nervix_execution::OperationLimits {
            snapshot_section_bytes: ByteUnit::Byte(section_bytes),
            snapshot_record_bytes: ByteUnit::Byte(record_bytes),
            ..nervix_execution::OperationLimits::default()
        },
        ..nervix_execution::ExecutionConfig::default()
    })
    .assured("narrow snapshot limits fit the default execution budgets")
}

/// A staging area in a directory of its own, which ends with the returned guard. It has room for
/// every copy a test makes.
pub(super) fn staging(executor: &Executor) -> (tempfile::TempDir, SnapshotStaging) {
    staging_within(executor, SnapshotStagingLimits::default())
}

/// A staging area of `limits` in a directory of its own, which ends with the returned guard.
pub(super) fn staging_within(
    executor: &Executor,
    limits: SnapshotStagingLimits,
) -> (tempfile::TempDir, SnapshotStaging) {
    let directory = tempfile::tempdir().assured("the staging directory opens");
    let staging = SnapshotStaging::new(directory.path().to_path_buf(), executor.clone(), limits);
    (directory, staging)
}

impl ReordererCopy {
    /// The copy of `generation` at `revision` in a staging area that nothing else uses.
    pub(super) async fn with_room(
        generation: Option<&ReordererGeneration>,
        revision: u64,
        executor: &Executor,
        staging: &SnapshotStaging,
    ) -> SnapshotResult<Self> {
        match Self::of(generation, revision, executor, staging, None).await? {
            StagingAttempt::Finished(copy) => Ok(copy),
            StagingAttempt::Short { needed } => {
                panic!("an area nothing else uses has no room for {needed} bytes")
            }
        }
    }

    /// The bytes the store takes.
    ///
    /// Non-security BLAKE3: checks that a sealed test copy reads back as the bytes it recorded.
    pub(super) fn into_bytes(self) -> Vec<u8> {
        match self {
            Self::Resident { payload, .. } => payload,
            Self::Sealed(artifact) => {
                let payload = std::fs::read(artifact.path()).assured("the sealed copy reads");
                let length: u64 = payload.len().arch_into();
                assert_eq!(artifact.length(), length);
                assert_eq!(artifact.digest(), *blake3::hash(&payload).as_bytes());
                payload
            }
        }
    }
}

/// Asserts that `restored` holds exactly what `held` did: every row with its values, watermarks,
/// received time, arrival sequence and order key, and every route with its rows and flush.
///
/// A copy keeps rows, not the batches they arrived in, so a restored batch can hold a part of one
/// held batch, or several that arrived together. No batch spans the first row of a route.
pub(in crate::runtime) fn assert_same_rows(
    restored: &ReordererGeneration,
    held: &ReordererGeneration,
) {
    assert_eq!(restored.incarnation, held.incarnation);
    assert_eq!(restored.next_arrival_sequence, held.next_arrival_sequence);
    assert_eq!(restored.schemas, held.schemas);
    let restored_batches = restored.batches.entries();
    let restored_rows = flat_rows(&restored_batches);
    let held_rows = flat_rows(&held.batches.entries());
    assert_eq!(restored_rows.len(), held_rows.len());
    for (restored, held) in restored_rows.iter().zip(&held_rows) {
        assert_eq!(restored.received_at, held.received_at);
        assert_eq!(
            restored.values, held.values,
            "the input schema and the complete row survive"
        );
        assert_eq!(
            restored.metadata.ingested_at_low_watermark(),
            held.metadata.ingested_at_low_watermark()
        );
        assert_eq!(
            restored.metadata.ingested_at_high_watermark(),
            held.metadata.ingested_at_high_watermark()
        );
        assert_eq!(restored.order.arrival_sequence, held.order.arrival_sequence);
        assert_eq!(restored.order.key.len(), held.order.key.len());
        for (restored, held) in restored.order.key.iter().zip(&held.order.key) {
            assert_same_key_value(restored, held);
        }
    }
    assert_eq!(restored.routes.len(), held.routes.len());
    for (restored, held) in restored.routes.iter().zip(&held.routes) {
        assert_eq!(restored.relay, held.relay);
        assert_eq!(restored.rows, held.rows);
        assert_eq!(restored.flush_at, held.flush_at);
        let first = restored_batches
            .len()
            .checked_sub(restored.batches)
            .assured("a restored route holds at most every restored batch");
        let mut rows = 0_usize;
        for batch in &restored_batches[first..] {
            rows = rows
                .checked_add(batch.metadata.len())
                .assured("test rows are few");
        }
        let rows: u64 = rows.arch_into();
        assert_eq!(rows, held.rows, "the route's newest batches are its rows");
    }
}

/// One row of a generation, with the batch it was held in resolved.
struct FlatRow<'a> {
    received_at: Timestamp,
    values: arrow_array::RecordBatch,
    metadata: RuntimeRecordMetadata,
    order: &'a ReordererRowOrder,
}

fn flat_rows<'a>(batches: &[&'a HeldReordererBatch]) -> Vec<FlatRow<'a>> {
    let mut rows = Vec::new();
    for batch in batches {
        assert_eq!(batch.row_order.len(), batch.batch.batch().num_rows());
        assert_eq!(batch.metadata.len(), batch.row_order.len());
        for (row, order) in batch.row_order.iter().enumerate() {
            rows.push(FlatRow {
                received_at: batch.received_at,
                values: batch.batch.batch().slice(row, 1),
                metadata: batch
                    .metadata
                    .row(row)
                    .assured("every held row has its watermarks"),
                order,
            });
        }
    }
    rows
}

/// Asserts that two key values are one value, floats bit for bit.
fn assert_same_key_value(restored: &ReorderKeyPart, held: &ReorderKeyPart) {
    match (restored, held) {
        (ReorderKeyPart::Float32(restored), ReorderKeyPart::Float32(held)) => {
            assert_eq!(restored.to_bits(), held.to_bits());
        }
        (ReorderKeyPart::Float64(restored), ReorderKeyPart::Float64(held)) => {
            assert_eq!(restored.to_bits(), held.to_bits());
        }
        (ReorderKeyPart::List(restored), ReorderKeyPart::List(held)) => {
            assert_eq!(restored.len(), held.len());
            for (restored, held) in restored.iter().zip(held) {
                assert_same_key_value(restored, held);
            }
        }
        (restored, held) => assert_eq!(restored, held),
    }
}
