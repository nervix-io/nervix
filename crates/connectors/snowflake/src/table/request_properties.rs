//! Outside the layer order: whatever rows the host hands over, each is stored once and exactly as
//! it is, or refused because its table cannot take it or no request may carry it.

use std::{collections::BTreeSet, fmt::Debug, panic::AssertUnwindSafe};

use arrow_array::{
    ArrayRef, ArrowPrimitiveType, BinaryArray, BooleanArray, Decimal128Array, Decimal256Array,
    FixedSizeListArray, Float64Array, ListArray, PrimitiveArray, StringArray,
    TimestampNanosecondArray,
    types::{
        Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
    },
};
use arrow_buffer::{NullBuffer, OffsetBuffer, i256};
use arrow_schema::{DataType, Field, TimeUnit};
use nervix_arbitrary::{Arbitrary, Domain, Entropy};
use nervix_connector::RowRequestLimits;
use nervix_execution::Executor;
use nervix_models::{BatchMessageLimit, EmitterBatchPolicy, PayloadSizeLimit};
use nervix_primitives::{
    runtime::{Builder, Runtime},
    sync::{Arc, StdArc},
};
use serde_json::Value as Json;

use super::{
    division::{DividedRows, Division, RefusedRow, RowRefusal},
    encode::{EncodedRequest, StatementSource, encode},
    rows::OwnedRows,
    test_table::{HandedBatch, HandedRows, batch, context},
};
use crate::{
    statement::{ColumnType, InsertPlan},
    test_catalog::{AccountTable, GeneratedSizes, LAST_DDL},
    test_engine::{Engine, Number, Stored},
};

/// The lists of a generated column that lie inside one another at most.
const DEEPEST: usize = 3;
/// The digits of the two widths a mapped decimal has.
const DIGITS_128: u8 = 38;
const DIGITS_256: u8 = 76;

/// One level of lists as it is mapped.
#[derive(Debug, Clone, Copy)]
enum ListForm {
    Vec,
    /// An `ARRAY`, every one of which has this many elements.
    Array(usize),
}

/// How the values of a column are mapped.
#[derive(Debug)]
struct MappedColumn<'a> {
    name: &'a str,
    column_type: &'a ColumnType,
    is_required: bool,
    /// The mapped type of the innermost values.
    leaf: DataType,
    /// The levels above them, the outermost first.
    lists: Vec<ListForm>,
}

/// A mapped value.
#[derive(Debug, Clone)]
enum Sample {
    Missing,
    Boolean(bool),
    Integer(i128),
    /// `unscaled` with `scale` of its digits after the point.
    Decimal {
        unscaled: i256,
        scale: u8,
    },
    Double(f64),
    Text(String),
    Bytes(Vec<u8>),
    Instant(i64),
    List(Vec<Self>),
}

fn power_of_ten(exponent: u8) -> i256 {
    let mut power = i256::ONE;
    for _ in 0..exponent {
        power *= i256::from_i128(10);
    }
    power
}

/// A whole number of at most `digits` digits, often one with all of them.
fn whole_number(entropy: &mut Entropy<'_>, digits: u8) -> i256 {
    let above = power_of_ten(digits);
    let number = match entropy.byte() % 4 {
        0 => i256::from_i128(entropy.up_to(99).into()) % above,
        1 => above - i256::ONE,
        2 => above / i256::from_i128(10),
        _ => i256::from_i128(entropy.any_u64().into()) % above,
    };
    match entropy.flag() {
        true => -number,
        false => number,
    }
}

/// The least and the greatest integer of a mapped type.
fn integer_range(data_type: &DataType) -> (i128, i128) {
    match data_type {
        DataType::Int8 => (i8::MIN.into(), i8::MAX.into()),
        DataType::Int16 => (i16::MIN.into(), i16::MAX.into()),
        DataType::Int32 => (i32::MIN.into(), i32::MAX.into()),
        DataType::Int64 => (i64::MIN.into(), i64::MAX.into()),
        DataType::UInt8 => (0, u8::MAX.into()),
        DataType::UInt16 => (0, u16::MAX.into()),
        DataType::UInt32 => (0, u32::MAX.into()),
        DataType::UInt64 => (0, u64::MAX.into()),
        other => panic!("{other} is no integer"),
    }
}

impl<'a> MappedColumn<'a> {
    /// Any mapped type whose values are written to the columns of `plan`, one for each.
    fn generated(entropy: &mut Entropy<'_>, plan: &'a InsertPlan) -> Vec<Self> {
        let mut columns = Vec::new();
        for column in plan.columns() {
            let (leaf, depth) = column.column_type.innermost();
            let mut lists = Vec::new();
            for _ in 0..depth {
                lists.push(match entropy.flag() {
                    true => ListForm::Array(1 + entropy.count(2)),
                    false => ListForm::Vec,
                });
            }
            columns.push(Self {
                name: &column.name,
                column_type: &column.column_type,
                is_required: column.is_required,
                leaf: Self::leaf(entropy, leaf),
                lists,
            });
        }
        columns
    }

    fn leaf(entropy: &mut Entropy<'_>, column_type: &ColumnType) -> DataType {
        let scale = match column_type {
            ColumnType::Boolean => return DataType::Boolean,
            ColumnType::Double => return DataType::Float64,
            ColumnType::Text { .. } => return DataType::Utf8,
            ColumnType::Binary { .. } => return DataType::Binary,
            ColumnType::Instant { .. } => return DataType::Timestamp(TimeUnit::Nanosecond, None),
            ColumnType::Array { .. } => panic!("the innermost type is no list"),
            ColumnType::Number { scale, .. } => *scale,
        };
        if scale == 0 && entropy.byte() % 4 != 1 {
            return entropy.pick([
                DataType::Int64,
                DataType::Int8,
                DataType::Int16,
                DataType::Int32,
                DataType::UInt8,
                DataType::UInt16,
                DataType::UInt32,
                DataType::UInt64,
            ]);
        }
        let scale = entropy.up_to(u64::from(scale.saturating_add(3).min(DIGITS_128)));
        let scale = i8::try_from(scale).expect("a decimal has few digits");
        match entropy.flag() {
            true => DataType::Decimal256(DIGITS_256, scale),
            false => DataType::Decimal128(DIGITS_128, scale),
        }
    }

    fn sample(&self, entropy: &mut Entropy<'_>) -> Sample {
        match entropy.byte() % 8 {
            1 => Sample::Missing,
            _ => self.value(entropy, &self.lists),
        }
    }

    fn value(&self, entropy: &mut Entropy<'_>, lists: &[ListForm]) -> Sample {
        let Some((list, inner)) = lists.split_first() else {
            return self.scalar(entropy);
        };
        let length = match list {
            ListForm::Vec => entropy.count(3),
            ListForm::Array(length) => *length,
        };
        let mut elements = Vec::new();
        for _ in 0..length {
            elements.push(match entropy.byte() % 32 {
                1 => Sample::Missing,
                _ => self.value(entropy, inner),
            });
        }
        Sample::List(elements)
    }

    /// An innermost value. Those that just fit the column, or just do not, are frequent.
    fn scalar(&self, entropy: &mut Entropy<'_>) -> Sample {
        match (self.column_type.innermost().0, &self.leaf) {
            (ColumnType::Boolean, _) => Sample::Boolean(entropy.flag()),
            (ColumnType::Double, _) => Sample::Double(match entropy.byte() % 8 {
                0 => 0.5,
                1 => f64::NAN,
                2 => f64::INFINITY,
                3 => f64::NEG_INFINITY,
                4 => -0.0,
                5 => f64::from_bits(1),
                6 => f64::MAX,
                _ => f64::from_bits(entropy.any_u64()),
            }),
            (ColumnType::Text { .. }, _) => {
                let mut text = String::new();
                for _ in 0..entropy.count(7) {
                    text.push_str(entropy.pick([
                        "a", "?", "'", "\"", "\\", "\n", "\0", "\u{2028}", "é", "中", "🎉",
                    ]));
                }
                Sample::Text(text)
            }
            (ColumnType::Binary { .. }, _) => {
                let mut bytes = Vec::new();
                for _ in 0..entropy.count(7) {
                    bytes.push(entropy.byte());
                }
                Sample::Bytes(bytes)
            }
            (ColumnType::Instant { digits }, _) => {
                let instant = entropy.any_i64();
                let cut = instant % 10_i64.pow(9 - u32::from(*digits));
                Sample::Instant(match entropy.byte() % 4 {
                    1 => instant,
                    _ => instant - cut,
                })
            }
            (
                ColumnType::Number { precision, scale },
                DataType::Decimal128(digits, own) | DataType::Decimal256(digits, own),
            ) => {
                let own = u8::try_from(*own).expect("the scale is no less than zero");
                // As many digits behind the point as the column has, or one more.
                let kept = scale
                    .saturating_add(u8::from(entropy.byte() % 8 == 1))
                    .min(own);
                let whole = (precision - scale).saturating_add(u8::from(entropy.byte() % 8 == 1));
                let number = whole_number(
                    entropy,
                    whole.saturating_add(kept).min(digits - (own - kept)),
                );
                Sample::Decimal {
                    unscaled: number * power_of_ten(own - kept),
                    scale: own,
                }
            }
            (ColumnType::Number { precision, .. }, integer) => {
                let digits = precision.saturating_add(u8::from(entropy.byte() % 8 == 1));
                let number = whole_number(entropy, digits.min(DIGITS_128));
                let (least, greatest) = integer_range(integer);
                let number = number.to_i128().expect("the number has at most 38 digits");
                Sample::Integer(number.clamp(least, greatest))
            }
            (ColumnType::Array { .. }, _) => panic!("the innermost type is no list"),
        }
    }

    /// Whether the column stores exactly `sample`.
    fn takes(&self, sample: &Sample) -> bool {
        match sample {
            Sample::Missing => !self.is_required,
            sample => stores(self.column_type, sample),
        }
    }

    /// The array that holds the values of the column in `rows`.
    fn array(&self, rows: &[&Sample]) -> ArrayRef {
        array(&self.leaf, &self.lists, rows)
    }
}

/// Whether a value of the type `column_type` can be exactly `sample`, by the digits, characters and
/// bytes the two have.
fn stores(column_type: &ColumnType, sample: &Sample) -> bool {
    let is_within = |count: usize, limit: u64| u64::try_from(count).expect("64 bits") <= limit;
    match (column_type, sample) {
        (_, Sample::Missing) => false,
        (ColumnType::Boolean, Sample::Boolean(_)) | (ColumnType::Double, Sample::Double(_)) => true,
        (
            ColumnType::Number {
                precision,
                scale: 0,
            },
            Sample::Integer(number),
        ) => number.unsigned_abs().to_string().len() <= usize::from(*precision),
        (
            ColumnType::Number { precision, scale },
            Sample::Decimal {
                unscaled,
                scale: own,
            },
        ) => {
            let digits = unscaled.to_string();
            let digits = digits.trim_start_matches('-');
            let digits = format!("{digits:0>width$}", width = usize::from(*own));
            let (whole, fraction) = digits.split_at(digits.len() - usize::from(*own));
            let whole = whole.trim_start_matches('0').len();
            let fraction = fraction.trim_end_matches('0').len();
            whole <= usize::from(precision - scale) && fraction <= usize::from(*scale)
        }
        (ColumnType::Text { characters }, Sample::Text(text)) => {
            is_within(text.chars().count(), *characters)
        }
        (ColumnType::Binary { bytes }, Sample::Bytes(held)) => is_within(held.len(), *bytes),
        (ColumnType::Instant { digits }, Sample::Instant(instant)) => {
            let fraction = format!("{:09}", instant.rem_euclid(1_000_000_000));
            fraction.trim_end_matches('0').len() <= usize::from(*digits)
        }
        (ColumnType::Array { element, .. }, Sample::List(elements)) => {
            elements.iter().all(|sample| stores(element, sample))
        }
        (column_type, sample) => panic!("{sample:?} is not mapped to {column_type}"),
    }
}

/// What Snowflake holds once `sample` is stored.
fn stored(sample: &Sample) -> Stored {
    match sample {
        Sample::Missing => Stored::Null,
        Sample::Boolean(value) => Stored::Boolean(*value),
        Sample::Integer(number) => Stored::integer(*number),
        Sample::Decimal { unscaled, scale } => {
            let ten = i256::from_i128(10);
            let mut unscaled = *unscaled;
            let mut scale = u32::from(*scale);
            while scale > 0 && unscaled % ten == i256::ZERO {
                unscaled /= ten;
                scale -= 1;
            }
            let unscaled = unscaled.to_i128().expect("a NUMBER has at most 38 digits");
            Stored::Number(Number::of(unscaled, scale))
        }
        Sample::Double(value) => Stored::double(*value),
        Sample::Text(text) => Stored::Text(text.clone()),
        Sample::Bytes(bytes) => Stored::Bytes(bytes.clone()),
        Sample::Instant(instant) => Stored::Instant(*instant),
        Sample::List(elements) => Stored::List(elements.iter().map(stored).collect()),
    }
}

/// The values `of` finds in `samples`, one for each that is not missing.
fn values<T>(samples: &[&Sample], of: impl Fn(&Sample) -> Option<T>) -> Vec<Option<T>> {
    let mut values = Vec::new();
    for sample in samples {
        let value = of(sample);
        let is_missing = matches!(sample, Sample::Missing);
        assert_eq!(value.is_none(), is_missing, "{sample:?} has another type");
        values.push(value);
    }
    values
}

fn integers<T>(samples: &[&Sample]) -> ArrayRef
where
    T: ArrowPrimitiveType<Native: TryFrom<i128, Error: Debug>>,
{
    let integers = values(samples, |sample| match sample {
        Sample::Integer(number) => {
            Some(T::Native::try_from(*number).expect("the type has the number"))
        }
        _ => None,
    });
    StdArc::new(PrimitiveArray::<T>::from_iter(integers))
}

fn array(leaf: &DataType, lists: &[ListForm], samples: &[&Sample]) -> ArrayRef {
    let Some((list, inner)) = lists.split_first() else {
        return leaves(leaf, samples);
    };
    let mut lengths = Vec::new();
    let mut present = Vec::new();
    let mut items = Vec::new();
    for (place, sample) in samples.iter().enumerate() {
        let elements = match sample {
            Sample::List(elements) => elements.as_slice(),
            Sample::Missing => &[],
            other => panic!("{other:?} is no list"),
        };
        // Arrow lets a missing list cover elements, which mean nothing.
        let covered = match (list, sample) {
            (ListForm::Array(length), Sample::Missing) => *length,
            (ListForm::Vec, Sample::Missing) => place % 2,
            _ => elements.len(),
        };
        items.extend(elements);
        items.resize(items.len() + covered - elements.len(), &Sample::Missing);
        lengths.push(covered);
        present.push(!matches!(sample, Sample::Missing));
    }
    let items = array(leaf, inner, &items);
    let field = StdArc::new(Field::new_list_field(items.data_type().clone(), true));
    let present = Some(NullBuffer::from(present));
    match list {
        ListForm::Vec => {
            let offsets = OffsetBuffer::from_lengths(lengths);
            StdArc::new(ListArray::new(field, offsets, items, present))
        }
        ListForm::Array(length) => {
            let length = i32::try_from(*length).expect("the array is short");
            StdArc::new(FixedSizeListArray::new(field, length, items, present))
        }
    }
}

fn leaves(leaf: &DataType, samples: &[&Sample]) -> ArrayRef {
    let unscaled = |sample: &Sample| match sample {
        Sample::Decimal { unscaled, .. } => Some(*unscaled),
        _ => None,
    };
    match leaf {
        DataType::Boolean => {
            StdArc::new(BooleanArray::from(values(samples, |sample| match sample {
                Sample::Boolean(value) => Some(*value),
                _ => None,
            })))
        }
        DataType::Float64 => {
            StdArc::new(Float64Array::from(values(samples, |sample| match sample {
                Sample::Double(value) => Some(*value),
                _ => None,
            })))
        }
        DataType::Utf8 => StdArc::new(StringArray::from(values(samples, |sample| match sample {
            Sample::Text(text) => Some(text.clone()),
            _ => None,
        }))),
        DataType::Binary => {
            let bytes = values(samples, |sample| match sample {
                Sample::Bytes(bytes) => Some(bytes.clone()),
                _ => None,
            });
            StdArc::new(BinaryArray::from_iter(bytes))
        }
        DataType::Timestamp(TimeUnit::Nanosecond, None) => StdArc::new(
            TimestampNanosecondArray::from(values(samples, |sample| match sample {
                Sample::Instant(instant) => Some(*instant),
                _ => None,
            })),
        ),
        DataType::Decimal128(precision, scale) => {
            let decimals = values(samples, |sample| unscaled(sample)?.to_i128());
            let decimals =
                Decimal128Array::from(decimals).with_precision_and_scale(*precision, *scale);
            StdArc::new(decimals.expect("the precision is allowed"))
        }
        DataType::Decimal256(precision, scale) => {
            let decimals = Decimal256Array::from(values(samples, unscaled));
            let decimals = decimals.with_precision_and_scale(*precision, *scale);
            StdArc::new(decimals.expect("the precision is allowed"))
        }
        DataType::Int8 => integers::<Int8Type>(samples),
        DataType::Int16 => integers::<Int16Type>(samples),
        DataType::Int32 => integers::<Int32Type>(samples),
        DataType::Int64 => integers::<Int64Type>(samples),
        DataType::UInt8 => integers::<UInt8Type>(samples),
        DataType::UInt16 => integers::<UInt16Type>(samples),
        DataType::UInt32 => integers::<UInt32Type>(samples),
        DataType::UInt64 => integers::<UInt64Type>(samples),
        other => panic!("nothing is mapped to {other}"),
    }
}

/// A row to write, and where the host's batches hold it.
struct SelectedRow {
    batch: usize,
    row: usize,
    samples: Vec<Sample>,
}

/// The rows of one write or of one division, with the batches that hold them.
struct Rows {
    batches: Vec<HandedBatch>,
    /// In the order the host hands them over.
    selected: Vec<SelectedRow>,
}

impl Rows {
    /// Up to three batches of up to four rows. Some rows are not selected, and a batch may be the
    /// rest of a larger one.
    fn generated(entropy: &mut Entropy<'_>, columns: &[MappedColumn<'_>]) -> Self {
        let mut batches = Vec::new();
        let mut selected = Vec::new();
        for _ in 0..=entropy.count(2) {
            let mut rows = Vec::new();
            for _ in 0..=entropy.count(3) {
                let mut samples = Vec::new();
                for column in columns {
                    samples.push(column.sample(entropy));
                }
                rows.push(samples);
            }
            let mut arrays = Vec::new();
            for (place, column) in columns.iter().enumerate() {
                let samples = rows.iter().map(|row| &row[place]).collect::<Vec<_>>();
                arrays.push((column.name, column.array(&samples)));
            }
            let cut = entropy.count(1).min(rows.len() - 1);
            let mut selected_rows = Vec::new();
            for (row, samples) in rows.drain(cut..).enumerate() {
                if entropy.byte() % 4 != 1 {
                    selected_rows.push(row);
                    selected.push(SelectedRow {
                        batch: batches.len(),
                        row,
                        samples,
                    });
                }
            }
            let whole = batch(&arrays);
            batches.push(HandedBatch {
                batch: whole.slice(cut, whole.num_rows() - cut),
                selected_rows,
            });
        }
        Self { batches, selected }
    }

    /// The rows with the numbers `rows`, as the host hands over those of one write.
    fn of(&self, rows: &[usize]) -> OwnedRows {
        let mut batches = Vec::new();
        for (place, handed) in self.batches.iter().enumerate() {
            let mut selected_rows = Vec::new();
            for row in rows {
                let row = &self.selected[*row];
                if row.batch == place {
                    selected_rows.push(row.row);
                }
            }
            if !selected_rows.is_empty() {
                batches.push(HandedBatch {
                    batch: handed.batch.clone(),
                    selected_rows,
                });
            }
        }
        OwnedRows::of(&HandedRows::of(batches).rows())
    }
}

/// Generated rows beside the table they are written to.
struct Case<'a> {
    executor: &'a Executor,
    table: &'a AccountTable,
    plan: Arc<InsertPlan>,
    rows: Rows,
}

impl Case<'_> {
    /// The request that writes the rows with the numbers `rows`, by the encoder that sends it.
    async fn request(&self, rows: &[usize]) -> EncodedRequest {
        let source = StatementSource::Insert {
            rows: self.rows.of(rows),
            plan: Arc::clone(&self.plan),
        };
        let encoded = encode(self.executor, source, &context(), 1).await;
        encoded.expect("the table takes every row of a write")
    }

    async fn divide(&self, max_messages: u64, max_size: u64) -> DividedRows {
        let max_messages = u32::try_from(max_messages).expect("a case has few rows");
        let size: PayloadSizeLimit = format!("{max_size}B").parse().expect("no request is empty");
        let limits = RowRequestLimits::from(EmitterBatchPolicy {
            max_messages: BatchMessageLimit::try_from(max_messages).expect("a write has rows"),
            max_size: size,
        });
        let all = (0..self.rows.selected.len()).collect::<Vec<_>>();
        let division = Division {
            rows: self.rows.of(&all),
            plan: Arc::clone(&self.plan),
            context: context(),
            limits,
            max_size,
        };
        division
            .run(self.executor)
            .await
            .expect("the node has the memory")
    }

    /// Runs the request `encoded` in the account and compares what it appends with `rows`.
    fn check_write(&self, encoded: &EncodedRequest, rows: &[usize], changed: &AccountTable) {
        let length: u64 = encoded.body.len().try_into().expect("64 bits");
        assert_eq!(length, encoded.size);
        let body: Json = serde_json::from_slice(&encoded.body).expect("the body is JSON");
        let members = body.as_object().expect("the body is an object");
        // A JSON object has no order of its own, and the library keeps one or not as it was built.
        let names: BTreeSet<&str> = members.keys().map(String::as_str).collect();
        let known = BTreeSet::from([
            "bindings",
            "database",
            "role",
            "schema",
            "statement",
            "warehouse",
        ]);
        assert_eq!(names, known);
        let context = context();
        assert_eq!(body["database"], context.database.as_str());
        assert_eq!(body["schema"], context.schema.as_str());
        assert_eq!(body["warehouse"], context.warehouse.as_str());
        assert_eq!(body["role"], context.role.as_str());
        let bindings = body["bindings"]
            .as_object()
            .expect("the values are numbered");
        let mut bound = Vec::new();
        for number in 1..=bindings.len() {
            bound.push(bindings[&number.to_string()].clone());
        }

        let statement = body["statement"].as_str().expect("the statement is a text");
        let account = [self.table.clone()];
        let engine = Engine::reading(statement, &bound, &account);
        let mut appended = engine.insert().expect("every name exists");
        assert_eq!(appended.table, self.table.name);
        let columns = self.plan.columns().iter().map(|column| &column.name);
        assert!(appended.columns.iter().eq(columns));
        let mut expected = Vec::new();
        for row in rows {
            let samples = &self.rows.selected[*row].samples;
            expected.push(samples.iter().map(stored).collect::<Vec<_>>());
        }
        expected.sort();
        appended.rows.sort();
        assert_eq!(appended.rows, expected);

        let account = [changed.clone()];
        let held_back = engine.over(&account).insert().expect("every name exists");
        assert_eq!(held_back.rows, Vec::<Vec<Stored>>::new());
    }
}

/// `table` after a change that every insert from before it has to notice.
fn changed(entropy: &mut Entropy<'_>, table: &AccountTable) -> AccountTable {
    let mut changed = table.clone();
    let shown = &mut changed.shown;
    let place = entropy.count(shown.columns.len() - 1);
    let column = &mut shown.columns[place];
    match entropy.byte() % 5 {
        0 => shown.last_ddl = Some(LAST_DDL + 1),
        1 => shown.last_ddl = None,
        2 => shown.table_type = "VIEW".to_owned(),
        3 => column.data_type = "VARIANT".to_owned(),
        _ => {
            let size = &mut column.sizes[entropy.count(2)];
            *size = match size {
                Some(size) => Some(*size - 1),
                None => Some(1),
            };
        }
    }
    changed
}

async fn check(bytes: &[u8], executor: &Executor) {
    // Names that take a few characters are enough here, where their escapes only change sizes.
    let (names, values) = bytes.split_at(bytes.len() / 8);
    let mut names = Arbitrary::new(names, Domain::Vocabulary);
    let entropy = &mut Entropy::new(values);
    // The limits are chosen while there still are bytes, and applied once the rows are known.
    let fewer_messages = match entropy.flag() {
        true => u64::from(entropy.byte()),
        false => 0,
    };
    let fewer_bytes = entropy.up_to(u16::MAX.into());
    let table = AccountTable::generated(&mut names, entropy, GeneratedSizes::Short, 3, DEEPEST);
    let plan = Arc::new(table.shown.plan(table.name.clone()));
    let columns = MappedColumn::generated(entropy, &plan);
    let rows = Rows::generated(entropy, &columns);
    let count = rows.selected.len();
    let mut taken = Vec::new();
    let mut expected_refusals = Vec::new();
    for (row, SelectedRow { samples, .. }) in rows.selected.iter().enumerate() {
        let refused = columns
            .iter()
            .zip(samples)
            .position(|(column, sample)| !column.takes(sample));
        match refused {
            Some(column) => expected_refusals.push((row, column)),
            None => taken.push(row),
        }
    }
    if count == 0 {
        return;
    }
    let case = Case {
        executor,
        table: &table,
        plan: Arc::clone(&plan),
        rows,
    };

    let mut max_messages = u64::try_from(count).expect("64 bits");
    let mut max_size = 1 << 20;
    if let Some(first) = taken.first() {
        // From one byte more than all rows take together to one less than the first one alone.
        let alone = case.request(&[*first]).await.size;
        max_size = case.request(&taken).await.size + 1;
        max_size -= (max_size + 2 - alone) * fewer_bytes / (1 << 16);
        max_messages -= fewer_messages % max_messages;
    }
    let divided = case.divide(max_messages, max_size).await;

    let mut written = Vec::new();
    let changed = changed(entropy, &table);
    for write in &divided.writes {
        assert!(!write.is_empty());
        assert!(u64::try_from(write.len()).expect("64 bits") <= max_messages);
        let encoded = case.request(write).await;
        assert!(encoded.size <= max_size);
        case.check_write(&encoded, write, &changed);
        written.extend(write);
    }
    let mut refusals = Vec::new();
    let mut settled = written.clone();
    for RefusedRow { row, refusal } in &divided.refused {
        settled.push(*row);
        match refusal {
            RowRefusal::Value(cell) => refusals.push((*row, cell.column)),
            RowRefusal::Size(oversize) => {
                assert_eq!(oversize.size, case.request(&[*row]).await.size);
                assert!(oversize.size > max_size);
            }
            other => panic!("no generated row is refused for {other:?}"),
        }
    }
    assert_eq!(refusals, expected_refusals);
    assert!(written.is_sorted());
    settled.sort_unstable();
    assert!(settled.into_iter().eq(0..count));
}

fn runtime() -> Runtime {
    Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("the test process can create its current-thread runtime")
}

#[test]
fn bolero_every_row_is_stored_once_and_exactly_or_refused() {
    // Nothing of a failed case is used after it.
    let runtime = AssertUnwindSafe(runtime());
    let executor = AssertUnwindSafe(Executor::default());
    bolero::check!()
        .with_iterations(256)
        .with_max_len(1024)
        .for_each(|bytes: &[u8]| runtime.block_on(check(bytes, &executor)));
}
